//! Object storage as the control plane lets this host use it (docs/lazy.md): presigned URLs for
//! the account's packs, asked over the link ([`HostMessage::PackUrls`],
//! [`HostMessage::PackUpload`]), and the control plane's word on each snapshot
//! ([`HostMessage::SnapshotStored`] → [`SnapshotAck`]). The chunk store's
//! [`machined_lazy::objects::Http`] asks through this; nothing here holds a credential longer
//! than a request.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use machined_lazy::format::PackId;
use machined_lazy::objects::{BoxFuture, Secret as LazySecret, Urls};
use machined_proto::{HostMessage, PackObject, PackUrl, Secret, Snapshot, SnapshotAck};
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

/// How long a URL or an ack is waited for.
const WAIT: Duration = Duration::from_secs(60);

type Waiters<K, V> = Mutex<HashMap<K, Vec<oneshot::Sender<V>>>>;

/// The requests in flight to the control plane, and the link they go up.
#[derive(Default)]
pub struct Hub {
    outbox: Mutex<Option<mpsc::Sender<HostMessage>>>,
    /// `None`: the control plane doesn't hold the pack.
    gets: Waiters<(String, String), Option<Secret>>,
    puts: Waiters<(String, String), Secret>,
    acks: Waiters<(String, u64), SnapshotAck>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn wake<K: std::hash::Hash + Eq, V: Clone>(waiters: &Waiters<K, V>, key: &K, value: V) -> bool {
    match lock(waiters).remove(key) {
        Some(all) => {
            for tx in all {
                let _ = tx.send(value.clone());
            }
            true
        }
        None => false,
    }
}

impl Hub {
    /// A new link: requests go up it.
    pub fn connect(&self, tx: mpsc::Sender<HostMessage>) {
        *lock(&self.outbox) = Some(tx);
    }

    pub fn disconnect(&self) {
        *lock(&self.outbox) = None;
    }

    fn send(&self, message: HostMessage) -> Result<(), String> {
        let outbox = lock(&self.outbox).clone();
        match outbox {
            Some(tx) => tx
                .try_send(message)
                .map_err(|_| "the link to the control plane is full or closed".to_string()),
            None => Err("no link to the control plane".into()),
        }
    }

    /// [`ServerMessage::PackUrl`](machined_proto::ServerMessage::PackUrl).
    pub fn pack_url(&self, machine: String, pack: String, url: Secret) {
        if !wake(&self.puts, &(machine.clone(), pack.clone()), url) {
            warn!(%machine, %pack, "an upload URL nothing waits for");
        }
    }

    /// [`ServerMessage::PackUrls`](machined_proto::ServerMessage::PackUrls).
    pub fn pack_urls(&self, machine: String, urls: Vec<PackUrl>, missing: Vec<String>) {
        for u in urls {
            wake(&self.gets, &(machine.clone(), u.pack), Some(u.url));
        }
        for pack in missing {
            wake(&self.gets, &(machine.clone(), pack), None);
        }
    }

    /// [`ServerMessage::SnapshotAck`](machined_proto::ServerMessage::SnapshotAck).
    pub fn snapshot_ack(&self, ack: SnapshotAck) {
        if !wake(&self.acks, &(ack.machine.clone(), ack.seq), ack.clone()) {
            warn!(machine = %ack.machine, seq = ack.seq, "a snapshot ack nothing waits for");
        }
    }

    /// Tells the control plane a snapshot is up, and waits for whether it's kept.
    pub async fn stored(&self, snapshot: Snapshot) -> Result<SnapshotAck, String> {
        let key = (snapshot.machine.clone(), snapshot.seq);
        let (tx, rx) = oneshot::channel();
        lock(&self.acks).entry(key.clone()).or_default().push(tx);
        if let Err(e) = self.send(HostMessage::SnapshotStored(snapshot)) {
            lock(&self.acks).remove(&key);
            return Err(e);
        }
        match tokio::time::timeout(WAIT, rx).await {
            Ok(Ok(ack)) => Ok(ack),
            _ => {
                lock(&self.acks).remove(&key);
                Err("the control plane didn't answer for the snapshot".into())
            }
        }
    }
}

impl Urls for Hub {
    fn get<'a>(
        &'a self,
        machine: &'a str,
        packs: Vec<PackId>,
    ) -> BoxFuture<'a, machined_lazy::Result<Vec<(PackId, LazySecret)>>> {
        Box::pin(async move {
            let mut waiting = Vec::new();
            {
                let mut gets = lock(&self.gets);
                for pack in &packs {
                    let (tx, rx) = oneshot::channel();
                    gets.entry((machine.to_string(), pack.hex()))
                        .or_default()
                        .push(tx);
                    waiting.push((*pack, rx));
                }
            }
            let asked = HostMessage::PackUrls {
                machine: machine.to_string(),
                packs: packs.iter().map(PackId::hex).collect(),
            };
            if let Err(e) = self.send(asked) {
                let mut gets = lock(&self.gets);
                for pack in &packs {
                    gets.remove(&(machine.to_string(), pack.hex()));
                }
                return Err(machined_lazy::Error::Remote(e));
            }
            let mut out = Vec::new();
            let deadline = tokio::time::Instant::now() + WAIT;
            for (pack, rx) in waiting {
                match tokio::time::timeout_at(deadline, rx).await {
                    Ok(Ok(Some(url))) => out.push((pack, LazySecret(url.0))),
                    // The control plane doesn't hold it: left out, so the read says it's
                    // missing.
                    Ok(Ok(None)) => {}
                    _ => {
                        lock(&self.gets).remove(&(machine.to_string(), pack.hex()));
                        return Err(machined_lazy::Error::Remote(
                            "the control plane didn't answer for pack URLs".into(),
                        ));
                    }
                }
            }
            Ok(out)
        })
    }

    fn put<'a>(
        &'a self,
        machine: &'a str,
        generation: u64,
        pack: PackId,
        len: u64,
        sha256: [u8; 32],
    ) -> BoxFuture<'a, machined_lazy::Result<LazySecret>> {
        Box::pin(async move {
            let key = (machine.to_string(), pack.hex());
            let (tx, rx) = oneshot::channel();
            lock(&self.puts).entry(key.clone()).or_default().push(tx);
            let asked = HostMessage::PackUpload {
                machine: machine.to_string(),
                generation,
                pack: PackObject {
                    pack: pack.hex(),
                    bytes: len,
                    sha256: hex::encode(sha256),
                },
            };
            if let Err(e) = self.send(asked) {
                lock(&self.puts).remove(&key);
                return Err(machined_lazy::Error::Remote(e));
            }
            match tokio::time::timeout(WAIT, rx).await {
                Ok(Ok(url)) => Ok(LazySecret(url.0)),
                _ => {
                    lock(&self.puts).remove(&key);
                    Err(machined_lazy::Error::Remote(
                        "the control plane gave no upload URL".into(),
                    ))
                }
            }
        })
    }
}
