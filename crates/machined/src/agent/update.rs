//! [`ServerMessage::Update`](machined_proto::ServerMessage::Update): a new machined from the
//! control plane. [`crate::update`] downloads, checks and stages it; this waits for a quiet
//! host and has the new build take over (`takeover.rs`).
//!
//! Quiet: no command running (the gate, which every command holds shared), no move in flight on
//! either side, and no write-back running (none starts while it waits). Commands that arrive
//! while the update holds the gate wait on it and are never started; the control plane sends
//! them again after the restart, as it does after any restart (a command's id makes it run
//! once). Machines keep running throughout, and the new machined finds them again at startup.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use machined_proto::{HostMessage, Update, same_version};
use tracing::{info, warn};

use super::Agent;
use crate::runtime::Runtime;
use crate::update;

/// How long an update waits for the host to go quiet before it gives up (and says so).
/// Within the control plane's rollout timeout (`MACHINES_ROLLOUT_TIMEOUT_SECS`, 600).
const QUIET_WAIT: Duration = Duration::from_secs(300);
const QUIET_POLL: Duration = Duration::from_millis(500);

impl<R: Runtime> Agent<R> {
    pub async fn update(self: Arc<Self>, update: Update) {
        let Some(paths) = self.config.update.clone() else {
            return self.update_failed(&update.id, "this machined doesn't update itself".into());
        };
        if same_version(crate::VERSION, &update.version) {
            info!(id = %update.id, version = %update.version, "already this version; no update");
            return;
        }
        if self.updating.swap(true, Ordering::SeqCst) {
            info!(id = %update.id, "an update is already under way");
            return;
        }
        info!(id = %update.id, from = crate::VERSION, to = %update.version, "updating machined");
        match self.replace(&update, &paths).await {
            Ok(()) => {
                info!(id = %update.id, to = %update.version, "machined replaced; restarting");
                self.restart.notify_one();
            }
            Err(e) => {
                self.updating.store(false, Ordering::SeqCst);
                self.update_failed(&update.id, e);
            }
        }
    }

    async fn replace(&self, update: &Update, paths: &update::Paths) -> Result<(), update::Error> {
        let work = self.config.state_dir.join("update");
        update::prepare(&self.http, update, &work, paths).await?;
        // What changes meanwhile is written back by the new machined, or by the next round.
        self.hold_writebacks.store(true, Ordering::SeqCst);
        let gate = match self.quiet(QUIET_WAIT).await {
            Some(gate) => gate,
            None => {
                self.hold_writebacks.store(false, Ordering::SeqCst);
                update::discard(paths);
                return Err(format!(
                    "the host wasn't quiet (a command, move or write-back) for {}s",
                    QUIET_WAIT.as_secs()
                ));
            }
        };
        // On a host the new build ends this process in there.
        let replaced = match update::check_version(paths, &update.version).await {
            Ok(()) => {
                let swap_paths = paths.clone();
                tokio::task::spawn_blocking(move || update::swap(&swap_paths))
                    .await
                    .unwrap_or_else(|e| Err(format!("replacing the files: {e}")))
            }
            Err(e) => Err(e),
        };
        if replaced.is_err() {
            self.hold_writebacks.store(false, Ordering::SeqCst);
        } else {
            // No command starts again in this process: it exits next.
            std::mem::forget(gate);
        }
        replaced
    }

    /// The gate alone, once nothing is in flight; `None` past `wait`.
    async fn quiet(&self, wait: Duration) -> Option<tokio::sync::OwnedRwLockWriteGuard<()>> {
        let until = Instant::now() + wait;
        loop {
            if let Ok(gate) = self.gate.clone().try_write_owned()
                && self.nothing_in_flight()
            {
                return Some(gate);
            }
            if Instant::now() >= until {
                return None;
            }
            tokio::time::sleep(QUIET_POLL).await;
        }
    }

    fn nothing_in_flight(&self) -> bool {
        let moves = self
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
            && self
                .incoming
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty();
        let writing = self
            .writing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|l| Arc::strong_count(l) > 1);
        moves && !writing
    }

    fn update_failed(&self, id: &str, error: update::Error) {
        warn!(id, error = %error, "update failed");
        self.shared().send(HostMessage::UpdateFailed {
            id: id.to_string(),
            error,
        });
    }

    /// Resolves once an update has put a new machined in place.
    pub async fn restarting(&self) {
        self.restart.notified().await
    }
}
