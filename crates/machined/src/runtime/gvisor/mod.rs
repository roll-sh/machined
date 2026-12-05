//! Machines as gVisor sandboxes, driven through `runsc` directly (no Docker, no containerd).
//!
//! On disk, per machine:
//! - `<data>/machines/<id>/home`: the home disk (uid 1000, an XFS project quota when possible);
//! - `<data>/machines/<id>/overlay`: the capped file behind writes outside home;
//! - `<data>/checkpoints/<id>`: a sleeping machine's memory (`complete` marks a usable one);
//! - `<state>/bundles/<id>`: `config.json` (it holds env values, so it's in the state dir, 0600),
//!   `resolv.conf`, and the machine's output.

mod runsc;

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use machined_proto::{NetworkPolicy, RuntimeKind, Tier};
use tracing::{info, warn};

use super::{HostStats, Machine, Observed, Result, Runtime, RuntimeError, SandboxUsage};
use crate::bundle::{self, GID, UID};
use crate::image::registry::Registry;
use crate::network::nft::{self, Egress, MachineNet};
use crate::network::{self, proxy, setup};
use crate::{disk, files, usage};
use runsc::{Boot, Runsc};

const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
const CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(600);
const SHORT: Duration = Duration::from_secs(30);
const COMPLETE: &str = "complete";

pub struct Options {
    pub state_dir: PathBuf,
    pub data_dir: PathBuf,
    /// The cap on each machine's writes outside home.
    pub overlay_bytes: u64,
    pub dns: Vec<Ipv4Addr>,
}

struct Net {
    slot: u32,
    egress: Egress,
    domains: Vec<String>,
}

impl Net {
    fn of(machine: Machine<'_>) -> Net {
        let (egress, domains) = match &machine.spec.network {
            NetworkPolicy::Public => (Egress::Public, vec![]),
            NetworkPolicy::Allow { domains } => (Egress::Allow, domains.clone()),
            NetworkPolicy::None => (Egress::None, vec![]),
        };
        Net {
            slot: machine.slot,
            egress,
            domains,
        }
    }
}

pub struct Gvisor {
    opts: Options,
    runsc: Runsc,
    registry: Registry,
    nets: Mutex<HashMap<String, Net>>,
    /// Serializes rendering and applying the ruleset.
    firewall: tokio::sync::Mutex<()>,
    allowed: proxy::Allowed,
}

fn internal(context: &str) -> impl Fn(std::io::Error) -> RuntimeError + '_ {
    move |e| RuntimeError::internal(format!("{context}: {e}"))
}

impl Gvisor {
    pub async fn new(opts: Options) -> anyhow::Result<Gvisor> {
        let runsc = Runsc::new(&opts.state_dir)?;
        let registry = Registry::new(opts.data_dir.join("images"))?;
        for dir in ["machines", "checkpoints"] {
            std::fs::create_dir_all(opts.data_dir.join(dir))?;
        }
        files::private_dir(&opts.state_dir.join("bundles"))?;
        Ok(Gvisor {
            opts,
            runsc,
            registry,
            nets: Mutex::default(),
            firewall: tokio::sync::Mutex::default(),
            allowed: proxy::Allowed::default(),
        })
    }

    fn machine_dir(&self, id: &str) -> PathBuf {
        self.opts.data_dir.join("machines").join(id)
    }

    fn checkpoint_dir(&self, id: &str) -> PathBuf {
        self.opts.data_dir.join("checkpoints").join(id)
    }

    fn bundle_dir(&self, id: &str) -> PathBuf {
        self.opts.state_dir.join("bundles").join(id)
    }

    fn cgroup(id: &str) -> String {
        format!("/machined/{id}")
    }

    /// Records the machine's policy and applies the whole ruleset.
    async fn track(&self, machine: Machine<'_>) -> Result<()> {
        self.nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(machine.spec.id.clone(), Net::of(machine));
        self.apply_firewall().await
    }

    async fn untrack(&self, id: &str) -> Result<()> {
        self.nets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        self.apply_firewall().await
    }

    async fn apply_firewall(&self) -> Result<()> {
        let _guard = self.firewall.lock().await;
        let (machines, allowed): (Vec<MachineNet>, HashMap<Ipv4Addr, Vec<String>>) = {
            let nets = self.nets.lock().unwrap_or_else(|e| e.into_inner());
            let machines = nets
                .values()
                .map(|n| MachineNet {
                    ip: network::ip(n.slot),
                    veth: network::host_veth(n.slot),
                    egress: n.egress,
                })
                .collect();
            let allowed = nets
                .values()
                .filter(|n| n.egress == Egress::Allow)
                .map(|n| (network::ip(n.slot), n.domains.clone()))
                .collect();
            (machines, allowed)
        };
        let host_addrs = setup::host_addrs()
            .await
            .map_err(|e| RuntimeError::internal(format!("reading host addresses: {e:#}")))?;
        let rules = nft::render(&nft::Ruleset {
            host_addrs: &host_addrs,
            resolvers: &self.opts.dns,
            machines: &machines,
        });
        setup::apply(&rules)
            .await
            .map_err(|e| RuntimeError::internal(format!("applying the firewall: {e:#}")))?;
        *self.allowed.write().unwrap_or_else(|e| e.into_inner()) = allowed;
        Ok(())
    }

    /// The home disk, made once with its quota.
    async fn home(&self, machine: Machine<'_>) -> Result<PathBuf> {
        let home = self.machine_dir(&machine.spec.id).join("home");
        if home.is_dir() {
            return Ok(home);
        }
        std::fs::create_dir_all(&home).map_err(internal("making the home disk"))?;
        std::os::unix::fs::chown(&home, Some(UID), Some(GID)).map_err(internal("chown home"))?;
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o750))
            .map_err(internal("chmod home"))?;
        let bytes = u64::from(machine.spec.size.disk_gb) << 30;
        match disk::set_quota(&home, machine.slot, bytes).await {
            Ok(true) => {
                info!(machine = %machine.spec.id, quota_gb = machine.spec.size.disk_gb, "home disk quota enforced")
            }
            Ok(false) => {
                warn!(machine = %machine.spec.id, "home disk quota NOT enforced: the data dir isn't XFS with project quotas")
            }
            Err(e) => {
                let _ = std::fs::remove_dir_all(&home);
                return Err(RuntimeError::internal(format!(
                    "setting the disk quota: {e:#}"
                )));
            }
        }
        Ok(home)
    }

    /// Writes the bundle and a fresh netns for a boot or a restore.
    async fn prepare(&self, machine: Machine<'_>) -> Result<PathBuf> {
        let id = &machine.spec.id;
        let pulled = self.registry.pull(&machine.spec.image).await?;
        let home = self.home(machine).await?;
        std::fs::create_dir_all(self.machine_dir(id).join("overlay"))
            .map_err(internal("making the overlay dir"))?;
        self.track(machine).await?;
        setup::attach(id, machine.slot)
            .await
            .map_err(|e| RuntimeError::internal(format!("setting up the network: {e:#}")))?;
        let bundle = self.bundle_dir(id);
        files::private_dir(&bundle).map_err(internal("making the bundle"))?;
        let resolv_conf = bundle.join("resolv.conf");
        let resolvers: String = self
            .opts
            .dns
            .iter()
            .map(|r| format!("nameserver {r}\n"))
            .collect();
        std::fs::write(&resolv_conf, resolvers).map_err(internal("writing resolv.conf"))?;
        std::fs::set_permissions(&resolv_conf, std::fs::Permissions::from_mode(0o644))
            .map_err(internal("chmod resolv.conf"))?;
        let config = bundle::config(&bundle::Inputs {
            spec: machine.spec,
            image: &pulled.config,
            rootfs: &pulled.rootfs,
            home: &home,
            resolv_conf: &resolv_conf,
            netns: &setup::netns_path(id),
            cgroup: &Self::cgroup(id),
        })
        .map_err(|e| RuntimeError::new(machined_proto::ErrorCode::Image, e))?;
        let json = serde_json::to_vec_pretty(&config)
            .map_err(|e| RuntimeError::internal(e.to_string()))?;
        files::write_private(&bundle.join("config.json"), &json)
            .map_err(internal("writing config.json"))?;
        Ok(bundle)
    }

    fn boot_options<'a>(&self, overlay: &'a Path, output: &'a Path) -> Boot<'a> {
        Boot {
            overlay_dir: overlay,
            overlay_bytes: self.opts.overlay_bytes,
            output,
        }
    }

    async fn boot(&self, machine: Machine<'_>) -> Result<()> {
        let id = &machine.spec.id;
        self.remove_sandbox(id).await;
        let bundle = self.prepare(machine).await?;
        let overlay = self.machine_dir(id).join("overlay");
        let output = bundle.join("output.log");
        let bundle_arg = bundle.to_string_lossy();
        let boot = self.boot_options(&overlay, &output);
        let result = async {
            self.runsc
                .run(
                    id,
                    &["create", "--bundle", &bundle_arg, id],
                    Some(&boot),
                    BOOT_TIMEOUT,
                )
                .await?;
            self.runsc.run(id, &["start", id], None, SHORT).await
        }
        .await;
        if let Err(e) = result {
            self.remove_sandbox(id).await;
            return Err(e);
        }
        Ok(())
    }

    /// Kills and forgets the sandbox, if there is one.
    async fn remove_sandbox(&self, id: &str) {
        let _ = self
            .runsc
            .run(id, &["delete", "--force", id], None, SHORT)
            .await;
    }
}

impl Runtime for Gvisor {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Gvisor
    }

    fn tiers(&self) -> Vec<Tier> {
        vec![Tier::Shared]
    }

    async fn adopt(&self, machines: &[Machine<'_>]) -> Result<()> {
        setup::bridge()
            .await
            .map_err(|e| RuntimeError::internal(format!("setting up the bridge: {e:#}")))?;
        {
            let mut nets = self.nets.lock().unwrap_or_else(|e| e.into_inner());
            for m in machines {
                nets.insert(m.spec.id.clone(), Net::of(*m));
            }
        }
        self.apply_firewall().await?;
        proxy::start(self.allowed.clone())
            .await
            .map_err(|e| RuntimeError::internal(format!("starting the SNI proxy: {e:#}")))
    }

    async fn create(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(machine).await
    }

    async fn start(&self, machine: Machine<'_>) -> Result<()> {
        self.boot(machine).await
    }

    async fn stop(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        // A moment to exit cleanly, then gone.
        if self
            .runsc
            .run(id, &["kill", id, "TERM"], None, SHORT)
            .await
            .is_ok()
        {
            for _ in 0..20 {
                let running = self
                    .runsc
                    .list()
                    .await
                    .map(|l| l.iter().any(|c| c.id == id && c.status == "running"))
                    .unwrap_or(false);
                if !running {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        self.remove_sandbox(id).await;
        Ok(())
    }

    async fn checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let dir = self.checkpoint_dir(id);
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(internal("making the checkpoint dir"))?;
        let image_path = format!("--image-path={}", dir.display());
        let result = self
            .runsc
            .run(
                id,
                &["checkpoint", &image_path, id],
                None,
                CHECKPOINT_TIMEOUT,
            )
            .await;
        if let Err(e) = result {
            let _ = tokio::fs::remove_dir_all(&dir).await;
            return Err(e);
        }
        self.remove_sandbox(id).await;
        tokio::fs::write(dir.join(COMPLETE), b"")
            .await
            .map_err(internal("marking the checkpoint"))?;
        Ok(())
    }

    async fn restore(&self, machine: Machine<'_>) -> Result<()> {
        let id = &machine.spec.id;
        let dir = self.checkpoint_dir(id);
        if !dir.join(COMPLETE).exists() {
            return Err(RuntimeError::internal("there's no complete checkpoint"));
        }
        self.remove_sandbox(id).await;
        let bundle = self.prepare(machine).await?;
        let overlay = self.machine_dir(id).join("overlay");
        let output = bundle.join("output.log");
        let boot = self.boot_options(&overlay, &output);
        let image_path = format!("--image-path={}", dir.display());
        let bundle_arg = format!("--bundle={}", bundle.display());
        let result = self
            .runsc
            .run(
                id,
                &["restore", "--detach", &image_path, &bundle_arg, id],
                Some(&boot),
                CHECKPOINT_TIMEOUT,
            )
            .await;
        if let Err(e) = result {
            self.remove_sandbox(id).await;
            return Err(e);
        }
        // The sandbox may still be reading the image in the background; the files go with the
        // next sleep, stop or delete. Without the marker the checkpoint no longer counts.
        let _ = tokio::fs::remove_file(dir.join(COMPLETE)).await;
        Ok(())
    }

    async fn drop_checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        match tokio::fs::remove_dir_all(self.checkpoint_dir(&machine.spec.id)).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(RuntimeError::internal(
                format!("removing the checkpoint: {e}"),
            )),
            _ => Ok(()),
        }
    }

    async fn delete(&self, machine: Machine<'_>) -> Result<()> {
        let (id, slot) = (machine.spec.id.as_str(), machine.slot);
        self.remove_sandbox(id).await;
        self.drop_checkpoint(machine).await?;
        setup::detach(id, slot).await;
        self.untrack(id).await?;
        let dir = self.machine_dir(id);
        disk::clear_quota(&dir.join("home"), slot).await;
        for path in [dir, self.bundle_dir(id)] {
            match tokio::fs::remove_dir_all(&path).await {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(RuntimeError::internal(format!(
                        "erasing {}: {e}",
                        path.display()
                    )));
                }
                _ => {}
            }
        }
        self.runsc.forget(id);
        Ok(())
    }

    async fn list(&self) -> Result<Vec<Observed>> {
        let mut observed: HashMap<String, Observed> = HashMap::new();
        for c in self.runsc.list().await? {
            let running = c.status == "running";
            observed.insert(
                c.id.clone(),
                Observed {
                    id: c.id,
                    running,
                    checkpoint: false,
                },
            );
        }
        let checkpoints = self.opts.data_dir.join("checkpoints");
        for entry in std::fs::read_dir(&checkpoints)
            .map_err(internal("listing checkpoints"))?
            .flatten()
        {
            if !entry.path().join(COMPLETE).exists() {
                continue;
            }
            let id = entry.file_name().to_string_lossy().into_owned();
            observed
                .entry(id.clone())
                .or_insert(Observed {
                    id,
                    running: false,
                    checkpoint: false,
                })
                .checkpoint = true;
        }
        Ok(observed.into_values().collect())
    }

    async fn usage(&self) -> Vec<SandboxUsage> {
        let Ok(listed) = self.runsc.list().await else {
            return vec![];
        };
        let mut out = Vec::new();
        for c in listed.into_iter().filter(|c| c.status == "running") {
            let (memory_bytes, cpu_total_ms) = match cgroup_stats(&c.id) {
                Some(stats) => stats,
                None => self.runsc.stats(&c.id).await.unwrap_or((0, 0)),
            };
            out.push(SandboxUsage {
                id: c.id,
                memory_bytes,
                cpu_total_ms,
            });
        }
        out
    }

    async fn host(&self) -> HostStats {
        usage::read_host(&self.opts.data_dir)
    }

    async fn disk_used(&self, machine: Machine<'_>) -> u64 {
        let home = self.machine_dir(&machine.spec.id).join("home");
        tokio::task::spawn_blocking(move || disk::used(&home))
            .await
            .unwrap_or(0)
    }
}

/// Memory and CPU (ms) from the sandbox's cgroup v2 files.
fn cgroup_stats(id: &str) -> Option<(u64, u64)> {
    let dir = Path::new("/sys/fs/cgroup").join(Gvisor::cgroup(id).trim_start_matches('/'));
    let memory = std::fs::read_to_string(dir.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let cpu = std::fs::read_to_string(dir.join("cpu.stat")).ok()?;
    let usec: u64 = cpu
        .lines()
        .find_map(|l| l.strip_prefix("usage_usec ")?.trim().parse().ok())?;
    Some((memory, usec / 1000))
}
