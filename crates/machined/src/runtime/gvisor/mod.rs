//! Machines as gVisor sandboxes, driven through `runsc` directly (no Docker, no containerd).
//!
//! On disk, per machine:
//! - `<data>/machines/<id>/home`: the home disk (uid 1000, an XFS project quota when possible);
//! - `<data>/machines/<id>/overlay`: the capped file behind writes outside home;
//! - `<data>/checkpoints/<id>`: a sleeping machine's memory (`complete` marks a usable one);
//!   uncompressed on hosts that move machines, so the last one can be sent ahead as a base;
//! - `<state>/bundles/<id>`: `config.json` (it holds env values, so it's in the state dir, 0600),
//!   `resolv.conf`, and the machine's output.

mod runsc;

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use machined_proto::{RuntimeKind, Tier};
use tracing::{info, warn};

use super::{HostStats, Machine, Observed, Result, Runtime, RuntimeError, SandboxUsage, running};
use crate::bundle;
use crate::image::registry::Registry;
use crate::network::fabric::Fabric;
use crate::network::{self, setup};
use crate::{disk, files, usage};
use runsc::{Boot, Runsc};

const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
const CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(600);
const SHORT: Duration = Duration::from_secs(30);
/// How long a sandbox may take to end by itself, or by runsc, before the kernel ends it.
const END_TIMEOUT: Duration = Duration::from_secs(10);
const COMPLETE: &str = "complete";

pub struct Options {
    pub state_dir: PathBuf,
    pub data_dir: PathBuf,
    /// The cap on each machine's writes outside home.
    pub overlay_bytes: u64,
    /// Checkpoints as raw pages (`--compression=none`), so a move can diff against them.
    pub uncompressed_checkpoints: bool,
}

pub struct Gvisor {
    opts: Options,
    runsc: Runsc,
    registry: Arc<Registry>,
    fabric: Arc<Fabric>,
    /// What the host said last, for when the pool takes its time.
    last_host: std::sync::Mutex<Option<HostStats>>,
}

fn internal(context: &str) -> impl Fn(std::io::Error) -> RuntimeError + '_ {
    move |e| RuntimeError::internal(format!("{context}: {e}"))
}

impl Gvisor {
    pub async fn new(
        opts: Options,
        fabric: Arc<Fabric>,
        registry: Arc<Registry>,
    ) -> anyhow::Result<Gvisor> {
        let runsc = Runsc::new(&opts.state_dir)?;
        for dir in ["machines", "checkpoints"] {
            std::fs::create_dir_all(opts.data_dir.join(dir))?;
        }
        files::private_dir(&opts.state_dir.join("bundles"))?;
        Ok(Gvisor {
            opts,
            runsc,
            registry,
            fabric,
            last_host: std::sync::Mutex::default(),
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
        crate::config::cgroup(id)
    }

    /// The home disk, made once with its quota.
    async fn home(&self, machine: Machine<'_>) -> Result<PathBuf> {
        let home = self.machine_dir(&machine.spec.id).join("home");
        if home.is_dir() {
            return Ok(home);
        }
        std::fs::create_dir_all(&home).map_err(internal("making the home disk"))?;
        let (uid, gid) = bundle::home_owner(machine.spec);
        std::os::unix::fs::chown(&home, Some(uid), Some(gid)).map_err(internal("chown home"))?;
        // A process that starts as root to switch users can't pass permissions: it goes through
        // the home (its working directory) as anyone does.
        let mode = if machine.spec.own_users.is_some() {
            0o711
        } else {
            0o750
        };
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(mode))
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
    async fn bundle(&self, machine: Machine<'_>) -> Result<PathBuf> {
        let id = &machine.spec.id;
        // The image, the home and the network don't wait on each other.
        let net = async {
            self.fabric.track(machine).await?;
            setup::attach(id, machine.slot, &network::port_net(machine))
                .await
                .map_err(|e| RuntimeError::internal(format!("setting up the network: {e:#}")))
        };
        let (pulled, home, ()) = tokio::try_join!(
            self.registry.pull(&machine.spec.image),
            self.home(machine),
            net
        )?;
        std::fs::create_dir_all(self.machine_dir(id).join("overlay"))
            .map_err(internal("making the overlay dir"))?;
        let bundle = self.bundle_dir(id);
        files::private_dir(&bundle).map_err(internal("making the bundle"))?;
        let resolv_conf = bundle.join("resolv.conf");
        let resolvers: String = self
            .fabric
            .dns()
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
        self.remove_sandbox(id).await?;
        let bundle = self.bundle(machine).await?;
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
            self.tune(machine);
            self.runsc.run(id, &["start", id], None, SHORT).await
        }
        .await;
        if let Err(e) = result {
            let _ = self.remove_sandbox(id).await;
            return Err(e);
        }
        Ok(())
    }

    /// `runsc checkpoint` into `dir`: raw pages when `uncompressed`, the sandbox kept running
    /// when `leave_running`.
    async fn save(
        &self,
        id: &str,
        dir: &Path,
        uncompressed: bool,
        leave_running: bool,
    ) -> Result<()> {
        let image_path = format!("--image-path={}", dir.display());
        let mut args = vec!["checkpoint", image_path.as_str()];
        if uncompressed {
            args.push("--compression=none");
        }
        if leave_running {
            args.push("--leave-running");
        }
        args.push(id);
        // Saving reads all of its memory back: held back at its soft limit, a machine short of
        // memory would take many times as long, and stand still for it.
        let high = crate::memory::cgroup_dir(&Self::cgroup(id)).join("memory.high");
        let was = std::fs::read_to_string(&high);
        let _ = std::fs::write(&high, "max");
        let saved = self.runsc.run(id, &args, None, CHECKPOINT_TIMEOUT).await;
        if let Ok(was) = was {
            // Gone with the sandbox, unless it goes on.
            let _ = std::fs::write(&high, was.trim());
        }
        saved.map(drop)
    }

    /// `runsc restore` from the image in `dir` into a fresh sandbox; `background` starts it
    /// while its pages still load.
    async fn restore_from(&self, machine: Machine<'_>, dir: &Path, background: bool) -> Result<()> {
        let id = &machine.spec.id;
        self.remove_sandbox(id).await?;
        let bundle = self.bundle(machine).await?;
        let overlay = self.machine_dir(id).join("overlay");
        let output = bundle.join("output.log");
        let boot = self.boot_options(&overlay, &output);
        let image_path = format!("--image-path={}", dir.display());
        let bundle_arg = format!("--bundle={}", bundle.display());
        let mut args = vec!["restore", "--detach"];
        if background {
            args.push("--background");
        }
        args.extend([image_path.as_str(), bundle_arg.as_str(), id.as_str()]);
        let result = self
            .runsc
            .run(id, &args, Some(&boot), CHECKPOINT_TIMEOUT)
            .await;
        if let Err(e) = result {
            let _ = self.remove_sandbox(id).await;
            return Err(e);
        }
        self.tune(machine);
        Ok(())
    }

    /// The machine's cgroup past what runsc sets from the bundle: `memory.high` under its
    /// limit, swap when the host has some, and its CPU weight (`crate::memory`). runsc makes
    /// the cgroup at `create` (or `restore`), before the sandbox runs the machine's processes.
    fn tune(&self, machine: Machine<'_>) {
        if let Err(e) = Self::tune_to(&machine.spec.id, machine.spec.size) {
            warn!(machine = %machine.spec.id, error = %e, "tuning the machine's cgroup");
        }
    }

    /// The machine's cgroup for `size`: `memory.max` first (so `memory.high` is never above
    /// it), then the rest of [`crate::memory::shared`].
    fn tune_to(id: &str, size: machined_proto::Size) -> std::io::Result<()> {
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let tuning = crate::memory::shared(size, crate::memory::host_swap(&meminfo));
        let dir = crate::memory::cgroup_dir(&Self::cgroup(id));
        std::fs::write(
            dir.join("memory.max"),
            crate::memory::memory_limit(size).to_string(),
        )?;
        crate::memory::apply(&dir, &tuning)
    }

    /// Kills and forgets the sandbox, if there is one. Fails when it's still there: whoever goes
    /// on as if it were gone gives its disk to another, or says it's stopped while it runs.
    async fn remove_sandbox(&self, id: &str) -> Result<()> {
        let delete = async || {
            let args = ["delete", "--force", id];
            self.runsc.run(id, &args, None, END_TIMEOUT).await
        };
        let Err(e) = delete().await else {
            return Ok(());
        };
        // runsc asks the sandbox first, and one out of memory may not answer: the kernel ends it.
        warn!(machine = %id, error = %e, "runsc doesn't end the sandbox: ending its processes");
        let dir = crate::memory::cgroup_dir(&Self::cgroup(id));
        if !crate::memory::end(&dir, SHORT).await {
            return Err(RuntimeError::internal(format!(
                "the machine's processes don't end: {e}"
            )));
        }
        // Now there's nobody left to ask, only runsc's own files.
        delete().await.map(drop)
    }
}

impl Runtime for Gvisor {
    fn kind(&self) -> RuntimeKind {
        RuntimeKind::Gvisor
    }

    fn tiers(&self) -> Vec<Tier> {
        vec![Tier::Shared]
    }

    async fn adopt(
        &self,
        machines: &[Machine<'_>],
        forwards: &HashMap<String, Ipv4Addr>,
    ) -> Result<()> {
        self.fabric.adopt(machines, forwards).await
    }

    async fn forward(&self, machine: Machine<'_>, via: Ipv4Addr) -> Result<()> {
        self.fabric.forward(machine, via).await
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
            .run(id, &["kill", id, "TERM"], None, END_TIMEOUT)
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
        self.remove_sandbox(id).await
    }

    async fn checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        let id = machine.spec.id.as_str();
        let dir = self.checkpoint_dir(id);
        files::clear_dir_async(&dir)
            .await
            .map_err(internal("clearing the checkpoint dir"))?;
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(internal("making the checkpoint dir"))?;
        let compression = self.opts.uncompressed_checkpoints;
        if let Err(e) = self.save(id, &dir, compression, false).await {
            let _ = files::clear_dir_async(&dir).await;
            return Err(e);
        }
        self.remove_sandbox(id).await?;
        tokio::fs::write(dir.join(COMPLETE), b"")
            .await
            .map_err(internal("marking the checkpoint"))?;
        Ok(())
    }

    async fn restore(&self, machine: Machine<'_>) -> Result<()> {
        let dir = self.checkpoint_dir(&machine.spec.id);
        // On a worker thread only through tokio::fs: the dir is on a lazy volume, whose reads
        // the kernel may need served before it answers.
        if !tokio::fs::try_exists(dir.join(COMPLETE))
            .await
            .unwrap_or(false)
        {
            return Err(RuntimeError::internal("there's no complete checkpoint"));
        }
        // Raw pages (lazy volumes) restore in the background: the machine runs while its memory
        // still loads, each page as it's touched or as the loader reaches it (docs/lazy.md).
        let background = self.opts.uncompressed_checkpoints;
        self.restore_from(machine, &dir, background).await?;
        // The sandbox may still be reading the image in the background; the files go with the
        // next sleep, stop or delete. Without the marker the checkpoint no longer counts.
        let _ = tokio::fs::remove_file(dir.join(COMPLETE)).await;
        Ok(())
    }

    async fn drop_checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        // With lazy volumes the dir is the checkpoint volume's mountpoint: emptied, not removed.
        files::clear_dir_async(&self.checkpoint_dir(&machine.spec.id))
            .await
            .map_err(internal("removing the checkpoint"))
    }

    async fn delete(&self, machine: Machine<'_>) -> Result<()> {
        let (id, slot) = (machine.spec.id.as_str(), machine.slot);
        self.remove_sandbox(id).await?;
        self.drop_checkpoint(machine).await?;
        let _ = tokio::fs::remove_dir(self.checkpoint_dir(id)).await;
        setup::detach(id, slot).await;
        self.fabric.untrack(id).await?;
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
        let running = running(&observed);
        let complete =
            super::checkpoints(&self.opts.data_dir.join("checkpoints"), &running, |dir| {
                dir.join(COMPLETE).exists()
            })
            .await
            .map_err(internal("listing checkpoints"))?;
        for id in complete {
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
            let (memory_bytes, cpu_total_ms) = match usage::cgroup_stats(&Self::cgroup(&c.id)) {
                Some(stats) => stats,
                None => self.runsc.stats(&c.id).await.unwrap_or((0, 0)),
            };
            let dir = crate::memory::cgroup_dir(&Self::cgroup(&c.id));
            let memory = crate::memory::signals(&dir);
            out.push(SandboxUsage {
                id: c.id,
                memory_bytes,
                cpu_total_ms,
                memory,
                cpu: crate::cpu::cgroup(&dir),
            });
        }
        out
    }

    async fn host(&self) -> HostStats {
        let dir = self.opts.data_dir.clone();
        let look = tokio::task::spawn_blocking(move || usage::read_host(&dir));
        let last = *self.last_host.lock().unwrap_or_else(|e| e.into_inner());
        let now = match last {
            // Asking the pool how full it is waits when it's busy; what it said last does.
            Some(last) => tokio::time::timeout(super::HOST_WITHIN, look)
                .await
                .ok()
                .and_then(|r| r.ok())
                .unwrap_or_else(|| usage::read_host_but_disk(last)),
            None => look
                .await
                .unwrap_or_else(|_| usage::read_host(&self.opts.data_dir)),
        };
        *self.last_host.lock().unwrap_or_else(|e| e.into_inner()) = Some(now);
        now
    }

    async fn disk_used(&self, machine: Machine<'_>) -> u64 {
        let home = self.machine_dir(&machine.spec.id).join("home");
        tokio::task::spawn_blocking(move || disk::used(&home))
            .await
            .unwrap_or(0)
    }

    async fn warm(&self, image: &str, _tier: Option<Tier>) -> Result<()> {
        self.registry.pull(image).await.map(drop)
    }

    fn warm_images(&self) -> Vec<String> {
        self.registry.ready()
    }

    async fn evict_images(&self, keep: std::collections::HashSet<String>, pressed: bool) -> usize {
        self.registry
            .evict(|| keep, super::KEEP_COLD, pressed)
            .await
    }

    async fn prepare(&self, machine: Machine<'_>) -> Result<()> {
        self.registry.pull(&machine.spec.image).await?;
        self.fabric.track(machine).await
    }

    async fn image(&self, machine: Machine<'_>, dir: &Path, leave_running: bool) -> Result<()> {
        let id = machine.spec.id.as_str();
        self.save(id, dir, true, leave_running).await?;
        if !leave_running {
            self.remove_sandbox(id).await?;
        }
        Ok(())
    }

    async fn restore_image(&self, machine: Machine<'_>, dir: &Path) -> Result<()> {
        self.restore_from(machine, dir, true).await
    }

    /// The last sleep's checkpoint, while a restore left it (until the next sleep or stop),
    /// when it's raw pages.
    async fn last_image(&self, machine: Machine<'_>) -> Option<(PathBuf, std::time::SystemTime)> {
        if !self.opts.uncompressed_checkpoints {
            return None;
        }
        let dir = self.checkpoint_dir(&machine.spec.id);
        // An image is there only with its state file (a fresh volume holds `lost+found`).
        let modified = tokio::fs::metadata(dir.join("checkpoint.img"))
            .await
            .ok()?
            .modified()
            .ok()?;
        Some((dir, modified))
    }

    async fn cpu_ms(&self, machine: Machine<'_>) -> Option<u64> {
        usage::cgroup_stats(&Self::cgroup(&machine.spec.id)).map(|(_, cpu)| cpu)
    }

    /// At its limit the host's OOM killer ends the whole sandbox (gVisor kills nothing inside
    /// first); the cgroup counts it until the sandbox is removed, and it's made afresh at
    /// every boot.
    /// A sandbox's memory is its cgroup's limit, so growing it is raising that. (The sentry's
    /// own idea of the total, `/proc/meminfo` inside, stays what it booted with until a cold
    /// boot.)
    async fn resize(&self, machine: Machine<'_>, memory_mb: u64) -> Result<()> {
        let mut size = machine.spec.size;
        size.memory_mb = memory_mb;
        Self::tune_to(&machine.spec.id, size)
            .map_err(|e| RuntimeError::internal(format!("raising the machine's memory limit: {e}")))
    }

    async fn out_of_memory(&self, machine: Machine<'_>) -> Option<String> {
        let dir = crate::memory::cgroup_dir(&Self::cgroup(&machine.spec.id));
        let signals = crate::memory::signals(&dir)?;
        // Its swap is empty once it's dead: what it was allowed says whether it had any.
        let swap_mib = std::fs::read_to_string(dir.join("memory.swap.max"))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0)
            >> 20;
        (signals.oom_kills > 0).then(|| {
            format!(
                "out of memory: the machine used all of its {} MiB of memory{}, and the host's \
                 OOM killer ended its sandbox (every process in it: gVisor ends none on its own)",
                machine.spec.size.memory_mb,
                if swap_mib > 0 {
                    format!(" and {swap_mib} MiB of swap")
                } else {
                    String::new()
                },
            )
        })
    }
}
