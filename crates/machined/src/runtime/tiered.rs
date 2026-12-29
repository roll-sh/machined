//! One host, two runtimes: `shared` machines on one (gVisor), `vm` machines on the other
//! (Cloud Hypervisor) when the host runs that tier. Every call goes to the runtime of the
//! machine's tier; a tier without a runtime is refused by the agent before it gets here
//! ([`Runtime::tiers`]), and refused here again rather than run on the other one.

use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;
use std::path::Path;

use machined_proto::{ErrorCode, RuntimeKind, Tier};

use super::{HostStats, Machine, Observed, Result, Runtime, RuntimeError, SandboxUsage};

pub struct Tiered<S, V> {
    shared: S,
    vm: Option<V>,
}

impl<S: Runtime, V: Runtime> Tiered<S, V> {
    pub fn new(shared: S, vm: Option<V>) -> Tiered<S, V> {
        Tiered { shared, vm }
    }

    pub fn shared(&self) -> &S {
        &self.shared
    }

    pub fn vm(&self) -> Option<&V> {
        self.vm.as_ref()
    }

    fn vm_or_refuse(&self) -> Result<&V> {
        self.vm.as_ref().ok_or_else(|| {
            RuntimeError::new(ErrorCode::NoCapacity, "this host doesn't run vm machines")
        })
    }
}

/// Runs `$call` on the runtime of `$machine`'s tier.
macro_rules! on_tier {
    ($self:ident, $machine:expr, |$rt:ident| $call:expr) => {
        match $machine.spec.tier {
            Tier::Shared => {
                let $rt = &$self.shared;
                $call.await
            }
            Tier::Vm => {
                let $rt = $self.vm_or_refuse()?;
                $call.await
            }
        }
    };
}

impl<S: Runtime, V: Runtime> Runtime for Tiered<S, V> {
    fn kind(&self) -> RuntimeKind {
        self.shared.kind()
    }

    fn tiers(&self) -> Vec<Tier> {
        let mut tiers = vec![Tier::Shared];
        if self.vm.is_some() {
            tiers.push(Tier::Vm);
        }
        tiers
    }

    async fn adopt(
        &self,
        machines: &[Machine<'_>],
        forwards: &HashMap<String, Ipv4Addr>,
    ) -> Result<()> {
        // Both see every machine: the firewall they share is rendered from all of them at once.
        self.shared.adopt(machines, forwards).await?;
        if let Some(vm) = &self.vm {
            vm.adopt(machines, forwards).await?;
        }
        Ok(())
    }

    async fn forward(&self, machine: Machine<'_>, via: Ipv4Addr) -> Result<()> {
        on_tier!(self, machine, |rt| rt.forward(machine, via))
    }

    async fn create(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.create(machine))
    }

    async fn start(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.start(machine))
    }

    async fn stop(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.stop(machine))
    }

    async fn checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.checkpoint(machine))
    }

    async fn restore(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.restore(machine))
    }

    async fn drop_checkpoint(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.drop_checkpoint(machine))
    }

    async fn delete(&self, machine: Machine<'_>) -> Result<()> {
        match machine.spec.tier {
            Tier::Shared => self.shared.delete(machine).await,
            // A vm machine on a host that no longer runs the tier (the flag was turned off) has
            // nothing running; its files stay for an operator.
            Tier::Vm => match &self.vm {
                Some(vm) => vm.delete(machine).await,
                None => Ok(()),
            },
        }
    }

    /// Both runtimes' machines; one id seen by both (they share the checkpoints dir) is merged.
    async fn list(&self) -> Result<Vec<Observed>> {
        let mut all = self.shared.list().await?;
        if let Some(vm) = &self.vm {
            all.extend(vm.list().await?);
        }
        let mut merged: HashMap<String, Observed> = HashMap::new();
        for o in all {
            merged
                .entry(o.id.clone())
                .and_modify(|m| {
                    m.running |= o.running;
                    m.checkpoint |= o.checkpoint;
                })
                .or_insert(o);
        }
        Ok(merged.into_values().collect())
    }

    async fn usage(&self) -> Vec<SandboxUsage> {
        let mut usage = self.shared.usage().await;
        if let Some(vm) = &self.vm {
            usage.extend(vm.usage().await);
        }
        usage
    }

    async fn host(&self) -> HostStats {
        self.shared.host().await
    }

    async fn prepare(&self, machine: Machine<'_>) -> Result<()> {
        on_tier!(self, machine, |rt| rt.prepare(machine))
    }

    async fn image(&self, machine: Machine<'_>, dir: &Path, leave_running: bool) -> Result<()> {
        on_tier!(self, machine, |rt| rt.image(machine, dir, leave_running))
    }

    async fn last_image(
        &self,
        machine: Machine<'_>,
    ) -> Option<(std::path::PathBuf, std::time::SystemTime)> {
        match (machine.spec.tier, &self.vm) {
            (Tier::Shared, _) => self.shared.last_image(machine).await,
            (Tier::Vm, Some(vm)) => vm.last_image(machine).await,
            (Tier::Vm, None) => None,
        }
    }

    async fn restore_image(&self, machine: Machine<'_>, dir: &Path) -> Result<()> {
        on_tier!(self, machine, |rt| rt.restore_image(machine, dir))
    }

    async fn migrate_send(&self, machine: Machine<'_>, socket: &Path) -> Result<()> {
        on_tier!(self, machine, |rt| rt.migrate_send(machine, socket))
    }

    async fn migrate_receive(&self, machine: Machine<'_>, socket: &Path) -> Result<()> {
        on_tier!(self, machine, |rt| rt.migrate_receive(machine, socket))
    }

    async fn paused(&self, machine: Machine<'_>) -> bool {
        match (machine.spec.tier, &self.vm) {
            (Tier::Vm, Some(vm)) => vm.paused(machine).await,
            _ => false,
        }
    }

    async fn cpu_ms(&self, machine: Machine<'_>) -> Option<u64> {
        match (machine.spec.tier, &self.vm) {
            (Tier::Vm, Some(vm)) => vm.cpu_ms(machine).await,
            (Tier::Vm, None) => None,
            (Tier::Shared, _) => self.shared.cpu_ms(machine).await,
        }
    }

    async fn resize(&self, machine: Machine<'_>, memory_mb: u64) -> Result<()> {
        match (machine.spec.tier, &self.vm) {
            (Tier::Vm, Some(vm)) => vm.resize(machine, memory_mb).await,
            (Tier::Vm, None) => Err(RuntimeError::new(
                machined_proto::ErrorCode::NoCapacity,
                "this host doesn't run vm machines",
            )),
            (Tier::Shared, _) => self.shared.resize(machine, memory_mb).await,
        }
    }

    async fn grow_disk(&self, machine: Machine<'_>) -> Result<()> {
        match (machine.spec.tier, &self.vm) {
            (Tier::Vm, Some(vm)) => vm.grow_disk(machine).await,
            (Tier::Vm, None) => Ok(()),
            (Tier::Shared, _) => self.shared.grow_disk(machine).await,
        }
    }

    async fn out_of_memory(&self, machine: Machine<'_>) -> Option<String> {
        match (machine.spec.tier, &self.vm) {
            (Tier::Vm, Some(vm)) => vm.out_of_memory(machine).await,
            (Tier::Vm, None) => None,
            (Tier::Shared, _) => self.shared.out_of_memory(machine).await,
        }
    }

    async fn disk_used(&self, machine: Machine<'_>) -> u64 {
        match (machine.spec.tier, &self.vm) {
            (Tier::Vm, Some(vm)) => vm.disk_used(machine).await,
            (Tier::Vm, None) => 0,
            (Tier::Shared, _) => self.shared.disk_used(machine).await,
        }
    }

    fn guest_bridge(&self) -> bool {
        self.vm.as_ref().is_some_and(|vm| vm.guest_bridge())
    }

    async fn warm(&self, image: &str, tier: Option<Tier>) -> Result<()> {
        match tier {
            Some(Tier::Vm) => self.vm_or_refuse()?.warm(image, tier).await,
            Some(Tier::Shared) | None => self.shared.warm(image, Some(Tier::Shared)).await,
        }
    }

    fn warm_images(&self) -> Vec<String> {
        // The runtimes may share one image cache: each image once.
        let mut images = self.shared.warm_images();
        if let Some(vm) = &self.vm {
            for image in vm.warm_images() {
                if !images.contains(&image) {
                    images.push(image);
                }
            }
        }
        images.truncate(machined_proto::MAX_WARM);
        images
    }

    async fn evict_images(&self, keep: HashSet<String>, pressed: bool) -> usize {
        let mut evicted = 0;
        if let Some(vm) = &self.vm {
            evicted += vm.evict_images(keep.clone(), pressed).await;
        }
        evicted + self.shared.evict_images(keep, pressed).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use machined_proto::{Env, MachineSpec, NetworkPolicy, Size};

    use super::*;
    use crate::runtime::fake::{Fake, Op};

    fn spec(id: &str, tier: Tier) -> MachineSpec {
        MachineSpec {
            id: id.into(),
            image: "alpine@sha256:00".into(),
            size: Size {
                vcpus: 1,
                memory_mb: 256,
                disk_gb: 1,
            },
            tier,
            env: Env::default(),
            command: vec![],
            home: "/home/roll".into(),
            metadata: BTreeMap::new(),
            network: NetworkPolicy::Public,
            own_users: None,
            root: false,
            spare: false,
            address: None,
            generation: 1,
        }
    }

    #[tokio::test]
    async fn each_tier_runs_on_its_own_runtime() {
        let rt = Tiered::new(Fake::new(), Some(Fake::new()));
        assert_eq!(rt.tiers(), vec![Tier::Shared, Tier::Vm]);
        let (shared, vm) = (spec("m_s", Tier::Shared), spec("m_v", Tier::Vm));
        let on = |spec| Machine { spec, slot: 2 };
        rt.create(on(&shared)).await.unwrap();
        rt.create(on(&vm)).await.unwrap();
        rt.checkpoint(on(&vm)).await.unwrap();
        assert_eq!(rt.shared().calls(Op::Create), 1);
        assert_eq!(rt.vm().unwrap().calls(Op::Create), 1);
        assert_eq!(rt.shared().calls(Op::Checkpoint), 0);
        assert!(rt.shared().running("m_s") && !rt.vm().unwrap().running("m_s"));
        let mut listed = rt.list().await.unwrap();
        listed.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(
            listed
                .iter()
                .map(|o| (o.id.as_str(), o.running, o.checkpoint))
                .collect::<Vec<_>>(),
            vec![("m_s", true, false), ("m_v", false, true)]
        );
    }

    #[tokio::test]
    async fn without_a_vm_runtime_a_vm_is_refused_not_run_elsewhere() {
        let rt: Tiered<Fake, Fake> = Tiered::new(Fake::new(), None);
        assert_eq!(rt.tiers(), vec![Tier::Shared]);
        let vm = spec("m_v", Tier::Vm);
        let e = rt.create(Machine { spec: &vm, slot: 2 }).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::NoCapacity);
        assert_eq!(rt.shared().calls(Op::Create), 0);
    }
}
