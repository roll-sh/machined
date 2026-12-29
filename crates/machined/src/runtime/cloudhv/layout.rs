//! Where a VM's files live, and the command lines and config that boot it. No I/O.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use machined_init::{
    CONFIG_SERIAL, GuestConfig, HOME_SERIAL, REPORT_PORT, ROOT_SERIAL, SCRATCH_SERIAL, SWAP_SERIAL,
};

use crate::bundle::{self, GID, UID};
use crate::image::ImageConfig;
use crate::network;
use crate::runtime::{Machine, VM_OVERHEAD_MIB};

#[derive(Clone, Debug)]
pub struct Layout {
    pub state: PathBuf,
    pub data: PathBuf,
}

impl Layout {
    /// Cloud Hypervisor's options are comma-separated `key=value` lists, so no path may hold
    /// a comma or an `=`; machine ids can't, and the dirs are checked here once.
    pub fn new(state: PathBuf, data: PathBuf) -> Result<Layout, String> {
        for dir in [&state, &data] {
            let s = dir.to_string_lossy();
            if s.contains(',') || s.contains('=') {
                return Err(format!(
                    "{s}: Cloud Hypervisor can't take a path with a comma or ="
                ));
            }
        }
        Ok(Layout { state, data })
    }

    /// Per machine, in the state dir (0700): the config disk, API socket, pid and console.
    pub fn vm_dir(&self, id: &str) -> PathBuf {
        self.state.join("vm").join(id)
    }

    pub fn config_disk(&self, id: &str) -> PathBuf {
        self.vm_dir(id).join("config.img")
    }

    pub fn api_socket(&self, id: &str) -> PathBuf {
        self.vm_dir(id).join("api.sock")
    }

    /// The VM's vsock device: Cloud Hypervisor connects a guest's connection to port `p` to
    /// the UNIX socket `<this>_<p>`.
    pub fn vsock(&self, id: &str) -> PathBuf {
        self.vm_dir(id).join("vsock.sock")
    }

    /// Where machined listens for the guest's memory reports.
    pub fn reports(&self, id: &str) -> PathBuf {
        self.vm_dir(id).join(format!("vsock.sock_{REPORT_PORT}"))
    }

    pub fn pid_file(&self, id: &str) -> PathBuf {
        self.vm_dir(id).join("pid")
    }

    /// The guest's own output (its console). It may print anything, env values included.
    pub fn console(&self, id: &str) -> PathBuf {
        self.vm_dir(id).join("console.log")
    }

    pub fn logs(&self) -> PathBuf {
        self.state.join("vm-logs")
    }

    /// The VMM's log: errors come from here, never from the console.
    pub fn log(&self, id: &str) -> PathBuf {
        self.logs().join(format!("{id}.log"))
    }

    pub fn machine_dir(&self, id: &str) -> PathBuf {
        self.data.join("machines").join(id)
    }

    pub fn home_disk(&self, id: &str) -> PathBuf {
        self.machine_dir(id).join("home.ext4")
    }

    pub fn scratch_disk(&self, id: &str) -> PathBuf {
        self.machine_dir(id).join("scratch.ext4")
    }

    /// The guest's swap disk: a sparse file the size of its memory (fresh at every cold boot),
    /// or with lazy volumes a link to its `swap` volume.
    pub fn swap_disk(&self, id: &str) -> PathBuf {
        self.machine_dir(id).join("swap.img")
    }

    pub fn snapshot(&self, id: &str) -> PathBuf {
        self.data.join("checkpoints").join(id)
    }

    pub fn initramfs(&self) -> PathBuf {
        self.data.join("vm").join("initramfs.cpio")
    }
}

/// `/machined/<id>`: the VMM's cgroup, capped at the VM's memory plus [`VM_OVERHEAD_MIB`].
pub fn cgroup(id: &str) -> String {
    crate::config::cgroup(id)
}

pub fn memory_max(machine: Machine<'_>) -> u64 {
    memory_max_for(machine.spec.size.memory_mb)
}

pub fn memory_max_for(memory_mb: u64) -> u64 {
    (memory_mb + VM_OVERHEAD_MIB) << 20
}

/// How much memory a VM can be given live past what it boots with, as a multiple of that
/// (virtio-mem): it can grow to four times its size without a restart. The guest onlines what's
/// plugged with the auto-movable policy, which keeps movable memory within the kernel's 3:1.
pub const HOTPLUG_FACTOR: u64 = 3;

/// The guest kernel's command line: the console, no reboot loop on a panic (the VMM exits on
/// a reset), and the network (`ip=`, which the kernel sets up itself; the resolvers land in
/// `/proc/net/pnp`, which init copies to resolv.conf): the machine's fleet address, or its
/// slot's.
pub fn kernel_cmdline(net: &network::PortNet, dns: &[Ipv4Addr]) -> String {
    let mask = Ipv4Addr::from(u32::MAX << (32 - u32::from(net.prefix)));
    let mut ip = format!("ip={}::{}:{mask}::eth0:off", net.addr, net.gateway);
    for resolver in dns.iter().take(2) {
        ip.push_str(&format!(":{resolver}"));
    }
    format!(
        "console=hvc0 quiet panic=-1 memhp_default_state=online \
         memory_hotplug.online_policy=auto-movable {ip}"
    )
}

pub struct Boot<'a> {
    pub layout: &'a Layout,
    pub machine: Machine<'a>,
    pub kernel: &'a Path,
    pub rootfs_image: &'a Path,
    pub dns: &'a [Ipv4Addr],
    /// Whether the VM has a swap disk ([`Layout::swap_disk`]).
    pub swap: bool,
    /// Its memory is mergeable by the host's KSM.
    pub ksm: bool,
}

/// The balloon: never inflated by machined (`size=0`), it only carries the guest's free page
/// reports, so memory the guest frees goes back to the host (the VMM's `memory.current`, what
/// placement counts, falls with it); it deflates on the guest's OOM should it ever be
/// inflated.
pub const BALLOON: &str = "size=0,deflate_on_oom=on,free_page_reporting=on";

/// The rate a spare machine's own disks share ([`machined_proto::MachineSpec::spare`]), per vCPU:
/// what they read and write, and how many times (a sync counts as one).
pub const SPARE_BYTES_PER_SEC: u64 = 50 << 20;
pub const SPARE_OPS_PER_SEC: u64 = 2_000;
const SPARE_DISKS: &str = "spare";

fn spare_disks(vcpus: u32) -> String {
    let vcpus = u64::from(vcpus.max(1));
    format!(
        "id={SPARE_DISKS},bw_size={},bw_refill_time=1000,ops_size={},ops_refill_time=1000",
        vcpus * SPARE_BYTES_PER_SEC,
        vcpus * SPARE_OPS_PER_SEC
    )
}

fn path(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}

/// What every VMM is started with: its API socket. It logs to its stderr, which machined
/// points at [`Layout::log`] (one writer, so the log and its exit errors never interleave).
fn vmm_args(layout: &Layout, id: &str) -> Vec<String> {
    vec![
        "--api-socket".into(),
        format!("path={}", path(&layout.api_socket(id))),
    ]
}

/// A VMM with no VM, to receive one by migration.
pub fn vmm_only_args(layout: &Layout, id: &str) -> Vec<String> {
    vmm_args(layout, id)
}

/// `cloud-hypervisor` arguments for a cold boot. Nothing here is secret: env values are on the
/// config disk only, never on a command line.
pub fn boot_args(boot: &Boot<'_>) -> Vec<String> {
    let (layout, spec) = (boot.layout, boot.machine.spec);
    let net = network::port_net(boot.machine);
    let id = spec.id.as_str();
    let mut args = vmm_args(layout, id);
    let disk = |p: &Path, serial: &str, readonly: bool| {
        let ro = if readonly { ",readonly=on" } else { "" };
        // Cloud Hypervisor (v55) wants the image type spelled out.
        format!("path={},image_type=raw{ro},serial={serial}", path(p))
    };
    // The machine's own disks past the host's page cache: the guest keeps what it reads in its
    // memory already, and the host's copy of the same counted as the machine's too.
    let limit = if spec.spare {
        format!(",rate_limit_group={SPARE_DISKS}")
    } else {
        String::new()
    };
    let own = |p: &Path, serial: &str| format!("{},direct=on{limit}", disk(p, serial, false));
    args.extend([
        "--kernel".into(),
        path(boot.kernel),
        "--initramfs".into(),
        path(&layout.initramfs()),
        "--cmdline".into(),
        kernel_cmdline(&net, boot.dns),
        "--cpus".into(),
        format!("boot={}", spec.size.vcpus),
        "--memory".into(),
        format!(
            "size={}M,hotplug_method=virtio-mem,hotplug_size={}M{}",
            spec.size.memory_mb,
            spec.size.memory_mb * HOTPLUG_FACTOR,
            if boot.ksm { ",mergeable=on" } else { "" }
        ),
        "--balloon".into(),
        BALLOON.into(),
        "--disk".into(),
        disk(boot.rootfs_image, ROOT_SERIAL, true),
        own(&layout.scratch_disk(id), SCRATCH_SERIAL),
        own(&layout.home_disk(id), HOME_SERIAL),
        disk(&layout.config_disk(id), CONFIG_SERIAL, true),
    ]);
    if boot.swap {
        args.push(own(&layout.swap_disk(id), SWAP_SERIAL));
    }
    if spec.spare {
        args.extend(["--rate-limit-group".into(), spare_disks(spec.size.vcpus)]);
    }
    args.extend([
        "--vsock".into(),
        format!("cid=3,socket={}", path(&layout.vsock(id))),
        "--net".into(),
        format!("tap={},mac={}", network::tap_for(boot.machine), net.mac),
        "--console".into(),
        format!("file={}", path(&layout.console(id))),
        "--serial".into(),
        "off".into(),
        "--rng".into(),
        "src=/dev/urandom".into(),
        "--guest-reset-action".into(),
        "exit-vmm".into(),
    ]);
    args
}

/// `cloud-hypervisor` arguments to restore a snapshot: the VM's config (disks, TAP, sizes)
/// comes from the snapshot itself; it's resumed through the API once restored.
pub fn restore_args(layout: &Layout, id: &str) -> Vec<String> {
    let mut args = vmm_args(layout, id);
    args.extend([
        "--restore".into(),
        format!("source_url=file://{}", path(&layout.snapshot(id))),
    ]);
    args
}

/// What the guest's init runs: the image's or the spec's command, as uid 1000 (or root with only
/// what switching users takes, [`machined_proto::MachineSpec::own_users`], or root outright,
/// [`machined_proto::MachineSpec::root`]), with the same env a sandbox gets.
pub fn guest_config(machine: Machine<'_>, image: &ImageConfig) -> Result<GuestConfig, String> {
    let spec = machine.spec;
    let root = spec.root || spec.own_users.is_some();
    Ok(GuestConfig {
        hostname: spec.id.clone(),
        home: spec.home.clone(),
        uid: if root { 0 } else { UID },
        gid: if root { 0 } else { GID },
        switches_users: spec.own_users.is_some(),
        command: bundle::args(spec, image)?,
        env: bundle::env_pairs(spec, image),
    })
}

/// Writes the config disk, 0600 in the machine's private dir in the state dir: the only file
/// on the host that holds the VM's env values.
pub fn write_config_disk(layout: &Layout, id: &str, config: &GuestConfig) -> std::io::Result<()> {
    let disk = machined_init::encode(config).map_err(std::io::Error::other)?;
    crate::files::private_dir(&layout.state.join("vm"))?;
    crate::files::private_dir(&layout.vm_dir(id))?;
    crate::files::write_private(&layout.config_disk(id), &disk)
}

/// What went wrong, from the VMM's log (what it writes to stderr, never the guest's
/// console): the chain of errors it exits with, or else the last error it logged.
pub fn vmm_error(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    let chain: Vec<&str> = lines
        .iter()
        .rposition(|l| l.contains("chain of errors"))
        .map(|at| {
            lines[at + 1..]
                .iter()
                .map_while(|l| {
                    let (n, message) = l.trim().split_once(": ")?;
                    n.parse::<u32>().is_ok().then_some(message)
                })
                .collect()
        })
        .unwrap_or_default();
    let message = if chain.is_empty() {
        lines
            .iter()
            .rev()
            .find(|l| l.contains("ERROR") || l.contains("Error") || l.contains("error"))
            .or(lines.last())
            .map(|l| l.split_once(" -- ").map_or(*l, |(_, m)| m))
            .unwrap_or("no log")
            .to_string()
    } else {
        chain.join(": ")
    };
    let start = message.len().saturating_sub(600);
    let start = (start..message.len())
        .find(|&i| message.is_char_boundary(i))
        .unwrap_or(0);
    message[start..].to_string()
}

/// Bytes the tree's files take on an ext4 (their length in whole 4 KiB blocks, a block for a
/// directory or a symlink) and how many entries it has, never following symlinks. Not the blocks
/// they take here: a host's pool compresses, so those say less than what mkfs writes.
pub fn rootfs_contents(root: &Path) -> (u64, u64) {
    let (mut bytes, mut entries) = (0u64, 0u64);
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(read) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in read.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            entries += 1;
            let blocks = if meta.is_file() {
                meta.len().div_ceil(4096)
            } else {
                1
            };
            bytes = bytes.saturating_add(blocks.saturating_mul(4096));
            if meta.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    (bytes, entries)
}

/// How big the read-only ext4 of an image's rootfs is, from the bytes its files take and how
/// many entries it has: room for ext4's own metadata and an inode for every entry.
pub fn rootfs_image_size(used_bytes: u64, entries: u64) -> (u64, u64) {
    let inodes = entries + entries / 4 + 1024;
    let bytes = used_bytes + used_bytes / 8 + inodes * 256 + (64 << 20);
    (bytes.next_multiple_of(1 << 20), inodes)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use std::os::unix::fs::PermissionsExt;

    use machined_proto::{Env, MachineSpec, NetworkPolicy, Size, Tier};

    use super::*;

    const SECRET: &str = "s3cr3t-vm-env";

    fn spec() -> MachineSpec {
        MachineSpec {
            id: "m_vm".into(),
            image: "alpine@sha256:00".into(),
            size: Size {
                vcpus: 2,
                memory_mb: 4096,
                disk_gb: 8,
            },
            tier: Tier::Vm,
            env: Env(BTreeMap::from([("TOKEN".into(), SECRET.into())])),
            command: vec!["/bin/sh".into(), "-c".into(), "sleep 1".into()],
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

    fn layout() -> Layout {
        Layout::new("/var/lib/machined".into(), "/srv/machined".into()).unwrap()
    }

    fn value_after<'a>(args: &'a [String], flag: &str) -> &'a str {
        let i = args.iter().position(|a| a == flag).unwrap();
        &args[i + 1]
    }

    #[test]
    fn boot_args_size_the_vm_and_attach_its_disks_and_tap() {
        let (layout, spec) = (layout(), spec());
        let args = boot_args(&Boot {
            layout: &layout,
            machine: Machine {
                spec: &spec,
                slot: 258,
            },
            kernel: Path::new("/usr/local/lib/machined/vmlinux"),
            rootfs_image: Path::new("/srv/machined/images/ab/rootfs.ext4"),
            dns: &[Ipv4Addr::new(1, 1, 1, 1), Ipv4Addr::new(8, 8, 8, 8)],
            swap: true,
            ksm: false,
        });
        assert_eq!(value_after(&args, "--cpus"), "boot=2");
        assert_eq!(
            value_after(&args, "--memory"),
            "size=4096M,hotplug_method=virtio-mem,hotplug_size=12288M"
        );
        assert_eq!(
            value_after(&args, "--balloon"),
            "size=0,deflate_on_oom=on,free_page_reporting=on",
            "free memory goes back to the host"
        );
        assert_eq!(
            value_after(&args, "--api-socket"),
            "path=/var/lib/machined/vm/m_vm/api.sock"
        );
        assert!(!args.iter().any(|a| a == "--log-file"), "it logs to stderr");
        assert_eq!(
            value_after(&args, "--kernel"),
            "/usr/local/lib/machined/vmlinux"
        );
        assert_eq!(
            value_after(&args, "--initramfs"),
            "/srv/machined/vm/initramfs.cpio"
        );
        assert_eq!(
            value_after(&args, "--cmdline"),
            "console=hvc0 quiet panic=-1 memhp_default_state=online \
             memory_hotplug.online_policy=auto-movable \
             ip=10.200.1.2::10.200.0.1:255.255.0.0::eth0:off:1.1.1.1:8.8.8.8"
        );
        let i = args.iter().position(|a| a == "--disk").unwrap();
        assert_eq!(
            args[i + 1..i + 6],
            [
                "path=/srv/machined/images/ab/rootfs.ext4,image_type=raw,readonly=on,serial=machined-root",
                "path=/srv/machined/machines/m_vm/scratch.ext4,image_type=raw,serial=machined-scratch,direct=on",
                "path=/srv/machined/machines/m_vm/home.ext4,image_type=raw,serial=machined-home,direct=on",
                "path=/var/lib/machined/vm/m_vm/config.img,image_type=raw,readonly=on,serial=machined-config",
                "path=/srv/machined/machines/m_vm/swap.img,image_type=raw,serial=machined-swap,direct=on",
            ]
        );
        assert_eq!(
            value_after(&args, "--vsock"),
            "cid=3,socket=/var/lib/machined/vm/m_vm/vsock.sock"
        );
        assert_eq!(
            value_after(&args, "--net"),
            "tap=mt258,mac=52:54:0a:c8:01:02"
        );
        assert_eq!(
            value_after(&args, "--console"),
            "file=/var/lib/machined/vm/m_vm/console.log"
        );
        assert_eq!(value_after(&args, "--guest-reset-action"), "exit-vmm");
        // Env values never go on a command line (ps shows it to every user on the host).
        assert!(!args.join(" ").contains(SECRET));
    }

    #[test]
    fn a_spare_machines_own_disks_share_one_rate() {
        let layout = layout();
        let boot = |spec: &MachineSpec| {
            boot_args(&Boot {
                layout: &layout,
                machine: Machine { spec, slot: 1 },
                kernel: Path::new("/k"),
                rootfs_image: Path::new("/r"),
                dns: &[],
                swap: true,
                ksm: false,
            })
        };
        let limited = |args: &[String]| {
            args.iter()
                .filter(|a| a.ends_with(",rate_limit_group=spare"))
                .count()
        };
        let args = boot(&MachineSpec {
            spare: true,
            ..spec()
        });
        assert_eq!(
            value_after(&args, "--rate-limit-group"),
            "id=spare,bw_size=104857600,bw_refill_time=1000,ops_size=4000,ops_refill_time=1000"
        );
        assert_eq!(limited(&args), 3, "scratch, home and swap");
        let args = boot(&spec());
        assert!(!args.iter().any(|a| a == "--rate-limit-group"));
        assert_eq!(limited(&args), 0);
    }

    #[test]
    fn restore_args_take_everything_from_the_snapshot() {
        assert_eq!(
            restore_args(&layout(), "m_vm"),
            [
                "--api-socket",
                "path=/var/lib/machined/vm/m_vm/api.sock",
                "--restore",
                "source_url=file:///srv/machined/checkpoints/m_vm",
            ]
        );
    }

    #[test]
    fn the_cmdline_takes_up_to_two_resolvers() {
        let mut spec = spec();
        let slot = Machine {
            spec: &spec,
            slot: 2,
        };
        let net = network::port_net(slot);
        assert!(
            kernel_cmdline(&net, &[]).ends_with("ip=10.200.0.2::10.200.0.1:255.255.0.0::eth0:off")
        );
        let three = [Ipv4Addr::new(1, 1, 1, 1); 3];
        assert!(kernel_cmdline(&net, &three).ends_with(":off:1.1.1.1:1.1.1.1"));
        // A fleet address is the same wherever the VM runs, with the fleet's gateway.
        spec.address = Some("10.64.3.9".into());
        let fleet = network::port_net(Machine {
            spec: &spec,
            slot: 2,
        });
        assert!(
            kernel_cmdline(&fleet, &[]).ends_with("ip=10.64.3.9::10.64.0.1:255.192.0.0::eth0:off")
        );
    }

    #[test]
    fn env_values_go_only_on_the_config_disk_in_the_state_dir() {
        let (layout, spec) = (layout(), spec());
        let image = ImageConfig {
            entrypoint: None,
            cmd: Some(vec!["/bin/true".into()]),
            env: Some(vec!["PATH=/opt/bin".into()]),
        };
        let config = guest_config(
            Machine {
                spec: &spec,
                slot: 2,
            },
            &image,
        )
        .unwrap();
        assert_eq!(config.command, ["/bin/sh", "-c", "sleep 1"]);
        assert_eq!((config.uid, config.gid), (1000, 1000));
        assert!(!config.switches_users);
        let switches = MachineSpec {
            own_users: Some(10_001),
            ..spec.clone()
        };
        let own = guest_config(
            Machine {
                spec: &switches,
                slot: 2,
            },
            &image,
        )
        .unwrap();
        assert_eq!((own.uid, own.gid, own.switches_users), (0, 0, true));
        assert!(config.env.contains(&("TOKEN".into(), SECRET.into())));
        assert!(config.env.contains(&("HOME".into(), "/home/roll".into())));
        assert!(!format!("{config:?}").contains(SECRET));
        // The only file that holds it is in the state dir; disks in the data dir don't.
        assert!(layout.config_disk("m_vm").starts_with(&layout.state));
        for disk in [layout.home_disk("m_vm"), layout.scratch_disk("m_vm")] {
            assert!(disk.starts_with(&layout.data));
        }

        // Written for real: 0600 in a 0700 dir under the state dir, and nowhere else.
        let dir = tempfile::tempdir().unwrap();
        let layout = Layout::new(dir.path().join("state"), dir.path().join("data")).unwrap();
        std::fs::create_dir_all(&layout.data).unwrap();
        write_config_disk(&layout, "m_vm", &config).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&layout.config_disk("m_vm")), 0o600);
        assert_eq!(mode(&layout.vm_dir("m_vm")), 0o700);
        let holding: Vec<PathBuf> = walk(dir.path())
            .into_iter()
            .filter(|f| {
                let bytes = std::fs::read(f).unwrap();
                bytes.windows(SECRET.len()).any(|w| w == SECRET.as_bytes())
            })
            .collect();
        assert_eq!(holding, [layout.config_disk("m_vm")]);
        let disk = std::fs::read(layout.config_disk("m_vm")).unwrap();
        assert_eq!(machined_init::decode(&disk).unwrap(), config);
    }

    fn walk(dir: &Path) -> Vec<PathBuf> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                files.extend(walk(&path));
            } else {
                files.push(path);
            }
        }
        files
    }

    #[test]
    fn paths_cloud_hypervisor_would_misparse_are_refused() {
        assert!(Layout::new("/var/lib/a,b".into(), "/srv".into()).is_err());
        assert!(Layout::new("/var/lib".into(), "/srv/x=y".into()).is_err());
    }

    #[test]
    fn vmm_errors_come_from_its_log() {
        // What cloud-hypervisor v55 writes when it can't start.
        let log = "cloud-hypervisor:   0.000565s: <main> ERROR:/project/cloud-hypervisor/src/lib.rs:24 \
                   -- Fatal error: CreateHypervisor(HypervisorCreate(no supported hypervisor))\n\
                   Error: Cloud Hypervisor exited with the following chain of errors:\n  \
                   0: Failed to open hypervisor interface (is hypervisor interface available?)\n  \
                   1: Failed to create the hypervisor\n  \
                   2: no supported hypervisor\n";
        assert_eq!(
            vmm_error(log),
            "Failed to open hypervisor interface (is hypervisor interface available?): \
             Failed to create the hypervisor: no supported hypervisor"
        );
        let logged = "cloud-hypervisor: 1.2s: <vmm> WARN:vmm/src/lib.rs:1 -- slow\n\
                      cloud-hypervisor: 1.3s: <vmm> ERROR:vmm/src/lib.rs:9 -- Error restoring VM: bad state\n";
        assert_eq!(vmm_error(logged), "Error restoring VM: bad state");
        assert_eq!(vmm_error(""), "no log");
    }

    #[test]
    fn the_rootfs_image_has_room_for_its_files_and_inodes() {
        let (bytes, inodes) = rootfs_image_size(100 << 20, 5000);
        assert!(bytes >= (100 << 20) + (64 << 20));
        assert_eq!(bytes % (1 << 20), 0);
        assert!(inodes > 5000);
    }

    #[test]
    fn a_rootfs_is_measured_by_its_files_length_not_the_blocks_they_take_here() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("bin")).unwrap();
        // A file taking next to no blocks here, as one on a compressing pool takes fewer.
        let codex = std::fs::File::create(dir.path().join("bin/codex")).unwrap();
        codex.set_len(300 << 20).unwrap();
        std::fs::write(dir.path().join("small"), "x").unwrap();
        std::os::unix::fs::symlink("small", dir.path().join("link")).unwrap();
        assert_eq!(rootfs_contents(dir.path()), ((300 << 20) + 3 * 4096, 4));
    }
}
