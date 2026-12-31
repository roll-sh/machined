//! The OCI runtime config (`config.json`) runsc runs a machine with.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::Path;

use machined_proto::MachineSpec;
use serde_json::{Value, json};

use crate::image::ImageConfig;

/// The machine's user, which owns its home disk on the host. Never root, but for an image that
/// switches users itself ([`MachineSpec::own_users`]).
pub const UID: u32 = 1000;
pub const GID: u32 = 1000;
const CPU_PERIOD_US: u64 = 100_000;
const PIDS: i64 = 8192;
/// What a sandbox sees of its processor: what every one the fleet uses can do (our own AMD
/// Ryzen 5000 and later, and AWS's AMD EPYC of the third generation and later). gVisor restores
/// a checkpoint only where every feature it was made with exists, so without this a sandbox's
/// programs start again when it changes kinds of server. Left out are only what programs don't
/// use (`monitor`, `svm`, counters…), a few that need the kernel's say (`pku`, `umip`), and
/// `erms`/`fsrm`, which libraries copy memory well without. A name the host lacks is ignored;
/// one gVisor doesn't know fails the start. `osxsave` must stay, or programs find no AVX.
const CPU_FEATURES: &str = "\
    fpu,vme,de,pse,tsc,msr,pae,mce,cx8,apic,sep,mtrr,pge,mca,cmov,pat,pse36,clflush,mmx,\
    fxsr,sse,sse2,ht,syscall,nx,mmxext,fxsr_opt,pdpe1gb,rdtscp,lm,pni,pclmulqdq,ssse3,\
    fma,cx16,sse4_1,sse4_2,x2apic,movbe,popcnt,aes,xsave,avx,f16c,rdrand,lahf_lm,\
    cmp_legacy,cr8_legacy,abm,sse4a,misalignsse,3dnowprefetch,topoext,bmi1,avx2,smep,\
    bmi2,invpcid,rdseed,adx,smap,clwb,sha_ni,xsaveopt,xsavec,xgetbv1,vaes,vpclmulqdq,\
    rdpid,osxsave";
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// Who owns the machine's home disk: its uid and gid.
pub fn home_owner(spec: &MachineSpec) -> (u32, u32) {
    spec.own_users.map_or((UID, GID), |uid| (uid, uid))
}

/// The user the machine's process starts as and all it may ever hold: root with what switching
/// users takes, for an image that does; else the machine's one user with nothing.
fn process_user(spec: &MachineSpec) -> (Value, Value) {
    let (user, caps) = match spec.own_users {
        Some(_) => (
            json!({ "uid": 0, "gid": 0 }),
            json!(["CAP_KILL", "CAP_SETGID", "CAP_SETUID"]),
        ),
        None => (json!({ "uid": UID, "gid": GID }), json!([])),
    };
    let capabilities = json!({
        "bounding": caps, "effective": caps, "permitted": caps, "inheritable": [], "ambient": []
    });
    (user, capabilities)
}

pub struct Inputs<'a> {
    pub spec: &'a MachineSpec,
    pub image: &'a ImageConfig,
    pub rootfs: &'a Path,
    pub home: &'a Path,
    pub resolv_conf: &'a Path,
    pub netns: &'a Path,
    /// Relative to the cgroup root (`/machined/<id>`).
    pub cgroup: &'a str,
}

/// The process's argv: the spec's command, or the image's entrypoint and cmd.
pub(crate) fn args(spec: &MachineSpec, image: &ImageConfig) -> Result<Vec<String>, String> {
    let args: Vec<String> = if spec.command.is_empty() {
        let entrypoint = image.entrypoint.iter().flatten();
        entrypoint
            .chain(image.cmd.iter().flatten())
            .cloned()
            .collect()
    } else {
        spec.command.clone()
    };
    if args.is_empty() {
        return Err("the spec has no command and the image has no entrypoint or cmd".into());
    }
    Ok(args)
}

/// The image's env, then `HOME`, then the spec's env, each overriding the one before.
pub(crate) fn env_pairs(spec: &MachineSpec, image: &ImageConfig) -> Vec<(String, String)> {
    let mut vars: Vec<(String, String)> = Vec::new();
    let mut set = |name: &str, value: &str| match vars.iter_mut().find(|(n, _)| n == name) {
        Some(var) => var.1 = value.to_string(),
        None => vars.push((name.to_string(), value.to_string())),
    };
    set("PATH", DEFAULT_PATH);
    for var in image.env.iter().flatten() {
        if let Some((name, value)) = var.split_once('=') {
            set(name, value);
        }
    }
    set("HOME", &spec.home);
    for (name, value) in &spec.env.0 {
        set(name, value);
    }
    vars
}

fn env(spec: &MachineSpec, image: &ImageConfig) -> Vec<String> {
    env_pairs(spec, image)
        .into_iter()
        .map(|(n, v)| format!("{n}={v}"))
        .collect()
}

pub fn config(inputs: &Inputs<'_>) -> Result<Value, String> {
    let spec = inputs.spec;
    let path = |p: &Path| p.to_string_lossy().into_owned();
    let memory_bytes = spec.size.memory_mb.saturating_mul(1 << 20);
    let (user, capabilities) = process_user(spec);
    let mut config = json!({
        "ociVersion": "1.0.2",
        "process": {
            "terminal": false,
            "user": user,
            "args": args(spec, inputs.image)?,
            "env": env(spec, inputs.image),
            "cwd": spec.home,
            "capabilities": capabilities,
            "rlimits": [{ "type": "RLIMIT_NOFILE", "hard": 65536, "soft": 65536 }],
            "noNewPrivileges": true
        },
        "root": { "path": path(inputs.rootfs), "readonly": false },
        "hostname": spec.id,
        "mounts": [
            { "destination": "/proc", "type": "proc", "source": "proc" },
            { "destination": "/dev", "type": "tmpfs", "source": "tmpfs",
              "options": ["nosuid", "strictatime", "mode=755", "size=65536k"] },
            { "destination": "/dev/pts", "type": "devpts", "source": "devpts",
              "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620"] },
            { "destination": "/dev/shm", "type": "tmpfs", "source": "shm",
              "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"] },
            { "destination": "/sys", "type": "sysfs", "source": "sysfs",
              "options": ["nosuid", "noexec", "nodev", "ro"] },
            { "destination": spec.home, "type": "bind", "source": path(inputs.home),
              "options": ["rbind", "rw", "nosuid", "nodev"] },
            { "destination": "/etc/resolv.conf", "type": "bind", "source": path(inputs.resolv_conf),
              "options": ["rbind", "ro"] }
        ],
        "linux": {
            "namespaces": [
                { "type": "pid" },
                { "type": "ipc" },
                { "type": "uts" },
                { "type": "mount" },
                { "type": "network", "path": path(inputs.netns) }
            ],
            "cgroupsPath": inputs.cgroup,
            "resources": {
                "memory": { "limit": memory_bytes },
                "cpu": {
                    "quota": u64::from(spec.size.vcpus) * CPU_PERIOD_US,
                    "period": CPU_PERIOD_US
                },
                "pids": { "limit": PIDS }
            }
        }
    });
    // gVisor has it for x86-64 only, and refuses to start with it elsewhere.
    if cfg!(target_arch = "x86_64") {
        config["annotations"] = json!({ "dev.gvisor.internal.cpufeatures": CPU_FEATURES });
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use machined_proto::{Env, MachineSpec, NetworkPolicy, Size};

    use super::*;

    #[test]
    fn config_runs_the_machine_as_asked() {
        let spec = MachineSpec {
            id: "m_1".into(),
            image: "alpine@sha256:00".into(),
            size: Size {
                vcpus: 2,
                memory_mb: 512,
                disk_gb: 4,
            },
            tier: machined_proto::Tier::Shared,
            env: Env(BTreeMap::from([("TOKEN".into(), "secret".into())])),
            command: vec![],
            home: "/home/roll".into(),
            metadata: BTreeMap::new(),
            network: NetworkPolicy::Public,
            own_users: None,
            root: false,
            spare: false,
            address: None,
            generation: 0,
        };
        let image = ImageConfig {
            entrypoint: Some(vec!["/init".into()]),
            cmd: Some(vec!["serve".into()]),
            env: Some(vec!["PATH=/opt/bin".into(), "TOKEN=image".into()]),
        };
        let inputs = Inputs {
            spec: &spec,
            image: &image,
            rootfs: Path::new("/data/images/abc/rootfs"),
            home: Path::new("/data/machines/m_1/home"),
            resolv_conf: Path::new("/state/bundles/m_1/resolv.conf"),
            netns: Path::new("/run/netns/m_1"),
            cgroup: "/machined/m_1",
        };
        let config = config(&inputs).unwrap();
        let process = &config["process"];
        assert_eq!(process["args"], json!(["/init", "serve"]));
        assert_eq!(process["user"], json!({ "uid": 1000, "gid": 1000 }));
        assert_eq!(process["capabilities"]["bounding"], json!([]));
        assert_eq!(home_owner(&spec), (1000, 1000));
        assert_eq!(process["cwd"], "/home/roll");
        assert_eq!(
            process["env"],
            json!(["PATH=/opt/bin", "TOKEN=secret", "HOME=/home/roll"])
        );
        if cfg!(target_arch = "x86_64") {
            let features = config["annotations"]["dev.gvisor.internal.cpufeatures"]
                .as_str()
                .unwrap();
            assert!(features.split(',').all(|f| f == f.trim() && !f.is_empty()));
            assert!(features.split(',').any(|f| f == "osxsave"));
        }
        let resources = &config["linux"]["resources"];
        assert_eq!(resources["memory"]["limit"], 512 << 20);
        assert_eq!(
            resources["cpu"],
            json!({ "quota": 200_000, "period": 100_000 })
        );
        assert_eq!(config["linux"]["cgroupsPath"], "/machined/m_1");
        let home = config["mounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["destination"] == "/home/roll")
            .unwrap();
        assert_eq!(home["source"], "/data/machines/m_1/home");
        assert_eq!(home["type"], "bind");
        let netns = &config["linux"]["namespaces"][4];
        assert_eq!(
            netns,
            &json!({ "type": "network", "path": "/run/netns/m_1" })
        );

        let own = MachineSpec {
            command: vec!["sleep".into(), "infinity".into()],
            ..spec.clone()
        };
        let config = super::config(&Inputs {
            spec: &own,
            ..inputs
        })
        .unwrap();
        assert_eq!(config["process"]["args"], json!(["sleep", "infinity"]));

        // An image that switches users itself: root, with only what that takes.
        let switches = MachineSpec {
            own_users: Some(10_001),
            ..spec.clone()
        };
        assert_eq!(home_owner(&switches), (10_001, 10_001));
        let config = super::config(&Inputs {
            spec: &switches,
            ..inputs
        })
        .unwrap();
        let process = &config["process"];
        assert_eq!(process["user"], json!({ "uid": 0, "gid": 0 }));
        assert_eq!(process["noNewPrivileges"], true);
        let three = json!(["CAP_KILL", "CAP_SETGID", "CAP_SETUID"]);
        assert_eq!(
            process["capabilities"],
            json!({
                "bounding": three, "effective": three, "permitted": three,
                "inheritable": [], "ambient": []
            })
        );
    }
}
