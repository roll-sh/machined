//! The OCI runtime config (`config.json`) runsc runs a machine with.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::Path;

use machined_proto::MachineSpec;
use serde_json::{Value, json};

use crate::image::ImageConfig;

/// The machine's user. Never root; the home disk is owned by it on the host.
pub const UID: u32 = 1000;
pub const GID: u32 = 1000;
const CPU_PERIOD_US: u64 = 100_000;
const PIDS: i64 = 8192;
const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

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
    Ok(json!({
        "ociVersion": "1.0.2",
        "process": {
            "terminal": false,
            "user": { "uid": UID, "gid": GID },
            "args": args(spec, inputs.image)?,
            "env": env(spec, inputs.image),
            "cwd": spec.home,
            "capabilities": {
                "bounding": [], "effective": [], "inheritable": [], "permitted": [], "ambient": []
            },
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
    }))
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
        assert_eq!(process["cwd"], "/home/roll");
        assert_eq!(
            process["env"],
            json!(["PATH=/opt/bin", "TOKEN=secret", "HOME=/home/roll"])
        );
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
    }
}
