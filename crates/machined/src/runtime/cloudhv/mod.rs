//! `vm` machines as Cloud Hypervisor microVMs: their own kernel (so native Docker), their
//! memory reserved, driven through `cloud-hypervisor` and its HTTP API socket directly.
//!
//! On disk, per machine ([`layout::Layout`]):
//! - `<data>/images/<digest>/rootfs.ext4`: the image's rootfs as a read-only ext4, built once
//!   per digest from the cached OCI rootfs (`mkfs.ext4 -d`, no mount) and shared by every VM
//!   of that image;
//! - `<data>/machines/<id>/scratch.ext4`: the overlay's upper layer in the guest (writes
//!   outside home), a sparse file capped at `--overlay-mb`, made fresh at every cold boot;
//! - `<data>/machines/<id>/home.ext4`: the home disk, a sparse ext4 of `disk_gb` (the file's
//!   size is the quota; its allocated blocks are `disk_used_bytes`);
//! - `<data>/machines/<id>/swap.img`: the guest's swap disk, a sparse file the size of its
//!   memory made fresh at every cold boot (with lazy volumes, a link to its `swap` volume);
//! - `<data>/checkpoints/<id>`: a sleeping VM's snapshot (`complete` marks a usable one);
//! - `<state>/vm/<id>/config.img`: the config disk (command, home, uid, env: state dir, 0600),
//!   plus the API socket, the pid, the guest's console, and the vsock device's socket
//!   (`vsock.sock`; machined listens on `vsock.sock_1024` for the guest's memory reports);
//! - `<state>/vm-logs/<id>.log`: the VMM's own log, where errors come from;
//! - `<data>/vm/initramfs.cpio`: `machined-init`, the guest's PID 1, for every VM.

pub mod api;
pub mod cpio;
pub mod layout;
pub mod snapshot;

#[cfg(target_os = "linux")]
mod runtime;
#[cfg(target_os = "linux")]
pub use runtime::{CloudHv, Options};
