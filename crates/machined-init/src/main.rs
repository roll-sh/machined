//! PID 1 of a vm machine, run from the initramfs machined builds around it. It mounts the
//! image's root read-only under an overlay whose upper layer is the scratch disk, the home disk
//! at the machine's home, takes the network the kernel configured from its command line, starts
//! `dockerd` when the image has it, runs the command as uid 1000 (in the `docker` group when
//! there is one) or as root when its spec says so, and powers the VM off when the command exits. The ACPI power button (the
//! host's stop) sends the command SIGTERM, then SIGKILL.
//!
//! Errors go to the console, which the host keeps in its state dir and never reads errors
//! from. Nothing here prints an env value.

#[cfg(target_os = "linux")]
mod init;

#[cfg(target_os = "linux")]
fn main() {
    init::main()
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("machined-init is a Linux VM's init");
    std::process::exit(2);
}
