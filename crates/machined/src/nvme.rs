//! What an NVMe drive says of itself: its health (SMART) and its last errors, in the log when
//! machined starts and once an hour. The drive keeps both across a reset, so they still tell a
//! drive that failed from a system that hung after nothing could be written down.

use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::Duration;

use tracing::{info, warn};

const EVERY: Duration = Duration::from_secs(3600);
/// `NVME_IOCTL_ADMIN_CMD`: `_IOWR('N', 0x41, struct nvme_passthru_cmd)`.
const ADMIN_CMD: u64 = 0xC048_4E41;
const GET_LOG_PAGE: u8 = 0x02;
const ERRORS: u32 = 0x01;
const HEALTH: u32 = 0x02;
/// Newest errors named in the log.
const NAMED: usize = 4;

/// The kernel's `struct nvme_passthru_cmd`.
#[repr(C)]
#[derive(Default)]
struct Command {
    opcode: u8,
    flags: u8,
    reserved: u16,
    nsid: u32,
    cdw2: u32,
    cdw3: u32,
    metadata: u64,
    addr: u64,
    metadata_len: u32,
    data_len: u32,
    cdw10: u32,
    cdw11: u32,
    cdw12: u32,
    cdw13: u32,
    cdw14: u32,
    cdw15: u32,
    timeout_ms: u32,
    result: u32,
}

/// One log page. Waits for the drive (10 s at most, unless the drive is gone).
fn log_page<const N: usize>(drive: &std::fs::File, page: u32) -> std::io::Result<[u8; N]> {
    let mut out = [0u8; N];
    let mut command = Command {
        opcode: GET_LOG_PAGE,
        nsid: u32::MAX,
        addr: out.as_mut_ptr() as u64,
        data_len: N as u32,
        cdw10: page | (N as u32 / 4 - 1) << 16,
        timeout_ms: 10_000,
        ..Command::default()
    };
    // SAFETY: the command is the kernel's struct, and `addr` holds `data_len` bytes for as long
    // as the call takes.
    match unsafe { libc::ioctl(drive.as_raw_fd(), ADMIN_CMD as _, &mut command) } {
        0 => Ok(out),
        status if status > 0 => Err(std::io::Error::other(format!("status {status:#x}"))),
        _ => Err(std::io::Error::last_os_error()),
    }
}

fn number(bytes: &[u8]) -> u64 {
    let mut n = [0; 8];
    let len = bytes.len().min(8);
    n[..len].copy_from_slice(&bytes[..len]);
    u64::from_le_bytes(n)
}

/// The health page in words, and whether it needs a person: the drive's own warning, data it
/// couldn't read back, or its spare blocks running out.
fn health(p: &[u8; 512]) -> (String, bool) {
    let (warning, spare, least) = (p[0], p[3], p[4]);
    let media = number(&p[160..176]);
    let said = format!(
        "warning {warning:#x}, {} °C, {} % worn, {spare} % spare (least {least} %), {:.0} TB written, {} h on, {} times without a shutdown, {media} media errors, {} errors logged, {} min too warm, {} min far too warm",
        number(&p[1..3]) as i64 - 273,
        p[5],
        number(&p[48..64]) as f64 * 512_000.0 / 1e12,
        number(&p[128..144]),
        number(&p[144..160]),
        number(&p[176..192]),
        number(&p[192..196]),
        number(&p[196..200]),
    );
    (said, warning != 0 || media > 0 || spare < least)
}

/// The newest errors, newest first; a drive fills the rest of the page with zeros.
fn errors(p: &[u8; 1024]) -> Vec<String> {
    let (entries, _) = p.as_chunks::<64>();
    let entries = entries.iter().filter(|e| number(&e[..8]) != 0);
    entries
        .take(NAMED)
        .map(|e| {
            format!(
                "#{} queue {} status {:#06x} at block {}",
                number(&e[..8]),
                number(&e[8..10]),
                number(&e[12..14]) >> 1,
                number(&e[16..24])
            )
        })
        .collect()
}

fn say(name: &str) {
    let of = |f: &str| {
        let text = std::fs::read_to_string(format!("/sys/class/nvme/{name}/{f}"));
        text.unwrap_or_default().trim().to_string()
    };
    let (model, firmware, state) = (of("model"), of("firmware_rev"), of("state"));
    let drive = match std::fs::File::open(format!("/dev/{name}")) {
        Ok(drive) => drive,
        Err(e) => return warn!(drive = %name, error = %e, "a drive's health can't be asked for"),
    };
    match log_page::<512>(&drive, HEALTH) {
        Ok(page) => match health(&page) {
            (said, true) => {
                warn!(drive = %name, %model, %firmware, %state, "a drive isn't healthy: {said}");
            }
            (said, false) => {
                info!(drive = %name, %model, %firmware, %state, "a drive's health: {said}");
            }
        },
        Err(e) => {
            warn!(drive = %name, %model, %firmware, %state, error = %e, "a drive doesn't say its health")
        }
    }
    match log_page::<1024>(&drive, ERRORS).map(|page| errors(&page)) {
        Ok(errors) if errors.is_empty() => {}
        Ok(errors) => info!(drive = %name, errors = %errors.join("; "), "a drive's last errors"),
        Err(e) => warn!(drive = %name, error = %e, "a drive doesn't say its errors"),
    }
}

/// Says every NVMe drive's health now and once an hour, each on a thread of its own: a drive that
/// doesn't answer holds up nothing else.
pub fn watch() {
    for drive in std::fs::read_dir(Path::new("/sys/class/nvme"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let name = drive.file_name().to_string_lossy().into_owned();
        let thread = std::thread::Builder::new().name(format!("health-{name}"));
        let started = thread.spawn(move || {
            loop {
                say(&name);
                std::thread::sleep(EVERY);
            }
        });
        if let Err(e) = started {
            warn!(error = %e, "watching a drive's health");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kernels_struct_has_the_size_its_number_says() {
        assert_eq!(
            std::mem::size_of::<Command>() as u64,
            ADMIN_CMD >> 16 & 0x3fff
        );
    }

    #[test]
    fn a_drive_that_lost_data_or_warns_needs_a_person() {
        let mut p = [0u8; 512];
        (p[1..3]).copy_from_slice(&315u16.to_le_bytes());
        (p[3], p[4], p[5]) = (100, 10, 7);
        p[144] = 3;
        let (said, bad) = health(&p);
        assert!(!bad);
        assert!(said.contains("42 °C, 7 % worn, 100 % spare"), "{said}");
        assert!(said.contains("3 times without a shutdown"), "{said}");
        p[160] = 1;
        assert!(health(&p).1);
        p[160] = 0;
        p[0] = 4;
        assert!(health(&p).1);
    }

    #[test]
    fn the_errors_a_drive_kept_are_named_newest_first() {
        let mut p = [0u8; 1024];
        assert!(errors(&p).is_empty());
        p[0] = 9;
        p[8] = 2;
        (p[12..14]).copy_from_slice(&(0x0281u16 << 1).to_le_bytes());
        p[16] = 77;
        assert_eq!(errors(&p), ["#9 queue 2 status 0x0281 at block 77"]);
    }
}
