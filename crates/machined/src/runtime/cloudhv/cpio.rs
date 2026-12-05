//! The initramfs every VM boots: `machined-init` as `/init`, a console node and the
//! directories it mounts on, in the `newc` cpio format the kernel unpacks (uncompressed).
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

const MAGIC: &str = "070701";
const TRAILER: &str = "TRAILER!!!";

struct Entry<'a> {
    name: &'a str,
    mode: u32,
    rdev: (u32, u32),
    data: &'a [u8],
}

fn pad4(out: &mut Vec<u8>) {
    out.resize(out.len().next_multiple_of(4), 0);
}

fn write(out: &mut Vec<u8>, ino: u32, entry: &Entry<'_>) {
    let fields = [
        ino,
        entry.mode,
        0, // uid
        0, // gid
        if entry.mode & 0o170000 == 0o040000 {
            2
        } else {
            1
        },
        0, // mtime
        entry.data.len() as u32,
        0,
        0,
        entry.rdev.0,
        entry.rdev.1,
        entry.name.len() as u32 + 1,
        0, // check
    ];
    out.extend_from_slice(MAGIC.as_bytes());
    for field in fields {
        out.extend_from_slice(format!("{field:08X}").as_bytes());
    }
    out.extend_from_slice(entry.name.as_bytes());
    out.push(0);
    pad4(out);
    out.extend_from_slice(entry.data);
    pad4(out);
}

/// The initramfs around `init` (the `machined-init` binary).
pub fn initramfs(init: &[u8]) -> Vec<u8> {
    const DIR: u32 = 0o040755;
    let entries = [
        Entry {
            name: "dev",
            mode: DIR,
            rdev: (0, 0),
            data: &[],
        },
        // The kernel opens init's stdio on it before devtmpfs is mounted.
        Entry {
            name: "dev/console",
            mode: 0o020600,
            rdev: (5, 1),
            data: &[],
        },
        Entry {
            name: "proc",
            mode: DIR,
            rdev: (0, 0),
            data: &[],
        },
        Entry {
            name: "sys",
            mode: DIR,
            rdev: (0, 0),
            data: &[],
        },
        Entry {
            name: "init",
            mode: 0o100755,
            rdev: (0, 0),
            data: init,
        },
    ];
    let mut out = Vec::with_capacity(init.len() + 1024);
    for (ino, entry) in entries.iter().enumerate() {
        write(&mut out, ino as u32 + 1, entry);
    }
    write(
        &mut out,
        0,
        &Entry {
            name: TRAILER,
            mode: 0,
            rdev: (0, 0),
            data: &[],
        },
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An entry read back: (name, mode, rdev, data).
    type Read = (String, u32, (u32, u32), Vec<u8>);

    fn read(mut archive: &[u8]) -> Vec<Read> {
        let mut entries = Vec::new();
        let start = archive.len();
        loop {
            assert_eq!(&archive[..6], MAGIC.as_bytes());
            let field = |i: usize| {
                let hex = std::str::from_utf8(&archive[6 + i * 8..14 + i * 8]).unwrap();
                u32::from_str_radix(hex, 16).unwrap() as usize
            };
            let (mode, size, rdev, namesize) =
                (field(1), field(6), (field(9), field(10)), field(11));
            let name = std::str::from_utf8(&archive[110..110 + namesize - 1])
                .unwrap()
                .to_string();
            let data_at = (110 + namesize).next_multiple_of(4);
            let data = archive[data_at..data_at + size].to_vec();
            let next = (data_at + size).next_multiple_of(4);
            assert_eq!((start - archive.len() + next) % 4, 0);
            archive = &archive[next..];
            if name == TRAILER {
                assert!(archive.is_empty());
                return entries;
            }
            entries.push((name, mode as u32, (rdev.0 as u32, rdev.1 as u32), data));
        }
    }

    #[test]
    fn the_initramfs_holds_init_and_a_console() {
        let init = b"\x7fELF not really, but 31 bytes".to_vec();
        let entries = read(&initramfs(&init));
        let names: Vec<&str> = entries.iter().map(|e| e.0.as_str()).collect();
        assert_eq!(names, ["dev", "dev/console", "proc", "sys", "init"]);
        let console = &entries[1];
        assert_eq!((console.1, console.2), (0o020600, (5, 1)));
        let init_entry = &entries[4];
        assert_eq!(init_entry.1, 0o100755);
        assert_eq!(init_entry.3, init);
    }
}
