use std::io::Cursor;

use super::*;

const LIMITS: Limits = Limits {
    max_bytes: 1 << 20,
    max_entries: 1000,
};

/// Builds tar entries byte by byte: `tar::Builder` refuses the hostile paths these tests need.
struct Layer(Vec<u8>);

impl Layer {
    fn new() -> Layer {
        Layer(Vec::new())
    }

    fn entry(mut self, name: &str, kind: EntryType, data: &[u8], link: &str) -> Layer {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(kind);
        header.set_size(data.len() as u64);
        header.set_mode(if kind == EntryType::Directory {
            0o755
        } else {
            0o644
        });
        header.set_uid(0);
        header.set_gid(0);
        let old = header.as_old_mut();
        old.name[..name.len()].copy_from_slice(name.as_bytes());
        old.linkname[..link.len()].copy_from_slice(link.as_bytes());
        header.set_cksum();
        self.0.extend_from_slice(header.as_bytes());
        self.0.extend_from_slice(data);
        self.0.resize(self.0.len().next_multiple_of(512), 0);
        self
    }

    fn file(self, name: &str, data: &[u8]) -> Layer {
        self.entry(name, EntryType::Regular, data, "")
    }

    fn dir(self, name: &str) -> Layer {
        self.entry(name, EntryType::Directory, b"", "")
    }

    fn unpack(mut self, root: &Path) -> Result<(), UnpackError> {
        self.0.extend_from_slice(&[0; 1024]);
        unpack_layer(Cursor::new(self.0), root, LIMITS, &mut Used::default())
    }
}

#[test]
fn hostile_entries_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("rootfs");
    let outside = dir.path().join("outside");
    fs::create_dir_all(&root).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(dir.path().join("keep"), "keep").unwrap();

    let refused = [
        ("..", Layer::new().file("../escaped", b"x")),
        ("absolute", Layer::new().file("/abs", b"x")),
        (
            "through a symlink",
            Layer::new()
                .entry("link", EntryType::Symlink, b"", outside.to_str().unwrap())
                .file("link/escaped", b"x"),
        ),
        (
            "device",
            Layer::new().entry("dev", EntryType::Char, b"", ""),
        ),
        ("whiteout of ..", Layer::new().dir("a").file("a/.wh..", b"")),
        (
            "hard link out",
            Layer::new().entry("hl", EntryType::Link, b"", "../keep"),
        ),
        (
            "too large",
            Layer::new().file("big", &vec![0; (1 << 20) + 1]),
        ),
    ];
    for (what, layer) in refused {
        assert!(layer.unpack(&root).is_err(), "{what} was unpacked");
    }
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
    assert!(!dir.path().join("escaped").exists());
    assert_eq!(fs::read_to_string(dir.path().join("keep")).unwrap(), "keep");
    assert!(!root.join("dev").exists());
}

#[test]
fn whiteouts_hide_the_layers_below() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    Layer::new()
        .dir("etc")
        .file("etc/gone", b"1")
        .file("etc/kept", b"1")
        .dir("opt")
        .file("opt/old", b"1")
        .unpack(root)
        .unwrap();
    Layer::new()
        .file("etc/.wh.gone", b"")
        .file("opt/new", b"2")
        .file("opt/.wh..wh..opq", b"")
        .unpack(root)
        .unwrap();
    assert!(!root.join("etc/gone").exists());
    assert!(root.join("etc/kept").exists());
    assert!(!root.join("opt/old").exists());
    assert_eq!(fs::read_to_string(root.join("opt/new")).unwrap(), "2");
    assert!(!root.join("etc/.wh.gone").exists());
}
