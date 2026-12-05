//! Machines' disk keys, from the control plane's [`ServerMessage::Keys`]: in memory only, never
//! logged, zeroed when dropped. A machine whose key hasn't come can't be made, started, woken,
//! prepared or received (`no_key`).
//!
//! [`ServerMessage::Keys`]: machined_proto::ServerMessage::Keys

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use base64::Engine;
use machined_proto::MachineKey;
use zeroize::Zeroizing;

/// ZFS's raw keys are 32 bytes (`keyformat=raw`, AES-256-GCM).
pub const KEY_BYTES: usize = 32;

/// One machine's key. `Debug` never shows it; the bytes are zeroed on drop.
pub struct DiskKey(Zeroizing<[u8; KEY_BYTES]>);

impl DiskKey {
    pub fn new(bytes: [u8; KEY_BYTES]) -> DiskKey {
        DiskKey(Zeroizing::new(bytes))
    }

    /// Decodes the control plane's base64. The error never quotes the value.
    pub fn decode(base64: &str) -> Result<DiskKey, &'static str> {
        let bytes = Zeroizing::new(
            base64::engine::general_purpose::STANDARD
                .decode(base64.trim())
                .map_err(|_| "the key isn't base64")?,
        );
        let array: [u8; KEY_BYTES] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| "the key isn't 32 bytes")?;
        Ok(DiskKey::new(array))
    }

    pub fn bytes(&self) -> &[u8; KEY_BYTES] {
        &self.0
    }
}

impl fmt::Debug for DiskKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DiskKey(<redacted>)")
    }
}

#[derive(Default)]
pub struct Keys {
    held: Mutex<HashMap<String, (u64, Arc<DiskKey>)>>,
}

impl Keys {
    /// Keeps the key unless one for a newer generation is already held. The error is for the
    /// log and never quotes the key.
    pub fn put(&self, key: &MachineKey) -> Result<(), String> {
        let decoded =
            DiskKey::decode(&key.key.0).map_err(|why| format!("machine {}: {why}", key.machine))?;
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        match held.get(&key.machine) {
            Some((generation, _)) if *generation > key.generation => {}
            _ => {
                held.insert(key.machine.clone(), (key.generation, Arc::new(decoded)));
            }
        }
        Ok(())
    }

    /// The key for the machine at `generation` or newer.
    pub fn get(&self, machine: &str, generation: u64) -> Option<Arc<DiskKey>> {
        let held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        held.get(machine)
            .filter(|(g, _)| *g >= generation)
            .map(|(_, key)| key.clone())
    }

    pub fn forget(&self, machine: &str) {
        self.held
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(machine);
    }
}

#[cfg(test)]
mod tests {
    use machined_proto::Secret;

    use super::*;

    fn key(machine: &str, generation: u64, byte: u8) -> MachineKey {
        MachineKey {
            machine: machine.into(),
            generation,
            key: Secret(base64::engine::general_purpose::STANDARD.encode([byte; 32])),
        }
    }

    #[test]
    fn keys_are_kept_by_generation_and_never_printed() {
        let keys = Keys::default();
        keys.put(&key("m_a", 3, 7)).unwrap();
        assert_eq!(keys.get("m_a", 3).unwrap().bytes(), &[7; 32]);
        assert!(
            keys.get("m_a", 2).is_some(),
            "an older placement's key is newer"
        );
        assert!(
            keys.get("m_a", 4).is_none(),
            "no key for a newer generation yet"
        );
        // An older generation's key never replaces a newer one.
        keys.put(&key("m_a", 2, 9)).unwrap();
        assert_eq!(keys.get("m_a", 3).unwrap().bytes(), &[7; 32]);
        keys.put(&key("m_a", 4, 8)).unwrap();
        assert_eq!(keys.get("m_a", 4).unwrap().bytes(), &[8; 32]);
        assert!(!format!("{:?}", keys.get("m_a", 4).unwrap()).contains('8'));
        keys.forget("m_a");
        assert!(keys.get("m_a", 0).is_none());

        let short = MachineKey {
            key: Secret("c2hvcnQ=".into()),
            ..key("m_b", 1, 0)
        };
        let error = keys.put(&short).unwrap_err();
        assert!(!error.contains("c2hvcnQ"), "{error}");
        assert!(keys.get("m_b", 0).is_none());
    }
}
