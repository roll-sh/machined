//! The state database: machines (spec with env, record, slot) and command replies. SQLite in
//! the state dir, 0600.
//!
//! A machine released with its copy kept here (`parked`, docs/lazy.md) keeps its row and slot
//! but is hidden from [`Store::machines`] and [`Store::machine`]: nothing but taking it back,
//! erasing it, or [`Store::parked`] sees it, so it's in no `hello`, usage, write-back or record.

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::net::Ipv4Addr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use machined_proto::{MachineRecord, MachineSpec, MachineState, Reply, SnapshotRef};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::runtime::Machine;

/// Slots number machines on this host: a machine's IP (10.200.x.y) and quota project come from
/// it. 0 is the network, 1 the bridge.
pub const FIRST_SLOT: u32 = 2;
pub const LAST_SLOT: u32 = 65_533;

/// Replies are kept this long for repeated command ids.
const REPLY_DAYS: i64 = 30;

#[derive(Clone, Debug)]
pub struct Stored {
    pub spec: MachineSpec,
    pub slot: u32,
    pub record: MachineRecord,
}

impl Stored {
    pub fn machine(&self) -> Machine<'_> {
        Machine {
            spec: &self.spec,
            slot: self.slot,
        }
    }
}

pub struct Store {
    conn: Connection,
}

/// A machine's snapshots as this host knows them: the numbers used, and the newest the control
/// plane kept.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    /// The highest `seq` this machine has used anywhere (snapshots rise across hosts and
    /// generations): the next is above it.
    pub seq: u64,
    /// The newest snapshot the control plane kept, and the generation it was taken at.
    pub newest: Option<u64>,
    pub generation: u64,
    /// When it was taken while the machine rested: its record's `seq` then (it holds the
    /// machine whole while the record still has that `seq`).
    pub resting_seq: Option<u64>,
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Store> {
        // Create the file 0600 before SQLite does; its -wal and -shm files copy the mode.
        OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("creating {}", path.display()))?;
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS incarnation (id TEXT NOT NULL);
             INSERT INTO incarnation (id) SELECT lower(hex(randomblob(16)))
                 WHERE NOT EXISTS (SELECT 1 FROM incarnation);
             CREATE TABLE IF NOT EXISTS machines (
                 id TEXT PRIMARY KEY,
                 slot INTEGER NOT NULL UNIQUE,
                 spec TEXT NOT NULL,
                 record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS snapshots (
                 machine TEXT PRIMARY KEY,
                 kept TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS moved (
                 machine TEXT PRIMARY KEY,
                 was TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS forwards (
                 machine TEXT PRIMARY KEY,
                 via TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS releasing (
                 machine TEXT PRIMARY KEY,
                 seq INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS parked (
                 machine TEXT PRIMARY KEY,
                 snapshot TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS commands (
                 id TEXT PRIMARY KEY,
                 reply TEXT NOT NULL,
                 at INTEGER NOT NULL
             );",
        )?;
        conn.execute(
            "DELETE FROM commands WHERE at < ?1",
            params![now_secs().saturating_sub(REPLY_DAYS * 86_400)],
        )?;
        Ok(Store { conn })
    }

    /// The machines this host holds (not the copies it kept of machines it released).
    pub fn machines(&self) -> anyhow::Result<Vec<Stored>> {
        let mut stmt = self.conn.prepare(
            "SELECT spec, slot, record FROM machines
             WHERE id NOT IN (SELECT machine FROM parked) ORDER BY id",
        )?;
        let rows = stmt.query_map([], row)?;
        rows.map(|r| r?).collect()
    }

    /// A machine this host holds (not a copy it kept of one it released).
    pub fn machine(&self, id: &str) -> anyhow::Result<Option<Stored>> {
        self.conn
            .query_row(
                "SELECT spec, slot, record FROM machines
                 WHERE id = ?1 AND id NOT IN (SELECT machine FROM parked)",
                [id],
                row,
            )
            .optional()?
            .transpose()
    }

    /// The copy kept of a machine released from here, and the snapshot it is.
    pub fn parked_one(&self, id: &str) -> anyhow::Result<Option<(Stored, SnapshotRef)>> {
        self.conn
            .query_row(
                "SELECT m.spec, m.slot, m.record, p.snapshot FROM machines m
                 JOIN parked p ON p.machine = m.id WHERE m.id = ?1",
                [id],
                parked_row,
            )
            .optional()?
            .transpose()
    }

    /// Every copy kept of a machine released from here.
    pub fn parked(&self) -> anyhow::Result<Vec<(Stored, SnapshotRef)>> {
        let mut stmt = self.conn.prepare(
            "SELECT m.spec, m.slot, m.record, p.snapshot FROM machines m
             JOIN parked p ON p.machine = m.id ORDER BY m.id",
        )?;
        let rows = stmt.query_map([], parked_row)?;
        rows.map(|r| r?).collect()
    }

    /// Made with this database, from SQLite's OS-seeded randomness, so it changes exactly when
    /// `seq` starts again.
    pub fn incarnation(&self) -> anyhow::Result<String> {
        Ok(self
            .conn
            .query_row("SELECT id FROM incarnation", [], |r| r.get(0))?)
    }

    pub fn reply(&self, command: &str) -> anyhow::Result<Option<Reply>> {
        let json: Option<String> = self
            .conn
            .query_row("SELECT reply FROM commands WHERE id = ?1", [command], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(json.map(|j| serde_json::from_str(&j)).transpose()?)
    }

    /// The lowest slot no machine holds.
    pub fn free_slot(&self) -> anyhow::Result<Option<u32>> {
        let mut stmt = self
            .conn
            .prepare("SELECT slot FROM machines ORDER BY slot")?;
        let mut want = FIRST_SLOT;
        for slot in stmt.query_map([], |r| r.get::<_, u32>(0))? {
            let slot = slot?;
            if slot > want {
                break;
            }
            want = slot + 1;
        }
        Ok((want <= LAST_SLOT).then_some(want))
    }

    pub fn flag(&self, key: &str) -> anyhow::Result<bool> {
        let value: Option<i64> = self
            .conn
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
            .optional()?;
        Ok(value.unwrap_or(0) != 0)
    }

    pub fn set_flag(&self, key: &str, on: bool) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            params![key, on as i64],
        )?;
        Ok(())
    }

    pub fn kept(&self, machine: &str) -> anyhow::Result<Kept> {
        let json: Option<String> = self
            .conn
            .query_row(
                "SELECT kept FROM snapshots WHERE machine = ?1",
                [machine],
                |r| r.get(0),
            )
            .optional()?;
        Ok(json
            .map(|j| serde_json::from_str(&j))
            .transpose()?
            .unwrap_or_default())
    }

    pub fn set_kept(&self, machine: &str, kept: &Kept) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO snapshots (machine, kept) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET kept = excluded.kept",
            params![machine, serde_json::to_string(kept)?],
        )?;
        Ok(())
    }

    /// Raises the machine's `seq` to at least `seq` (what another host used before it).
    pub fn seq_at_least(&self, machine: &str, seq: u64) -> anyhow::Result<()> {
        let mut kept = self.kept(machine)?;
        if kept.seq < seq {
            kept.seq = seq;
            self.set_kept(machine, &kept)?;
        }
        Ok(())
    }

    /// What a machine moved away from here was before (`running`, `sleeping` or `stopped`), so
    /// an `abort` puts it back as it was.
    pub fn set_moved_from(&self, machine: &str, was: MachineState) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO moved (machine, was) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET was = excluded.was",
            params![machine, serde_json::to_string(&was)?],
        )?;
        Ok(())
    }

    pub fn moved_from(&self, machine: &str) -> anyhow::Result<Option<MachineState>> {
        let json: Option<String> = self
            .conn
            .query_row("SELECT was FROM moved WHERE machine = ?1", [machine], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(json.map(|j| serde_json::from_str(&j)).transpose()?)
    }

    /// Clears what a moved machine was, and its forward: it's back here.
    pub fn clear_moved_from(&self, machine: &str) -> anyhow::Result<()> {
        self.conn
            .execute("DELETE FROM moved WHERE machine = ?1", [machine])?;
        self.conn
            .execute("DELETE FROM forwards WHERE machine = ?1", [machine])?;
        Ok(())
    }

    /// A moved machine's fleet address goes on to `via`, its move's target, until its copy here
    /// is deleted or it's back: kept, so a restart routes it there again rather than here.
    pub fn set_forward(&self, machine: &str, via: Ipv4Addr) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO forwards (machine, via) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET via = excluded.via",
            params![machine, via.to_string()],
        )?;
        Ok(())
    }

    /// Every moved machine's forward, by id.
    pub fn forwards(&self) -> anyhow::Result<HashMap<String, Ipv4Addr>> {
        let mut stmt = self.conn.prepare("SELECT machine, via FROM forwards")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut out = HashMap::new();
        for row in rows {
            let (machine, via) = row?;
            out.insert(machine, via.parse()?);
        }
        Ok(out)
    }

    /// Marks the machine as being released down to snapshot `seq`, before anything of it is
    /// erased: from then it only lives in object storage, and nothing but finishing the
    /// release (or a delete, or a newer placement) touches it here.
    pub fn set_releasing(&self, machine: &str, seq: u64) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO releasing (machine, seq) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET seq = excluded.seq",
            params![machine, seq as i64],
        )?;
        Ok(())
    }

    /// The snapshot `seq` the machine is being released down to, when it is.
    pub fn releasing(&self, machine: &str) -> anyhow::Result<Option<u64>> {
        Ok(self
            .conn
            .query_row(
                "SELECT seq FROM releasing WHERE machine = ?1",
                [machine],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .map(|s| s as u64))
    }

    pub fn transaction(&mut self) -> anyhow::Result<Txn<'_>> {
        Ok(Txn {
            tx: self.conn.transaction()?,
        })
    }
}

/// Record changes and the reply that reports them commit together, so a reply never goes out
/// for a change the host could forget.
pub struct Txn<'a> {
    tx: rusqlite::Transaction<'a>,
}

impl Txn<'_> {
    /// Stores the machine with the next `seq` and the current time on its record.
    pub fn put(&self, machine: &mut Stored) -> anyhow::Result<()> {
        let seq: i64 = self.tx.query_row(
            "INSERT INTO meta (key, value) VALUES ('seq', 1)
             ON CONFLICT (key) DO UPDATE SET value = value + 1
             RETURNING value",
            [],
            |r| r.get(0),
        )?;
        machine.record.seq = seq as u64;
        machine.record.updated_at = humantime::format_rfc3339_millis(SystemTime::now()).to_string();
        self.tx.execute(
            "INSERT INTO machines (id, slot, spec, record) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (id) DO UPDATE SET spec = excluded.spec, record = excluded.record",
            params![
                machine.spec.id,
                machine.slot,
                serde_json::to_string(&machine.spec)?,
                serde_json::to_string(&machine.record)?,
            ],
        )?;
        Ok(())
    }

    /// The machine is released and its copy kept here, as snapshot `at` holds it: hidden from
    /// everything but taking it back and erasing it. Its release is done.
    pub fn park(&self, id: &str, at: &SnapshotRef) -> anyhow::Result<()> {
        self.tx.execute(
            "INSERT INTO parked (machine, snapshot) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET snapshot = excluded.snapshot",
            params![id, serde_json::to_string(at)?],
        )?;
        self.tx
            .execute("DELETE FROM releasing WHERE machine = ?1", [id])?;
        Ok(())
    }

    /// A kept copy is the machine again (taken back by a `prepare`).
    pub fn unpark(&self, id: &str) -> anyhow::Result<()> {
        self.tx
            .execute("DELETE FROM parked WHERE machine = ?1", [id])?;
        Ok(())
    }

    pub fn remove(&self, id: &str) -> anyhow::Result<()> {
        self.tx
            .execute("DELETE FROM parked WHERE machine = ?1", [id])?;
        self.tx
            .execute("DELETE FROM machines WHERE id = ?1", [id])?;
        self.tx
            .execute("DELETE FROM snapshots WHERE machine = ?1", [id])?;
        self.tx
            .execute("DELETE FROM moved WHERE machine = ?1", [id])?;
        self.tx
            .execute("DELETE FROM forwards WHERE machine = ?1", [id])?;
        self.tx
            .execute("DELETE FROM releasing WHERE machine = ?1", [id])?;
        Ok(())
    }

    pub fn save_reply(&self, reply: &Reply) -> anyhow::Result<()> {
        self.tx.execute(
            "INSERT OR REPLACE INTO commands (id, reply, at) VALUES (?1, ?2, ?3)",
            params![reply.command, serde_json::to_string(reply)?, now_secs()],
        )?;
        Ok(())
    }

    pub fn commit(self) -> anyhow::Result<()> {
        crate::blocking(|| self.tx.commit())?;
        Ok(())
    }
}

fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<anyhow::Result<Stored>> {
    let spec: String = r.get(0)?;
    let slot: u32 = r.get(1)?;
    let record: String = r.get(2)?;
    Ok((|| {
        Ok(Stored {
            spec: serde_json::from_str(&spec)?,
            slot,
            record: serde_json::from_str(&record)?,
        })
    })())
}

fn parked_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<anyhow::Result<(Stored, SnapshotRef)>> {
    let snapshot: String = r.get(3)?;
    Ok(row(r)?.and_then(|m| Ok((m, serde_json::from_str(&snapshot)?))))
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
