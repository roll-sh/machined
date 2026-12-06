//! The state database: machines (spec with env, record, slot) and command replies. SQLite in
//! the state dir, 0600.

use std::fs::OpenOptions;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use machined_proto::{MachineRecord, MachineSpec, MachineState, Reply};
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

/// A machine's replica chain on this host: what went up to object storage, so the next upload
/// is an increment on it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chain {
    /// The generation the chain's objects are for; a new generation starts a new chain.
    pub generation: u64,
    /// The highest `seq` this machine has used anywhere (snapshots rise across hosts and
    /// generations): the next is above it.
    pub seq: u64,
    /// The newest object stored at `generation`: its seq and snapshot (the next increment's
    /// base).
    pub last: Option<(u64, String)>,
    /// When the chain's full send was taken (Unix seconds).
    pub full_at: i64,
    /// The machine's record `seq` when its newest object was taken: a sleeping machine whose
    /// record moved on since has a checkpoint to send.
    pub record_seq: u64,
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
             CREATE TABLE IF NOT EXISTS chains (
                 machine TEXT PRIMARY KEY,
                 chain TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS moved (
                 machine TEXT PRIMARY KEY,
                 was TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS evicting (
                 machine TEXT PRIMARY KEY,
                 seq INTEGER NOT NULL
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

    pub fn machines(&self) -> anyhow::Result<Vec<Stored>> {
        let mut stmt = self
            .conn
            .prepare("SELECT spec, slot, record FROM machines ORDER BY id")?;
        let rows = stmt.query_map([], row)?;
        rows.map(|r| r?).collect()
    }

    pub fn machine(&self, id: &str) -> anyhow::Result<Option<Stored>> {
        self.conn
            .query_row(
                "SELECT spec, slot, record FROM machines WHERE id = ?1",
                [id],
                row,
            )
            .optional()?
            .transpose()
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

    pub fn chain(&self, machine: &str) -> anyhow::Result<Chain> {
        let json: Option<String> = self
            .conn
            .query_row(
                "SELECT chain FROM chains WHERE machine = ?1",
                [machine],
                |r| r.get(0),
            )
            .optional()?;
        Ok(json
            .map(|j| serde_json::from_str(&j))
            .transpose()?
            .unwrap_or_default())
    }

    pub fn set_chain(&self, machine: &str, chain: &Chain) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO chains (machine, chain) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET chain = excluded.chain",
            params![machine, serde_json::to_string(chain)?],
        )?;
        Ok(())
    }

    /// Raises the machine's `seq` to at least `seq` (what another host used before it).
    pub fn seq_at_least(&self, machine: &str, seq: u64) -> anyhow::Result<()> {
        let mut chain = self.chain(machine)?;
        if chain.seq < seq {
            chain.seq = seq;
            self.set_chain(machine, &chain)?;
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

    pub fn clear_moved_from(&self, machine: &str) -> anyhow::Result<()> {
        self.conn
            .execute("DELETE FROM moved WHERE machine = ?1", [machine])?;
        Ok(())
    }

    /// Marks the machine as being evicted down to replica `seq`, before anything of it is
    /// erased: from then it only lives in object storage, and nothing but finishing the
    /// eviction (or a delete, or a newer placement) touches it here.
    pub fn set_evicting(&self, machine: &str, seq: u64) -> anyhow::Result<()> {
        self.conn.execute(
            "INSERT INTO evicting (machine, seq) VALUES (?1, ?2)
             ON CONFLICT (machine) DO UPDATE SET seq = excluded.seq",
            params![machine, seq as i64],
        )?;
        Ok(())
    }

    /// The replica `seq` the machine is being evicted down to, when it is.
    pub fn evicting(&self, machine: &str) -> anyhow::Result<Option<u64>> {
        Ok(self
            .conn
            .query_row(
                "SELECT seq FROM evicting WHERE machine = ?1",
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

    pub fn remove(&self, id: &str) -> anyhow::Result<()> {
        self.tx
            .execute("DELETE FROM machines WHERE id = ?1", [id])?;
        self.tx
            .execute("DELETE FROM chains WHERE machine = ?1", [id])?;
        self.tx
            .execute("DELETE FROM moved WHERE machine = ?1", [id])?;
        self.tx
            .execute("DELETE FROM evicting WHERE machine = ?1", [id])?;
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
        Ok(self.tx.commit()?)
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

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
