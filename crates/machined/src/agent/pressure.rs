//! A shared machine's memory isn't reserved, so the host can run short. The control plane acts
//! first (it places no new shared machines under 15 % free, and moves machines away under 10 %:
//! the machines repo's docs/moves.md, "Pressure"); this is the hard floor under it, for when
//! that isn't fast enough. Under `pressure_available_bytes` machined **sleeps** one machine
//! (its memory goes to a checkpoint on disk, and the control plane wakes it on a host with
//! room), stops it only when the sleep fails, and checks again.
//!
//! Which machine, in order ([`order`]):
//! 0. Spare machines (`MachineSpec::spare`) before every other: they run on what's left.
//! 1. Shared machines before VMs. A VM counts for what it holds (its balloon gives back what
//!    its guest frees, and the control plane places by that plus a margin), so one that grows
//!    back can cause this too; it's slept after every shared machine, by the same rules.
//! 2. A machine within its size is the last touched: one using under half its size goes after
//!    every other option.
//! 3. The machine whose use grew most over the last five minutes (`growth_window`) first, then
//!    the one using
//!    most: whoever just grew is most likely the cause, and a steady machine isn't punished for
//!    being big.

use std::cmp::Reverse;
use std::time::{Duration, Instant};

use machined_proto::{Cause, ErrorCode, MachineState, Tier};
use tracing::warn;

use super::{Agent, host_error};
use crate::runtime::Runtime;

/// How far back a machine's growth is measured, by default.
pub const GROWTH_WINDOW: Duration = Duration::from_secs(300);
/// Samples kept per machine (one per usage interval, within the window).
pub const MAX_SAMPLES: usize = 64;

/// A running machine the host could relieve itself of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub id: String,
    pub spare: bool,
    pub vm: bool,
    /// Its size's memory.
    pub size_bytes: u64,
    pub memory_bytes: u64,
    /// How much its use grew over the growth window.
    pub growth_bytes: u64,
}

/// The order machines are slept (or stopped) in under host pressure; see the module's doc.
pub fn order(mut candidates: Vec<Candidate>) -> Vec<Candidate> {
    candidates.sort_by_key(|c| {
        (
            !c.spare,
            c.vm,
            c.memory_bytes.saturating_mul(2) < c.size_bytes,
            Reverse(c.growth_bytes),
            Reverse(c.memory_bytes),
        )
    });
    candidates
}

/// Each machine's recent memory samples, for its growth.
#[derive(Default)]
pub struct History(std::collections::HashMap<String, std::collections::VecDeque<(Instant, u64)>>);

impl History {
    /// Notes each running machine's use now; machines not running are forgotten.
    pub fn note(
        &mut self,
        now: Instant,
        window: Duration,
        machines: impl IntoIterator<Item = (String, u64)>,
    ) {
        let mut seen = std::collections::HashSet::new();
        for (id, bytes) in machines {
            let samples = self.0.entry(id.clone()).or_default();
            while samples
                .front()
                .is_some_and(|(at, _)| now.duration_since(*at) > window)
                || samples.len() >= MAX_SAMPLES
            {
                samples.pop_front();
            }
            samples.push_back((now, bytes));
            seen.insert(id);
        }
        self.0.retain(|id, _| seen.contains(id));
    }

    /// How much `id`'s use now is above its lowest within the window.
    pub fn growth(&self, id: &str, now_bytes: u64) -> u64 {
        let low = self
            .0
            .get(id)
            .and_then(|s| s.iter().map(|(_, b)| *b).min())
            .unwrap_or(now_bytes);
        now_bytes.saturating_sub(low)
    }
}

impl<R: Runtime> Agent<R> {
    pub(super) async fn relieve_pressure(&self) -> anyhow::Result<()> {
        let floor = self.config.pressure_available_bytes;
        loop {
            let host = self.runtime.host().await;
            if host.memory_available_bytes >= floor {
                return Ok(());
            }
            let usage = self.runtime.usage().await;
            let specs: std::collections::HashMap<String, (Tier, bool, u64)> = self
                .shared()
                .store
                .machines()?
                .into_iter()
                .map(|m| {
                    (
                        m.spec.id,
                        (
                            m.spec.tier,
                            m.spec.spare,
                            crate::memory::memory_limit(m.spec.size),
                        ),
                    )
                })
                .collect();
            let candidates = {
                let history = self
                    .memory_history
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                usage
                    .iter()
                    .filter_map(|u| {
                        let (tier, spare, size_bytes) = *specs.get(&u.id)?;
                        Some(Candidate {
                            id: u.id.clone(),
                            spare,
                            vm: tier == Tier::Vm,
                            size_bytes,
                            memory_bytes: u.memory_bytes,
                            growth_bytes: history.growth(&u.id, u.memory_bytes),
                        })
                    })
                    .collect()
            };
            let mut relieved = false;
            for c in order(candidates) {
                let lock = self.machine_lock(&c.id);
                let Ok(_guard) = lock.try_lock() else {
                    continue; // A command is working on it; take the next.
                };
                let Some(mut m) = self.shared().store.machine(&c.id)? else {
                    continue;
                };
                if m.record.state != MachineState::Running {
                    continue;
                }
                // Its disk isn't served yet (machined just restarted): sleeping it would wait
                // on the disk with the lock that serving it needs.
                if self.unserved(&c.id).await {
                    continue;
                }
                let chosen = if c.spare {
                    "machine runs on what the others leave: its use grew"
                } else {
                    "machine's use grew the most lately"
                };
                let why = format!(
                    "the host was short of memory ({} MiB available, under {} MiB), and this \
                     {chosen} (by {} MiB, to {} MiB of its {} MiB)",
                    host.memory_available_bytes >> 20,
                    floor >> 20,
                    c.growth_bytes >> 20,
                    c.memory_bytes >> 20,
                    c.size_bytes >> 20,
                );
                warn!(machine = %c.id, memory_mib = c.memory_bytes >> 20, growth_mib = c.growth_bytes >> 20, "memory pressure: sleeping a machine");
                let state = match self.runtime.checkpoint(m.machine()).await {
                    Ok(()) => {
                        self.writeback_now.notify_one();
                        m.record.error = Some(host_error(
                            ErrorCode::NoCapacity,
                            format!("slept: {why}. It wakes on a host with room."),
                        ));
                        MachineState::Sleeping
                    }
                    Err(e) => {
                        warn!(machine = %c.id, error = %e, "sleeping under memory pressure failed; stopping it");
                        if let Err(e) = self.runtime.stop(m.machine()).await {
                            warn!(machine = %c.id, error = %e, "stopping under memory pressure");
                            continue;
                        }
                        m.record.error = Some(host_error(
                            ErrorCode::NoCapacity,
                            format!(
                                "stopped: {why}; sleeping it failed. It starts again on a host \
                                 with room."
                            ),
                        ));
                        MachineState::Stopped
                    }
                };
                m.record.state = state;
                m.record.disk_used_bytes = self.disk_used(&m).await;
                self.store_record(&mut m, Cause::MemoryPressure)?;
                relieved = true;
                break;
            }
            if !relieved {
                warn!(
                    available_mib = host.memory_available_bytes >> 20,
                    "memory pressure, but no machine could be slept or stopped"
                );
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(id: &str, vm: bool, size_mib: u64, memory_mib: u64, growth_mib: u64) -> Candidate {
        Candidate {
            id: id.into(),
            spare: false,
            vm,
            size_bytes: size_mib << 20,
            memory_bytes: memory_mib << 20,
            growth_bytes: growth_mib << 20,
        }
    }

    fn ids(v: Vec<Candidate>) -> Vec<String> {
        order(v).into_iter().map(|c| c.id).collect()
    }

    #[test]
    fn the_machine_that_just_grew_goes_before_the_biggest() {
        assert_eq!(
            ids(vec![
                c("big_steady", false, 16_384, 14_000, 0),
                c("grew", false, 4_096, 3_500, 3_000),
                c("vm", true, 32_768, 30_000, 30_000),
            ]),
            ["grew", "big_steady", "vm"]
        );
    }

    #[test]
    fn a_spare_machine_goes_before_any_other() {
        let spare = Candidate {
            spare: true,
            ..c("ci", true, 8_192, 1_000, 0)
        };
        assert_eq!(
            ids(vec![c("grew", false, 4_096, 3_500, 3_000), spare]),
            ["ci", "grew"]
        );
    }

    #[test]
    fn a_machine_under_half_its_size_is_last_while_another_exists() {
        assert_eq!(
            ids(vec![
                c("small_use_grew", false, 16_384, 6_000, 6_000),
                c("full", false, 2_048, 1_900, 100),
            ]),
            ["full", "small_use_grew"]
        );
        // Without another option it can still go.
        assert_eq!(ids(vec![c("only", false, 16_384, 6_000, 0)]), ["only"]);
    }

    #[test]
    fn growth_is_measured_from_the_lowest_use_in_the_window() {
        let mut h = History::default();
        let t0 = Instant::now();
        h.note(
            t0,
            GROWTH_WINDOW,
            [("a".to_string(), 500), ("b".to_string(), 900)],
        );
        h.note(
            t0 + Duration::from_secs(10),
            GROWTH_WINDOW,
            [("a".to_string(), 2_000)],
        );
        assert_eq!(h.growth("a", 2_000), 1_500);
        assert_eq!(h.growth("b", 900), 0, "forgotten once not running");
        // Past the window, the old low is gone.
        h.note(
            t0 + GROWTH_WINDOW + Duration::from_secs(5),
            GROWTH_WINDOW,
            [("a".to_string(), 2_100)],
        );
        assert_eq!(h.growth("a", 2_100), 100);
    }
}
