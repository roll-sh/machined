//! Warm images: what the control plane expects machines here to run, pulled (and a VM's root
//! disk built) before a create, a start or a wake asks, within what the disk can spare. Images
//! no machine here uses give way, least recently used first, as the disk fills.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use machined_proto::{MAX_WARM, Tier, image_digest};
use tracing::{info, warn};

use super::Agent;
use crate::runtime::Runtime;

/// How often the list is gone over again without a new one (images evicted meanwhile, room
/// made, a pull that failed).
const WARM_EVERY: Duration = Duration::from_secs(60);
/// Images are only warmed while what the disk holds besides the chunk cache (which gives way to
/// everything else) stays under this share of it, and this much is free.
const WARM_UNDER_PERCENT: u64 = 55;
const WARM_FREE: u64 = 48 << 30;
/// Past this share, or under this much free, every image no machine here uses goes.
const PRESSED_PERCENT: u64 = 65;
const PRESSED_FREE: u64 = 24 << 30;

/// What the control plane last asked to keep warm.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Wanted {
    pub images: Vec<String>,
    /// Of `images`, those that need a VM's root disk.
    pub vm: Vec<String>,
}

/// What the disk can spare for images, from its size, what's free and what the chunk cache holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Room {
    pub warm: bool,
    pub pressed: bool,
}

pub(crate) fn room(total: u64, free: u64, cache: u64) -> Room {
    let used = total.saturating_sub(free).saturating_sub(cache);
    let share = |percent: u64| total / 100 * percent;
    Room {
        warm: used < share(WARM_UNDER_PERCENT) && free >= WARM_FREE,
        pressed: used > share(PRESSED_PERCENT) || free < PRESSED_FREE,
    }
}

impl<R: Runtime> Agent<R> {
    /// [`ServerMessage::Warm`](machined_proto::ServerMessage::Warm): the first
    /// [`MAX_WARM`] images pinned by digest.
    pub fn receive_warm(&self, images: Vec<String>, vm_images: Vec<String>) {
        let mut wanted = Wanted::default();
        for image in images {
            if wanted.images.len() == MAX_WARM {
                break;
            }
            if image_digest(&image).is_none() {
                warn!(image, "not warming an image that isn't pinned by digest");
                continue;
            }
            if !wanted.images.contains(&image) {
                if vm_images.contains(&image) {
                    wanted.vm.push(image.clone());
                }
                wanted.images.push(image);
            }
        }
        self.warm.send_if_modified(|w| {
            let changed = *w != wanted;
            *w = wanted;
            changed
        });
    }

    /// Goes over the wanted images whenever they change, and every [`WARM_EVERY`].
    pub async fn warm_loop(self: Arc<Self>) -> anyhow::Result<()> {
        let mut wanted = self.warm.subscribe();
        loop {
            let list = wanted.borrow_and_update().clone();
            self.warm_once(&list).await;
            tokio::select! {
                _ = wanted.changed() => {}
                _ = tokio::time::sleep(WARM_EVERY) => {}
            }
        }
    }

    /// Evicts what the disk can't keep, then pulls what's wanted while it has room. Answers the
    /// images it warmed.
    pub async fn warm_once(&self, wanted: &Wanted) -> usize {
        let pressed = self.room().await.pressed;
        let evicted = self
            .runtime
            .evict_images(self.images_needed(wanted), pressed)
            .await;
        if evicted > 0 {
            info!(evicted, pressed, "evicted cold images");
        }
        let tiers = self.runtime.tiers();
        let mut warmed = 0;
        for image in &wanted.images {
            let tier = if wanted.vm.contains(image) && tiers.contains(&Tier::Vm) {
                Tier::Vm
            } else {
                Tier::Shared
            };
            // Re-read for every image: a pull takes room.
            if !self.room().await.warm {
                info!(image, "not warming: the disk has no room to spare");
                break;
            }
            let started = Instant::now();
            match self.runtime.warm(image, Some(tier)).await {
                Ok(()) => {
                    warmed += 1;
                    info!(
                        image,
                        tier = tier.as_str(),
                        ms = started.elapsed().as_millis() as u64,
                        "warm"
                    );
                }
                Err(e) => warn!(image, error = %e, "warming an image"),
            }
        }
        warmed
    }

    async fn room(&self) -> Room {
        let host = self.runtime.host().await;
        let cache = self.storage.cache().map_or(0, |c| c.bytes);
        room(host.disk_total_bytes, host.disk_free_bytes, cache)
    }

    /// The digests of every image a machine here (or a copy kept here) runs, and those wanted.
    fn images_needed(&self, wanted: &Wanted) -> HashSet<String> {
        let shared = self.shared();
        let machines = shared.store.machines().unwrap_or_default();
        let parked = shared.store.parked().unwrap_or_default();
        machines
            .iter()
            .chain(parked.iter().map(|(p, _)| p))
            .map(|m| m.spec.image.as_str())
            .chain(wanted.images.iter().map(String::as_str))
            .filter_map(image_digest)
            .map(str::to_string)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::room;

    const GB: u64 = 1 << 30;

    #[test]
    fn images_are_warmed_only_while_the_disk_has_room_and_go_when_it_fills() {
        let total = 1000 * GB;
        // 100 GB used besides a 500 GB chunk cache: the cache gives way, so there's room.
        let r = room(total, total - 600 * GB, 500 * GB);
        assert!(r.warm && !r.pressed);
        // 600 GB of machines' data: no more warming, nothing evicted yet.
        let r = room(total, total - 600 * GB, 0);
        assert!(!r.warm && !r.pressed);
        // 700 GB: images no machine uses go.
        let r = room(total, total - 700 * GB, 0);
        assert!(!r.warm && r.pressed);
        // A small disk nearly full is pressed whatever the shares say.
        let r = room(100 * GB, 20 * GB, 70 * GB);
        assert!(!r.warm && r.pressed);
    }
}
