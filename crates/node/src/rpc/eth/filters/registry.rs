use core::hash::BuildHasherDefault;
use core::time::Duration;
use std::collections::{BTreeMap, HashMap};
use std::hash::DefaultHasher;
use std::sync::Arc;

use futures::FutureExt as _;
use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::ErrorObjectOwned;
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use sp_core::U256;
use tokio::time::Instant;

use crate::rpc::RpcError;
use crate::rpc::eth::filters::Progress;
use crate::rpc::eth::logs::Filter;

/// Filters idle for the time of 100 Finney blocks release their registrations and retained bytes.
const IDLE: Duration = Duration::from_secs(20 * 60);

#[cfg(test)]
mod tests;

/// The connection's registration quota and the endpoint's shared input budget.
#[derive(Clone)]
pub(crate) struct Owner {
    pub maximum: usize,
    pub budget: Arc<Budget>,
}

struct Entry {
    owner: Option<ConnectionId>,
    touched: Instant,
    lease: Arc<Lease>,
}

/// A filter's fixed predicate beside its delivery progress, which polls take in turn.
pub(crate) struct Lease {
    filter: Option<Arc<Filter>>,
    progress: tokio::sync::Mutex<Progress>,
    #[expect(dead_code, reason = "the lease holds its input budget until it drops")]
    charge: Charge,
}

impl Lease {
    pub(crate) fn filter(&self) -> Option<&Arc<Filter>> {
        self.filter.as_ref()
    }

    pub(crate) fn progress(&self) -> &tokio::sync::Mutex<Progress> {
        &self.progress
    }
}

struct Entries {
    records: BTreeMap<usize, Entry>,
    clients: HashMap<Option<ConnectionId>, usize, BuildHasherDefault<DefaultHasher>>,
    next: usize,
    expiring: bool,
}

pub(crate) struct Registry {
    entries: Mutex<Entries>,
    seed: [u64; 2],
    spawner: sc_rpc::SubscriptionTaskExecutor,
}

impl Registry {
    pub(crate) fn new(spawner: sc_rpc::SubscriptionTaskExecutor, seed: [u64; 2]) -> Self {
        Self {
            entries: Mutex::new(Entries {
                records: BTreeMap::new(),
                clients: HashMap::with_hasher(BuildHasherDefault::new()),
                next: 0,
                expiring: false,
            }),
            seed,
            spawner,
        }
    }

    pub(crate) fn create(
        self: &Arc<Self>,
        client: Option<ConnectionId>,
        maximum: usize,
        charge: Charge,
        filter: Option<Filter>,
        progress: Progress,
    ) -> Result<U256, RpcError> {
        let mut entries = self.entries.lock();
        if entries.clients.get(&client).copied().unwrap_or(0) >= maximum {
            return Err(RpcError::from(crate::rpc::eth::EthError::Internal(
                "maximum filters for this client reached",
            )));
        }
        let next = entries
            .next
            .checked_add(1)
            .ok_or(crate::rpc::eth::EthError::Internal("filter IDs exhausted"))?;
        entries.next = next;
        let id = opaque(self.seed, next);
        *entries.clients.entry(client).or_insert(0) += 1;
        let _ = entries.records.insert(
            id,
            Entry {
                owner: client,
                touched: Instant::now(),
                lease: Arc::new(Lease {
                    filter: filter.map(Arc::new),
                    progress: tokio::sync::Mutex::new(progress),
                    charge,
                }),
            },
        );
        if !entries.expiring {
            entries.expiring = true;
            self.spawn_expiration();
        }
        Ok(U256::from(id))
    }

    pub(crate) fn lease(&self, id: usize) -> Result<Arc<Lease>, RpcError> {
        let mut entries = self.entries.lock();
        if let Some(entry) = entries.records.get(&id)
            && (entry.touched.elapsed() < IDLE || entry.lease.progress.try_lock().is_err())
        {
            return Ok(Arc::clone(&entry.lease));
        }
        let _ = entries.remove(id);
        Err(missing(id))
    }

    pub(crate) fn renewed(&self, id: usize) {
        if let Some(entry) = self.entries.lock().records.get_mut(&id) {
            entry.touched = Instant::now();
        }
    }

    pub(crate) fn uninstall(&self, id: usize) -> Result<bool, RpcError> {
        let mut entries = self.entries.lock();
        let Some(entry) = entries.remove(id) else { return Err(missing(id)) };
        if entry.touched.elapsed() >= IDLE && entry.lease.progress.try_lock().is_ok() {
            return Err(missing(id));
        }
        Ok(true)
    }

    fn spawn_expiration(self: &Arc<Self>) {
        // An idle task does not keep the endpoint alive between scans.
        let registry = Arc::downgrade(self);
        self.spawner.spawn(
            "ethereum-filter-expiration",
            None,
            async move {
                let mut delay = IDLE;
                // Bound: Each tick scans once until the registry is dropped or empty.
                loop {
                    tokio::time::sleep(delay).await;
                    let Some(active) = registry.upgrade() else { return };
                    let Some(next) = active.expire() else { return };
                    delay = next;
                }
            }
            .boxed(),
        );
    }

    fn expire(&self) -> Option<Duration> {
        let mut entries = self.entries.lock();
        let mut next = IDLE;
        let mut expired = Vec::new();
        for (id, entry) in &entries.records {
            let elapsed = entry.touched.elapsed();
            if elapsed >= IDLE {
                if entry.lease.progress.try_lock().is_ok() {
                    expired.push(*id);
                }
            } else {
                next = next
                    .min(IDLE.checked_sub(elapsed).expect("elapsed is below the lease duration"));
            }
        }
        for id in expired {
            let _ = entries.remove(id);
        }
        if entries.records.is_empty() {
            entries.expiring = false;
            None
        } else {
            Some(next)
        }
    }
}

impl Entries {
    fn remove(&mut self, id: usize) -> Option<Entry> {
        let entry = self.records.remove(&id)?;
        if let Some(count) = self.clients.get_mut(&entry.owner) {
            *count -= 1;
            if *count == 0 {
                let _ = self.clients.remove(&entry.owner);
            }
        }
        Some(entry)
    }
}

fn missing(id: usize) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
        -32603,
        format!("Filter id {id} does not exist."),
        None::<()>,
    )))
}

const ROUNDS: u8 = 4;
const HALF: u32 = usize::BITS / 2;
/// A keyed permutation keeps the full Index width and never repeats a serial in this endpoint.
/// A fresh key space on restart keeps old bearer IDs independent of the next process.
fn opaque(seed: [u64; 2], serial: usize) -> usize {
    let mask = usize::MAX >> HALF;
    let hash_mask = u64::try_from(mask).expect("half a pointer fits a u64 hash");
    let (mut left, mut right) = (serial >> HALF, serial & mask);
    let [seed_left, seed_right] = seed.map(u64::to_le_bytes);
    for round in 0..ROUNDS {
        let right_word = u64::try_from(right).expect("half a pointer fits in u64");
        let input =
            [seed_left, seed_right, u64::from(round).to_le_bytes(), right_word.to_le_bytes()];
        let hash =
            u64::from_le_bytes(sp_core::hashing::blake2_64(input.as_flattened())) & hash_mask;
        let half = usize::try_from(hash).expect("the masked hash fits half a pointer");
        (left, right) = (right, left ^ half);
    }
    (left << HALF) | right
}
