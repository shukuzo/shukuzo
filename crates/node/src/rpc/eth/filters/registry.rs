use core::time::Duration;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::FutureExt as _;
use jsonrpsee::core::server::ConnectionId;
use jsonrpsee::types::ErrorObjectOwned;
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::SeedableRandomState;
use sp_core::U256;
use tokio::time::Instant;

use crate::rpc::RpcError;
use crate::rpc::eth::filters::Progress;
use crate::rpc::eth::logs::Filter;

/// Filters idle for the time of 100 Finney blocks release their registrations and retained bytes.
const IDLE: Duration = Duration::from_secs(20 * 60);

/// Minimum retained bucket count before shrinking the client count map.
const MIN_CLIENT_CAPACITY: usize = 16;

#[cfg(test)]
mod tests;

/// The connection's registration quota and the dedicated Ethereum filter budget.
#[derive(Clone)]
pub(crate) struct Owner {
    pub maximum: usize,
    pub budget: Arc<Budget>,
}

struct Entry {
    owner: ConnectionId,
    order_key: (Instant, u64),
    lease: Arc<Lease>,
}

impl Entry {
    fn expired(&self, elapsed: Duration) -> bool {
        elapsed >= IDLE && self.lease.progress.try_lock().is_ok()
    }
}

/// A filter's fixed predicate beside its delivery progress, which polls take in turn.
pub(crate) struct Lease {
    filter: Option<Arc<Filter>>,
    progress: tokio::sync::Mutex<Progress>,
    #[expect(dead_code, reason = "the lease holds its filter budget until it drops")]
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
    records: BTreeMap<u64, Entry>,
    order: BTreeMap<(Instant, u64), u64>,
    clients: HashMap<ConnectionId, usize, SeedableRandomState>,
    next: u64,
    order_seq: u64,
    expiring: bool,
}

pub(crate) struct Registry {
    entries: Mutex<Entries>,
    seed: [u64; 2],
    spawner: sc_rpc::SubscriptionTaskExecutor,
}

impl Registry {
    pub(crate) fn new(spawner: sc_rpc::SubscriptionTaskExecutor, seed: [u64; 2]) -> Self {
        let [hash_seed, _] = seed;
        Self {
            entries: Mutex::new(Entries {
                records: BTreeMap::new(),
                order: BTreeMap::new(),
                clients: HashMap::with_hasher(crate::rpc::serving::seed_hasher(hash_seed)),
                next: 0,
                order_seq: 0,
                expiring: false,
            }),
            seed,
            spawner,
        }
    }

    pub(crate) fn create(
        self: &Arc<Self>,
        client: ConnectionId,
        maximum: usize,
        charge: Charge,
        filter: Option<Filter>,
        progress: Progress,
    ) -> Result<U256, RpcError> {
        let mut entries = self.entries.lock();
        let _ = entries.expire_ready();
        if entries.records.len() >= crate::rpc::eth::filters::MAX_FILTERS {
            return Err(RpcError::from(crate::rpc::eth::EthError::Internal(
                "maximum active filters reached",
            )));
        }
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
        let now = Instant::now();
        let order_key = entries.next_order_key(now);
        *entries.clients.entry(client).or_insert(0) += 1;
        let _ = entries.order.insert(order_key, id);
        let _ = entries.records.insert(
            id,
            Entry {
                owner: client,
                order_key,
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

    pub(crate) fn lease(&self, id: u64) -> Result<Arc<Lease>, RpcError> {
        let mut entries = self.entries.lock();
        if let Some(entry) = entries.records.get(&id)
            && !entry.expired(entry.order_key.0.elapsed())
        {
            return Ok(Arc::clone(&entry.lease));
        }
        let _ = entries.remove(id);
        Err(missing(id))
    }

    pub(crate) fn renewed(&self, id: u64) {
        let mut entries = self.entries.lock();
        let Some(old_key) = entries.records.get(&id).map(|entry| entry.order_key) else { return };
        let _ = entries.order.remove(&old_key);
        let now = Instant::now();
        let new_key = entries.next_order_key(now);
        let _ = entries.order.insert(new_key, id);
        if let Some(entry) = entries.records.get_mut(&id) {
            entry.order_key = new_key;
        }
    }

    pub(crate) fn uninstall(&self, id: u64) -> Result<bool, RpcError> {
        let mut entries = self.entries.lock();
        let Some(entry) = entries.remove(id) else { return Err(missing(id)) };
        if entry.expired(entry.order_key.0.elapsed()) {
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
                // Bound: each tick pops overdue entries from the front of the queue until empty.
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
        let next = entries.expire_ready();
        if entries.records.is_empty() {
            entries.expiring = false;
            None
        } else {
            Some(next)
        }
    }
}

impl Entries {
    fn next_order_key(&mut self, at: Instant) -> (Instant, u64) {
        let seq = self.order_seq;
        self.order_seq = self.order_seq.wrapping_add(1);
        (at, seq)
    }

    fn expire_ready(&mut self) -> Duration {
        let now = Instant::now();
        let mut deferred = Vec::new();
        // Bound: inspects only overdue entries at the head of `order`.
        let next = loop {
            let Some((&(touched, _), &_id)) = self.order.first_key_value() else { break IDLE };
            let elapsed = now.saturating_duration_since(touched);
            if elapsed < IDLE {
                break IDLE.saturating_sub(elapsed);
            }
            let Some((key, id)) = self.order.pop_first() else { break IDLE };
            let is_idle =
                self.records.get(&id).is_some_and(|entry| entry.lease.progress.try_lock().is_ok());
            if is_idle {
                let _ = self.remove_without_order(id);
            } else if self.records.contains_key(&id) {
                // Currently polled; keep it out of the loop and re-insert after checking others.
                deferred.push((key, id));
            }
        };
        for (key, id) in deferred {
            let _ = self.order.insert(key, id);
        }
        next
    }

    fn remove(&mut self, id: u64) -> Option<Entry> {
        let entry = self.remove_without_order(id)?;
        let _ = self.order.remove(&entry.order_key);
        Some(entry)
    }

    fn remove_without_order(&mut self, id: u64) -> Option<Entry> {
        let entry = self.records.remove(&id)?;
        if let Some(count) = self.clients.get_mut(&entry.owner) {
            *count -= 1;
            if *count == 0 {
                let _ = self.clients.remove(&entry.owner);
                if self.clients.capacity() > 4 * self.clients.len().max(MIN_CLIENT_CAPACITY) {
                    self.clients.shrink_to_fit();
                }
            }
        }
        Some(entry)
    }
}

fn missing(id: u64) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(
        -32603,
        format!("Filter id {id} does not exist."),
        None::<()>,
    )))
}

const ROUNDS: u8 = 4;
const HALF: u32 = u64::BITS / 2;
/// A keyed permutation keeps the full Index width and never repeats a serial in this endpoint.
/// A fresh key space on restart keeps old bearer IDs independent of the next process.
fn opaque(seed: [u64; 2], serial: u64) -> u64 {
    let mask = u64::MAX >> HALF;
    let (mut left, mut right) = (serial >> HALF, serial & mask);
    let [seed_left, seed_right] = seed.map(u64::to_le_bytes);
    for round in 0..ROUNDS {
        let input = [seed_left, seed_right, u64::from(round).to_le_bytes(), right.to_le_bytes()];
        let hash = u64::from_le_bytes(sp_core::hashing::blake2_64(input.as_flattened())) & mask;
        (left, right) = (right, left ^ hash);
    }
    (left << HALF) | right
}
