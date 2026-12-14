use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use sc_transaction_pool_api::error::Error;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::SeedableRandomState;
use sp_core::H256;

// reason: doubling requested rows covers spare buckets, control bytes and alignment.
const ENTRY_BYTES: usize = 2 * size_of::<(H256, Instant)>() + 4 * size_of::<usize>();

pub(crate) struct Bans {
    since: HashMap<H256, Instant, SeedableRandomState>,
    duration: Duration,
    expected: usize,
    budget: Arc<Budget>,
    charge: Charge,
}

impl Bans {
    pub(crate) fn try_new(
        expected: usize,
        duration: Duration,
        budget: Arc<Budget>,
        hasher: SeedableRandomState,
    ) -> Result<Self, crate::pool::PoolError> {
        let Some(_) = expected.checked_mul(2) else {
            return Err(crate::pool::PoolError::LimitOverflow);
        };
        let charge = budget.charge(size_of::<Self>())?;
        let since = HashMap::with_hasher(hasher);
        Ok(Self { since, duration, expected, budget, charge })
    }

    pub(crate) fn contains(&self, hash: &H256) -> bool {
        self.since.contains_key(hash)
    }

    pub(crate) fn duplicate(&self) -> Result<Self, Error> {
        let Ok(mut copy) = Self::try_new(
            self.expected,
            self.duration,
            Arc::clone(&self.budget),
            *self.since.hasher(),
        ) else {
            return Err(Error::ImmediatelyDropped);
        };
        copy.reserve(self.since.len())?;
        copy.since.extend(self.since.iter().map(|(hash, since)| (*hash, *since)));
        Ok(copy)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.since.is_empty()
    }

    pub(crate) fn reserve(&mut self, additional: usize) -> Result<(), Error> {
        let count = self.since.len().checked_add(additional).ok_or(Error::ImmediatelyDropped)?;
        if count <= self.since.capacity() {
            return Ok(());
        }
        let bytes = count
            .checked_next_power_of_two()
            .and_then(|count| count.max(4).checked_mul(ENTRY_BYTES))
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
            .ok_or(Error::ImmediatelyDropped)?;
        // reason: deleted buckets can reduce capacity without releasing the table allocation.
        let bytes = bytes.max(self.charge.bytes());
        let Ok(charge) = self.budget.charge(bytes) else { return Err(Error::ImmediatelyDropped) };
        let Ok(()) = self.since.try_reserve(additional) else {
            return Err(Error::ImmediatelyDropped);
        };
        self.charge = charge;
        Ok(())
    }

    pub(crate) fn ban(&mut self, now: Instant, hashes: &[H256]) -> Result<(), Error> {
        let additional = hashes
            .iter()
            .enumerate()
            .filter(|(index, hash)| {
                !self.contains(hash)
                    && hashes.get(..*index).is_some_and(|earlier| !earlier.contains(hash))
            })
            .count();
        self.reserve(additional)?;
        for hash in hashes {
            let _ = self.since.insert(*hash, now);
        }
        // reason: preserve the SDK's two-to-one cache pruning and unordered choice of survivors.
        if self.since.len() > 2 * self.expected {
            // Bound: remove one ban per pass until the expected count remains.
            while self.since.len() > self.expected {
                // reason: a count above expected contains at least one key.
                let hash =
                    self.since.keys().next().copied().expect("a count above expected holds a key");
                let _ = self.since.remove(&hash);
            }
        }
        Ok(())
    }

    pub(crate) fn clear_timeouts(&mut self, now: Instant) {
        // reason: elapsed time preserves the SDK's inclusive expiry without overflowing Instant
        // when the configured duration is larger than the clock's representable future.
        self.since.retain(|_, since| now.saturating_duration_since(*since) <= self.duration);
    }
}

#[cfg(test)]
mod tests;
