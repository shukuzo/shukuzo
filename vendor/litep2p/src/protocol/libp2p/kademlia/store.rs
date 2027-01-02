// Copyright 2023 litep2p developers
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! Memory store implementation for Kademlia.

use crate::protocol::libp2p::kademlia::{
    config::DEFAULT_PROVIDER_TTL,
    record::{ContentProvider, Key, ProviderRecord, Record},
};

use std::{
    collections::{hash_map::Entry, HashMap},
    time::{Duration, Instant},
};

/// Logging target for the file.
const LOG_TARGET: &str = "litep2p::ipfs::kademlia::store";

/// Bytes of a provider record in one place of the store, which an ordinary record with all its
/// addresses does not fill.
const PLACE_BYTES: usize = 4096;

/// Memory store.
pub struct MemoryStore {
    /// Configuration.
    config: MemoryStoreConfig,
    /// Records.
    records: HashMap<Key, Record>,
    /// Provider records.
    provider_keys: HashMap<Key, Vec<ProviderRecord>>,
    /// Free places for provider records.
    free_places: usize,
}

impl MemoryStore {
    /// Create new [`MemoryStore`] with the provided configuration.
    pub fn with_config(config: MemoryStoreConfig) -> Self {
        Self {
            free_places: config.max_providers,
            config,
            records: HashMap::new(),
            provider_keys: HashMap::new(),
        }
    }

    /// Try to get record from local store for `key`.
    pub fn get(&mut self, key: &Key) -> Option<&Record> {
        let is_expired = self
            .records
            .get(key)
            .is_some_and(|record| record.is_expired(std::time::Instant::now()));

        if is_expired {
            self.records.remove(key);
            None
        } else {
            self.records.get(key)
        }
    }

    /// Store record.
    pub fn put(&mut self, record: Record) {
        if record.value.len() >= self.config.max_record_size_bytes {
            tracing::warn!(
                target: LOG_TARGET,
                key = ?record.key,
                publisher = ?record.publisher,
                size = record.value.len(),
                max_size = self.config.max_record_size_bytes,
                "discarding a DHT record that exceeds the configured size limit",
            );
            return;
        }

        let len = self.records.len();
        match self.records.entry(record.key.clone()) {
            Entry::Occupied(mut entry) => {
                // Lean towards the new record.
                if let (Some(stored_record_ttl), Some(new_record_ttl)) =
                    (entry.get().expires, record.expires)
                {
                    if stored_record_ttl > new_record_ttl {
                        return;
                    }
                }

                entry.insert(record);
            }

            Entry::Vacant(entry) => {
                if len >= self.config.max_records {
                    tracing::warn!(
                        target: LOG_TARGET,
                        max_records = self.config.max_records,
                        "discarding a DHT record, because maximum memory store size reached",
                    );
                    return;
                }

                entry.insert(record);
            }
        }
    }

    /// Try to get providers from local store for `key`.
    ///
    /// Returns a non-empty list of providers, if any.
    pub fn get_providers(&mut self, key: &Key) -> Vec<ContentProvider> {
        let now = Instant::now();
        let drop_key = self.provider_keys.get_mut(key).is_some_and(|providers| {
            retain(providers, &mut self.free_places, |p| !p.is_expired(now));

            providers.is_empty()
        });

        if drop_key {
            self.provider_keys.remove(key);

            Vec::default()
        } else {
            self.provider_keys
                .get(key)
                .cloned()
                .unwrap_or_else(Vec::default)
                .into_iter()
                .map(|p| ContentProvider {
                    peer: p.provider,
                    addresses: p.addresses,
                })
                .collect()
        }
    }

    /// Try to add a provider for `key`. If there are already `max_providers_per_key` for
    /// this `key`, the new provider is only inserted if its closer to `key` than
    /// the furthest already inserted provider. The furthest provider is then discarded.
    ///
    /// Returns `true` if the provider was added, `false` otherwise.
    pub fn put_provider(&mut self, key: Key, provider: ContentProvider) -> bool {
        // Make sure we have no more than `max_provider_addresses`.
        let ContentProvider { peer, mut addresses } = provider;
        addresses.truncate(self.config.max_provider_addresses);
        addresses.shrink_to_fit();

        let now = Instant::now();
        let provider_record = ProviderRecord {
            key,
            provider: peer,
            addresses,
            expires: now + self.config.provider_ttl,
        };
        let needed = places(&provider_record);
        if needed > self.config.max_providers || self.config.max_providers_per_key == 0 {
            return false;
        }

        // Expire stale entries for this key, reject a distant provider, or handle replacement
        // before making room.
        if let Some(providers) = self.provider_keys.get_mut(&provider_record.key) {
            retain(providers, &mut self.free_places, |p| !p.is_expired(now));

            // Providers under every key are sorted by distance from the provided key, with
            // equal distances meaning peer IDs (more strictly, their hashes) are equal.
            let distance = provider_record.distance();
            match providers.binary_search_by(|p| p.distance().cmp(&distance)) {
                Ok(i) => {
                    self.free_places += places(&providers[i]);
                    if needed <= self.free_places {
                        providers[i] = provider_record;
                        self.free_places -= needed;
                        return true;
                    }
                    providers.remove(i);
                }
                Err(i) if i == self.config.max_providers_per_key => {
                    tracing::trace!(
                        target: LOG_TARGET,
                        key = ?provider_record.key,
                        provider = ?provider_record.provider,
                        max_providers_per_key = self.config.max_providers_per_key,
                        "discarding a provider record, because it's further than \
                         existing `max_providers_per_key`",
                    );

                    return false;
                }
                Err(i) => {
                    if providers.len() == self.config.max_providers_per_key {
                        let furthest = providers.pop().expect("max_providers_per_key > 0; qed");
                        self.free_places += places(&furthest);
                    }
                    if needed <= self.free_places {
                        providers.insert(i, provider_record);
                        self.free_places -= needed;
                        return true;
                    }
                }
            }
            if providers.is_empty() {
                self.provider_keys.remove(&provider_record.key);
            }
        }

        if needed > self.free_places {
            self.make_room(needed, now);
        }

        let providers = self.provider_keys.entry(provider_record.key.clone()).or_default();
        let i = providers
            .binary_search_by(|p| p.distance().cmp(&provider_record.distance()))
            .unwrap_or_else(|i| i);
        providers.insert(i, provider_record);
        self.free_places -= needed;

        true
    }

    /// Discard provider records until `needed` places are free: the expired ones, then, while that
    /// is not enough, the half that expires first of what the providers with the most places have.
    fn make_room(&mut self, needed: usize, now: Instant) {
        self.retain_providers(|record| !record.is_expired(now));

        while needed > self.free_places {
            let mut held = HashMap::new();
            for record in self.provider_keys.values().flatten() {
                *held.entry(record.provider).or_insert(0) += places(record);
            }

            let most = *held.values().max().expect("needed <= max_providers; qed");

            let records = self.provider_keys.values().flatten();
            let mut expires: Vec<_> =
                records.filter(|p| held[&p.provider] == most).map(|p| p.expires).collect();
            let middle = (expires.len() - 1) / 2;
            let last = *expires.select_nth_unstable(middle).1;
            self.retain_providers(|p| held[&p.provider] != most || p.expires > last);
        }
    }

    /// Discard the other provider records and credit their places.
    fn retain_providers(&mut self, keep: impl Fn(&ProviderRecord) -> bool) {
        self.provider_keys.retain(|_, providers| {
            retain(providers, &mut self.free_places, &keep);
            !providers.is_empty()
        });
    }
}

/// Places a provider record takes in the store.
fn places(record: &ProviderRecord) -> usize {
    let bytes = size_of::<ProviderRecord>() +
        record.key.as_ref().len() +
        record.addresses.iter().map(|address| size_of_val(address) + address.len()).sum::<usize>();
    bytes.div_ceil(PLACE_BYTES)
}

/// Keep matching records and credit the places of discarded ones.
fn retain(
    providers: &mut Vec<ProviderRecord>,
    free_places: &mut usize,
    keep: impl Fn(&ProviderRecord) -> bool,
) {
    providers.retain(|p| {
        let kept = keep(p);
        if !kept {
            *free_places += places(p);
        }
        kept
    });
}

pub struct MemoryStoreConfig {
    /// Maximum number of records to store.
    pub max_records: usize,

    /// Maximum size of a record in bytes.
    pub max_record_size_bytes: usize,

    /// Maximum number of provider records this node stores. A record larger than 4 KiB counts as
    /// several.
    pub max_providers: usize,

    /// Maximum number of cached addresses per provider.
    pub max_provider_addresses: usize,

    /// Maximum number of providers per key. Only providers with peer IDs closest to the key are
    /// kept.
    pub max_providers_per_key: usize,

    /// Provider record TTL.
    pub provider_ttl: Duration,
}

impl Default for MemoryStoreConfig {
    fn default() -> Self {
        Self {
            max_records: 1024,
            max_record_size_bytes: 65 * 1024,
            max_providers: 1024 * 20,
            max_provider_addresses: 30,
            max_providers_per_key: 20,
            provider_ttl: DEFAULT_PROVIDER_TTL,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{protocol::libp2p::kademlia::types::Key as KademliaKey, PeerId};
    use multiaddr::multiaddr;

    #[test]
    fn put_get_record() {
        let mut store = MemoryStore::with_config(Default::default());
        let key = Key::from(vec![1, 2, 3]);
        let record = Record::new(key.clone(), vec![4, 5, 6]);

        store.put(record.clone());
        assert_eq!(store.get(&key), Some(&record));
    }

    #[test]
    fn max_records() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_records: 1,
            max_record_size_bytes: 1024,
            ..Default::default()
        });

        let key1 = Key::from(vec![1, 2, 3]);
        let key2 = Key::from(vec![4, 5, 6]);
        let record1 = Record::new(key1.clone(), vec![4, 5, 6]);
        let record2 = Record::new(key2.clone(), vec![7, 8, 9]);

        store.put(record1.clone());
        store.put(record2.clone());

        assert_eq!(store.get(&key1), Some(&record1));
        assert_eq!(store.get(&key2), None);
    }

    #[test]
    fn expired_record_removed() {
        let mut store = MemoryStore::with_config(Default::default());
        let key = Key::from(vec![1, 2, 3]);
        let record = Record {
            key: key.clone(),
            value: vec![4, 5, 6],
            publisher: None,
            expires: Some(std::time::Instant::now() - std::time::Duration::from_secs(5)),
        };
        // Record is already expired.
        assert!(record.is_expired(std::time::Instant::now()));

        store.put(record.clone());
        assert_eq!(store.get(&key), None);
    }

    #[test]
    fn new_record_overwrites() {
        let mut store = MemoryStore::with_config(Default::default());
        let key = Key::from(vec![1, 2, 3]);
        let record1 = Record {
            key: key.clone(),
            value: vec![4, 5, 6],
            publisher: None,
            expires: Some(std::time::Instant::now() + std::time::Duration::from_secs(100)),
        };
        let record2 = Record {
            key: key.clone(),
            value: vec![4, 5, 6],
            publisher: None,
            expires: Some(std::time::Instant::now() + std::time::Duration::from_secs(1000)),
        };

        store.put(record1.clone());
        assert_eq!(store.get(&key), Some(&record1));

        store.put(record2.clone());
        assert_eq!(store.get(&key), Some(&record2));
    }

    #[test]
    fn max_record_size() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_records: 1024,
            max_record_size_bytes: 2,
            ..Default::default()
        });

        let key = Key::from(vec![1, 2, 3]);
        let record = Record::new(key.clone(), vec![4, 5]);
        store.put(record.clone());
        assert_eq!(store.get(&key), None);

        let record = Record::new(key.clone(), vec![4]);
        store.put(record.clone());
        assert_eq!(store.get(&key), Some(&record));
    }

    #[test]
    fn put_get_provider() {
        let mut store = MemoryStore::with_config(Default::default());
        let key = Key::from(vec![1, 2, 3]);
        let provider = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
        };

        store.put_provider(key.clone(), provider.clone());
        assert_eq!(store.get_providers(&key), vec![provider]);
    }

    #[test]
    fn multiple_providers_per_key() {
        let mut store = MemoryStore::with_config(Default::default());
        let key = Key::from(vec![1, 2, 3]);
        let provider1 = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
        };
        let provider2 = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
        };

        store.put_provider(key.clone(), provider1.clone());
        store.put_provider(key.clone(), provider2.clone());

        let got_providers = store.get_providers(&key);
        assert_eq!(got_providers.len(), 2);
        assert!(got_providers.contains(&provider1));
        assert!(got_providers.contains(&provider2));
    }

    #[test]
    fn providers_sorted_by_distance() {
        let mut store = MemoryStore::with_config(Default::default());
        let key = Key::from(vec![1, 2, 3]);
        let providers = (0..10)
            .map(|_| ContentProvider {
                peer: PeerId::random(),
                addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
            })
            .collect::<Vec<_>>();

        providers.iter().for_each(|p| {
            store.put_provider(key.clone(), p.clone());
        });

        let sorted_providers = {
            let target = KademliaKey::new(key.clone());
            let mut providers = providers;
            providers.sort_by(|p1, p2| {
                KademliaKey::from(p1.peer)
                    .distance(&target)
                    .cmp(&KademliaKey::from(p2.peer).distance(&target))
            });
            providers
        };

        assert_eq!(store.get_providers(&key), sorted_providers);
    }

    #[test]
    fn max_providers_per_key() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_providers_per_key: 10,
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let providers = (0..20)
            .map(|_| ContentProvider {
                peer: PeerId::random(),
                addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
            })
            .collect::<Vec<_>>();

        providers.iter().for_each(|p| {
            store.put_provider(key.clone(), p.clone());
        });
        assert_eq!(store.get_providers(&key).len(), 10);
    }

    #[test]
    fn closest_providers_kept() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_providers_per_key: 10,
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let providers = (0..20)
            .map(|_| ContentProvider {
                peer: PeerId::random(),
                addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
            })
            .collect::<Vec<_>>();

        providers.iter().for_each(|p| {
            store.put_provider(key.clone(), p.clone());
        });

        let closest_providers = {
            let target = KademliaKey::new(key.clone());
            let mut providers = providers;
            providers.sort_by(|p1, p2| {
                KademliaKey::from(p1.peer)
                    .distance(&target)
                    .cmp(&KademliaKey::from(p2.peer).distance(&target))
            });
            providers.truncate(10);
            providers
        };

        assert_eq!(store.get_providers(&key), closest_providers);
    }

    #[test]
    fn furthest_provider_discarded() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_providers_per_key: 10,
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let providers = (0..11)
            .map(|_| ContentProvider {
                peer: PeerId::random(),
                addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
            })
            .collect::<Vec<_>>();

        let sorted_providers = {
            let target = KademliaKey::new(key.clone());
            let mut providers = providers;
            providers.sort_by(|p1, p2| {
                KademliaKey::from(p1.peer)
                    .distance(&target)
                    .cmp(&KademliaKey::from(p2.peer).distance(&target))
            });
            providers
        };

        // First 10 providers are inserted.
        for i in 0..10 {
            assert!(store.put_provider(key.clone(), sorted_providers[i].clone()));
        }
        assert_eq!(store.get_providers(&key), sorted_providers[..10]);

        // The furthests provider doesn't fit.
        assert!(!store.put_provider(key.clone(), sorted_providers[10].clone()));
        assert_eq!(store.get_providers(&key), sorted_providers[..10]);
    }

    #[test]
    fn update_provider_in_place() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_providers_per_key: 10,
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let peer_ids = (0..10).map(|_| PeerId::random()).collect::<Vec<_>>();
        let peer_id0 = peer_ids[0];
        let providers = peer_ids
            .iter()
            .map(|peer_id| ContentProvider {
                peer: *peer_id,
                addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
            })
            .collect::<Vec<_>>();

        providers.iter().for_each(|p| {
            store.put_provider(key.clone(), p.clone());
        });

        let sorted_providers = {
            let target = KademliaKey::new(key.clone());
            let mut providers = providers;
            providers.sort_by(|p1, p2| {
                KademliaKey::from(p1.peer)
                    .distance(&target)
                    .cmp(&KademliaKey::from(p2.peer).distance(&target))
            });
            providers
        };

        assert_eq!(store.get_providers(&key), sorted_providers);

        let provider0_new = ContentProvider {
            peer: peer_id0,
            addresses: vec![multiaddr!(Ip4([192, 168, 0, 1]), Tcp(20000u16))],
        };

        // Provider is updated in place.
        assert!(store.put_provider(key.clone(), provider0_new.clone()));

        let providers_new = sorted_providers
            .into_iter()
            .map(|p| {
                if p.peer == peer_id0 {
                    provider0_new.clone()
                } else {
                    p
                }
            })
            .collect::<Vec<_>>();

        assert_eq!(store.get_providers(&key), providers_new);
    }

    #[tokio::test]
    async fn provider_record_expires() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            provider_ttl: std::time::Duration::from_secs(1),
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let provider = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
        };

        store.put_provider(key.clone(), provider.clone());

        // Provider does not instantly expire.
        assert_eq!(store.get_providers(&key), vec![provider]);

        // Provider expires after 2 seconds.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(store.get_providers(&key), vec![]);
    }

    #[test]
    fn expired_providers_leave_room() {
        let key = Key::from(vec![1, 2, 3]);
        let config = MemoryStoreConfig {
            provider_ttl: Duration::ZERO,
            max_providers: 1,
            max_providers_per_key: 1,
            ..Default::default()
        };
        let mut store = MemoryStore::with_config(config);
        let mut providers = (0..2)
            .map(|_| ContentProvider {
                peer: PeerId::random(),
                addresses: vec![],
            })
            .collect::<Vec<_>>();
        providers
            .sort_by_key(|p| KademliaKey::from(p.peer).distance(&KademliaKey::new(key.clone())));

        store.put_provider(key.clone(), providers[0].clone());
        assert!(store.put_provider(key, providers[1].clone()));
        assert!(store.put_provider(Key::from(vec![4, 5, 6]), providers[0].clone()));
    }

    #[tokio::test]
    async fn individual_provider_record_expires() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            provider_ttl: std::time::Duration::from_secs(8),
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let provider1 = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
        };
        let provider2 = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16))],
        };

        store.put_provider(key.clone(), provider1.clone());
        tokio::time::sleep(Duration::from_secs(4)).await;
        store.put_provider(key.clone(), provider2.clone());

        // Providers do not instantly expire.
        let got_providers = store.get_providers(&key);
        assert_eq!(got_providers.len(), 2);
        assert!(got_providers.contains(&provider1));
        assert!(got_providers.contains(&provider2));

        // First provider expires.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(store.get_providers(&key), vec![provider2]);

        // Second provider expires.
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(store.get_providers(&key), vec![]);
    }

    #[test]
    fn max_addresses_per_provider() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_provider_addresses: 2,
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let provider = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![
                multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000u16)),
                multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10001u16)),
                multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10002u16)),
                multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10003u16)),
                multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10004u16)),
            ],
        };

        store.put_provider(key.clone(), provider);

        let got_providers = store.get_providers(&key);
        assert_eq!(got_providers.len(), 1);
        assert_eq!(got_providers.first().unwrap().addresses.len(), 2);
    }

    #[test]
    fn the_largest_provider_makes_room() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_providers: 4,
            ..Default::default()
        });
        let provider = || ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10001u16))],
        };
        let key = |byte| Key::from(vec![byte; 3]);
        let (one, other, last) = (provider(), provider(), provider());

        assert!(store.put_provider(key(0), other.clone()));
        for byte in 1..=4 {
            assert!(store.put_provider(key(byte), one.clone()));
        }
        assert_eq!(store.get_providers(&key(0)), vec![other.clone()]);
        assert_eq!(store.get_providers(&key(1)), vec![]);
        assert_eq!(store.get_providers(&key(2)), vec![]);
        assert_eq!(store.get_providers(&key(3)), vec![one.clone()]);
        assert_eq!(store.get_providers(&key(4)), vec![one.clone()]);

        // A record larger than a place takes several.
        let large = Key::from(vec![5; PLACE_BYTES]);
        assert!(store.put_provider(large.clone(), one.clone()));
        assert_eq!(store.get_providers(&key(0)), vec![other.clone()]);
        assert_eq!(store.get_providers(&key(3)), vec![]);
        assert_eq!(store.get_providers(&key(4)), vec![one.clone()]);
        assert_eq!(store.get_providers(&large), vec![one.clone()]);

        // Between equals the records that expire first go.
        assert!(store.put_provider(key(6), provider()));
        assert!(store.put_provider(key(7), last.clone()));
        for byte in 8..=9 {
            assert!(store.put_provider(key(byte), provider()));
        }
        assert_eq!(store.get_providers(&key(0)), vec![]);
        assert_eq!(store.get_providers(&key(6)), vec![]);
        assert_eq!(store.get_providers(&key(7)), vec![last]);
    }

    #[test]
    fn rejected_and_refreshed_providers_do_not_evict() {
        let mut store = MemoryStore::with_config(MemoryStoreConfig {
            max_providers: 3,
            max_providers_per_key: 2,
            ..Default::default()
        });
        let key = Key::from(vec![1, 2, 3]);
        let other_key = Key::from(vec![4, 5, 6]);
        let mut peers: Vec<_> = (0..3u16)
            .map(|port| ContentProvider {
                peer: PeerId::random(),
                addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10000 + port))],
            })
            .collect();
        peers.sort_by_key(|p| KademliaKey::from(p.peer).distance(&KademliaKey::new(key.clone())));
        let other = ContentProvider {
            peer: PeerId::random(),
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(10003u16))],
        };

        assert!(store.put_provider(key.clone(), peers[0].clone()));
        assert!(store.put_provider(key.clone(), peers[1].clone()));
        assert!(store.put_provider(other_key.clone(), other.clone()));

        // A record larger than the store is rejected without evicting anything.
        let oversized = Key::from(vec![7; 3 * PLACE_BYTES]);
        assert!(!store.put_provider(oversized, other.clone()));

        // A provider further than `max_providers_per_key` is rejected without evicting anything.
        assert!(!store.put_provider(key.clone(), peers[2].clone()));

        // Refreshing an existing provider in a full store evicts nothing.
        let refreshed = ContentProvider {
            peer: peers[0].peer,
            addresses: vec![multiaddr!(Ip4([127, 0, 0, 1]), Tcp(20000u16))],
        };
        assert!(store.put_provider(key.clone(), refreshed.clone()));

        assert_eq!(store.get_providers(&key), vec![refreshed, peers[1].clone()]);
        assert_eq!(store.get_providers(&other_key), vec![other]);
    }
}
