//! A read proof of main-trie keys, as `state_getReadProof` produces it through the client: a state
//! at the block and the SDK's proof over the trie the state's nodes form, at the head, in the open
//! range and in the newest and the oldest closed range of the store `places` builds, for 1 and 16
//! of the keys of the first state that blocks rewrite, each key in one call only; and its
//! verification against the block's finalized header, as a light client checks it, with 64 MiB
//! and 256 MiB store caches.

use std::collections::BTreeSet;

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::memory::Budget;
use shukuzo_store::verify;
use sp_runtime::traits::BlakeTwo256;

use crate::places;

pub(crate) fn run() {
    for cache_mib in [64, 256] {
        with_cache(cache_mib);
    }
}

fn with_cache(cache_mib: u64) {
    let places = places::with_cache(cache_mib << 20);
    let store = &places.slice.store;
    let written = places.written();
    let budget = std::sync::Arc::new(Budget::try_new(64 << 20).unwrap());
    let numbers = [
        ("at the head", 8_870_699),
        ("in the open range", 8_870_671),
        ("in the newest closed range", 8_870_623),
        ("in the oldest closed range", 8_870_583),
    ];
    let mut unread = written.iter().copied();
    for (name, number) in numbers {
        let at = sp_runtime::generic::BlockId::Number(number);
        let finalized = store.finalized(Some(&at)).unwrap().unwrap();
        let hash = finalized.hash();
        for count in [1, 16] {
            let calls: Vec<Vec<&[u8]>> =
                (0..=20).map(|_| unread.by_ref().take(count).collect()).collect();
            let prove = |keys: &[&[u8]]| {
                let state = store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
                sp_state_machine::prove_read::<_, BlakeTwo256, _>(state, keys).unwrap()
            };
            let mut proofs = calls.iter();
            shukuzo_test_utils::bench::bench(
                &format!("read proof of {count} written keys {name} with {cache_mib} MiB"),
                20,
                || prove(proofs.next().unwrap()),
            );
            if name == "in the newest closed range" {
                let proof = prove(&calls[0]);
                let keys: BTreeSet<Vec<u8>> = calls[0].iter().map(|key| key.to_vec()).collect();
                shukuzo_test_utils::bench::bench(
                    &format!("verify a read proof of {count} written keys with {cache_mib} MiB"),
                    500,
                    || verify::read::read(&finalized, None, &proof, &keys, &budget).unwrap(),
                );
            }
        }
    }
}
