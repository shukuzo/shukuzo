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

use crate::{places, slice};

pub(crate) fn run() {
    for cache_bytes in [64 << 20, slice::CACHE_BYTES] {
        reads(cache_bytes);
    }
}

fn reads(cache_bytes: u64) {
    let cache_mib = cache_bytes >> 20;
    let places = places::with_cache(cache_bytes);
    let store = &places.slice.store;
    let written = places.written();
    let budget = std::sync::Arc::new(Budget::try_new(64 << 20).unwrap());
    let mut unread = written.iter().copied();
    for name in [
        "at the head",
        "in the open range",
        "in the newest closed range",
        "in the oldest closed range",
    ] {
        let at = sp_runtime::generic::BlockId::Number(places.place(name).number);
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
