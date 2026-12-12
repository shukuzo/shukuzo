//! Verifying a state proof response against a finalized header: the SDK's read proof of the keys
//! the committed Finney slice's second block writes, over the slice's first state.

use crate::generated;
use core::num::NonZeroU32;
use shukuzo_core::memory::Budget;
use shukuzo_store::chain::Request;
use shukuzo_store::{Store, verify};
use shukuzo_test_support::slice;
use shukuzo_test_utils::bench::bench;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::TrieBackendBuilder;
use sp_trie::{LayoutV1, MemoryDB, TrieDBMutBuilder, TrieMut as _};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) fn run() {
    let directory = shukuzo_test_utils::directory::scratch();
    let executor = shukuzo_test_support::runtime::executor();
    let (chain, _) =
        Request::new(&slice::document(), &executor, NonZeroU32::new(32), None).unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: generated::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let slice = slice::slice();
    let (first, justification) = &slice.first;
    let finalized = store
        .authority_set()
        .advance(core::slice::from_ref(first), Some(justification))
        .unwrap()
        .unwrap();

    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = H256::default();
    {
        let mut trie = TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut db, &mut root).build();
        for (key, value) in &slice.state[&None] {
            let _ = trie.insert(key, value).unwrap();
        }
    }
    assert_eq!(root, first.state_root);
    let keys = slice.changes[0][&None].iter().map(|(key, _)| key.clone()).collect::<BTreeSet<_>>();
    let proof =
        sp_state_machine::prove_read(TrieBackendBuilder::new(db, root).build(), &keys).unwrap();
    let budget = Arc::new(Budget::new(64 << 20).unwrap());

    bench("verify a state proof", 500, || {
        verify::read::read(&finalized, None, &proof, &keys, &budget).unwrap()
    });
}
