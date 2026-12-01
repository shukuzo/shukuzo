//! A generated store at the store's smallest file width: `KEYS` keys bootstrapped at block 30,
//! then blocks from 31 on, each rewriting `WRITES` keys. History begins at block 31, so the file
//! ranges after it are 32..=63, 64..=95 and so on.

use core::num::NonZeroU32;
use parity_scale_codec::Encode as _;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::{runtime, spec};
use shukuzo_test_utils::directory::Scratch;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
use std::sync::Arc;

const BLOCKS_PER_FILE: u32 = shukuzo_store::SEGMENT_BLOCKS;
const BOOTSTRAP: u32 = 30;
const KEYS: u32 = 4096;
const WRITES: u32 = 64;

pub(crate) const CACHE_BYTES: u64 = 256 << 20;
pub(crate) const DATABASE_CACHE_BYTES: usize = (256 << 20) * 15 / 32 / 2;

/// The store's state pool, one thread of its own, and its closing pool, the calling thread, so
/// closing runs where it is called; one pair for every store of the subject's thread, which a
/// rayon pool can take as a worker only once.
pub(crate) fn pools() -> shukuzo_store::Pools {
    POOLS.with(Clone::clone)
}

std::thread_local! {
    static POOLS: shukuzo_store::Pools = {
        let state = rayon::ThreadPoolBuilder::new().num_threads(1);
        let closing = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .use_current_thread();
        shukuzo_store::Pools {
            state: Arc::new(state.build().expect("a one thread pool builds")),
            closing: Arc::new(closing.build().expect("a current thread pool builds")),
            sync: shukuzo_store::sync::issue,
        }
    };
}

/// Key `index` of the generated state.
pub(crate) fn key(index: u32) -> Vec<u8> {
    [[7; 32].as_slice(), &index.to_be_bytes()].concat()
}

/// The keys block `number` rewrites, each to `number`, the first of them first.
pub(crate) fn written(number: u32) -> impl Iterator<Item = Vec<u8>> {
    (0..WRITES).map(move |write| key((number * WRITES + write) % KEYS))
}

/// The generated store through block `last` and its headers from the bootstrap block on. Every
/// complete file range closes before the next commit, as the store's closing task closes it, so
/// a range ending at `last` awaits closing.
pub(crate) fn store(last: u32) -> (Scratch, Arc<Store>, Vec<Header>) {
    let mut state: BTreeMap<Vec<u8>, Vec<u8>> =
        (0..KEYS).map(|index| (key(index), 0_u32.encode())).collect();
    let _ = state.insert(Vec::from(CODE), runtime::metadata_code(1, 1, runtime::empty_metadata()));
    let bootstrap = state.clone();
    let mut changes = Vec::new();
    let mut roots = vec![LayoutV1::<BlakeTwo256>::trie_root(&state)];
    for number in BOOTSTRAP + 1..=last {
        let writes: Vec<_> = written(number).map(|key| (key, number.encode())).collect();
        state.extend(writes.iter().cloned());
        roots.push(LayoutV1::<BlakeTwo256>::trie_root(&state));
        changes.push(writes);
    }
    let headers = shukuzo_test_support::history::chain(BOOTSTRAP, H256::default(), roots);
    let forks: Vec<_> = headers
        .iter()
        .zip(0..)
        .map(|(header, set)| spec::fork(set, (header.hash(), header.number)))
        .collect();
    let document = spec::document("generated", bootstrap.clone(), &forks);
    let executor = runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let blocks_per_file = NonZeroU32::new(BLOCKS_PER_FILE).expect("a file holds some blocks");
    let chain = Request::new(
        &serde_json::to_vec(&document).expect("a document encodes"),
        &executor,
        Some(blocks_per_file),
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain.expect("the generated chain opens").0,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: CACHE_BYTES,
                open_files: crate::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .expect("the generated store opens");
    let mut authorities = store.authority_set();
    let mut finalizations = headers.iter().map(|header| {
        authorities
            .advance(core::slice::from_ref(header), None)
            .expect("a header advances the set")
            .expect("a header finalizes")
    });
    {
        let _import = store.import_lock().write();
        let rows = bootstrap.into_iter().map(|(key, value)| {
            Ok(shukuzo_store::Row {
                child: None,
                key,
                value: StorageBytes { hashed: value.len() >= 33, bytes: value },
            })
        });
        let first = finalizations.next().expect("a bootstrap header exists");
        let _ = store.bootstrap(rows, &first, None).expect("the bootstrap commits");
    }
    for ((header, writes), finalized) in headers.iter().skip(1).zip(changes).zip(finalizations) {
        store.close_each(|| (), |(), _| {}).expect("a complete range closes");
        let writes = writes.into_iter().map(|(key, value)| (key, Some(value)));
        let _import = store.import_lock().write();
        let unfinalized = Unfinalized::new(
            header.clone(),
            writes.collect(),
            Vec::new(),
            StateVersion::V1,
            shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
        );
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: unfinalized,
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
            .expect("the block commits");
    }
    (directory, store, headers)
}
