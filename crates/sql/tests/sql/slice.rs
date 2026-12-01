//! A store built from the committed slice of recorded Finney blocks
//! (`vectors/slice/`), as the node builds one: the slice's first state
//! bootstrapped under its declared authority's justification, each block committed once a
//! justification finalizes it, and earlier complete ranges closed before further commits.
//! The last complete range can remain pending for a subsequent close. Store work runs on the
//! calling thread, which is the store's one-thread pool; closing has a thread of its own.
use core::num::NonZeroU32;
use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::{Code, HostFunctions};
use shukuzo_store::{Randomness, Store, Unfinalized};
use shukuzo_test_support::recorded::Changes;
use shukuzo_test_support::slice;
use shukuzo_test_utils::directory::Scratch;
use sp_core::traits::CallContext;
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::CODE;
use std::sync::Arc;

/// The node's store cache and open-file capacity.
const CACHE_BYTES: u64 = 256 << 20;
const OPEN_FILES: NonZeroU32 = NonZeroU32::new(1024).unwrap();

/// A store holding the slice, and the directory it lives in.
pub(crate) struct Built {
    pub store: Arc<Store>,
    pub _directory: Scratch,
}

/// The slice committed into a new store at `blocks_per_file`.
pub(crate) fn build(blocks_per_file: u32, randomness: &Randomness) -> Built {
    imported(blocks_per_file, None, randomness)
}

/// Commits the slice, optionally stopping at a finalized block before closing its range.
pub(crate) fn imported(blocks_per_file: u32, stop: Option<u32>, randomness: &Randomness) -> Built {
    let slice = slice::slice();
    let executor = shukuzo_test_support::runtime::executor::<HostFunctions>(
        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
    );
    let code = slice
        .state
        .get(&None)
        .and_then(|trie| trie.get(CODE))
        .expect("the slice state holds the runtime code");
    let threshold = Code::new(code, &executor)
        .expect("the recorded runtime code loads")
        .version()
        .state_version()
        .state_value_threshold();
    let (chain, _) = Request::new(
        &slice::document(),
        &executor,
        Some(NonZeroU32::new(blocks_per_file).expect("blocks per file is not zero")),
    )
    .expect("the slice document builds a chain");
    let (store, directory) = open(chain, randomness);
    let mut authorities = store.authority_set();
    let (first, justification) = &slice.first;
    let genesis = authorities
        .advance(core::slice::from_ref(first), Some(justification))
        .expect("the first justification verifies")
        .expect("the first justification finalizes the first block");
    bootstrap(&store, slice, threshold, &genesis);
    store.close_each(|| (), |(), _| {}).expect("the bootstrapped range closes");
    let (mut unjustified, mut pending) = (Vec::new(), Vec::new());
    for (block, changes) in slice.blocks.iter().zip(&slice.changes) {
        unjustified.push(block.header.clone());
        pending.push((block.body.encode(), changes.clone()));
        let Some(last) = authorities
            .advance(&unjustified, block.justification.as_deref())
            .expect("a recorded justification verifies")
        else {
            continue;
        };
        let verified = verified(core::mem::take(&mut unjustified), last);
        for (finalized, (body, recorded)) in verified.into_iter().zip(core::mem::take(&mut pending))
        {
            // A commit refuses a file range's end while the range before it awaits closing, so
            // closing runs before each commit, as the node's closing task, woken by each commit,
            // does.
            store.close_each(|| (), |(), _| {}).expect("the earlier range closes");
            commit(&store, &finalized, body, recorded);
            if stop == Some(finalized.header().number) {
                return Built { store, _directory: directory };
            }
        }
    }
    assert!(stop.is_none(), "the requested block was committed");
    store.close_each(|| (), |(), _| {}).expect("the final range closes");
    Built { store, _directory: directory }
}

/// Bootstraps `store` from the slice's first state under `genesis`.
fn bootstrap(store: &Store, slice: &slice::Slice, threshold: Option<u32>, genesis: &Finalized) {
    let rows = slice.state.iter().flat_map(|(child, trie)| {
        trie.iter().map(move |(key, value)| {
            Ok(shukuzo_store::Row {
                child: child.as_deref().map(ChildInfo::new_default),
                key: key.clone(),
                value: StorageBytes {
                    hashed: threshold.is_some_and(|threshold| {
                        value.len()
                            >= usize::try_from(threshold)
                                .expect("a threshold fits the address space")
                    }),
                    bytes: value.clone(),
                },
            })
        })
    });
    let _import = store.import_lock().write();
    let _ = store.bootstrap(rows, genesis, None).expect("the first state bootstraps");
}

/// A new store in a scratch directory, with the node's pools and capacities.
fn open(chain: Request, randomness: &Randomness) -> (Arc<Store>, Scratch) {
    let pools = shukuzo_store::Pools {
        state: Arc::new(
            ThreadPoolBuilder::new()
                .num_threads(1)
                .use_current_thread()
                .build()
                .expect("the current-thread pool builds"),
        ),
        closing: Arc::new(
            ThreadPoolBuilder::new().num_threads(1).build().expect("the closing pool builds"),
        ),
        sync: shukuzo_store::sync::issue,
    };
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools,
            budgets: shukuzo_store::Budgets { cache_bytes: CACHE_BYTES, open_files: OPEN_FILES },
        },
        None,
        randomness,
    )
    .expect("the store opens");
    (store, directory)
}

/// `last` and the headers before it, oldest first, each finalized through its child.
fn verified(headers: Vec<shukuzo_test_support::spec::Header>, last: Finalized) -> Vec<Finalized> {
    let mut head = last.clone();
    let mut verified = vec![last];
    for header in headers.into_iter().rev().skip(1) {
        head = head.parent(header).expect("a recorded header follows its parent");
        verified.push(head.clone());
    }
    verified.reverse();
    verified
}

/// Commits `finalized`'s header with its recorded encoded `body` and `changes`.
fn commit(store: &Store, finalized: &Finalized, body: Vec<u8>, mut changes: Changes) {
    let _import = store.import_lock().write();
    let (state_version, extrinsics_version) = {
        let selected = store
            .state()
            .expect("the store has a state")
            .code(CallContext::Onchain)
            .expect("the state holds runtime code");
        let version = selected.code().version();
        (version.state_version(), version.extrinsics_root_state_version())
    };
    let main = changes.remove(&None).into_iter().flatten().collect();
    let children = changes
        .into_iter()
        // reason: the main trie's rows were removed, so every remaining trie is a child.
        .map(|(child, rows)| (child.expect("child trie"), rows))
        .collect();
    let _ = store
        .commit(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    finalized.header().clone(),
                    main,
                    children,
                    state_version,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body,
                version: extrinsics_version,
            },
            finalized,
        )
        .expect("a recorded block commits");
}
