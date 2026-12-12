use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use redb::backends::InMemoryBackend;
use redb::{Database, ReadableDatabase as _, ReadableTable as _, StorageBackend};
use sc_client_api::backend::Backend as _;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_state_machine::backend::BackendRuntimeCode;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::availability::Provenance;
use crate::chain::Request;
use crate::close::testing::{Sourced, publish};
use crate::code::history::{CodeHash, Content, Family, HeapPages, Table};
use crate::code::{Capture, Source, select};
use crate::file::{Kind, Storage};
use crate::import::tests::kept;
use crate::pruning::Pruning;
use crate::{ErrorKind, Store, StoreError, Unfinalized, genesis};
use shukuzo_core::memory::Budget;

pub(crate) mod declared;

/// The chain of causes beneath `error`.
fn causes(error: &StoreError) -> impl Iterator<Item = &(dyn core::error::Error + 'static)> {
    core::iter::successors(core::error::Error::source(error), |cause| cause.source())
}

/// The capture's code-entry hashes, each run of one hash as one interval.
pub(crate) fn hashes(capture: &Capture) -> Vec<(RangeInclusive<u32>, Option<H256>)> {
    let mut runs: Vec<(RangeInclusive<u32>, Option<H256>)> = Vec::new();
    for (range, source) in capture.sources() {
        let hash = source.map(Source::stored_hash);
        match runs.last_mut() {
            Some((run, last)) if *last == hash => *run = *run.start()..=*range.end(),
            Some(_) | None => runs.push((range, hash)),
        }
    }
    runs
}

#[test]
fn captures_without_files_keep_core() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, storage) = Request::new(
        &shukuzo_test_support::spec::small(&[shukuzo_test_support::spec::small_genesis()]),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let version = chain.code().version().state_version();
    let expected = chain.code().hash();
    let header = chain.genesis().clone();
    let finalized =
        chain.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(genesis::rows(storage, version).map(Ok), &finalized, None)
    }
    .unwrap();
    let store_owner = Arc::downgrade(&store);
    let owner = Arc::downgrade(store.core());
    let code = store.code_history(&finalized, 0..=0, CallContext::Offchain, None).unwrap();
    let blocks = store.blocks(&finalized, 0..=0, None).unwrap();
    let history = store
        .history(&finalized, &[crate::import::Requested { entries: None, blocks: 0..=0 }], None)
        .unwrap();
    assert!(store.core().pins.lock().is_empty());
    drop(store);
    assert!(store_owner.upgrade().is_none());
    assert!(owner.upgrade().is_some());
    let sources: Vec<_> = code.sources().collect();
    let selected = sources[0].1.unwrap().prepare(CallContext::Offchain).unwrap().unwrap();
    assert_eq!(selected.code().hash(), expected);
    let budget = crate::store::tests::budget();
    let mut charge = budget.charge(0).unwrap();

    let headers = blocks
        .headers(0..=0, crate::import::Direction::Forward, &mut charge, None)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(headers.len(), 1);
    assert_eq!(headers[0].header, header);
    let _ = history.rows(&BTreeSet::new(), 0..=0, None).unwrap();
    drop(code);
    assert!(owner.upgrade().is_some());
    drop(blocks);
    assert!(owner.upgrade().is_some());
    drop(history);
    assert!(owner.upgrade().is_none());
}

#[derive(Debug)]
struct Fault {
    bytes: InMemoryBackend,
    read: Arc<AtomicBool>,
}

impl StorageBackend for Fault {
    fn len(&self) -> io::Result<u64> {
        self.bytes.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        if self.read.swap(false, Ordering::Relaxed) {
            return Err(io::Error::other("one unreadable page"));
        }
        self.bytes.read(offset, out)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.bytes.set_len(len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.bytes.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.bytes.write(offset, data)
    }
}

#[test]
fn code_read_failure_is_not_absence() {
    // reason: the chain's own code is already derived, so the read is a runtime the store lacks.
    let code = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let mut kept = BTreeMap::from([(CODE.to_vec(), code.clone())]);
    for index in 0..2048 {
        let _ = kept.insert(format!(":padding{index:04}").into_bytes(), vec![0; 64]);
    }
    for context in [CallContext::Onchain, CallContext::Offchain] {
        let headers = shukuzo_test_support::history::chain(
            4091,
            // reason: genesis's parent hash is zero, as the SDK's genesis block builder sets it.
            H256::zero(),
            [LayoutV1::<BlakeTwo256>::trie_root(&kept)],
        );
        let (forks, finalized) = crate::finality::tests::signed(&headers);
        let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
            "generated",
            [(CODE.to_vec(), kept::runtime(false))],
            &forks,
        ))
        .unwrap();
        let chain = Request::new(
            &document,
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
            None,
        )
        .unwrap()
        .0;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    effects: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(
                kept.iter().map(|(key, value)| {
                    Ok(crate::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                }),
                &finalized[0],
                None,
            )
        }
        .unwrap();
        // reason: the store reads its own committed state database, which holds the flat
        // `:code` row, through a backend whose reads fail on demand; the publication's view is
        // that database's.
        let fail = Arc::new(AtomicBool::new(false));
        let bytes = InMemoryBackend::new();
        let committed = std::fs::read(directory.path().join(crate::store::view::FILE)).unwrap();
        bytes.set_len(committed.len() as u64).unwrap();
        bytes.write(0, &committed).unwrap();
        let db = Database::builder()
            .set_cache_size(0)
            .create_with_backend(Fault { bytes, read: Arc::clone(&fail) })
            .unwrap();
        let mut store = Arc::into_inner(store).expect("one store handle");
        Arc::get_mut(crate::store::tests::core_mut(&mut store)).expect("one core handle").state =
            Arc::new(db);
        let mut published = store.core().facts();
        published.view = Arc::new(crate::store::view::View::new(&store.core().state).unwrap());
        store.core().install(store.core().opened(published).unwrap());
        let store = Arc::new(store);
        let chain = store.chain();
        let state = store.state().unwrap();
        {
            let selected = select(
                chain,
                &crate::runtime::Cache::new(chain, std::sync::Weak::new(), BTreeMap::new()),
                state.flat(),
                context,
            )
            .unwrap();
            assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&code));
        }
        // reason: the failing read is the source's, past the value cache.
        store.core().values.clear();
        fail.store(true, Ordering::Relaxed);
        let error = select(
            chain,
            &crate::runtime::Cache::new(chain, std::sync::Weak::new(), BTreeMap::new()),
            state.flat(),
            context,
        )
        .err();
        assert!(
            // reason: each native read opens its table on the publication's transaction, so the
            // failed page read can surface from opening it as well as from the table read.
            error.as_ref().is_some_and(|error| error.kind() == ErrorKind::Backend
                && causes(error).any(|cause| matches!(
                    cause.downcast_ref::<redb::Error>(),
                    Some(redb::Error::Io(_))
                ))),
            "{error:?}"
        );
        assert!(!fail.load(Ordering::Relaxed));
        let error = select(
            chain,
            &crate::runtime::Cache::new(chain, std::sync::Weak::new(), BTreeMap::new()),
            state.flat(),
            context,
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), ErrorKind::Backend, "{error}");
        assert!(causes(&error).any(|cause| cause.is::<redb::Error>()), "{error:?}");
    }
}

#[test]
fn code_selection_is_one_pipeline() {
    // Every partition of states 0..=5 into runs, over every block window.
    for cuts in 0u32..1 << 5 {
        let mut runs = Vec::new();
        let mut from = 0;
        for state in 0..=5 {
            if state == 5 || cuts & (1 << state) != 0 {
                runs.push((from..=state, from));
                from = state + 1;
            }
        }
        for first in 0..=6 {
            for last in first..=6 {
                let blocks = first..=last;
                let parents = crate::code::parents(&blocks);
                let typed: Vec<_> = crate::code::typing(
                    runs.iter()
                        .filter(|(states, _)| {
                            states.start() <= parents.end() && parents.start() <= states.end()
                        })
                        .cloned(),
                    &blocks,
                )
                .collect();
                let mut covered = Vec::new();
                for crate::code::Typed { blocks: range, value: run, context } in &typed {
                    for block in range.clone() {
                        let (state, expected) = crate::code::state(block);
                        assert_eq!(*context, expected);
                        assert!(parents.contains(&state));
                        let (states, start) =
                            runs.iter().find(|(states, _)| states.contains(&state)).unwrap();
                        assert_eq!((run, states.contains(&state)), (start, true));
                        assert_eq!(crate::code::execution(block).is_some(), block > 0);
                        covered.push(block);
                    }
                }
                assert_eq!(covered, blocks.collect::<Vec<_>>());
            }
        }
    }
}

#[test]
fn statement_reads_no_cached_code() {
    // reason: the bootstrap runtime is the chain input's; the upgrade at the next block is not.
    let bootstrap = kept::runtime(false);
    let upgrade = kept::runtime(true);
    let expected = [&bootstrap, &upgrade].map(|code| sp_crypto_hashing::blake2_256(code));
    let (_directory, store, _) =
        kept::history([bootstrap, upgrade.clone(), upgrade.clone(), upgrade]);
    let head = store.authority_set().head().unwrap().clone();
    let statement = || {
        let capture = store
            .code_history(&head, 0..=head.header().number, CallContext::Offchain, None)
            .unwrap();
        capture
            .sources()
            .filter_map(|(_, source)| source)
            .map(|source| source.prepare(CallContext::Offchain).unwrap().unwrap().code().hash())
            .collect::<Vec<_>>()
    };
    store.runtimes().forget_code(expected[1]);
    assert!(store.runtimes().cached(&expected[1]).is_none());
    crate::probe::tests::clear(crate::probe::Site::CodeValueRead);
    let cold = statement();
    assert_ne!(cold, Vec::<[u8; 32]>::new());
    assert_eq!(cold, expected);
    assert!(crate::probe::tests::counted(crate::probe::Site::CodeValueRead) > 0);
    let cached = cold.iter().map(|hash| store.runtimes().cached(hash).unwrap()).collect::<Vec<_>>();
    crate::probe::tests::clear(crate::probe::Site::CodeValueRead);
    assert_eq!(statement(), cold);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeValueRead), 0);
    drop(cached);
}

/// A source declares what `prepare` selects under an override and a substitute, read from
/// `runtimes/2` by the stored code's hash, so typing a recorded runtime loads no code.
#[test]
fn declared_sources_load_no_recorded_code() {
    let runtime = |spec_version, entry| {
        shukuzo_test_support::runtime::metadata_code(
            spec_version,
            1,
            shukuzo_test_support::runtime::storage_metadata(
                ("Example", 0),
                "Example",
                entry,
                frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
            ),
        )
    };
    let substitute = runtime(3, "Substitute");
    let input = Input {
        first: 0,
        codes: [runtime(1, "Stored"), runtime(2, "Overridden"), runtime(3, "Substituted")],
        substitutes: serde_json::json!({"30": format!("0x{}", hex::encode(substitute))}),
        overrides: vec![runtime(2, "Override")],
    };
    let code = |number| {
        Some(match number {
            0..10 => 0,
            10..20 => 1,
            _ => 2,
        })
    };
    let (_directory, store, codes) = coded(input, code, &[], |_| None, 40, None, 32);
    let head = store.authority_set().head().unwrap().clone();
    let capture =
        store.code_history(&head, 0..=head.header().number, CallContext::Offchain, None).unwrap();
    let sources: Vec<_> = capture.sources().filter_map(|(_, source)| source).collect();
    let selections: Vec<_> = sources
        .iter()
        .map(|source| source.prepare(CallContext::Offchain).unwrap().unwrap())
        .collect();
    let kinds: BTreeSet<_> = selections
        .iter()
        .map(|selection| (selection.is_override(), selection.substitute()))
        .collect();
    assert_eq!(kinds, BTreeSet::from([(false, None), (true, None), (false, Some(30))]));
    let selected: Vec<_> = selections
        .iter()
        .map(|selection| {
            let code = selection.code();
            (code.metadata().unwrap().identity(), code.version().spec_version)
        })
        .collect();
    let declared = || {
        sources
            .iter()
            .map(|source| {
                let (metadata, spec_version) = source.declared().unwrap().unwrap();
                (metadata.identity(), spec_version)
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(declared(), selected);
    let hashes = codes.each_ref().map(|code| crate::code::history::hash(code).0);
    for hash in &hashes {
        let _ = store.metadata_identity(hash).unwrap();
        store.runtimes().forget_code(*hash);
    }
    crate::probe::tests::clear(crate::probe::Site::CodeValueRead);
    assert_eq!(declared(), selected);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeValueRead), 0);
    assert!(hashes.iter().all(|hash| store.runtimes().cached(hash).is_none()));
}

/// `state_getMetadata` selects the head's executed code by its committed hash and returns the
/// same metadata on cold and warm calls.
#[test]
fn metadata_answers_hash_no_code_and_serialize_once() {
    let upgrade = kept::runtime(true);
    let (_directory, store, _) =
        kept::history([kept::runtime(false), upgrade.clone(), upgrade.clone(), upgrade.clone()]);
    let answer = || {
        let selection = store.state().unwrap().code(CallContext::Offchain).unwrap();
        (selection.code().hash(), selection.code().serialized_metadata().unwrap())
    };
    let (hash, cold) = answer();
    assert_eq!(hash, sp_crypto_hashing::blake2_256(&upgrade));
    let (_, warm) = answer();
    assert_eq!(warm.get(), cold.get());
    let metadata = store.runtime(&upgrade).unwrap().metadata().unwrap();
    assert_eq!(cold.get(), format!("\"0x{}\"", hex::encode(metadata.original().encode())));
}

/// A store bootstrapped at 4091 whose `:code` alternates between two runtimes at each of
/// `upgrades`, finalized and closed block by block through `head`, with the two runtimes.
fn alternating(
    upgrades: &[u32],
    head: u32,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Vec<u8>; 2]) {
    alternating_from(4091, upgrades, head, None)
}

fn alternating_from(
    first: u32,
    upgrades: &[u32],
    head: u32,
    blocks: Option<u32>,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Vec<u8>; 2]) {
    alternating_from_with_blocks_per_file(first, upgrades, head, blocks, 1024)
}

fn alternating_from_with_blocks_per_file(
    first: u32,
    upgrades: &[u32],
    head: u32,
    blocks: Option<u32>,
    blocks_per_file: u32,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Vec<u8>; 2]) {
    coded(
        Input::kept(first),
        |number| Some(upgrades.iter().filter(|upgrade| **upgrade <= number).count() % 2),
        &[],
        |_| None,
        head,
        blocks,
        blocks_per_file,
    )
}

/// The runtimes a `coded` store's blocks hold from `first`, under the chain input's
/// `substitutes` and the operator's `overrides`.
struct Input<const N: usize> {
    first: u32,
    codes: [Vec<u8>; N],
    substitutes: serde_json::Value,
    overrides: Vec<Vec<u8>>,
}

impl Input<2> {
    /// The two kept runtimes, neither substituted nor overridden.
    fn kept(first: u32) -> Self {
        Self {
            first,
            codes: [kept::runtime(false), kept::runtime(true)],
            substitutes: serde_json::json!({}),
            overrides: Vec::new(),
        }
    }
}

/// A store over `first..=head` whose `:code` at each block is the runtime `code` names, or
/// none, and whose heap pages are the value `heap_pages` names, or none, committed and closed
/// block by block; each `rewritten` block writes its unchanged code again, which leaves no row.
fn coded<const N: usize>(
    input: Input<N>,
    code: impl Fn(u32) -> Option<usize>,
    rewritten: &[u32],
    heap_pages: impl Fn(u32) -> Option<Vec<u8>>,
    head: u32,
    blocks: Option<u32>,
    blocks_per_file: u32,
) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, [Vec<u8>; N]) {
    let Input { first, codes, substitutes, overrides } = input;
    let state = |number: u32| {
        let mut state = BTreeMap::from([(b"raw".to_vec(), number.encode())]);
        if let Some(code) = code(number) {
            let _ = state.insert(CODE.to_vec(), codes[code].clone());
        }
        if let Some(pages) = heap_pages(number) {
            let _ = state.insert(HEAP_PAGES.to_vec(), pages);
        }
        state
    };
    let headers = shukuzo_test_support::history::chain(
        first,
        // reason: genesis's parent hash is zero, as the SDK's genesis block builder sets it.
        H256::zero(),
        (first..=head).map(|number| LayoutV1::<BlakeTwo256>::trie_root(state(number))),
    );
    let (forks, finalized) = crate::finality::tests::signed(&headers);
    let mut document = shukuzo_test_support::spec::document("generated", state(first), &forks);
    document["codeSubstitutes"] = substitutes;
    let chain = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        Some(NonZeroU32::new(blocks_per_file).unwrap()),
        None,
    )
    .unwrap()
    .0;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        overrides,
        Some(Pruning {
            states: blocks.and_then(NonZeroU32::new),
            blocks: blocks.and_then(NonZeroU32::new),
        }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let close = || {
        let _closing = store.import_lock().upgradable_read();
        while store.close().unwrap().is_some() {}
    };
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(
            state(first).into_iter().map(|(key, value)| {
                Ok(crate::Row {
                    child: None,
                    key,
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value },
                })
            }),
            &finalized[0],
            None,
        )
    }
    .unwrap();
    close();
    for (index, header) in headers.iter().enumerate().skip(1) {
        let (before, after) = (state(header.number - 1), state(header.number));
        let changes = after
            .iter()
            .filter(|(key, value)| {
                before.get(*key) != Some(value)
                    || key.as_slice() == CODE && rewritten.contains(&header.number)
            })
            .map(|(key, value)| (key.clone(), Some(value.clone())))
            .chain(
                before
                    .keys()
                    .filter(|key| !after.contains_key(*key))
                    .map(|key| (key.clone(), None)),
            )
            .collect();
        let _ = {
            let _import = store.import_lock().write();

            store.commit(
                crate::Candidate {
                    changes: Unfinalized::new(
                        header.clone(),
                        changes,
                        Vec::new(),
                        StateVersion::V1,
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized[index],
            )
        }
        .unwrap();
        close();
    }
    (directory, store, codes)
}

/// Each written `:code` version keeps the identity its commit recorded: present, deleted, then
/// present again within one closed range, and closing decodes no payload of a file it has just
/// written.
#[test]
fn closing_hashes_written_code_without_reading_it_back() {
    let blocks_per_file = 32;
    let (deleted, restored, head) = (blocks_per_file / 4, blocks_per_file / 2, blocks_per_file + 4);
    let (_watch, written) = crate::file::raw::tests::watch_written();
    let (_directory, store, codes) = coded(
        Input::kept(0),
        |number| match number {
            number if number < deleted => Some(0),
            number if number < restored => None,
            _ => Some(1),
        },
        &[],
        |_| None,
        head,
        None,
        blocks_per_file,
    );
    assert_eq!(store.chain().blocks_per_file(), blocks_per_file);
    assert_eq!(written.lock()[0], 0, "closing decoded a payload of a file it had just written");
    let header = store.authority_set().head().unwrap().clone();
    let capture = store.code_history(&header, 0..=head, CallContext::Offchain, None).unwrap();
    assert_eq!(
        hashes(&capture),
        [
            (0..=deleted - 1, Some(crate::code::history::hash(&codes[0]))),
            (deleted..=restored - 1, None),
            (restored..=head, Some(crate::code::history::hash(&codes[1]))),
        ]
    );
}

/// Closing takes each written file's per-block counts from its writer and walks no written
/// file's Keys region to count them again.
#[test]
fn closing_counts_no_written_file_back() {
    let (_watch, written) = crate::file::raw::tests::watch_written();
    let (_directory, store, _codes) = alternating_from_with_blocks_per_file(0, &[8], 36, None, 32);
    assert_eq!(store.chain().blocks_per_file(), 32);
    assert_eq!(written.lock()[1], 0, "closing counted a file it had just written");
}

/// A closed block's `:code` read moves its value once after the read fills its row: the row
/// gives up its key and its payload's prefix in one move, and nothing moves the value again.
#[test]
fn closed_code_read_moves_its_value_once() {
    let (_directory, store, codes) = alternating_from_with_blocks_per_file(0, &[8], 36, None, 32);
    assert!(
        store.core().published.load().published.drained() > 1,
        "block 1 is read from its range's files"
    );
    crate::probe::tests::clear(crate::probe::Site::RowBytesMoved);
    crate::state::kept::value(
        &crate::state::kept::Publication::current(store.core()),
        &store.chain().genesis_hash(),
        1,
        None,
        &crate::state::kept::Target { child: None, key: CODE },
        &mut shukuzo_core::memory::Charge::default(),
        &mut |value| {
            assert_eq!(value.map(|value| value.bytes.into_owned()), Some(codes[0].clone()));
            Ok(())
        },
    )
    .unwrap();
    let moved = crate::probe::tests::counted(crate::probe::Site::RowBytesMoved);
    assert!(
        moved <= codes[0].len(),
        "the read moved {moved} bytes of a {} byte value",
        codes[0].len()
    );
}

/// A held upgrade and its reopened state read the same value path as every storage key.
#[test]
fn code_bytes_read_the_value_path_only() {
    let (directory, mut store, codes) = alternating(&[4092], 4092);
    let chain = Arc::clone(store.chain());
    let expected = sp_crypto_hashing::blake2_256(&codes[1]);
    for reopened in [false, true] {
        if reopened {
            drop(store);
            store = Store::open(
                directory.path(),
                Arc::clone(&chain),
                Vec::new(),
                Some(Pruning::default()),
                crate::Resources {
                    hasher: crate::SeedableRandomState::fixed(),
                    pools: crate::store::tests::pools(),
                    budgets: crate::Budgets { cache_bytes: 64 << 20 },
                },
                None,
                &crate::testing::RANDOMNESS,
            )
            .unwrap();
        }
        store.runtimes().forget_code(expected);
        assert!(store.runtimes().cached(&expected).is_none());
        let head = store.authority_set().head().unwrap().clone();
        crate::probe::tests::clear(crate::probe::Site::CodeValueRead);
        let capture = store.code_history(&head, 4092..=4092, CallContext::Offchain, None).unwrap();
        let selected = capture
            .sources()
            .next()
            .unwrap()
            .1
            .unwrap()
            .prepare(CallContext::Offchain)
            .unwrap()
            .unwrap();
        assert_eq!(selected.code().hash(), expected);
        assert_eq!(selected.code().blob(), codes[1]);
        assert!(
            crate::probe::tests::counted(crate::probe::Site::CodeValueRead) > 0,
            "code bypassed the shared value path (reopened={reopened})"
        );
    }
}

/// Code selection does not read Merkle files that storage history does not need.
#[test]
fn code_identity_reads_code_history_only() {
    let (directory, store, codes) = alternating(&[4092], 4092);
    let head = store.authority_set().head().unwrap().clone();
    for ((kind, _), record) in &store.core().published.load().published.catalogue {
        if *kind == Kind::Chain(crate::file::Chain::Merkle) {
            std::fs::remove_file(directory.path().join(record.record().file.name())).unwrap();
        }
    }
    let capture = store.code_history(&head, 4091..=4092, CallContext::Offchain, None).unwrap();
    assert_eq!(
        hashes(&capture),
        [
            (4091..=4091, Some(crate::code::history::hash(&codes[0]))),
            (4092..=4092, Some(crate::code::history::hash(&codes[1]))),
        ]
    );
    let (_other_path, other, _) = alternating(&[], 4092);
    let other_head = other.authority_set().head().unwrap().clone();
    let other_state = other.state().unwrap();
    let proof = crate::verify::roots(
        crate::verify::linked(
            vec![(other_head.header().clone(), other_state.merkle().unwrap().clone())],
            &other_head,
        )
        .unwrap(),
    )
    .unwrap();
    let (sources, _charge) =
        crate::code::history::sources(&store, 4092..=4092, Some(&proof), None).unwrap();
    assert_eq!(
        sources[0].1.as_ref().unwrap().value.hash(),
        crate::code::history::hash(&codes[1]),
        "a caller proof does not replace a held state's code identity"
    );
}

/// Merkle files do not supply code identities across three closed ranges and an active tail.
#[test]
fn code_history_keeps_an_open_tail_after_three_closed_ranges() {
    let requested = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()])
        .requested_blocks_per_file()
        .unwrap()
        .get();
    let first = requested - 3;
    let upgrade = requested + 4;
    let end = 3 * requested + requested / 4;
    let (directory, store, codes) =
        alternating_from_with_blocks_per_file(first, &[upgrade], end, None, requested);
    let blocks_per_file = store.chain().blocks_per_file();
    assert!(3 * blocks_per_file < end && end < 4 * blocks_per_file);
    assert_eq!(store.head().unwrap().0, end);
    // reason: the closed timeline, read once per files generation from the Merkle files, is held
    // before they go; code identities must still come from elsewhere.
    let _ = store.availability(first..=end).unwrap();
    let mut merkle = 0;
    for ((kind, _), record) in &store.core().published.load().published.catalogue {
        if *kind == Kind::Chain(crate::file::Chain::Merkle) {
            merkle += 1;
            std::fs::remove_file(directory.path().join(record.record().file.name())).unwrap();
        }
    }
    assert_eq!(merkle, 4, "bootstrap and three closed ranges");
    let head = store.authority_set().head().unwrap().clone();
    let capture = store.code_history(&head, first..=end, CallContext::Offchain, None).unwrap();
    assert_eq!(
        hashes(&capture),
        [
            (first..=upgrade - 1, Some(crate::code::history::hash(&codes[0]))),
            (upgrade..=end, Some(crate::code::history::hash(&codes[1]))),
        ]
    );
}

#[test]
fn native_code_history_is_kept_code_history() {
    const BLOCKS_PER_FILE: u32 = 512;

    // reason: two closed file ranges after the bootstrap, then the segments of the open range's
    // nine drained generations and the active generation after it.
    let open = 2 * BLOCKS_PER_FILE;
    let head = open + 300;
    // An upgrade in a closed range, at the first block after the closed files, inside the first
    // segment, and inside the generation.
    let upgrades = [BLOCKS_PER_FILE + BLOCKS_PER_FILE / 2, open, open + 108, open + 290];
    let (_directory, store, codes) = alternating_from_with_blocks_per_file(
        BLOCKS_PER_FILE - 4,
        &upgrades,
        head,
        None,
        BLOCKS_PER_FILE,
    );
    let finalized = store.authority_set().head().unwrap().clone();
    assert_eq!(finalized.header().number, head);
    let published = store.core().published.load_full();
    let closed = published
        .published
        .catalogue
        .iter()
        .filter(|((kind, from), _)| {
            *kind == Kind::Chain(crate::file::Chain::Merkle)
                && !crate::close::tests::segment(&store, kind, *from)
        })
        .map(|(_, record)| record.record().range.blocks())
        .collect::<Vec<_>>();
    assert_eq!(
        closed,
        [
            BLOCKS_PER_FILE - 4..=BLOCKS_PER_FILE - 4,
            BLOCKS_PER_FILE - 3..=BLOCKS_PER_FILE - 1,
            BLOCKS_PER_FILE..=open - 1
        ],
        "the bootstrap, then two adjacent closed ranges below the segments"
    );
    let merkle = Kind::Chain(crate::file::Chain::Merkle);
    let open_files = published
        .published
        .catalogue
        .range(&merkle, open..)
        .map(|((_, from), record)| (*from, record.record().range.blocks()))
        .collect::<Vec<_>>();
    assert_eq!(
        open_files.iter().map(|(_, blocks)| blocks.clone()).collect::<Vec<_>>(),
        (0..9).map(|at| open + 32 * at..=open + 32 * at + 31).collect::<Vec<_>>(),
        "one segment holds each of the open range's drained generations"
    );
    let last = open_files[8].0;
    assert_eq!(published.published.drained(), open + 287);
    assert!(
        published
            .published
            .generations
            .iter()
            .any(|crate::store::LiveGeneration { ordinal: _, blocks, generation: _ }| blocks
                .contains(&(open + 290))),
        "the last upgrade is in a generation"
    );
    drop(published);
    let hash = |index: usize| Some(H256(sp_crypto_hashing::blake2_256(&codes[index])));
    // reason: each state's `:code` is the runtime its own block's state holds, so the history is
    // each upgrade's hash from its first block, whichever source holds it.
    let expected = |states: RangeInclusive<u32>| {
        let mut runs: Vec<(RangeInclusive<u32>, Option<H256>)> = Vec::new();
        for state in states {
            let code = hash(upgrades.iter().filter(|upgrade| **upgrade <= state).count() % 2);
            match runs.last_mut() {
                Some((range, last)) if *last == code => *range = *range.start()..=state,
                _ => runs.push((state..=state, code)),
            }
        }
        runs
    };
    let history = |states: RangeInclusive<u32>| {
        store
            .code_history(&finalized, states, CallContext::Offchain, None)
            .map(|capture| hashes(&capture))
    };
    assert_eq!(
        history(BLOCKS_PER_FILE - 4..=head).unwrap(),
        [
            (BLOCKS_PER_FILE - 4..=upgrades[0] - 1, hash(0)),
            (upgrades[0]..=open - 1, hash(1)),
            (open..=open + 107, hash(0)),
            (open + 108..=open + 289, hash(1)),
            (open + 290..=head, hash(0)),
        ]
    );
    // Ranges starting in the closed files, at the first open-range block, inside the first segment
    // with no `:code` row at their start, at its last block, in the next segment, at the
    // drained block and inside the generation.
    for states in [
        open - 10..=open + 10,
        open..=head,
        open + 1..=open + 107,
        open + 100..=open + 260,
        open + 255..=head,
        open + 256..=open + 270,
        open + 280..=head,
        open + 287..=head,
        open + 292..=head,
    ] {
        assert_eq!(history(states.clone()).unwrap(), expected(states.clone()), "{states:?}");
    }
    // Every single state reads the same code as the whole history.
    for state in (open - 2..=head).step_by(7) {
        assert_eq!(history(state..=state).unwrap(), expected(state..=state), "{state}");
    }
    // The shared value path answers the drained Open version.
    crate::state::kept::value(
        &crate::state::kept::Publication::current(store.core()),
        &store.chain().genesis_hash(),
        open + 200,
        None,
        &crate::state::kept::Target { child: None, key: CODE },
        &mut shukuzo_core::memory::Charge::default(),
        &mut |value| {
            assert_eq!(value.unwrap().bytes.as_ref(), codes[1]);
            Ok(())
        },
    )
    .unwrap();
    // A drained block no segment holds is missing, never empty.
    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    {
        let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
        for key in segments_at(&store, last) {
            publication.remove(&key);
            let _ = files.remove(key).unwrap();
        }
    }
    store.commit_flushed(write, publication).unwrap();
    assert_eq!(history(open + 1..=head).unwrap(), expected(open + 1..=head));
    // The closed states before it still answer.
    assert_eq!(history(upgrades[0]..=open - 1).unwrap(), expected(upgrades[0]..=open - 1));
}

/// The catalogue keys of `store`'s segments starting at `from`.
fn segments_at(store: &Store, from: u32) -> Vec<(Kind, u32)> {
    store
        .core()
        .published
        .load()
        .published
        .catalogue
        .keys()
        .filter(|(kind, start)| *start == from && crate::close::tests::segment(store, kind, from))
        .cloned()
        .collect()
}

#[test]
fn unchanged_code_crosses_adjacent_segments() {
    const BLOCKS_PER_FILE: u32 = 1024;

    let first = 2 * BLOCKS_PER_FILE;
    let (_directory, store, codes) = alternating_from(BLOCKS_PER_FILE - 4, &[], first + 600, None);
    let finalized = store.authority_set().head().unwrap().clone();
    let published = store.core().published.load_full();
    let merkle = Kind::Chain(crate::file::Chain::Merkle);
    let open = published
        .published
        .catalogue
        .range(&merkle, ..)
        .filter(|((kind, from), _)| crate::close::tests::segment(&store, kind, *from))
        .map(|((_, from), record)| (*from, record.record().range.blocks()))
        .collect::<Vec<_>>();
    drop(published);
    let [(from, earlier), (_, later), ..] = open.as_slice() else {
        panic!("two segments remain distinct: {open:?}");
    };
    assert!(*earlier.start() >= first);
    assert_eq!(*later.start(), earlier.end() + 1);
    let from = *from;
    let expected = Some(H256(sp_crypto_hashing::blake2_256(&codes[0])));
    let point = *later.end();
    let history = || {
        store
            .code_history(&finalized, point..=point, CallContext::Offchain, None)
            .map(|capture| hashes(&capture))
    };
    assert_eq!(history().unwrap(), [(point..=point, expected)]);

    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    {
        let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
        for key in segments_at(&store, from) {
            publication.remove(&key);
            let _ = files.remove(key).unwrap();
        }
    }
    store.commit_flushed(write, publication).unwrap();
    assert_eq!(history().unwrap(), [(point..=point, expected)]);
}

/// A capture owns its facts and a lease: closing replaces the generations it read with files
/// while it lives, it answers unchanged without holding any file, a new capture reads the
/// replacement and answers the same, and dropping both releases the lease.
#[test]
fn capture_outlives_replaced_sources() {
    let upgrade = kept::runtime(true);
    let (_directory, store, _) =
        kept::history([kept::runtime(false), upgrade.clone(), upgrade.clone(), upgrade]);
    let head = store.authority_set().head().unwrap().clone();
    let states = 4091..=head.header().number;
    let held = store.code_history(&head, states.clone(), CallContext::Offchain, None).unwrap();
    let runs = hashes(&held);
    assert_eq!(runs.len(), 2);
    assert_eq!(store.core().leased(), Some(4091));
    {
        let _closing = store.import_lock().upgradable_read();
        assert!(store.close().unwrap().is_some());
    }
    assert!(store.core().published.load().published.generations.is_empty());
    assert!(crate::store::tests::only_published(&store));
    assert_eq!(hashes(&held), runs);
    let latest = store.code_history(&head, states, CallContext::Offchain, None).unwrap();
    assert_eq!(hashes(&latest), runs);
    let source = held.sources().next_back().unwrap().1.unwrap().clone();
    drop(held);
    assert_eq!(store.core().leased(), Some(4091));
    drop(latest);
    assert_eq!(store.core().leased(), Some(4091));
    store.runtimes().forget_code(source.value.hash().0);
    let selected = source.prepare(CallContext::Offchain).unwrap().unwrap();
    assert_eq!(selected.code().blob(), kept::runtime(true));
    drop(source);
    assert_eq!(store.core().leased(), None);
}

/// Code bytes a cold capture returns keep their charge on the caller's budget for as long as any
/// owner holds them, and release it with the last.
#[test]
fn returned_code_bytes_keep_their_charge() {
    let upgrade = kept::runtime(true);
    let (_directory, store, _) =
        kept::history([kept::runtime(false), upgrade.clone(), upgrade.clone(), upgrade.clone()]);
    store.runtimes().forget_code(crate::code::history::hash(&upgrade).0);
    let head = store.authority_set().head().unwrap().clone();
    let caller = Arc::new(Budget::new(64 << 20).unwrap());
    let capture = store
        .code_history(&head, 4091..=head.header().number, CallContext::Offchain, Some(&caller))
        .unwrap();
    let blob = capture
        .sources()
        .filter_map(|(_, source)| source?.content(Some(&caller)).unwrap())
        .find_map(|content| match content {
            Content::Blob(blob) => Some(blob),
            Content::Code(_) => None,
        })
        .expect("a cold source reads the upgrade's bytes");
    assert_eq!(blob.bytes(), upgrade.as_slice());
    // reason: the blob is shared behind an `Arc`, whose header its charge also counts.
    assert_eq!(
        blob.charged(),
        upgrade.len() + crate::code::history::arc_bytes::<crate::code::history::Blob>()
    );
    drop(capture);
    assert_eq!(caller.remaining() + blob.charged(), caller.limit());
    drop(blob);
    assert_eq!(caller.remaining(), caller.limit());
}

/// A capture requested under a caller's budget charges its sources to that budget, keeps it for
/// the preparation of its runs, and returns every byte when it drops; a budget too small for its
/// first slot refuses the capture.
#[test]
fn capture_keeps_its_caller_budget() {
    let upgrade = kept::runtime(true);
    let (_directory, store, _) =
        kept::history([kept::runtime(false), upgrade.clone(), upgrade.clone(), upgrade]);
    let head = store.authority_set().head().unwrap().clone();
    let states = 4091..=head.header().number;
    let caller = Arc::new(Budget::new(64 << 20).unwrap());
    let capture =
        store.code_history(&head, states.clone(), CallContext::Offchain, Some(&caller)).unwrap();
    assert!(Arc::ptr_eq(capture.charge().unwrap().budget().unwrap(), &caller));
    assert!(caller.remaining() < caller.limit());
    drop(capture);
    assert_eq!(caller.remaining(), caller.limit());
    let small = Arc::new(Budget::new(1).unwrap());
    assert!(matches!(
        store.code_history(&head, states, CallContext::Offchain, Some(&small)),
        Err(ref error) if error.kind() == ErrorKind::Exhausted
    ));
}

/// Code selection reuses the identity captured with the state, without hashing code bytes.
#[test]
fn code_identity_is_captured_once_per_state() {
    let (_directory, store, codes) = alternating(&[4092], 4092);
    let expected = crate::code::history::hash(&codes[1]);
    crate::probe::tests::clear(crate::probe::Site::CodeIdentityRead);
    let state = store.state().unwrap();
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeIdentityRead), 0);
    crate::probe::tests::clear(crate::probe::Site::CodeHashedBytes);
    for _ in 0..4 {
        assert_eq!(state.code(CallContext::Offchain).unwrap().code().hash(), expected.0);
    }
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeIdentityRead), 0);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeHashedBytes), 0);
    let header =
        store.finalized(Some(&sp_runtime::generic::BlockId::Number(4091))).unwrap().unwrap();
    let historical =
        store.state_at(header.hash(), sc_client_api::backend::TrieCacheContext::Untrusted).unwrap();
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeIdentityRead), 0);
    for _ in 0..4 {
        let _ = historical.code(CallContext::Offchain).unwrap();
    }
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeIdentityRead), 1);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeHashedBytes), 0);
}

/// Genesis code is the first ordinary storage version, including after pruning and reopen.
#[test]
fn genesis_code_reads_the_value_path_after_pruning() {
    // reason: closing a real range replaces the genesis raw anchor before pruning.
    let (directory, store, codes) = alternating_from_with_blocks_per_file(0, &[1], 32, Some(1), 32);
    let chain = Arc::clone(store.chain());
    drop(store);
    let open = || {
        Store::open(
            directory.path(),
            Arc::clone(&chain),
            Vec::new(),
            Some(Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap()
    };
    let store = open();
    let _ = store.prune().unwrap();
    drop(store);
    let store = open();
    for block in [0, 1] {
        let header =
            store.finalized(Some(&sp_runtime::generic::BlockId::Number(block))).unwrap().unwrap();
        let expected = &codes[usize::from(block == 1)];
        let hash = H256(sp_crypto_hashing::blake2_256(expected));
        store.runtimes().forget_code(hash.0);
        crate::probe::tests::clear(crate::probe::Site::CodeHashedBytes);
        let selected = store.code_at(&header, CallContext::Offchain).unwrap();
        assert_eq!(selected.code().blob(), expected);
        crate::state::kept::value(
            &crate::state::kept::Publication::current(store.core()),
            &store.chain().genesis_hash(),
            block,
            None,
            &crate::state::kept::Target { child: None, key: CODE },
            &mut shukuzo_core::memory::Charge::default(),
            &mut |value| {
                assert_eq!(value.unwrap().bytes.as_ref(), expected.as_slice());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeHashedBytes), 0);
        core::assert_matches!(
            store.state_at(header.hash(), sc_client_api::backend::TrieCacheContext::Untrusted),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        let entry = Entry::Main(Entry::of(CODE).into_owned());
        assert!(
            store.availability(block..=block).unwrap().as_slice().iter().all(
                |crate::availability::Row { available: entries, .. }| !entries.contains(&entry)
            )
        );
        let head = store.authority_set().head().unwrap().clone();
        match store.history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: block..=block,
            }],
            None,
        ) {
            Err(error) => assert_eq!(error.kind(), ErrorKind::Unavailable),
            Ok(history) => assert!(
                history
                    .point_row(
                        &entry,
                        block,
                        CODE,
                        Provenance::Applied,
                        &mut shukuzo_core::memory::Charge::default()
                    )
                    .0
                    .is_err(),
                "SQL's common point path must respect the public window"
            ),
        }
    }
}

/// Reopening keeps all code identities, and reads then hash nothing.
#[test]
fn reopened_code_history_preserves_identities() {
    let (directory, store, _) = alternating(&[4092, 4094], 4350);
    let chain = Arc::clone(store.chain());
    let before = crate::code::history::tests::identities(&store, 4091..=4350);
    drop(store);
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let after = crate::code::history::tests::identities(&store, 4091..=4350);
    assert_eq!(after, before);
    let state = store.state().unwrap();
    crate::probe::tests::clear(crate::probe::Site::CodeHashedBytes);
    for _ in 0..3 {
        let _ = state.code(CallContext::Offchain).unwrap();
    }
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeHashedBytes), 0);
}

/// The first blocks of the `:code` snapshots `store` publishes.
fn code_snapshots(store: &Store) -> Vec<u32> {
    store
        .core()
        .published
        .load()
        .published
        .catalogue
        .keys()
        .filter_map(|(kind, from)| match kind {
            Kind::Storage(Storage::Snapshot(Entry::Main(key))) if key.bytes() == CODE => {
                Some(*from)
            }
            Kind::Storage(_) | Kind::Chain(_) => None,
        })
        .collect()
}

/// Blocks pruning drops obsolete code sources and identities once newer ordinary snapshots suffice.
#[test]
fn code_sources_leave_with_pruned_blocks() {
    // reason: the upgrades start just before the fourth file boundary and end on the last block
    // before the eighth. Even an unchanged Index eventually replaces its first snapshot, so
    // those newer baselines no longer need the code that typed its earlier history.
    let blocks_per_file = 32;
    let last = 8 * blocks_per_file - 1;
    let head = (8 + u32::try_from(crate::close::SNAPSHOT_FILES).unwrap()) * blocks_per_file + 16;
    let (directory, store, _) = alternating_from_with_blocks_per_file(
        4 * blocks_per_file - 5,
        &[
            4 * blocks_per_file - 4,
            5 * blocks_per_file,
            6 * blocks_per_file,
            7 * blocks_per_file,
            7 * blocks_per_file + blocks_per_file / 2,
            last,
        ],
        head,
        Some(1),
        blocks_per_file,
    );
    let chain = Arc::clone(store.chain());
    assert!(
        code_snapshots(&store).iter().any(|from| *from < last),
        "a code snapshot below the last upgrade for pruning to drop"
    );
    let mut baselines = BTreeMap::new();
    for (kind, from) in store.core().published.load().published.catalogue.keys() {
        if let Kind::Storage(Storage::Snapshot(entry @ Entry::Index(_))) = kind {
            let _ = baselines.insert(entry.clone(), *from);
        }
    }
    assert!(!baselines.is_empty());
    assert!(
        baselines.values().all(|from| *from > last),
        "Index baselines still need earlier code: {baselines:?}"
    );
    drop(store);
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning { states: NonZeroU32::new(1), blocks: NonZeroU32::new(1) }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let _ = store.prune().unwrap();
    let first = code_snapshots(&store).into_iter().min().unwrap();
    assert!(first >= last, "obsolete code snapshot still held at {first}");
    let identities = crate::code::history::tests::identities(&store, 0..=head);
    assert!(identities.iter().all(|(block, _)| *block >= first), "{identities:?}");
    let _ = store.state().unwrap().code(CallContext::Offchain).unwrap();
}

/// `:code` identities are their own derived family, not a section of key history: reopening reads
/// no `:code` value back and keeps an upgrade, its revert, an absence and the code's return exact,
/// beside each closed `:code` snapshot's own row; an identical rewrite records no identity. Blocks
/// pruning then drops every row only pruned sources named, and a reopen keeps the rest.
#[test]
fn code_identities_survive_reopen_and_pruning() {
    let (blocks_per_file, head, window) = (32, 200, 20);
    // reason: five writes through 95 exceed four times the one live `:code` key, so closing
    // snapshots `:code` at 95, below the window's kept index history, and pruning drops the writes
    // before that snapshot.
    let writes = [
        (0, Some(0)),
        (40, Some(1)),
        (48, Some(0)),
        (56, Some(1)),
        (72, Some(0)),
        (80, Some(1)),
        (104, None),
        (120, Some(0)),
        (136, Some(1)),
        (176, Some(0)),
    ];
    let rewritten = [180, 184];
    let (directory, store, codes) = coded(
        Input::kept(0),
        |number| writes[writes.partition_point(|(block, _)| *block <= number) - 1].1,
        &rewritten,
        |_| None,
        head,
        Some(window),
        blocks_per_file,
    );
    let identified = codes.each_ref().map(|code| crate::code::history::hash(code));
    let changes = writes.map(|(block, code)| (block, code.map(|code| identified[code])));
    let mut identities = changes.to_vec();
    // reason: closing names each `:code` snapshot it writes at its block.
    let snapshots = store
        .core()
        .published
        .load()
        .published
        .catalogue
        .keys()
        .filter_map(|(kind, from)| {
            if *kind == Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(CODE).into_owned())))
            {
                Some(*from)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_ne!(snapshots, [0_u32; 0]);
    identities.extend(
        snapshots.iter().map(|from| {
            (*from, changes[changes.partition_point(|(block, _)| block <= from) - 1].1)
        }),
    );
    identities.sort_unstable_by_key(|(block, _)| *block);
    identities.dedup();
    let rows = |opened: &Arc<Store>| crate::code::history::tests::identities(opened, 0..=head);
    let hashes = |store: &Arc<Store>, states| {
        let head = store.authority_set().head().unwrap().clone();
        hashes(&store.code_history(&head, states, CallContext::Offchain, None).unwrap())
    };
    let expected = changes
        .iter()
        .zip(changes.iter().skip(1).map(|(next, _)| next - 1).chain([head]))
        .map(|((from, hash), to)| (*from..=to, *hash))
        .collect::<Vec<_>>();
    assert_eq!(rows(&store), identities);
    assert_eq!(hashes(&store, 0..=head), expected);
    let chain = Arc::clone(store.chain());
    let reopen = || {
        let pools = crate::store::tests::pools();
        let reads = crate::file::raw::tests::reads::reset([&pools.state, &pools.closing], 1 << 12);
        let store = Store::open(
            directory.path(),
            Arc::clone(&chain),
            Vec::new(),
            Some(Pruning { states: NonZeroU32::new(window), blocks: NonZeroU32::new(window) }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        (store, reads)
    };
    let code = Entry::Main(Entry::of(CODE).into_owned());
    let sources = |store: &Arc<Store>| {
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .iter()
            .filter_map(|((kind, from), kept)| match kind {
                Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry))
                    if *entry == code =>
                {
                    Some((kind.clone(), *from, kept.record().file.hash()))
                }
                Kind::Storage(_) | Kind::Chain(_) => None,
            })
            .collect::<Vec<_>>()
    };
    drop(store);
    let (store, reads) = reopen();
    let reopened = sources(&store);
    assert!(
        reopened.iter().any(|(kind, _, _)| matches!(kind, Kind::Storage(Storage::Changes(_)))),
        "{reopened:?}"
    );
    for (kind, from, hash) in &reopened {
        assert_eq!(
            reads.of(*hash).payload_decodes,
            0,
            "reopening read the :code value of {kind:?} at {from} back"
        );
    }
    assert_eq!(rows(&store), identities);
    assert_eq!(hashes(&store, 0..=head), expected);
    let _ = store.prune().unwrap();
    let kept = sources(&store);
    let first = kept
        .iter()
        .filter_map(|(kind, from, _)| {
            if matches!(kind, Kind::Storage(Storage::Snapshot(_))) { Some(*from) } else { None }
        })
        .min()
        .unwrap();
    let held = store
        .core()
        .published
        .load()
        .published
        .catalogue
        .iter()
        .filter(|((kind, _), _)| {
            *kind == Kind::Storage(Storage::Changes(Entry::Main(Entry::of(CODE).into_owned())))
        })
        .map(|((kind, _), file)| {
            let crate::file::Domain { first, last } =
                crate::file::domain(kind, &file.record().range);
            first..=last
        })
        .collect::<Vec<_>>();
    let pruned = identities
        .iter()
        .filter(|(block, _)| *block >= first || held.iter().any(|blocks| blocks.contains(block)))
        .copied()
        .collect::<Vec<_>>();
    assert!(
        pruned.len() < identities.len(),
        "the first kept snapshot at {first} must follow a pruned identity: {kept:?}"
    );
    assert_eq!(rows(&store), pruned);
    let mut named = expected[changes.partition_point(|(block, _)| *block <= first) - 1..].to_vec();
    named[0].0 = first..=*named[0].0.end();
    assert_eq!(hashes(&store, first..=head), named);
    drop(store);
    let (store, _reads) = reopen();
    assert_eq!(rows(&store), pruned);
    assert_eq!(hashes(&store, first..=head), named);
}

/// `:heappages`, the other half of the SDK's `RuntimeCode`, is code history too: each commit
/// records its write as the SDK's `BackendRuntimeCode` reads it (a value, a deletion, and
/// undecodable bytes the SDK reads as absent), and the closing range's states answer it without
/// availability. Blocks pruning keeps the values of the window and its execution parent, a
/// one-block window and a write at the window's first block included, and reopening keeps the
/// same rows.
#[test]
fn heap_pages_identities_follow_their_kept_sources() {
    for (value, expected) in [
        (None, None),
        (Some(Vec::new()), None),
        (Some(vec![7; 3]), None),
        (Some(0_u64.encode()), Some(0)),
        (Some(1024_u64.encode()), Some(1024)),
        (Some([2048_u64.encode(), vec![255; 9]].concat()), Some(2048)),
        (Some(u64::MAX.encode()), Some(u64::MAX)),
    ] {
        let mut backend = sp_state_machine::new_in_mem::<BlakeTwo256>();
        backend.insert(
            vec![(
                None,
                vec![(CODE.to_vec(), Some(vec![0])), (HEAP_PAGES.to_vec(), value.clone())],
            )],
            StateVersion::V1,
        );
        let code = BackendRuntimeCode::new(&backend);
        let sdk = code.runtime_code().unwrap().heap_pages;
        assert_eq!(sdk, expected, "{value:?}");
        assert_eq!(crate::code::heap_pages(value.as_deref()), sdk, "{value:?}");
        assert_eq!(value.as_deref().and_then(HeapPages::identity), sdk, "{value:?}");
    }

    let (recorded, pruned) = heap_history(
        20,
        &[
            (0, Some(1024u64.encode())),
            (40, Some(2048u64.encode())),
            (56, None),
            (72, Some(vec![7; 3])),
            (120, Some(4096u64.encode())),
            (150, Some(4096u64.encode()[..4].to_vec())),
            (190, Some(8192u64.encode())),
        ],
    );
    let _ = heap_history(
        1,
        &[
            (0, Some(1024u64.encode())),
            (150, Some(2048u64.encode())),
            (200, Some(8192u64.encode())),
        ],
    );
    assert!(pruned < recorded, "{pruned} of {recorded} rows");
}

/// The rows `heappages/1` holds before and after blocks pruning of `window`, over the `writes`.
fn heap_history(window: u32, writes: &[(u32, Option<Vec<u8>>)]) -> (usize, usize) {
    let (blocks_per_file, head) = (32, 200);
    let value =
        |number: u32| writes[writes.partition_point(|(block, _)| *block <= number) - 1].1.clone();
    let (directory, store, _codes) =
        coded(Input::kept(0), |_| Some(0), &[], value, head, Some(window), blocks_per_file);
    let identity = |bytes: &Option<Vec<u8>>| bytes.as_deref().and_then(HeapPages::identity);
    let written = writes.iter().map(|(block, bytes)| (*block, identity(bytes))).collect::<Vec<_>>();
    let rows = |store: &Arc<Store>| {
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(HeapPages::TABLE)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (block, pages) = row.unwrap();
                (block.value(), pages.value())
            })
            .collect::<Vec<_>>()
    };
    let pages = |store: &Arc<Store>, states: RangeInclusive<u32>| {
        let read = store.core().db.begin_read().unwrap();
        states
            .map(|state| crate::code::history::heap_pages(&read, state).unwrap())
            .collect::<Vec<_>>()
    };
    let expected = |states: RangeInclusive<u32>| {
        states.map(|state| identity(&value(state))).collect::<Vec<_>>()
    };
    // reason: closing's snapshots name their own rows beside the writes.
    let recorded = {
        let live = rows(&store);
        assert!(written.iter().all(|row| live.contains(row)), "{live:?}");
        live
    };
    assert_eq!(pages(&store, 0..=head), expected(0..=head));
    let chain = Arc::clone(store.chain());
    let reopen = || {
        Store::open(
            directory.path(),
            Arc::clone(&chain),
            Vec::new(),
            Some(Pruning { states: NonZeroU32::new(window), blocks: NonZeroU32::new(window) }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap()
    };
    drop(store);
    let store = reopen();
    assert_eq!(rows(&store), recorded);
    let _ = store.prune().unwrap();
    let kept = head - window..=head;
    assert_eq!(pages(&store, kept.clone()), expected(kept.clone()));
    let pruned = rows(&store);
    drop(store);
    let store = reopen();
    assert_eq!(rows(&store), pruned);
    assert_eq!(pages(&store, kept.clone()), expected(kept));
    (recorded.len(), pruned.len())
}

/// Execution starting snapshots record their values at their blocks, absence included, so
/// they bound the history below them in whatever order executions join: every order answers
/// and holds what publishing the same snapshots in block order does.
#[test]
fn heap_pages_snapshots_bound_earlier_sources_in_any_order() {
    let published: fn(&mut Table<'_, HeapPages>, u32, Option<u64>) = |table, from, identity| {
        publish::<HeapPages>(table, Sourced::Snapshot { from, identity }).unwrap();
    };
    let recorded: fn(&mut Table<'_, HeapPages>, u32, Option<u64>) = |table, from, identity| {
        crate::code::history::record::<HeapPages>(table, from, identity).unwrap();
    };
    let written = |snapshots: &[(u32, Option<u64>)],
                   write: fn(&mut Table<'_, HeapPages>, u32, Option<u64>)| {
        let db = Database::builder().create_with_backend(InMemoryBackend::new()).unwrap();
        let transaction = db.begin_write().unwrap();
        {
            let mut table = transaction.open_table(HeapPages::TABLE).unwrap();
            for &(from, pages) in snapshots {
                write(&mut table, from, pages);
            }
        }
        transaction.commit().unwrap();
        let read = db.begin_read().unwrap();
        let rows = read
            .open_table(HeapPages::TABLE)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (block, pages) = row.unwrap();
                (block.value(), pages.value())
            })
            .collect::<Vec<_>>();
        let answers = (0..=80)
            .map(|state| crate::code::history::heap_pages(&read, state).unwrap())
            .collect::<Vec<_>>();
        (rows, answers)
    };
    let sources = [(0, None), (32, Some(1024)), (64, None)];
    let ordered = written(&sources, published);
    assert_eq!(ordered.0, sources);
    assert_eq!(
        ordered.1,
        (0..=80).map(|state| (32..64).contains(&state).then_some(1024)).collect::<Vec<_>>()
    );
    for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
        assert_eq!(written(&order.map(|at| sources[at]), recorded), ordered, "{order:?}");
    }
}

/// An exclusive files owner completes between identity capture and the common value read.
#[test]
fn code_value_read_has_no_outer_files_guard() {
    let (_directory, store, codes) = alternating(&[4092], 4092);
    let hash = crate::code::history::hash(&codes[1]);
    store.runtimes().forget_code(hash.0);
    let core = Arc::clone(store.core());
    crate::probe::tests::once(crate::probe::Site::ValueEntered, move || {
        let writer = core.files.try_write();
        assert!(writer.is_some(), "code kept an outer files guard across value()");
    });
    let head = store.authority_set().head().unwrap().clone();
    let selected = store.code_at(&head, CallContext::Offchain).unwrap();
    assert_eq!(selected.code().blob(), codes[1]);
}

/// A logical code write cannot substitute hashing for a missing authenticated trie element.
#[test]
fn changed_code_refuses_a_missing_merkle_element() {
    let changes = crate::changes::Changes::new(
        1,
        StateVersion::V1,
        vec![(CODE.to_vec(), Some(vec![7; 64]))],
        Vec::new(),
        Vec::new(),
    )
    .unwrap();
    let error = crate::code::history::changed(&changes).unwrap_err();
    assert!(matches!(error, StoreError::MissingRecord), "{error}");
}

/// The SDK's historical runtime-code lookup reads its captured identity without hashing bytes.
#[test]
fn historical_storage_hash_reads_code_identity_without_hashing() {
    crate::probe::tests::clear(crate::probe::Site::StorageHashedBytes);
    let (_directory, store, codes) = alternating(&[4092], 4094);
    let header =
        store.finalized(Some(&sp_runtime::generic::BlockId::Number(4091))).unwrap().unwrap();
    let expected = BlakeTwo256::hash(&codes[0]);
    crate::probe::tests::clear(crate::probe::Site::CodeHashedBytes);
    let state =
        store.state_at(header.hash(), sc_client_api::backend::TrieCacheContext::Untrusted).unwrap();
    for _ in 0..4 {
        assert_eq!(state.storage_hash(CODE).unwrap(), Some(expected));
    }
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::CodeHashedBytes), 0);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::StorageHashedBytes), 0);
}

/// A historical state cannot invent a runtime identity when its code-history row is absent.
#[test]
fn historical_storage_hash_refuses_a_missing_code_identity() {
    let (_directory, store, _) = alternating(&[4092], 4094);
    let header =
        store.finalized(Some(&sp_runtime::generic::BlockId::Number(4091))).unwrap().unwrap();
    let write = store.core().db.begin_write().unwrap();
    write.open_table(crate::code::history::IDENTITIES).unwrap().retain(|_, _| false).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let state =
        store.state_at(header.hash(), sc_client_api::backend::TrieCacheContext::Untrusted).unwrap();
    let error = state.storage_hash(CODE).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Damaged, "{error}");
}

/// Equal starting snapshots published in block order and a differing one joining between them
/// keep the upper snapshot's row, so the states it bounds keep its value: equal values across
/// unjoined history are not continuity.
#[test]
fn code_snapshots_bound_unjoined_history() {
    bound_unjoined::<CodeHash>(Some(H256::repeat_byte(1)), Some(H256::repeat_byte(2)));
    bound_unjoined::<HeapPages>(None, Some(1024));
}

fn bound_unjoined<F: Family>(outer: Option<F::Identity>, middle: Option<F::Identity>)
where
    F::Identity: core::fmt::Debug,
{
    let db = Database::builder().create_with_backend(InMemoryBackend::new()).unwrap();
    // reason: the outer starting snapshots publish first, in block order.
    let write = db.begin_write().unwrap();
    {
        let mut table = write.open_table(F::TABLE).unwrap();
        for from in [0, 64] {
            publish::<F>(&mut table, Sourced::Snapshot { from, identity: outer }).unwrap();
        }
    }
    write.commit().unwrap();
    let write = db.begin_write().unwrap();
    crate::code::history::record::<F>(&mut write.open_table(F::TABLE).unwrap(), 32, middle)
        .unwrap();
    write.commit().unwrap();
    let read = db.begin_read().unwrap();
    let table = read.open_table(F::TABLE).unwrap();
    let rows = table
        .iter()
        .unwrap()
        .map(|row| {
            let (block, identity) = row.unwrap();
            (block.value(), identity.value().map(F::Identity::from))
        })
        .collect::<Vec<_>>();
    assert_eq!(rows, [(0, outer), (32, middle), (64, outer)]);
    for state in 64..=80 {
        assert_eq!(
            crate::code::history::before::<F>(&table, state).unwrap(),
            Some(outer),
            "{state}"
        );
    }
}

#[test]
fn conflicting_runtime_identities_are_refused_without_writes() {
    fn check<F: Family>(identities: [Option<F::Identity>; 3])
    where
        F::Identity: core::fmt::Debug,
    {
        for existing in identities {
            let db = Database::builder().create_with_backend(InMemoryBackend::new()).unwrap();
            let expected = [(0, identities[0]), (32, existing), (64, identities[2])];
            let write = db.begin_write().unwrap();
            {
                let mut table = write.open_table(F::TABLE).unwrap();
                for (block, identity) in expected {
                    crate::code::history::record::<F>(&mut table, block, identity).unwrap();
                }
            }
            write.commit().unwrap();
            for incoming in identities {
                let write = db.begin_write().unwrap();
                {
                    let mut table = write.open_table(F::TABLE).unwrap();
                    let result = crate::code::history::record::<F>(&mut table, 32, incoming);
                    if incoming == existing {
                        result.unwrap();
                    } else {
                        let error = result.unwrap_err();
                        assert!(matches!(error, StoreError::RecordMismatch), "{error}");
                    }
                    let rows = table
                        .iter()
                        .unwrap()
                        .map(|row| {
                            let (block, identity) = row.unwrap();
                            (block.value(), identity.value().map(F::Identity::from))
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(rows, expected);
                }
                write.commit().unwrap();
                let read = db.begin_read().unwrap();
                let rows = read
                    .open_table(F::TABLE)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (block, identity) = row.unwrap();
                        (block.value(), identity.value().map(F::Identity::from))
                    })
                    .collect::<Vec<_>>();
                assert_eq!(rows, expected);
            }
        }
    }

    check::<CodeHash>([None, Some(H256::repeat_byte(1)), Some(H256::repeat_byte(2))]);
    check::<HeapPages>([None, Some(1024), Some(2048)]);
}
