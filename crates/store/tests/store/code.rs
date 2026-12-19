use core::assert_matches;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read as _, Seek as _, Write as _};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, FixedSizeBinaryBuilder, RecordBatch};
use arrow::datatypes::{DataType, Field, Fields};
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::{Compact, Encode, Output};
use redb::ReadableDatabase as _;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::decode::program::Program;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration;
use shukuzo_store::chain::Request;
use shukuzo_store::code::declared::Held;
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::finality::AuthoritySet;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::Code;
use shukuzo_store::{ErrorKind, Materialized, Store, StoreError, code, verify};
use shukuzo_test_support::runtime::{executor, version};
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::Scratch;
use shukuzo_test_utils::vectors;
use sp_core::traits::CallContext;
use sp_core::{H256, Pair as _};
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::UncheckedExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_state_machine::backend::BackendRuntimeCode;
use sp_storage::{StateVersion, well_known_keys};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::support::gap;

const BLOCKS_PER_FILE: u32 = 32;
const FILES: redb::TableDefinition<'_, (Kind, u32), shukuzo_store::file::Record> =
    redb::TableDefinition::new("files");

mod extrinsics;

mod indexed;

mod index;

mod snapshot;

mod bootstrap;

mod batches;

mod headers;

mod runtime;

#[derive(Encode, scale_info::TypeInfo)]
#[scale_info(replace_segment("code", "frame_system"))]
struct EventRecord<T> {
    phase: Phase,
    event: Event<T>,
    topics: Vec<[u8; 32]>,
}

#[derive(scale_info::TypeInfo)]
enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}

impl Encode for Phase {
    fn encode_to<O: Output + ?Sized>(&self, dest: &mut O) {
        match self {
            Self::ApplyExtrinsic(index) => {
                dest.push_byte(0);
                index.encode_to(dest);
            }
            Self::Finalization => dest.push_byte(1),
            Self::Initialization => dest.push_byte(2),
        }
    }
}

#[derive(scale_info::TypeInfo)]
enum Event<T> {
    Emitted(Emitted<T>),
}

impl<T: Encode> Encode for Event<T> {
    fn encode_to<O: Output + ?Sized>(&self, dest: &mut O) {
        let Self::Emitted(inner) = self;
        dest.push_byte(0);
        inner.encode_to(dest);
    }
}

#[derive(scale_info::TypeInfo)]
enum Emitted<T> {
    Value(T),
}

impl<T: Encode> Encode for Emitted<T> {
    fn encode_to<O: Output + ?Sized>(&self, dest: &mut O) {
        let Self::Value(inner) = self;
        dest.push_byte(0);
        inner.encode_to(dest);
    }
}

fn event<T: Encode>(phase: Phase, value: T) -> Vec<u8> {
    vec![EventRecord { phase, event: Event::Emitted(Emitted::Value(value)), topics: vec![[7; 32]] }]
        .encode()
}

/// The capture's code-entry hashes, each run of one hash as one interval.
fn hashes(capture: &code::Capture) -> Vec<(core::ops::RangeInclusive<u32>, Option<H256>)> {
    let mut runs: Vec<(core::ops::RangeInclusive<u32>, Option<H256>)> = Vec::new();
    for (range, source) in capture.sources() {
        let hash = source.map(code::Source::stored_hash);
        match runs.last_mut() {
            Some((run, last)) if *last == hash => *run = *run.start()..=*range.end(),
            Some(_) | None => runs.push((range, hash)),
        }
    }
    runs
}

fn runtime(spec: u32, name: &'static str) -> Vec<u8> {
    shukuzo_test_support::runtime::module(&[(
        "Core_version",
        version(name, spec, 1, &[("Core", 4)]).encode(),
    )])
}

fn metadata_runtime(
    spec: u32,
    encoded: scale_info::MetaType,
    hasher: v14::StorageHasher,
) -> Vec<u8> {
    storage_runtime(
        spec,
        encoded,
        scale_info::meta_type::<u32>(),
        vec![hasher],
        scale_info::meta_type::<u32>(),
    )
}

fn storage_runtime(
    spec: u32,
    encoded: scale_info::MetaType,
    key: scale_info::MetaType,
    hashers: Vec<v14::StorageHasher>,
    stable: scale_info::MetaType,
) -> Vec<u8> {
    let metadata = v14::RuntimeMetadataV14::new(
        vec![v14::PalletMetadata {
            name: "Example",
            storage: Some(v14::PalletStorageMetadata {
                prefix: "Physical",
                entries: vec![
                    v14::StorageEntryMetadata {
                        name: "Stable",
                        modifier: v14::StorageEntryModifier::Optional,
                        ty: v14::StorageEntryType::Plain(stable),
                        default: Vec::new(),
                        docs: Vec::new(),
                    },
                    v14::StorageEntryMetadata {
                        name: "Encoded",
                        modifier: v14::StorageEntryModifier::Optional,
                        ty: v14::StorageEntryType::Plain(encoded),
                        default: Vec::new(),
                        docs: Vec::new(),
                    },
                    v14::StorageEntryMetadata {
                        name: "Hashed",
                        modifier: v14::StorageEntryModifier::Optional,
                        ty: v14::StorageEntryType::Map {
                            hashers,
                            key,
                            value: scale_info::meta_type::<u64>(),
                        },
                        default: Vec::new(),
                        docs: Vec::new(),
                    },
                ],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
        }],
        v14::ExtrinsicMetadata {
            ty: scale_info::meta_type::<UncheckedExtrinsic<(), (), (), ()>>(),
            version: 4,
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
    );
    metadata_code(spec, 1, RuntimeMetadataPrefixed::from(metadata))
}

fn metadata_code(
    spec_version: u32,
    system_version: u8,
    metadata: RuntimeMetadataPrefixed,
) -> Vec<u8> {
    shukuzo_test_support::runtime::metadata_code(spec_version, system_version, metadata)
}

pub(crate) fn history(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
    substitutes: Value,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    history_with_bodies(
        states,
        first,
        substitutes,
        &vec![(StateVersion::V1, Vec::new()); states.len()],
    )
}

fn history_with_bodies(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
    substitutes: Value,
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    history_keeping(states, first, substitutes, bodies, |_| Pruning::default())
}

/// Creates a keep-all store pruned to a recent window.
fn history_window(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
    substitutes: Value,
    window: u32,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    history_keeping(
        states,
        first,
        substitutes,
        &vec![(StateVersion::V1, Vec::new()); states.len()],
        |_| Pruning {
            states: Some(core::num::NonZeroU32::new(window).unwrap()),
            blocks: Some(core::num::NonZeroU32::new(window).unwrap()),
        },
    )
}

/// Creates the store with the pruning the test declares; a store's pruning is fixed at creation.
fn history_keeping(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
    substitutes: Value,
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    pruning: impl FnOnce(&Request) -> Pruning,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    history_from(states, first, substitutes, bodies, pruning, hard_forks)
}

fn hard_forks(
    headers: &[Header],
) -> Vec<sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>> {
    headers
        .iter()
        .enumerate()
        .map(|(index, header)| sc_consensus_grandpa::AuthoritySetHardFork {
            authorities: vec![(gap::authority(), 1)],
            ..spec::fork(index as u64, (header.hash(), header.number))
        })
        .collect()
}

fn history_from(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
    substitutes: Value,
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    pruning: impl FnOnce(&Request) -> Pruning,
    forks: impl FnOnce(
        &[Header],
    )
        -> Vec<sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>>,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    assert_eq!(states.len(), bodies.len());
    let headers = shukuzo_test_support::history::headers(
        first,
        H256::zero(),
        states.iter().enumerate().map(|(index, state)| {
            (
                LayoutV1::<BlakeTwo256>::trie_root(state),
                BlakeTwo256::ordered_trie_root(
                    bodies[index].1.iter().map(Encode::encode).collect(),
                    bodies[index].0,
                ),
            )
        }),
    );
    history_from_headers(states, headers, substitutes, pruning, forks)
}

fn history_from_headers(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    headers: Vec<Header>,
    substitutes: Value,
    pruning: impl FnOnce(&Request) -> Pruning,
    forks: impl FnOnce(
        &[Header],
    )
        -> Vec<sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>>,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    let hard_forks = forks(&headers);
    let mut document = spec::document("generated", states[0].clone(), &hard_forks);
    document["codeSubstitutes"] = substitutes;
    let document = serde_json::to_vec(&document).unwrap();
    let chain = Request::try_new(
        &document,
        &executor(),
        Some(core::num::NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
        None,
    )
    .unwrap()
    .0;
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = pruning(&chain);
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        Some(pruning),
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                states[0].iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                }),
                finalized.header(),
                None,
            )
            .unwrap();
    }
    (directory, store, headers, authority, document)
}

struct RecordedStates {
    states: [BTreeMap<Vec<u8>, Vec<u8>>; 4],
    roots: [H256; 4],
    body: H256,
}

static RECORDED_STATES: std::sync::LazyLock<RecordedStates> = std::sync::LazyLock::new(|| {
    let old = vectors::protected(
        "runtime/47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f.blob",
    );
    let new = vectors::protected(
        "runtime/739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77.blob",
    );
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&old)),
        "47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f"
    );
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&new)),
        "739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77"
    );
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old.clone()),
            (well_known_keys::HEAP_PAGES.to_vec(), 8192_u64.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old),
            (well_known_keys::HEAP_PAGES.to_vec(), 4096_u64.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new)]),
    ];
    let roots = states.each_ref().map(LayoutV1::<BlakeTwo256>::trie_root);
    RecordedStates {
        states,
        roots,
        body: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
    }
});

fn recorded_states() -> &'static RecordedStates {
    &RECORDED_STATES
}

fn recorded_history(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    let recorded = recorded_states();
    let roots = states.iter().map(|state| {
        let index = recorded.states.iter().position(|input| input == state).unwrap();
        (recorded.roots[index], recorded.body)
    });
    let headers = shukuzo_test_support::history::headers(first, H256::zero(), roots);
    history_from_headers(states, headers, json!({}), |_| Pruning::default(), hard_forks)
}

/// One configured authority and one verified last-block proof, projected to its ancestors.
fn signed_history(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
    substitutes: Value,
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    pruning: impl FnOnce(&Request) -> Pruning,
) -> (Scratch, Arc<Store>, Vec<Header>, Vec<shukuzo_store::finality::Finalized>, Vec<u8>) {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let (directory, store, headers, mut authority, document) =
        history_from(states, first, substitutes, bodies, pruning, |headers| {
            vec![sc_consensus_grandpa::AuthoritySetHardFork {
                authorities: vec![(key.public().into(), 1)],
                ..spec::fork(0, (headers[0].hash(), headers[0].number))
            }]
        });
    let mut finalized = vec![authority.head().unwrap().clone()];
    if let Some((last, between)) = headers[1..].split_last() {
        let proof = shukuzo_test_support::justification::justification(
            last,
            core::slice::from_ref(&key),
            1,
            0,
        )
        .encode();
        let mut state = authority.advance(&headers[1..], Some(&proof)).unwrap().unwrap();
        let mut tail = vec![state.clone()];
        for header in between.iter().rev() {
            state = state.parent(header.clone()).unwrap();
            tail.push(state.clone());
        }
        finalized.extend(tail.into_iter().rev());
    }
    (directory, store, headers, finalized, document)
}

fn advance(
    store: &Store,
    authority: &mut AuthoritySet,
    header: &Header,
    before: &BTreeMap<Vec<u8>, Vec<u8>>,
    after: &BTreeMap<Vec<u8>, Vec<u8>>,
) {
    advance_body(store, authority, header, before, after, &[]);
}

fn advance_body(
    store: &Store,
    authority: &mut AuthoritySet,
    header: &Header,
    before: &BTreeMap<Vec<u8>, Vec<u8>>,
    after: &BTreeMap<Vec<u8>, Vec<u8>>,
    extrinsics: &[OpaqueExtrinsic],
) {
    let finalized = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
    commit_body(store, &finalized, header, before, after, extrinsics);
}

fn commit_body(
    store: &Store,
    finalized: &shukuzo_store::finality::Finalized,
    header: &Header,
    before: &BTreeMap<Vec<u8>, Vec<u8>>,
    after: &BTreeMap<Vec<u8>, Vec<u8>>,
    extrinsics: &[OpaqueExtrinsic],
) {
    attempt(store, finalized, header, before, after, extrinsics).unwrap();
}

/// Closes what `store` has finalized, then commits the change from `before` to `after` at
/// `header`, as `commit_body` does, returning the commit's refusal.
fn attempt(
    store: &Store,
    finalized: &shukuzo_store::finality::Finalized,
    header: &Header,
    before: &BTreeMap<Vec<u8>, Vec<u8>>,
    after: &BTreeMap<Vec<u8>, Vec<u8>>,
    extrinsics: &[OpaqueExtrinsic],
) -> Result<(), StoreError> {
    let changes = shukuzo_test_support::history::changes(before, after);
    let _ = {
        let _closing = store.import_lock().upgradable_read();
        store.close()
    }
    .unwrap();
    let _import = store.import_lock().write();
    store.commit(
        Materialized::received(&store.state()?, header.clone(), changes, Vec::new())?,
        extrinsics.encode(),
        finalized.justification(),
    )?;
    Ok(())
}

/// Opens the store at `path` over the chain `document` declares.
fn open(path: &Path, document: &[u8], pruning: Option<Pruning>) -> Arc<Store> {
    open_over(path, document, pruning, &executor(), 64 << 20).unwrap()
}

/// Opens the store at `path` over the chain `document` declares, running its runtimes on
/// `executor`.
fn open_over(
    path: &Path,
    document: &[u8],
    pruning: Option<Pruning>,
    executor: &shukuzo_executor::Executor,
    cache_bytes: u64,
) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        Request::try_new(
            document,
            executor,
            Some(core::num::NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
            None,
        )?
        .0,
        pruning,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes },
        },
        None,
        &crate::RANDOMNESS,
    )
}

/// The bootstrap block from which `length` states and one more end at the last block of its
/// file range, so closing closes the file range holding all but the first two blocks, the bootstrap
/// block and the history point after it, without importing blocks the test never inspects.
fn first_before_file_end(length: usize) -> u32 {
    BLOCKS_PER_FILE - length as u32 - 1
}

/// `states` led by a copy of the first, which a store bootstrapped at the first block holds as its
/// history point, where a store from genesis holds the first state itself, so the rest of `states`
/// keeps the position it has after genesis's first.
fn after_bootstrap(states: &[BTreeMap<Vec<u8>, Vec<u8>>]) -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    [&states[..1], states].concat()
}

/// `states` continued with their last state through the end of the file range holding their last
/// block, `first` being the first, so closing closes the file range they begin.
fn through_file_range(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    first: u32,
) -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    let blocks = 16;
    let last = first + states.len() as u32 - 1;
    let end = last / blocks * blocks + blocks - 1;
    let mut states = states.to_vec();
    let state = states.last().unwrap().clone();
    states.resize(states.len() + (end - last) as usize, state);
    states
}

/// `bodies` continued with empty bodies through the end of the file range holding their last
/// block, `first` being the first, as `through_file_range` continues their states.
fn bodies_through_file_range(
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    first: u32,
) -> Vec<(StateVersion, Vec<OpaqueExtrinsic>)> {
    let blocks = 16;
    let last = first + bodies.len() as u32 - 1;
    let end = last / blocks * blocks + blocks - 1;
    let mut bodies = bodies.to_vec();
    bodies.resize(bodies.len() + (end - last) as usize, (StateVersion::V1, Vec::new()));
    bodies
}

/// Commits every state of `states` after the first, each at its header, and proves every block
/// from the first, whose state `store` holds.
fn proven_through(
    store: &Store,
    authority: &mut AuthoritySet,
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
) -> verify::Proven {
    let mut merkle = vec![(headers[0].clone(), store.state().unwrap().merkle().unwrap().clone())];
    for index in 1..states.len() {
        advance(store, authority, &headers[index], &states[index - 1], &states[index]);
        merkle.push((headers[index].clone(), store.state().unwrap().merkle().unwrap().clone()));
    }
    verify::merkle_values(merkle, authority.head().unwrap(), crate::budget().charge(0).unwrap())
        .unwrap()
}

/// Commits every state of `states` after the first, each at its header.
fn advance_through(
    store: &Store,
    authority: &mut AuthoritySet,
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
) {
    for index in 1..states.len() {
        advance(store, authority, &headers[index], &states[index - 1], &states[index]);
    }
}

/// Commits every state after the first with its header and body.
fn advance_bodies_through(
    store: &Store,
    authority: &mut AuthoritySet,
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
) {
    for at in 1..states.len() {
        advance_body(store, authority, &headers[at], &states[at - 1], &states[at], &bodies[at].1);
    }
}

/// A store over chain `document` bootstrapped at `headers[at]` with `states[at]`, committing the
/// later `states` and `bodies` at their headers and closing what they complete: a store whose
/// history starts inside the history another store of the same chain holds.
fn bootstrapped(
    document: &[u8],
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    at: usize,
) -> (Scratch, Arc<Store>) {
    bootstrapped_from(document, headers, states, bodies, at, None, Pruning::default())
}

/// [`bootstrapped`] at `finalized[at]` when given, under `pruning`.
fn bootstrapped_from(
    document: &[u8],
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    at: usize,
    finalized: Option<&[shukuzo_store::finality::Finalized]>,
    pruning: Pruning,
) -> (Scratch, Arc<Store>) {
    // reason: a store bootstraps at its chain's first configured hard fork; the genesis state,
    // and so the chain, stay those of `document`.
    let mut forked: Value = serde_json::from_slice(document).unwrap();
    let forks = forked["shukuzo"]["hardForks"].as_array_mut().unwrap();
    if let Some(finalized) = finalized {
        assert_eq!(finalized.len(), headers.len());
        assert_eq!(finalized[at].header(), &headers[at]);
        assert_eq!(forks.len(), 1);
        // This peer explicitly starts at the authenticated projected checkpoint.
        forks[0]["block"] = serde_json::to_value((headers[at].hash(), headers[at].number)).unwrap();
    } else {
        forks.retain(|fork| fork["block"][1].as_u64().unwrap() >= u64::from(headers[at].number));
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &serde_json::to_vec(&forked).unwrap(), Some(pruning));
    let mut authority = store.authority_set();
    let bootstrap = match finalized {
        Some(finalized) => finalized[at].clone(),
        None => authority.advance(core::slice::from_ref(&headers[at]), None).unwrap().unwrap(),
    };
    shukuzo_store::testing::bootstrap(
        &store,
        states[at].iter().map(|(key, value)| shukuzo_store::Row {
            child: None,
            key: key.clone(),
            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
        }),
        &bootstrap,
    );
    for index in at + 1..states.len() {
        if let Some(finalized) = finalized {
            commit_body(
                &store,
                &finalized[index],
                &headers[index],
                &states[index - 1],
                &states[index],
                &bodies[index].1,
            );
        } else {
            advance_body(
                &store,
                &mut authority,
                &headers[index],
                &states[index - 1],
                &states[index],
                &bodies[index].1,
            );
        }
    }
    settle(&store).unwrap();
    (directory, store)
}

/// The file of `kind` at `from` that [`bootstrapped`] closes from `headers[at]` on.
fn closed_file(
    document: &[u8],
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
    at: usize,
    kind: &Kind,
    from: u32,
) -> Vec<u8> {
    let (_directory, store) = bootstrapped(document, headers, states, bodies, at);
    file(&store, kind, from).unwrap()
}

pub(crate) fn close(store: &Store) -> Result<Option<core::ops::RangeInclusive<u32>>, StoreError> {
    let _closing = store.import_lock().upgradable_read();
    store.close()
}

/// Closes every pending file range of `store`, as an import does after each block.
fn settle(store: &Store) -> Result<(), StoreError> {
    while {
        let _closing = store.import_lock().upgradable_read();
        store.close()?
    }
    .is_some()
    {}
    Ok(())
}

/// The snapshots of `entry` that a receiver holding no bootstrap imports before the changes of a
/// history bootstrapped at `first`: the raw one at the bootstrap block and the one its code types at
/// the history point after it.
fn bootstrap_snapshots(store: &Arc<Store>, entry: &[u8], first: u32) -> [Vec<u8>; 2] {
    [first, first + 1].map(|point| {
        file(
            store,
            &Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(entry).into_owned()))),
            point,
        )
        .unwrap()
    })
}

/// A standalone input for typed-import tests, extracted from the recorded packed region.
/// Closing completes before selection; none where closing wrote no region.
fn file(store: &Arc<Store>, kind: &Kind, from: u32) -> Option<Vec<u8>> {
    settle(store).unwrap();
    match store.pin(kind, from) {
        Ok(pin) => {
            let mut bytes = Vec::new();
            let _ = std::io::Read::read_to_end(&mut pin.reader().unwrap(), &mut bytes).unwrap();
            let shukuzo_store::file::ReadFile { kind, range, mut rows, charge: _charge } =
                read_selected_file(store, &bytes, kind, from);
            // reason: the selected read returns block order; the writer takes key order.
            rows.sort_by(|left, right| {
                left.key().cmp(right.key()).then(left.block.cmp(&right.block))
            });
            Some(write_file(store, &kind, &range, &rows))
        }
        Err(error) if error.kind() == ErrorKind::Unavailable => None,
        Err(error) => panic!("{error:?}"),
    }
}

fn read_file(store: &Store, bytes: &[u8]) -> shukuzo_store::file::ReadFile {
    let mut input = tempfile::tempfile().unwrap();
    input.write_all(bytes).unwrap();
    shukuzo_store::file::read_test(&mut input, store.chain(), &crate::budget()).unwrap()
}

fn read_selected_file(
    store: &Store,
    bytes: &[u8],
    kind: &Kind,
    from: u32,
) -> shukuzo_store::file::ReadFile {
    let mut input = tempfile::tempfile().unwrap();
    input.write_all(bytes).unwrap();
    shukuzo_store::file::read_selected_test(
        &mut input,
        store.chain(),
        &crate::budget(),
        (kind, from),
    )
    .unwrap()
}

fn write_file(
    store: &Store,
    kind: &Kind,
    range: &shukuzo_store::file::Range,
    rows: &[shukuzo_store::file::Row],
) -> Vec<u8> {
    let mut output = tempfile::tempfile().unwrap();
    let _ = shukuzo_store::file::write_test(
        &mut output,
        shukuzo_test_utils::directory::scratch().path(),
        store.chain(),
        kind,
        range,
        rows,
        crate::budget().limit(),
    )
    .unwrap();
    output.rewind().unwrap();
    let mut bytes = Vec::new();
    let _ = output.read_to_end(&mut bytes).unwrap();
    bytes
}

fn native_rows(
    changes: &shukuzo_store::import::Changes,
) -> Result<Vec<shukuzo_store::file::Row>, StoreError> {
    let budget = crate::budget();
    let _workspace = budget.charge(changes.read_bytes()?)?;
    let mut rows = changes.scan_keys(changes.range(), None, budget.limit())?;
    let mut output = Vec::new();
    let mut charge = budget.charge(0)?;
    while let Some(required) = rows.required()? {
        charge.grow(required)?;
        output.extend(rows.read(required)?.unwrap());
    }
    Ok(output)
}

fn raw_batches(changes: &shukuzo_store::import::Changes) -> Result<Vec<RecordBatch>, StoreError> {
    let entry = match changes.kind() {
        Storage::Snapshot(entry) | Storage::Changes(entry) => entry,
    };
    let budget = crate::budget();
    let _workspace = budget.charge(changes.read_bytes()?)?;
    let mut rows = changes.scan_keys(changes.range(), None, budget.limit())?;
    let mut output = Vec::new();
    let mut charge = budget.charge(0)?;
    while let Some(required) = rows.required()? {
        let _page = budget.charge(required)?;
        let rows = rows.read(required)?.unwrap();
        let rows = versions(entry, &rows)?;
        charge.grow(shukuzo_store::import::batch_bytes(entry, &rows)?)?;
        output.push(shukuzo_store::import::batch(
            entry,
            &rows,
            shukuzo_store::import::Keys::Complete,
            shukuzo_store::import::Empty::Include,
        )?);
    }
    Ok(output)
}

/// The versions of `entry` that `rows` hold.
pub(crate) fn versions<'row>(
    entry: &Entry,
    rows: &'row [shukuzo_store::file::Row],
) -> Result<Vec<shukuzo_store::file::Version<'row>>, StoreError> {
    rows.iter()
        .map(|row| if *entry == Entry::Extrinsics { row.body_version() } else { row.version() })
        .collect()
}

fn declaration(
    store: &Arc<Store>,
    block: u32,
) -> Result<Option<shukuzo_store::runtime::Metadata>, StoreError> {
    let (_, context) = code::state(block);
    let Some(head) = store.finalized(Some(&sp_runtime::generic::BlockId::Number(block)))? else {
        return Ok(None);
    };
    match store.code_at(&head, context) {
        Ok(selected) => Ok(Some(selected.code().metadata()?)),
        Err(error) if error.kind() == ErrorKind::Unavailable => Ok(None),
        Err(error) => Err(error),
    }
}

fn typed_batches(
    store: &Arc<Store>,
    changes: &shukuzo_store::import::Changes,
) -> Result<Vec<RecordBatch>, StoreError> {
    let entry = match changes.kind() {
        Storage::Snapshot(entry) | Storage::Changes(entry) => entry,
    };
    typed_rows(store, entry, native_rows(changes)?)
}

fn find_storage_in_pallets<F: scale_info::form::Form>(
    pallets: &[v14::PalletMetadata<F>],
    prefix: &[u8; 32],
) -> Option<(String, String)>
where
    F::String: AsRef<str>,
{
    for pallet in pallets {
        if let Some(storage) = &pallet.storage {
            for entry in &storage.entries {
                if frame_decode::storage::encode_storage_key_prefix(
                    storage.prefix.as_ref(),
                    entry.name.as_ref(),
                ) == *prefix
                {
                    return Some((
                        String::from(pallet.name.as_ref()),
                        String::from(entry.name.as_ref()),
                    ));
                }
            }
        }
    }
    None
}

macro_rules! find_storage_in {
    ($meta:ident, $prefix:ident) => {{
        let mut found = None;
        for pallet in &$meta.pallets {
            if let Some(storage) = &pallet.storage {
                for entry in &storage.entries {
                    if frame_decode::storage::encode_storage_key_prefix(
                        &storage.prefix,
                        &entry.name,
                    ) == *$prefix
                    {
                        found = Some((pallet.name.clone(), entry.name.clone()));
                        break;
                    }
                }
            }
            if found.is_some() {
                break;
            }
        }
        found
    }};
}

fn storage_name(
    metadata: &frame_metadata::RuntimeMetadata,
    prefix: &[u8; 32],
) -> Option<(String, String)> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only V14 to V16 have portable pallets")]
    match metadata {
        frame_metadata::RuntimeMetadata::V14(meta) => {
            find_storage_in_pallets(&meta.pallets, prefix)
        }
        frame_metadata::RuntimeMetadata::V15(meta) => find_storage_in!(meta, prefix),
        frame_metadata::RuntimeMetadata::V16(meta) => find_storage_in!(meta, prefix),
        _ => None,
    }
}

fn compile_body(
    view: &shukuzo_store::ReadView,
    state: u32,
    definition: &code::declared::Definition,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<shukuzo_core::extrinsic::table::DeclaredBody, StoreError> {
    let code::declared::Definition::Extension(envelope) = definition else {
        panic!("expected extension definition")
    };
    let align_tree = |name: &str,
                      tree: &declaration::Tree,
                      charge: &mut shukuzo_core::memory::Charge| {
        let (_, outers) = view.outers_at(state, &[tree], &envelope.definitions, charge)?;
        let binding = shukuzo_core::decode::program::declared::Binding {
            tree,
            definitions: &envelope.definitions,
            outer: outers.each_ref().map(Option::as_ref),
        };
        let decl = Declaration::bound(name, &binding, charge).unwrap();
        Ok::<_, StoreError>(Domain::new_charged(&[decl], charge).unwrap().field().as_ref().clone())
    };
    let address = align_tree("address", &envelope.root.components[0], charge)?.with_nullable(true);
    let signature =
        align_tree("signature", &envelope.root.components[1], charge)?.with_nullable(true);
    let call = align_tree("call", &envelope.root.components[2], charge)?;
    let extensions = if envelope.root.versions.is_empty() {
        Field::new("extensions", DataType::Null, true)
    } else {
        let mut fields = vec![Field::new("tag", DataType::Utf8, false)];
        for (version, declared) in &envelope.root.versions {
            let record = declaration::Tree::Record(
                declared.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
            );
            fields.push(align_tree(&version.to_string(), &record, charge)?.with_nullable(true));
        }
        Field::new("extensions", DataType::Struct(Fields::from(fields)), true)
    };
    let selected = Fields::from(vec![
        Field::new("preamble", DataType::UInt8, false),
        address,
        signature,
        call,
        extensions,
    ]);
    let (_, loaded) = view.outers_at(
        state,
        &[&envelope.root.components[0], &envelope.root.components[1], &envelope.root.components[2]],
        &envelope.definitions,
        charge,
    )?;
    let outer = loaded.each_ref().map(Option::as_ref);
    Ok(shukuzo_core::extrinsic::table::DeclaredBody::compile(
        envelope,
        outer,
        selected,
        shukuzo_core::ss58::Format::bind(42),
        charge,
    )
    .unwrap())
}

fn decode_declared_storage(
    view: &shukuzo_store::ReadView,
    state: u32,
    definition: &code::declared::Definition,
    batch: &RecordBatch,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<RecordBatch, StoreError> {
    let code::declared::Definition::Storage { entry: storage, prefix: _ } = definition else {
        panic!("expected storage definition")
    };
    let rows = batch.num_rows();
    let suffixes = batch.column(0).as_binary::<i32>();
    let mut slices: Vec<&[u8]> = (0..rows).map(|row| suffixes.value(row)).collect();
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();

    for (position, hasher) in storage.root.hashers.iter().enumerate() {
        let name = format!("key_{position}");
        let (hash_len, reversible) = match hasher {
            v14::StorageHasher::Identity => (0_usize, true),
            v14::StorageHasher::Twox64Concat => (8, true),
            v14::StorageHasher::Blake2_128Concat => (16, true),
            v14::StorageHasher::Blake2_128 | v14::StorageHasher::Twox128 => (16, false),
            v14::StorageHasher::Blake2_256 | v14::StorageHasher::Twox256 => (32, false),
        };
        if reversible {
            let key_tree = &storage.root.keys[position];
            let (_, outers) = view.outers_at(state, &[key_tree], &storage.definitions, charge)?;
            let binding = shukuzo_core::decode::program::declared::Binding {
                tree: key_tree,
                definitions: &storage.definitions,
                outer: outers.each_ref().map(Option::as_ref),
            };
            let decl = Declaration::bound(&name, &binding, charge).unwrap();
            let domain = Domain::new_charged(&[decl], charge).unwrap();
            let program = Program::declared(&binding, &domain.selection(), charge).unwrap();
            let mut decoder = program.decoder(rows, charge)?;
            for slice in &mut slices {
                let (_, tail) =
                    slice.split_at_checked(hash_len).ok_or(StoreError::InvalidStorageKey(
                        shukuzo_core::storage::StorageError::UnexpectedEnd {
                            part: position,
                            available: slice.len(),
                        },
                    ))?;
                let (next, rest) = decoder.append(tail, charge)?;
                *slice = rest;
                decoder = next;
            }
            let column = decoder.finish(charge)?;
            fields.push(domain.field().as_ref().clone());
            columns.push(Arc::clone(column.value()));
        } else {
            let mut builder = FixedSizeBinaryBuilder::with_capacity(
                rows,
                i32::try_from(hash_len).expect("hash length fits i32"),
            );
            for slice in &mut slices {
                let (head, tail) =
                    slice.split_at_checked(hash_len).ok_or(StoreError::InvalidStorageKey(
                        shukuzo_core::storage::StorageError::UnexpectedEnd {
                            part: position,
                            available: slice.len(),
                        },
                    ))?;
                builder.append_value(head).expect("hash length matches");
                *slice = tail;
            }
            fields.push(Field::new(
                name,
                DataType::FixedSizeBinary(i32::try_from(hash_len).expect("hash length fits i32")),
                false,
            ));
            columns.push(Arc::new(builder.finish()));
        }
    }
    for rest in slices {
        if !rest.is_empty() {
            return Err(StoreError::InvalidStorageKey(
                shukuzo_core::storage::StorageError::UnexpectedBytes { count: rest.len() },
            ));
        }
    }

    fields.push(Field::new("block", DataType::UInt32, false));
    columns.push(Arc::clone(batch.column(1)));
    fields.push(Field::new("hashed", DataType::Boolean, true));
    columns.push(Arc::clone(batch.column(2)));

    let (_, outers) =
        view.outers_at(state, &[&storage.root.value], &storage.definitions, charge)?;
    let binding = shukuzo_core::decode::program::declared::Binding {
        tree: &storage.root.value,
        definitions: &storage.definitions,
        outer: outers.each_ref().map(Option::as_ref),
    };
    let decl = Declaration::bound("value", &binding, charge).unwrap();
    let domain = Domain::new_charged(&[decl], charge).unwrap();
    let program = Program::declared(&binding, &domain.selection(), charge).unwrap();
    let raw_values = batch.column(3).as_binary::<i32>();
    let mut decoder = program.decoder(rows, charge)?;
    for row in 0..rows {
        if raw_values.is_valid(row) {
            let (next, rest) = decoder.append(raw_values.value(row), charge)?;
            if !rest.is_empty() {
                return Err(StoreError::UnexpectedBytes);
            }
            decoder = next;
        } else {
            decoder.append_null(charge)?;
        }
    }
    let decoded = decoder.finish(charge)?;
    fields.push(domain.field().as_ref().clone().with_nullable(true));
    columns.push(Arc::clone(decoded.value()));

    Ok(RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns)?)
}

fn typed_rows(
    store: &Arc<Store>,
    entry: &Entry,
    rows: Vec<shukuzo_store::file::Row>,
) -> Result<Vec<RecordBatch>, StoreError> {
    let mut blocks = BTreeMap::<u32, Vec<shukuzo_store::file::Row>>::new();
    for row in rows {
        blocks.entry(row.block).or_default().push(row);
    }
    let mut output = Vec::new();
    let mut charge = shukuzo_core::memory::Charge::default();
    for (block, rows) in blocks {
        let batch = shukuzo_store::import::batch(
            entry,
            &versions(entry, &rows)?,
            shukuzo_store::import::Keys::Suffix,
            shukuzo_store::import::Empty::Include,
        )?;
        let state = code::state(block).0;
        if *entry == Entry::Extrinsics {
            let view = store.read_view();
            let found =
                view.declarations(code::declared::Kind::Extension, "", "", state, &mut charge)?;
            if let Some((_, Held::Typed { declared: Some((definition, _)), retained: _ })) =
                found.last()
            {
                let body = compile_body(&view, state, definition, &mut charge)?;
                let raw = batch.column(3).as_binary::<i32>();
                let values: Vec<Option<&[u8]>> = (0..batch.num_rows())
                    .map(|row| raw.is_valid(row).then(|| raw.value(row)))
                    .collect();
                let decoded = body.decode(&values, &mut charge)?;
                output.push(RecordBatch::try_new(
                    shukuzo_store::schema::extrinsics(body.field()),
                    vec![
                        Arc::clone(batch.column(0)),
                        Arc::clone(batch.column(1)),
                        Arc::clone(batch.column(2)),
                        decoded,
                    ],
                )?);
                continue;
            }
        } else if let Entry::Main(shukuzo_core::merkle::Key::Prefix(prefix)) = entry
            && let Some(metadata) = declaration(store, block)?
            && let Some((pallet, name)) = storage_name(&metadata.original().1, prefix)
        {
            let view = store.read_view();
            let found = view.declarations(
                code::declared::Kind::Storage,
                &pallet,
                &name,
                state,
                &mut charge,
            )?;
            if let Some((_, Held::Typed { declared: Some((definition, _)), retained: _ })) =
                found.last()
            {
                output.push(decode_declared_storage(
                    &view,
                    state,
                    definition,
                    &batch,
                    &mut charge,
                )?);
                continue;
            }
        }
        output.push(batch);
    }
    if let Some(first) = output.first() {
        let fields = first.schema();
        if output.iter().all(|batch| batch.schema() == fields) {
            return Ok(vec![arrow::compute::concat_batches(&fields, &output)?]);
        }
    }
    Ok(output)
}

#[test]
fn materialized_changes_require_their_parent() {
    let initial = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity),
    )]);
    let mut first = initial.clone();
    let _ = first.insert(b"a".to_vec(), vec![1]);
    let mut second = initial.clone();
    let _ = second.insert(b"b".to_vec(), vec![2]);
    let states = [initial.clone(), first.clone(), second.clone()];
    let (_directory, store, headers, mut authority, _) = history(&states, 100, json!({}));
    let parent = store.state().unwrap();
    advance(&store, &mut authority, &headers[1], &initial, &first);
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(101..=101));
    }
    let finalized = authority.advance(&headers[2..], None).unwrap().unwrap();
    let _import = store.import_lock().write();
    let before = store.head();
    for attempt in 0..2 {
        let main = vec![(b"b".to_vec(), Some(vec![2]))];
        let result =
            Materialized::received(&store.state().unwrap(), headers[2].clone(), main, Vec::new())
                .and_then(|block| {
                    store.commit(block, Compact(0_u32).encode(), finalized.justification())
                });
        assert!(
            matches!(result, Err(ref error) if error.kind() == ErrorKind::Source),
            "attempt={attempt}: {result:?}"
        );
        assert_eq!(store.head(), before);
        let state = store.state().unwrap();
        assert_eq!(state.storage(b"a").unwrap(), Some(vec![1]));
        assert_eq!(state.storage(b"b").unwrap(), None);
    }
    let main = vec![(b"a".to_vec(), None), (b"b".to_vec(), Some(vec![2]))];
    assert_eq!(parent.storage(b"a").unwrap(), None);
    let block =
        Materialized::received(&store.state().unwrap(), headers[2].clone(), main, Vec::new())
            .unwrap();
    store.commit(block, Compact(0_u32).encode(), finalized.justification()).unwrap();
    let state = store.state().unwrap();
    assert_eq!(state.storage(b"a").unwrap(), None);
    assert_eq!(state.storage(b"b").unwrap(), Some(vec![2]));
    assert_eq!(state.merkle().unwrap().root(), headers[2].state_root);
}

#[test]
fn code_selection_pinned() {
    let recorded = recorded_states();
    // reason: the pinned SDK applies an upgrade by writing `:code`, which the next block executes.
    let states = [0, 1, 3, 3, 0].map(|index| recorded.states[index].clone());
    let (_directory, store, headers, mut authority, _document) = recorded_history(&states, 0);
    let mut held = Vec::new();
    for (index, expected) in states.iter().enumerate() {
        if index > 0 {
            advance(&store, &mut authority, &headers[index], &states[index - 1], expected);
        }
        let snapshot = store.state().unwrap();

        let mut selections = Vec::new();
        let backend: sp_state_machine::InMemoryBackend<BlakeTwo256> =
            (expected.clone(), StateVersion::V1).into();
        for context in [CallContext::Offchain, CallContext::Onchain] {
            let selected = snapshot.code(context).unwrap();
            assert_eq!(selected.at(), (headers[index].number, headers[index].hash()));
            assert_eq!(selected.context(), context);
            assert_eq!(selected.substitute(), None);
            let upstream = BackendRuntimeCode::<_, BlakeTwo256>::new(&backend);
            let code = upstream.runtime_code().unwrap();
            let bytes = code.code_fetcher.fetch_runtime_code().unwrap();
            assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&bytes));
            assert_eq!(
                selected.code().version().spec_version,
                if (2..=3).contains(&index) { 143 } else { 101 }
            );
            selections.push(selected);
        }
        held.push(selections);
    }
    for (index, selections) in held.iter().enumerate() {
        let selected = &selections[0];
        assert_eq!(selected.at(), (index as u32, headers[index].hash()));
        assert_eq!(
            selected.code().hash(),
            sp_crypto_hashing::blake2_256(&states[index][well_known_keys::CODE])
        );
    }

    let (mut snapshots, mut snapshot_stores) = (0, 0);
    for name in ["finney", "polkadot"] {
        // reason: `runtimes.json` records the chain's one code substitute by block and hash, whose
        // blob is the protected runtime, so the chain's whole source document is not parsed.
        let recorded: Value =
            serde_json::from_slice(&vectors::protected(format!("chain/{name}/runtimes.json")))
                .unwrap();
        let recorded = recorded
            .as_array()
            .unwrap()
            .iter()
            .find(|runtime| runtime["kind"] == "substitute")
            .unwrap();
        let number = recorded["location"].as_str().unwrap();
        let from: u32 = number.parse().unwrap();
        let hash = recorded["code_hash"].as_str().unwrap();
        let bytes = vectors::protected(format!("runtime/{hash}.blob"));
        assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&bytes)), hash);
        let declarations = json!({ number: format!("0x{}", hex::encode(&bytes)) });
        let substitute = Code::try_new(&bytes, &executor()).unwrap();
        let metadata_version = substitute.metadata().unwrap().original().1.version();
        let version = substitute.version().spec_version;
        let candidate = runtime(version, "different-spec-name");
        let different = runtime(version + 1, "different-spec-name");
        let stored = BTreeMap::from([(well_known_keys::CODE.to_vec(), candidate.clone())]);
        let states = [
            stored.clone(),
            stored.clone(),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), different)]),
            stored,
        ];
        // reason: the substitute executes the block after its own, which writes `:code` in the
        // state version the substitute declares.
        let layout = substitute.version().state_version();
        let headers = shukuzo_test_support::history::headers(
            from - 1,
            H256::zero(),
            states.iter().enumerate().map(|(index, state)| {
                let version = if index == 2 { layout } else { StateVersion::V1 };
                let pairs = state.iter().map(|(key, value)| (key.clone(), value.clone())).collect();
                let body = BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1);
                (BlakeTwo256::trie_root(pairs, version), body)
            }),
        );
        let (_directory, store, headers, mut authority, document) = history_from_headers(
            &states,
            headers,
            declarations,
            |_| Pruning::default(),
            hard_forks,
        );
        let mut expected = [Vec::new(), Vec::new()];
        for (index, state) in states.iter().enumerate() {
            if index > 0 {
                advance(&store, &mut authority, &headers[index], &states[index - 1], state);
            }
            let point = (headers[index].clone(), store.state().unwrap().merkle().unwrap().clone());
            let proven = verify::merkle_values(
                vec![point],
                authority.head().unwrap(),
                crate::budget().charge(0).unwrap(),
            )
            .unwrap();
            let kind = Kind::Storage(Storage::Snapshot(Entry::Main(
                Entry::of(well_known_keys::CODE).into_owned(),
            )));
            let code = &states[index][well_known_keys::CODE];
            let mut payload = vec![2];
            payload.extend((code.len() as u32).to_le_bytes());
            payload.extend(code);
            let row = shukuzo_store::file::Row::try_new(
                well_known_keys::CODE,
                headers[index].number,
                &payload,
                crate::budget().limit(),
            )
            .unwrap();
            let bytes = write_file(
                &store,
                &kind,
                &shukuzo_store::file::Range::Snapshot(headers[index].number),
                &[row],
            );
            snapshots += 1;
            if name == "finney" && index == 0 {
                let closed = closed_file(
                    &document,
                    &headers,
                    &states[..=index],
                    &vec![(StateVersion::V1, Vec::new()); index + 1],
                    index,
                    &kind,
                    headers[index].number,
                );
                snapshot_stores += 1;
                assert_eq!(bytes, closed);
            }
            let _ = written::record(&store, &store, &bytes, &proven)
                .map(|changes| changes.unwrap())
                .unwrap();
            for (which, context) in
                [CallContext::Offchain, CallContext::Onchain].into_iter().enumerate()
            {
                let snapshot = store.state().unwrap();
                let selected = snapshot.code(context).unwrap();
                // reason: a substitute replaces only its declared spec version from its first block.
                let eligible = index > 0 && index != 2;
                let key = well_known_keys::CODE;
                assert_eq!(selected.substitute(), eligible.then_some(from));
                expected[which].push((selected.code().hash(), selected.substitute()));
                assert_eq!(
                    selected.code().hash(),
                    if eligible {
                        substitute.hash()
                    } else {
                        sp_crypto_hashing::blake2_256(&state[key])
                    }
                );
                if eligible {
                    assert_eq!(
                        selected.code().metadata().unwrap().original().1.version(),
                        metadata_version
                    );
                }
            }
        }
        let head = authority.head().unwrap();
        let states = from - 1..=head.header().number;
        for (which, context) in
            [CallContext::Offchain, CallContext::Onchain].into_iter().enumerate()
        {
            let history =
                store.code_history(head, states.clone(), context, Some(&crate::budget())).unwrap();
            let ranges =
                code::prepare(history.sources(), context, &mut history.charge().unwrap()).unwrap();
            assert_eq!(ranges[0].states, from - 1..=from - 1);
            for code::Run { states: range, selection: selected } in ranges {
                let selected = selected.unwrap();
                for number in range {
                    assert_eq!(
                        (selected.code().hash(), selected.substitute()),
                        expected[which][(number - (from - 1)) as usize]
                    );
                }
            }
        }
    }
    assert_eq!(snapshots, 8);
    assert_eq!(snapshot_stores, 1);
}

/// Code this binary cannot prepare is refused, with the store's source kind, by the commit of the
/// block that sets it; a state without code has no code entry.
#[test]
fn code_selection_errors_are_exact() {
    // reason: closing genesis before block 1 types its snapshot with this metadata.
    let valid = metadata_runtime(7, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    for code in [Vec::new(), vec![1, 2, 3]] {
        let states = [
            BTreeMap::from([(well_known_keys::CODE.to_vec(), valid.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]),
        ];
        let (_directory, store, headers, mut authority, _) = history(&states, 0, json!({}));
        let finalized = authority.advance(&headers[1..], None).unwrap().unwrap();
        let refused = attempt(&store, &finalized, &headers[1], &states[0], &states[1], &[]);
        assert!(matches!(refused, Err(ref error) if error.kind() == ErrorKind::Source));
    }
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), valid.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), valid.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), valid)]),
        BTreeMap::new(),
    ];
    let (_directory, store, headers, mut authority, document) = history(&states, 0, json!({}));
    for index in 1..states.len() {
        advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    assert!(matches!(
        store.state().unwrap().code(CallContext::Offchain),
        Err(StoreError::MissingCodeEntry { block: 3 })
    ));
    let directory = shukuzo_test_utils::directory::scratch();
    let empty = written::receiver(directory.path(), &document);
    assert!(matches!(
        empty.state().unwrap().code(CallContext::Offchain),
        Err(StoreError::MissingHead)
    ));
}

/// Code history over a window store keeps its runs across closing, reopening and pruning, with
/// and without a code substitute, and a pruned block has no code source.
#[test]
fn kept_code_history_survives_closing_reopening_and_pruning() {
    let old = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let new = metadata_runtime(2, scale_info::meta_type::<u64>(), v14::StorageHasher::Identity);
    let substitute =
        metadata_runtime(1, scale_info::meta_type::<u16>(), v14::StorageHasher::Identity);
    let mut states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old.clone()),
            (b"pruned row".to_vec(), b"old".to_vec()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old.clone()),
            (well_known_keys::HEAP_PAGES.to_vec(), 8192_u64.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
    ];
    for number in 33_u32..=65 {
        states.push(BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old.clone()),
            (b"pruned row".to_vec(), number.encode()),
        ]));
    }
    for substituted in [false, true] {
        let substitutes = if substituted {
            json!({"29": format!("0x{}", hex::encode(&substitute))})
        } else {
            json!({})
        };
        let (directory, store, headers, mut authority, document) =
            history_window(&states, 28, substitutes, 1);
        assert_eq!(close(&store).unwrap(), Some(28..=28));
        let mut earlier = None;
        for index in 1..4 {
            advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
            if index == 1 {
                earlier = Some(authority.head().unwrap().clone());
            }
        }
        {
            let head = authority.head().unwrap().clone();

            let captured = store
                .code_history(&head, 28..=31, CallContext::Onchain, Some(&crate::budget()))
                .unwrap();
            assert_eq!(close(&store).unwrap(), Some(30..=31));
            let runs = code::prepare(
                captured.sources(),
                captured.context(),
                &mut captured.charge().unwrap(),
            )
            .unwrap();
            assert_eq!(
                runs.iter()
                    .map(|code::Run { states: range, selection: selected }| (
                        range.clone(),
                        selected.as_ref().unwrap().code().version().spec_version
                    ))
                    .collect::<Vec<_>>(),
                if substituted {
                    vec![(28..=28, 1), (29..=29, 1), (30..=30, 2), (31..=31, 1)]
                } else {
                    vec![(28..=29, 1), (30..=30, 2), (31..=31, 1)]
                }
            );
        }
        advance(&store, &mut authority, &headers[4], &states[3], &states[4]);
        {
            let head = authority.head().unwrap().clone();
            for context in [CallContext::Offchain, CallContext::Onchain] {
                let history =
                    store.code_history(&head, 28..=32, context, Some(&crate::budget())).unwrap();
                let actual: Vec<_> = hashes(&history)
                    .into_iter()
                    .flat_map(|(range, selected)| range.map(move |number| (number, selected)))
                    .collect();
                let expected: Vec<_> = states
                    .iter()
                    .take(5)
                    .enumerate()
                    .map(|(index, values)| {
                        (28 + index as u32, Some(BlakeTwo256::hash(&values[well_known_keys::CODE])))
                    })
                    .collect();
                assert_eq!(actual, expected);
                let runs = code::prepare(
                    history.sources(),
                    history.context(),
                    &mut history.charge().unwrap(),
                )
                .unwrap();
                let actual: Vec<_> = runs
                    .iter()
                    .map(|code::Run { states: range, selection: selected }| {
                        let selected = selected.as_ref().unwrap();
                        let point = (*range.start() - 28) as usize;
                        assert_eq!(selected.at(), (*range.start(), headers[point].hash()));
                        assert_eq!(selected.context(), context);
                        let replaced = substituted && point != 0 && point != 2;
                        assert_eq!(selected.substitute(), replaced.then_some(29));
                        let bytes = if replaced {
                            &substitute
                        } else {
                            &states[point][well_known_keys::CODE]
                        };
                        assert_eq!(
                            selected.code().hash(),
                            BlakeTwo256::hash(bytes).to_fixed_bytes()
                        );
                        (range.clone(), selected.code().version().spec_version)
                    })
                    .collect();
                let expected = if substituted {
                    vec![(28..=28, 1), (29..=29, 1), (30..=30, 2), (31..=32, 1)]
                } else {
                    vec![(28..=29, 1), (30..=30, 2), (31..=32, 1)]
                };
                assert_eq!(actual, expected);
                let part =
                    store.code_history(&head, 29..=30, context, Some(&crate::budget())).unwrap();
                let part =
                    code::prepare(part.sources(), part.context(), &mut part.charge().unwrap())
                        .unwrap();
                assert_eq!(
                    part.iter().map(|run| run.states.clone()).collect::<Vec<_>>(),
                    [29..=29, 30..=30]
                );
                let unknown =
                    store.code_history(&head, 0..=30, context, Some(&crate::budget())).unwrap();
                let unknown = code::prepare(
                    unknown.sources(),
                    unknown.context(),
                    &mut unknown.charge().unwrap(),
                )
                .unwrap();
                // reason: the store holds no state before its bootstrap at 28.
                assert_eq!(*unknown[0].states.start(), 28);
                assert_eq!(unknown[0].selection.as_ref().map(|selected| selected.at().0), Some(28));
            }
            let earlier = earlier.unwrap();

            let history = store
                .code_history(&earlier, 28..=29, CallContext::Offchain, Some(&crate::budget()))
                .unwrap();
            assert!(history.sources().all(|(range, _)| *range.end() <= 29));
            assert!(matches!(
                store.code_history(
                    &earlier,
                    28..=30,
                    CallContext::Offchain,
                    Some(&crate::budget())
                ),
                Err(StoreError::MissingHistory { block: 30 })
            ));
            assert!(matches!(
                store.code_history(
                    &head,
                    core::ops::RangeInclusive::new(31, 30),
                    CallContext::Offchain,
                    Some(&crate::budget())
                ),
                Err(StoreError::InvalidRange)
            ));
        }
        drop(store);
        let store = open(directory.path(), &document, None);
        let head = authority.head().unwrap().clone();

        let captured = store
            .code_history(&head, 28..=32, CallContext::Offchain, Some(&crate::budget()))
            .unwrap();
        let file = store.pin(&Kind::Chain(shukuzo_store::file::Chain::Merkle), 29).unwrap().file();
        let bootstrap =
            store.pin(&Kind::Chain(shukuzo_store::file::Chain::Merkle), 28).unwrap().file();
        // The capture's block lease keeps its states until the capture is dropped.
        let _ = store.prune().unwrap();
        assert!(directory.path().join(file.name()).exists());
        assert!(captured.sources().all(|(_, selected)| selected.is_some()));
        drop(captured);
        let other = Entry::Main(Entry::of(b"pruned row").into_owned());
        let snapshot = Kind::Storage(Storage::Snapshot(other.clone()));
        let changes = Kind::Storage(Storage::Changes(other));
        let before = entry_records(&store, &snapshot, &changes);
        assert_eq!(
            before.get(&(changes.clone(), 29)),
            Some(&shukuzo_store::file::Range::Changes(29..=31)),
            "substituted {substituted}",
        );
        assert_eq!(
            before.get(&(snapshot.clone(), 31)),
            Some(&shukuzo_store::file::Range::Snapshot(31)),
            "substituted {substituted}",
        );
        let _ = store.prune().unwrap();
        assert!(
            !directory.path().join(bootstrap.name()).exists(),
            "kept code must not keep its old Merkle inventory"
        );
        let catalogue = store.capture().unwrap();
        let merkle_count = catalogue
            .records()
            .filter(|shukuzo_store::testing::RecordEntry { kind, from: _, record: _ }| {
                **kind == Kind::Chain(shukuzo_store::file::Chain::Merkle)
            })
            .count();
        assert_eq!(merkle_count, 1, "only the pending closing parent's Merkle file stays");
        drop(catalogue);
        let kept = entry_records(&store, &snapshot, &changes);
        assert_eq!(
            kept,
            BTreeMap::from([((snapshot.clone(), 31), shukuzo_store::file::Range::Snapshot(31))]),
            "substituted {substituted}",
        );
        assert!(matches!(
            store.changes(&snapshot, 31),
            Err(StoreError::MissingHistory { block: 31 })
        ));
        assert!(matches!(
            store.changes(&changes, 29),
            Err(StoreError::MissingHistory { block: 29 })
        ));
        let kept_head = store.finalized(None).unwrap().unwrap();
        let entry = Entry::Main(Entry::of(b"pruned row").into_owned());
        let request = shukuzo_store::import::Requested {
            entries: BTreeSet::from([entry.clone()]),
            blocks: 32..=32,
        };
        let history = store.history(&kept_head, &[request], None).unwrap();
        let _ = history.scan(&Kind::Storage(Storage::Changes(entry.clone())), 32..=32).unwrap();
        assert!(matches!(
            history.scan(&Kind::Storage(Storage::Changes(entry.clone())), 31..=31),
            Err(StoreError::MissingHistory { block: 31 })
        ));
        let availability = store.availability(32..=32, store.head().unwrap().0).unwrap();
        let names = &availability.as_slice()[0].available;
        assert!(names.contains(&entry), "substituted {substituted}");
        assert!(
            names.contains(&Entry::Main(Entry::of(well_known_keys::CODE).into_owned())),
            "substituted {substituted}"
        );
        assert_eq!(store.value(&headers[4].hash(), b"pruned row").unwrap(), None);
        let proof = shukuzo_store::proof::produce::point(
            &store,
            32,
            None,
            &BTreeSet::from([b"pruned row".to_vec()]),
            None,
        )
        .unwrap();
        assert!(proof.verify(store.chain(), &crate::budget()).unwrap().is_left());
        drop(history);
        let parent = store.replay_parent(&headers[4]).unwrap().unwrap();
        assert_eq!(sp_state_machine::Backend::storage(&parent, b"pruned row").unwrap(), None);
        drop(parent);
        // reason: the whole raw file still proves the pending closing parent at the previous range end.
        assert!(directory.path().join(file.name()).exists());
        assert_eq!(
            store.pin(&Kind::Chain(shukuzo_store::file::Chain::Merkle), 29).unwrap().file(),
            file,
        );
        drop(store);
        let store = open(directory.path(), &document, None);
        let pruned_head =
            store.finalized(Some(&sp_runtime::generic::BlockId::Number(29))).unwrap().unwrap();
        let kept_head = store.finalized(None).unwrap().unwrap();
        for call in [CallContext::Offchain, CallContext::Onchain] {
            let block = match call {
                CallContext::Offchain => kept_head.header().number,
                CallContext::Onchain => kept_head.header().number - 1,
            };
            let selected = store.code_at(&kept_head, call).unwrap();
            assert_eq!(selected.at(), (block, headers[(block - 28) as usize].hash()));
            assert_eq!(
                selected.code().hash(),
                BlakeTwo256::hash(if substituted { &substitute } else { &old }).to_fixed_bytes()
            );
        }
        assert!(
            store.code_at(&pruned_head, CallContext::Onchain).is_err(),
            "the obsolete block has no code source"
        );
        let error = match sc_client_api::backend::Backend::state_at(
            &*store,
            pruned_head.hash(),
            sc_client_api::backend::TrieCacheContext::Untrusted,
        ) {
            Ok(_) => panic!("pruned state is unavailable"),
            Err(error) => error,
        };
        assert_eq!(
            error.to_string(),
            format!("UnknownBlock: State already discarded for {:?}", pruned_head.hash()),
        );
        assert_eq!(sp_blockchain::Backend::body(&*store, pruned_head.hash()).unwrap(), None,);
        let range = kept_head.header().number - 1..=kept_head.header().number;
        for call in [CallContext::Offchain, CallContext::Onchain] {
            let kept =
                store.code_history(&head, range.clone(), call, Some(&crate::budget())).unwrap();
            assert_eq!(hashes(&kept), [(range.clone(), Some(BlakeTwo256::hash(&old)))]);
            let kept =
                code::prepare(kept.sources(), kept.context(), &mut kept.charge().unwrap()).unwrap();
            assert!(kept.iter().all(|run| run.selection.is_some()));
        }
        for index in 5..states.len() {
            // reason: advancing block 64 would close the completed range before its import.
            if headers[index].number == 64 {
                assert_eq!(close(&store).unwrap(), Some(32..=63));
            }
            advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
        }
        assert_eq!(close(&store).unwrap(), None);
        let replacement = (snapshot.clone(), 63);
        let recorded = entry_records(&store, &snapshot, &changes);
        assert_eq!(recorded.get(&replacement), Some(&shukuzo_store::file::Range::Snapshot(63)));
        assert_eq!(store.prune().unwrap(), Some(65));
        let replaced = entry_records(&store, &snapshot, &changes);
        assert_eq!(replaced.get(&replacement), recorded.get(&replacement));
        assert!(!replaced.contains_key(&(snapshot, 31)), "the parent snapshot retires");
        assert!(!replaced.contains_key(&(changes, 29)), "the covered deletion stays retired");
    }
}

/// A spec adding a substitute for the head's code from two blocks past the head opens: the
/// declarations gain its step at once, the blocks from its start run it once reached and their
/// values read in its types, and from then on a spec moving it is refused.
#[test]
fn a_substitute_added_past_the_head_is_read_once_reached() {
    let stored = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let substitute =
        metadata_runtime(1, scale_info::meta_type::<u64>(), v14::StorageHasher::Identity);
    let hashes = [&stored, &substitute].map(|code| sp_crypto_hashing::blake2_256(code));
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let wide = u64::from(u32::MAX) + 1;
    // reason: block 4 runs the stored code and writes its u32; block 5 runs the substitute that
    // state 4 selects and writes its u64. The states reach the end of the first file range.
    let states = (0..BLOCKS_PER_FILE)
        .map(|block| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), stored.clone()),
                (
                    key.to_vec(),
                    match block {
                        0..=3 => 7_u32.encode(),
                        4 => 8_u32.encode(),
                        _ => wide.encode(),
                    },
                ),
            ])
        })
        .collect::<Vec<_>>();
    let (directory, store, headers, mut authority, document) = history(&states, 0, json!({}));
    for index in 1..=2 {
        advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    drop(store);
    let mut spec: Value = serde_json::from_slice(&document).unwrap();
    spec["codeSubstitutes"] = json!({"4": format!("0x{}", hex::encode(&substitute))});
    let store = crate::open_input(directory.path(), &spec).unwrap();
    let declarations = store
        .read_view()
        .declarations(
            code::declared::Kind::Storage,
            "Example",
            "Encoded",
            4,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
        .into_iter()
        .map(|(state, held)| match held {
            Held::Typed { declared: Some((_, code)), retained: _ } => (state, code),
            Held::Typed { declared: None, retained: _ } | Held::Unread(_) | Held::Untyped(_) => {
                panic!("state {state} declares no type: {held:?}")
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(declarations, vec![(0, hashes[0]), (4, hashes[1])]);
    for index in 3..states.len() {
        advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    {
        let head = authority.head().unwrap().clone();
        let captured = store
            .code_history(&head, 2..=5, CallContext::Offchain, Some(&crate::budget()))
            .unwrap();
        let runs =
            code::prepare(captured.sources(), captured.context(), &mut captured.charge().unwrap())
                .unwrap();
        assert_eq!(
            runs.iter()
                .map(|code::Run { states, selection }| {
                    let selected = selection.as_ref().unwrap();
                    (states.clone(), selected.code().hash(), selected.substitute())
                })
                .collect::<Vec<_>>(),
            vec![(2..=3, hashes[0], None), (4..=5, hashes[1], Some(4))]
        );
    }
    settle(&store).unwrap();
    {
        let changes = store
            .changes(&Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))), 1)
            .unwrap();
        let mut values = Vec::new();
        for batch in typed_batches(&store, &changes).unwrap() {
            let value = batch.column_by_name("value").unwrap();
            let widened = arrow::compute::cast(value, &DataType::UInt64).unwrap();
            values.push((
                value.data_type().clone(),
                widened.as_primitive::<arrow::datatypes::UInt64Type>().value(0),
            ));
        }
        assert_eq!(values, [(DataType::UInt32, 8), (DataType::UInt64, wide)]);
    }
    drop(store);
    spec["codeSubstitutes"] = json!({"5": format!("0x{}", hex::encode(&substitute))});
    assert_matches!(
        crate::open_input(directory.path(), &spec),
        Err(StoreError::ChainSpecMismatch {
            input: shukuzo_store::ChainInput::CodeSubstitute { spec_version: 1, from: 4 },
            used: 31
        })
    );
}

fn entry_records(
    store: &Store,
    snapshot: &Kind,
    changes: &Kind,
) -> BTreeMap<(Kind, u32), shukuzo_store::file::Range> {
    let capture = store.capture().unwrap();
    capture
        .records()
        .filter(|record| record.kind == snapshot || record.kind == changes)
        .map(|record| ((record.kind.clone(), record.from), record.record.range.clone()))
        .collect()
}

#[test]
fn kept_code_matches_imported_head() {
    let old = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let new = metadata_runtime(2, scale_info::meta_type::<u64>(), v14::StorageHasher::Identity);
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old),
            (well_known_keys::HEAP_PAGES.to_vec(), 8192_u64.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new)]),
    ];
    // reason: history begins after the bootstrap block, so 29 bootstraps the state 30 keeps.
    let all: Vec<_> = core::iter::once(states[0].clone()).chain(states.iter().cloned()).collect();
    let (directory, store, all_headers, mut authority, document) = history(&all, 29, json!({}));
    let bootstrap = authority.head().unwrap().clone();
    assert!(matches!(
        store.code_at(&bootstrap, CallContext::Onchain),
        Err(StoreError::MissingCode { block: 28 })
    ));
    let headers = &all_headers[1..];
    advance(&store, &mut authority, &headers[0], &all[0], &states[0]);
    let first = authority.head().unwrap().clone();
    let kept = store.code_at(&first, CallContext::Offchain).unwrap();
    assert_eq!(kept.at(), (30, headers[0].hash()));
    assert_eq!(kept.code().version().spec_version, 1);
    // reason: the first history point executes the bootstrap state's `:code`.
    let executing = store.code_at(&first, CallContext::Onchain).unwrap();
    assert_eq!(executing.at(), (29, all_headers[0].hash()));
    assert_eq!(executing.code().hash(), kept.code().hash());
    let mut imported = Vec::new();
    let mut future = store.authority_set();
    for header in &headers[1..] {
        let _ = future.advance(core::slice::from_ref(header), None).unwrap().unwrap();
    }
    let future = future.head().unwrap().clone();
    // reason: a state above the committed head is not kept, so availability refuses its code.
    let refused = store.code_at(&future, CallContext::Offchain).err().unwrap();
    assert!(matches!(refused, StoreError::MissingCode { block: 33 }), "{refused:?}");
    assert_eq!(close(&store).unwrap(), Some(30..=30));
    for index in 1..states.len() {
        advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
        imported.push(authority.head().unwrap().clone());
        if index == 1 {
            assert_eq!(close(&store).unwrap(), Some(31..=31));
            let _ = store.pin(&Kind::Chain(shukuzo_store::file::Chain::Block), 29).unwrap();
        }
        for (point, head) in core::iter::once(&first).chain(&imported).enumerate() {
            for context in [CallContext::Offchain, CallContext::Onchain] {
                // reason: onchain is the code that executed the head, read at its parent state;
                // the bootstrap state is the first history point's parent.
                let source = match context {
                    CallContext::Offchain => point + 1,
                    CallContext::Onchain => point,
                };
                let at = (all_headers[source].number, all_headers[source].hash());
                let selected = store.code_at(head, context).unwrap();
                assert_eq!(selected.at(), at);
                assert_eq!(selected.context(), context);
                assert_eq!(selected.code().version().spec_version, if source >= 3 { 2 } else { 1 });
                let expected =
                    Code::try_new(&all[source][well_known_keys::CODE], &executor()).unwrap();
                assert_eq!(selected.code().hash(), expected.hash());
                let (chosen, wanted) =
                    (selected.code().metadata().unwrap(), expected.metadata().unwrap());
                assert_eq!(
                    (chosen.original(), chosen.identity()),
                    (wanted.original(), wanted.identity())
                );
            }
        }
    }
    assert_eq!(store.head(), Some((33, headers[3].hash())));
    assert_eq!(kept.at(), (30, headers[0].hash()));
    assert_eq!(kept.code().version().spec_version, 1);

    let pin = store.pin(&Kind::Chain(shukuzo_store::file::Chain::Block), 29).unwrap();
    let replaced = pin.file();
    let path = directory.path().join(replaced.name());
    drop(pin);
    drop(store);
    let copies = shukuzo_test_utils::directory::scratch();
    let copied = copies.path().join("store");
    shukuzo_test_utils::directory::copy(directory.path(), &copied);
    // reason: the open reads the drained header from the replaced file; without a cache the reads
    // below find the replacement instead of the pages the open kept.
    let store = open_over(directory.path(), &document, None, &executor(), 0).unwrap();
    let mut changed = headers[1].clone();
    changed.extrinsics_root = H256::repeat_byte(9);
    let rows = [all_headers[0].clone(), headers[0].clone(), changed]
        .into_iter()
        .map(|header| {
            let encoded = header.encode();
            let mut payload = (encoded.len() as u32).to_le_bytes().to_vec();
            payload.extend(encoded);
            payload.push(0);
            shukuzo_store::file::Row::try_new(
                &header.number.to_be_bytes(),
                header.number,
                &payload,
                usize::MAX,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let replace = |path: &Path| {
        let _ = shukuzo_store::file::write_test(
            &mut std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(path)
                .unwrap(),
            shukuzo_test_utils::directory::scratch().path(),
            store.chain(),
            &Kind::Chain(shukuzo_store::file::Chain::Block),
            &shukuzo_store::file::Range::Changes(29..=31),
            &rows,
            crate::budget().limit(),
        )
        .unwrap();
    };
    replace(&path);
    // reason: the same replacement before the store opens is refused at admission, which
    // leaves the copy as it found it.
    replace(&copied.join(replaced.name()));
    let before = crate::store_image(&copied);
    assert_matches!(
        Store::admit_directory(&copied, 64 << 20),
        Err(StoreError::MalformedFile { file }) if file == replaced
    );
    assert!(crate::store_image(&copied) == before, "admission changed the copy");
    assert_eq!(imported[0].header(), &headers[1]);
    assert_matches!(
        store.code_at(&imported[0], CallContext::Offchain),
        Err(ref error) if error.kind() == ErrorKind::Damaged
    );
    assert_matches!(
        store.code_history(&imported[0], 30..=31, CallContext::Offchain, Some(&crate::budget())),
        Err(ref error) if error.kind() == ErrorKind::Damaged
    );
    assert_eq!(
        store.code_at(&imported[1], CallContext::Offchain).unwrap().at(),
        (32, headers[2].hash())
    );
}

type BlockRow = (&'static [u8], Option<bool>, Option<&'static [u8]>, u32);
const BLOCK_ROWS: redb::TableDefinition<'_, (u32, [u8; 32]), BlockRow> =
    redb::TableDefinition::new("blocks");
const BODY_ROWS: redb::TableDefinition<'_, (u32, [u8; 32]), &[u8]> =
    redb::TableDefinition::new("bodies");

/// Under `--keep-blocks`, as `sc-client-db`'s block pruning discards bodies below its window,
/// pruning removes the bodies of the gap blocks below the window once their block file holds their
/// headers, and keeps the headers.
#[test]
fn gap_bodies_below_the_window_are_pruned() {
    let code = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]); 6];
    let (_directory, _source, headers, _authority, document) = history(&states, 28, json!({}));
    let directory = shukuzo_test_utils::directory::scratch();
    let pruning = Pruning {
        states: Some(core::num::NonZeroU32::new(2).unwrap()),
        blocks: Some(core::num::NonZeroU32::new(2).unwrap()),
    };
    let receiver = open(directory.path(), &document, Some(pruning.clone()));
    gap::warp(&receiver, &headers[..3], &states[2], StateVersion::V1, &vec![Vec::new(); 3]);
    let mut authority = receiver.authority_set();
    advance_through(&receiver, &mut authority, &headers[2..], &states[2..]);
    let body = |number: u32| {
        sp_blockchain::Backend::body(&*receiver, headers[(number - 28) as usize].hash()).unwrap()
    };
    // reason: a body below the window is not served whether or not its row is still held,
    // so the test reads the window's own body and the headers below it.
    let _ = receiver.prune().unwrap();
    // reason: the block file of the first hard fork's range holds 28 through 31; 32 is in
    // the window.
    for number in 29..=31 {
        assert_eq!(body(number), None, "{number}");
        assert!(
            sp_blockchain::HeaderBackend::header(
                &*receiver,
                headers[(number - 28) as usize].hash()
            )
            .unwrap()
            .is_some()
        );
    }
    assert_eq!(body(32), Some(Vec::new()));

    let header = &headers[2];
    let encoded = header.encode();
    assert!(header.number < receiver.window().start);
    assert!(receiver.settled_from().unwrap().unwrap() <= header.number);
    let closed_header = |store: &Arc<Store>| {
        let kind = Kind::Chain(shukuzo_store::file::Chain::Block);
        let captured = store.capture().unwrap();
        let from = captured
            .records()
            .find(|shukuzo_store::testing::RecordEntry { kind: stored, from: _, record }| {
                **stored == kind
                    && matches!(&record.range, shukuzo_store::file::Range::Changes(blocks)
                        if blocks.contains(&header.number))
            })
            .unwrap()
            .from;
        let pin = store.pin(&kind, from).unwrap();
        let mut reader = pin.reader().unwrap();
        let shukuzo_store::file::ReadFile { kind: stored, range, rows, charge: _charge } =
            shukuzo_store::file::read_selected_test(
                &mut reader,
                store.chain(),
                &crate::budget(),
                (&kind, from),
            )
            .unwrap();
        assert_eq!(stored, kind);
        assert!(matches!(range, shukuzo_store::file::Range::Changes(blocks)
            if blocks.contains(&header.number)));
        let row = rows.iter().find(|row| row.block == header.number).unwrap();
        assert_eq!(row.key(), &header.number.to_be_bytes());
        let payload = row.payload();
        let length = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
        payload[4..4 + length].to_vec()
    };
    assert_eq!(closed_header(&receiver), encoded);
    drop(receiver);
    let key = (header.number, header.hash().0);
    {
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        assert!(
            write
                .open_table(BLOCK_ROWS)
                .unwrap()
                .insert(key, (encoded.as_slice(), Some(false), None, 0))
                .unwrap()
                .is_none()
        );
        assert!(
            write.open_table(BODY_ROWS).unwrap().insert(key, [0_u8].as_slice()).unwrap().is_none()
        );
        write.commit().unwrap();
    }
    let held = || {
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let read = db.begin_read().unwrap();
        let header = read
            .open_table(BLOCK_ROWS)
            .unwrap()
            .get(key)
            .unwrap()
            .map(|row| row.value().0.to_vec());
        let body =
            read.open_table(BODY_ROWS).unwrap().get(key).unwrap().map(|row| row.value().to_vec());
        (header, body)
    };
    assert_eq!(held(), (Some(encoded.clone()), Some(vec![0])));
    let receiver = open(directory.path(), &document, Some(pruning.clone()));
    drop(receiver);
    assert_eq!(held(), (Some(encoded.clone()), Some(vec![0])));
    let receiver = open(directory.path(), &document, Some(pruning));
    assert_eq!(receiver.prune().unwrap(), Some(32));
    assert_eq!(closed_header(&receiver), encoded);
    assert_eq!(sp_blockchain::Backend::body(&*receiver, header.hash()).unwrap(), None);
    drop(receiver);
    assert_eq!(held(), (None, None));
}

#[test]
fn schema_range_partitions_by_entry() {
    let old = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let new =
        metadata_runtime(2, scale_info::meta_type::<Compact<u32>>(), v14::StorageHasher::Identity);
    let last = metadata_runtime(
        3,
        scale_info::meta_type::<Compact<u32>>(),
        v14::StorageHasher::Twox64Concat,
    );
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), old),
            (well_known_keys::HEAP_PAGES.to_vec(), 8192_u64.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), new),
            (well_known_keys::HEAP_PAGES.to_vec(), 8192_u64.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), last)]),
    ];
    // reason: the store closes its file range, so code history reads its closed files.
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&states, first, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    settle(&store).unwrap();
    let runs = store
        .read_view()
        .runtime_runs(&(first + 1..=first + 5), &mut shukuzo_core::memory::Charge::default())
        .unwrap();
    let identities: BTreeSet<_> =
        runs.iter().map(|run| run.resolution.as_ref().unwrap().identity).collect();
    assert_eq!(identities.len(), 3);
    // Whether each block's declaration equals the next block's.
    let compatible = |name| {
        let rows = store
            .read_view()
            .declarations(
                code::declared::Kind::Storage,
                "Example",
                name,
                first + 4,
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let blocks: Vec<(u32, Arc<code::declared::Definition>)> = (first + 1..=first + 5)
            .map(|block| {
                let state = code::state(block).0;
                let (_, held) = rows.iter().rev().find(|(at, _)| *at <= state).unwrap();
                let Held::Typed { declared: Some((definition, _)), retained: _ } = held else {
                    panic!("expected typed storage run")
                };
                (block, Arc::clone(definition))
            })
            .collect();
        blocks.windows(2).map(|pair| pair[0].1 == pair[1].1).collect::<Vec<_>>()
    };
    assert_eq!(compatible("Stable"), [true; 4]);
    // reason: execution at block n uses the code stored at its parent, so its
    // changes are the state's shifted by one block.
    assert_eq!(compatible("Encoded"), [true, false, true, true]);
    assert_eq!(compatible("Hashed"), [true, true, true, false]);
}

#[test]
fn typed_file_rejects_invalid_rows() {
    let code =
        metadata_runtime(1, scale_info::meta_type::<Compact<u32>>(), v14::StorageHasher::Identity);
    let metadata = Code::try_new(&code, &executor()).unwrap().metadata().unwrap();
    let metadata = hex::encode(sp_crypto_hashing::blake2_256(&metadata.original().encode()));
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    for last in [Compact(7_u32).encode(), vec![5, 0], vec![28, 0]] {
        let states = [
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.to_vec(), Compact(5_u32).encode()),
            ]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.to_vec(), last.clone()),
            ]),
        ];
        let first = first_before_file_end(states.len());
        let states = through_file_range(&states, first);
        let (_directory, store, headers, mut authority, _document) =
            history(&states, first, json!({}));
        advance_through(&store, &mut authority, &headers, &states);
        let canonical = last == Compact(7_u32).encode();
        settle(&store).unwrap();
        let changes = store
            .changes(
                &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
                first + 1,
            )
            .unwrap();
        let result = typed_batches(&store, &changes);
        if !canonical {
            let error = result.err().unwrap();
            if last == [5, 0] {
                assert!(error.kind() == ErrorKind::Source, "{error:?}");
            } else {
                assert!(matches!(error, StoreError::UnexpectedBytes), "{error:?}");
            }
            continue;
        }
        let batches = result.unwrap();
        assert_eq!(
            hex::encode(declaration(&store, first + 1).unwrap().unwrap().identity()),
            metadata
        );
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let batch = &batches[0];
        assert!(batch.column_by_name("suffix").is_none());
        let value =
            batch.column_by_name("value").unwrap().as_primitive::<arrow::datatypes::UInt32Type>();
        assert_eq!(value.values().as_ref(), &[5, 7]);
    }
}

#[test]
fn typed_values_preserve_presence() {
    let code =
        metadata_runtime(1, scale_info::meta_type::<Option<u32>>(), v14::StorageHasher::Identity);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let mut states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())])];
    for value in [Some(None), None, Some(Some(9_u32)), Some(None)] {
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
        if let Some(value) = value {
            let _ = state.insert(key.to_vec(), value.encode());
        }
        states.push(state);
    }
    // A store bootstrapped at block 4 types its first history point's snapshot, at 5.
    let (_later_directory, later, later_headers, mut later_authority, _) =
        history(&[states[4].clone(), states[4].clone()], 4, json!({}));
    advance(&later, &mut later_authority, &later_headers[1], &states[4], &states[4]);
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&states, first, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    for (store, kind, from, expected, presence) in [
        (
            &store,
            Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
            first + 1,
            vec![None, None, Some(9), None],
            vec![Some(false), None, Some(false), Some(false)],
        ),
        (
            &later,
            Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(&key).into_owned()))),
            5,
            vec![None],
            vec![Some(false)],
        ),
    ] {
        settle(store).unwrap();
        let changes = store.changes(&kind, from).unwrap();
        let batches = typed_batches(store, &changes).unwrap();
        let mut values = Vec::new();
        let mut hashed = Vec::new();
        for batch in batches {
            values.extend(
                batch
                    .column_by_name("value")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::UInt32Type>()
                    .iter(),
            );
            hashed.extend(batch.column_by_name("hashed").unwrap().as_boolean().iter());
        }
        assert_eq!(values, expected);
        assert_eq!(hashed, presence);
    }
}

#[derive(scale_info::TypeInfo)]
enum Tree {
    Leaf(u32),
    Branch(Vec<Self>),
}

impl Encode for Tree {
    fn encode_to<O: Output + ?Sized>(&self, dest: &mut O) {
        match self {
            Self::Leaf(value) => {
                dest.push_byte(0);
                value.encode_to(dest);
            }
            Self::Branch(children) => {
                dest.push_byte(1);
                children.encode_to(dest);
            }
        }
    }
}

type AtDepthLimit = Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<u32>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>;
type BeyondDepthLimit = Vec<AtDepthLimit>;

#[test]
fn typed_files_keep_recursive_values_opaque() {
    let code = metadata_runtime(1, scale_info::meta_type::<Tree>(), v14::StorageHasher::Identity);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let values = [
        Tree::Branch(vec![Tree::Leaf(7), Tree::Branch(vec![Tree::Leaf(11)])]).encode(),
        Tree::Branch(vec![Tree::Leaf(13)]).encode(),
    ];
    let mut states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())])];
    states.extend(values.iter().map(|value| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key.to_vec(), value.clone()),
        ])
    }));
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&states, first, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    settle(&store).unwrap();
    let changes = store
        .changes(
            &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
            first + 1,
        )
        .unwrap();
    let batches = typed_batches(&store, &changes).unwrap();
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 2);
    let encoded = batch.column_by_name("value").unwrap().as_binary::<i32>();
    for (index, original) in values.iter().enumerate() {
        assert_eq!(encoded.value(index), original.as_slice());
    }
    let code =
        metadata_runtime(1, scale_info::meta_type::<AtDepthLimit>(), v14::StorageHasher::Identity);
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (key.to_vec(), vec![0])]),
    ];
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&states, first, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    settle(&store).unwrap();
    let changes = store
        .changes(
            &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
            first + 1,
        )
        .unwrap();
    assert_eq!(
        typed_batches(&store, &changes).unwrap().iter().map(RecordBatch::num_rows).sum::<usize>(),
        1
    );

    let code = metadata_runtime(
        1,
        scale_info::meta_type::<BeyondDepthLimit>(),
        v14::StorageHasher::Identity,
    );
    let states = after_bootstrap(&[
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (key.to_vec(), vec![0])]),
    ]);
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&states, first, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    settle(&store).unwrap();
    let changes = store
        .changes(
            &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
            first + 1,
        )
        .unwrap();
    assert_eq!(
        typed_batches(&store, &changes).unwrap().iter().map(RecordBatch::num_rows).sum::<usize>(),
        1
    );
}
#[test]
fn typed_keys_preserve_native_sdk_order() {
    for hasher in [
        v14::StorageHasher::Identity,
        v14::StorageHasher::Twox64Concat,
        v14::StorageHasher::Blake2_128Concat,
        v14::StorageHasher::Blake2_256,
    ] {
        let code = metadata_runtime(1, scale_info::meta_type::<u32>(), hasher.clone());
        let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Hashed");
        let mut after = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
        let physical = |key: u32| {
            let bytes = key.encode();
            let suffix = {
                #[expect(
                    clippy::wildcard_enum_match_arm,
                    reason = "this match consumes an upstream enum"
                )]
                match hasher {
                    v14::StorageHasher::Identity => bytes,
                    v14::StorageHasher::Twox64Concat => {
                        [sp_crypto_hashing::twox_64(&bytes).as_slice(), &bytes].concat()
                    }
                    v14::StorageHasher::Blake2_128Concat => {
                        [sp_crypto_hashing::blake2_128(&bytes).as_slice(), &bytes].concat()
                    }
                    v14::StorageHasher::Blake2_256 => {
                        sp_crypto_hashing::blake2_256(&bytes).to_vec()
                    }
                    _ => unreachable!(),
                }
            };
            [prefix.as_slice(), &suffix].concat()
        };
        for key in [1_u32, 256] {
            let _ = after.insert(physical(key), u64::from(key).encode());
        }
        let mut invalid = after.keys().find(|key| key.starts_with(&prefix)).unwrap().clone();
        invalid.push(0);
        let mut malformed = after.clone();
        let _ = malformed.insert(invalid.clone(), 9_u64.encode());
        let first = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
        let states = [first.clone(), after.clone()];
        let first_block = first_before_file_end(states.len());
        let states = through_file_range(&states, first_block);
        let (_directory, store, headers, mut authority, _document) =
            history(&states, first_block, json!({}));
        advance_through(&store, &mut authority, &headers, &states);
        settle(&store).unwrap();
        let changes = store
            .changes(
                &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned()))),
                first_block + 1,
            )
            .unwrap();
        let native = native_rows(&changes).unwrap();
        let expected = after.keys().filter(|key| key.starts_with(&prefix)).collect::<Vec<_>>();
        assert!(
            native
                .iter()
                .map(shukuzo_store::file::Row::key)
                .eq(expected.iter().map(|key| key.as_slice()))
        );
        let batches = typed_batches(&store, &changes).unwrap();
        let mut typed = Vec::new();
        for batch in batches {
            let column = batch.column_by_name("key_0").unwrap();
            if matches!(hasher, v14::StorageHasher::Blake2_256) {
                let keys = column.as_fixed_size_binary();
                typed
                    .extend((0..keys.len()).map(|at| [prefix.as_slice(), keys.value(at)].concat()));
            } else {
                let keys = column.as_primitive::<arrow::datatypes::UInt32Type>();
                typed.extend(keys.values().iter().copied().map(physical));
            }
        }
        assert_eq!(typed.iter().collect::<Vec<_>>(), expected);
        let states = [first, after, malformed];
        let first_block = first_before_file_end(states.len());
        let states = through_file_range(&states, first_block);
        let (_directory, store, headers, mut authority, _document) =
            history(&states, first_block, json!({}));
        advance_through(&store, &mut authority, &headers, &states);
        settle(&store).unwrap();
        let changes = store
            .changes(
                &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned()))),
                first_block + 1,
            )
            .unwrap();
        assert!(matches!(
            typed_batches(&store, &changes),
            Err(StoreError::InvalidStorageKey(
                shukuzo_core::storage::StorageError::UnexpectedBytes { count: 1 }
            ))
        ));
    }
    let code = storage_runtime(
        1,
        scale_info::meta_type::<u32>(),
        scale_info::meta_type::<(u32, u32)>(),
        vec![v14::StorageHasher::Identity],
        scale_info::meta_type::<u32>(),
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Hashed");
    let mut after = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
    for key in [(1_u32, 300_u32), (256, 1)] {
        let _ = after.insert([prefix.as_slice(), &key.encode()].concat(), 7_u64.encode());
    }
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]), after];
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&states, first, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    settle(&store).unwrap();
    let changes = store
        .changes(
            &Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned()))),
            first + 1,
        )
        .unwrap();
    let native = native_rows(&changes).unwrap();
    let mut typed = Vec::new();
    for batch in typed_batches(&store, &changes).unwrap() {
        let keys = batch.column_by_name("key_0").unwrap().as_struct();
        let first = keys.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
        let second = keys.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        typed.extend((0..keys.len()).map(|at| (first.value(at), second.value(at))));
    }
    assert_eq!(typed, [(256, 1), (1, 300)]);
    assert!(
        native.iter().map(shukuzo_store::file::Row::key).eq(typed.iter().map(|key| [
            prefix.as_slice(),
            &key.encode()
        ]
        .concat()))
    );
}

/// Native keys keep their SDK bytes; typed columns reconstruct every reversible and non-reversible hasher.
#[test]
fn native_and_typed_keys_reconstruct_all_sdk_hashers() {
    let hashers = [
        v14::StorageHasher::Identity,
        v14::StorageHasher::Twox64Concat,
        v14::StorageHasher::Blake2_128Concat,
        v14::StorageHasher::Blake2_128,
        v14::StorageHasher::Blake2_256,
        v14::StorageHasher::Twox128,
        v14::StorageHasher::Twox256,
    ];
    let hash = |hasher: &v14::StorageHasher, bytes: &[u8]| match hasher {
        v14::StorageHasher::Identity => Vec::new(),
        v14::StorageHasher::Twox64Concat => sp_crypto_hashing::twox_64(bytes).to_vec(),
        v14::StorageHasher::Blake2_128Concat | v14::StorageHasher::Blake2_128 => {
            sp_crypto_hashing::blake2_128(bytes).to_vec()
        }
        v14::StorageHasher::Blake2_256 => sp_crypto_hashing::blake2_256(bytes).to_vec(),
        v14::StorageHasher::Twox128 => sp_crypto_hashing::twox_128(bytes).to_vec(),
        v14::StorageHasher::Twox256 => sp_crypto_hashing::twox_256(bytes).to_vec(),
    };
    let reversible = |hasher: &v14::StorageHasher| {
        matches!(
            hasher,
            v14::StorageHasher::Identity
                | v14::StorageHasher::Twox64Concat
                | v14::StorageHasher::Blake2_128Concat
        )
    };
    let code = storage_runtime(
        1,
        scale_info::meta_type::<u32>(),
        scale_info::meta_type::<(u32, u32, u32, u32, u32, u32, u32)>(),
        hashers.to_vec(),
        scale_info::meta_type::<u32>(),
    );
    let typed = frame_decode::storage::encode_storage_key_prefix("Physical", "Hashed");
    let raw = frame_decode::storage::encode_storage_key_prefix("Undeclared", "Raw");
    let key = |first: u32| {
        let mut key = typed.to_vec();
        for (hasher, part) in hashers.iter().zip(first..) {
            key.extend(hash(hasher, &part.encode()));
            if reversible(hasher) {
                key.extend(part.encode());
            }
        }
        key
    };
    let before = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code),
        (key(1), 7_u64.encode()),
        (key(50), 7_u64.encode()),
        ([raw.as_slice(), &[1, 2, 3]].concat(), vec![1]),
    ]);
    let mut after = before.clone();
    let _ = after.insert(key(1), 8_u64.encode());
    let _ = after.insert(key(100), 9_u64.encode());
    let _ = after.insert([raw.as_slice(), &[4]].concat(), vec![2]);
    let states = [before, after];
    // A store bootstrapped with `after` at block 1 types it as its first history point's
    // snapshot, at 2.
    let (_later_directory, later, later_headers, mut later_authority, _) =
        history(&[states[1].clone(), states[1].clone()], 1, json!({}));
    advance(&later, &mut later_authority, &later_headers[1], &states[1], &states[1]);
    let first = first_before_file_end(states.len());
    let padded = through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _document) = history(&padded, first, json!({}));
    advance_through(&store, &mut authority, &headers, &padded);
    for kind in [
        Storage::Changes(Entry::Main(Entry::of(&raw).into_owned())),
        Storage::Snapshot(Entry::Main(Entry::of(&raw).into_owned())),
        Storage::Changes(Entry::Main(Entry::of(&typed).into_owned())),
        Storage::Snapshot(Entry::Main(Entry::of(&typed).into_owned())),
    ] {
        let (Storage::Changes(Entry::Main(prefix)) | Storage::Snapshot(Entry::Main(prefix))) =
            &kind
        else {
            unreachable!()
        };
        let prefix = prefix.bytes();
        let (store, from, stored) = match kind {
            Storage::Changes(_) => (
                &store,
                first + 1,
                states[1]
                    .iter()
                    .filter(|(key, value)| states[0].get(*key) != Some(*value))
                    .map(|(key, _)| key)
                    .collect::<Vec<_>>(),
            ),
            Storage::Snapshot(_) => (&later, 2, states[1].keys().collect()),
        };
        let stored =
            stored.into_iter().filter(|key| key.starts_with(prefix)).cloned().collect::<Vec<_>>();
        settle(store).unwrap();
        let changes = store.changes(&Kind::Storage(kind.clone()), from).unwrap();
        let native = native_rows(&changes).unwrap();
        assert_eq!(native.len(), stored.len(), "{kind:?} native rows");
        assert_eq!(native.iter().map(|row| row.key().to_vec()).collect::<Vec<_>>(), stored);
        let typed_form = prefix == typed.as_slice();
        let batches = typed_batches(store, &changes).unwrap();
        let schema = batches[0].schema();
        let names: Vec<_> = schema.fields().iter().map(|field| field.name().as_str()).collect();
        let mut keys = Vec::new();
        let mut decoded = 0;
        for batch in batches {
            decoded += batch.num_rows();
            for row in 0..batch.num_rows() {
                let mut key = prefix.to_vec();
                if typed_form {
                    for (part, hasher) in hashers.iter().enumerate() {
                        let column = batch.column(part);
                        if reversible(hasher) {
                            let value = column
                                .as_primitive::<arrow::datatypes::UInt32Type>()
                                .value(row)
                                .encode();
                            key.extend(hash(hasher, &value));
                            key.extend(value);
                        } else {
                            let hashes = column.as_fixed_size_binary();
                            assert_eq!(hashes.value_length() as usize, hash(hasher, &[]).len());
                            key.extend(hashes.value(row));
                        }
                    }
                } else {
                    let suffixes = batch.column(0).as_binary::<i32>();
                    key.extend(suffixes.value(row));
                }
                keys.push(key);
            }
        }
        if typed_form {
            assert_eq!(
                names,
                [
                    "key_0", "key_1", "key_2", "key_3", "key_4", "key_5", "key_6", "block",
                    "hashed", "value"
                ],
                "{kind:?} columns"
            );
        } else {
            assert_eq!(names, ["suffix", "block", "hashed", "value"], "{kind:?} columns");
        }
        assert_eq!(decoded, stored.len(), "{kind:?} decoded rows");
        assert_eq!(keys, stored, "{kind:?} keys");
    }
}

#[test]
fn block_files_keep_the_file_range_at_bootstrap() {
    let code = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]); 33];
    let (_directory, store, headers, mut authority, _document) = history(&states, 31, json!({}));
    assert_eq!(close(&store).unwrap(), Some(31..=31));
    advance_through(&store, &mut authority, &headers, &states);
    assert_eq!(close(&store).unwrap(), Some(33..=63));
    for (from, to) in [(31, 32), (32, 64)] {
        let pin = store.pin(&Kind::Chain(shukuzo_store::file::Chain::Block), from).unwrap();
        let captured = store.blocks(authority.head().unwrap(), from..=to - 1, None).unwrap();
        let mut retained = shukuzo_core::memory::Charge::default();
        let actual = captured
            .headers(
                from..=to - 1,
                shukuzo_store::import::Direction::Forward,
                shukuzo_store::import::HeaderProof::Held,
                None,
            )
            .map(|row| {
                let header = row.unwrap().0.header;
                retained
                    .grow(
                        size_of_val(&header)
                            + header.encoded_size()
                            + header.digest.logs.capacity() * size_of::<sp_runtime::DigestItem>(),
                    )
                    .unwrap();
                header
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, headers[(from - 31) as usize..(to - 31) as usize]);
        assert!(pin.file().bytes() > 0);
    }
}

#[test]
fn closing_raw_files_cross_schema_ranges() {
    let codes = [
        scale_info::meta_type::<u32>(),
        scale_info::meta_type::<u64>(),
        scale_info::meta_type::<Compact<u32>>(),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, encoded)| {
        storage_runtime(
            index as u32 + 1,
            encoded,
            scale_info::meta_type::<u32>(),
            vec![v14::StorageHasher::Identity],
            scale_info::meta_type::<Vec<EventRecord<u32>>>(),
        )
    })
    .collect::<Vec<_>>();
    let identities = codes
        .iter()
        .map(|code| {
            let metadata = Code::try_new(code, &executor()).unwrap().metadata().unwrap();
            hex::encode(sp_crypto_hashing::blake2_256(&metadata.original().encode()))
        })
        .collect::<Vec<_>>();
    let stable = frame_decode::storage::encode_storage_key_prefix("Physical", "Stable");
    let encoded = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let states = (0..37)
        .map(|index| {
            BTreeMap::from([
                (
                    well_known_keys::CODE.to_vec(),
                    codes[if index == 0 {
                        0
                    } else if index < 3 {
                        1
                    } else {
                        2
                    }]
                    .clone(),
                ),
                (stable.to_vec(), event(Phase::ApplyExtrinsic(0), index.min(4) as u32)),
                // reason: a block's storage follows the code that executed it, the previous state's.
                (
                    encoded.to_vec(),
                    if index <= 1 {
                        0_u32.encode()
                    } else if index < 4 {
                        (index as u64).encode()
                    } else {
                        Compact(index.min(4) as u32).encode()
                    },
                ),
            ])
        })
        .collect::<Vec<_>>();
    {
        let (_directory, store, headers, mut authority, _document) =
            history(&states, 27, json!({}));
        advance_through(&store, &mut authority, &headers[..5], &states[..5]);
        assert_eq!(close(&store).unwrap(), Some(29..=31));
        for prefix in [stable, encoded] {
            let entry = Entry::Main(Entry::of(&prefix).into_owned());
            for (kind, expected) in [
                (Storage::Changes(entry.clone()), 28..=31),
                (Storage::Snapshot(entry.clone()), 28..=28),
            ] {
                let changes = store.changes(&Kind::Storage(kind), 28).unwrap();
                assert_eq!(changes.range(), expected);
                let rows = native_rows(&changes).unwrap();
                assert_ne!(rows, []);
                for row in &rows {
                    assert!(expected.contains(&row.block));
                    assert_eq!(
                        shukuzo_store::file::storage(row.payload()).unwrap().unwrap().bytes,
                        states[(row.block - 27) as usize][prefix.as_slice()]
                    );
                }
                assert_ne!(typed_rows(&store, &entry, rows).unwrap(), []);
            }
            let starts = store
                .files(Some(core::slice::from_ref(&entry)), 28, 31)
                .unwrap()
                .into_iter()
                .filter_map(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| {
                    if kind == Kind::Storage(Storage::Changes(entry.clone())) {
                        Some(from)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(starts, [28]);
            assert_matches!(
                store.pin(&Kind::Storage(Storage::Snapshot(entry)), 31),
                Err(ref error) if error.kind() == ErrorKind::Unavailable
            );
        }
        for (block, identity) in
            [(28, &identities[0]), (29, &identities[1]), (30, &identities[1]), (31, &identities[2])]
        {
            assert_eq!(
                hex::encode(declaration(&store, block).unwrap().unwrap().identity()),
                *identity
            );
        }
        advance_through(&store, &mut authority, &headers[4..], &states[4..]);
        assert_eq!(close(&store).unwrap(), Some(32..=63));
        for entry in [stable, encoded] {
            assert_matches!(
                store.pin(&Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(&entry).into_owned()))),
                    63
                ),
                Err(ref error) if error.kind() == ErrorKind::Unavailable
            );
        }
    }
}

type InvalidDepth = Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<u32>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>;

#[test]
fn typed_declaration_errors_are_exact() {
    let valid = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    for (code, entry, expected) in [
        (vec![1], "Encoded", "code"),
        (runtime(1, "without_metadata"), "Encoded", "metadata"),
        (
            metadata_runtime(
                1,
                scale_info::meta_type::<InvalidDepth>(),
                v14::StorageHasher::Identity,
            ),
            "Encoded",
            "schema",
        ),
        (
            storage_runtime(
                1,
                scale_info::meta_type::<u32>(),
                scale_info::meta_type::<u32>(),
                vec![v14::StorageHasher::Identity, v14::StorageHasher::Identity],
                scale_info::meta_type::<u32>(),
            ),
            "Hashed",
            "storage",
        ),
    ] {
        let key = frame_decode::storage::encode_storage_key_prefix("Physical", entry);
        // reason: the code installed at block 1 types the key written in block 2.
        let states = [
            BTreeMap::from([(well_known_keys::CODE.to_vec(), valid.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.to_vec(), 1_u32.encode()),
            ]),
        ];
        let first = first_before_file_end(states.len());
        let states = through_file_range(&states, first);
        let (_directory, store, headers, mut authority, _document) =
            history(&states, first, json!({}));
        if expected == "code" {
            // reason: code this binary cannot prepare is refused by the commit of the block that
            // sets it, before any closing.
            let finalized = authority.advance(&headers[1..2], None).unwrap().unwrap();
            let error =
                attempt(&store, &finalized, &headers[1], &states[0], &states[1], &[]).unwrap_err();
            assert!(error.kind() == ErrorKind::Source, "{error}");
            continue;
        }
        advance_through(&store, &mut authority, &headers, &states);
        settle(&store).unwrap();
        let view = store.read_view();
        let state = first + 1;
        let rows = view
            .declarations(
                code::declared::Kind::Storage,
                "Example",
                entry,
                state,
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        match expected {
            "metadata" => {
                assert!(
                    matches!(
                        rows.last(),
                        Some(&(at, Held::Untyped(Some(hash))))
                            if at == state && hash == sp_core::hashing::blake2_256(&code)
                    ),
                    "{rows:?}"
                );
                let error = store.runtime(&code).unwrap().metadata().unwrap_err();
                assert!(error.kind() == ErrorKind::Source, "{error}");
            }
            "schema" => {
                let Some(&(at, Held::Unread(ref reason))) = rows.last() else {
                    panic!("expected unread nesting error: {rows:?}");
                };
                assert_eq!(at, state);
                assert!(
                    reason.to_string().contains("exceeds the accepted nesting depth"),
                    "{reason}"
                );
            }
            "storage" => {
                let Some(&(at, Held::Unread(ref reason))) = rows.last() else {
                    panic!("expected unread storage metadata error: {rows:?}");
                };
                assert_eq!(at, state);
                assert!(
                    reason.to_string().contains("runtime metadata does not describe its storage"),
                    "{reason}"
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn historical_code_is_bound_to_points() {
    let recorded = recorded_states();
    let states = [0, 1, 2, 3, 3].map(|index| recorded.states[index].clone());
    let states = after_bootstrap(&states);
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, source, headers, mut authority, document) = recorded_history(&states, first);
    let proven = proven_through(&source, &mut authority, &headers, &states);
    // reason: the receiver holds no bootstrap, so it imports the raw snapshot at the bootstrap
    // block and the snapshot the bootstrap state's code types at the history point after it.
    let files = bootstrap_snapshots(&source, well_known_keys::CODE, first);
    let directory = shukuzo_test_utils::directory::scratch();
    let receiver = written::receiver(directory.path(), &document);
    for bytes in &files {
        let _ = written::record(&source, &receiver, bytes, &proven)
            .map(|changes| changes.unwrap())
            .unwrap();
    }
    for (context, expected) in [
        (CallContext::Offchain, vec![(first + 1..=first + 3, 101), (first + 4..=first + 5, 143)]),
        (CallContext::Onchain, vec![(first + 1..=first + 3, 101), (first + 4..=first + 5, 143)]),
    ] {
        let history = source
            .code_history(
                authority.head().unwrap(),
                first + 1..=first + 5,
                context,
                Some(&crate::budget()),
            )
            .unwrap();
        let selections =
            code::prepare(history.sources(), context, &mut history.charge().unwrap()).unwrap();
        assert_eq!(selections.len(), expected.len());
        for (code::Run { states: range, selection }, (expected_range, version)) in
            selections.iter().zip(expected)
        {
            let selection = selection.as_ref().unwrap();
            assert_eq!(*range, expected_range);
            assert_eq!(
                selection.at(),
                (*range.start(), headers[(*range.start() - first) as usize].hash())
            );
            assert_eq!(selection.code().version().spec_version, version);
            assert_eq!(selection.substitute(), None);
        }
    }
    assert!(matches!(
        receiver.state().unwrap().code(CallContext::Offchain),
        Err(StoreError::MissingHead)
    ));
}

#[test]
fn code_pruning_is_required() {
    let recorded = recorded_states();
    let states = [0, 1, 3].map(|index| recorded.states[index].clone());
    let states = after_bootstrap(&states);
    let first = first_before_file_end(states.len());
    let states = through_file_range(&states, first);
    let (_directory, source, headers, mut authority, document) = recorded_history(&states, first);
    let mut files = Vec::new();
    let proven = proven_through(&source, &mut authority, &headers, &states);
    {
        let key = well_known_keys::CODE;
        let kind = Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(key).into_owned())));
        files.push((kind.clone(), file(&source, &kind, first + 1).unwrap()));
    }
    {
        let key = well_known_keys::CODE;
        let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(key).into_owned())));
        files.push((kind.clone(), file(&source, &kind, first + 1).unwrap()));
    }
    let chain = Request::try_new(
        &document,
        &executor(),
        Some(core::num::NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
        None,
    )
    .unwrap()
    .0;
    let directory = shukuzo_test_utils::directory::scratch();
    let receiver = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    {
        let _import = receiver.import_lock().write();
        let _ = receiver
            .bootstrap(
                states[0].iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes::hashed(value.clone()),
                    })
                }),
                proven.blocks()[0].header(),
                None,
            )
            .unwrap();
    }
    let mut authority = receiver.authority_set();
    advance_through(&receiver, &mut authority, &headers, &states);
    let mut expected = Vec::new();
    for (kind, bytes) in &files {
        let claim = receiver.claim(bytes);
        let identity = claim.file;
        let _ = written::record(&source, &receiver, bytes, &proven)
            .map(|changes| changes.unwrap())
            .unwrap();
        expected.push((kind, identity));
    }
    let _ = receiver.prune().unwrap();
    for (kind, identity) in expected {
        let pin = receiver.pin(kind, first + 1).unwrap();
        assert_eq!(pin.file(), identity);
    }
    let kind =
        Kind::Storage(Storage::Changes(Entry::Main(Entry::of(well_known_keys::CODE).into_owned())));
    let changes = receiver.changes(&kind, first + 1).unwrap();
    let batches = raw_batches(&changes).unwrap();
    assert_eq!(batches.len(), 1);
    let values = batches[0].column(3).as_binary::<i32>();
    let numbers = batches[0].column(1).as_primitive::<arrow::datatypes::UInt32Type>();
    assert_eq!(numbers.values(), &[first + 3]);
    assert_eq!(values.value(0), recorded.states[3][well_known_keys::CODE]);
}

#[test]
fn vector_code_run_is_unchanged() {
    let hash = "2cd343bec81ad88125ebc68a76e176fb566da800dabc0c2421a10bd6ff90f189";
    let blob = vectors::protected("shapes/finney/runtime.code");
    assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&blob)), hash);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob)])];
    let source = spec::finney_source();
    #[expect(
        clippy::disallowed_methods,
        reason = "a chain spec without `codeSubstitutes` substitutes no code, as sc-chain-spec's serde default reads it"
    )]
    let substitutes = source.get("codeSubstitutes").cloned().unwrap_or_else(|| json!({}));
    let (_directory, store, _, _, _document) = history(&states, 8_867_448, substitutes);
    for context in [CallContext::Offchain, CallContext::Onchain] {
        let snapshot = store.state().unwrap();
        let selection = snapshot.code(context).unwrap();
        assert_eq!(hex::encode(selection.code().hash()), hash);
        assert_eq!(selection.substitute(), None);
    }
}

mod written;

mod events;
mod executing;

/// Each fixed form publishes its version after linking. Worker forms have no sidecar.
fn modules(cache: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(cache)
        .unwrap()
        .flat_map(|engine| std::fs::read_dir(engine.unwrap().path()).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|file| file.extension().is_some_and(|ext| ext == "version"))
        .map(|file| file.with_extension("cwasm"))
        .collect()
}

/// The fixed modules compiled into `cache` since it was last cleared.
fn compiled(cache: &Path) -> usize {
    modules(cache).len()
}

/// Removes the fixed modules so their next creation compiles them.
fn cleared(cache: &Path) {
    for file in modules(cache) {
        std::fs::remove_file(file.with_extension("version")).unwrap();
        std::fs::remove_file(file).unwrap();
    }
}

/// An executor holding no runtime whose compiled runtimes persist in `cache`, empty at first.
fn compiling(cache: &Path) -> shukuzo_executor::Executor {
    shukuzo_executor::Executor::try_new(
        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
        core::num::NonZeroU32::new(64).unwrap(),
        core::num::NonZeroU32::MIN,
        Some(cache),
    )
    .unwrap()
}

/// The open prepares the code of the store's head, and that runtime is the one the first block
/// runs: a store opened again over an executor holding no runtime and an empty compile cache
/// compiles its modules, and the call the SDK's client makes from the head's state then compiles
/// none, though the cache no longer holds them.
#[test]
fn the_open_prepares_the_runtime_the_first_block_runs() {
    let genesis = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let head = runtime(2803, "opened_head");
    let pages = 2 * sc_executor::DEFAULT_HEAP_ALLOC_PAGES;
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), genesis)]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), head.clone()),
            (well_known_keys::HEAP_PAGES.to_vec(), u64::from(pages).encode()),
        ]),
    ];
    let (directory, store, headers, mut authority, document) = history(&states, 0, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    drop(store);
    let cache = shukuzo_test_utils::directory::scratch();
    let fresh = compiling(cache.path());
    cleared(cache.path());
    let store = open_over(directory.path(), &document, None, &fresh, 64 << 20).unwrap();
    assert_ne!(compiled(cache.path()), 0, "the open prepares the head's runtime");
    cleared(cache.path());
    let state = store.state().unwrap();
    let selected = BackendRuntimeCode::<_, BlakeTwo256>::new(&state);
    let _ = sp_core::traits::CodeExecutor::call(
        &fresh,
        &mut sp_state_machine::BasicExternalities::new_empty(),
        &selected.runtime_code().unwrap(),
        "Core_version",
        &[],
        CallContext::Onchain,
    )
    .0
    .unwrap();
    assert_eq!(compiled(cache.path()), 0, "the first block runs the runtime the open prepared");
}

/// Kept code hashes are read without compiling the code they name: a store opened again over an
/// executor keeping no runtime of that code compiles no module while the hashes are read or their
/// runs prepared, though its compile cache holds none, where compiling the code on that executor
/// compiles one.
#[test]
fn kept_code_hashes_do_not_execute_runtime() {
    let genesis = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let old = runtime(2801, "kept_hashes");
    let new = runtime(2802, "kept_hashes");
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), genesis)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
    ];
    let (directory, store, headers, mut authority, document) = history(&states, 0, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    drop(store);
    // reason: an executor keeping one runtime, the last the open prepares, so a compilation of
    // `old` on it compiles a module.
    let cache = shukuzo_test_utils::directory::scratch();
    let fresh = compiling(cache.path());
    let store = open_over(directory.path(), &document, None, &fresh, 64 << 20).unwrap();
    cleared(cache.path());
    let made = || compiled(cache.path());
    let before = made();
    let head = authority.head().unwrap().clone();
    for context in [CallContext::Offchain, CallContext::Onchain] {
        let source = store.code_history(&head, 1..=2, context, Some(&crate::budget())).unwrap();
        assert_eq!(
            hashes(&source),
            vec![(1..=1, Some(BlakeTwo256::hash(&old))), (2..=2, Some(BlakeTwo256::hash(&new)))]
        );
        assert_eq!(made(), before, "{context:?}");
    }
    let source =
        store.code_history(&head, 1..=2, CallContext::Offchain, Some(&crate::budget())).unwrap();
    let runs =
        code::prepare(source.sources(), CallContext::Offchain, &mut source.charge().unwrap())
            .unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(made(), before, "preparing the runs reads the facts the store keeps");
    let _ = Code::try_new(&old, &fresh).unwrap();
    assert_eq!(made(), before + 1);
}

#[test]
#[expect(clippy::disallowed_methods, reason = "the deadline only fails a stalled compiler")]
fn the_open_keeps_only_held_forms() {
    let genesis = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let later = runtime(2804, "heap_change");
    let pages = sc_executor::DEFAULT_HEAP_ALLOC_PAGES;
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), genesis.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), later.clone())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), later.clone()),
            (well_known_keys::HEAP_PAGES.to_vec(), u64::from(2 * pages).encode()),
        ]),
    ];
    let (directory, store, headers, mut authority, document) = history(&states, 0, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    drop(store);
    let cache = shukuzo_test_utils::directory::scratch();
    let reopen = || {
        let executor = compiling(cache.path());
        let store = open_over(directory.path(), &document, None, &executor, 64 << 20).unwrap();
        let form = store.worker_form(&BlakeTwo256::hash(&later).0).unwrap();
        drop(form.open(std::time::Instant::now() + core::time::Duration::from_secs(30)).unwrap());
    };
    reopen();
    let paths = |at: &Path| {
        std::fs::read_dir(at).unwrap().map(|entry| entry.unwrap().path()).collect::<BTreeSet<_>>()
    };
    let mut engines = paths(cache.path());
    let engine = engines.pop_first().unwrap();
    std::fs::create_dir_all(cache.path().join("wasmtime/modules")).unwrap();
    std::fs::create_dir(cache.path().join("previous")).unwrap();
    std::fs::write(engine.join("unheld.cwasm"), []).unwrap();
    std::fs::write(engine.join("unheld.version"), []).unwrap();
    reopen();
    assert_eq!(paths(cache.path()), [engine.clone()].into());
    let mut expected = BTreeSet::new();
    for (bytes, heap) in [(&genesis, pages), (&later, pages), (&later, 2 * pages)] {
        let name = engine.join(format!("{:x}-{heap}", BlakeTwo256::hash(bytes)));
        for ext in ["cwasm", "version"] {
            assert!(expected.insert(name.with_extension(ext)));
        }
    }
    let worker = engine.join(format!("{:x}-d{pages}.cwasm", BlakeTwo256::hash(&later)));
    assert!(expected.insert(worker.clone()));
    assert_eq!(paths(&engine), expected);

    // An unreadable worker form does not prevent opening the execution state.
    std::fs::remove_file(&worker).unwrap();
    std::os::unix::fs::symlink(&worker, &worker).unwrap();
    let executor = compiling(cache.path());
    let store = open_over(directory.path(), &document, None, &executor, 64 << 20).unwrap();
    assert!(store.worker_form(&BlakeTwo256::hash(&later).0).is_err());
}

/// A runtime that fits under the heap set in storage but not the default.
fn large_runtime() -> Vec<u8> {
    let large = wat::parse_str(r#"(module (memory (export "memory") 64000))"#).unwrap();
    shukuzo_test_support::runtime::embedded(large, &version("large", 2, 1, &[("Core", 4)]))
}

#[test]
fn opening_uses_the_heap_genesis_sets() {
    let states = [BTreeMap::from([
        (well_known_keys::CODE.to_vec(), large_runtime()),
        (well_known_keys::HEAP_PAGES.to_vec(), 100_u64.encode()),
    ])];
    let (directory, store, _, _, document) = history(&states, 0, json!({}));
    drop(store);
    let cache = shukuzo_test_utils::directory::scratch();
    drop(open_over(directory.path(), &document, None, &compiling(cache.path()), 64 << 20).unwrap());
    assert_eq!(compiled(cache.path()), 1);
}

#[test]
fn admission_uses_the_heap_the_block_sets() {
    let genesis = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let code = large_runtime();
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), genesis)]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (well_known_keys::HEAP_PAGES.to_vec(), 100_u64.encode()),
        ]),
    ];
    let (_directory, store, headers, _, _) = history(&states, 0, json!({}));
    let parent = store.state().unwrap();
    let changes = shukuzo_test_support::history::changes(&states[0], &states[1]);
    let block = Materialized::received(&parent, headers[1].clone(), changes, Vec::new()).unwrap();
    assert_eq!(block.code(&parent).unwrap(), Some(code));
}

#[test]
fn opening_names_the_first_block_that_needs_a_missing_host() {
    let genesis = metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), genesis)]);
    let states = [state.clone(), state];
    let missing =
        wat::parse_str(r#"(module (import "env" "missing" (func)) (memory (export "memory") 2))"#)
            .unwrap();
    let code = shukuzo_test_support::runtime::embedded(
        missing,
        &version("substitute", 1, 1, &[("Core", 4)]),
    );
    let substitutes = json!({"1": format!("0x{}", hex::encode(code))});
    let (directory, store, headers, mut authority, document) = history(&states, 0, substitutes);
    drop(store);
    let cache = shukuzo_test_utils::directory::scratch();
    let reopen =
        || open_over(directory.path(), &document, None, &compiling(cache.path()), 64 << 20);
    let store = reopen().unwrap();
    advance_through(&store, &mut authority, &headers, &states);
    drop(store);
    let error = reopen().err().unwrap();
    assert_eq!(
        error.to_string(),
        "block #2 runs code that needs host function env:missing, which this Shukuzo lacks; a newer Shukuzo runs it"
    );
    assert_matches!(error, StoreError::Unsupported(_));
}
