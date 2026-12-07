//! Closing reads none of the files it writes: the snapshot trigger and the due Index snapshot
//! use what the writer returned, and only the flat rows' join walks the Keys of a written
//! changes file of executed history, at or below the history head.

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::Encode;
use redb::ReadableDatabase as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend;
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};

use crate::Store;
use crate::file::raw::tests::reads;
use crate::file::{self, Kind};
use crate::import::index::snapshot::tests::sizes;
use crate::store::tests::Signed;

/// Closing pool width.
const WORKERS: usize = 2;
/// The scratch merges' share of the descriptors: four for the state thread and each closing
/// worker, so every merge reads at fan-in F = 2.
const MERGE_DESCRIPTORS: u64 = 12;
/// Accounts one block adds to the index and the next removes, so one Index changes file holds
/// twice as many rows, about twenty pages that run building reduces repeatedly at fan-in F, and
/// the due snapshot keeps few members.
const ACCOUNTS: u32 = 5_000;
/// A value above half a slice: two consecutive blocks writing it cut two slices.
const LARGE: usize = 9 << 20;
/// Range closings between the first Index snapshot and the due one, each keeping one Index
/// changes file the due snapshot merges.
const KEPT: u32 = 5;
/// Members the bootstrap state holds, so the kept ranges' Index changes stay below the trigger.
const MEMBERS: u32 = 64;
/// The byte part of a `Long` key, so its Index keys are longer than one IO buffer.
const LONG: usize = sizes::IO_BUFFER + (1 << 10);
/// `Long` members a state holds, so an Index snapshot holding them spans more than one page.
const LONG_MEMBERS: u32 = 64;

type Collection = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// One block's main and child writes and its body.
#[derive(Default)]
struct Block {
    main: Collection,
    child: Vec<(Vec<u8>, Collection)>,
    body: Vec<OpaqueExtrinsic>,
}

/// The `Kept` map `name`'s key at `account`.
fn kept(name: &str, account: [u8; 32]) -> Vec<u8> {
    [frame_decode::storage::encode_storage_key_prefix("Kept", name).as_slice(), &account].concat()
}

/// The `Long` map's key at `account` and `LONG` bytes.
fn long(account: [u8; 32]) -> Vec<u8> {
    [
        frame_decode::storage::encode_storage_key_prefix("Kept", "Long").as_slice(),
        &(account, vec![0x5A_u8; LONG]).encode(),
    ]
    .concat()
}

/// The `Long` members written, or removed, at one block.
fn long_members(main: &mut Collection, present: bool) {
    main.extend(
        (0..LONG_MEMBERS)
            .map(|index| (long(account(index)), if present { Some(index.encode()) } else { None })),
    );
}

/// The rows longer than one IO buffer that the kept file `kind` at `from` holds.
fn long_rows(store: &Arc<Store>, kind: &Kind, from: u32) -> usize {
    rows(store, kind, from).iter().filter(|row| row.key().len() > sizes::IO_BUFFER).count()
}

fn account(index: u32) -> [u8; 32] {
    let mut account = [7; 32];
    account[..4].copy_from_slice(&index.to_be_bytes());
    account
}

/// Accounts written at `block` and removed at the next.
fn members(block: &mut Block, present: bool) {
    block.main.extend((0..ACCOUNTS).map(|index| {
        (kept("Written", account(index)), if present { Some(index.encode()) } else { None })
    }));
}

/// One unsigned version-4 extrinsic calling the test runtime's `Read(number)`.
fn body(number: u32) -> Vec<OpaqueExtrinsic> {
    let call = [&[4, 0][..], &number.to_le_bytes()].concat();
    vec![OpaqueExtrinsic::from_bytes(&call.encode()).unwrap()]
}

/// A runtime whose `Kept` pallet declares `AccountId32` maps named `names` and the `Long` map,
/// whose account key part is a source of the same index.
fn runtime(names: &[&'static str]) -> Vec<u8> {
    use frame_metadata::v14::StorageHasher;
    let entries: Vec<_> = names
        .iter()
        .map(|&name| {
            (
                name,
                scale_info::meta_type::<sp_core::crypto::AccountId32>(),
                vec![StorageHasher::Identity],
            )
        })
        .chain(core::iter::once((
            "Long",
            scale_info::meta_type::<(sp_core::crypto::AccountId32, Vec<u8>)>(),
            vec![StorageHasher::Identity, StorageHasher::Identity],
        )))
        .collect();
    crate::import::tests::kept::runtime_keyed(false, &entries)
}

/// The pools a measured store runs on.
struct Pools {
    /// The pool state reads run on.
    state: Arc<rayon::ThreadPool>,
    /// The pool closings run on.
    closing: Arc<rayon::ThreadPool>,
}

fn pools() -> Pools {
    let state = rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap();
    let closing = rayon::ThreadPoolBuilder::new().num_threads(WORKERS).build().unwrap();
    Pools { state: Arc::new(state), closing: Arc::new(closing) }
}

/// A store over `chain`, keeping all history.
fn open(chain: &Signed, path: &std::path::Path, pools: &Pools) -> Arc<Store> {
    let Pools { state, closing } = pools;
    let store = Store::open_at(
        path,
        chain.chain(),
        Vec::new(),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::clone(state),
                closing: Arc::clone(closing),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        &crate::store::OpenMode::Create {
            pruning: crate::pruning::Request::from(&crate::pruning::Pruning::default()),
            registry: None,
            randomness: &crate::testing::RANDOMNESS,
        },
        MERGE_DESCRIPTORS,
    )
    .unwrap();
    assert_eq!(store.core().scratch_fan_in, 2);
    chain.bootstrap(&store);
    store
}

fn catalogue(store: &Store) -> BTreeMap<(Kind, u32), file::Record> {
    store
        .capture()
        .unwrap()
        .records()
        .map(|crate::testing::RecordEntry { kind, from, record }| {
            ((kind.clone(), from), record.clone())
        })
        .collect()
}

/// The final files the catalogue holds now whose bytes no final file `before` held. A range
/// merge's segments are its inputs, not its outputs.
fn written(
    store: &Store,
    before: &BTreeMap<(Kind, u32), file::Record>,
) -> BTreeMap<(Kind, u32), file::Record> {
    let held = before
        .values()
        .filter(|record| !matches!(record.range, file::Range::Segment(_)))
        .map(|record| record.file.hash())
        .collect::<BTreeSet<_>>();
    catalogue(store)
        .into_iter()
        .filter(|((kind, from), record)| {
            !held.contains(&record.file.hash()) && !crate::close::tests::segment(store, kind, *from)
        })
        .collect()
}

/// Drains what [`Store::close`] drains before its range merge, returning the segments the merge
/// then reads.
fn drained(store: &Store) -> BTreeSet<H256> {
    let closing = store.closing().lock();
    let end = crate::close::unclosed(
        &store.core().db.begin_read().unwrap(),
        store.chain().blocks_per_file(),
    )
    .unwrap()
    .map(|range| *range.end());
    while store.overlay().read().frozen().is_some_and(
        |crate::store::LiveGeneration { ordinal: _, blocks, generation: _ }| {
            end.is_none_or(|last| *blocks.end() <= last)
        },
    ) && store.drain(&closing, None).unwrap()
    {}
    catalogue(store)
        .values()
        .filter(|record| matches!(record.range, file::Range::Segment(_)))
        .map(|record| record.file.hash())
        .collect()
}

/// The written files that were opened, declared or decoded, or whose Keys the flat rows' join
/// did not walk exactly once if they are a storage entry's changes at or below the history
/// `head`, decoding Keys only there.
fn read(
    reads: &reads::Sink,
    written: &BTreeMap<(Kind, u32), file::Record>,
    inputs: &BTreeSet<H256>,
    head: Option<u32>,
    caller: &str,
) -> Option<String> {
    let mut expected = BTreeMap::<_, usize>::new();
    // reason: a range of one segment merges into that segment's own bytes, which the merge
    // reads as its input.
    for ((kind, _), record) in
        written.iter().filter(|(_, record)| !inputs.contains(&record.file.hash()))
    {
        *expected.entry(record.file.hash()).or_default() += usize::from(
            matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Main(_) | Entry::Child(_))))
                && matches!(record.range, file::Range::Changes(_))
                && head.is_some_and(|head| *record.range.blocks().end() <= head),
        );
    }
    let mut refused = Vec::new();
    for (hash, walks) in expected {
        let counts = reads.of(hash);
        if counts.opens != 0
            || counts.payload_decodes != 0
            || counts.keys_decodes != 0
            || counts.walks != walks
            || counts.repeated_walks != 0
            || (walks == 0 && counts.joined_keys_decodes != 0)
        {
            refused.push(format!("  {hash:?}: expected {walks} distinct regions, {counts:?}"));
        }
    }
    if !refused.is_empty() {
        Some(format!("{caller} read files it wrote:\n{}", refused.join("\n")))
    } else {
        None
    }
}

/// What one measured closing wrote.
struct Closed {
    blocks: RangeInclusive<u32>,
    before: BTreeMap<(Kind, u32), file::Record>,
    written: BTreeMap<(Kind, u32), file::Record>,
    /// The reads of written files this closing made.
    read: Option<String>,
}

/// Runs `close` with fresh read counts and checks its reads.
/// `inputs` names the closing's input files once `close` returns: an execution's range-end
/// block spills its last segment as it records the range.
fn measured(
    store: &Store,
    caller: &str,
    inputs: &parking_lot::Mutex<BTreeSet<H256>>,
    close: impl FnOnce() -> Option<RangeInclusive<u32>>,
) -> Option<Closed> {
    let before = catalogue(store);
    let reads = reads::reset([crate::store::tests::pool(store), store.closing_pool()], 1 << 12);
    let blocks = close()?;
    let written = written(store, &before);
    let head = store
        .core()
        .db
        .begin_read()
        .unwrap()
        .open_table(crate::store::METADATA)
        .unwrap()
        .get(crate::store::HISTORY_HEAD)
        .unwrap()
        .map(|head| head.value());
    let read = read(&reads, &written, &inputs.lock(), head, &format!("{caller} {blocks:?}"));
    Some(Closed { blocks, before, written, read })
}

fn index_kind(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Storage(
            file::Storage::Changes(Entry::Index(_)) | file::Storage::Snapshot(Entry::Index(_))
        )
    )
}

/// The page allowance of a snapshot-merge cursor over the kept file `kind` at `from`.
fn allowance(store: &Arc<Store>, kind: &Kind, from: u32) -> usize {
    crate::import::index::Cursor::allowance(&store.pin(kind, from).unwrap(), None).unwrap().0
}

/// The rows of the kept file `kind` at `from`.
fn rows(store: &Arc<Store>, kind: &Kind, from: u32) -> Vec<file::Row> {
    file::read_selected_test(
        &mut store.pin(kind, from).unwrap().reader().unwrap(),
        store.chain(),
        &crate::store::tests::budget(),
        (kind, from),
    )
    .unwrap()
    .rows
}

/// Imports `block` over `parent` as the SDK client imports an executed block, returning its
/// header and its changes for an execution run.
fn import(
    store: &Store,
    parent: &Header,
    block: Block,
    leaf: NewBlockState,
) -> (Header, sp_state_machine::StorageChanges<BlakeTwo256>) {
    let state = sc_client_api::backend::Backend::state_at(
        store,
        parent.hash(),
        sc_client_api::backend::TrieCacheContext::Untrusted,
    )
    .unwrap();
    changes(&state, store, parent, block, leaf)
}

fn changes<S: Backend<BlakeTwo256>>(
    state: &S,
    store: &Store,
    parent: &Header,
    block: Block,
    leaf: NewBlockState,
) -> (Header, sp_state_machine::StorageChanges<BlakeTwo256>) {
    let namespaces: Vec<_> =
        block.child.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
    let (root, transaction) = state.full_storage_root(
        block.main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        namespaces.iter().zip(&block.child).map(|(child, (_, rows))| {
            (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
        }),
        StateVersion::V1,
    );
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(
            block.body.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        ),
        digest: Default::default(),
    };
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    crate::store::tests::update_storage(
        &mut operation,
        block.main.clone(),
        block.child.clone(),
        StateVersion::V1,
    )
    .unwrap();
    operation.set_block_data(header.clone(), Some(block.body), None, None, leaf).unwrap();
    store.commit_operation(operation).unwrap();
    let changes = sp_state_machine::StorageChanges {
        main_storage_changes: block.main,
        child_storage_changes: block.child,
        offchain_storage_changes: Default::default(),
        transaction,
        transaction_storage_root: root,
        transaction_index_changes: Vec::new(),
    };
    (header, changes)
}

/// The longest key of the Index files `closed` wrote.
fn longest_key(store: &Arc<Store>, closed: &Closed) -> usize {
    let mut key = 0;
    for (kind, from) in closed.written.keys().filter(|(kind, _)| index_kind(kind)) {
        for row in rows(store, kind, *from) {
            key = key.max(row.key().len());
        }
    }
    key
}

/// The refusals of every closing in `closings`.
fn refusals<'a>(closings: impl IntoIterator<Item = &'a Closed>) -> Vec<String> {
    closings.into_iter().filter_map(|closed| closed.read.clone()).collect()
}

/// The kinds a range closing writes, each of which `closed` must hold.
fn every_kind(closed: &Closed) {
    let held = |wanted: fn(&Kind) -> bool| closed.written.keys().any(|(kind, _)| wanted(kind));
    assert!(held(|kind| matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Main(_))))));
    assert!(held(|kind| matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Child(_))))));
    assert!(held(|kind| matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Extrinsics)))));
    assert!(held(|kind| matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Index(_))))));
    assert!(held(|kind| matches!(kind, Kind::Storage(file::Storage::Snapshot(Entry::Main(_))))));
    assert!(held(|kind| matches!(kind, Kind::Storage(file::Storage::Snapshot(Entry::Index(_))))));
    assert!(held(|kind| matches!(kind, Kind::Chain(file::Chain::Merkle))));
    assert!(held(|kind| matches!(kind, Kind::Chain(file::Chain::Block))));
}

/// A due Index snapshot over a previous one, with the declarations unchanged between them,
/// which the merge of the previous snapshot and the changes since derives: its kind, its point
/// and its previous snapshot's point.
fn merged_index_snapshot(closed: &Closed) -> (Kind, u32, u32) {
    let (kind, point) = closed
        .written
        .keys()
        .find(|(kind, _)| matches!(kind, Kind::Storage(file::Storage::Snapshot(Entry::Index(_)))))
        .expect("a due Index snapshot");
    let ((_, since), _) = closed
        .before
        .range((kind.clone(), 0)..(kind.clone(), *point))
        .next_back()
        .expect("the due Index snapshot has a previous snapshot to merge");
    (kind.clone(), *point, *since)
}

/// The kept and written files the merge of `snapshot` reads.
fn merge_files(closed: &Closed, (kind, point, since): &(Kind, u32, u32)) -> usize {
    let Kind::Storage(file::Storage::Snapshot(entry)) = kind else {
        unreachable!("Index snapshot")
    };
    let changes = Kind::Storage(file::Storage::Changes(entry.clone()));
    let kept = closed
        .before
        .range((changes.clone(), 0)..=(changes.clone(), *point))
        .filter(|(_, record)| record.range.blocks().end() > since)
        .count();
    let written = closed.written.keys().filter(|(held, _)| *held == changes).count();
    1 + kept + written
}

/// A previous Index snapshot whose `LONG_MEMBERS` long rows the merge reads over more than one
/// page, and whose members the changes since removed, so the merge collapses each of their
/// keys across its inputs.
fn removes_paged_long_members(store: &Arc<Store>, (kind, point, since): &(Kind, u32, u32)) {
    assert_eq!(long_rows(store, kind, *since), LONG_MEMBERS as usize);
    let held: usize = rows(store, kind, *since).iter().map(|row| row.key().len()).sum();
    assert!(
        held > allowance(store, kind, *since),
        "the previous snapshot's rows span more than one page"
    );
    assert_eq!(long_rows(store, kind, *point), 0);
}

/// The head's closings through `close::close`. The first range closing counts its changes
/// files after the first history point's snapshots and writes the first Index snapshot; the
/// due one writes every kind and an Index snapshot merging that snapshot, the kept ranges'
/// Index changes and its own; the last writes a multi-slice file and new code.
fn head(pools: &Pools) -> Vec<String> {
    let segment = crate::store::SEGMENT_BLOCKS;
    let mut bootstrap: Collection = (0..MEMBERS)
        .map(|index| (kept("Written", account(u32::MAX - index)), Some(0_u32.encode())))
        .collect();
    long_members(&mut bootstrap, true);
    let mut chain = Signed::bootstrapped(vec![(None, bootstrap)]);
    // reason: a bootstrap at a file boundary puts the first history point, its snapshots and
    // the first changes files' first block one past the segment, inside the first range closing.
    chain.headers[0].number = segment;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(&chain, directory.path(), pools);
    let child = b"child".to_vec();
    let large = b"large".to_vec();
    let due = 2 + KEPT;
    let block = |number: u32| {
        let mut block = Block {
            main: vec![(crate::close::tests::system(b"Number"), Some(number.encode()))],
            child: vec![(child.clone(), vec![(b"key".to_vec(), Some(number.encode()))])],
            body: body(number),
        };
        let range = number / segment;
        match number {
            _ if number == segment + 2 => {
                block.main.push((CODE.to_vec(), Some(runtime(&["Written", "Second"]))));
            }
            // reason: a member added and removed in each kept range keeps its Index changes
            // below the trigger, while every storage entry's snapshot stays due.
            _ if (2..2 + KEPT).contains(&range) && (1..=2).contains(&(number % segment)) => {
                block.main.push((
                    kept("Second", account(ACCOUNTS + range)),
                    if number % segment == 1 { Some(0_u32.encode()) } else { None },
                ));
            }
            _ if number == due * segment + 2 => members(&mut block, true),
            _ if number == due * segment + 3 => {
                members(&mut block, false);
                long_members(&mut block.main, false);
            }
            _ if number == (due + 1) * segment || number == (due + 1) * segment + 1 => {
                block.main.push((large.clone(), Some(vec![number as u8; LARGE])));
            }
            _ if number == (due + 1) * segment + 2 => {
                block.main.push((CODE.to_vec(), Some(runtime(&["Written", "Second", "Later"]))));
            }
            _ => {}
        }
        block
    };
    // reason: one finalization per file range drains each range into few segments, which
    // the small descriptor limit then holds at once.
    let period = segment;
    let last = (due + 2) * segment - 1;
    let mut parent = chain.headers[0].clone();
    let mut held = Vec::new();
    let mut closings = Vec::new();
    while parent.number < last {
        let (header, _) = import(&store, &parent, block(parent.number + 1), NewBlockState::Best);
        held.push(header.clone());
        if header.number.is_multiple_of(period) || header.number == last {
            let route: Vec<_> = held.iter().collect();
            crate::store::tests::finalize(&store, &route, chain.justify(&header), Vec::new())
                .unwrap();
            held.clear();
            while let Some(closed) =
                measured(&store, "close::close", &parking_lot::Mutex::new(drained(&store)), || {
                    store.close().unwrap()
                })
            {
                closings.push(closed);
            }
            let closing = store.closing().lock();
            while !store.overlay().read().admitted(period as usize).unwrap() {
                assert!(store.drain(&closing, None).unwrap());
            }
        }
        parent = header;
    }
    let range = |end: u32| {
        closings.iter().find(|closed| *closed.blocks.end() == end).expect("a range closing")
    };
    // The partial-overlap trigger: each storage changes file of the first range closing starts
    // at the first history point, where its entry's latest snapshot is, before the closed range.
    let history = segment + 1;
    let first = range(2 * segment - 1);
    assert_eq!(*first.blocks.start(), history + 1);
    let mut overlapping = 0;
    for (kind, from) in first.written.keys() {
        if let Kind::Storage(file::Storage::Changes(entry @ (Entry::Main(_) | Entry::Child(_)))) =
            kind
        {
            assert_eq!(*from, history, "{kind:?}");
            assert!(
                first.before.contains_key(&(
                    Kind::Storage(file::Storage::Snapshot(entry.clone())),
                    history
                )),
                "{entry:?} has its latest snapshot at the changes file's first block"
            );
            overlapping += 1;
        }
    }
    assert!(overlapping > 0);
    let second = range((due + 1) * segment - 1);
    every_kind(second);
    let long = merged_index_snapshot(second);
    removes_paged_long_members(&store, &long);
    let fan_in = store.core().scratch_fan_in;
    assert!(
        merge_files(second, &long) > fan_in * (fan_in + 1),
        "the due snapshot merge reduces its first-level runs"
    );
    assert!(longest_key(&store, second) > sizes::IO_BUFFER);
    let refused = refusals(&closings);
    let third = range(last);
    let large = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&large).into_owned())));
    assert!(
        store.pin(&large, (due + 1) * segment).unwrap().into_raw(64 << 20).unwrap().index().len()
            > 1,
        "a multi-page changes file"
    );
    let code = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(CODE).into_owned())));
    assert!(third.written.contains_key(&(code, (due + 1) * segment)));
    refused
}

/// A historical execution's closing through `Run::record`.
fn execution(pools: &Pools) -> Vec<String> {
    use crate::execution::{self, Run};
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![
            (CODE.to_vec(), Some(runtime(&["Written"]))),
            (kept("Written", [1; 32]), Some(0_u32.encode())),
        ],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(&chain, directory.path(), pools);
    let mut trie = sp_trie::MemoryDB::<BlakeTwo256>::default();
    let mut root = H256::zero();
    {
        use sp_trie::TrieMut as _;
        let mut writer =
            sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(&mut trie, &mut root)
                .build();
        for (key, value) in chain.storage().top {
            let _ = writer.insert(key.as_slice(), value.as_slice()).unwrap();
        }
    }
    let mut parent = chain.headers[0].clone();
    assert_eq!(root, parent.state_root);
    let backend = execution::Backend::received(Arc::clone(&store), parent.number)
        .unwrap()
        .unwrap()
        .position_nodes(&trie)
        .unwrap();
    let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let first = parent.number + 1;
    let child = b"child".to_vec();
    let mut closings = Vec::new();
    // The first record writes a full Index snapshot at the file boundary; the second, whose
    // changes far exceed the members left, merges that snapshot with its own changes through a
    // reduction and adds the long members; the third removes them in one batch, which a direct
    // merge of the second's snapshot and one run derives.
    for (records, last) in [(0, first + 1), (1, first + 3), (2, first + 5)] {
        let start = parent.number + 1;
        while parent.number < last {
            let number = parent.number + 1;
            let mut block = Block {
                main: vec![(crate::close::tests::system(b"Number"), Some(number.encode()))],
                child: vec![(child.clone(), vec![(b"key".to_vec(), Some(number.encode()))])],
                body: body(number),
            };
            if number == first {
                block.main.push((CODE.to_vec(), Some(runtime(&["Written", "Second"]))));
            }
            if records == 1 {
                members(&mut block, number == first + 2);
            }
            if number == first + 2 || number == first + 4 {
                long_members(&mut block.main, number == first + 2);
            }
            let state = backend
                .state_at(parent.hash(), sc_client_api::backend::TrieCacheContext::Trusted)
                .unwrap();
            let (header, changes) = changes(&state, &store, &parent, block, NewBlockState::Final);
            drop(state);
            // reason: the block that ends its file range records the range, its last segment
            // spilled as it does.
            if store.chain().is_file_range_end(number) {
                let inputs = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
                let recorded = Arc::clone(&inputs);
                crate::probe::tests::once_at(
                    "Recording",
                    |site| matches!(site, crate::probe::Site::Recording(Some(_))),
                    move |site| {
                        let crate::probe::Site::Recording(Some(crate::probe::Seen(run))) = site
                        else {
                            return;
                        };
                        *recorded.lock() =
                            run.records.values().map(|record| record.file.hash()).collect();
                    },
                );
                let hash = header.hash();
                let closed = measured(&store, "execution", &inputs, || {
                    run.apply_raw(hash, changes, StateVersion::V1).unwrap();
                    Some(start..=run.parent())
                })
                .unwrap();
                closings.push(closed);
            } else {
                run.apply_raw(header.hash(), changes, StateVersion::V1).unwrap();
            }
            parent = header;
        }
        if run.parent() == parent.number {
            continue;
        }
        run.spill().unwrap();
        let inputs =
            run.records.values().map(|record| record.file.hash()).collect::<BTreeSet<_>>().into();
        let closed = measured(&store, "execution", &inputs, || {
            run.record().unwrap();
            Some(start..=run.parent())
        })
        .unwrap();
        closings.push(closed);
    }
    let [full, merged, direct] = &closings[..] else { unreachable!("three records") };
    // The execution's commit records every :code it captured: the seed's and the changed one.
    let identities = crate::code::history::tests::identities(&store, 0..=run.parent());
    for (number, names) in
        [(chain.headers[0].number, &["Written"][..]), (first, &["Written", "Second"])]
    {
        assert!(
            identities.contains(&(number, Some(BlakeTwo256::hash(&runtime(names))))),
            "{number}: {identities:?}"
        );
    }
    assert!(
        full.written.keys().any(|(kind, _)| matches!(
            kind,
            Kind::Storage(file::Storage::Snapshot(Entry::Index(_)))
        )),
        "the first record writes an Index snapshot"
    );
    every_kind(merged);
    let _ = merged_index_snapshot(merged);
    let long = merged_index_snapshot(direct);
    removes_paged_long_members(&store, &long);
    let Kind::Storage(file::Storage::Snapshot(entry)) = &long.0 else {
        unreachable!("Index snapshot")
    };
    let changes = Kind::Storage(file::Storage::Changes(entry.clone()));
    let ((_, from), _) = direct
        .written
        .range((changes.clone(), 0)..=(changes.clone(), long.1))
        .next()
        .expect("the direct record's Long changes");
    // One emitted batch is one run, so the previous snapshot and that run are the merge's F
    // inputs.
    assert!(rows(&store, &changes, *from).len() < file::PAGE_ROWS as usize);
    assert!(longest_key(&store, direct) > sizes::IO_BUFFER);
    assert_eq!(
        (merge_files(direct, &long), store.core().scratch_fan_in),
        (2, 2),
        "a direct snapshot merge"
    );
    refusals(&closings)
}

/// Both callers' closings read back none of the files they write.
pub(crate) fn closing_reads_no_written_file() {
    let pools = pools();
    let mut refused = head(&pools);
    refused.extend(execution(&pools));
    assert!(refused.is_empty(), "{}", refused.join("\n"));
}
