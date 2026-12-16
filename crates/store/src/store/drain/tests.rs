pub(crate) mod counts;
mod merkle;

use std::collections::{BTreeMap, BTreeSet};

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, TableHandle as _};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion};

use crate::file::{Chain, Kind, Range, Storage};
use crate::import::history::point::Selected;
use crate::limits;

#[test]
fn segment_rows_drop_sdk_records_at_drain() {
    let chain = crate::store::backend::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let writes: sp_state_machine::StorageCollection = [0x10, 0x20]
        .map(|suffix| ([&[0x42; 32][..], &[suffix]].concat(), Some(vec![suffix; 40])))
        .into();
    let state = store.state().unwrap();
    let mut header = chain.headers[0].clone();
    header.number += 1;
    header.parent_hash = chain.headers[0].hash();
    header.state_root = state
        .storage_root(
            writes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        )
        .0;
    let block = crate::unfinalized::Materialized::try_new(
        &state,
        crate::Unfinalized::new(header, writes, Vec::new(), StateVersion::V1),
    )
    .unwrap();
    assert_eq!(*block.overlay.head().unwrap().main.root(), block.header.state_root);
    let rows = crate::close::segment::entries(
        core::slice::from_ref(&block.changes),
        0,
        |rows, _, runs| Ok(rows + crate::close::segment::rows(runs).count()),
    )
    .unwrap();
    assert_eq!(
        rows,
        block.changes.main().len()
            + block.changes.children().map(|(_, rows)| rows.len()).sum::<usize>(),
        "SDK records end at drain; segments hold only canonical rows"
    );
}

#[test]
fn drain_preserves_every_main_and_child_native_version() {
    let code = crate::import::tests::kept::runtime(false);
    let (_directory, store, _) =
        crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
    let child = ChildInfo::new_default(b"kept");
    let entries =
        [Entry::Main(Entry::of(b"raw").into_owned()), Entry::Child(child.storage_key().into())];
    let keys = [b"raw".as_slice(), b"key".as_slice()];
    {
        let closing = store.closing.lock();
        let mut drained = 0;
        while store.drain(&closing, None).unwrap() {
            drained += 1;
        }
        assert!(drained > 0);
    }
    assert_eq!(store.core.published.load().published.drained(), 4095);
    for (index, (entry, key)) in entries.iter().zip(keys).enumerate() {
        let published = store.core.published.load_full();
        assert_eq!(store.chain().blocks_per_file(), 32);
        // The range's key index names the key's segments.
        let range = crate::state::index::covering(&published.published.indexes, 4064).unwrap();
        let places = range.keys(entry).unwrap().get(key).unwrap();
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        assert!(places.iter().all(|place| crate::close::tests::segment(
            &store,
            &kind,
            place.segment
        )));
        assert_eq!(
            (places.first().unwrap().first, places.last().unwrap().last),
            if index == 0 { (4093, 4095) } else { (4093, 4094) }
        );
        drop(published);
        for block in 4093..=4095 {
            let mut allocated = shukuzo_core::memory::Charge::default();
            let (row, reads) = crate::import::history::point::tests::exact(
                &store.core,
                &store.chain().genesis_hash(),
                entry,
                key,
                block,
                &crate::store::Hold::Work(store.core.lease(block)),
                crate::import::history::point::Provenance::Reported,
                &mut allocated,
            );
            // reason: the child key's deletion at 4094 keeps its row, whose deletion the
            // drained head reports.
            let row = row.unwrap().unwrap();
            assert_eq!(row.block, if index == 0 { block } else { block.min(4094) });
            let expected = if index == 0 {
                Some(StorageBytes::hashed(vec![(block - 4092) as u8; 64]))
            } else if block == 4093 {
                Some(StorageBytes::hashed(vec![1; 64]))
            } else {
                None
            };
            assert_eq!(
                crate::file::storage(row.payload()).unwrap().map(StorageBytes::into_owned),
                expected
            );
            // Every block of the open range, the drained head's included, reads its
            // segment's Keys run: the flat row waits for the range's close.
            assert_eq!(reads.len(), 1, "{block}");
            assert!(allocated.bytes() > 0);
        }
    }
}

/// A file range of N blocks drains into N/32 segments, one per generation, which nothing
/// merges before closing. A key left unwritten in alternate segments' intervals, one written
/// only in the first segment, one deleted and written again in the subsequent range, one first
/// written mid-range and a child key are each read at every block from the latest earlier
/// segment, their ordered changes are exact, and closing merges all N/32 segments at once. No
/// history, alias or commitments table records them.
#[test]
fn unmerged_segments_preserve_selected_history() {
    let interval = limits::SEGMENT_BLOCKS;
    let blocks_per_file = 8 * interval;
    let prefix = [0x1D; 32];
    let key = |index: u8| [prefix.as_slice(), &[index]].concat();
    let child = ChildInfo::new_default(b"child");
    let initial = (0..3).map(|index| (key(index), Some(vec![index; 40]))).collect::<Vec<_>>();
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![
        (None, initial),
        (Some(child.clone()), vec![(b"k".to_vec(), Some(vec![9; 40]))]),
    ]);
    chain.blocks_per_file = blocks_per_file;
    chain.headers[0].number = blocks_per_file - 1;
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![
            (
                None,
                chain
                    .storage()
                    .top
                    .into_iter()
                    .filter(|(key, _)| {
                        !key.starts_with(
                            sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX,
                        )
                    })
                    .map(|(key, value)| (key, Some(value)))
                    .collect(),
            ),
            (Some(child.clone()), vec![(b"k".to_vec(), Some(vec![9; 40]))]),
        ],
        StateVersion::V1,
    );
    assert_eq!(*sdk.root(), chain.headers[0].state_root);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut authorities = store.authority_set();
    let mut parent = chain.headers[0].clone();
    let last = 2 * blocks_per_file + interval + 16;
    let mut states = Vec::new();
    let mut written = BTreeMap::<(bool, Vec<u8>), Vec<(u32, Option<Vec<u8>>)>>::new();
    for number in blocks_per_file..=last {
        let mut main = Vec::new();
        if number < 2 * blocks_per_file
            && ((number - blocks_per_file) / interval).is_multiple_of(2)
            && [3, 17].contains(&(number % interval))
        {
            main.push((key(0), Some(number.to_le_bytes().repeat(10))));
        }
        if number == blocks_per_file + 4 {
            main.push((key(1), Some(vec![0xB1; 40])));
        }
        if number == blocks_per_file + 44 {
            main.push((key(2), None));
        }
        if number == 2 * blocks_per_file + 8 {
            main.push((key(2), Some(vec![0xC2; 40])));
        }
        if number == blocks_per_file + 70 {
            main.push((key(3), Some(vec![0xD3; 40])));
        }
        let mut children = Vec::new();
        if [blocks_per_file + 14, blocks_per_file + 150].contains(&number) {
            children.push((b"k".to_vec(), Some(number.to_le_bytes().repeat(10))));
        }
        for (key, value) in &main {
            written.entry((false, key.clone())).or_default().push((number, value.clone()));
        }
        for (key, value) in &children {
            written.entry((true, key.clone())).or_default().push((number, value.clone()));
        }
        let mut changed = vec![(None, main.clone())];
        if !children.is_empty() {
            changed.push((Some(child.clone()), children.clone()));
        }
        sdk.insert(changed, StateVersion::V1);
        let header = shukuzo_test_support::history::header(number, parent.hash(), *sdk.root());
        let finalized = authorities
            .advance(core::slice::from_ref(&header), Some(&chain.justify(&header)))
            .unwrap()
            .unwrap();
        let child_changes = if children.is_empty() {
            Vec::new()
        } else {
            vec![(child.storage_key().to_vec(), children)]
        };
        {
            let _import = store.import_lock().write();
            store
                .commit(
                    crate::Materialized::try_new(
                        &store.state().unwrap(),
                        crate::Unfinalized::new(
                            header.clone(),
                            main,
                            child_changes,
                            StateVersion::V1,
                        ),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    finalized.justification(),
                )
                .unwrap();
        }
        // reason: draining at every generation's count cut without closing leaves the
        // range's N/32 segments for the reads below.
        if number < 2 * blocks_per_file + interval && (number + 1).is_multiple_of(interval) {
            crate::store::tests::drain(&store);
        }
        states.push((header.clone(), sdk.clone()));
        parent = header;
    }
    let keys = (0..4).map(key).collect::<Vec<_>>();
    let verify = |phase: &str| {
        for (header, expected) in &states {
            let actual = sc_client_api::backend::Backend::state_at(
                &*store,
                header.hash(),
                sc_client_api::backend::TrieCacheContext::Untrusted,
            )
            .unwrap();
            for key in &keys {
                assert_eq!(
                    actual.storage(key).unwrap(),
                    expected.storage(key).unwrap(),
                    "{phase}: block {} key {key:?}",
                    header.number
                );
            }
            assert_eq!(
                actual.child_storage(&child, b"k").unwrap(),
                expected.child_storage(&child, b"k").unwrap(),
                "{phase}: block {} child key",
                header.number
            );
            let args = || {
                let mut args = sp_state_machine::IterArgs::default();
                args.prefix = Some(&prefix);
                args
            };
            assert_eq!(
                actual.pairs(args()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
                expected.pairs(args()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
                "{phase}: block {} pairs",
                header.number
            );
        }
        let state = store.state().unwrap();
        for ((in_child, key), changes) in &written {
            let child = if *in_child { Some(&child) } else { None };
            let core::ops::ControlFlow::Continue(Some(read)) = state
                .storage_changes(
                    child,
                    key,
                    blocks_per_file..=2 * blocks_per_file + interval - 1,
                    || false,
                )
                .unwrap()
            else {
                panic!("{phase}: {key:?} history is held");
            };
            assert_eq!(
                read.map(Result::unwrap).collect::<Vec<_>>(),
                changes
                    .iter()
                    .filter(|(block, _)| *block < 2 * blocks_per_file + interval)
                    .cloned()
                    .collect::<Vec<_>>(),
                "{phase}: {key:?} changes"
            );
        }
    };
    let merkle = Kind::Chain(Chain::Merkle);
    let segments = |published: &crate::store::Published| {
        published
            .catalogue
            .range(&merkle, blocks_per_file..)
            .filter(|(_, kept)| matches!(kept.record().range, Range::Segment(_)))
            .map(|(_, kept)| kept.record().range.blocks())
            .collect::<Vec<_>>()
    };
    let published = store.core.published.load_full();
    assert_eq!(
        segments(&published.published),
        (0..9)
            .map(|at| {
                blocks_per_file + at * interval..=blocks_per_file + (at + 1) * interval - 1
            })
            .collect::<Vec<_>>(),
        "the range's N/32 segments and the subsequent range's first stay unmerged"
    );
    drop(published);
    verify("segments");
    let tables = store
        .core
        .db
        .begin_read()
        .unwrap()
        .list_tables()
        .unwrap()
        .map(|table| table.name().to_owned())
        .filter(|name| {
            name.starts_with("history/")
                || name.starts_with("commitments/")
                || name == "open_aliases"
        })
        .collect::<Vec<_>>();
    assert_eq!(
        tables,
        Vec::<String>::new(),
        "no history, commitments or alias table records segments"
    );
    store.close_all().unwrap();
    let published = store.core.published.load_full();
    assert!(
        segments(&published.published).iter().all(|blocks| *blocks.start() >= 2 * blocks_per_file),
        "closing retires the range's N/32 segments at once"
    );
    drop(published);
    verify("closed range");
}

/// A store over file ranges of `blocks_per_file` blocks bootstrapped at the block before the
/// first range with `writes`, whose blocks commit as finalized GRANDPA-justified imports
/// beside an SDK state that predicts each root.
pub(crate) struct History {
    pub store: std::sync::Arc<crate::Store>,
    pub states: Vec<(shukuzo_core::block::Header, sp_state_machine::InMemoryBackend<BlakeTwo256>)>,
    pub chain: crate::store::tests::Signed,
    pub sdk: sp_state_machine::InMemoryBackend<BlakeTwo256>,
    pub authorities: crate::finality::AuthoritySet,
    pub directory: shukuzo_test_utils::directory::Scratch,
}

impl History {
    pub(crate) fn new(
        blocks_per_file: u32,
        writes: Vec<(Option<ChildInfo>, sp_state_machine::StorageCollection)>,
    ) -> Self {
        Self::kept(blocks_per_file, writes, None)
    }

    /// A history whose store keeps the last `blocks` blocks, or every block.
    pub(crate) fn kept(
        blocks_per_file: u32,
        writes: Vec<(Option<ChildInfo>, sp_state_machine::StorageCollection)>,
        blocks: Option<u32>,
    ) -> Self {
        Self::declaring(blocks_per_file, writes, blocks, None)
    }

    /// A history whose store keeps the last `blocks` blocks, or every block, and whose chain spec
    /// declares `checkpoint` as its `grandpaWarpSyncCheckpoint`.
    pub(crate) fn declaring(
        blocks_per_file: u32,
        writes: Vec<(Option<ChildInfo>, sp_state_machine::StorageCollection)>,
        blocks: Option<u32>,
        checkpoint: Option<serde_json::Value>,
    ) -> Self {
        let mut chain = crate::store::tests::Signed::bootstrapped(writes.clone());
        chain.blocks_per_file = blocks_per_file;
        chain.headers[0].number = blocks_per_file - 1;
        chain.checkpoint = checkpoint;
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let top = chain
            .storage()
            .top
            .into_iter()
            .filter(|(key, _)| {
                !key.starts_with(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            })
            .map(|(key, value)| (key, Some(value)))
            .collect();
        sdk.insert(
            core::iter::once((None, top))
                .chain(writes.into_iter().filter(|(child, _)| child.is_some())),
            StateVersion::V1,
        );
        assert_eq!(*sdk.root(), chain.headers[0].state_root);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), blocks);
        store.close_all().unwrap();
        let authorities = store.authority_set();
        let states = vec![(chain.headers[0].clone(), sdk.clone())];
        Self { store, states, chain, sdk, authorities, directory }
    }

    /// The Merkle values at the committed drained block.
    pub(crate) fn merkle(&self) -> BTreeMap<Vec<u8>, StorageBytes<Vec<u8>>> {
        self.store
            .core
            .published
            .load()
            .published
            .drained_merkle
            .elements()
            .iter()
            .map(|element| (element.key().to_vec(), element.value().into_owned()))
            .collect()
    }

    /// Reads every committed block's `main` keys and `children` keys as the SDK state holds
    /// them.
    pub(crate) fn verify(&self, main: &[Vec<u8>], children: &[(ChildInfo, Vec<u8>)]) {
        for (header, expected) in &self.states {
            let actual = sc_client_api::backend::Backend::state_at(
                &*self.store,
                header.hash(),
                sc_client_api::backend::TrieCacheContext::Untrusted,
            )
            .unwrap();
            for key in main {
                assert_eq!(
                    actual.storage(key).unwrap(),
                    expected.storage(key).unwrap(),
                    "block {} key {key:?}",
                    header.number
                );
            }
            for (child, key) in children {
                assert_eq!(
                    actual.child_storage(child, key).unwrap(),
                    expected.child_storage(child, key).unwrap(),
                    "block {} child key {key:?}",
                    header.number
                );
            }
        }
    }

    /// Commits the next block writing `main` and `children`, finalized by its justification.
    pub(crate) fn commit(
        &mut self,
        main: sp_state_machine::StorageCollection,
        children: Vec<(ChildInfo, sp_state_machine::StorageCollection)>,
    ) -> shukuzo_core::block::Header {
        let header = self.next(&main, &children, Vec::new());
        let finalized = self
            .authorities
            .advance(core::slice::from_ref(&header), Some(&self.chain.justify(&header)))
            .unwrap()
            .unwrap();
        self.commit_finalized(main, children, &finalized);
        header
    }

    /// Commits the next blocks, each writing its `main` rows and carrying its GRANDPA logs,
    /// finalized together by the last one's justification, which `key` signs in set `set_id`.
    pub(crate) fn finalize(
        &mut self,
        blocks: Vec<(
            sp_state_machine::StorageCollection,
            Vec<sp_consensus_grandpa::ConsensusLog<u32>>,
        )>,
        key: &sp_consensus_grandpa::AuthorityPair,
        set_id: u64,
    ) {
        let headers: Vec<_> =
            blocks.iter().map(|(main, logs)| self.next(main, &[], logs.clone())).collect();
        let last = headers.last().unwrap();
        let proof = shukuzo_test_support::justification::justification(
            last,
            core::slice::from_ref(key),
            1,
            set_id,
        )
        .encode();
        let mut finalized =
            vec![self.authorities.advance(&headers, Some(&proof)).unwrap().unwrap()];
        for header in headers[..headers.len() - 1].iter().rev() {
            finalized.push(finalized.last().unwrap().parent(header.clone()).unwrap());
        }
        for ((main, _), finalized) in blocks.into_iter().zip(finalized.iter().rev()) {
            self.commit_finalized(main, Vec::new(), finalized);
        }
    }

    /// This history with its store closed and opened again over its directory.
    pub(crate) fn reopened(self) -> Self {
        let Self { store, states, chain, sdk, authorities, directory } = self;
        drop(store);
        let store = crate::testing::open(
            directory.path(),
            chain.chain(),
            None,
            crate::sync::testing::observed,
        );
        Self { store, states, chain, sdk, authorities, directory }
    }

    /// The next header, writing `main` and `children` over the last state and carrying `logs`,
    /// with the state it leads to.
    fn next(
        &mut self,
        main: &sp_state_machine::StorageCollection,
        children: &[(ChildInfo, sp_state_machine::StorageCollection)],
        logs: Vec<sp_consensus_grandpa::ConsensusLog<u32>>,
    ) -> shukuzo_core::block::Header {
        let parent = self.states.last().unwrap().0.clone();
        self.sdk.insert(
            core::iter::once((None, main.clone()))
                .chain(children.iter().map(|(child, rows)| (Some(child.clone()), rows.clone()))),
            StateVersion::V1,
        );
        let mut header = shukuzo_test_support::history::child(&parent, *self.sdk.root());
        for log in logs {
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                log.encode(),
            ));
        }
        self.states.push((header.clone(), self.sdk.clone()));
        header
    }

    /// Commits `finalized`'s block, which writes `main` and `children`.
    fn commit_finalized(
        &self,
        main: sp_state_machine::StorageCollection,
        children: Vec<(ChildInfo, sp_state_machine::StorageCollection)>,
        finalized: &crate::finality::Finalized,
    ) {
        let _import = self.store.import_lock().write();
        self.store
            .commit(
                crate::Materialized::try_new(
                    &self.store.state().unwrap(),
                    crate::Unfinalized::new(
                        finalized.header().clone(),
                        main,
                        children
                            .into_iter()
                            .map(|(child, rows)| (child.storage_key().to_vec(), rows))
                            .collect(),
                        StateVersion::V1,
                    ),
                )
                .unwrap(),
                shukuzo_test_support::history::empty_body(),
                finalized.justification(),
            )
            .unwrap();
    }
}

/// A small close writes its generation as one packed Changes segment holding one region per
/// written entry and one Merkle segment whose rows at the block before it are the drained
/// Merkle values. No segment holds a row besides the
/// generation's canonical rows, and reads are unchanged.
#[test]
fn small_close_writes_kept_segments() {
    let blocks_per_file = 64;
    let child = ChildInfo::new_default(b"child");
    let first = [[0xA1; 32].as_slice(), &[1]].concat();
    let second = [[0xB2; 32].as_slice(), &[2]].concat();
    let mut history = History::new(
        blocks_per_file,
        vec![(Some(child.clone()), vec![(b"k".to_vec(), Some(vec![9; 40]))])],
    );
    let _ = history.commit(vec![(first.clone(), Some(vec![1; 40]))], Vec::new());
    let _ = history
        .commit(vec![(second.clone(), Some(vec![2; 40])), (first.clone(), None)], Vec::new());
    let _ =
        history.commit(Vec::new(), vec![(child.clone(), vec![(b"k".to_vec(), Some(vec![3; 40]))])]);
    let parent = history.merkle();
    assert!(!parent.is_empty());
    crate::store::tests::drain(&history.store);
    let store = &history.store;
    let changes = |entry: Entry| Kind::Storage(Storage::Changes(entry));
    let entries = [
        (
            Entry::Main(Entry::of(&first).into_owned()),
            vec![
                (first.clone(), blocks_per_file, Some(vec![1; 40])),
                (first.clone(), blocks_per_file + 1, None),
            ],
        ),
        (
            Entry::Main(Entry::of(&second).into_owned()),
            vec![(second.clone(), blocks_per_file + 1, Some(vec![2; 40]))],
        ),
        (
            Entry::Child(child.storage_key().into()),
            vec![(b"k".to_vec(), blocks_per_file + 2, Some(vec![3; 40]))],
        ),
    ];
    let records = store
        .capture()
        .unwrap()
        .records()
        .filter(|crate::testing::RecordEntry { kind: _, from, record: _ }| *from == blocks_per_file)
        .map(|crate::testing::RecordEntry { kind, from: _, record }| (kind.clone(), record.clone()))
        .collect::<BTreeMap<_, _>>();
    let signers = changes(
        crate::import::Occurrence::Signers
            .entry(&crate::close::tests::kept_account_index())
            .unwrap(),
    );
    let hashes = changes(crate::import::Occurrence::Hashes.entry(&Entry::Extrinsics).unwrap());
    let calls = changes(crate::import::Occurrence::Calls.entry(&Entry::Extrinsics).unwrap());
    let indices = [signers, hashes, calls];
    assert_eq!(
        records.keys().cloned().collect::<BTreeSet<_>>(),
        entries
            .iter()
            .map(|(entry, _)| changes(entry.clone()))
            // reason: the child's root is a write to its main-storage key.
            .chain([
                changes(Entry::Main(shukuzo_core::merkle::Key::ChildRoots)),
                Kind::Chain(Chain::Merkle)
            ])
            .chain(indices.iter().cloned())
            .collect::<BTreeSet<_>>(),
        "one region per written entry, the three body indices and one Merkle segment"
    );
    assert!(indices.iter().all(|kind| records[kind].file == records[&indices[0]].file));
    for (kind, record) in &records {
        let blocks = blocks_per_file..=blocks_per_file + 2;
        assert_eq!(
            record.range,
            if indices.contains(kind) { Range::Changes(blocks) } else { Range::Segment(blocks) }
        );
    }
    let segment = records[&changes(entries[0].0.clone())].file;
    let bytes = std::fs::read(store.core.directory.join(segment.name())).unwrap();
    for (entry, expected) in &entries {
        assert_eq!(records[&changes(entry.clone())].file, segment);
        let (_, _, rows) = crate::close::tests::selected_native(
            &bytes,
            Some((&changes(entry.clone()), blocks_per_file)),
        );
        assert_eq!(
            rows.iter()
                .map(|row| (
                    row.key().to_vec(),
                    row.block,
                    crate::file::storage(row.payload()).unwrap().map(|value| value.bytes.to_vec())
                ))
                .collect::<Vec<_>>(),
            *expected,
            "{entry:?}"
        );
    }
    let merkle = records[&Kind::Chain(Chain::Merkle)].file;
    assert_ne!(merkle, segment);
    let bytes = std::fs::read(store.core.directory.join(merkle.name())).unwrap();
    let (_, _, rows) = crate::close::tests::selected_native(
        &bytes,
        Some((&Kind::Chain(Chain::Merkle), blocks_per_file)),
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.block == blocks_per_file - 1)
            .map(|row| {
                let value = crate::file::storage(row.payload()).unwrap().unwrap();
                (row.key().to_vec(), value.into_owned())
            })
            .collect::<BTreeMap<_, _>>(),
        parent,
        "the Merkle segment opens with the drained parent inventory"
    );
    assert!(rows.iter().any(|row| row.block >= blocks_per_file));
    history.verify(&[first, second], &[(child, b"k".to_vec())]);
}

#[test]
fn drain_merges_only_final_spans() {
    let entry = crate::close::tests::kept_account_index();
    let [events, keys, signers] = [
        crate::import::Occurrence::Events,
        crate::import::Occurrence::Keys,
        crate::import::Occurrence::Signers,
    ]
    .map(|family| Kind::Storage(Storage::Changes(family.entry(&entry).unwrap())));
    let run = |apart: bool| {
        let code = crate::close::tests::kept_event_runtime("Events");
        let mut history = History::new(
            64,
            vec![(None, vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))])],
        );
        for _ in 64..96 {
            let _ = history.commit(Vec::new(), Vec::new());
        }
        let held = apart.then(|| {
            crate::store::tests::drain(&history.store);
            let published = history.store.core.published.load();
            let kept = published.published.catalogue.get(&(keys.clone(), 65)).unwrap();
            kept.held(&history.store.chain().genesis_hash(), &keys).owned()
        });
        for _ in 96..128 {
            let _ = history.commit(Vec::new(), Vec::new());
        }
        let store = &history.store;
        drain_frozen(store);
        let published = store.core.published.load();
        let file = |kind: &Kind, first| {
            let mut rows = published.published.catalogue.range(kind, 64..);
            let (_, kept) = rows.next().unwrap();
            assert_eq!(kept.record().range, Range::Changes(first..=127));
            assert!(rows.next().is_none());
            kept.record().file
        };
        // Keys begin after the imported state's first history point.
        let state = file(&keys, 65);
        let bodies = file(&signers, 64);
        assert_eq!(file(&events, 64), state);
        assert_ne!(state, bodies);
        drop(published);
        if let Some(pin) = held {
            let path = store.core.directory.join(pin.file().name());
            let _ = store.prune().unwrap();
            assert!(path.exists());
            assert_eq!(pin.region().unwrap().0.region().domain().blocks(), 65..=95);
            drop(pin);
            let _ = store.prune().unwrap();
            assert!(!path.exists());
        }
        (state, bodies)
    };
    assert_eq!(run(true), run(false));
}

/// A drain writes its generations' kept segments only: no flat row or other page of the state
/// database, which keeps the state after the last applied range. The range's close writes each
/// key's newest version, its block and the range to the key's flat row once, in one commit.
#[test]
fn drain_writes_only_its_segment() {
    let blocks_per_file = 64;
    let first = [[0xA1; 32].as_slice(), &[1]].concat();
    let second = [[0xB2; 32].as_slice(), &[2]].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    for number in blocks_per_file..2 * blocks_per_file {
        let key = if number % 2 == 0 { &first } else { &second };
        let _ =
            history.commit(vec![(key.clone(), Some(number.to_le_bytes().repeat(10)))], Vec::new());
    }
    let store = &history.store;
    let rows = || {
        let read = store.core.state.begin_read().unwrap();
        [&first, &second].map(|key| {
            crate::state::flat::tests::fact(&read, crate::state::flat::MAIN, key.as_slice())
                .map(|fact| (fact.value.map(|value| value.bytes), fact.block, fact.runs))
        })
    };
    let state = store.core.writes.database("state");
    let before = (state.database_bytes.get(), state.flushed.get());
    crate::store::tests::drain(store);
    crate::store::tests::drain(store);
    assert_eq!(store.core.published.load().published.drained(), 2 * blocks_per_file - 1);
    assert_eq!(rows(), [None, None], "the drain wrote flat rows");
    assert_eq!(
        (state.database_bytes.get(), state.flushed.get()),
        before,
        "the drain wrote the state database"
    );
    store.close_all().unwrap();
    let range = |key: &[u8]| {
        let published = store.core.published.load();
        let kept = published
            .published
            .catalogue
            .get(&(
                Kind::Storage(Storage::Changes(Entry::Main(Entry::of(key).into_owned()))),
                blocks_per_file,
            ))
            .unwrap();
        (kept.record().file, kept.record().range.clone())
    };
    let (file, blocks) = range(&first);
    assert_eq!(blocks, Range::Changes(blocks_per_file..=2 * blocks_per_file - 1));
    assert_eq!(range(&second).0, file);
    assert_eq!(
        rows(),
        [2 * blocks_per_file - 2, 2 * blocks_per_file - 1].map(|block| Some((
            Some(block.to_le_bytes().repeat(10)),
            block,
            vec![core::ops::RangeInclusive::new(1, 1)]
        ))),
        "the close writes each key's newest version"
    );
    assert_eq!(state.flushed.get(), before.1 + 1, "the range applies in one commit");
    history.verify(&[first, second], &[]);
}

/// The heap a small close's segment writer holds beyond the outputs it returns, with `keys`
/// distinct keys written over four blocks in one main and one child entry.
fn segment_scratch(keys: u32) -> usize {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let rows = |block: u32| {
        (0..keys)
            .filter(|key| key % 4 == block - 1)
            .map(|key| ([&[0x10_u8; 32][..], &key.to_be_bytes()].concat(), Some(vec![7_u8; 64])))
            .collect::<Vec<_>>()
    };
    let blocks = (1..=4)
        .map(|number| {
            std::sync::Arc::new(
                crate::changes::Changes::try_new(
                    number,
                    StateVersion::V1,
                    rows(number),
                    vec![(b"child".to_vec(), rows(number))],
                    &[],
                )
                .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let parent = crate::verify::tests::materialize(
        &BTreeMap::new(),
        &mut shukuzo_core::memory::Charge::default(),
    )
    .unwrap();
    let (written, peak) =
        crate::tests::allocated(|| crate::close::segment::write(&store, &blocks, &parent).unwrap());
    let retained = usize::try_from(crate::tests::live()).unwrap();
    assert_eq!(written.len(), 3);
    drop(written);
    peak - retained
}

/// A small close streams its blocks' rows into both segments: the heap its writers hold
/// beyond their outputs stays within the paged writer's fixed workspace at 1,000 and at
/// 80,000 keys; its dictionary sample stops growing at its cap.
#[test]
fn segment_writing_scratch_does_not_grow_with_rows() {
    let workspace = crate::file::raw::paged::write::tests::WORKSPACE;
    for keys in [1_000, 80_000] {
        let scratch = segment_scratch(keys);
        println!("segment scratch keys={keys} scratch={scratch} workspace={workspace}");
        assert!(scratch <= workspace, "{keys} keys: {scratch} > {workspace}");
    }
}

/// One physical segment holds several entries' regions; after the range merge replaces them
/// all, a State that held the segment still reads through it, and pruning unlinks it once
/// that State ends.
#[test]
fn merge_unlinks_a_shared_segment_after_its_last_reader() {
    let blocks_per_file = 64;
    let first = [[0xA1; 32].as_slice(), &[1]].concat();
    let second = [[0xB2; 32].as_slice(), &[2]].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    for number in blocks_per_file..2 * blocks_per_file {
        let key = if number % 2 == 0 { &first } else { &second };
        let _ =
            history.commit(vec![(key.clone(), Some(number.to_le_bytes().repeat(10)))], Vec::new());
    }
    crate::store::tests::drain(&history.store);
    crate::store::tests::drain(&history.store);
    let store = &history.store;
    let segment = {
        let published = store.core.published.load();
        let held = |key: &[u8]| {
            published
                .published
                .catalogue
                .get(&(
                    Kind::Storage(Storage::Changes(Entry::Main(Entry::of(key).into_owned()))),
                    blocks_per_file,
                ))
                .map(|kept| kept.record().file)
        };
        let segment = held(&first).expect("the small close writes the first key's region");
        assert_eq!(held(&second), Some(segment), "both regions share one segment");
        segment
    };
    let path = store.core.directory.join(segment.name());
    let (header, expected) = history.states[2].clone();
    let state = sc_client_api::backend::Backend::state_at(
        &**store,
        header.hash(),
        sc_client_api::backend::TrieCacheContext::Untrusted,
    )
    .unwrap();
    store.close_all().unwrap();
    assert!(
        !store
            .core
            .published
            .load()
            .published
            .catalogue
            .iter()
            .any(|(_, kept)| kept.record().file == segment)
    );
    assert!(path.exists(), "the held State keeps the segment");
    assert_eq!(state.storage(&first).unwrap(), expected.storage(&first).unwrap());
    drop(state);
    let _ = store.prune().unwrap();
    assert!(!path.exists(), "pruning unlinks the segment after its last reader");
    history.verify(&[first, second], &[]);
}

/// The file start, or none for the flat row, and the written block `select` chooses for
/// `key` at `block`.
fn selected(store: &crate::Store, key: &[u8], block: u32) -> Option<(Option<u32>, u32)> {
    let entry = Entry::Main(Entry::of(key).into_owned());
    let published = store.core.published.load_full();
    let mut reads = Vec::new();
    crate::import::history::point::select(
        &crate::import::history::point::Lookup {
            core: &store.core,
            tables: &published,
            catalogue: &published.published.catalogue,
            indexes: &published.published.indexes,
            blocks_per_file: store.chain().blocks_per_file(),
        },
        &crate::import::history::point::EntryKey { entry: &entry, key },
        block,
        &mut shukuzo_core::memory::Charge::default(),
        Some(&mut reads),
        either::Either::Right(crate::import::history::point::Seed::files(
            &published.published,
            &entry,
            block,
        )),
    )
    .unwrap()
    .map(|selected| match selected {
        Selected::File {
            source: crate::import::history::point::Catalogued { key: (_, from), held: _ },
            written,
            keys: _,
        } => (Some(*from), written),
        Selected::Flat { row: _, written, snapshot: _ } => (None, written),
        Selected::Held { opened: _, written: _, chosen: _ } => unreachable!("no selection is held"),
    })
}

/// Two unapplied file ranges, the closing one and the open one, each held as kept segments
/// with a key index. A point read takes the greatest place starting at or before its block,
/// whose version precedes every later place's, in the newest range holding the key; it gets
/// no flat row. An inline version at offset 10 and one at 40, in successive segments, read
/// at 35 answer 10. Arrays behave alike. A key only the closing range holds is found there.
#[test]
fn indexed_points_select_the_greatest_place_at_or_before_their_block() {
    let blocks_per_file = 64;
    let key = |tag: u8| [[tag; 32].as_slice(), b"k"].concat();
    let (inline, array, closing, flat) = (key(0x11), key(0x22), key(0x33), key(0x44));
    let mut history = History::new(blocks_per_file, Vec::new());
    // The head stays inside the open range: completing it would pass the closing one.
    for number in blocks_per_file..3 * blocks_per_file - 1 {
        let offset = number - blocks_per_file;
        let mut main = Vec::new();
        if [10, 40].contains(&offset) {
            main.push((inline.clone(), Some(number.to_le_bytes().repeat(4))));
        }
        if (0..16).contains(&offset) || (40..56).contains(&offset) {
            main.push((array.clone(), Some(number.to_le_bytes().repeat(4))));
        }
        if offset == 5 {
            main.push((closing.clone(), Some(vec![5; 16])));
        }
        if offset == 90 {
            main.push((flat.clone(), Some(vec![6; 16])));
        }
        let _ = history.commit(main, Vec::new());
        if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
            crate::store::tests::drain(&history.store);
        }
    }
    let store = &history.store;
    let first = blocks_per_file;
    assert_eq!(store.core.published.load().published.drained(), 2 * first + 31);
    assert_eq!(
        store.core.published.load().published.indexes.keys().copied().collect::<Vec<_>>(),
        vec![first, 2 * first],
        "the closing and the open range are indexed"
    );
    assert_eq!(selected(store, &inline, first + 35), Some((Some(first), first + 10)));
    assert_eq!(selected(store, &inline, first + 40), Some((Some(first + 32), first + 40)));
    assert_eq!(selected(store, &array, first + 35), Some((Some(first), first + 15)));
    assert_eq!(selected(store, &array, first + 45), Some((Some(first + 32), first + 45)));
    assert_eq!(selected(store, &closing, 2 * first + 20), Some((Some(first), first + 5)));
    let loaded = store.core.published.load();
    let index = &loaded.published.indexes[&first];
    let entry = Entry::Main(Entry::of(&array).into_owned());
    assert!(index.place(&entry, &array, first + 35).unwrap().array.is_some());
    // Provenance: a key written in the open range takes its version and write block from the
    // index, for a point and for a scan.
    let entry = Entry::Main(Entry::of(&flat).into_owned());
    let (row, _) = crate::import::history::point::tests::exact(
        &store.core,
        &store.chain().genesis_hash(),
        &entry,
        &flat,
        2 * first + 31,
        &crate::store::Hold::Work(store.core.lease(2 * first + 31)),
        crate::import::history::point::Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert_eq!(row.unwrap().unwrap().block, first + 90);
    let (rows, _) = crate::import::history::point::tests::read(
        store,
        crate::import::history::point::Request {
            entry,
            block: 2 * first + 31,
            prefix: vec![0x44; 32],
            limit: crate::import::history::point::Limit { rows: 16, bytes: 1 << 20 },
            provenance: crate::import::history::point::Provenance::Reported,
            admit: shukuzo_core::memory::Charge::default(),
        },
    )
    .unwrap();
    let rows = rows.unwrap();
    assert_eq!(rows.iter().map(|row| row.block).collect::<Vec<_>>(), vec![first + 90]);
    history.verify(&[inline, array, closing, flat], &[]);
}

/// A key no indexed range holds is read below them from its flat row, which reports the
/// write's block.
#[test]
fn indexed_misses_fall_to_the_row() {
    let blocks_per_file = 64;
    let key = [[0x55; 32].as_slice(), b"k"].concat();
    let other = [[0x66; 32].as_slice(), b"k"].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    for number in blocks_per_file..2 * blocks_per_file {
        let main = if number == blocks_per_file + 5 {
            vec![(key.clone(), Some(vec![5; 16]))]
        } else {
            Vec::new()
        };
        let _ = history.commit(main, Vec::new());
        if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
            crate::store::tests::drain(&history.store);
        }
    }
    history.store.close_all().unwrap();
    // The head stays inside the open range: completing it would pass the closing one.
    for number in 2 * blocks_per_file..4 * blocks_per_file - 1 {
        let _ =
            history.commit(vec![(other.clone(), Some(number.to_le_bytes().to_vec()))], Vec::new());
        if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
            crate::store::tests::drain(&history.store);
        }
    }
    let store = &history.store;
    assert_eq!(
        store.core.published.load().published.indexes.keys().copied().collect::<Vec<_>>(),
        vec![2 * blocks_per_file, 3 * blocks_per_file]
    );
    assert_eq!(selected(store, &key, 3 * blocks_per_file + 20), Some((None, blocks_per_file + 5)));
    history.verify(&[key, other], &[]);
}

/// An open over two indexed ranges, the first drained whole and left unclosed and the second
/// drained past it, builds the drained tries from both key indexes, the later range's version
/// winning: a key the applied state holds that the second range removes, a key the first range
/// writes and the second removes, and a key the second writes and then removes leave the root
/// the header's, which the open checks, and every block reads as before the reopen.
#[test]
fn an_open_builds_the_drained_tries_from_two_unapplied_ranges() {
    let blocks_per_file = 64;
    let (gone, transient) = (b"gone".to_vec(), b"transient".to_vec());
    let writes = |number: u32| {
        let mut main = vec![(b"n".to_vec(), Some(number.to_le_bytes().repeat(10)))];
        if number == blocks_per_file + 5 {
            main.push((gone.clone(), Some(vec![5; 40])));
        }
        if number == 2 * blocks_per_file + 5 {
            main.extend([(b"early".to_vec(), None), (gone.clone(), None)]);
        }
        if number == 2 * blocks_per_file + 7 {
            main.push((transient.clone(), Some(vec![7; 40])));
        }
        if number == 2 * blocks_per_file + 10 {
            main.push((transient.clone(), None));
        }
        main.sort();
        main
    };
    let mut history =
        History::new(blocks_per_file, vec![(None, vec![(b"early".to_vec(), Some(vec![0; 40]))])]);
    // reason: the closing thread drains no further than a range awaiting its close; draining
    // here past the unclosed range leaves both ranges indexed above the applied state.
    for number in blocks_per_file..2 * blocks_per_file + 40 {
        let _ = history.commit(writes(number), Vec::new());
        if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
            crate::store::tests::drain(&history.store);
        }
    }
    let published = history.store.core.published.load();
    assert_eq!(published.published.view.applied, blocks_per_file - 1);
    assert_eq!(
        published.published.indexes.keys().copied().collect::<Vec<_>>(),
        [blocks_per_file, 2 * blocks_per_file]
    );
    drop(published);
    let keys =
        [b"n".as_slice(), b"early", gone.as_slice(), transient.as_slice()].map(<[u8]>::to_vec);
    history.verify(&keys, &[]);
    let history = history.reopened();
    assert_eq!(
        history.store.core.published.load().published.drained(),
        2 * blocks_per_file + limits::SEGMENT_BLOCKS - 1
    );
    history.verify(&keys, &[]);
}

/// States captured before a drain, before an index extension and before the recording of a
/// range's file each read their own versions after all three.
#[test]
fn captured_states_read_their_versions_across_index_changes() {
    let blocks_per_file = 64;
    let key = [[0x77; 32].as_slice(), b"k"].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    let mut captured = Vec::new();
    let capture = |history: &History, at: usize| {
        let (header, expected) = &history.states[at];
        let state = sc_client_api::backend::Backend::state_at(
            &*history.store,
            header.hash(),
            sc_client_api::backend::TrieCacheContext::Untrusted,
        )
        .unwrap();
        (state, expected.storage(&key).unwrap())
    };
    for number in blocks_per_file..2 * blocks_per_file + 8 {
        let _ =
            history.commit(vec![(key.clone(), Some(number.to_le_bytes().repeat(3)))], Vec::new());
        if number == blocks_per_file + 31 {
            captured.push(capture(&history, 10));
            crate::store::tests::drain(&history.store);
        }
        if number == 2 * blocks_per_file - 1 {
            captured.push(capture(&history, 40));
            crate::store::tests::drain(&history.store);
        }
    }
    for (state, expected) in &captured {
        assert_eq!(state.storage(&key).unwrap(), *expected, "after the drains");
    }
    assert!(history.store.core.published.load().published.indexes.contains_key(&blocks_per_file));
    captured.push(capture(&history, 50));
    history.store.close_all().unwrap();
    assert!(!history.store.core.published.load().published.indexes.contains_key(&blocks_per_file));
    for (state, expected) in &captured {
        assert_eq!(state.storage(&key).unwrap(), *expected, "after the range's recording");
    }
    drop(captured);
    history.verify(&[key], &[]);
}

/// The Array pages and `ArrayIndex` of each held Changes file of `key`'s entry from block
/// `from`, with its range.
fn array_sections(store: &crate::Store, key: &[u8], from: u32) -> Vec<(Range, Vec<u8>, Vec<u8>)> {
    let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(key).into_owned())));
    let published = store.core.published.load_full();
    published
        .published
        .catalogue
        .range(&kind, from..)
        .map(|(_, kept)| {
            let pin = kept.held(&store.chain().genesis_hash(), &kind);
            let reader = pin.sized().unwrap();
            let sections = reader.sections();
            let bytes = std::fs::read(store.core.directory.join(pin.file().name())).unwrap();
            let section =
                |at: usize| bytes[sections[at].start as usize..sections[at].end as usize].to_vec();
            (kept.record().range.clone(), section(2), section(3))
        })
        .collect()
}

/// A run eligible for an array by its count, tag and length, whose array would exceed the
/// 4,092 bytes a page holds alone, stays in the inline run: 1 MiB values at sixteen blocks
/// of a segment read back exactly from the segment, through its key index, and from the
/// range file the merge writes, through its flat row's ranges.
#[test]
fn oversized_eligible_runs_stay_inline_with_1_mib_values() {
    let blocks_per_file = 64;
    let key = [[0x5C; 32].as_slice(), b"large"].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    // reason: the SDK's in-memory reference copies its trie for every committed block, so
    // the large versions are the range's last sixteen blocks.
    for number in blocks_per_file..2 * blocks_per_file {
        let main = if number >= blocks_per_file + 48 {
            vec![(key.clone(), Some(vec![number as u8; 1 << 20]))]
        } else {
            Vec::new()
        };
        let _ = history.commit(main, Vec::new());
        if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
            crate::store::tests::drain(&history.store);
        }
    }
    let store = &history.store;
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let place = *store.core.published.load().published.indexes[&blocks_per_file]
        .place(&entry, &key, 2 * blocks_per_file - 1)
        .unwrap();
    assert_eq!(
        (place.segment, place.first, place.last),
        (blocks_per_file + 32, blocks_per_file + 48, 2 * blocks_per_file - 1)
    );
    assert!(place.array.is_none(), "the run stays inline");
    let held = array_sections(store, &key, blocks_per_file);
    assert!(
        held.len() == 1
            && matches!(held[0].0, Range::Segment(_))
            && held[0].1.is_empty()
            && held[0].2.is_empty(),
        "one segment holds the key, with no array"
    );
    history.verify(core::slice::from_ref(&key), &[]);
    history.store.close_all().unwrap();
    let held = array_sections(&history.store, &key, blocks_per_file);
    assert!(
        held.len() == 1
            && held[0].0 == Range::Changes(blocks_per_file..=2 * blocks_per_file - 1)
            && held[0].1.is_empty()
            && held[0].2.is_empty(),
        "the range file holds the key with no array"
    );
    assert_eq!(
        selected(&history.store, &key, 2 * blocks_per_file - 2),
        Some((Some(blocks_per_file), 2 * blocks_per_file - 2)),
        "the range file's version, through the block's range's Keys before the row"
    );
    history.verify(&[key], &[]);
}

/// Closed-range predecessor: one key's arrays at offsets 0-31 and 48-63 of a range, with no
/// inline version. Read at 40, the later array starts after the block, so the earlier one
/// answers with its last version, at offset 31: through the key index before closing,
/// through the range's Keys after closing, and after reopening, with no row.
#[test]
fn closed_range_reads_skip_an_array_starting_after_their_block() {
    let blocks_per_file = 64;
    let key = [[0x6D; 32].as_slice(), b"k"].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    for number in blocks_per_file..2 * blocks_per_file {
        let offset = number - blocks_per_file;
        let main = if !(32..48).contains(&offset) {
            vec![(key.clone(), Some(number.to_le_bytes().repeat(2)))]
        } else {
            Vec::new()
        };
        let _ = history.commit(main, Vec::new());
        if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
            crate::store::tests::drain(&history.store);
        }
    }
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let places = {
        let published = history.store.core.published.load();
        let index = &published.published.indexes[&blocks_per_file];
        [blocks_per_file + 31, 2 * blocks_per_file - 1]
            .map(|block| *index.place(&entry, &key, block).unwrap())
    };
    assert_eq!(
        places.map(|place| (place.first, place.last, place.array.is_some())),
        [
            (blocks_per_file, blocks_per_file + 31, true),
            (blocks_per_file + 48, 2 * blocks_per_file - 1, true)
        ],
        "two arrays and no inline version"
    );
    assert_eq!(
        selected(&history.store, &key, blocks_per_file + 40),
        Some((Some(blocks_per_file), blocks_per_file + 31)),
        "the key index"
    );
    history.store.close_all().unwrap();
    assert!(!history.store.core.published.load().published.indexes.contains_key(&blocks_per_file));
    assert_eq!(
        selected(&history.store, &key, blocks_per_file + 40),
        Some((Some(blocks_per_file), blocks_per_file + 31)),
        "the block's range's Keys, before the row"
    );
    let history = history.reopened();
    assert_eq!(
        selected(&history.store, &key, blocks_per_file + 40),
        Some((Some(blocks_per_file), blocks_per_file + 31)),
        "after reopening"
    );
    history.verify(&[key], &[]);
}

/// Drains every generation frozen at a segment or file boundary, as the node's drain does,
/// freezing none early.
pub(crate) fn drain_frozen(store: &crate::Store) {
    let closing = store.closing.lock();
    while store.drain(&closing, None).unwrap() {}
}

// An ArrayIndex row: length, decoded length, CRC32C, segment, first slot.
const ROW: usize = 4 + 2 + 4 + 4 + 4;

/// A file range's Changes file copies its kept segments' array pages byte for byte in
/// segment order, and their `ArrayIndex` rows with only each row's segment moved to its
/// segment in the range.
#[test]
fn range_file_copies_segment_array_pages() {
    let interval = limits::SEGMENT_BLOCKS;
    let blocks_per_file = 4 * interval;
    let hot = [[0x3A_u8; 32].as_slice(), b"hot"].concat();
    let cold = [[0x3A_u8; 32].as_slice(), b"cold"].concat();
    let mut history = History::new(blocks_per_file, Vec::new());
    for number in blocks_per_file..2 * blocks_per_file {
        let mut main = vec![(hot.clone(), Some(number.to_le_bytes().repeat(4)))];
        if number.is_multiple_of(3) {
            main.push((cold.clone(), Some(vec![number as u8; 40])));
        }
        let _ = history.commit(main, Vec::new());
        drain_frozen(&history.store);
    }
    let store = &history.store;
    let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&hot).into_owned())));
    // Each held file of the entry from the first block of the range: its range, domain, Array
    // pages and ArrayIndex rows.
    let arrays = || {
        let published = store.core.published.load_full();
        published
            .published
            .catalogue
            .range(&kind, blocks_per_file..=2 * blocks_per_file - 1)
            .map(|(_, kept)| {
                let pin = kept.held(&store.chain().genesis_hash(), &kind);
                let reader = pin.sized().unwrap();
                let sections = reader.sections();
                let bytes = std::fs::read(store.core.directory.join(pin.file().name())).unwrap();
                let section = |at: usize| {
                    bytes[sections[at].start as usize..sections[at].end as usize].to_vec()
                };
                (kept.record().range.clone(), reader.domain(), section(2), section(3))
            })
            .collect::<Vec<_>>()
    };
    let segments = arrays();
    assert_eq!(segments.len(), 4);
    assert!(
        segments.iter().all(|(range, _, pages, rows)| matches!(range, Range::Segment(_))
            && !pages.is_empty()
            && !rows.is_empty()),
        "every kept segment holds the hot key's array"
    );
    store.close_all().unwrap();
    let [(range, domain, pages, rows)] = <[_; 1]>::try_from(arrays()).unwrap();
    assert_eq!(range, Range::Changes(blocks_per_file..=2 * blocks_per_file - 1));
    assert_eq!(
        pages,
        segments.iter().flat_map(|(_, _, pages, _)| pages.iter().copied()).collect::<Vec<_>>(),
        "the range file's Array pages are the segments' stored frames"
    );
    let expected = segments
        .iter()
        .flat_map(|(_, from, _, rows)| {
            let shift = from.first / interval - domain.first / interval;
            rows.chunks(ROW).flat_map(move |row| {
                let segment = u32::from_le_bytes(row[10..14].try_into().unwrap()) + shift;
                [&row[..10], segment.to_le_bytes().as_slice(), &row[14..]].concat()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(rows, expected, "only each ArrayIndex row's segment moves");
}

/// W42: a file range's files are a function of its blocks. Two stores commit the same
/// blocks; one drains each generation as it freezes, the other only once its next commit
/// would wait, with a reopen within the range. Their files of every kind are equal.
#[test]
fn closing_twice_writes_equal_identities() {
    let interval = limits::SEGMENT_BLOCKS;
    let blocks_per_file = 4 * interval;
    let child = ChildInfo::new_default(b"child");
    let key = |name: &[u8]| [[0x4B_u8; 32].as_slice(), name].concat();
    let (hot, cold, gone, large) = (key(b"hot"), key(b"cold"), key(b"gone"), key(b"large"));
    // `Kept.Written` entries, which the bootstrapped runtime's metadata indexes by
    // `AccountId32`.
    let account = |id: u8| {
        [frame_decode::storage::encode_storage_key_prefix("Kept", "Written").as_slice(), &[id; 32]]
            .concat()
    };
    let bootstrap = vec![
        (
            None,
            vec![(
                sp_storage::well_known_keys::CODE.to_vec(),
                Some(crate::import::tests::kept::runtime(false)),
            )],
        ),
        (Some(child.clone()), vec![(b"k".to_vec(), Some(vec![9; 40]))]),
    ];
    let writes = |number: u32| {
        let mut main = vec![(hot.clone(), Some(number.to_le_bytes().repeat(4)))];
        if number.is_multiple_of(3) {
            main.push((cold.clone(), Some(vec![number as u8; 40])));
        }
        match number % 4 {
            0 => main.push((gone.clone(), Some(vec![number as u8; 8]))),
            2 => main.push((gone.clone(), None)),
            _ => {}
        }
        if number.is_multiple_of(7) {
            main.push((large.clone(), Some(vec![number as u8; 100_000])));
        }
        match number % 16 {
            0 => main.push((account(1), Some(number.to_le_bytes().to_vec()))),
            5 => main.push((account(2), Some(number.to_le_bytes().to_vec()))),
            11 => main.push((account(2), None)),
            _ => {}
        }
        main.sort();
        let children = if number.is_multiple_of(5) {
            vec![(child.clone(), vec![(b"k".to_vec(), Some(number.to_le_bytes().repeat(10)))])]
        } else {
            Vec::new()
        };
        (main, children)
    };
    let mut eager = History::new(blocks_per_file, bootstrap.clone());
    let mut late = History::new(blocks_per_file, bootstrap);
    for number in blocks_per_file..2 * blocks_per_file {
        let (main, children) = writes(number);
        let _ = eager.commit(main.clone(), children.clone());
        drain_frozen(&eager.store);
        // The late store drains a generation only once the next commit would wait for it.
        {
            let closing = late.store.closing.lock();
            while !late.store.overlay.read().admitted(1).unwrap() {
                assert!(late.store.drain(&closing, None).unwrap());
            }
        }
        let _ = late.commit(main, children);
        if number == blocks_per_file + 70 {
            late = late.reopened();
        }
    }
    drain_frozen(&late.store);
    eager.store.close_all().unwrap();
    late.store.close_all().unwrap();
    // reason: the catalogue lists the derived Index files that serving leaves out.
    let files = |store: &crate::Store| {
        store
            .core
            .published
            .load_full()
            .published
            .catalogue
            .iter()
            .map(|((kind, from), kept)| (kind.clone(), *from, kept.record().file))
            .collect::<Vec<_>>()
    };
    let written = files(&eager.store);
    assert_eq!(files(&late.store), written);
    // Every physical kind closed in the range; the file bytes by kind are reported to compare
    // file formats.
    let mut bytes = BTreeMap::<&str, u64>::new();
    let mut counted = BTreeSet::new();
    for (kind, _, file) in written.iter().filter(|(_, from, _)| *from >= blocks_per_file) {
        let class = match kind {
            Kind::Storage(Storage::Changes(Entry::Extrinsics)) => "bodies",
            Kind::Storage(
                Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_)),
            ) => "index",
            Kind::Storage(Storage::Changes(_)) => "changes",
            Kind::Storage(Storage::Snapshot(_)) => "snapshots",
            Kind::Chain(Chain::Merkle) => "merkle",
            Kind::Chain(Chain::Block) => "block",
        };
        let file_bytes = if counted.insert(file.hash()) { file.bytes() } else { 0 };
        *bytes.entry(class).or_default() += file_bytes;
    }
    assert_eq!(
        bytes.keys().copied().collect::<Vec<_>>(),
        ["block", "bodies", "changes", "index", "merkle", "snapshots"],
        "the range closed a file of every kind: {written:?}"
    );
    eprintln!(
        "file bytes by kind over the {blocks_per_file} blocks from {blocks_per_file}: {bytes:?}"
    );
}

/// A reproducible mix of inserts, overwrites and removals in main and two child keyspaces.
#[test]
fn head_matches_sdk_across_seeded_random_history() {
    let mut history = History::new(32, Vec::new());
    let children = [ChildInfo::new_default(b"space"), ChildInfo::new_default(b"alias")];
    let mut random = 0x06F3_7CB9_u32;
    for block in 0_u8..96 {
        let version = if block < 16 { StateVersion::V0 } else { StateVersion::V1 };
        let [main, child, alias] = core::array::from_fn(|space| {
            let mut changes = BTreeMap::new();
            for _ in 0_u8..12 {
                random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let slot = u8::try_from(random >> 27_u32).unwrap();
                let path = if space == 0 { b"space".as_slice() } else { &[] };
                let key = [path, &[slot]].concat();
                let length = if random & 8 == 0 { 8 } else { 64 };
                let value = if random & 3 == 0 { None } else { Some(vec![slot ^ block; length]) };
                let _ = changes.insert(key, value);
            }
            changes
        });
        let main = main.into_iter().collect::<Vec<_>>();
        let children_rows = [
            (children[0].clone(), child.into_iter().collect::<Vec<_>>()),
            (children[1].clone(), alias.into_iter().collect()),
        ];
        history.sdk.insert(
            core::iter::once((None, main.clone())).chain(
                children_rows.iter().map(|(child, rows)| (Some(child.clone()), rows.clone())),
            ),
            version,
        );
        let parent = &history.states.last().unwrap().0;
        let header = shukuzo_test_support::history::child(parent, *history.sdk.root());
        let proof = history.chain.justify(&header);
        let _import = history.store.import_lock().write();
        let materialized = crate::Materialized::try_new(
            &history.store.state().unwrap(),
            crate::Unfinalized::new(
                header.clone(),
                main,
                children_rows
                    .into_iter()
                    .map(|(child, rows)| (child.storage_key().to_vec(), rows))
                    .collect(),
                version,
            ),
        )
        .unwrap();
        history
            .store
            .commit(materialized, shukuzo_test_support::history::empty_body(), Some(&proof))
            .unwrap();
        drop(_import);
        history.store.close_all().unwrap();
        let disk = sc_client_api::backend::Backend::state_at(
            &*history.store,
            header.hash(),
            sc_client_api::backend::TrieCacheContext::Untrusted,
        )
        .unwrap();
        let oracle = &history.sdk;
        assert_eq!(disk.merkle().unwrap().root(), *oracle.root(), "block {block}");
        history.states.push((header, oracle.clone()));
        for slot in 0..32_u8 {
            let key = [b"space".as_slice(), &[slot]].concat();
            assert_eq!(disk.storage(&key).unwrap(), oracle.storage(&key).unwrap());
            for info in &children {
                assert_eq!(
                    disk.child_storage(info, &[slot]).unwrap(),
                    oracle.child_storage(info, &[slot]).unwrap()
                );
            }
        }
    }
}
