use std::sync::Arc;

use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};

use crate::file::{Kind, Range, Storage};
use crate::state::kept::Publication;
use crate::store::backend::tests::Signed;
use crate::{BlockTrie, Store, StoreError};

fn key(tag: u8) -> Vec<u8> {
    [[0x42; 32].as_slice(), &[tag]].concat()
}

pub(crate) fn opened(store: &Store, header: &Header) -> BlockTrie {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap()
}

fn value(state: &BlockTrie, child: Option<&ChildInfo>, key: &[u8]) -> Option<Vec<u8>> {
    match child {
        Some(child) => state.child_storage(child, key),
        None => state.storage(key),
    }
    .unwrap()
}

pub(crate) fn child(store: &Store, parent: &Header, branch: u8) -> Header {
    let number = parent.number + 1;
    let reverted: [Option<&[u8]>; 8] =
        [Some(&[0]), Some(&[1]), Some(&[0]), None, None, Some(&[]), Some(&[]), Some(&[0])];
    let mut main: StorageCollection = vec![
        (key(0), Some([number.to_le_bytes().as_slice(), &[branch]].concat())),
        (key(1), reverted[number as usize % reverted.len()].map(<[u8]>::to_vec)),
    ];
    if number.is_multiple_of(5) {
        main.push((
            key(2),
            if !number.is_multiple_of(10) { Some(vec![number as u8; 40]) } else { None },
        ));
    }
    let info = ChildInfo::new_default(b"changes");
    let parent_state = opened(store, parent);
    let rows = || main.iter().map(|(key, value)| (key.as_slice(), value.as_deref()));
    let root = parent_state
        .full_storage_root(rows(), core::iter::once((&info, rows())), StateVersion::V1)
        .0;
    let header = Header {
        number,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: shukuzo_test_support::history::digest(u64::from(number)),
    };
    let children = vec![(info.storage_key().to_vec(), main.clone())];
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    crate::store::backend::tests::update_storage(&mut operation, main, children, StateVersion::V1)
        .unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    header
}

pub(crate) fn headers(store: &Store, first: &Header, last: u32) -> Vec<Header> {
    let mut headers = vec![first.clone()];
    while headers.last().unwrap().number < last {
        headers.push(child(store, headers.last().unwrap(), 0));
    }
    headers
}

fn assert_history(store: &Store, headers: &[Header]) {
    let first = opened(store, &headers[0]);
    let last = opened(store, headers.last().unwrap());
    let info = ChildInfo::new_default(b"changes");
    let blocks = headers[0].number + 1..=headers.last().unwrap().number;
    for namespace in [None, Some(&info)] {
        for tag in 0..4 {
            let key = key(tag);
            let initial = value(&first, namespace, &key);
            let mut previous = initial.clone();
            let mut expected = Vec::new();
            for header in &headers[1..] {
                let current = value(&opened(store, header), namespace, &key);
                if current != previous {
                    expected.push((header.number, current.clone()));
                    previous = current;
                }
            }
            let versions = last.storage_changes(namespace, &key, blocks.clone()).unwrap().unwrap();
            let mut previous = initial;
            let mut actual = Vec::new();
            for version in versions {
                let (number, current) = version.unwrap();
                let at = &headers[(number - headers[0].number) as usize];
                assert_eq!(current, value(&opened(store, at), namespace, &key));
                if current != previous {
                    actual.push((number, current.clone()));
                    previous = current;
                }
            }
            assert_eq!(actual, expected, "namespace {namespace:?}, key {tag}");
        }
    }
}

#[test]
fn key_changes_equal_point_reads_across_storage_and_forks() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    let directory = tempfile::tempdir().unwrap();
    let store = chain.open(directory.path(), None);
    let headers = headers(&store, &chain.headers[0], 99);
    let mut fork = headers[..=68].to_vec();
    for _ in 0..2 {
        fork.push(child(&store, fork.last().unwrap(), 1));
    }
    assert_ne!(headers.last().unwrap().hash(), fork.last().unwrap().hash());
    assert_history(&store, &headers);
    assert_history(&store, &fork);
    for (first, last) in [(1, 34), (35, 66)] {
        let route = headers[first..=last].iter().collect::<Vec<_>>();
        crate::store::backend::tests::finalize(
            &store,
            &route,
            chain.justify(headers.get(last).unwrap()),
            Vec::new(),
        )
        .unwrap();
        store.close_all().unwrap();
        assert_history(&store, &headers);
        assert_history(&store, &fork);
    }
    let published = store.core().published.load_full();
    assert!(published.published.catalogue.iter().any(|(_, kept)| {
        matches!(&kept.record().range, Range::Changes(blocks) if blocks.contains(&63))
    }));
    assert!(published.published.catalogue.iter().any(|(_, kept)| {
        matches!(&kept.record().range, Range::Segment(blocks) if blocks.contains(&95))
    }));
}

#[test]
fn key_changes_survive_closing_between_versions() {
    let chain = Signed::new();
    let directory = tempfile::tempdir().unwrap();
    let store = chain.open(directory.path(), None);
    let headers = headers(&store, &chain.headers[0], 63);
    let route = headers[1..].iter().collect::<Vec<_>>();
    crate::store::backend::tests::finalize(
        &store,
        &route,
        chain.justify(headers.last().unwrap()),
        Vec::new(),
    )
    .unwrap();
    let key = key(0);
    let state = opened(&store, headers.last().unwrap());
    let expected = headers[1..]
        .iter()
        .map(|header| (header.number, value(&opened(&store, header), None, &key)))
        .collect::<Vec<_>>();
    let mut versions = state.storage_changes(None, &key, 30..=63).unwrap().unwrap();
    let mut actual = vec![versions.next().unwrap().unwrap()];
    store.close_all().unwrap();
    actual.extend(versions.by_ref().map(Result::unwrap));
    assert!(versions.next().is_none());
    assert_eq!(actual, expected);
}

#[test]
fn key_changes_open_disjoint_segments_only_when_reached() {
    let directory = tempfile::tempdir().unwrap();
    let key = key(0);
    let value = vec![7; 30 << 10];
    let sources = 8_u32;
    let interval = crate::limits::SEGMENT_BLOCKS;
    let first = sources * interval;
    let store = crate::state::kept::tests::segments(
        directory.path(),
        sources,
        vec![(key.clone(), Some(b"base".to_vec()))],
        |_, first| {
            [first, first + 2]
                .map(|block| {
                    crate::close::tests::change(
                        crate::generation::KeyRef::Storage { child: None, key: &key },
                        block,
                        Some(StorageBytes::inline(&value)),
                    )
                    .unwrap()
                })
                .into()
        },
    );
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let publication = Publication::new(store.core(), store.core().published.load_full());
    let mut cursor = crate::state::versions::VersionCursor::try_new(
        &publication,
        &store.chain().genesis_hash(),
        first,
        &entry,
        &key,
        first..=first + sources * interval - 1,
    )
    .unwrap();
    for source in 0..sources {
        for block in [first + source * interval, first + source * interval + 2] {
            assert_eq!(cursor.next().unwrap(), Some(block));
            assert!(
                cursor.rows.len() <= 1,
                "block {block}: {} readers retain disjoint segment workspaces",
                cursor.rows.len()
            );
            let mut actual = None;
            cursor.read(block, &mut actual).unwrap();
            assert_eq!(actual, Some(Some(value.clone())));
        }
    }
    assert_eq!(cursor.next().unwrap(), None);
    assert!(cursor.rows.is_empty());
}

#[test]
fn key_changes_merge_overlapping_regions_in_block_order() {
    let key = key(0);
    let mut chain = Signed::bootstrapped(vec![(None, vec![(key.clone(), Some(b"base".to_vec()))])]);
    chain.blocks_per_file = 64;
    let directory = tempfile::tempdir().unwrap();
    let store = chain.open(directory.path(), None);
    chain.finalize_through(&store, 63);
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let kind = Kind::Storage(Storage::Changes(entry.clone()));
    for (blocks, written) in [(32..=63, [32_u32, 60]), (40..=47, [40, 45])] {
        let rows = written.map(|block| {
            crate::file::raw::storage(&key, block, Some(StorageBytes::inline(&[block as u8])), 8192)
                .unwrap()
        });
        let _ = crate::import::tests::points::record(&store, &kind, Range::Changes(blocks), &rows);
    }
    let published = store.core().published.load_full();
    let genesis = store.chain().genesis_hash();
    let total = 1 << 20;
    let cursor = |published: &Arc<crate::store::Committed>, budget: &Arc<Budget>| {
        let publication =
            Publication::new(store.core(), Arc::clone(published)).charged(Some(budget));
        crate::state::versions::VersionCursor::try_new(
            &publication,
            &genesis,
            chain.blocks_per_file,
            &entry,
            &key,
            32..=63,
        )
        .unwrap()
    };
    let cold_record = crate::inventory::tests::written(
        &store,
        &kind,
        Range::Changes(32..=63),
        &[(&key, 32, Some(&[99]))],
    );
    let mut cold = store.core().facts();
    cold.insert(store.core(), &(kind, 32), &cold_record).unwrap();
    let cold = Arc::new(store.core().opened(cold).unwrap());
    let opened = store.core().shared.open_files.count().get();
    let left = Arc::new(Budget::try_new(total).unwrap().while_active(|| false));
    let Err(StoreError::QueryClosed) = cursor(&cold, &left).next() else {
        panic!("a file opened for a caller that has left")
    };
    assert_eq!(store.core().shared.open_files.count().get(), opened);
    let budget = Arc::new(Budget::try_new(total).unwrap());
    let mut charged = cursor(&published, &budget);
    let mut held = Vec::new();
    for block in [32, 40, 45, 60] {
        assert_eq!(charged.next().unwrap(), Some(block));
        held.push(total - budget.remaining());
        let mut actual = None;
        charged.read(block, &mut actual).unwrap();
        assert_eq!(actual, Some(Some(vec![block as u8])));
    }
    assert!(held[0] > 0 && held[1] > held[0], "each open file is charged: {held:?}");
    assert_eq!(charged.next().unwrap(), None);
    assert!(charged.rows.is_empty());
    assert_eq!(budget.remaining(), total);
    let tight_budget = Arc::new(Budget::try_new(held[0]).unwrap());
    let mut tight = cursor(&published, &tight_budget);
    assert_eq!(tight.next().unwrap(), Some(32));
    let mut actual = None;
    let Err(StoreError::InsufficientMemory) = tight.read(32, &mut actual) else {
        panic!("a row read beyond its budget")
    };
}

#[test]
fn late_versions_take_only_their_span() {
    let directory = tempfile::tempdir().unwrap();
    let key = sp_storage::well_known_keys::CODE.to_vec();
    let sources = 8_u32;
    let interval = crate::limits::SEGMENT_BLOCKS;
    let first = sources * interval;
    let last = first + sources * interval - 1;
    let store =
        crate::state::kept::tests::segments(directory.path(), sources, Vec::new(), |_, _| {
            Vec::new()
        });
    let published = store.core().published.load_full();
    let publication = Publication::new(store.core(), Arc::clone(&published));
    let late = last - 2..=last;
    assert_eq!(
        crate::state::versions::drained(&published.published, &late)
            .map(core::ops::RangeInclusive::into_inner)
            .collect::<Vec<_>>(),
        [(last + 1 - interval, last)],
        "a late span takes only its own segment"
    );
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let point = crate::import::history::point::EntryKey { entry: &entry, key: &key };
    let found = crate::import::history::point::flat(
        &published,
        &point,
        &mut shukuzo_core::memory::Charge::default(),
    )
    .unwrap();
    assert!(matches!(found, Some(crate::state::flat::Kept::Head(_))));
    let genesis = store.chain().genesis_hash();
    let mut cursor = crate::state::versions::VersionCursor::try_new(
        &publication,
        &genesis,
        first,
        &entry,
        &key,
        late,
    )
    .unwrap();
    assert_eq!(cursor.next().unwrap(), None);
}
