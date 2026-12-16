use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::collections::BTreeSet;
use std::sync::Arc;

use frame_decode::storage;
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
use scale_info::TypeInfo as _;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::crypto::AccountId32;
use sp_state_machine::Backend as _;

use crate::import::Occurrence;
use crate::store::tests::finalization;

#[test]
fn index_preparation_refuses_foreign_history_and_non_index_entries_without_writes() {
    let chain = crate::store::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let foreign_directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let foreign = chain.open(foreign_directory.path(), None);
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = head.header().number..=head.header().number;
    let index =
        Entry::Index(scale_info::Path { segments: vec!["example".into(), "AccountId".into()] });
    let history = Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: BTreeSet::from([index.clone()]),
                    blocks: blocks.clone(),
                }],
                None,
            )
            .unwrap(),
    );
    let foreign_history = Arc::new(
        foreign
            .history(
                &head,
                &[crate::import::Requested {
                    entries: BTreeSet::from([index.clone()]),
                    blocks: blocks.clone(),
                }],
                None,
            )
            .unwrap(),
    );
    let budget = Arc::new(Budget::try_new(1 << 20).unwrap());
    let before = (finalization::snapshot(&store), finalization::snapshot(&foreign));
    let published = (store.core().published.load_full(), foreign.core().published.load_full());
    for (capture, entry) in
        [(foreign_history, index.clone()), (Arc::clone(&history), Entry::Extrinsics)]
    {
        let calls = AtomicUsize::new(0);
        let error = store
            .prepare_lookup(
                capture,
                entry,
                Occurrence::Keys,
                blocks.clone(),
                &[&[]],
                &budget,
                &|| {
                    let _ = calls.fetch_add(1, Ordering::Relaxed);
                    true
                },
            )
            .unwrap_err();
        assert!(matches!(error, crate::StoreError::InvalidSource), "{error}");
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!((finalization::snapshot(&store), finalization::snapshot(&foreign)), before);
        assert!(Arc::ptr_eq(&store.core().published.load_full(), &published.0));
        assert!(Arc::ptr_eq(&foreign.core().published.load_full(), &published.1));
        assert_eq!(budget.remaining(), budget.limit());
    }
    let error = store
        .prepare_lookup(history, index, Occurrence::Keys, blocks, &[&[]], &budget, &|| false)
        .unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert_eq!((finalization::snapshot(&store), finalization::snapshot(&foreign)), before);
    assert_eq!(budget.remaining(), budget.limit());
}

fn account(number: u32) -> Vec<u8> {
    let mut account = vec![0x71; 32];
    account[..4].copy_from_slice(&number.to_be_bytes());
    account
}

struct Captured {
    directory: shukuzo_test_utils::directory::Scratch,
    store: Arc<crate::Store>,
    history: Arc<crate::import::History>,
    entry: Entry,
    blocks: core::ops::RangeInclusive<u32>,
    budget: Arc<Budget>,
}

fn captured(first: u32, count: u32) -> Captured {
    let code = crate::import::tests::kept::runtime(false);
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut parent = chain.headers[0].clone();
    for number in 2..=first + count - 1 {
        let key = [
            storage::encode_storage_key_prefix("Kept", "Written").as_slice(),
            account(number).as_slice(),
        ]
        .concat();
        let (mut header, mut writes) = chain.child(&store, &parent, (&key, 0_u32.encode()), &[]);
        if first == 3 && matches!(number, 4 | 5) {
            let repeated = [
                storage::encode_storage_key_prefix("Kept", "Written").as_slice(),
                account(3).as_slice(),
            ]
            .concat();
            writes.push((repeated, if number == 5 { Some(0_u32.encode()) } else { None }));
            header.state_root = store
                .state_at(parent.hash(), TrieCacheContext::Untrusted)
                .unwrap()
                .storage_root(
                    writes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    sp_storage::StateVersion::V1,
                )
                .0;
        }
        crate::store::tests::import(&store, &header, writes, Vec::new(), NewBlockState::Final)
            .unwrap();
        parent = header;
        if number % chain.blocks_per_file == chain.blocks_per_file - 1 {
            store.close_all().unwrap();
        }
    }
    store.close_all().unwrap();
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = first..=first + count - 1;
    let entry = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let history = Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: BTreeSet::from([entry.clone()]),
                    blocks: blocks.clone(),
                }],
                Some(&budget),
            )
            .unwrap(),
    );
    Captured { directory, store, history, entry, blocks, budget }
}

fn prepared(
    first: u32,
    count: u32,
) -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<crate::Store>,
    crate::import::index::prepare::Index,
    Arc<Budget>,
) {
    let Captured { directory, store, history, entry, blocks, budget } = captured(first, count);
    let index = store
        .prepare_lookup(history, entry, Occurrence::Keys, blocks, &[&[]], &budget, &|| true)
        .unwrap();
    (directory, store, index, budget)
}

#[test]
fn prepared_prefix_rows_materialize_one_hit_and_no_miss_with_bounded_files() {
    let Captured { directory: _directory, store, history, entry, blocks: _, budget } =
        captured(33, 256);
    let descriptors = store.core().open_files.get();
    let closed = store
        .prepare_lookup(
            Arc::clone(&history),
            entry.clone(),
            Occurrence::Keys,
            33..=287,
            &[&[]],
            &budget,
            &|| true,
        )
        .unwrap();
    let closed_hashes = closed
        .files()
        .map(|(kind, range)| {
            let kind = crate::file::Kind::Storage(kind.clone());
            closed.source(&kind, *range.start()).unwrap().0.record().file.hash()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(closed_hashes.len(), 8);
    assert_eq!(store.core().open_files.get(), descriptors);
    drop(closed);

    let mut admit = Charge::default();
    let active = || true;
    // The eight closed file ranges through block 287; block 288 is open and held in memory.
    for (count, files) in [(1, 1), (16, 1), (256, 8)] {
        let index = store
            .prepare_lookup(
                Arc::clone(&history),
                entry.clone(),
                Occurrence::Keys,
                33..=33 + count - 1,
                &[&[]],
                &budget,
                &|| true,
            )
            .unwrap();
        assert_eq!(index.files().count(), files, "blocks={count}");
        let source = Entry::Main(
            Entry::of(&storage::encode_storage_key_prefix("Kept", "Written")).into_owned(),
        );
        let key = (account(33), &source, account(33)).encode();
        let bytes = key.len() + 5;
        for (prefix, expected) in [(account(33).encode(), 1), (account(u32::MAX).encode(), 0)] {
            let iterator = {
                let temporary = prefix.clone();
                index.rows(&temporary, 1, &mut admit, &active).unwrap()
            };
            let (rows, allocations) = crate::tests::allocations_of(bytes, || {
                iterator.collect::<Result<Vec<_>, _>>().unwrap()
            });
            assert_eq!(rows.len(), expected, "blocks={count}");
            assert_eq!(
                allocations, expected,
                "one native candidate buffer per hit, blocks={count}"
            );
            if let Some(row) = rows.first() {
                assert_eq!(row.key(), key);
                assert_eq!(row.block, 33);
                assert_eq!(row.payload(), [1, 0, 0, 0, 0]);
            }
        }
        assert!(Arc::ptr_eq(&index.history(), &history));
    }
}

#[test]
fn prepared_prefix_rows_refuse_limits_admission_and_cancellation_without_truncation() {
    let (_directory, _store, index, budget) = prepared(3, 4);
    let before = budget.remaining();
    let mut admit = Charge::default();
    let active = || true;
    let mut rows = index.rows(&[], 1, &mut admit, &active).unwrap();
    let _ = rows.next().unwrap().unwrap();
    assert_eq!(rows.next().unwrap().unwrap_err().kind(), crate::ErrorKind::Exhausted);
    assert!(rows.next().is_none());
    drop(rows);
    assert_eq!(budget.remaining(), before);
    assert!(
        index.rows(&account(u32::MAX).encode(), 0, &mut admit, &active).unwrap().next().is_none()
    );
    let mut rows = index.rows(&account(3).encode(), 0, &mut admit, &active).unwrap();
    assert_eq!(rows.next().unwrap().unwrap_err().kind(), crate::ErrorKind::Exhausted);
    drop(rows);
    let error = index
        .rows(&[1, 2], 4, &mut Arc::new(Budget::try_new(1).unwrap()).charge(0).unwrap(), &|| true)
        .err()
        .unwrap();
    assert_eq!(error.kind(), crate::ErrorKind::Exhausted, "{error}");
    let active = AtomicBool::new(true);
    let running = || active.load(Ordering::Relaxed);
    let mut rows = index.rows(&[], 4, &mut admit, &running).unwrap();
    let _ = rows.next().unwrap().unwrap();
    active.store(false, Ordering::Relaxed);
    let error = rows.next().unwrap().unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert!(rows.next().is_none());
    drop(rows);
    assert_eq!(budget.remaining(), before);
}

#[test]
fn prepared_prefix_rows_release_partial_reservations_on_external_refusal() {
    let (_directory, store, captured, _) = prepared(3, 4);
    let ceiling = Arc::new(AtomicUsize::new(64 << 20));
    let allowed = Arc::clone(&ceiling);
    let prepared = Arc::new(
        Budget::with_reservation(64 << 20, move |used| {
            if used > allowed.load(Ordering::Relaxed) {
                return Err(MemoryError::Reservation(Box::new(std::io::Error::other(
                    "prepared read refused",
                ))));
            }
            Ok(())
        })
        .unwrap(),
    );
    let index = store
        .prepare_lookup(
            captured.history(),
            captured.entry().clone(),
            Occurrence::Keys,
            captured.blocks(),
            &[&[]],
            &prepared,
            &|| true,
        )
        .unwrap();
    let before = prepared.remaining();
    let prefix = account(3).encode();
    ceiling.store(prepared.limit() - before + prefix.len(), Ordering::Relaxed);

    let maximum = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&maximum);
    let reader = Arc::new(
        Budget::with_reservation(64 << 20, move |used| {
            let _ = observed.fetch_max(used, Ordering::Relaxed);
            Ok(())
        })
        .unwrap(),
    );
    let mut retained = reader.charge(7).unwrap();
    let mut rows = index.rows(&prefix, 1, &mut retained, &|| true).unwrap();
    let error = rows.next().unwrap().unwrap_err();
    let crate::StoreError::MemoryAdmission(cause) = error else {
        panic!("original reservation cause: {error}")
    };
    assert_eq!(
        cause.downcast_ref::<std::io::Error>().unwrap().to_string(),
        "prepared read refused"
    );
    assert!(rows.next().is_none());
    assert!(maximum.load(Ordering::Relaxed) > 7 + prefix.len());
    assert_eq!(reader.remaining(), reader.limit() - 7 - prefix.len());
    assert_eq!(prepared.remaining(), before - prefix.len());
    drop(rows);
    assert_eq!(retained.bytes(), 7);
    assert_eq!(reader.remaining(), reader.limit() - 7);
    assert_eq!(prepared.remaining(), before);
}

#[test]
fn prepared_prefix_rows_keep_their_selected_files_after_catalogue_removal() {
    let (_directory, store, index, _budget) = prepared(3, 4);
    let write = store.core().db.begin_write().unwrap();
    let mut published = store.core().facts();
    for (kind, range) in index.files() {
        let kind = crate::file::Kind::Storage(kind.clone());
        let source = index.source(&kind, *range.start()).unwrap().0;
        let key = (kind, *source.record().range.blocks().start());
        let _ = write.open_table(crate::store::FILES).unwrap().remove(&key).unwrap();
        published.remove(&key);
    }
    store.commit_flushed(write, published).unwrap();
    let reader = Arc::new(
        Budget::with_reservation(1 << 24, move |_| {
            assert!(
                store.core().files.try_write().is_some(),
                "native reading holds no catalogue lock"
            );
            Ok(())
        })
        .unwrap(),
    );
    let rows = index
        .rows(&account(3).encode(), 16, &mut reader.charge(0).unwrap(), &|| true)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| { (row.block, crate::file::storage(row.payload()).unwrap().is_some(),) })
            .collect::<BTreeSet<_>>(),
        [(3, true), (4, false), (5, true)].into()
    );
}

fn native_prepared(
    rows: &[crate::file::Row],
    blocks: core::ops::RangeInclusive<u32>,
) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>, crate::import::Index, Arc<Budget>)
{
    let (directory, store, mut index, budget) = prepared(3, 4);
    let physical = Occurrence::Keys.entry(index.entry()).unwrap();
    let kind = crate::file::Storage::Changes(physical);
    let file_kind = crate::file::Kind::Storage(kind.clone());
    let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
    let file = crate::file::write_test(
        output.as_file_mut(),
        store.pending().unwrap().path(),
        store.chain(),
        &file_kind,
        &crate::file::Range::Changes(2..=5),
        rows,
        32 << 20,
    )
    .unwrap();
    let _ = output.persist(store.core().directory.join(file.name())).unwrap();
    let record = crate::file::tests::record(&store, file, &file_kind, 2);
    let kept = {
        let _files = store.core().files.read();
        crate::pin::Kept::try_new(store.core(), &(file_kind.clone(), 2), record).unwrap()
    };
    index.catalogue = crate::store::Catalogue::new_sync();
    index.catalogue.insert((file_kind, 2), kept);
    index.kinds[0].open = None;
    index.kinds[0].tail = Vec::new();
    index.blocks = blocks;
    (directory, store, index, budget)
}

#[test]
fn prepared_prefix_rows_cancel_during_an_empty_version_search() {
    let prefix = storage::encode_storage_key_prefix("Kept", "Written");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let source = (0..512)
        .flat_map(|number| {
            let key = (account(number), &entry, account(number)).encode();
            [
                crate::file::raw::storage(&key, 2, Some(StorageBytes::inline(&[])), 32 << 20)
                    .unwrap(),
                crate::file::raw::storage(&key, 5, None, 32 << 20).unwrap(),
            ]
        })
        .collect::<Vec<_>>();
    let (_directory, _store, index, budget) = native_prepared(&source, 3..=3);
    let checks = AtomicUsize::new(0);
    let active = || checks.fetch_add(1, Ordering::Relaxed) < 5;
    let mut admit = Charge::default();
    let remaining = budget.remaining();
    let mut rows = index.rows(&[], 1, &mut admit, &active).unwrap();
    let error = rows.next().unwrap().unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert!(
        checks.load(Ordering::Relaxed) < 16,
        "cancellation stops during the empty search instead of scanning all 512 runs"
    );
    assert!(rows.next().is_none());
    drop(rows);
    assert_eq!(budget.remaining(), remaining);
}

#[test]
fn prepared_prefix_rows_materialize_without_searching_later_runs() {
    let prefix = storage::encode_storage_key_prefix("Kept", "Written");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let first = (account(0), &entry, account(0)).encode();
    let mut source = vec![
        crate::file::raw::storage(&first, 3, Some(StorageBytes::inline(&[])), 32 << 20).unwrap(),
    ];
    source.extend((1..=512).flat_map(|number| {
        let key = (account(number), &entry, account(number)).encode();
        [
            crate::file::raw::storage(&key, 2, Some(StorageBytes::inline(&[])), 32 << 20).unwrap(),
            crate::file::raw::storage(&key, 5, None, 32 << 20).unwrap(),
        ]
    }));
    let (_directory, _store, index, budget) = native_prepared(&source, 3..=3);
    let checks = AtomicUsize::new(0);
    let limit = AtomicUsize::new(usize::MAX);
    let active = || checks.fetch_add(1, Ordering::Relaxed) < limit.load(Ordering::Relaxed);
    let mut admit = Charge::default();
    let remaining = budget.remaining();
    let mut rows = index.rows(&[], 2, &mut admit, &active).unwrap();
    let row = rows.next().unwrap().unwrap();
    let after_first = checks.load(Ordering::Relaxed);
    assert!(
        after_first < 16,
        "materializing the selected row does not scan later runs: {after_first} checks"
    );
    assert_eq!(row.key(), first);
    assert_eq!(row.block, 3);
    limit.store(after_first + 2, Ordering::Relaxed);
    let error = rows.next().unwrap().unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert!(
        checks.load(Ordering::Relaxed) < after_first + 16,
        "the next search stops promptly on cancellation"
    );
    assert!(rows.next().is_none());
    drop((row, rows));
    assert_eq!(budget.remaining(), remaining);
}

#[test]
fn prepared_prefix_rows_admit_the_output_key_before_copying() {
    let prefix = storage::encode_storage_key_prefix("Kept", "Written");
    let member = account(2);
    let suffix = vec![0x33_u8; 4 << 20];
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let key = (member.as_slice(), &entry, suffix.as_slice()).encode();
    let key_bytes = key.len();
    let source =
        crate::file::raw::storage(&key, 2, Some(StorageBytes::inline(&[])), 32 << 20).unwrap();
    let allocation_sizes = [key_bytes, source.bytes()];
    let (_directory, store, index, budget) = native_prepared(&[source], 2..=2);
    let (kind, _) = index.files().next().unwrap();
    let kind = crate::file::Kind::Storage(kind.clone());
    let (source, _) = index.source(&kind, *index.blocks().start()).unwrap();
    let pin = source.held(&store.chain().genesis_hash(), &kind);
    let (region, opening) = pin.region().unwrap();
    let workspace = pin.region_bytes(&region).unwrap();
    let pages = pin.into_region(&region, opening, workspace).unwrap();
    let mut cursor = crate::file::raw::paged::rows::KeyRows::new(pages, index.blocks(), None);
    let cursor_bytes = cursor.key_scan_bytes().unwrap();
    let required = cursor.required().unwrap().unwrap();
    drop(cursor);
    assert!(cursor_bytes <= workspace, "the cursor retains no separate key");
    let slots = (crate::import::index::prepare::ROW_SLOTS - 1) * size_of::<crate::file::Row>();
    let allowance = workspace + (required - cursor_bytes) + slots - 1;
    let held = budget.charge(budget.remaining() - allowance).unwrap();
    let mut admit = Charge::default();
    let active = || true;
    let mut rows = index.rows(&[], 1, &mut admit, &active).unwrap();
    let (answer, copies) =
        crate::tests::allocations_of_each(allocation_sizes, || rows.next().unwrap());
    assert_eq!(copies, [0, 0], "the row is admitted before allocating its buffer");
    assert_eq!(answer.unwrap_err().kind(), crate::ErrorKind::Exhausted);
    assert!(rows.next().is_none());
    drop(rows);
    assert_eq!(budget.remaining(), allowance);
    drop(held);
    let remaining = budget.remaining();
    let exact = allowance + 1;
    let held = budget.charge(remaining - exact).unwrap();
    let mut admit = budget.charge(0).unwrap();
    let mut rows = index.rows(&[], 1, &mut admit, &active).unwrap();
    let (answer, copies) =
        crate::tests::allocations_of_each(allocation_sizes, || rows.next().unwrap());
    let row = answer.unwrap();
    assert_eq!(copies, [0, 1], "the key is copied only into the returned row");
    assert_eq!(row.key().len(), key_bytes);
    assert_eq!(budget.remaining(), 0);
    drop((row, rows));
    assert_eq!(admit.bytes(), required - cursor_bytes + slots);
    assert_eq!(budget.remaining(), workspace);
    drop((admit, held));
    assert_eq!(budget.remaining(), remaining);
}

#[test]
fn lookups_before_the_start_refuse_as_unavailable() {
    let code = crate::import::tests::kept::runtime(false);
    let (_directory, store, _) =
        crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
    assert_eq!(store.core().published.load().published.complete, Some(4091));
    let head = store.finalized(None).unwrap().unwrap();
    let index = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let lookups = [
        (Occurrence::Keys, 4093..=4095),
        (Occurrence::Events, 4093..=4095),
        (Occurrence::Signers, 4093..=4095),
        (Occurrence::Keys, 4092..=4095),
        (Occurrence::Keys, 4091..=4095),
        (Occurrence::Events, 4091..=4095),
        (Occurrence::Keys, 4090..=4095),
        (Occurrence::Events, 4090..=4095),
    ];
    assert_eq!(
        crate::import::index::tests::lookup_outcomes(&store, &head, &index, &lookups),
        [
            "Keys 4093..=4095: 6 rows",
            "Events 4093..=4095: Source InvalidIndexInput { block: 4093, input: Event(None), cause: UnsupportedMetadata }",
            "Signers 4093..=4095: 2 rows",
            "Keys 4092..=4095: Unavailable MissingParentState { block: 4092 }",
            "Keys 4091..=4095: Unavailable MissingParentState { block: 4091 }",
            "Events 4091..=4095: Unavailable MissingCode { block: 4090 }",
            "Keys 4090..=4095: Unavailable MissingParentState { block: 4090 }",
            "Events 4090..=4095: Unavailable MissingCode { block: 4089 }",
        ]
    );
}

#[test]
fn owned_cursor_steps_across_closed_and_open_pieces_and_releases_on_drop() {
    let Captured { directory: _directory, store, history, entry, blocks: _, budget } =
        captured(33, 256);
    let index = store
        .prepare_lookup(history, entry, Occurrence::Keys, 33..=288, &[&[]], &budget, &|| true)
        .unwrap();
    let before = budget.remaining();
    let admit = budget.charge(0).unwrap();
    let mut cursor = index.cursor_in(Occurrence::Keys, 33..=288, &[], usize::MAX, &admit).unwrap();
    let mut blocks = Vec::new();
    let mut piece_end = index.piece_end(Occurrence::Keys, 33, 288).unwrap();
    assert_eq!(piece_end, 63);
    assert_eq!(index.piece_start(Occurrence::Keys, 33, 288).unwrap(), 288);
    assert_eq!(index.piece_start(Occurrence::Keys, 33, 287).unwrap(), 256);
    while let Some(row) = cursor.advance(&index, &admit) {
        let (row, _charge) = row.unwrap();
        blocks.push(row.block);
        if blocks.len() == 2 {
            // Pausing mid-scan keeps the cursor alive with its charge, then dropping releases all.
            piece_end = row.block;
            break;
        }
    }
    assert_eq!(blocks.len(), 2);
    assert!(piece_end >= 33);
    assert!(budget.remaining() < before);
    drop(cursor);
    assert_eq!(admit.bytes(), 0);
    assert_eq!(budget.remaining(), before);
}
