use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use shukuzo_core::merkle::{Entry, StorageBytes};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use scale_info::TypeInfo as _;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use sp_core::crypto::AccountId32;

#[test]
fn index_preparation_refuses_foreign_history_and_non_index_entries_without_writes() {
    use crate::store::tests::Signed;
    use crate::store::tests::finalization::snapshot;

    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let foreign_directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let foreign = chain.open(foreign_directory.path(), None);
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = head.header().number..=head.header().number;
    let history = Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested { entries: None, blocks: blocks.clone() }],
                None,
            )
            .unwrap(),
    );
    let foreign_history = Arc::new(
        foreign
            .history(
                &head,
                &[crate::import::Requested { entries: None, blocks: blocks.clone() }],
                None,
            )
            .unwrap(),
    );
    let index =
        Entry::Index(scale_info::Path { segments: vec!["example".into(), "AccountId".into()] });
    let budget = Arc::new(Budget::new(1 << 20).unwrap());
    let before = (snapshot(&store), snapshot(&foreign));
    let published = (store.core().published.load_full(), foreign.core().published.load_full());
    for (capture, entry) in
        [(foreign_history, index.clone()), (Arc::clone(&history), Entry::Extrinsics)]
    {
        let calls = AtomicUsize::new(0);
        let error = store
            .prepare_lookup(
                capture,
                entry,
                super::Occurrence::Keys,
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
        assert_eq!((snapshot(&store), snapshot(&foreign)), before);
        assert!(Arc::ptr_eq(&store.core().published.load_full(), &published.0));
        assert!(Arc::ptr_eq(&foreign.core().published.load_full(), &published.1));
        assert_eq!(budget.remaining(), budget.limit());
    }
    let error = store
        .prepare_lookup(history, index, super::Occurrence::Keys, blocks, &[&[]], &budget, &|| false)
        .unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert_eq!((snapshot(&store), snapshot(&foreign)), before);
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
    use frame_decode::storage::encode_storage_key_prefix;
    use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
    use sp_state_machine::Backend as _;
    use sp_storage::well_known_keys::CODE;
    use std::collections::BTreeSet;

    let code = crate::import::tests::kept::runtime(false);
    let mut chain =
        crate::store::tests::Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    chain.headers[0].number = 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut parent = chain.headers[0].clone();
    for number in 2..=first + count - 1 {
        let key =
            [encode_storage_key_prefix("Kept", "Written").as_slice(), account(number).as_slice()]
                .concat();
        let (mut header, mut writes) = chain.child(&store, &parent, (&key, 0_u32.encode()), &[]);
        if first == 3 && matches!(number, 4 | 5) {
            let repeated =
                [encode_storage_key_prefix("Kept", "Written").as_slice(), account(3).as_slice()]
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
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let history = Arc::new(
        store
            .history(
                &head,
                &[crate::import::Requested {
                    entries: Some(BTreeSet::from([entry.clone()])),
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
) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>, super::Index, Arc<Budget>) {
    let Captured { directory, store, history, entry, blocks, budget } = captured(first, count);
    let index = store
        .prepare_lookup(history, entry, super::Occurrence::Keys, blocks, &[&[]], &budget, &|| true)
        .unwrap();
    (directory, store, index, budget)
}

#[test]
fn prepared_prefix_rows_materialize_one_hit_and_no_miss_with_bounded_files() {
    let Captured { directory: _directory, store, history, entry, blocks: _, budget } =
        captured(33, 256);
    let reads = crate::file::raw::tests::reads::reset(
        [crate::store::tests::pool(&store), store.closing_pool()],
        16,
    );
    let descriptors = store.core().open_files.get();
    let length_checks = crate::probe::tests::counted(crate::probe::Site::LengthChecked);
    let closed = store
        .prepare_lookup(
            Arc::clone(&history),
            entry.clone(),
            super::Occurrence::Keys,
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
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(closed_hashes.len(), 8);
    for &hash in &closed_hashes {
        assert_eq!(reads.of(hash).opens, 0, "file {hash}");
    }
    assert_eq!(store.core().open_files.get(), descriptors);
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::LengthChecked), length_checks);
    drop((reads, closed));

    let mut admit = Charge::default();
    let active = || true;
    // The eight closed file ranges through block 287; block 288 is open and held in memory.
    for (count, files) in [(1, 1), (16, 1), (256, 8)] {
        let reads = crate::file::raw::tests::reads::reset(
            [crate::store::tests::pool(&store), store.closing_pool()],
            16,
        );
        let index = store
            .prepare_lookup(
                Arc::clone(&history),
                entry.clone(),
                super::Occurrence::Keys,
                33..=33 + count - 1,
                &[&[]],
                &budget,
                &|| true,
            )
            .unwrap();
        let hashes = index
            .files()
            .map(|(kind, range)| {
                let kind = crate::file::Kind::Storage(kind.clone());
                index.source(&kind, *range.start()).unwrap().0.record().file.hash()
            })
            .collect::<std::collections::BTreeSet<_>>();
        for &hash in &hashes {
            assert_eq!(reads.of(hash).opens, 0, "blocks={count}, file={hash}");
        }
        drop(reads);
        let source = Entry::Main(
            Entry::of(&frame_decode::storage::encode_storage_key_prefix("Kept", "Written"))
                .into_owned(),
        );
        let key = (account(33), &source, account(33)).encode();
        let bytes = key.len() + 5;
        for (prefix, expected) in [(account(33).encode(), 1), (account(u32::MAX).encode(), 0)] {
            let reads = crate::file::raw::tests::reads::reset(
                [crate::store::tests::pool(&store), store.closing_pool()],
                16,
            );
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
            let considered = hashes.iter().map(|hash| reads.of(*hash).opens).sum::<usize>();
            assert_eq!(considered, files, "blocks={count}, hit={expected}");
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
        .rows(&[1, 2], 4, &mut Arc::new(Budget::new(1).unwrap()).charge(0).unwrap(), &|| true)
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
            super::Occurrence::Keys,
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
            .collect::<std::collections::BTreeSet<_>>(),
        [(3, true), (4, false), (5, true)].into()
    );
}

fn native_prepared(
    rows: &[crate::file::Row],
    blocks: core::ops::RangeInclusive<u32>,
) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>, crate::import::Index, Arc<Budget>)
{
    let (directory, store, mut index, budget) = prepared(3, 4);
    let physical =
        store.core().interpretation.entry(super::Occurrence::Keys, index.entry()).unwrap();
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
        crate::pin::Kept::new(store.core(), &(file_kind.clone(), 2), record).unwrap()
    };
    index.catalogue = crate::store::Catalogue::new_sync();
    index.catalogue.insert_mut((file_kind, 2), kept);
    index.kinds[0].open = None;
    index.kinds[0].tail = Vec::new();
    index.blocks = blocks;
    (directory, store, index, budget)
}

#[test]
fn prepared_prefix_rows_cancel_during_an_empty_version_search() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Kept", "Written");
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
    let before = crate::file::raw::paged::rows::KeyRows::key_counts().0;
    let active = || crate::file::raw::paged::rows::KeyRows::key_counts().0 == before;
    let mut admit = Charge::default();
    let remaining = budget.remaining();
    let mut rows = index.rows(&[], 1, &mut admit, &active).unwrap();
    let error = rows.next().unwrap().unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert_eq!(
        crate::file::raw::paged::rows::KeyRows::key_counts().0 - before,
        1,
        "cancellation stops after the first run with no version in the requested block"
    );
    assert!(rows.next().is_none());
    drop(rows);
    assert_eq!(budget.remaining(), remaining);
}

#[test]
fn prepared_prefix_rows_materialize_without_searching_later_runs() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Kept", "Written");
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
    let before = crate::file::raw::paged::rows::KeyRows::key_counts().0;
    let active = || crate::file::raw::paged::rows::KeyRows::key_counts().0 <= before + 1;
    let mut admit = Charge::default();
    let remaining = budget.remaining();
    let mut rows = index.rows(&[], 2, &mut admit, &active).unwrap();
    let selected = rows.next().unwrap();
    assert_eq!(
        crate::file::raw::paged::rows::KeyRows::key_counts().0 - before,
        1,
        "materializing the selected row examines no later run"
    );
    let row = selected.unwrap();
    assert_eq!(row.key(), first);
    assert_eq!(row.block, 3);
    let error = rows.next().unwrap().unwrap_err();
    assert!(matches!(error, crate::StoreError::QueryClosed), "{error}");
    assert_eq!(
        crate::file::raw::paged::rows::KeyRows::key_counts().0 - before,
        2,
        "the next search observes cancellation at its first later run"
    );
    assert!(rows.next().is_none());
    drop((row, rows));
    assert_eq!(budget.remaining(), remaining);
}

#[test]
fn prepared_prefix_rows_admit_the_output_key_before_copying() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Kept", "Written");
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
    let slots = (super::ROW_SLOTS - 1) * size_of::<crate::file::Row>();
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

/// Over a store bootstrapped at block 4091 above the unvalidated blocks 0..=4090, lookups
/// reaching below the bootstrap refuse as unavailable at a block the store names.
#[test]
fn lookups_over_unvalidated_blocks_refuse_as_unavailable() {
    let code = crate::import::tests::kept::runtime(false);
    let (_directory, store, _) =
        crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
    assert_eq!(store.core().published.load().published.unvalidated, Some(0..=4090));
    let head = store.finalized(None).unwrap().unwrap();
    let index = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let lookups = [
        (super::Occurrence::Keys, 4093..=4095),
        (super::Occurrence::Events, 4093..=4095),
        (super::Occurrence::Signers, 4093..=4095),
        (super::Occurrence::Keys, 4092..=4095),
        (super::Occurrence::Keys, 4091..=4095),
        (super::Occurrence::Events, 4091..=4095),
        (super::Occurrence::Keys, 4090..=4095),
        (super::Occurrence::Events, 4090..=4095),
    ];
    assert_eq!(
        crate::import::index::tests::lookup_outcomes(&store, &head, &index, &lookups),
        [
            "Keys 4093..=4095: 6 rows",
            "Events 4093..=4095: Source InvalidIndexInput { block: 4093, input: Event(None), cause: MissingEventDeclaration }",
            "Signers 4093..=4095: 2 rows",
            "Keys 4092..=4095: Unavailable MissingParentState { block: 4092 }",
            "Keys 4091..=4095: Unavailable MissingParentState { block: 4091 }",
            "Events 4091..=4095: Unavailable MissingCode { block: 4090 }",
            "Keys 4090..=4095: Unavailable MissingParentState { block: 4090 }",
            "Events 4090..=4095: Unavailable MissingCode { block: 4089 }",
        ]
    );
}
