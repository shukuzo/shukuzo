use core::sync::atomic::{AtomicUsize, Ordering};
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

use crate::import::index::prepare::{CoverageCursor, Piece};
use crate::import::{Direction, Occurrence};
use crate::store::tests::finalization;

#[test]
fn index_preparation_refuses_non_index_entries_without_writes() {
    let chain = crate::store::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let blocks = head.header().number..=head.header().number;
    let budget = Arc::new(Budget::try_new(1 << 20).unwrap());
    let before = finalization::snapshot(&store);
    let published = store.core().published.load_full();
    let error = view
        .prepare_lookup(
            &head,
            Entry::Extrinsics,
            Occurrence::Keys,
            blocks,
            Direction::Forward,
            &budget,
        )
        .unwrap_err();
    assert!(matches!(error, crate::StoreError::InvalidSource), "{error}");
    assert_eq!(finalization::snapshot(&store), before);
    assert!(Arc::ptr_eq(&store.core().published.load_full(), &published));
    assert_eq!(budget.remaining(), budget.limit());
}

pub(crate) fn files(
    index: &crate::import::Index,
    blocks: core::ops::RangeInclusive<u32>,
) -> impl Iterator<Item = (&crate::file::Storage, core::ops::RangeInclusive<u32>)> {
    assert_eq!(index.blocks, blocks);
    let mut cursor = CoverageCursor::new(blocks, Direction::Forward);
    core::iter::from_fn(move || cursor.next(index)).map_while(|(piece, _)| match piece {
        Piece::File { kind: crate::file::Kind::Storage(kind), kept: _, blocks } => {
            Some((kind, blocks))
        }
        Piece::File { kind: _, kept: _, blocks: _ } => unreachable!("an index names storage"),
        Piece::Open { tail_index: _, blocks: _ } => None,
    })
}

pub(crate) fn collect(
    index: &crate::import::Index,
    prefix: &[u8],
    limit: usize,
    admit: &mut Charge,
) -> Result<Vec<crate::file::Row>, crate::StoreError> {
    let mut cursor =
        index.cursor_in(index.blocks.clone(), prefix, Direction::Forward, limit, admit)?;
    let mut rows = Vec::new();
    while let Some(item) = cursor.advance(index, admit) {
        let (row, charge) = item?;
        admit.absorb(charge);
        rows.push(row);
    }
    Ok(rows)
}

fn account(number: u32) -> Vec<u8> {
    let mut account = vec![0x71; 32];
    account[..4].copy_from_slice(&number.to_be_bytes());
    account
}

struct Captured {
    directory: shukuzo_test_utils::directory::Scratch,
    store: Arc<crate::Store>,
    head: crate::finality::Finalized,
    entry: Entry,
    blocks: core::ops::RangeInclusive<u32>,
    budget: Arc<Budget>,
}

fn captured(first: u32, count: u32, per_file: u32) -> Captured {
    let code = crate::import::tests::kept::runtime(false);
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    chain.blocks_per_file = per_file;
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
        if number % crate::limits::SEGMENT_BLOCKS == crate::limits::SEGMENT_BLOCKS - 1 {
            store.close_all().unwrap();
        }
    }
    store.close_all().unwrap();
    let head = store.finalized(None).unwrap().unwrap();
    let blocks = first..=first + count - 1;
    let entry = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    Captured { directory, store, head, entry, blocks, budget }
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
    let Captured { directory, store, head, entry, blocks, budget } = captured(first, count, 32);
    let (index, refusal) = store
        .read_view()
        .prepare_lookup(&head, entry, Occurrence::Keys, blocks, Direction::Forward, &budget)
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    (directory, store, index, budget)
}

#[test]
fn prepared_prefix_rows_materialize_one_hit_and_no_miss_with_bounded_files() {
    let Captured { directory: _directory, store, head, entry, blocks: _, budget } =
        captured(33, 256, 32);
    let view = store.read_view();
    let descriptors = store.core().shared.open_files.count().get();
    let (closed, refusal) = view
        .prepare_lookup(
            &head,
            entry.clone(),
            Occurrence::Keys,
            33..=287,
            Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let closed_hashes = files(&closed, 33..=287)
        .map(|(kind, range)| {
            let kind = crate::file::Kind::Storage(kind.clone());
            crate::import::index::prepare::covered(
                &closed.published.published.catalogue,
                &kind,
                *range.start(),
            )
            .unwrap()
            .1
            .record()
            .file
            .hash()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(closed_hashes.len(), 4);
    assert_eq!(store.core().shared.open_files.count().get(), descriptors);
    drop(closed);

    let admit = Charge::default();
    // Four spans end at 63, 127, 255 and 287. Block 288 is still open.
    for (count, expected_files) in [(1, 1), (16, 1), (256, 4)] {
        let (index, refusal) = view
            .prepare_lookup(
                &head,
                entry.clone(),
                Occurrence::Keys,
                33..=33 + count - 1,
                Direction::Forward,
                &budget,
            )
            .unwrap();
        assert!(refusal.is_none(), "{refusal:?}");
        assert_eq!(files(&index, 33..=33 + count - 1).count(), expected_files, "blocks={count}");
        let source = Entry::Main(
            Entry::of(&storage::encode_storage_key_prefix("Kept", "Written")).into_owned(),
        );
        let key = (account(33), &source, account(33)).encode();
        let bytes = key.len() + 5;
        for (prefix, expected) in [(account(33).encode(), 1), (account(u32::MAX).encode(), 0)] {
            let mut cursor = {
                let temporary = prefix.clone();
                index
                    .cursor_in(index.blocks.clone(), &temporary, Direction::Forward, 1, &admit)
                    .unwrap()
            };
            let (rows, allocations) = crate::tests::allocations_of(bytes, || {
                core::iter::from_fn(|| cursor.advance(&index, &admit))
                    .map(|item| item.unwrap().0)
                    .collect::<Vec<_>>()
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
        assert!(Arc::ptr_eq(&index.published, view.committed()));
    }
}

#[test]
fn prepared_prefix_rows_refuse_limits_and_admission_without_truncation() {
    let (_directory, _store, index, budget) = prepared(3, 4);
    let before = budget.remaining();
    let admit = Charge::default();
    let mut rows =
        index.cursor_in(index.blocks.clone(), &[], Direction::Forward, 1, &admit).unwrap();
    let _ = rows.advance(&index, &admit).unwrap().unwrap();
    assert_eq!(
        rows.advance(&index, &admit).unwrap().unwrap_err().kind(),
        crate::ErrorKind::Exhausted
    );
    assert!(rows.advance(&index, &admit).is_none());
    drop(rows);
    assert_eq!(budget.remaining(), before);
    assert!(
        index
            .cursor_in(
                index.blocks.clone(),
                &account(u32::MAX).encode(),
                Direction::Forward,
                0,
                &admit
            )
            .unwrap()
            .advance(&index, &admit)
            .is_none()
    );
    let mut rows = index
        .cursor_in(index.blocks.clone(), &account(3).encode(), Direction::Forward, 0, &admit)
        .unwrap();
    assert_eq!(
        rows.advance(&index, &admit).unwrap().unwrap_err().kind(),
        crate::ErrorKind::Exhausted
    );
    drop(rows);
    let error = index
        .cursor_in(
            index.blocks.clone(),
            &[1, 2],
            Direction::Forward,
            4,
            &Arc::new(Budget::try_new(1).unwrap()).charge(0).unwrap(),
        )
        .err()
        .unwrap();
    assert_eq!(error.kind(), crate::ErrorKind::Exhausted, "{error}");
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
    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let (index, refusal) = view
        .prepare_lookup(
            &head,
            captured.entry.clone(),
            Occurrence::Keys,
            captured.blocks(),
            Direction::Forward,
            &prepared,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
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
    let retained = reader.charge(7).unwrap();
    let mut rows =
        index.cursor_in(index.blocks.clone(), &prefix, Direction::Forward, 1, &retained).unwrap();
    let error = rows.advance(&index, &retained).unwrap().unwrap_err();
    let crate::StoreError::MemoryAdmission(cause) = error else {
        panic!("original reservation cause: {error}")
    };
    assert_eq!(
        cause.downcast_ref::<std::io::Error>().unwrap().to_string(),
        "prepared read refused"
    );
    assert!(rows.advance(&index, &retained).is_none());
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
    for (kind, range) in files(&index, index.blocks.clone()) {
        let kind = crate::file::Kind::Storage(kind.clone());
        let source = crate::import::index::prepare::covered(
            &index.published.published.catalogue,
            &kind,
            *range.start(),
        )
        .unwrap()
        .1;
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
    let rows = collect(&index, &account(3).encode(), 16, &mut reader.charge(0).unwrap()).unwrap();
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
    let Captured { directory, store, head, entry, blocks: span, budget } =
        captured(3, blocks.end().saturating_sub(2).max(4), 4096);
    let (mut index, refusal) = store
        .read_view()
        .prepare_lookup(&head, entry, Occurrence::Keys, span, Direction::Forward, &budget)
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let physical = Occurrence::Keys.entry(&index.entry).unwrap();
    let file_kind = crate::file::Kind::Storage(crate::file::Storage::Changes(physical.clone()));
    let mut output = tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
    let sources = crate::import::index::prepare::lookup_items(
        &index.published,
        index.head,
        &index.entry,
        3,
        Charge::default(),
    )
    .unwrap()
    .keys;
    let slots = sources.iter().collect::<Vec<_>>();
    let last = rows.iter().map(|row| row.block).max().unwrap().max(5);
    let mut by_block = std::collections::BTreeMap::new();
    for row in rows {
        by_block.entry(row.block).or_insert_with(Vec::new).push(row.clone());
    }
    let mut input = Vec::new();
    for number in 2..=last {
        let at = by_block.remove(&number).unwrap_or_default();
        let packed = crate::import::index::items::pack(at, &slots, &slots).unwrap();
        let mut block = crate::import::index::Block::default();
        let _ = block.0.insert(physical.clone(), crate::import::index::Rows::Ready(packed));
        input.push((number, block));
    }
    let batch = crate::import::index::Batch::try_new(
        input.iter().map(|(number, block)| (*number, block)),
        |_, _| unreachable!(),
    )
    .unwrap();
    let (_, domain, rows) = batch.regions().next().unwrap();
    let file = crate::file::write_test(
        output.as_file_mut(),
        store.pending().unwrap().path(),
        store.chain(),
        &file_kind,
        &crate::file::Range::Changes(domain.blocks()),
        rows,
        32 << 20,
    )
    .unwrap();
    let _ = output.persist(store.core().shared.directory.join(file.name())).unwrap();
    let record = crate::file::tests::record(&store, file, &file_kind, 2);
    let kept = {
        let _files = store.core().files.read();
        crate::pin::Kept::try_new(store.core(), &(file_kind.clone(), 2), record).unwrap()
    };
    let write = store.core().db.begin_write().unwrap();
    let mut facts = store.core().facts();
    facts.catalogue = crate::store::Catalogue::new_sync();
    facts.catalogue.insert((file_kind, 2), kept);
    store.commit_flushed(write, facts).unwrap();
    index.published = store.core().published.load_full();
    index.coverage.open = None;
    index.coverage.tail = Vec::new();
    index.blocks = blocks;
    (directory, store, index, budget)
}

#[test]
fn member_range_seeks_at_most_three_pages() {
    let prefix = storage::encode_storage_key_prefix("Kept", "Written");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let member = account(7);
    let row = |member: &[u8], block, suffix: Vec<u8>| {
        let key = (member, &entry, suffix).encode();
        crate::file::raw::presence(key, block, crate::file::raw::Presence::Present)
    };
    for wide in [false, true] {
        let mut rows = Vec::new();
        let (blocks, range) = if wide {
            // Each early version leaves room for one more 32-block version before a cut.
            for block in [2, 32] {
                for position in 0..48_550_u32 {
                    let mut suffix = (member.as_slice(), position).encode();
                    suffix.resize(371, 0);
                    rows.push(row(&member, block, suffix));
                }
            }
            (64..=179, 80..=179)
        } else {
            (2..=4001, 35..=134)
        };
        for block in blocks {
            for position in 0..25_u32 {
                rows.push(row(&member, block, (member.as_slice(), position).encode()));
            }
        }
        assert_eq!(rows.len(), 100_000);
        if wide {
            // The next member starts its own part.
            rows.push(row(&account(8), 100, vec![0; 16 << 20]));
        }
        let (_directory, _store, index, budget) = native_prepared(&rows, range.clone());
        let admit = budget.charge(0).unwrap();
        for direction in [Direction::Forward, Direction::Reverse] {
            let crossing = match direction {
                Direction::Forward => 400,
                Direction::Reverse => 2100,
            };
            for limit in [10, crossing, 2500] {
                let mut cursor = index
                    .cursor_in(range.clone(), &member.encode(), direction, limit, &admit)
                    .unwrap();
                let mut earlier = 0;
                let mut pages = 0;
                for position in 0..limit {
                    let (row, _held) = cursor.advance(&index, &admit).unwrap().unwrap();
                    let offset = u32::try_from(position / 25).unwrap();
                    let expected = match direction {
                        Direction::Forward => range.start() + offset,
                        Direction::Reverse => range.end() - offset,
                    };
                    assert_eq!(row.block, expected);
                    let Some(crate::import::index::prepare::Reading::File {
                        rows: file,
                        domain_first: _,
                    }) = &cursor.current
                    else {
                        panic!("the member is filed")
                    };
                    if wide && position == crossing {
                        earlier = pages;
                    }
                    let reads = file.reads();
                    pages = reads.unit_decodes + reads.cache_hits;
                }
                assert_eq!(cursor.previous.is_some(), wide && limit <= crossing);
                if wide && limit == crossing {
                    let part = cursor.working.as_ref().unwrap().output.bytes();
                    let row = cursor.items.as_ref().unwrap().1.bytes();
                    let remaining = budget.remaining();
                    let denied = Arc::new(Budget::try_new(1).unwrap()).charge(0).unwrap();
                    let refused = cursor.advance(&index, &denied);
                    assert_eq!(refused.unwrap().unwrap_err().kind(), crate::ErrorKind::Exhausted);
                    assert!(cursor.previous.is_none());
                    assert_eq!(budget.remaining(), remaining + part + row);
                }
                assert!(earlier + pages <= 3, "{direction:?} {limit}: {earlier} + {pages}");
                if limit == 2500 {
                    assert!(cursor.advance(&index, &admit).is_none());
                }
            }
        }
    }
}

#[test]
fn prepared_prefix_rows_materialize_without_searching_later_runs() {
    let prefix = storage::encode_storage_key_prefix("Kept", "Written");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let first = (account(0), &entry, account(0)).encode();
    let mut source = vec![
        crate::file::raw::storage(&first, 3, Some(StorageBytes::inline(&[])), 32 << 20).unwrap(),
    ];
    source.extend((1..=2048).flat_map(|number| {
        let mut suffix = account(number);
        if number == 2048 {
            suffix.resize(crate::file::raw::paged::PAGE, 0);
        }
        let key = (account(number), &entry, suffix).encode();
        [
            crate::file::raw::storage(&key, 2, Some(StorageBytes::inline(&[])), 32 << 20).unwrap(),
            crate::file::raw::storage(&key, 5, None, 32 << 20).unwrap(),
        ]
    }));
    let (_directory, _store, index, budget) = native_prepared(&source, 3..=3);
    let admit = Charge::default();
    let remaining = budget.remaining();
    let mut rows = index.cursor_in(3..=3, &[], Direction::Forward, 2, &admit).unwrap();
    let (row, _held) = rows.advance(&index, &admit).unwrap().unwrap();
    assert_eq!(row.key(), first);
    assert_eq!(row.block, 3);
    let Some(crate::import::index::prepare::Reading::File { rows: file, domain_first: _ }) =
        &rows.current
    else {
        panic!("the member is filed")
    };
    assert_eq!(file.reads().unit_decodes + file.reads().cache_hits, 1);
    assert!(rows.previous.is_none(), "one long entry fits beside the short ones");
    let first_bytes = rows.read_bytes();
    assert!(rows.advance(&index, &admit).is_none());
    assert!(rows.read_bytes() > first_bytes);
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
    let (kind, _) = files(&index, index.blocks.clone()).next().unwrap();
    let kind = crate::file::Kind::Storage(kind.clone());
    let (_, source) = crate::import::index::prepare::covered(
        &index.published.published.catalogue,
        &kind,
        *index.blocks.start(),
    )
    .unwrap();
    let pin = source.held(&store.chain().genesis_hash(), &kind);
    let (region, opening) = pin.region().unwrap();
    let workspace = pin.region_bytes(&region).unwrap();
    let pages = pin.into_region(&region, opening, workspace).unwrap();
    let mut cursor = crate::file::raw::paged::rows::KeyRows::new(pages, index.blocks.clone(), None);
    let cursor_bytes = cursor.key_scan_bytes().unwrap();
    let required = cursor.required().unwrap().unwrap();
    drop(cursor);
    assert!(cursor_bytes <= workspace, "the cursor retains no separate key");
    let slots = (crate::import::index::prepare::ROW_SLOTS - 1) * size_of::<crate::file::Row>();
    let allowance = workspace + (required - cursor_bytes) + slots - 1;
    let held = budget.charge(budget.remaining() - allowance).unwrap();
    let admit = Charge::default();
    let mut rows =
        index.cursor_in(index.blocks.clone(), &[], Direction::Forward, 1, &admit).unwrap();
    let (answer, copies) = crate::tests::allocations_of_each(allocation_sizes, || {
        rows.advance(&index, &admit).unwrap()
    });
    assert_eq!(copies, [0, 0], "the row is admitted before allocating its buffer");
    assert_eq!(answer.unwrap_err().kind(), crate::ErrorKind::Exhausted);
    assert!(rows.advance(&index, &admit).is_none());
    drop(rows);
    assert_eq!(budget.remaining(), allowance);
    drop(held);
    let remaining = budget.remaining();
    let names = crate::import::index::prepare::lookup_items(
        &index.published,
        index.head,
        &index.entry,
        2,
        budget.charge(0).unwrap(),
    )
    .unwrap();
    let returned = key_bytes + crate::file::raw::PRESENCE_BYTES + size_of::<crate::file::Row>();
    let exact = allowance + 1 + (remaining - budget.remaining()) + returned;
    drop(names);
    let held = budget.charge(remaining - exact).unwrap();
    let mut admit = budget.charge(0).unwrap();
    let mut rows =
        index.cursor_in(index.blocks.clone(), &[], Direction::Forward, 1, &admit).unwrap();
    let (answer, copies) = crate::tests::allocations_of_each(allocation_sizes, || {
        rows.advance(&index, &admit).unwrap()
    });
    let (row, output) = answer.unwrap();
    admit.absorb(output);
    assert_eq!(copies, [0, 1], "the key is copied only into the returned row");
    assert_eq!(row.key().len(), key_bytes);
    assert_eq!(budget.remaining(), 0);
    drop((row, rows));
    assert_eq!(admit.bytes(), returned);
    assert_eq!(budget.remaining(), exact - returned);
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
            "Events 4093..=4095: Request UnknownIndex { block: 4093 }",
            "Signers 4093..=4095: 2 rows",
            "Keys 4092..=4095: Unavailable MissingParentState { block: 4092 }",
            "Keys 4091..=4095: Unavailable MissingParentState { block: 4091 }",
            "Events 4091..=4095: Unavailable MissingHistory { block: 4091 }",
            "Keys 4090..=4095: Unavailable MissingParentState { block: 4090 }",
            "Events 4090..=4095: Unavailable MissingHistory { block: 4090 }",
        ]
    );
    let view = store.read_view();
    let source =
        Entry::Main(Entry::of(&storage::encode_storage_key_prefix("Kept", "Written")).into_owned());
    let forward = view.kept_extent(&head, &source, 4090..=4095, Direction::Forward).unwrap_err();
    assert!(matches!(forward, crate::StoreError::MissingHistory { block: 4090 }), "{forward}");
    let (span, refusal) =
        view.kept_extent(&head, &source, 4090..=4095, Direction::Reverse).unwrap();
    assert_eq!(span, 4091..=4095);
    assert!(
        matches!(refusal, Some(crate::StoreError::MissingHistory { block: 4090 })),
        "{refusal:?}"
    );
}

#[test]
fn owned_cursor_steps_across_closed_and_open_pieces_and_releases_on_drop() {
    let Captured { directory: _directory, store, head, entry, blocks: _, budget } =
        captured(33, 256, 32);
    let (index, refusal) = store
        .read_view()
        .prepare_lookup(&head, entry, Occurrence::Keys, 33..=288, Direction::Forward, &budget)
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let before = budget.remaining();
    let admit = budget.charge(0).unwrap();
    let mut cursor =
        index.cursor_in(33..=288, &[], Direction::Forward, usize::MAX, &admit).unwrap();
    let mut blocks = Vec::new();
    let mut files = files(&index, index.blocks.clone());
    assert_eq!(files.next().unwrap().1, 33..=63);
    assert_eq!(files.last().unwrap().1, 256..=287);
    assert_eq!(index.coverage.tail.first().unwrap().number(), 288);
    while let Some(row) = cursor.advance(&index, &admit) {
        let (row, _charge) = row.unwrap();
        blocks.push(row.block);
        if blocks.len() == 2 {
            // Pausing mid-scan keeps the cursor alive with its charge, then dropping releases all.
            break;
        }
    }
    assert_eq!(blocks.len(), 2);
    assert!(blocks.iter().all(|&block| block >= 33));
    assert!(budget.remaining() < before);
    drop(cursor);
    assert_eq!(admit.bytes(), 0);
    assert_eq!(budget.remaining(), before);
}

struct NarrowKey;
struct WideKey;

impl scale_info::TypeInfo for NarrowKey {
    type Identity = Self;
    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(scale_info::Path::new("Key", "example"))
            .composite(scale_info::build::Fields::unnamed().field(|field| field.ty::<u32>()))
    }
}

impl scale_info::TypeInfo for WideKey {
    type Identity = Self;
    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(scale_info::Path::new("Key", "example"))
            .composite(scale_info::build::Fields::unnamed().field(|field| field.ty::<u64>()))
    }
}

#[test]
fn encoding_run_splits_keys_at_encoding_change_boundary() {
    let old_code = crate::import::tests::kept::runtime_for(
        false,
        &[
            ("Written", scale_info::meta_type::<NarrowKey>()),
            ("Second", scale_info::meta_type::<NarrowKey>()),
        ],
    );
    let new_code = crate::import::tests::kept::runtime_for(
        false,
        &[
            ("Written", scale_info::meta_type::<WideKey>()),
            ("Second", scale_info::meta_type::<WideKey>()),
        ],
    );
    let (_dir, store, _) = crate::import::tests::kept::history([
        old_code,
        new_code.clone(),
        new_code.clone(),
        new_code,
    ]);
    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let entry = Entry::Index(scale_info::Path { segments: vec!["example".into(), "Key".into()] });
    let mut charge = Charge::default();
    let before =
        view.lookup_encoding_run(&head, &entry, Occurrence::Keys, 4093, &mut charge).unwrap();
    assert_eq!(*before.end(), 4093);
    assert_eq!(
        view.lookup_encoding_run(&head, &entry, Occurrence::Keys, 4094, &mut charge).unwrap(),
        4094..=4094
    );
    assert_eq!(
        view.lookup_encoding_run(&head, &entry, Occurrence::Keys, 4095, &mut charge).unwrap(),
        4095..=4095
    );
    let value = arrow::array::UInt64Array::from(vec![7_u64]);
    for (block, framed) in [(4094, true), (4095, false)] {
        let declarations = crate::import::index::prepare::lookup_declarations(
            view.committed(),
            &entry,
            Occurrence::Keys,
            block,
            &mut charge,
        )
        .unwrap();
        let encoding = declarations.encoding().unwrap();
        let [older, newer] = encoding.prefixes(&value, 0, None).unwrap();
        assert_eq!(older.is_some(), framed, "block {block}");
        assert!(newer.is_some());
    }

    // Same-encoding source changes coalesce into one encoding run.
    let two = crate::import::tests::kept::runtime(false);
    let three = crate::import::tests::kept::runtime_for(
        false,
        &[
            ("Written", scale_info::meta_type::<AccountId32>()),
            ("Second", scale_info::meta_type::<AccountId32>()),
            ("Third", scale_info::meta_type::<AccountId32>()),
        ],
    );
    let (_dir2, store2, _) =
        crate::import::tests::kept::history([two, three.clone(), three.clone(), three]);
    let view2 = store2.read_view();
    let head2 = view2.finalized(None).unwrap().unwrap();
    let account_entry = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let run = view2
        .lookup_encoding_run(&head2, &account_entry, Occurrence::Keys, 4093, &mut charge)
        .unwrap();
    assert!(run.contains(&4093) && run.contains(&4094) && run.contains(&4095), "{run:?}");
}

#[test]
fn prepare_lookup_defers_unknown_index_gap_in_reverse() {
    let without = crate::import::tests::kept::runtime_for(false, &[]);
    let with = crate::import::tests::kept::runtime(false);
    let (_dir, store, _) =
        crate::import::tests::kept::history([without, with.clone(), with.clone(), with]);
    store.close_all().unwrap();
    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let entry = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());

    let forward = view
        .prepare_lookup(
            &head,
            entry.clone(),
            Occurrence::Keys,
            4093..=4095,
            Direction::Forward,
            &budget,
        )
        .unwrap_err();
    assert!(matches!(forward, crate::StoreError::UnknownIndex { block: 4093 }), "{forward}");

    let (reverse, refusal) = view
        .prepare_lookup(
            &head,
            entry.clone(),
            Occurrence::Keys,
            4093..=4095,
            Direction::Reverse,
            &budget,
        )
        .unwrap();
    assert_eq!(reverse.blocks(), 4094..=4095);
    assert!(
        matches!(refusal, Some(crate::StoreError::UnknownIndex { block: 4093 })),
        "{refusal:?}"
    );

    let at_gap = view
        .prepare_lookup(&head, entry, Occurrence::Keys, 4093..=4093, Direction::Reverse, &budget)
        .unwrap_err();
    assert!(matches!(at_gap, crate::StoreError::UnknownIndex { block: 4093 }), "{at_gap}");
}

#[test]
fn open_tail_missing_index_rows_falls_back_to_source_check() {
    let Captured { directory: _dir, store, head, entry, blocks: _, budget } = captured(33, 256, 32);
    let physical = Occurrence::Keys.entry(&entry).unwrap();
    let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(physical));
    let key = (kind, 256);
    crate::store::tests::forget(&store, &[key]);

    let view = store.read_view();
    let (forward, refusal) = view
        .prepare_lookup(
            &head,
            entry.clone(),
            Occurrence::Keys,
            33..=288,
            Direction::Forward,
            &budget,
        )
        .unwrap();
    assert_eq!(forward.blocks(), 33..=255);
    assert!(
        matches!(
            refusal,
            Some(crate::StoreError::MissingIndexRows { index: Occurrence::Keys, block: 256 })
        ),
        "{refusal:?}"
    );

    let (reverse, refusal) = view
        .prepare_lookup(
            &head,
            entry.clone(),
            Occurrence::Keys,
            256..=288,
            Direction::Reverse,
            &budget,
        )
        .unwrap();
    assert_eq!(reverse.blocks(), 288..=288);
    assert!(
        matches!(
            refusal,
            Some(crate::StoreError::MissingIndexRows { index: Occurrence::Keys, block: 287 })
        ),
        "{refusal:?}"
    );

    // When an underlying source file is also missing, require_lookup_input replaces MissingIndexRows.
    let source =
        Entry::Main(Entry::of(&storage::encode_storage_key_prefix("Kept", "Written")).into_owned());
    let source_kind = crate::file::Kind::Storage(crate::file::Storage::Changes(source));
    let source_key =
        store.core().facts().catalogue.range(&source_kind, ..=256).next_back().unwrap().0.clone();
    crate::store::tests::forget(&store, &[source_key]);
    let view = store.read_view();
    let (forward, refusal) = view
        .prepare_lookup(&head, entry, Occurrence::Keys, 33..=288, Direction::Forward, &budget)
        .unwrap();
    assert_eq!(forward.blocks(), 33..=255);
    assert!(
        matches!(refusal, Some(crate::StoreError::MissingHistory { block: 256 })),
        "{refusal:?}"
    );
}

fn open_tail_postings_store() -> Captured {
    let code = crate::import::tests::kept::runtime_for(
        false,
        &[
            ("Written", scale_info::meta_type::<AccountId32>()),
            ("Second", scale_info::meta_type::<AccountId32>()),
            ("Third", scale_info::meta_type::<AccountId32>()),
        ],
    );
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    chain.blocks_per_file = 32;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut parent = chain.headers[0].clone();
    let maps = ["Written", "Second", "Third"];
    for number in 2..=32_u32 {
        let mut writes = Vec::new();
        for acct in [account(number), account(100 + number)] {
            for map in maps {
                let key =
                    [storage::encode_storage_key_prefix("Kept", map).as_slice(), acct.as_slice()]
                        .concat();
                writes.push((key, Some(number.encode())));
            }
        }
        if matches!(number, 5 | 10 | 20 | 30 | 31) {
            let value = if matches!(number, 5 | 20 | 31) { None } else { Some(number.encode()) };
            for map in maps {
                let shared = [
                    storage::encode_storage_key_prefix("Kept", map).as_slice(),
                    account(3).as_slice(),
                ]
                .concat();
                writes.push((shared, value.clone()));
            }
        }
        let (mut header, mut block_writes) =
            chain.child(&store, &parent, (writes[0].0.as_slice(), number.encode()), &[]);
        block_writes.extend(writes.into_iter().skip(1));
        header.state_root = store
            .state_at(parent.hash(), TrieCacheContext::Untrusted)
            .unwrap()
            .storage_root(
                block_writes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                sp_storage::StateVersion::V1,
            )
            .0;
        crate::store::tests::import(
            &store,
            &header,
            block_writes,
            Vec::new(),
            NewBlockState::Final,
        )
        .unwrap();
        parent = header;
    }
    let head = store.finalized(None).unwrap().unwrap();
    let entry = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    Captured { directory, store, head, entry, blocks: 3..=31, budget }
}

/// Open rows are kept by block, closed ones by groups that end with their file.
#[test]
fn a_cursor_steps_over_the_groups_that_hold_postings() {
    let Captured { directory: _directory, store, head, entry, blocks, budget } =
        open_tail_postings_store();
    let groups = |member: u32| -> Vec<_> {
        let view = store.read_view();
        let (index, _) = view
            .prepare_lookup(
                &head,
                entry.clone(),
                Occurrence::Keys,
                blocks.clone(),
                Direction::Forward,
                &budget,
            )
            .unwrap();
        let admit = budget.charge(0).unwrap();
        let member = account(member).encode();
        let mut cursor = index
            .cursor_in(blocks.clone(), &member, Direction::Forward, usize::MAX, &admit)
            .unwrap();
        let mut found = Vec::new();
        let mut group = cursor.peek_group(&index, &admit).unwrap();
        while let Some(range) = group {
            let next = range.end().checked_add(1);
            found.push(range);
            group = next.and_then(|target| cursor.seek_group(&index, target, &admit).unwrap());
        }
        found
    };
    assert_eq!(groups(3), [3..=3, 5..=5, 10..=10, 20..=20, 30..=30, 31..=31]);
    assert_eq!(groups(99), []);
    store.close_all().unwrap();
    assert_eq!(groups(3).as_slice(), core::slice::from_ref(&(3..=31)));
    assert_eq!(groups(99), []);
}

#[test]
fn postings_resume_across_open_tail_drain_has_no_duplicates_or_drops() {
    let exact = account(3).encode();
    for (prefix, direction) in [
        (&[][..], Direction::Forward),
        (&[][..], Direction::Reverse),
        (exact.as_slice(), Direction::Forward),
        (exact.as_slice(), Direction::Reverse),
    ] {
        let Captured { directory: _dir, store, head, entry, blocks, budget } =
            open_tail_postings_store();

        // Collect ground-truth rows while all blocks live in the open tail.
        let view = store.read_view();
        let (index, refusal) = view
            .prepare_lookup(
                &head,
                entry.clone(),
                Occurrence::Keys,
                blocks.clone(),
                direction,
                &budget,
            )
            .unwrap();
        assert!(refusal.is_none(), "{refusal:?}");
        assert_eq!(
            files(&index, blocks.clone()).count(),
            0,
            "expected open-tail index before drain"
        );
        let mut admit = budget.charge(0).unwrap();
        let mut full_cursor =
            index.cursor_in(blocks.clone(), prefix, direction, 512, &admit).unwrap();
        let mut expected = Vec::new();
        while let Some(item) = full_cursor.advance(&index, &admit) {
            let (row, charge) = item.unwrap();
            admit.absorb(charge);
            expected.push((row.key().to_vec(), row.block, row.payload().to_vec()));
        }
        drop(full_cursor);
        drop(admit);
        drop(index);
        drop(view);
        assert!(expected.len() >= 12, "expected multiple multi-item blocks of postings rows");

        // Page 1 reads two of three items for the first key in the first block, proving mid-block
        // continuation across the subsequent open-tail drain.
        let mut collected = Vec::new();
        let mut position = {
            let view = store.read_view();
            let (index, refusal) = view
                .prepare_lookup(
                    &head,
                    entry.clone(),
                    Occurrence::Keys,
                    blocks.clone(),
                    direction,
                    &budget,
                )
                .unwrap();
            assert!(refusal.is_none(), "{refusal:?}");
            let mut admit = budget.charge(0).unwrap();
            let mut cursor = index.cursor_in(blocks.clone(), prefix, direction, 2, &admit).unwrap();
            for _ in 0..2 {
                let (row, charge) = cursor.advance(&index, &admit).unwrap().unwrap();
                admit.absorb(charge);
                collected.push((row.key().to_vec(), row.block, row.payload().to_vec()));
            }
            assert!(cursor.continues(), "page 1 must split mid-block inside a multi-item posting");
            cursor.into_position()
        };
        assert!(!position.is_done());

        store.close_all().unwrap();

        // Resume across the now-closed index file in 2-row pages with a fresh view every page.
        let mut saw_closed = false;
        while !position.is_done() {
            let view = store.read_view();
            let (index, refusal) = view
                .prepare_lookup(
                    &head,
                    entry.clone(),
                    Occurrence::Keys,
                    blocks.clone(),
                    direction,
                    &budget,
                )
                .unwrap();
            assert!(refusal.is_none(), "{refusal:?}");
            if files(&index, blocks.clone()).count() > 0 {
                saw_closed = true;
            }
            let mut admit = budget.charge(0).unwrap();
            let mut cursor = index.cursor_in(blocks.clone(), prefix, direction, 2, &admit).unwrap();
            cursor.resume(position).unwrap();
            let mut took = 0_usize;
            while took < 2 {
                let Some(item) = cursor.advance(&index, &admit) else {
                    break;
                };
                let (row, charge) = item.unwrap();
                admit.absorb(charge);
                collected.push((row.key().to_vec(), row.block, row.payload().to_vec()));
                took += 1;
            }
            position = cursor.into_position();
        }
        assert!(saw_closed, "expected closed index file after store.close_all()");
        assert_eq!(collected.len(), expected.len(), "duplicate or dropped rows on {direction:?}");
        let expected_set: BTreeSet<_> = expected.into_iter().collect();
        let collected_set: BTreeSet<_> = collected.into_iter().collect();
        assert_eq!(collected_set, expected_set);
    }
}

/// Zero-value-IO `peek_group`/`seek_group` match the true segment groups across multi-segment
/// closed files, cross-file jumps, and open-tail blocks in both directions.
#[test]
fn group_anchor_seek_and_in_group_postings_match_full_scan() {
    let code = crate::import::tests::kept::runtime_for(
        false,
        &[
            ("Written", scale_info::meta_type::<AccountId32>()),
            ("Second", scale_info::meta_type::<AccountId32>()),
        ],
    );
    let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    chain.headers[0].number = 1;
    chain.blocks_per_file = 32;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut parent = chain.headers[0].clone();
    let hits = [5_u32, 35, 70, 72, 100, 130, 133];
    for number in 2..=135_u32 {
        let mut writes = vec![(
            [
                storage::encode_storage_key_prefix("Kept", "Written").as_slice(),
                account(number).as_slice(),
            ]
            .concat(),
            Some(number.encode()),
        )];
        if hits.contains(&number) {
            let value =
                if matches!(number, 5 | 70 | 100 | 133) { None } else { Some(number.encode()) };
            writes.push((
                [
                    storage::encode_storage_key_prefix("Kept", "Written").as_slice(),
                    account(3).as_slice(),
                ]
                .concat(),
                value,
            ));
        }
        let (mut header, mut block_writes) =
            chain.child(&store, &parent, (writes[0].0.as_slice(), number.encode()), &[]);
        block_writes.extend(writes.into_iter().skip(1));
        header.state_root = store
            .state_at(parent.hash(), TrieCacheContext::Untrusted)
            .unwrap()
            .storage_root(
                block_writes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                sp_storage::StateVersion::V1,
            )
            .0;
        crate::store::tests::import(
            &store,
            &header,
            block_writes,
            Vec::new(),
            NewBlockState::Final,
        )
        .unwrap();
        // Drain every 32 blocks through 127 so 2..=31 and 32..=63 are separate closed files,
        // 64..=127 merges into a 2-segment closed file, and 128..=135 remain in the open tail.
        if number % 32 == 31 && number <= 127 {
            store.close_all().unwrap();
        }
        parent = header;
    }
    let head = store.finalized(None).unwrap().unwrap();
    let entry = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let view = store.read_view();
    let blocks = 3..=135_u32;
    let member = account(3).encode();
    let admit = budget.charge(0).unwrap();

    // Forward: cross-file (35 -> 35..=63, 71 -> 71..=95 into merged 64..=127), intra-file binary
    // seek (99 -> 96..=127), open tail (131 -> 133..=133), and past-end (134 -> None).
    let (fwd_index, refusal) = view
        .prepare_lookup(
            &head,
            entry.clone(),
            Occurrence::Keys,
            blocks.clone(),
            Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let mut fwd = fwd_index
        .cursor_in(blocks.clone(), &member, Direction::Forward, usize::MAX, &admit)
        .unwrap();
    assert_eq!(fwd.peek_group(&fwd_index, &admit).unwrap(), Some(3..=31));
    assert_eq!(fwd.seek_group(&fwd_index, 35, &admit).unwrap(), Some(35..=63));
    assert_eq!(fwd.seek_group(&fwd_index, 71, &admit).unwrap(), Some(71..=95));
    assert_eq!(fwd.seek_group(&fwd_index, 99, &admit).unwrap(), Some(96..=127));
    assert_eq!(fwd.seek_group(&fwd_index, 131, &admit).unwrap(), Some(133..=133));
    assert_eq!(fwd.seek_group(&fwd_index, 134, &admit).unwrap(), None);

    // Reverse: open tail 133..=133, seek_group(132) -> 130..=130, cross-file into merged 64..=127
    // (110 -> 96..=110), intra-file seek (80 -> 64..=95), cross-file (50 -> 32..=50, 20 -> 3..=20),
    // and past-start (2 -> None).
    let (rev_index, refusal) = view
        .prepare_lookup(&head, entry, Occurrence::Keys, blocks.clone(), Direction::Reverse, &budget)
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let mut rev = rev_index
        .cursor_in(blocks.clone(), &member, Direction::Reverse, usize::MAX, &admit)
        .unwrap();
    assert_eq!(rev.peek_group(&rev_index, &admit).unwrap(), Some(133..=133));
    assert_eq!(rev.seek_group(&rev_index, 132, &admit).unwrap(), Some(130..=130));
    assert_eq!(rev.seek_group(&rev_index, 110, &admit).unwrap(), Some(96..=110));
    assert_eq!(rev.seek_group(&rev_index, 80, &admit).unwrap(), Some(64..=95));
    assert_eq!(rev.seek_group(&rev_index, 50, &admit).unwrap(), Some(32..=50));
    assert_eq!(rev.seek_group(&rev_index, 20, &admit).unwrap(), Some(3..=20));
    assert_eq!(rev.seek_group(&rev_index, 2, &admit).unwrap(), None);
}
