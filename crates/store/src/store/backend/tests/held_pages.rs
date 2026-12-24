//! A held State keeps redb from reusing the pages later commits free: its publication's read
//! transaction is the store database's oldest, and redb frees pages only behind the oldest live
//! read. Once the State drops, the next flushed commit frees them and later commits reuse them.

use std::collections::BTreeSet;

use sc_client_api::backend::{Backend, TrieCacheContext};
use shukuzo_core::merkle::Entry;

use crate::Store;

/// Finalized blocks imported in each phase, each a flushed commit.
const BLOCKS: u8 = 96;

/// Allocated bytes, fragmented bytes and logical pages in the chain database.
fn pages(store: &Store) -> (u64, u64, u64) {
    let write = store.core.db.begin_write().unwrap();
    let stats = write.stats().unwrap();
    write.abort().unwrap();
    (
        stats.allocated_pages() * u64::try_from(stats.page_size()).unwrap(),
        stats.fragmented_bytes(),
        stats.leaf_pages() + stats.branch_pages(),
    )
}

/// Imports and finalizes the next block, then drains and closes as the node's closing task does:
/// a block ending a file range finalizes only once the range before it closed.
fn step(
    chain: &crate::store::backend::tests::Signed,
    store: &Store,
    headers: &mut Vec<shukuzo_core::block::Header>,
    index: u8,
) {
    crate::store::backend::tests::extend(chain, store, headers, index);
    crate::store::tests::drain(store);
    crate::store::backend::tests::settle(store).unwrap();
}

/// The bytes allocated per block between the page counts `from` and `to`.
fn per_block(from: u64, to: u64) -> u64 {
    to.saturating_sub(from) / u64::from(BLOCKS)
}

/// Holds an unread historical State over `BLOCKS` finalized imports, drops it, and imports
/// `BLOCKS` more: allocation grows while it is held, and after its release the freed pages are
/// reused, so allocation grows less and the fragmented bytes the release freed shrink.
#[test]
fn held_state_reclamation() {
    let (_directory, chain, store, mut headers) =
        crate::store::backend::tests::finalized_chain(None, 1);
    let held = Backend::state_at(&*store, headers[1].hash(), TrieCacheContext::Untrusted).unwrap();
    let start = pages(&store);
    for index in 2..2 + BLOCKS {
        step(&chain, &store, &mut headers, index);
    }
    let holding = pages(&store);
    drop(held);
    step(&chain, &store, &mut headers, 2 + BLOCKS);
    let released = pages(&store);
    for index in 3 + BLOCKS..3 + 2 * BLOCKS {
        step(&chain, &store, &mut headers, index);
    }
    let end = pages(&store);
    let held_growth = per_block(start.0, holding.0);
    let released_growth = per_block(released.0, end.0);
    // reason: after the release commits reuse freed pages, so allocation grows by at most a
    // hundredth of its growth while the State held them (measured: 85 B against 132,778 B).
    assert!(
        released_growth * 100 <= held_growth,
        "allocation grows {released_growth} B per block after the State's release, {held_growth} B while it was held"
    );
    assert!(
        end.1 < released.1,
        "commits after the release reuse the {} fragmented bytes it freed: {} remain",
        released.1,
        end.1
    );
}

/// Physical kept files present in `directory` (64-hex content-addressed file names).
fn kept_files(directory: &std::path::Path) -> usize {
    let mut count = 0;
    for entry in std::fs::read_dir(directory).unwrap() {
        let name = entry.unwrap().file_name();
        if name.to_str().is_some_and(|name| {
            name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
        }) {
            count += 1;
        }
    }
    count
}

/// The same close and removal sequence advances both stores through three native boundaries.
#[test]
fn captured_history_preserves_answers_without_holding_the_floor() {
    let (held_dir, held_chain, held, mut held_headers) =
        crate::store::backend::tests::finalized_chain(Some(4), 2);
    let (control_dir, control_chain, control, mut control_headers) =
        crate::store::backend::tests::finalized_chain(Some(4), 2);
    for store in [&held, &control] {
        crate::store::tests::drain(store);
        crate::store::backend::tests::settle(store).unwrap();
    }
    let old = held_headers.last().unwrap().number;
    let head = held.finalized(None).unwrap().unwrap();
    let entry = Entry::Main(Entry::of(b"k").into_owned());
    let entries = BTreeSet::from([entry.clone(), Entry::Extrinsics]);
    let capture = held
        .read_view()
        .history(&head, &[crate::import::Requested { entries, blocks: old..=old }], None)
        .unwrap();
    assert_eq!(held.core().leased(), None, "a captured reader no longer leases its interval");
    let expected = old_answers(&capture, &entry, old);
    assert_eq!(expected.0, vec![2; 40]);
    assert_eq!(expected.1, Vec::<Vec<u8>>::new());
    let per_file = u8::try_from(held.chain().blocks_per_file()).unwrap();
    let mut from = 3;
    for _ in 0_u8..3 {
        let through = from + per_file;
        for index in from..through {
            step(&held_chain, &held, &mut held_headers, index);
            step(&control_chain, &control, &mut control_headers, index);
        }
        assert_eq!(held.prune().unwrap(), control.prune().unwrap());
        let held_floor = held.core().published.load().published.first_kept;
        assert_eq!(held_floor, control.core().published.load().published.first_kept);
        assert!(held_floor > old);
        assert_eq!(old_answers(&capture, &entry, old), expected);
        let held_pages = pages(&held);
        let control_pages = pages(&control);
        assert_eq!(held_pages.2, control_pages.2, "logical pages at floor {held_floor}");
        assert!(
            held_pages.0 >= control_pages.0,
            "held allocation {} B, control {} B at floor {held_floor}",
            held_pages.0,
            control_pages.0,
        );
        let (held_files, control_files) =
            (kept_files(held_dir.path()), kept_files(control_dir.path()));
        assert!(
            held_files > control_files && held_files <= control_files + 4,
            "held keeps only its captured files: held={held_files} control={control_files}"
        );
        from = through;
    }
    drop(capture);
    crate::prune::retired(&held, &held.core().files.write()).unwrap();
    assert_eq!(kept_files(held_dir.path()), kept_files(control_dir.path()));
}

fn old_answers(
    history: &crate::import::History,
    entry: &Entry,
    block: u32,
) -> (Vec<u8>, Vec<Vec<u8>>) {
    let (row, _) = history.point_row(
        entry,
        block,
        b"k",
        crate::availability::Provenance::Applied,
        &mut shukuzo_core::memory::Charge::default(),
    );
    let row = row.unwrap().unwrap();
    let value = Vec::from(crate::file::storage(row.payload()).unwrap().unwrap().bytes);
    let mut bodies = history
        .blocks()
        .bodies(block..=block, &mut shukuzo_core::memory::Charge::default())
        .unwrap();
    (value, bodies.remove(&block).expect("the empty body remains present"))
}
