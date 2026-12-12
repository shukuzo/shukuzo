use scale_info::TypeInfo as _;
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;
use sp_storage::well_known_keys::CODE;

use crate::import::index::identity::Occurrence;
use crate::store::backend::tests::committed::past_the_bound;
use crate::store::backend::tests::{Signed, finalize, settle};

#[test]
fn index_gaps_end_at_the_configured_last_file_range() {
    let first = u32::MAX - 4;
    for (blocks_per_file, expected) in [
        (1, (first..=u32::MAX).map(|number| number..=number).collect::<Vec<_>>()),
        (3, vec![first..=first, first + 1..=u32::MAX - 1, u32::MAX..=u32::MAX]),
        (16, core::iter::once(first..=u32::MAX).collect()),
        (4096, core::iter::once(first..=u32::MAX).collect()),
    ] {
        let mut next = Some(first);
        let mut scheduled = Vec::new();
        while let Some(from) = next {
            let end = super::gap_end(from, u32::MAX, blocks_per_file);
            scheduled.push(from..=end);
            next = end.checked_add(1);
        }
        assert_eq!(scheduled, expected, "blocks per file {blocks_per_file}");
    }
}

/// A fill reads through GRANDPA's head while the bound commit has closed history up to the
/// committed head above it: every index file a fill finds missing ends at the finalized head or
/// below, and the last reaches it.
#[test]
fn a_fill_ends_at_the_finalized_head_below_the_closed_history() {
    let code = crate::import::tests::kept::runtime(false);
    let chain = Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    settle(&store).unwrap();
    let finalized = headers[1].number;
    let origin =
        store.core().published.load_full().history_start(chain.blocks_per_file).unwrap().unwrap();
    assert_eq!(origin.changes() - 1, headers[2].number);
    let index = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let span = 0..=chain.blocks_per_file - 1;
    let closed = super::Closed::of(&store, &span, &index, None).unwrap().unwrap();
    let missing = closed.missing(&store).unwrap();
    let ends: Vec<_> = missing
        .iter()
        .filter(|one| one.occurrence == Occurrence::Events)
        .map(|one| *one.blocks.end())
        .collect();
    assert_eq!(ends.iter().max(), Some(&finalized), "{ends:?}");
}

/// A fill after an upgrade whose range reaches past GRANDPA's head waits, its mark kept, and fills
/// the range and ends once the head reaches the closed history.
#[test]
fn a_fill_waits_for_the_finalized_head_to_reach_its_range() {
    let code = crate::import::tests::kept::runtime(false);
    let chain = Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = past_the_bound(&chain, chain.open(directory.path(), None), &[]);
    finalize(&store, &[&headers[1]], chain.justify(&headers[1]), Vec::new()).unwrap();
    settle(&store).unwrap();
    let write = store.core().db.begin_write().unwrap();
    let mut metadata = write.open_table(crate::store::METADATA).unwrap();
    let _ = metadata.insert(crate::store::UNFILLED, 0).unwrap();
    drop(metadata);
    store.commit_flushed(write, store.core().facts()).unwrap();
    assert_eq!((store.fill().unwrap(), unfilled(&store)), (None, Some(0)));
    finalize(&store, &[&headers[2]], chain.justify(&headers[2]), Vec::new()).unwrap();
    settle(&store).unwrap();
    assert_eq!((store.fill().unwrap(), unfilled(&store)), (None, None));
}

/// The first block the fill after an upgrade has not reached.
fn unfilled(store: &crate::Store) -> Option<u32> {
    super::mark(&store.core().published.load_full()).unwrap()
}
