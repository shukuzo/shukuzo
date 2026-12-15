use scale_info::TypeInfo as _;
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;

use crate::import::index::identity::Occurrence;
use crate::store::backend::tests::Signed;

/// A fill reads through GRANDPA's head while the bound commit has closed history up to the
/// committed head above it: every index file a fill finds missing ends at the finalized head or
/// below, and the last reaches it.
#[test]
fn a_fill_ends_at_the_finalized_head_below_the_closed_history() {
    let code = crate::import::tests::kept::runtime(false);
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, headers) = crate::store::backend::tests::committed::past_the_bound(
        &chain,
        chain.open(directory.path(), None),
        &[],
    );
    crate::store::backend::tests::finalize(
        &store,
        &[&headers[1]],
        chain.justify(&headers[1]),
        Vec::new(),
    )
    .unwrap();
    crate::store::backend::tests::settle(&store).unwrap();
    let finalized = headers[1].number;
    let origin =
        store.core().published.load_full().history_start(chain.blocks_per_file).unwrap().unwrap();
    assert_eq!(origin.changes() - 1, headers[2].number);
    let index = Entry::Index(crate::import::index::tests::path(AccountId32::type_info()));
    let span = 0..=chain.blocks_per_file - 1;
    let closed =
        crate::import::index::fill::Closed::of(&store, &span, &index, None).unwrap().unwrap();
    let missing = closed.missing(&store).unwrap();
    let ends: Vec<_> = missing
        .iter()
        .filter(|one| one.occurrence == Occurrence::Events)
        .map(|one| *one.blocks.end())
        .collect();
    assert_eq!(ends.iter().max(), Some(&finalized), "{ends:?}");
}
