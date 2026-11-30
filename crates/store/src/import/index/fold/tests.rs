use crate::import::index::fold::Fold;
use crate::import::index::tests::{entry, extension, metadata, path, schema};
use crate::import::index::{Folded, Wanted};
use scale_info::TypeInfo as _;
use shukuzo_core::merkle::Entry;
use sp_core::crypto::AccountId32;

/// The per-plan fold state outlives each source entry, so its capacity stays charged to the
/// fold across source boundaries and is charged once.
#[test]
fn folded_capacity_stays_charged_across_sources() {
    let sources = [entry("First"), entry("Second")];
    let index = Entry::Index(path(AccountId32::type_info()));
    let mut selected = schema(&metadata(false), &extension(false), &index).unwrap().unwrap();
    selected.retain(|entry, _| sources.contains(entry));
    let schemas = [(0..=6, Some(selected))];
    let wanted =
        [Wanted { index: &index, occurrence: None, declarations: &schemas[..], blocks: 1..=6 }];
    let extension = extension(false);
    let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(16 << 20).unwrap());
    let mut fold = Fold::new(&wanted, &[], &extension, 0, budget.charge(0).unwrap(), 1).unwrap();
    let before = budget.remaining_shared();
    for source in &sources {
        assert!(fold.begin(source).unwrap().unwrap().member());
        assert!(fold.end(&mut |_, _| Ok(true)).unwrap());
        assert!(fold.folded.capacity() > 0);
        assert_eq!(
            before - budget.remaining_shared(),
            fold.folded.capacity() * size_of::<Folded>(),
            "after {source:?}"
        );
    }
}
