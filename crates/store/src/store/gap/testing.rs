use crate::store::gap::Derived;
use crate::{Store, StoreError};

/// The required-finality frontier from the first configured hard fork. Ancestry below that
/// floor authenticates history but derives no earlier authority set.
pub fn finality_validated(store: &Store) -> Result<Option<u32>, StoreError> {
    let _files_guard = store.core.files.read();
    let published = store.core.published.load_full();
    let floor = published.published.window(store).start;
    let first = store.chain().first_hard_fork().1;
    if floor > first || published.published.lowest.is_none_or(|lowest| lowest > first) {
        return Ok(None);
    }
    match store.derive_sets_from(&std::collections::BTreeMap::new(), &published, floor)? {
        Derived::Complete { sets, kept: _ } => {
            store.sets.store(Some(sets));
            Ok(published.published.committed.map(|head| head.number()))
        }
        Derived::Required { number, kept: _, changes: _ } => {
            Ok(number.checked_sub(1).filter(|number| *number >= first))
        }
    }
}
