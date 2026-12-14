use crate::state::flat::{self, Ranges, Trie};

/// Records a fixture range older than the key's current version.
pub(crate) fn remember<K: redb::Key + 'static>(
    trie: &mut Trie<'_, K>,
    key: &K::SelfType<'_>,
    range: u32,
) -> Result<(), crate::StoreError> {
    flat::update_ranges(trie, key, |history| Some(Ranges::with(Some(history), range)))
}
