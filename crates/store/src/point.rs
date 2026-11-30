//! A changes file's authenticated Keys, read once to derive what names the file's keys: a kept
//! segment's key index, and the ranges of the flat rows of executed or pruned history.

use std::sync::Arc;

use shukuzo_core::merkle::Entry;

use crate::{StoreError, file};
use shukuzo_core::memory::Budget;

pub(crate) struct ChangesKeys<'pages> {
    from: u32,
    keys: file::raw::paged::Pages<'pages>,
    budget: Option<Arc<Budget>>,
}

impl<'pages> ChangesKeys<'pages> {
    /// The region's Keys reader.
    pub(crate) fn keys(&mut self) -> &mut file::raw::paged::Pages<'pages> {
        &mut self.keys
    }
}

/// Derives successors from authenticated run metadata without decoding a payload again.
pub(crate) fn derive<'pages>(
    mut pages: file::raw::Pages<'pages>,
    kind: &file::Storage,
    from: u32,
    budget: Option<&Arc<Budget>>,
) -> Result<Option<ChangesKeys<'pages>>, StoreError> {
    if !matches!(kind, file::Storage::Changes(Entry::Main(_) | Entry::Child(_))) {
        return Ok(None);
    }
    let _working_guard = crate::import::charge(budget, pages.row_required()?)?;
    // reason: pruning must refuse damaged runs before opening its write transaction.
    let mut runs = pages.runs(&core::ops::Bound::Unbounded);
    while runs.next()?.is_some() {}
    Ok(written(pages, kind, from, budget))
}

/// Successor recording reads one file at a time under the caller's resource.
pub(crate) fn written<'pages>(
    keys: file::raw::Pages<'pages>,
    kind: &file::Storage,
    from: u32,
    budget: Option<&Arc<Budget>>,
) -> Option<ChangesKeys<'pages>> {
    if matches!(kind, file::Storage::Changes(Entry::Main(_) | Entry::Child(_))) {
        Some(ChangesKeys { from, keys: keys.release_workspace(), budget: budget.cloned() })
    } else {
        None
    }
}

/// Drops the file range of `removed`, changes files of `entry` in one file range that leave the
/// catalogue in order, from the flat rows of the keys their Keys hold, except where a file of
/// the range that `ranges` keeps, or a later file of `removed`, holds the key: the last file
/// of the range to leave holding a key drops the range once.
pub(crate) fn forget(
    core: &crate::store::Core,
    tables: &mut crate::state::flat::Tables<'_>,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    mut removed: Vec<ChangesKeys<'_>>,
) -> Result<(), StoreError> {
    let crate::state::flat::Tables { main: state, children } = tables;
    let Some(first) = removed.first() else { return Ok(()) };
    let range = first.from / core.chain.blocks_per_file();
    let mut kept = Vec::new();
    for file in crate::import::history::point::sources(catalogue, entry, range) {
        let ((kind, _), held) = file.row();
        let pin = held.held(&core.chain.genesis_hash(), kind);
        let bytes = pin.read_bytes()?;
        kept.push(pin.into_raw(bytes)?);
    }
    let child = match entry {
        Entry::Child(child) => Some(
            [sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, child.as_ref()]
                .concat(),
        ),
        Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
    };
    for index in 0..removed.len() {
        // reason: `index` is below the length, so the split after it is in range.
        let (leaving, later) =
            removed.split_at_mut_checked(index + 1).expect("an index below the length");
        // reason: the split holds `index + 1` files before it.
        let leaving = leaving.last_mut().expect("a leaving file at the index");
        let _working_guard =
            crate::import::charge(leaving.budget.as_ref(), leaving.keys.row_required()?)?;
        let mut runs = leaving.keys.runs(&core::ops::Bound::Unbounded);
        while let Some(run) = runs.next()? {
            let key = run.key();
            if held(&mut kept, key)? || held(later.iter_mut().map(|later| &mut later.keys), key)? {
                continue;
            }
            match &child {
                None => crate::state::flat::forget(state, &key, range)?,
                Some(child) => {
                    crate::state::flat::forget(children, &(child.as_slice(), key), range)?
                }
            }
        }
    }
    Ok(())
}

/// Whether any of `files` holds a run of `key`.
fn held<'files, 'pages: 'files>(
    files: impl IntoIterator<Item = &'files mut file::raw::paged::Pages<'pages>>,
    key: &[u8],
) -> Result<bool, StoreError> {
    for pages in files {
        if pages.run_of(key)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use shukuzo_core::merkle::{Entry, StorageBytes};

    use crate::file;
    use crate::file::raw::paged;
    use crate::point::derive;

    #[test]
    fn successor_facts_are_charged_before_growth() {
        let rows = (0_u32..=256)
            .map(|key| {
                file::raw::storage(
                    &key.to_be_bytes(),
                    1,
                    Some(StorageBytes::inline(b"value")),
                    1024,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let (output, descriptor, _) =
            paged::tests::written(&rows, file::Domain { first: 1, last: 1 });
        let reader = paged::tests::open(&output, &descriptor);
        let required = reader.row_required().unwrap();
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(8 << 20).unwrap());
        let occupied = budget.charge(budget.remaining_shared() - required + 1).unwrap();
        let kind = file::Storage::Changes(Entry::Main(Entry::of(rows[0].key()).into_owned()));
        let error = derive(reader, &kind, 1, Some(&budget)).err().unwrap();
        assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
        assert_eq!(budget.remaining_shared(), required - 1);
        drop(occupied);
        assert_eq!(budget.remaining_shared(), budget.limit());
        let readers =
            (0..256).map(|_| paged::tests::open(&output, &descriptor)).collect::<Vec<_>>();
        let mut pending = Vec::with_capacity(readers.len());
        let (_, peak) = crate::tests::allocated(|| {
            for reader in readers {
                pending.push(derive(reader, &kind, 1, Some(&budget)).unwrap().unwrap());
            }
        });
        assert!(
            peak <= required,
            "prepared readers kept {peak} bytes beyond their one-file workspace {required}"
        );
        assert_eq!(budget.remaining_shared(), budget.limit());
        drop(pending);
        // A damaged page is refused before any flat row changes.
        // Pages start the region.
        std::os::unix::fs::FileExt::write_all_at(&output, &[0xFF; 8], 4).unwrap();
        let reader = paged::tests::open(&output, &descriptor);
        let error = derive(reader, &kind, 1, Some(&budget)).err().unwrap();
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        assert_eq!(budget.remaining_shared(), budget.limit());
    }

    /// Deriving successors walks the runs and assembles no value, so a value spanning pages
    /// adds nothing to the row workspace it is charged.
    #[test]
    fn successor_facts_hold_no_assembled_value() {
        let spanning = 12 * paged::PAGE + paged::PAGE / 2;
        let mut state = 59_u64;
        let rows = (0_u32..3)
            .map(|key| {
                let value = (0..spanning)
                    .map(|_| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        (state >> 56) as u8
                    })
                    .collect::<Vec<_>>();
                file::raw::storage(
                    &key.to_be_bytes(),
                    1,
                    Some(StorageBytes::inline(&value)),
                    32 << 20,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let (output, descriptor, _) =
            paged::tests::written(&rows, file::Domain { first: 1, last: 1 });
        let reader = paged::tests::open(&output, &descriptor);
        let (charged, value) = (reader.row_required().unwrap(), reader.required().unwrap());
        drop(reader);
        assert!(value - charged > spanning, "{value} {charged}");
        let kind = file::Storage::Changes(Entry::Main(Entry::of(rows[0].key()).into_owned()));
        let (_, peak) = crate::tests::allocated(|| {
            derive(paged::tests::open(&output, &descriptor), &kind, 1, None).unwrap()
        });
        assert!(peak <= charged, "deriving held {peak} of {charged}");
    }
}
