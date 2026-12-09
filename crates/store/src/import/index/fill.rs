//! Index files of closed ranges no closing wrote: the genesis block's, and those of ranges closed
//! before their index's derivation existed. The first lookup over such a range derives its file
//! and publishes it, so every later lookup reads it and the store never looks for absent files.

use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use shukuzo_core::merkle::Entry;

use crate::close::changes::Indices;
use crate::file::{self, Kind};
use crate::import::index::identity::{Interpretation, Occurrence};
use crate::import::index::{Rows, RunBuilder};
use crate::{Store, StoreError};

/// One index file to write.
pub(crate) struct Missing {
    index: Entry,
    occurrence: Occurrence,
    blocks: RangeInclusive<u32>,
    snapshot: bool,
}

const _: () = assert!(
    size_of::<Missing>() <= size_of::<Entry>() + 16,
    "a missing file is its entry, its blocks and two flags",
);

/// Whether `blocks` meet the blocks validation has not reached.
fn unreached(unvalidated: Option<&RangeInclusive<u32>>, blocks: &RangeInclusive<u32>) -> bool {
    unvalidated.is_some_and(|gap| gap.start() <= blocks.end() && blocks.start() <= gap.end())
}

/// Writes the file of `index`'s `occurrence` holding block `from`, when closing wanted it and
/// the catalogue still lacks it. The caller holds the closing slot.
pub(crate) fn derive(
    store: &Arc<Store>,
    index: &Entry,
    occurrence: Occurrence,
    from: u32,
) -> Result<(), StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let range = from / blocks_per_file * blocks_per_file;
    let span = range..=range.saturating_add(blocks_per_file - 1);
    let unvalidated = store.core().published.load().published.unvalidated.clone();
    let Some((indices, missing)) = discover(store, &span, unvalidated.as_ref())? else {
        return Ok(());
    };
    match missing.iter().find(|one| {
        one.index == *index && one.occurrence == occurrence && one.blocks.contains(&from)
    }) {
        Some(one) => write(store, &indices, one),
        None => Ok(()),
    }
}

/// The files the closed history lacks within `span`, with the declarations of their indices,
/// leaving out the blocks of `unvalidated`, or `None` before the store has a history point.
fn discover(
    store: &Store,
    span: &RangeInclusive<u32>,
    unvalidated: Option<&RangeInclusive<u32>>,
) -> Result<Option<(Indices, Vec<Missing>)>, StoreError> {
    let published = store.core().published.load_full();
    let Some(origin) = published.history_start(store.chain().blocks_per_file())? else {
        return Ok(None);
    };
    let Some(history) = crate::store::metadata_row(published.metadata()?, crate::store::FIRST)?
    else {
        return Ok(None);
    };
    // reason: closing reaches the committed head, and a fill reads up to the finalized one.
    let Some(finalized) = published.published.finalized() else { return Ok(None) };
    let closed = (origin.changes() - 1).min(*span.end()).min(finalized.number());
    let first = history.max(*span.start());
    if closed < first {
        return Ok(Some((Indices::new(), Vec::new())));
    }
    let bodies = BTreeSet::from([Entry::Extrinsics]);
    let typing = crate::close::changes::Typing { entries: &bodies, indices: None };
    let (_, indices, _charge) =
        crate::close::changes::schemas(store, &published, typing, first..=closed, None)?;
    let interpretation = &store.core().interpretation;
    let catalogue = &published.published.catalogue;
    let floor = published.published.first_kept;
    let mut wanted = Vec::new();
    for occurrence in Occurrence::ALL {
        let from = if occurrence == Occurrence::Keys {
            first.max(crate::import::keys_after(history))
        } else {
            first
        };
        for (index, sources) in &indices {
            crate::close::wanted_ranges(
                &mut wanted,
                index,
                sources,
                &super::ranges(sources),
                from..=closed,
                occurrence,
                store.chain().extension(),
            )?;
        }
    }
    let mut missing = Vec::new();
    if first == 0 && !unreached(unvalidated, &(0..=0)) {
        genesis_snapshots(&indices, interpretation, catalogue, &mut missing)?;
    }
    let blocks_per_file = store.chain().blocks_per_file();
    let requests = crate::close::missing_indices(wanted, interpretation, catalogue)?;
    for request in requests {
        let occurrence = request.occurrence().expect("a writer selects one occurrence kind");
        let mut next = Some(*request.blocks().start());
        while let Some(from) = next.filter(|from| request.blocks().contains(from)) {
            let through =
                if from == 0 { 0 } else { gap_end(from, *request.blocks().end(), blocks_per_file) };
            if from >= floor && !unreached(unvalidated, &(from..=through)) {
                missing.push(Missing {
                    index: request.index().clone(),
                    occurrence,
                    blocks: from..=through,
                    snapshot: false,
                });
            }
            next = through.checked_add(1);
        }
    }
    Ok(Some((indices, missing)))
}

/// Queues the genesis Keys snapshot of every index whose sources are declared at block 0 and
/// whose snapshot the catalogue lacks.
fn genesis_snapshots(
    indices: &Indices,
    interpretation: &Interpretation,
    catalogue: &crate::store::Catalogue,
    missing: &mut Vec<Missing>,
) -> Result<(), StoreError> {
    for (index, sources) in indices {
        let physical = interpretation.entry(Occurrence::Keys, index)?;
        let genesis = Kind::Storage(file::Storage::Snapshot(physical));
        if super::ranges(sources).first().is_some_and(|range| range.contains(&0))
            && catalogue.get(&(genesis, 0)).is_none()
        {
            missing.push(Missing {
                index: index.clone(),
                occurrence: Occurrence::Keys,
                blocks: 0..=0,
                snapshot: true,
            });
        }
    }
    Ok(())
}

/// Derives `one` from the closed history, as a query captures it, and publishes it.
fn write(store: &Arc<Store>, indices: &Indices, one: &Missing) -> Result<(), StoreError> {
    if let Some(error) = store.core().failure(crate::store::Site::Derive) {
        return Err(error);
    }
    let Missing { index, occurrence, blocks, snapshot } = one;
    let start = *blocks.start();
    let physical = store.core().interpretation.entry(*occurrence, index)?;
    let state = store.state()?;
    let mut staged = None;
    let record = if *snapshot {
        let declarations = indices.get(index).ok_or(StoreError::UnknownIndex { block: start })?;
        let derived = super::snapshot(store, None, index, declarations, start, None, None)?;
        let rows = Rows::Snapshot { snapshot: &derived, active: None };
        super::record(
            store,
            &state,
            file::Storage::Snapshot(physical),
            blocks.clone(),
            &rows,
            &mut staged,
        )?
    } else {
        let head = store.finalized(None)?.ok_or(StoreError::MissingHead)?;
        let requested = crate::import::Requested {
            entries: Some(BTreeSet::from([index.clone()])),
            blocks: blocks.clone(),
        };
        let history = store.history(&head, &[requested], None)?;
        history.lookup_sources(store, index, *occurrence, blocks, None)?;
        let lease = {
            let _files_guard = store.core().files.read();
            store.core().lease(start.saturating_sub(1))
        };
        let mut ordered = RunBuilder::new(store, start, None, Arc::new(lease))?;
        let wanted = history.wanted(index, blocks.clone())?.kind(*occurrence);
        super::prepare::derive(&history, wanted, &[&[]], &mut ordered, None, None)?;
        let runs = ordered.finish()?;
        let rows = Rows::Runs { runs: &runs, active: None };
        super::record(
            store,
            &state,
            file::Storage::Changes(physical),
            blocks.clone(),
            &rows,
            &mut staged,
        )?
    };
    store.core().reach(crate::probe::Site::Fault(crate::store::Site::Written));
    let _ = super::publish(store, state, vec![record], &mut [staged])?;
    Ok(())
}

/// The last block of the file range holding `first`, or `last` when it comes first.
fn gap_end(first: u32, last: u32, blocks_per_file: u32) -> u32 {
    let file_end =
        (u64::from(first) / u64::from(blocks_per_file) + 1) * u64::from(blocks_per_file) - 1;
    // reason: the capped file end cannot exceed its u32 cap.
    u32::try_from(file_end.min(u64::from(last))).expect("the capped file end fits in 32 bits")
}

#[cfg(test)]
mod tests;
