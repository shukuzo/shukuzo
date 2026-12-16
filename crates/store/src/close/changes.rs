use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::code::declared::reader::Point;
use crate::import::index;

pub(crate) type Indices = BTreeMap<Entry, Ranges>;

fn push<T>(rows: &mut Vec<T>, row: T, charge: &mut Charge) -> Result<(), StoreError> {
    if rows.len() == rows.capacity() {
        let old = rows.capacity();
        let Some(doubled) = old.checked_mul(2) else { return Err(StoreError::SizeOverflow) };
        let capacity = doubled.max(1);
        let size = size_of::<T>();
        let Some(bytes) = capacity.checked_mul(size) else { return Err(StoreError::SizeOverflow) };
        charge.grow(bytes)?;
        let additional = capacity - rows.len();
        let Ok(()) = rows.try_reserve_exact(additional) else {
            return Err(StoreError::OutOfMemory);
        };
        charge.shrink(old * size_of::<T>());
    }
    rows.push(row);
    Ok(())
}

pub(crate) fn slot<'map, T>(
    map: &'map mut BTreeMap<Entry, Vec<T>>,
    entry: &Entry,
    charge: &mut Charge,
) -> Result<&'map mut Vec<T>, StoreError> {
    if !map.contains_key(entry) {
        let tree = crate::availability::tree_bytes::<(Entry, Vec<T>)>(1)?;
        let named = crate::availability::entry_bytes(entry)?;
        let Some(bytes) = tree.checked_add(named) else { return Err(StoreError::SizeOverflow) };
        charge.grow(bytes)?;
        let _ = map.insert(entry.clone(), Vec::new());
    }
    // reason: the vacant branch inserts this entry before lookup.
    Ok(map.get_mut(entry).expect("the schema entry was inserted"))
}

/// The schemas typing `blocks`: genesis by its own code, and each block by the code that executed
/// it, whose metadata is derived where `runtimes/3` lacks it on the instance that executed the
/// run's last block in `blocks`, under the `:heappages` that `heap_pages` reads at its parent.
pub(crate) fn prepared<F: Fn(u32) -> Result<Option<u64>, StoreError>>(
    state: &[crate::code::Run],
    execution: &[crate::code::Run],
    heap_pages: F,
    blocks: RangeInclusive<u32>,
) -> Result<Indices, StoreError> {
    let mut charge = Charge::default();
    let mut indices = Indices::new();
    if blocks.contains(&0) {
        let selected =
            state.iter().find(|run| run.states.contains(&0)).and_then(|run| run.selection.as_ref());
        let point = fresh_point(selected, None, &heap_pages)?;
        record_run(&blocks, 0..=0, point, None, &mut indices, &mut charge, None)?;
    }
    for crate::code::Run { states: range, selection: selected } in execution {
        let start = range.start().saturating_add(1).max(*blocks.start());
        let end = range.end().saturating_add(1).min(*blocks.end());
        if start <= end {
            let point = fresh_point(selected.as_ref(), crate::code::execution(end), &heap_pages)?;
            record_run(&blocks, start..=end, point, None, &mut indices, &mut charge, None)?;
        }
    }
    Ok(indices)
}

fn fresh_point<F: Fn(u32) -> Result<Option<u64>, StoreError>>(
    selected: Option<&crate::code::Selection>,
    executed: Option<u32>,
    heap_pages: &F,
) -> Result<Option<Point<'static>>, StoreError> {
    let Some(selected) = selected else { return Ok(None) };
    if selected.code().version().api_version(&crate::runtime::METADATA_API).is_none() {
        return Ok(None);
    }
    let metadata = match executed {
        Some(parent) => selected.code().executed_metadata(|| heap_pages(parent)),
        None => selected.code().metadata(),
    }?;
    if metadata.resolution().is_err() {
        return Ok(None);
    }
    Point::fresh(&metadata).map(Some)
}

/// Splits `span` into maximal contiguous sub-ranges whose parent state is kept in `held` or not.
pub(crate) fn split_kept(
    span: RangeInclusive<u32>,
    held: &[RangeInclusive<u32>],
    charge: &mut Charge,
) -> Result<Vec<(RangeInclusive<u32>, bool)>, StoreError> {
    let mut parts = Vec::new();
    let mut cursor = *span.start();
    let end = *span.end();
    for states in held {
        let first = if *states.start() == 0 { 0 } else { states.start().saturating_add(1) };
        let last = states.end().saturating_add(1);
        if last < cursor {
            continue;
        }
        if first > end {
            break;
        }
        if first > cursor {
            push(&mut parts, (cursor..=first - 1, false), charge)?;
            cursor = first;
        }
        let through = last.min(end);
        push(&mut parts, (cursor..=through, true), charge)?;
        let Some(next) = through.checked_add(1) else { return Ok(parts) };
        cursor = next;
        if cursor > end {
            return Ok(parts);
        }
    }
    if cursor <= end {
        push(&mut parts, (cursor..=end, false), charge)?;
    }
    Ok(parts)
}

/// An index's ranges in block order, each with its sources where the runtime declares any.
pub(crate) type Ranges = Vec<(RangeInclusive<u32>, Option<index::IndexRun>)>;

/// The ranges of an index entry first seen in `range`: unsourced before it within `blocks`, then
/// sourced by `sources`.
fn new_ranges(
    blocks: &RangeInclusive<u32>,
    range: &RangeInclusive<u32>,
    sources: index::IndexRun,
    charge: &mut Charge,
) -> Result<Ranges, StoreError> {
    let mut ranges = Vec::new();
    if blocks.start() < range.start() {
        push(&mut ranges, (*blocks.start()..=*range.start() - 1, None), charge)?;
    }
    push(&mut ranges, (range.clone(), Some(sources)), charge)?;
    Ok(ranges)
}

fn record_run(
    blocks: &RangeInclusive<u32>,
    range: RangeInclusive<u32>,
    mut point: Option<Point<'_>>,
    selected: Option<&BTreeSet<Entry>>,
    indices: &mut Indices,
    charge: &mut Charge,
    budget: Option<&Arc<Budget>>,
) -> Result<(), StoreError> {
    let indexed = selected.is_none() || !indices.is_empty();
    if indexed {
        let mut current_charge = crate::import::charge(budget, 0)?;
        let mut current = match point.as_mut() {
            Some(point) => {
                match index::schemas(point, selected, &mut current_charge)
                    .map_err(|cause| cause.index_sources(&range))
                {
                    Ok(schemas) => schemas,
                    // Closing cannot certify any index when a source is unknown.
                    Err(StoreError::IndexSources { blocks: _, cause: _ }) if selected.is_none() => {
                        BTreeMap::new()
                    }
                    Err(error) => return Err(error),
                }
            }
            None => BTreeMap::new(),
        };
        for (entry, ranges) in indices.iter_mut() {
            push(ranges, (range.clone(), current.remove(entry)), charge)?;
        }
        for (entry, found) in current {
            let ranges = new_ranges(blocks, &range, found, charge)?;
            charge.grow(crate::availability::tree_bytes::<(Entry, Ranges)>(1)?)?;
            let _ = indices.insert(entry, ranges);
        }
        charge.absorb(current_charge);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
