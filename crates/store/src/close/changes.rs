use core::ops::RangeInclusive;
use std::collections::BTreeMap;

use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::code::declared::reader::Point;
use crate::code::history;
use crate::import::index;

pub(crate) type Indices = BTreeMap<Entry, Ranges>;

/// The schemas typing `blocks`: genesis by its own code, and each block by the code that executed
/// it. Missing metadata is derived on the instance that executed the
/// run's last block in `blocks`, under the `:heappages` that `heap_pages` reads at its parent.
pub(crate) fn prepared<F: Fn(u32) -> Result<Option<u64>, StoreError>>(
    state: &[crate::code::Run],
    execution: &[crate::code::Run],
    heap_pages: F,
    blocks: RangeInclusive<u32>,
) -> Result<Indices, StoreError> {
    let mut indices = Indices::new();
    let runs = execution.iter().map(|run| (run.states.clone(), run.selection.as_ref()));
    for typed in crate::code::typing(runs, &blocks) {
        let selected = match typed.context {
            sp_core::traits::CallContext::Offchain => state
                .iter()
                .find(|run| run.states.contains(&0))
                .and_then(|run| run.selection.as_ref()),
            sp_core::traits::CallContext::Onchain => typed.value,
        };
        let point =
            fresh_point(selected, crate::code::execution(*typed.blocks.end()), &heap_pages)?;
        record_run(&blocks, typed.blocks, point, &mut indices)?;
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
            history::push(&mut parts, (cursor..=first - 1, false), charge)?;
            cursor = first;
        }
        let through = last.min(end);
        history::push(&mut parts, (cursor..=through, true), charge)?;
        let Some(next) = through.checked_add(1) else { return Ok(parts) };
        cursor = next;
        if cursor > end {
            return Ok(parts);
        }
    }
    if cursor <= end {
        history::push(&mut parts, (cursor..=end, false), charge)?;
    }
    Ok(parts)
}

/// An index's ranges in block order, each with its sources where the runtime declares any.
pub(crate) type Ranges = Vec<(RangeInclusive<u32>, Option<index::IndexRun>)>;

fn record_run(
    blocks: &RangeInclusive<u32>,
    range: RangeInclusive<u32>,
    mut point: Option<Point<'_>>,
    indices: &mut Indices,
) -> Result<(), StoreError> {
    let mut charge = Charge::default();
    let mut current = match point.as_mut() {
        Some(point) => match index::schemas(point, None, &mut charge)
            .map_err(|cause| cause.index_sources(&range))
        {
            Ok(schemas) => schemas,
            // Closing cannot certify any index when a source is unknown.
            Err(StoreError::IndexSources { blocks: _, cause: _ }) => BTreeMap::new(),
            Err(error) => return Err(error),
        },
        None => BTreeMap::new(),
    };
    for (entry, ranges) in indices.iter_mut() {
        ranges.push((range.clone(), current.remove(entry)));
    }
    for (entry, found) in current {
        let mut ranges = Vec::new();
        if blocks.start() < range.start() {
            ranges.push((*blocks.start()..=*range.start() - 1, None));
        }
        ranges.push((range.clone(), Some(found)));
        let _ = indices.insert(entry, ranges);
    }
    Ok(())
}
