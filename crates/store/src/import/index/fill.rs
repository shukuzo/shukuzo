//! Index files closing wants that the catalogue lacks: the Keys snapshot where kept history
//! starts, at the first history point or the pruning floor above it, which no changes closing
//! covers, and those of ranges closed before their index's derivation existed, which the closing
//! worker derives after the upgrade to version 7, in ascending file ranges behind a mark. Each
//! range's files are written as its closing writes them, through its writer, into one Index file
//! holding every index's regions. A lookup at or above the mark that lacks a file fills its range
//! first, as before the fill; a lookup still without its file derives the file in memory only to
//! return its refusal: one that derives is missing by damage.

use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;
use sp_core::traits::CallContext;

use crate::file::{self, Kind};
use crate::import::index::identity::Occurrence;
use crate::import::index::{RunBuilder, Snapshot, Sources, Wanted};
use crate::store::{BlockTimes, Committed, ReadView};
use crate::{Store, StoreError, close, schema};
use close::changes::Indices;

/// One index file closing wants.
struct Missing<'index> {
    index: &'index Entry,
    occurrence: Occurrence,
    blocks: RangeInclusive<u32>,
}

const _: () =
    assert!(size_of::<Missing<'_>>() <= 24, "a missing file is its index, occurrence and blocks",);

impl Missing<'_> {
    /// Whether the file is its index's snapshot at `history`, where kept history starts: Keys
    /// changes start after it.
    fn snapshot(&self, history: u32) -> bool {
        self.occurrence == Occurrence::Keys && *self.blocks.start() == history
    }
}

/// The closed blocks of a span with the declarations of the indices typed over them and of the
/// bodies their signers read, charged while they live.
struct Closed {
    blocks: RangeInclusive<u32>,
    history: u32,
    indices: Indices,
    bodies: Vec<(RangeInclusive<u32>, Option<schema::FileSchema>)>,
    _charge: Charge,
}

impl Closed {
    /// The block where kept history starts and the closed blocks of `span` from there the
    /// finalized head reaches in `published`, or `None` where `span` holds none.
    fn blocks(
        store: &Store,
        published: &Committed,
        span: &RangeInclusive<u32>,
    ) -> Result<Option<(u32, RangeInclusive<u32>)>, StoreError> {
        let Some((history, frontier)) = kept(store, published)? else { return Ok(None) };
        // reason: closing reaches the committed head, and a fill reads up to the finalized one.
        let Some(finalized) = published.published.finalized() else { return Ok(None) };
        let closed = (frontier - 1).min(*span.end()).min(finalized.number());
        let first = history.max(*span.start());
        if first > closed {
            return Ok(None);
        }
        Ok(Some((history, first..=closed)))
    }

    /// The closed blocks of `span` typed for `index` under `budget`, or `None` where `span` holds
    /// none.
    fn of(
        store: &Store,
        span: &RangeInclusive<u32>,
        index: &Entry,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Option<Self>, StoreError> {
        let published = store.core().published.load_full();
        let Some((history, blocks)) = Self::blocks(store, &published, span)? else {
            return Ok(None);
        };
        let (typed, _typed) = crate::code::history::typed_in(
            store,
            &published,
            typing(history, &blocks),
            None,
            budget,
        )?;
        let selected = BTreeSet::from([index.clone()]);
        Self::typed(store, &typed, history, blocks, Some(&selected), budget).map(Some)
    }

    /// `blocks`, whose kept history starts at `history`, typed for the indices `selected` names,
    /// every index when it names none, under the code runs `typed` over them.
    fn typed(
        store: &Store,
        typed: &[(RangeInclusive<u32>, Option<crate::runtime::Metadata>, CallContext)],
        history: u32,
        blocks: RangeInclusive<u32>,
        selected: Option<&BTreeSet<Entry>>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Self, StoreError> {
        let entries = BTreeSet::from([Entry::Extrinsics]);
        let selection = close::changes::Typing { entries: &entries, indices: selected };
        let span = typing(history, &blocks);
        let (mut schemas, indices, charge) =
            close::changes::declared(store, selection, span, typed, budget)?;
        let bodies = schemas.remove(&Entry::Extrinsics).unwrap_or(Vec::new());
        Ok(Self { blocks, history, indices, bodies, _charge: charge })
    }

    /// The declarations of `one`'s index over these blocks.
    fn declarations(&self, one: &Missing<'_>) -> Result<&close::changes::Ranges, StoreError> {
        self.indices.get(one.index).ok_or(StoreError::UnknownIndex { block: *one.blocks.start() })
    }

    /// The files closing wants of these blocks that the catalogue lacks, one per file range,
    /// leaving out the blocks below the kept history, the changes whose first parent state pruning
    /// retired, and the blocks validation has not reached.
    fn missing(&self, store: &Store) -> Result<Vec<Missing<'_>>, StoreError> {
        let published = store.core().published.load_full();
        let catalogue = &published.published.catalogue;
        let floor = published.published.first_kept;
        let unvalidated = published.published.unvalidated.as_ref();
        let (first, closed) = self.blocks.clone().into_inner();
        let mut wanted = Vec::new();
        for occurrence in Occurrence::ALL {
            let from = match occurrence {
                Occurrence::Keys => first.max(crate::import::keys_after(self.history)),
                Occurrence::Events | Occurrence::Signers => first,
            };
            for (index, sources) in &self.indices {
                close::wanted_ranges(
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
        let point = self.history;
        if first == point && !unreached(unvalidated, &(point..=point)) {
            for (index, sources) in &self.indices {
                let physical = Occurrence::Keys.entry(index)?;
                let snapshot = Kind::Storage(file::Storage::Snapshot(physical));
                if super::ranges(sources).first().is_some_and(|range| range.contains(&point))
                    && catalogue.range(&snapshot, ..=point).next_back().is_none()
                {
                    let blocks = point..=point;
                    missing.push(Missing { index, occurrence: Occurrence::Keys, blocks });
                }
            }
        }
        let blocks_per_file = store.chain().blocks_per_file();
        for request in close::missing_indices(wanted, catalogue)? {
            let mut next = Some(*request.blocks().start());
            while let Some(from) = next.filter(|from| request.blocks().contains(from)) {
                let through = if from == 0 {
                    0
                } else {
                    gap_end(from, *request.blocks().end(), blocks_per_file)
                };
                if from.checked_sub(1).is_none_or(|parent| parent >= floor)
                    && !unreached(unvalidated, &(from..=through))
                {
                    missing.push(Missing {
                        index: request.index(),
                        occurrence: request.occurrence(),
                        blocks: from..=through,
                    });
                }
                next = through.checked_add(1);
            }
        }
        Ok(missing)
    }
}

/// The blocks typing `blocks` reads: from the parent of the first, whose state the first range's
/// Keys changes start from, as closing types them, but not below kept history from `history`.
fn typing(history: u32, blocks: &RangeInclusive<u32>) -> RangeInclusive<u32> {
    blocks.start().saturating_sub(1).max(history)..=*blocks.end()
}

/// Whether `blocks` meet the blocks validation has not reached.
fn unreached(unvalidated: Option<&RangeInclusive<u32>>, blocks: &RangeInclusive<u32>) -> bool {
    unvalidated.is_some_and(|gap| gap.start() <= blocks.end() && blocks.start() <= gap.end())
}

/// The block where kept history starts in `published`, the first history point or the pruning
/// floor above it, and the first block closing has not closed, or `None` before a history point.
fn kept(store: &Store, published: &Committed) -> Result<Option<(u32, u32)>, StoreError> {
    let Some(origin) = published.history_start(store.chain().blocks_per_file())? else {
        return Ok(None);
    };
    let Some(point) = crate::store::metadata_row(published.metadata()?, crate::store::FIRST)?
    else {
        return Ok(None);
    };
    Ok(Some((point.max(published.published.first_kept), origin.changes())))
}

/// The first block the fill after an upgrade has not reached in `published`, `None` once it has
/// reached the closed history.
pub(crate) fn mark(published: &Committed) -> Result<Option<u32>, StoreError> {
    crate::store::metadata_row(published.metadata()?, crate::store::UNFILLED)
}

/// Fills the file range at the mark, as [`fill`] fills a range, and records its changes file with
/// the mark advanced past it in one transaction, removing the mark with the range that reaches
/// the blocks closing has closed. Returns the closed blocks the fill has yet to reach, or `None`
/// once it has reached them all or while its range waits for the finalized head. The caller holds
/// the closing slot, under which closing has nothing to close in `published`.
pub(crate) fn step(
    store: &Arc<Store>,
    published: &Committed,
) -> Result<Option<RangeInclusive<u32>>, StoreError> {
    let Some(mark) = mark(published)? else { return Ok(None) };
    let Some((first, frontier)) = kept(store, published)?
        .map(|(history, frontier)| (history.max(mark), frontier))
        .filter(|(first, frontier)| first < frontier)
    else {
        record(store, Vec::new(), None)?;
        return Ok(None);
    };
    let blocks_per_file = store.chain().blocks_per_file();
    let start = first / blocks_per_file * blocks_per_file;
    let end = start.saturating_add(blocks_per_file - 1).min(frontier - 1);
    if published.published.finalized().is_none_or(|head| head.number() < end) {
        return Ok(None);
    }
    let written = range(store, &(start..=end), Some(&store.read_view()))?;
    // reason: `end` lies below the first block closing has not closed.
    let next = end + 1;
    let left = Some(next..=frontier - 1).filter(|left| !left.is_empty());
    record(store, written, left.as_ref().map(|left| *left.start()))?;
    Ok(left)
}

/// Derives and publishes each index file closing wants within the file ranges `span` meets that
/// the catalogue lacks, leaving unwritten each whose derivation refuses, as closing does. The
/// caller holds the closing slot.
pub(crate) fn fill(store: &Store, span: &RangeInclusive<u32>) -> Result<(), StoreError> {
    let published = store.core().published.load_full();
    let Some((_, blocks)) = Closed::blocks(store, &published, span)? else { return Ok(()) };
    let blocks_per_file = store.chain().blocks_per_file();
    let mut next = Some(*blocks.start() / blocks_per_file * blocks_per_file);
    while let Some(start) = next.filter(|start| start <= blocks.end()) {
        let end = start.saturating_add(blocks_per_file - 1);
        publish(store, range(store, &(start..=end), None)?)?;
        next = end.checked_add(1);
    }
    Ok(())
}

/// Derives and publishes the files of the file range holding `from` for a lookup at or above the
/// mark, as a fill step derives the range. The caller holds the closing slot.
pub(crate) fn lookup(store: &Arc<Store>, from: u32) -> Result<(), StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let start = from / blocks_per_file * blocks_per_file;
    let end = start.saturating_add(blocks_per_file - 1);
    publish(store, range(store, &(start..=end), Some(&store.read_view()))?)
}

/// Derives each index file closing wants within the file range `span` that the catalogue lacks,
/// publishing the Keys snapshot where kept history starts, which the range's changes derive from,
/// and returning the range's changes file for the caller to record, leaving unwritten each whose
/// derivation refuses and, after the fact, each whose sources `view` lacks.
fn range(
    store: &Store,
    span: &RangeInclusive<u32>,
    view: Option<&ReadView>,
) -> Result<Vec<close::Replacement>, StoreError> {
    let published = store.core().published.load_full();
    let Some((history, blocks)) = Closed::blocks(store, &published, span)? else {
        return Ok(Vec::new());
    };
    let (typed, _typed) =
        crate::code::history::typed_in(store, &published, typing(history, &blocks), None, None)?;
    let closed = Closed::typed(store, &typed, history, blocks.clone(), None, None)?;
    let (point, rest): (Vec<_>, Vec<_>) =
        closed.missing(store)?.into_iter().partition(|one| one.snapshot(closed.history));
    let snapshot = derived(store, &closed, &file::Range::Snapshot(closed.history), &point);
    publish(store, unrefused(snapshot)?.unwrap_or(Vec::new()))?;
    let rest = match view {
        Some(view) => sourced(view, &blocks, rest)?,
        None => rest,
    };
    let first = rest.iter().map(|one| *one.blocks.start()).min();
    let last = rest.iter().map(|one| *one.blocks.end()).max();
    let (Some(first), Some(last)) = (first, last) else { return Ok(Vec::new()) };
    let changes = derived(store, &closed, &file::Range::Changes(first..=last), &rest);
    Ok(unrefused(changes)?.unwrap_or(Vec::new()))
}

/// The files of `missing` within `blocks` whose sources `view` holds, as a lookup of each
/// requires them before it derives the file: a derivation reads its sources as the catalogue
/// names them, so one it lacks would derive wrong rows rather than refuse.
fn sourced<'closed>(
    view: &ReadView,
    blocks: &RangeInclusive<u32>,
    missing: Vec<Missing<'closed>>,
) -> Result<Vec<Missing<'closed>>, StoreError> {
    if missing.is_empty() {
        return Ok(missing);
    }
    let store = view.store();
    let head = store.finalized(None)?.ok_or(StoreError::MissingHead)?;
    let entries = missing.iter().map(|one| one.index.clone()).collect();
    let requested = crate::import::Requested { entries: Some(entries), blocks: blocks.clone() };
    let captured = view.history(&head, &[requested], None, BlockTimes::configured(store.chain()));
    let Some(history) = unrefused(captured)? else { return Ok(Vec::new()) };
    let mut held = Vec::with_capacity(missing.len());
    for one in missing {
        let sources = history.lookup_sources(store, one.index, one.occurrence, &one.blocks, None);
        if unrefused(sources)?.is_some() {
            held.push(one);
        }
    }
    Ok(held)
}

/// The value of `result`, `None` where it refuses.
fn unrefused<T>(result: Result<T, StoreError>) -> Result<Option<T>, StoreError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if super::fold::refuses(error.kind()) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The refusal of a lookup of `index`'s `occurrence` at `from`, a closed block the catalogue holds
/// no file for: where closing wants one, the refusal of its derivation, run in memory under the
/// lookup's `budget` and `active`, or damage where it derives; elsewhere the history's absence.
pub(crate) fn refusal(
    store: &Store,
    index: &Entry,
    occurrence: Occurrence,
    from: u32,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> StoreError {
    rederive(store, index, occurrence, from, &(budget, active))
        .err()
        .unwrap_or(StoreError::MissingRecord)
}

/// Derives in memory the file closing wants of `index`'s `occurrence` holding `from`, refused with
/// the history's absence where closing wants none.
fn rederive(
    store: &Store,
    index: &Entry,
    occurrence: Occurrence,
    from: u32,
    lookup: &(&Arc<Budget>, &dyn Fn() -> bool),
) -> Result<(), StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let range = from / blocks_per_file * blocks_per_file;
    let span = range..=range.saturating_add(blocks_per_file - 1);
    let absent = StoreError::MissingHistory { block: from };
    let Some(closed) = Closed::of(store, &span, index, Some(lookup.0))? else { return Err(absent) };
    let missing = closed.missing(store)?;
    let Some(one) =
        missing.iter().find(|one| one.occurrence == occurrence && one.blocks.contains(&from))
    else {
        return Err(absent);
    };
    let budget = lookup.0;
    let start = *one.blocks.start();
    let declarations = closed.declarations(one)?;
    let lease = Arc::new({
        let _files_guard = store.core().files.read();
        store.core().lease(start.saturating_sub(1))
    });
    if one.snapshot(closed.history) {
        let builder = RunBuilder::in_memory(start, Some(budget), lease)?;
        return from_state(store, builder, one.index, declarations, Some(lookup)).map(drop);
    }
    let wanted = [Wanted::new(one.index, declarations, one.blocks.clone(), one.occurrence)];
    let builders = [Mutex::new(RunBuilder::in_memory(start, Some(budget), lease)?)];
    runs(store, &closed, &wanted, &builders, Some(lookup))?;
    let [builder] = builders;
    builder.into_inner().finish().map(drop)
}

/// The snapshot of `index` into `builder` from the state after the builder's block, which pruning
/// keeps with the block, as closing derives a full one from the state it closes to, under a
/// lookup's budget and cancellation where `lookup` holds them.
fn from_state(
    store: &Store,
    builder: RunBuilder,
    index: &Entry,
    declarations: &[(RangeInclusive<u32>, Option<Sources>)],
    lookup: Option<&(&Arc<Budget>, &dyn Fn() -> bool)>,
) -> Result<Snapshot, StoreError> {
    let (budget, active) = lookup.copied().unzip();
    let point = builder.point();
    let absent = StoreError::MissingHistory { block: point };
    let Some(hash) = sp_blockchain::HeaderBackend::hash(store, point)? else { return Err(absent) };
    let Some(state) = store.state_of(&hash)? else { return Err(absent) };
    let extension = store.chain().extension();
    super::snapshot_from_state(builder, &state, index, declarations, extension, budget, active)
}

/// Derives the rows of each changes file `wanted` of `closed` into its builder in `builders`, in
/// one pass through the fold closing derives them with, under a lookup's budget and cancellation
/// where `lookup` holds them.
fn runs(
    store: &Store,
    closed: &Closed,
    wanted: &[Wanted<'_>],
    builders: &[Mutex<RunBuilder>],
    lookup: Option<&(&Arc<Budget>, &dyn Fn() -> bool)>,
) -> Result<(), StoreError> {
    if let Some(error) = store.core().failure(crate::store::Site::Derive) {
        return Err(error);
    }
    let Ok(batch_rows) = usize::try_from(file::PAGE_ROWS) else {
        return Err(StoreError::CountOverflow);
    };
    let (budget, active) = lookup.copied().unzip();
    super::stream::rows(
        store.core(),
        None,
        store.chain(),
        wanted,
        &closed.bodies,
        closed.history,
        budget,
        batch_rows,
        active,
        &mut super::closing::insert(builders),
    )?;
    Ok(())
}

/// Writes `files`, the missing files of `closed` that `unit` holds, as closing writes `unit`'s
/// Index file, and returns its records for the caller to record.
fn derived(
    store: &Store,
    closed: &Closed,
    unit: &file::Range,
    files: &[Missing<'_>],
) -> Result<Vec<close::Replacement>, StoreError> {
    if files.is_empty() {
        return Ok(Vec::new());
    }
    let indices: Indices = closed
        .indices
        .iter()
        .filter(|(index, _)| files.iter().any(|one| one.index == *index))
        .map(|(index, declarations)| (index.clone(), declarations.clone()))
        .collect();
    let mut wanted = Vec::new();
    for one in files.iter().filter(|one| !one.snapshot(closed.history)) {
        let declarations = closed.declarations(one)?;
        wanted.push(Wanted::new(one.index, declarations, one.blocks.clone(), one.occurrence));
    }
    let written = {
        let writing = close::Writing::new(store)?;
        let lease = Arc::new({
            let _files_guard = store.core().files.read();
            store.core().lease(unit.blocks().start().saturating_sub(1))
        });
        let builders = close::run_builders(&writing, &wanted, &lease)?;
        runs(store, closed, &wanted, &builders, None)?;
        let state = store.state()?;
        let backing = close::Backing::applied(&state)?;
        let published = store.core().published.load_full();
        // A declaration the typing starts with began before these blocks, as the closing that
        // typed from their parent saw it.
        let typed = *typing(closed.history, &closed.blocks).start();
        let starts =
            close::index_starts(&indices, &file::Range::Changes(typed + 1..=*unit.blocks().end()));
        let indexing = close::Indexing {
            writing: &writing,
            published: &published,
            backing: &backing,
            range: unit,
            lease: &lease,
            starts: &starts,
            indices: &indices,
            full: &|index: &Entry, declarations: &[(RangeInclusive<u32>, Option<Sources>)], end| {
                let builder = RunBuilder::new(store, end, None, Arc::clone(&lease))?;
                from_state(store, builder, index, declarations, None)
            },
        };
        // reason: one builder was made for each wanted file, in the same order.
        let built = wanted.iter().zip(builders).peekable();
        indexing.file(unit.clone(), built)?
    };
    store.core().reach(crate::probe::Site::Fault(crate::store::Site::Written));
    let mut replacements = Vec::with_capacity(written.len());
    for region in written {
        let (kind, record) = region.into_record();
        let removed = close::removed(store.core(), &kind, record.range.blocks())?;
        replacements.push(close::Replacement { kind, record, removed });
    }
    Ok(replacements)
}

/// Records `written` where it holds a file.
fn publish(store: &Store, written: Vec<close::Replacement>) -> Result<(), StoreError> {
    if written.is_empty() {
        return Ok(());
    }
    if !close::gap::record(store, written, None, None, |_, _, _, _, _, _| Ok(()))? {
        return Err(StoreError::CatalogueMismatch);
    }
    Ok(())
}

/// Records `written` with the mark set to `unfilled`, or removed for none, in one transaction.
fn record(
    store: &Store,
    written: Vec<close::Replacement>,
    unfilled: Option<u32>,
) -> Result<(), StoreError> {
    if !close::gap::record(store, written, None, None, |_, _, _, _, metadata, _| {
        crate::store::write_metadata(metadata, crate::store::UNFILLED, unfilled)
    })? {
        return Err(StoreError::CatalogueMismatch);
    }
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
