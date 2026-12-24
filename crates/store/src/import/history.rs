mod merge;
pub(crate) mod point;

use core::fmt;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};
use shukuzo_core::merkle::{Entry, Key};
use sp_storage::well_known_keys;

use crate::availability::{self, Rows};
use crate::code::{self, declared};
use crate::file::{Kind, Storage};
use crate::finality::Finalized;
use crate::import::cursor;
use crate::import::index::identity::Occurrence;
use crate::import::index::prepare;
use crate::{StoreError, close};

/// Captured availability and the imported files that preserve it.
///
pub struct History {
    core: Arc<crate::store::Core>,
    sources: Arc<crate::store::Committed>,
    budget: Option<Arc<shukuzo_core::memory::Budget>>,
    head: Finalized,
    blocks: RangeInclusive<u32>,
    entries: Vec<Entry>,
    origin: Option<close::HistoryStart>,
    /// The blocks through the head whose state the capture's publication keeps
    /// ([`crate::store::Published::states`]): every storage entry is kept at each of them.
    states: Option<RangeInclusive<u32>>,
    body_source: Arc<crate::import::blocks::Blocks>,
    #[expect(dead_code, reason = "keeps the captured entries charged until history drops")]
    charge: shukuzo_core::memory::Charge,
}

/// The suffix through the selected head with rows for this declared index.
/// A refusal must not name a new start inside another gap.
pub fn indexed_from(
    view: &crate::ReadView,
    head: &Finalized,
    entry: &Entry,
    occurrence: Occurrence,
    start: u32,
) -> Result<Option<u32>, StoreError> {
    let last = head.header().number;
    let latest = view.committed();
    let facts = &latest.published;
    let mut first = start.max(facts.first_kept);
    if occurrence == Occurrence::Keys {
        first = first.max(keys_after(view.first_history_point()?));
    }
    let physical = occurrence.entry(entry)?;
    let overlays = latest.sources.iter().flat_map(|(_, _, source)| source.overlays());
    for block in overlays.take_while(|block| block.number() <= last) {
        match block.occurrences().0.get(&physical) {
            Some(crate::import::index::Rows::Ready(_)) => {}
            Some(crate::import::index::Rows::Pending) => return Ok(None),
            None => {
                let Some(next) = block.number().checked_add(1) else { return Ok(None) };
                first = first.max(next);
            }
        }
    }
    let kind = Kind::Storage(Storage::Changes(physical));
    let public = latest.public_catalogue();
    let mut through = last.min(facts.drained());
    // Bound: each covering region removes its full interval from the remaining suffix.
    while through >= first {
        let Some((key, _)) = prepare::covered(&facts.catalogue, &kind, through)
            .filter(|(key, _)| public.row(key).is_ok())
        else {
            return Ok(through.checked_add(1).filter(|next| *next <= last));
        };
        let Some(before) = key.1.checked_sub(1) else { break };
        through = before;
    }
    Ok(if first <= last { Some(first) } else { None })
}

impl fmt::Debug for History {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("History").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

/// The entries a capture covers and the blocks it reads.
struct Selection {
    blocks: RangeInclusive<u32>,
    entries: Vec<Entry>,
}

/// The entries one input of a capture reads and the blocks it reads them at.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Requested {
    /// The entries read.
    pub entries: BTreeSet<Entry>,
    /// The blocks read.
    pub blocks: RangeInclusive<u32>,
}

fn select(
    head: &Finalized,
    inputs: &[Requested],
    first: &RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Selection, StoreError> {
    let mut blocks = *first.start()..=(*first.end()).min(head.header().number);
    let mut entries = Vec::new();
    for Requested { entries: requested, blocks: range } in inputs {
        crate::import::check(charge)?;
        availability::nonempty(range)?;
        if *range.start() > head.header().number {
            return Err(StoreError::MissingHistory { block: *range.start() });
        }
        blocks = (*blocks.start()).min(*range.start())
            ..=(*blocks.end()).max((*range.end()).min(head.header().number));
        for entry in requested {
            keep_input(&mut entries, entry, charge)?;
        }
    }
    charge.grow(well_known_keys::CODE.len())?;
    charge.reserve(&mut entries, 1)?;
    entries.push(Entry::Main(Entry::of(well_known_keys::CODE).into_owned()));
    if entries.iter().any(|entry| matches!(entry, Entry::Child(_))) {
        charge.reserve(&mut entries, 1)?;
        entries.push(Entry::Main(
            Entry::of(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned(),
        ));
    }
    entries.sort_unstable();
    entries.dedup();
    if entries.iter().any(|entry| matches!(entry, Entry::Index(_))) {
        // reason: index sources are typed by each block's execution code at its parent state.
        blocks = blocks.start().saturating_sub(1)..=*blocks.end();
    }
    Ok(Selection { blocks, entries })
}

pub(crate) fn capture(
    view: &crate::ReadView,
    head: &Finalized,
    inputs: &[Requested],
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<History, StoreError> {
    let Some(Requested { entries: _, blocks: first }) = inputs.first() else {
        return Err(StoreError::InvalidRange);
    };
    let mut charge = crate::import::charge(budget, 0)?;
    let store = view.store();
    let published = view.committed();
    let mut selection = select(head, inputs, first, &mut charge)?;
    let end = *selection.blocks.end();
    let has_index =
        index_inputs(published, &selection.blocks, &mut selection.entries, &mut charge)?;
    let mut scoped = Vec::new();
    let mut scoped_charge = crate::import::charge(budget, 0)?;
    if has_index {
        for entry in &selection.entries {
            keep_input(&mut scoped, entry, &mut scoped_charge)?;
        }
        for logical in selection.entries.iter().filter(|entry| matches!(entry, Entry::Index(_))) {
            for occurrence in Occurrence::TYPED {
                keep_input(&mut scoped, &occurrence.entry(logical)?, &mut scoped_charge)?;
            }
        }
        scoped.sort_unstable();
    }
    let Selection { entries, blocks: requested } = selection;
    let names = if scoped.is_empty() { entries.as_slice() } else { scoped.as_slice() };
    let (from, physical) = availability::selection::starts(published, names, &requested);
    let blocks = from..=end;
    let sources = Arc::new(published.history(
        names,
        &(physical..=end),
        store.chain().blocks_per_file(),
        budget,
    )?);
    drop((scoped, scoped_charge));
    let origin = published.history_start(store.chain().blocks_per_file())?;
    let states = published.published.states(head.header().number);
    // reason: the body source lives as long as the capture and owns its hold.
    let mut body_source = crate::import::blocks::capture_view(
        view,
        head,
        blocks.clone(),
        crate::store::Hold::Captured(from),
        budget,
    )?;
    if entries.binary_search(&Entry::Extrinsics).is_ok() {
        body_source.prepare_bodies()?;
    }
    Ok(History {
        core: Arc::clone(store.core()),
        sources,
        budget: budget.cloned(),
        head: head.clone(),
        blocks,
        entries,
        origin,
        states,
        body_source: Arc::new(body_source),
        charge,
    })
}

fn index_inputs(
    published: &crate::store::Committed,
    blocks: &RangeInclusive<u32>,
    entries: &mut Vec<Entry>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<bool, StoreError> {
    let indexes: Vec<_> = entries
        .iter()
        .filter_map(|entry| match entry {
            Entry::Index(path) => Some(format!("{path}")),
            Entry::Main(_) | Entry::Child(_) | Entry::Extrinsics => None,
        })
        .collect();
    if indexes.is_empty() {
        return Ok(false);
    }
    keep_input(entries, &Entry::Extrinsics, charge)?;
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let states = code::parents(blocks);
    let mut working = charge.split(0);
    let sources =
        declared::reader::read(&table, declared::Kind::Sources, "", "", &states, &mut working)?;
    for (_, held) in &sources {
        if let declared::Held::Typed { declared: Some((definition, _)), retained: _ } = held
            && let declared::Definition::Sources { event: Some(name), signer: _ } =
                definition.as_ref()
        {
            keep_input(entries, &Entry::Main(Key::Prefix(name.prefix)), charge)?;
        }
    }
    for member in &indexes {
        let rows = declared::reader::read(
            &table,
            declared::Kind::Index,
            "",
            member,
            &states,
            &mut working,
        )?;
        for (position, (_, held)) in rows.iter().enumerate() {
            let Some(span) = prepare::span_in(&rows, position, blocks) else { continue };
            if let declared::Held::Unread(reason) = held {
                return Err(StoreError::UnreadDeclaration(Box::new((**reason).clone()))
                    .index_sources(&span));
            }
            let declared::Held::Typed { declared: Some((definition, _)), retained: _ } = held
            else {
                continue;
            };
            let declared::Definition::Index(domain) = definition.as_ref() else {
                return Err(StoreError::RecordMismatch);
            };
            for source in prepare::key_entries(domain) {
                keep_input(entries, &source, charge)?;
            }
        }
    }
    entries.sort_unstable();
    Ok(true)
}

fn keep_input(
    entries: &mut Vec<Entry>,
    entry: &Entry,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    if entries.contains(entry) {
        return Ok(());
    }
    charge.grow(availability::entry_bytes(entry)?)?;
    if entries.len() == entries.capacity() {
        charge.reserve(entries, entries.len().max(2))?;
    }
    entries.push(entry.clone());
    Ok(())
}

impl History {
    /// Block reads share this capture's logical body availability and revisions.
    pub fn blocks(&self) -> Arc<crate::import::blocks::Blocks> {
        Arc::clone(&self.body_source)
    }

    /// Merges raw versions in key order before any caller interprets their storage types.
    #[cfg(any(test, feature = "testing"))]
    #[expect(
        clippy::too_many_arguments,
        reason = "the batch borrows its bounds, provenance choice and admission"
    )]
    pub fn point_rows(
        &self,
        entry: Entry,
        block: u32,
        prefix: Vec<u8>,
        max_rows: usize,
        max_bytes: usize,
        provenance: availability::Provenance,
        admit: shukuzo_core::memory::Charge,
    ) -> Result<point::Rows<crate::file::Row>, StoreError> {
        checked_read(&entry, &prefix, max_rows, max_bytes)?;
        self.kept_at(&entry, &(block..=block), None)?;
        Ok(point::Rows::new(
            Arc::clone(&self.core),
            &self.core.chain.genesis_hash(),
            point::Request {
                entry,
                block,
                prefix,
                limit: point::Limit { rows: max_rows, bytes: max_bytes },
                provenance,
                admit,
            },
            self.body_source.hold(block),
            Arc::new(crate::state::kept::Publication::new(&self.core, Arc::clone(&self.sources))),
        ))
    }

    /// One exact raw value, resolved and released within this call.
    #[cfg(any(test, feature = "testing"))]
    pub fn point_row(
        &self,
        entry: &Entry,
        block: u32,
        key: &[u8],
        provenance: availability::Provenance,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> (Result<Option<crate::file::Row>, StoreError>, point::Reads) {
        if let Err(error) = self.kept_at(entry, &(block..=block), None) {
            return (Err(error), Vec::new());
        }
        if !point::entry_holds(entry, key) {
            return (Err(StoreError::InvalidPrefix), Vec::new());
        }
        point::one(&self.core, &self.sources, entry, key, block, provenance, admit)
    }

    /// Native logical rows, resolved through the capture's catalogue.
    pub fn scan(
        &self,
        kind: &Kind,
        blocks: RangeInclusive<u32>,
    ) -> Result<cursor::Rows, StoreError> {
        let Kind::Storage(storage) = kind else {
            availability::requested(&blocks, &self.head)?;
            return Err(StoreError::InvalidSource);
        };
        let (Storage::Changes(entry) | Storage::Snapshot(entry)) = storage;
        self.kept_at(entry, &blocks, self.budget.as_ref())?;
        cursor::Rows::try_new(
            Arc::clone(&self.sources),
            &self.core.chain.genesis_hash(),
            storage.clone(),
            blocks.clone(),
            self.body_source.hold(*blocks.start()),
        )
    }

    /// Refuses `blocks` unless every `requested` entry is kept through them: storage entries and
    /// indexes where the store keeps state, bodies where the capture holds them.
    pub fn require(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        availability::requested(&blocks, &self.head)?;
        let budget = match (budget, self.budget.as_ref()) {
            (Some(budget), _) => Some(budget),
            (None, captured) => captured,
        };
        for entry in requested {
            self.kept_at(entry, &blocks, budget)?;
        }
        Ok(())
    }

    /// The blocks of `blocks` at which the capture keeps `entry`, ascending and disjoint:
    /// for a storage entry or an index those whose state the store keeps, for bodies those a
    /// read serves.
    #[cfg(any(test, feature = "testing"))]
    pub fn kept(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
    ) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
        let mut kept = Vec::new();
        self.visit_kept(entry, blocks, |range| kept.push(range))?;
        Ok(kept)
    }

    /// Visits each disjoint interval without accumulating the reader's result.
    pub fn visit_kept<Visit: FnMut(RangeInclusive<u32>)>(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        mut visit: Visit,
    ) -> Result<(), StoreError> {
        availability::requested(&blocks, &self.head)?;
        if !matches!(entry, Entry::Extrinsics) {
            for part in self.held(entry, &blocks) {
                visit(part?.blocks);
            }
            return Ok(());
        }
        let first = (*blocks.start()).max(*self.blocks.start());
        let held = self.sources.published.served_from(first)..=*blocks.end();
        if held.is_empty() {
            return Ok(());
        }
        let rows = self.windowed(held.clone(), self.budget.as_ref())?;
        let mut pending: Option<RangeInclusive<u32>> = None;
        for (position, availability::Row { at: from, available, absent: _ }) in
            rows.as_slice().iter().enumerate()
        {
            if !available.contains(entry) {
                continue;
            }
            // reason: each row holds until the next one starts, the last through the blocks.
            let to = match rows.as_slice().get(position + 1) {
                Some(next) => next.at - 1,
                None => *held.end(),
            };
            match pending.as_mut() {
                Some(last) if last.end().checked_add(1) == Some(*from) => {
                    *last = *last.start()..=to;
                }
                _ => {
                    if let Some(range) = pending.take() {
                        visit(range);
                    }
                    pending = within(*from..=to, &blocks);
                }
            }
        }
        if let Some(range) = pending {
            visit(range);
        }
        Ok(())
    }

    fn held<'view>(
        &'view self,
        entry: &'view Entry,
        blocks: &'view RangeInclusive<u32>,
    ) -> impl Iterator<Item = Result<availability::selection::Part, StoreError>> {
        availability::selection::held(
            &self.core.chain,
            &self.sources.published,
            self.states.as_slice(),
            self.origin,
            entry,
            blocks,
        )
    }

    /// Refuses `blocks` unless the capture keeps `entry` at each of them ([`Self::kept`]) and, for
    /// bodies, a read serves the first of them ([`Self::kept_from`]).
    fn kept_at(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        if matches!(entry, Entry::Extrinsics) {
            return self.body_rows(blocks.clone(), budget).map(drop);
        }
        availability::requested(blocks, &self.head)?;
        let beyond = *blocks.start() < *self.blocks.start() || *blocks.end() > *self.blocks.end();
        let outside = beyond || self.entries.binary_search(entry).is_err();
        if outside {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        let first = self.held(entry, blocks).next().transpose()?;
        availability::selection::require(first, blocks)
    }

    fn body_rows(
        &self,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        self.sources.published.kept_from(*blocks.start())?;
        let rows = self.windowed(blocks, budget)?;
        availability::require(&rows, &BTreeSet::from([Entry::Extrinsics]))?;
        Ok(rows)
    }

    /// Availability rows of the captured bodies over `blocks`, from the body floor.
    fn windowed(
        &self,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        if *blocks.start() < *self.blocks.start()
            || *blocks.end() > *self.blocks.end()
            || self.entries.binary_search(&Entry::Extrinsics).is_err()
        {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        let mut rows = availability::selection::project(
            &self.core,
            &self.sources,
            &blocks,
            self.states.as_slice(),
            &BTreeSet::from([Entry::Extrinsics]),
            (self.head.header().number, self.origin),
            budget,
        )?;
        availability::window(
            &mut rows,
            self.states.as_ref(),
            self.body_source.body_floor(),
            *blocks.end(),
        )?;
        Ok(rows)
    }
}

/// The snapshot of `entry` taken exactly at `block`.
fn exact_snapshot<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
) -> Option<point::Catalogued<'catalogue>> {
    let snapshot = (Kind::Storage(Storage::Snapshot(entry.clone())), block);
    catalogue.row(&snapshot).map(|(key, held)| point::Catalogued { key, held })
}

/// Refuses empty batch limits, unsupported entries and prefixes outside a main entry's keys.
#[cfg(any(test, feature = "testing"))]
fn checked_read(
    entry: &Entry,
    prefix: &[u8],
    max_rows: usize,
    max_bytes: usize,
) -> Result<(), StoreError> {
    if max_rows == 0 || max_bytes == 0 {
        return Err(StoreError::InvalidLimit);
    }
    if !matches!(entry, Entry::Main(_) | Entry::Child(_)) {
        return Err(StoreError::InvalidSource);
    }
    if matches!(entry, Entry::Main(key) if !prefix.starts_with(key.bytes())) {
        return Err(StoreError::InvalidPrefix);
    }
    Ok(())
}

/// The part of `kept` inside `blocks`.
fn within(kept: RangeInclusive<u32>, blocks: &RangeInclusive<u32>) -> Option<RangeInclusive<u32>> {
    let kept = (*kept.start()).max(*blocks.start())..=(*kept.end()).min(*blocks.end());
    if !kept.is_empty() { Some(kept) } else { None }
}

/// The first block above genesis whose Keys a store with first history point `history` types.
///
/// The state before the first history point is the bootstrap state, kept raw: the code that
/// wrote it is not held, so the first typed parent state is the first history point's own.
pub const fn keys_after(history: u32) -> u32 {
    history.saturating_add(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signer_encoding_needs_the_envelope_without_an_account_index() {
        let code = crate::import::tests::kept::runtime_for(false, &[]);
        let (_directory, store, _) =
            crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
        let view = store.read_view();
        let entry = close::tests::kept_account_index();
        let mut charge = shukuzo_core::memory::Charge::default();
        let _ = prepare::lookup_declarations(
            view.committed(),
            &entry,
            Occurrence::Signers,
            4094,
            &mut charge,
        )
        .unwrap()
        .encoding(&mut charge)
        .unwrap();
        assert!(matches!(
            prepare::lookup_declarations(
                view.committed(),
                &entry,
                Occurrence::Keys,
                4094,
                &mut charge,
            ),
            Err(StoreError::MissingMetadata { block: 4094 })
        ));
    }
}
