use core::mem;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::chain::extension::Extension;
use crate::import::Row;
use crate::import::index::{
    Body, Events, Folded, KeyFold, Occurrences, Presence, Selection, Wanted, bodies_of,
    declarations, events,
};
use crate::{StoreError, file, schema};

struct Membership<'wanted> {
    point: u32,
    blocks: RangeInclusive<u32>,
    selected: Selection<'wanted>,
}

struct Source {
    entry: Entry,
    plans: Vec<usize>,
    event: bool,
    carried: Option<(Vec<u8>, Charge)>,
    _charge: Charge,
}

/// What a begun source entry needs from its caller: its parent presence per key when `member`,
/// through every parent key when `complete`, and its parent value when `event`.
pub(crate) struct Begun {
    member: bool,
    complete: bool,
    event: bool,
}

impl Begun {
    pub(crate) const fn member(&self) -> bool {
        self.member
    }

    pub(crate) const fn complete(&self) -> bool {
        self.complete
    }

    pub(crate) const fn event(&self) -> bool {
        self.event
    }
}

/// The sink of one wanted Index file's emitted batch and its charge; `false` stops the fold.
pub(crate) type Emit<'sink> =
    dyn FnMut(usize, Vec<file::Row>, Charge) -> Result<bool, StoreError> + 'sink;

struct Output {
    rows: Vec<file::Row>,
    bytes: usize,
    charge: Charge,
}

const _: () = assert!(
    size_of::<Output>() == size_of::<Vec<file::Row>>() + size_of::<usize>() + size_of::<Charge>(),
    "an output is its rows, byte count and charge, with no padding",
);

impl Output {
    fn flush(&mut self, at: usize, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        if self.rows.is_empty() {
            return Ok(true);
        }
        let charge = crate::import::charge(self.charge.budget(), 0)?;
        let charge = mem::replace(&mut self.charge, charge);
        self.bytes = 0;
        emit(at, mem::take(&mut self.rows), charge)
    }
}

/// Pushes one row of the wanted Index file `at`, emitting its batch once it holds `limit` rows.
fn push(
    outputs: &mut [Output],
    limit: usize,
    at: usize,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<bool, StoreError> {
    let Row { key, block, value } = row;
    // reason: the fold emits only for wanted files, and every one has an output.
    let output = outputs.get_mut(at).expect("every wanted file has an output");
    let bytes = key.len() + 5;
    if bytes > crate::import::BATCH_BYTES.saturating_sub(output.bytes) && !output.flush(at, emit)? {
        return Ok(false);
    }
    output.charge.grow(bytes + 4 * size_of::<file::Row>())?;
    output.rows.push(file::raw::storage(
        &key,
        block,
        value.map(|_| StorageBytes::inline(&[][..])),
        bytes,
    )?);
    // reason: a row either fits the batch bytes left or the flush above emptied the batch.
    output.bytes += bytes;
    if output.rows.len() >= limit {
        return output.flush(at, emit);
    }
    Ok(true)
}

/// The per-key membership fold of one or more wanted Index changes files. Each source entry's
/// rows arrive in key order, each key's parent presence first; bodies and event values arrive
/// per row. Rows leave in batches of at most `limit` per wanted file.
pub(crate) struct Fold<'wanted> {
    wanted: &'wanted [Wanted<'wanted>],
    declarations: &'wanted [(RangeInclusive<u32>, Option<schema::FileSchema>)],
    extension: &'wanted Extension,
    plans: Arc<(Vec<Membership<'wanted>>, Charge)>,
    pending: BTreeSet<Entry>,
    history: u32,
    source: Option<Source>,
    key: Vec<u8>,
    present: Option<bool>,
    folded: Vec<Folded>,
    current: Charge,
    changes: Vec<Row>,
    occurrences: Occurrences<'wanted>,
    outputs: Vec<Output>,
    limit: usize,
    bodies: bool,
}

/// What a fold is built from: the inputs a partition shares with the fold it splits from, and the
/// source entries it awaits.
struct Parts<'wanted> {
    /// The wanted Index changes files.
    wanted: &'wanted [Wanted<'wanted>],
    /// The declarations the bodies are indexed under.
    declarations: &'wanted [(RangeInclusive<u32>, Option<schema::FileSchema>)],
    /// Resolves the index paths of signed accounts.
    extension: &'wanted Extension,
    /// The membership plan of each wanted file.
    plans: Arc<(Vec<Membership<'wanted>>, Charge)>,
    /// The source entries whose rows the fold awaits.
    pending: BTreeSet<Entry>,
    /// The event sources of each wanted file.
    events: Arc<[Events<'wanted>]>,
    /// The first history point.
    history: u32,
    /// The most rows a batch holds per wanted file.
    limit: usize,
}

impl<'wanted> Fold<'wanted> {
    pub(crate) fn new(
        wanted: &'wanted [Wanted<'wanted>],
        declarations_for_bodies: &'wanted [(RangeInclusive<u32>, Option<schema::FileSchema>)],
        extension: &'wanted Extension,
        history: u32,
        mut retained: Charge,
        limit: usize,
    ) -> Result<Self, StoreError> {
        let mut plans = Vec::new();
        retained.reserve(&mut plans, wanted.len())?;
        let mut event_sources = Vec::new();
        let mut staging = retained.split(0);
        staging.reserve(&mut event_sources, wanted.len())?;
        let mut pending = BTreeSet::new();
        for Wanted { index, declarations: schemas, blocks } in wanted {
            let Some(parent) = blocks.start().checked_sub(1) else {
                return Err(StoreError::MissingParentState { block: *blocks.start() });
            };
            let point = parent.max(history);
            let changed = point.saturating_add(1)..=*blocks.end();
            let selected = if changed.is_empty() {
                Selection { runs: Vec::new(), required: BTreeSet::new() }
            } else {
                let _selection_guard =
                    crate::import::charge(retained.budget(), index.encoded_size())?;
                declarations(
                    &file::Storage::Changes((*index).clone()),
                    &changed,
                    schemas,
                    &mut retained,
                )?
            };
            for entry in &selected.required {
                if !pending.contains(entry) {
                    retained.grow(
                        entry.encoded_size() + crate::availability::tree_bytes::<Entry>(2)?,
                    )?;
                    let _ = pending.insert(entry.clone());
                }
            }
            let occurring = (*blocks.start()).max(history)..=*blocks.end();
            let current_events = events(index, extension, schemas, &occurring, &mut retained)?;
            for event in &current_events {
                if !pending.contains(event.entry) {
                    retained.grow(
                        event.entry.encoded_size() + crate::availability::tree_bytes::<Entry>(2)?,
                    )?;
                    let _ = pending.insert(event.entry.clone());
                }
            }
            event_sources.push(current_events);
            plans.push(Membership { point, blocks: changed, selected });
        }
        // The event slice and its source vector overlap while the Arc takes ownership.
        retained.grow(
            staging
                .bytes()
                .checked_add(
                    4 * size_of::<usize>() + size_of::<(Vec<Membership<'wanted>>, Charge)>(),
                )
                .ok_or(StoreError::SizeOverflow)?,
        )?;
        let parts = Parts {
            wanted,
            declarations: declarations_for_bodies,
            extension,
            plans: Arc::new((plans, retained)),
            pending,
            events: Arc::from(event_sources),
            history,
            limit,
        };
        drop(staging);
        let mut fold = Self::with(parts)?;
        fold.bodies = false;
        Ok(fold)
    }

    fn with(parts: Parts<'wanted>) -> Result<Self, StoreError> {
        let Parts { wanted, declarations, extension, plans, pending, events, history, limit } =
            parts;
        let mut current = crate::import::charge(plans.1.budget(), 0)?;
        let mut outputs = Vec::new();
        current.reserve(&mut outputs, wanted.len())?;
        for _ in wanted {
            outputs.push(Output { rows: Vec::new(), bytes: 0, charge: current.split(0) });
        }
        let compilation = current.split(0);
        Ok(Self {
            wanted,
            declarations,
            extension,
            plans,
            pending,
            history,
            source: None,
            key: Vec::new(),
            present: None,
            folded: Vec::new(),
            current,
            changes: Vec::new(),
            occurrences: Occurrences { events, scanners: BTreeMap::new(), compilation },
            outputs,
            limit: limit.max(1),
            bodies: true,
        })
    }

    /// The fold of one source entry, or of the bodies, sharing this fold's captured plans.
    pub(crate) fn partition(&mut self, entry: &Entry) -> Result<Option<Self>, StoreError> {
        let body = *entry == Entry::Extrinsics;
        let pending = self.pending.take(entry);
        if !body && pending.is_none() {
            return Ok(None);
        }
        self.bodies |= body;
        let mut entries = BTreeSet::new();
        if let Some(taken) = pending {
            let _ = entries.insert(taken);
        }
        let parts = Parts {
            wanted: self.wanted,
            declarations: self.declarations,
            extension: self.extension,
            plans: Arc::clone(&self.plans),
            pending: entries,
            events: Arc::clone(&self.occurrences.events),
            history: self.history,
            limit: self.limit,
        };
        let mut fold = Self::with(parts)?;
        fold.bodies = !body;
        Ok(Some(fold))
    }

    /// The source entries not yet begun.
    pub(crate) fn entries(&self) -> &BTreeSet<Entry> {
        &self.pending
    }

    pub(crate) fn budget(&self) -> Option<&Arc<Budget>> {
        self.current.budget()
    }

    /// Begins `entry`'s rows; `None` when it is the bodies or no pending source.
    pub(crate) fn begin(&mut self, entry: &Entry) -> Result<Option<Begun>, StoreError> {
        if *entry == Entry::Extrinsics {
            self.bodies = true;
            return Ok(None);
        }
        let Some(entry) = self.pending.take(entry) else { return Ok(None) };
        assert!(self.source.is_none(), "the fold ends each source before it takes the next");
        let member = self.plans.0.iter().any(|plan| {
            plan.selected.runs.iter().any(|run| {
                run.sources
                    .and_then(|sources| sources.get(&entry))
                    .is_some_and(|(_, positions)| !positions.is_empty())
            })
        });
        let complete = member
            && self.plans.0.iter().any(|plan| {
                plan.selected.runs.len() > 1 && plan.selected.required.contains(&entry)
            });
        let mut charge = crate::import::charge(self.current.budget(), 0)?;
        let mut plans = Vec::new();
        if member {
            charge.reserve(&mut plans, self.plans.0.len())?;
            for (at, plan) in self.plans.0.iter().enumerate() {
                if !plan.blocks.is_empty() && plan.selected.required.contains(&entry) {
                    plans.push(at);
                }
            }
            if self.folded.capacity() < plans.len() {
                self.current.reserve(&mut self.folded, plans.len())?;
            }
        }
        let event = self.occurrences.events.iter().flatten().any(|event| *event.entry == entry);
        self.source = Some(Source { entry, plans, event, carried: None, _charge: charge });
        Ok(Some(Begun { member, complete, event }))
    }

    /// The active source entry's value at the parent state, whose occurrences the first history
    /// point carries.
    pub(crate) fn carry(&mut self, value: Option<(Vec<u8>, Charge)>) {
        // reason: the fold carries values only into an active source.
        self.source.as_mut().expect("a source is active").carried = value;
    }

    /// Whether `entry` is the active source.
    pub(crate) fn active(&self, entry: &Entry) -> bool {
        self.source.as_ref().is_some_and(|source| source.entry == *entry)
    }

    /// Whether the active source derives membership.
    pub(crate) fn member(&self) -> bool {
        self.source.as_ref().is_some_and(|source| !source.plans.is_empty())
    }

    /// Whether `key` is not the current key of the active source.
    pub(crate) fn starts(&self, key: &[u8]) -> bool {
        self.present().is_none() || self.key.as_slice() != key
    }

    /// Whether the current key was present at the parent state; `None` between keys.
    pub(crate) const fn present(&self) -> Option<bool> {
        self.present
    }

    /// Starts `key`, present or absent at the parent state, ending the previous key.
    pub(crate) fn base(
        &mut self,
        key: &[u8],
        parent: Presence,
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        let present = matches!(parent, Presence::Present);
        if !self.end_key(emit)? {
            return Ok(false);
        }
        if key.len() > self.key.capacity() {
            self.current.grow(key.len())?;
            let old = self.key.capacity();
            let Ok(()) = self.key.try_reserve_exact(key.len()) else {
                return Err(StoreError::OutOfMemory);
            };
            self.current.shrink(old);
        }
        self.key.extend_from_slice(key);
        self.present = Some(present);
        // reason: only an active member source starts keys.
        let source = self.source.as_ref().expect("an active source merge begins keys");
        self.folded.clear();
        self.folded.extend(source.plans.iter().map(|_| Folded::new(parent)));
        Ok(true)
    }

    /// Folds one change row of the active source.
    pub(crate) fn change(
        &mut self,
        row: &file::Row,
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        let value = file::storage(row.payload())?;
        if self.member() {
            if self.starts(row.key()) && !self.base(row.key(), Presence::Absent, emit)? {
                return Ok(false);
            }
            if !self.membership(Some((row.block, value.is_some())), emit)? {
                return Ok(false);
            }
        }
        // reason: rows arrive only between begin and end of their source.
        let source = self.source.as_mut().expect("an active source merge receives rows");
        if source.event {
            if row.block <= self.history {
                source.carried = match value {
                    Some(StorageBytes { hashed: _, bytes }) => {
                        let charge = crate::import::charge(self.current.budget(), bytes.len())?;
                        Some((Vec::from(bytes), charge))
                    }
                    None => None,
                };
            } else if let Some(StorageBytes { hashed: _, bytes }) = value {
                let entry = source.entry.clone();
                return self.event(&entry, row.block, bytes, emit);
            }
        }
        Ok(true)
    }

    /// Folds `write` of the current key into every plan, or ends the key without one.
    fn membership(
        &mut self,
        write: Option<(u32, bool)>,
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        // reason: only an active source calls the per-key membership fold.
        let source = self.source.as_ref().expect("an active source merge folds keys");
        // reason: `base` sizes `folded` from the source's plans, so each plan has one fold.
        for (folded, &at) in self.folded.iter_mut().zip(&source.plans) {
            // reason: the source's plans hold positions found in `plans` when it began.
            let plan = self.plans.0.get(at).expect("a source plan is a membership plan");
            let mut fold = KeyFold {
                schemas: plan.selected.runs.as_slice(),
                points: &plan.blocks,
                entry: &source.entry,
                key: self.key.as_slice(),
                output: &mut self.changes,
                admit: &mut self.current,
            };
            match write {
                Some((block, present)) => {
                    let presence = if present { Presence::Present } else { Presence::Absent };
                    folded.write(block, presence, plan.point, &mut fold)?;
                }
                None => folded.end(&mut fold)?,
            }
            let mut changes = mem::take(&mut self.changes);
            #[expect(
                clippy::iter_with_drain,
                clippy::disallowed_methods,
                reason = "draining the full range keeps the buffer's capacity for the next fold"
            )]
            for row in changes.drain(..) {
                let bytes = row.key.capacity();
                let more = push(&mut self.outputs, self.limit, at, row, emit)?;
                self.current.shrink(bytes);
                if !more {
                    return Ok(false);
                }
            }
            self.changes = changes;
        }
        Ok(true)
    }

    fn end_key(&mut self, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        if self.present().is_none() {
            return Ok(true);
        }
        let ended = self.membership(None, emit)?;
        self.present = None;
        self.key.clear();
        Ok(ended)
    }

    /// Ends the active source, emitting its carried occurrences.
    pub(crate) fn end(&mut self, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        if !self.end_key(emit)? {
            return Ok(false);
        }
        // reason: the fold ends a source only after it began one.
        let source = self.source.take().expect("a source is active");
        if let Some((value, _charge)) = source.carried {
            return self.event(&source.entry, self.history, &value, emit);
        }
        Ok(true)
    }

    /// Emits the occurrences of `entry`'s value at `block`.
    pub(crate) fn event(
        &mut self,
        entry: &Entry,
        block: u32,
        value: &[u8],
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        let mut scratch = crate::import::charge(
            self.current.budget(),
            3 * self.wanted.len() * size_of::<usize>(),
        )?;
        let eligible: Vec<usize> = self
            .wanted
            .iter()
            .enumerate()
            .filter_map(|(at, wanted)| if wanted.blocks.contains(&block) { Some(at) } else { None })
            .collect();
        let (outputs, limit) = (&mut self.outputs, self.limit);
        self.occurrences.values(&eligible, entry, block, value, &mut scratch, &mut |at, row| {
            push(outputs, limit, at, row, emit)
        })
    }

    /// Emits the index rows of one stored body, extrinsic by extrinsic.
    pub(crate) fn body(
        &mut self,
        row: &file::Row,
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        let extrinsics = file::extrinsics(row.key(), row.payload())?;
        let _listed_guard = crate::import::charge(
            self.current.budget(),
            3 * self.wanted.len() * (size_of::<usize>() + size_of::<&Entry>()),
        )?;
        let users: Vec<usize> = self
            .wanted
            .iter()
            .enumerate()
            .filter(|(_, wanted)| wanted.blocks.contains(&row.block))
            .map(|(at, _)| at)
            .collect();
        if users.is_empty() {
            return Ok(true);
        }
        let indexes: Vec<&Entry> = self.wanted.iter().map(|wanted| wanted.index).collect();
        let declaration = self
            .declarations
            .iter()
            .find(|(blocks, _)| blocks.contains(&row.block))
            .ok_or(StoreError::MissingMetadata { block: row.block })?;
        let table = match &declaration.1 {
            Some(schema::FileSchema::Extrinsics { table, .. }) => Some(table.as_ref()),
            _ => None,
        };
        let (outputs, limit) = (&mut self.outputs, self.limit);
        for extrinsic in extrinsics {
            let file::Extrinsic { ordinal: Some(position), encoded: value, hashed: _ } = extrinsic?
            else {
                continue;
            };
            let mut scratch = crate::import::charge(self.current.budget(), 0)?;
            if !bodies_of(
                &users,
                &indexes,
                self.extension,
                table,
                &Body { encoded: value, block: row.block, position },
                &mut scratch,
                &mut |at, written| push(outputs, limit, at, written, emit),
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Emits the buffered rows once every source was consumed.
    pub(crate) fn finish(mut self, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        assert!(
            self.source.is_none() && self.pending.is_empty() && self.bodies,
            "the fold is finished only after every source and the bodies were consumed"
        );
        for (at, output) in self.outputs.iter_mut().enumerate() {
            if !output.flush(at, emit)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
