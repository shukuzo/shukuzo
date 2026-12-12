use core::mem;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::chain::extension::Extension;
use crate::file::raw::Presence;
use crate::import::index::domain::TypeDomain;
use crate::import::index::extract::{self, alignment_error};
use crate::import::index::identity::Occurrence;
use crate::import::index::membership::Domains;
use crate::import::index::{
    Events, Folded, KeyFold, Selection, Signed, Wanted, boundary, declarations, declared_at, events,
};
use crate::{ErrorKind, IndexInput, StoreError, file, schema};

struct Membership<'wanted> {
    point: u32,
    blocks: RangeInclusive<u32>,
    selected: Selection<'wanted>,
    domains: Option<Domains>,
    incompatible: Option<Arc<shukuzo_core::schema::alignment::AlignmentError>>,
}

struct Source {
    entry: Entry,
    plans: Vec<usize>,
    carried: Option<(Vec<u8>, Charge)>,
    next_event: Option<u32>,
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

/// One part of a region under derivation, or a source failure invalidating it.
pub(crate) enum Batch {
    Rows { rows: Vec<file::Row>, charge: Charge },
    Refused(StoreError),
}

/// The sink of one wanted Index region's output; `false` stops the fold.
pub(crate) type Emit<'sink> = dyn FnMut(usize, Batch) -> Result<bool, StoreError> + 'sink;

/// Whether a derivation failing with `kind` refuses its file, which closing then leaves
/// unwritten, rather than failing the closing.
pub(crate) const fn refuses(kind: ErrorKind) -> bool {
    match kind {
        ErrorKind::Source | ErrorKind::Request | ErrorKind::Unavailable => true,
        ErrorKind::Backend
        | ErrorKind::Damaged
        | ErrorKind::Newer
        | ErrorKind::Ended
        | ErrorKind::Exhausted => false,
    }
}

fn refuse(
    output: &mut Output,
    at: usize,
    error: StoreError,
    emit: &mut Emit<'_>,
) -> Result<bool, StoreError> {
    if !refuses(error.kind()) {
        return Err(error);
    }
    output.refused = true;
    output.rows.clear();
    emit(at, Batch::Refused(error))
}

/// Refuses each of `takers` for `error`, the failure of an input they share: a refusable one is the
/// input's ([`extract::at_input`]), whose cause each refusal names.
fn refuse_each(
    outputs: &mut [Output],
    takers: &[usize],
    error: StoreError,
    emit: &mut Emit<'_>,
) -> Result<bool, StoreError> {
    let StoreError::InvalidIndexInput { block, input, cause } = error else { return Err(error) };
    for &at in takers {
        let output = outputs.get_mut(at).expect("a request has an output");
        let copy = StoreError::InvalidIndexInput {
            block,
            input: input.clone(),
            cause: Arc::clone(&cause),
        };
        if !output.refused && !refuse(output, at, copy, emit)? {
            return Ok(false);
        }
    }
    Ok(true)
}

struct Output {
    rows: Vec<file::Row>,
    bytes: usize,
    charge: Charge,
    refused: bool,
}

impl Output {
    fn flush(&mut self, at: usize, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        if self.refused || self.rows.is_empty() {
            return Ok(true);
        }
        let charge = crate::import::charge(self.charge.budget(), 0)?;
        let charge = mem::replace(&mut self.charge, charge);
        self.bytes = 0;
        emit(at, Batch::Rows { rows: mem::take(&mut self.rows), charge })
    }
}

/// Pushes one row of the wanted Index file `at`, emitting its batch once it holds `limit` rows.
fn push(
    outputs: &mut [Output],
    limit: usize,
    at: usize,
    row: file::Row,
    emit: &mut Emit<'_>,
) -> Result<bool, StoreError> {
    // reason: the fold emits only for wanted files, and every one has an output.
    let output = outputs.get_mut(at).expect("every wanted file has an output");
    if output.refused {
        return Ok(true);
    }
    let bytes = row.capacity();
    if bytes > crate::import::BATCH_BYTES.saturating_sub(output.bytes) && !output.flush(at, emit)? {
        return Ok(false);
    }
    output.charge.grow(bytes + 4 * size_of::<file::Row>())?;
    output.rows.push(row);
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
    source: Option<Source>,
    key: Vec<u8>,
    present: Option<bool>,
    folded: Vec<Folded>,
    current: Charge,
    changes: Vec<file::Row>,
    events: Arc<[Events<'wanted>]>,
    compilation: Charge,
    signer_domains: BTreeMap<(usize, [u8; super::METADATA_HASH_LEN]), TypeDomain>,
    event_scanners: BTreeMap<[u8; super::METADATA_HASH_LEN], extract::Events>,
    takers: Vec<usize>,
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
        for source in wanted {
            let Wanted { index, declarations: schemas, blocks, occurrence: _, prefixes: _ } =
                source;
            let point = blocks.start().saturating_sub(1).max(history);
            let changed = point.saturating_add(1)..=*blocks.end();
            let mut selected = key_selection(source, &changed, &mut retained)?;
            for entry in &selected.required {
                require(&mut pending, entry, &mut retained)?;
            }
            let occurring = (*blocks.start()).max(history)..=*blocks.end();
            let current_events = if source.occurrence() == Occurrence::Events {
                events(schemas, &occurring, &mut retained)?
            } else {
                Vec::new()
            };
            for event in &current_events {
                require(&mut pending, event.entry, &mut retained)?;
            }
            event_sources.push(current_events);
            let mut incompatible = None;
            let domains = if source.occurrence() == Occurrence::Keys {
                match Domains::new(index, extension, &selected.runs, &mut retained) {
                    Err(StoreError::InvalidIndexDomain(error)) if retained.budget().is_none() => {
                        incompatible = Some(error);
                        selected.runs.clear();
                        selected.required.clear();
                        None
                    }
                    result => Some(result?),
                }
            } else {
                None
            };
            plans.push(Membership { point, blocks: changed, selected, domains, incompatible });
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
            limit,
        };
        drop(staging);
        let mut fold = Self::with(parts)?;
        fold.bodies = !wanted.iter().any(|source| source.occurrence() == Occurrence::Signers);
        Ok(fold)
    }

    fn with(parts: Parts<'wanted>) -> Result<Self, StoreError> {
        let Parts { wanted, declarations, extension, plans, pending, events, limit } = parts;
        let mut current = crate::import::charge(plans.1.budget(), 0)?;
        let mut outputs = Vec::new();
        current.reserve(&mut outputs, wanted.len())?;
        for _ in wanted {
            outputs.push(Output {
                rows: Vec::new(),
                bytes: 0,
                charge: current.split(0),
                refused: false,
            });
        }
        let mut takers = Vec::new();
        current.reserve(&mut takers, wanted.len())?;
        let compilation = current.split(0);
        Ok(Self {
            wanted,
            declarations,
            extension,
            plans,
            pending,
            source: None,
            key: Vec::new(),
            present: None,
            folded: Vec::new(),
            current,
            changes: Vec::new(),
            events,
            compilation,
            signer_domains: BTreeMap::new(),
            event_scanners: BTreeMap::new(),
            takers,
            outputs,
            limit: limit.max(1),
            bodies: true,
        })
    }

    /// The fold of one source entry, or of the bodies, sharing this fold's captured plans.
    pub(crate) fn partition(&mut self, entry: &Entry) -> Result<Option<Self>, StoreError> {
        let body = *entry == Entry::Extrinsics
            && self.wanted.iter().any(|source| source.occurrence() == Occurrence::Signers);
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
            events: Arc::clone(&self.events),
            limit: self.limit,
        };
        let mut fold = Self::with(parts)?;
        fold.bodies = !body;
        Ok(Some(fold))
    }

    pub(crate) const fn needs_bodies(&self) -> bool {
        !self.bodies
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
        // Only an events file has event declarations.
        let next_event = self
            .events
            .iter()
            .flatten()
            .filter(|declaration| *declaration.entry == entry)
            .map(|declaration| *declaration.blocks.start())
            .min();
        let event = next_event.is_some();
        self.source = Some(Source { entry, plans, carried: None, next_event, _charge: charge });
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

    /// What decides which keys of the active member source the fold needs, where every file it
    /// folds them into is a lookup's, restricted to prefixes.
    pub(crate) fn admission(&self) -> Result<Option<Admission<'wanted>>, StoreError> {
        // reason: only an active member source admits keys.
        let source = self.source.as_ref().expect("an active source admits keys");
        let restricted = source
            .plans
            .iter()
            .all(|&at| self.wanted.get(at).is_some_and(|wanted| wanted.prefixes().is_some()));
        if !restricted {
            return Ok(None);
        }
        let mut charge = crate::import::charge(self.current.budget(), source.entry.encoded_size())?;
        let mut plans = Vec::new();
        charge.reserve(&mut plans, source.plans.len())?;
        plans.extend_from_slice(&source.plans);
        Ok(Some(Admission {
            wanted: self.wanted,
            memberships: Arc::clone(&self.plans),
            plans,
            entry: source.entry.clone(),
            charge,
        }))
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
        let active = self.source.as_ref().expect("an active source merge receives rows");
        if active.next_event.is_none() {
            return Ok(true);
        }
        let Entry::Main(prefix) = &active.entry else { return Err(StoreError::UnsupportedEntry) };
        if row.key() != prefix.bytes() {
            return Ok(true);
        }
        if let Some(before) = row.block.checked_sub(1)
            && !self.events_through(before, emit)?
        {
            return Ok(false);
        }
        let carried = match value {
            Some(StorageBytes { hashed: _, bytes }) => {
                let charge = crate::import::charge(self.current.budget(), bytes.len())?;
                Some((Vec::from(bytes), charge))
            }
            None => None,
        };
        self.carry(carried);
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
                domains: plan.domains.as_ref(),
            };
            if self.outputs.get(at).expect("a request has an output").refused {
                continue;
            }
            let folded = match write {
                Some((block, present)) => {
                    let presence = if present { Presence::Present } else { Presence::Absent };
                    folded.write(block, presence, plan.point, &mut fold)
                }
                None => folded.end(&mut fold),
            };
            if let Err(error) = folded {
                self.changes.clear();
                if !refuse(
                    self.outputs.get_mut(at).expect("a request has an output"),
                    at,
                    error,
                    emit,
                )? {
                    return Ok(false);
                }
                continue;
            }
            let mut changes = mem::take(&mut self.changes);
            #[expect(
                clippy::iter_with_drain,
                clippy::disallowed_methods,
                reason = "draining the full range keeps the buffer's capacity for the next fold"
            )]
            for row in changes.drain(..) {
                let bytes = row.capacity();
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
        if self.source.as_ref().expect("a source is active").next_event.is_some() {
            let end = self
                .wanted
                .iter()
                .filter(|wanted| wanted.occurrence() == Occurrence::Events)
                .map(|wanted| *wanted.blocks.end())
                .max()
                .expect("an event range exists");
            if !self.events_through(end, emit)? {
                return Ok(false);
            }
        }
        self.source = None;
        Ok(true)
    }

    fn events_through(&mut self, end: u32, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        let source = self.source.as_mut().expect("an active source carries its event value");
        let mut next = source.next_event;
        if next.is_none_or(|next| next > end) {
            return Ok(true);
        }
        let entry = source.entry.clone();
        let carried = source.carried.take();
        let value = carried.as_ref().map(|(value, _)| value.as_slice());
        while let Some(block) = next.filter(|block| *block <= end) {
            if !self.strict_events(&entry, block, value, emit)? {
                return Ok(false);
            }
            next = block.checked_add(1);
        }
        let active = self.source.as_mut().expect("the same source remains active");
        active.next_event = next;
        active.carried = carried;
        Ok(true)
    }

    fn strict_events(
        &mut self,
        entry: &Entry,
        block: u32,
        value: Option<&[u8]>,
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        self.takers.clear();
        let mut storage = None;
        // reason: each requested index has one list of event declarations, and every index's
        // declaration at a block comes from the one code run typing it.
        for (at, (wanted, declared)) in self.wanted.iter().zip(self.events.iter()).enumerate() {
            if wanted.occurrence() != Occurrence::Events
                || self.outputs.get(at).expect("a request has an output").refused
            {
                continue;
            }
            if let Some(event) =
                declared.iter().find(|event| event.entry == entry && event.blocks.contains(&block))
            {
                storage = Some(event.storage);
                // reason: the fold reserved one taker per wanted file.
                self.takers.push(at);
            }
        }
        let Some(storage) = storage else { return Ok(true) };
        let metadata = storage.metadata();
        if !self.event_scanners.contains_key(&metadata)
            && !self.compile_events(storage, block, emit)?
        {
            return Ok(false);
        }
        let Some(scanner) = self.event_scanners.get_mut(&metadata) else {
            // reason: a scanner that does not compile refused every taker.
            return Ok(true);
        };
        let Some(bytes) = value.or_else(|| storage.info().default_value.as_deref()) else {
            let error =
                extract::at_input(block, IndexInput::Event(None), StoreError::UnsupportedMetadata);
            return refuse_each(&mut self.outputs, &self.takers, error, emit);
        };
        let mut scratch = self.current.split(0);
        let (outputs, limit) = (&mut self.outputs, self.limit);
        let walked = scanner.values(
            entry,
            block,
            bytes,
            &self.takers,
            &mut scratch,
            |at, found| match found {
                Ok(row) => push(outputs, limit, at, row, emit),
                Err(error) => {
                    let output = outputs.get_mut(at).expect("a request has an output");
                    if output.refused { Ok(true) } else { refuse(output, at, error, emit) }
                }
            },
        );
        match walked {
            Ok(more) => Ok(more),
            Err(error) => refuse_each(&mut self.outputs, &self.takers, error, emit),
        }
    }

    /// Compiles the one event scanner of `storage`'s metadata, over the domain of each Events
    /// request declared under it: a request whose index its types cannot hold is refused, and a
    /// scanner that cannot compile refuses the block's takers. False stops the fold.
    fn compile_events(
        &mut self,
        storage: &schema::Storage,
        block: u32,
        emit: &mut Emit<'_>,
    ) -> Result<bool, StoreError> {
        let metadata = storage.metadata();
        let charge = &mut self.compilation;
        let node = crate::availability::tree_bytes::<(
            [u8; super::METADATA_HASH_LEN],
            extract::Events,
        )>(1)?;
        charge.grow(node)?;
        let mut domains = Vec::new();
        let mut listed = charge.split(0);
        listed.reserve(&mut domains, self.wanted.len())?;
        // reason: each requested index has one list of event declarations.
        let requests = self.wanted.iter().zip(self.events.iter()).enumerate();
        for (at, (wanted, declared)) in requests {
            if wanted.occurrence() != Occurrence::Events
                || !declared.iter().any(|event| event.storage.metadata() == metadata)
            {
                continue;
            }
            let Entry::Index(path) = wanted.index() else {
                return Err(StoreError::UnsupportedEntry);
            };
            match TypeDomain::new(storage.types(), self.extension, path, charge) {
                Ok(domain) => domains.push((at, domain)),
                Err(error) => {
                    let output = self.outputs.get_mut(at).expect("a request has an output");
                    if !output.refused && !refuse(output, at, alignment_error(error), emit)? {
                        return Ok(false);
                    }
                }
            }
        }
        match extract::Events::new(storage, domains, charge) {
            Ok(scanner) => {
                charge.absorb(listed);
                let _ = self.event_scanners.insert(metadata, scanner);
                Ok(true)
            }
            Err(error) => {
                let error = extract::at_input(block, IndexInput::Event(None), error);
                refuse_each(&mut self.outputs, &self.takers, error, emit)
            }
        }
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
            3 * self.wanted.len() * size_of::<usize>(),
        )?;
        let declaration = self.declarations.iter().find(|(blocks, _)| blocks.contains(&row.block));
        let table = match declaration {
            Some((_, Some(schema::FileSchema::Extrinsics { table, .. }))) => Some(table.as_ref()),
            _ => None,
        };
        // reason: a signer is an occurrence of its account type's index only; with no table or no
        // account declaration, every Signers index takes the decode's refusal.
        let signer_index = table
            .and_then(shukuzo_core::extrinsic::table::Table::account)
            .map(|(_, path)| self.extension.index_path(path));
        let mut users = Vec::new();
        // reason: fold construction made one output per request.
        for (at, (wanted, output)) in self.wanted.iter().zip(&self.outputs).enumerate() {
            if wanted.occurrence() != Occurrence::Signers
                || !wanted.blocks.contains(&row.block)
                || output.refused
            {
                continue;
            }
            if signer_index
                .is_none_or(|own| matches!(wanted.index(), Entry::Index(path) if path == own))
            {
                users.push(at);
            }
        }
        if users.is_empty() {
            return Ok(true);
        }
        for extrinsic in extrinsics {
            let file::Extrinsic { ordinal: Some(position), encoded, hashed: _ } = extrinsic? else {
                continue;
            };
            let mut scratch = crate::import::charge(self.current.budget(), 0)?;
            let account = match extract::signer(table, encoded, row.block, position, &mut scratch) {
                Ok(Some(account)) => account,
                Ok(None) => continue,
                Err(error) => return refuse_each(&mut self.outputs, &users, error, emit),
            };
            let table = table.expect("an extracted signer has its table");
            let signed = Signed { account, block: row.block, position };
            for &at in &users {
                if self.outputs.get(at).expect("a request has an output").refused {
                    continue;
                }
                let more = match self.signer_row(at, table, &signed, &mut scratch) {
                    Ok(term) => push(&mut self.outputs, self.limit, at, term, emit)?,
                    Err(error) => refuse(
                        self.outputs.get_mut(at).expect("a request has an output"),
                        at,
                        error,
                        emit,
                    )?,
                };
                if !more {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn signer_row(
        &mut self,
        at: usize,
        table: &shukuzo_core::extrinsic::table::Table,
        signed: &Signed<'_>,
        admit: &mut Charge,
    ) -> Result<file::Row, StoreError> {
        let (block, position) = (signed.block, signed.position);
        let id = table.account_type().expect("an extracted signer has its account declaration");
        let key = (at, table.types().identity());
        let domain = match self.signer_domains.entry(key) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                let compilation = &mut self.compilation;
                let node = crate::availability::tree_bytes::<(
                    (usize, [u8; super::METADATA_HASH_LEN]),
                    TypeDomain,
                )>(1)?;
                compilation.grow(node)?;
                let (_, path) = table.account().expect("an extracted signer has its account path");
                let index = self.extension.index_path(path);
                slot.insert(
                    TypeDomain::new(table.types(), self.extension, index, compilation)
                        .map_err(alignment_error)?,
                )
            }
            std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
        };
        let value = domain.occurrence(id, signed.account, admit).map_err(|error| {
            extract::at_input(block, IndexInput::Signer(position), alignment_error(error))
        })?;
        let ordinal = Compact(position).encode();
        let term = (value.as_ref(), Entry::Extrinsics, ordinal.as_slice());
        admit.grow(term.encoded_size() + file::raw::PRESENCE_BYTES + 3 * size_of::<file::Row>())?;
        Ok(super::indexed(&term, block, Presence::Present))
    }

    /// Emits the buffered rows once every source was consumed.
    pub(crate) fn finish(mut self, emit: &mut Emit<'_>) -> Result<bool, StoreError> {
        assert!(
            self.source.is_none() && self.pending.is_empty() && self.bodies,
            "the fold is finished only after every source and the bodies were consumed"
        );
        // reason: fold construction made one plan and one event declaration list per request.
        let plans = self.wanted.iter().zip(self.plans.0.iter().zip(self.events.iter()));
        // reason: fold construction made one output per request.
        let outputs = self.outputs.iter_mut().zip(plans).enumerate();
        for (at, (output, (wanted, (plan, events)))) in outputs {
            if let Some(error) = &plan.incompatible
                && !refuse(output, at, StoreError::InvalidIndexDomain(Arc::clone(error)), emit)?
            {
                return Ok(false);
            }
            if wanted.occurrence() == Occurrence::Events
                && !output.refused
                && let Some(block) = missing_event(&wanted.blocks, events)
            {
                let error = extract::at_input(
                    block,
                    IndexInput::Event(None),
                    StoreError::MissingEventDeclaration,
                );
                if !refuse(output, at, error, emit)? {
                    return Ok(false);
                }
            }
            if !output.flush(at, emit)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Which keys of one member source a fold restricted to prefixes needs.
pub(crate) struct Admission<'wanted> {
    wanted: &'wanted [Wanted<'wanted>],
    memberships: Arc<(Vec<Membership<'wanted>>, Charge)>,
    plans: Vec<usize>,
    entry: Entry,
    charge: Charge,
}

impl Admission<'_> {
    /// Whether `key` can lead a row under the prefixes: false only where every plan reads the
    /// key's members and none leads one. A key whose members do not read is needed, and fails in
    /// the fold as it would unrestricted.
    pub(crate) fn admits(&self, key: &[u8]) -> Result<bool, StoreError> {
        let mut scratch = crate::import::charge(self.charge.budget(), 0)?;
        for &at in &self.plans {
            // reason: the plans are positions found in the memberships when the source began.
            let plan = self.memberships.0.get(at).expect("a source plan is a membership plan");
            let Some(domains) = plan.domains.as_ref() else { return Ok(true) };
            // reason: each membership plan is built for the wanted file at its position.
            let wanted = self.wanted.get(at).expect("a plan has a wanted file");
            let Some(under) = wanted.prefixes() else { return Ok(true) };
            for run in 0..plan.selected.runs.len() {
                let declared = declared_at(&plan.selected.runs, run, &self.entry);
                let Some(declared) = domains.state(run, declared, Presence::Present).declaration
                else {
                    continue;
                };
                let Ok(members) = extract::storage_members(
                    declared.storage,
                    declared.positions,
                    &self.entry,
                    key,
                    plan.point,
                    declared.domain,
                    &mut scratch,
                ) else {
                    return Ok(true);
                };
                if leads_under(declared.domain, members, under, &mut scratch) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// Whether one of `members` leads a row under one of the prefixes `under`, or its lead does not
/// read.
fn leads_under(
    domain: &TypeDomain,
    members: Vec<boundary::Member<'_>>,
    under: &[&[u8]],
    scratch: &mut Charge,
) -> bool {
    for member in members {
        let Ok(encoded) = domain.encoded(member.declaration, member.bytes, scratch) else {
            return true;
        };
        let Ok(lead) = boundary::prefix(&encoded, None, scratch) else { return true };
        if under.iter().any(|prefix| lead.starts_with(prefix) || prefix.starts_with(&lead)) {
            return true;
        }
    }
    false
}

/// The declaration runs a keys file of `source` selects over its `changed` blocks: none where the
/// file changes nothing or derives no keys.
fn key_selection<'wanted>(
    source: &Wanted<'wanted>,
    changed: &RangeInclusive<u32>,
    retained: &mut Charge,
) -> Result<Selection<'wanted>, StoreError> {
    if changed.is_empty() || source.occurrence() != Occurrence::Keys {
        return Ok(Selection { runs: Vec::new(), required: BTreeSet::new() });
    }
    let _selection_guard = crate::import::charge(retained.budget(), source.index.encoded_size())?;
    declarations(
        &file::Storage::Changes(source.index.clone()),
        changed,
        source.declarations,
        retained,
    )
}

/// Adds `entry` to the source entries the fold reads, charging `retained` for it once.
fn require(
    pending: &mut BTreeSet<Entry>,
    entry: &Entry,
    retained: &mut Charge,
) -> Result<(), StoreError> {
    if !pending.contains(entry) {
        retained.grow(entry.encoded_size() + crate::availability::tree_bytes::<Entry>(2)?)?;
        let _ = pending.insert(entry.clone());
    }
    Ok(())
}

fn missing_event(blocks: &RangeInclusive<u32>, events: &Events<'_>) -> Option<u32> {
    let mut next = Some(*blocks.start());
    for event in events {
        if next != Some(*event.blocks.start()) {
            break;
        }
        next = event.blocks.end().checked_add(1);
    }
    next.filter(|block| blocks.contains(block))
}

const _: () = assert!(
    size_of::<Output>()
        <= size_of::<Vec<file::Row>>() + size_of::<Charge>() + 2 * size_of::<usize>(),
    "an output owns a batch and its reservation",
);
const _: () = assert!(
    size_of::<TypeDomain>() <= 256,
    "a signer declaration keeps one domain and its source positions",
);
const _: () = assert!(
    size_of::<extract::Events>()
        <= size_of::<TypeDomain>()
            + size_of::<shukuzo_core::decode::program::Program>()
            + super::PALLET_COUNT
            + size_of::<usize>(),
    "an event declaration keeps native scanner and its value domain",
);

#[cfg(test)]
mod tests;
