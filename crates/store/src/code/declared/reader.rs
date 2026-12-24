//! Resolves each name in the selection that types the source state.

use core::fmt;
use core::iter::{Enumerate, Peekable};
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};
use scale_info::Path;
use scale_info::form::PortableForm;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::extrinsic::Envelope;
use shukuzo_core::extrinsic::table::Signer;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::declaration::{Address, Tree, Wire};

use crate::code::declared::definition::References;
use crate::code::declared::{
    Declaration, Definition, Domain, Held, Kind, Outcomes, Resolution, Run, Runtime, Storage,
    StorageName, Unread,
};
use crate::code::{self, history};
use crate::{ReadView, StoreError};

type Outer = Option<Result<Stored, Arc<Unread>>>;

fn required(layout: &Outer, kind: OuterEnum) -> Result<&Stored, StoreError> {
    match layout {
        Some(Ok(stored)) => Ok(stored),
        Some(Err(reason)) => Err(StoreError::UnreadDeclaration(Box::new((**reason).clone()))),
        None => {
            let name = match kind {
                OuterEnum::Call => "outer call",
                OuterEnum::Event => "outer event",
            };
            Err(DecodeError::MissingDeclaration { path: String::from(name) }.into())
        }
    }
}

/// A declaration with the symbolic children used by this runtime.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Resolved {
    definition: Arc<Definition>,
    outer: [Outer; 2],
}

impl Resolved {
    /// The name's own definition, shared across every interval it spans.
    pub fn definition(&self) -> &Arc<Definition> {
        &self.definition
    }

    pub(crate) fn outers(&self) -> &[Outer; 2] {
        &self.outer
    }

    /// Requires the designated outer only when binding a value that uses it.
    pub fn outer(&self, kind: OuterEnum) -> Result<&Stored, StoreError> {
        required(kind.slot(self.outer.each_ref()), kind)
    }

    /// Binds a tree and its local definitions, demanding only the outers reachable from `tree`.
    pub fn bind<'tree>(
        &'tree self,
        tree: &'tree Tree,
        definitions: &'tree [Tree],
    ) -> Result<Binding<'tree>, StoreError> {
        let mut needed = References::reachable(tree, definitions);
        let mut outer = [None, None];
        // Bound: each pass fills one of two outer slots until none is needed or lookup fails.
        loop {
            if needed.calls && outer[0].is_none() {
                let stored = self.outer(OuterEnum::Call)?;
                outer[0] = Some(stored);
                needed.events |= stored.peer() == Some(OuterEnum::Event);
            } else if needed.events && outer[1].is_none() {
                let stored = self.outer(OuterEnum::Event)?;
                outer[1] = Some(stored);
                needed.calls |= stored.peer() == Some(OuterEnum::Call);
            } else {
                break;
            }
        }
        Ok(Binding { tree, definitions, outer })
    }

    /// The index domain held by an index declaration.
    pub fn domain(&self) -> &Domain {
        let Definition::Index(domain) = self.definition.as_ref() else {
            unreachable!("an index name declares a domain")
        };
        domain
    }

    /// The storage declaration held by a storage name.
    pub fn storage(&self) -> &Wire<Storage> {
        let Definition::Storage { entry, prefix: _ } = self.definition.as_ref() else {
            unreachable!("a storage name declares an entry")
        };
        entry
    }

    /// The extrinsic envelope held by an extension declaration.
    pub fn envelope(&self) -> &Wire<Envelope<Tree>> {
        let Definition::Extension(envelope) = self.definition.as_ref() else {
            unreachable!("an extension name declares an envelope")
        };
        envelope
    }

    /// The event source's record, its unique direct event member, and that member's field index.
    pub fn event_record(&self) -> Result<EventRecord<'_>, StoreError> {
        let mut record = EventRecord::of(&self.definition)?;
        record.record = self.bind(record.record.tree, record.record.definitions)?;
        Ok(record)
    }
}

/// A bound event record and its unique direct event field.
#[derive(Debug, Clone, Copy)]
pub struct EventRecord<'tree> {
    /// The record in the selected runtime.
    pub record: Binding<'tree>,
    /// The direct event member.
    pub event: &'tree Tree,
    /// The member's position in the record.
    pub position: usize,
}

impl<'tree> EventRecord<'tree> {
    /// The event record's own shape, before binding any outer declarations.
    pub fn of(definition: &'tree Definition) -> Result<Self, StoreError> {
        let Definition::Storage { entry, prefix: _ } = definition else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let (tree, mut direct) = crate::schema::events::members(&entry.root.value)
            .ok_or(StoreError::UnsupportedEventShape)?;
        let (Some((position, event)), None) = (direct.next(), direct.next()) else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let record = Binding { tree, definitions: &entry.definitions, outer: [None, None] };
        Ok(Self { record, event, position })
    }
}

/// A former prefix of this name, still present in storage after the declaration changed.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Retained {
    /// The physical entry.
    pub prefix: [u8; code::HASH_BYTES],
    /// The last owning row's source state, or the intervening gap or refusal.
    pub state: u32,
}

fn retained(
    prefixes: &[[u8; code::HASH_BYTES]],
    rows: &[(u32, Held)],
    charge: &mut Charge,
) -> Result<Vec<Retained>, StoreError> {
    let mut held = Vec::new();
    charge.reserve(&mut held, prefixes.len())?;
    for &prefix in prefixes {
        let (state, _) = rows
            .iter()
            .rev()
            .find(|(_, row)| match row {
                Held::Typed { declared: Some((definition, _)), retained: _ } => {
                    matches!(
                        definition.as_ref(),
                        Definition::Storage { prefix: owned, entry: _ } if *owned == prefix
                    )
                }
                Held::Typed { declared: None, retained: _ } => false,
                Held::Unread(_) | Held::Untyped(_) => true,
            })
            .ok_or(StoreError::RecordMismatch)?;
        held.push(Retained { prefix, state: *state });
    }
    Ok(held)
}

/// A name's own change point. Outer declarations belong to the runtime that reads the value.
#[derive(Debug, Decode, Encode)]
pub struct Row {
    state: u32,
    definition: Result<Option<Arc<Definition>>, Arc<Unread>>,
    references: References,
    retained: Vec<[u8; code::HASH_BYTES]>,
}

impl Row {
    /// The first source state of this change.
    pub const fn state(&self) -> u32 {
        self.state
    }

    /// The name's declaration, absence or reason it could not be read.
    pub const fn definition(&self) -> &Result<Option<Arc<Definition>>, Arc<Unread>> {
        &self.definition
    }

    /// The event entry and signer path in a sources row.
    pub fn sources(&self) -> (Option<&StorageName>, Option<&str>) {
        match &self.definition {
            Ok(Some(definition)) => {
                let Definition::Sources { event, signer } = definition.as_ref() else {
                    unreachable!("a sources row declares the event entry and signer path")
                };
                (event.as_ref(), signer.as_deref())
            }
            Ok(None) => (None, None),
            Err(_) => unreachable!("a missing or unreadable runtime clears its sources"),
        }
    }

    /// Earlier physical prefixes which still hold rows for the name.
    pub fn retained(&self) -> &[[u8; code::HASH_BYTES]] {
        &self.retained
    }
}

fn at(rows: &[Row], state: u32) -> Option<&Row> {
    let end = rows.partition_point(|row| row.state <= state);
    rows.get(end.checked_sub(1)?)
}

// Unread and missing runtimes leave the previous name rows in place.
fn readable(
    table: &DeclarationsTable,
    states: &RangeInclusive<u32>,
) -> Result<Option<RangeInclusive<u32>>, StoreError> {
    let start = *states.start();
    if start == 0 {
        return Ok(Some(states.clone()));
    }
    let mut first = None;
    for selection in code::declared::selections(table, states.clone())?.rev() {
        let (state, runtime) = selection?;
        if matches!(runtime, Runtime::Read(_)) {
            first = Some(state.max(start)..=*states.end());
        }
        if state <= start {
            break;
        }
    }
    Ok(first)
}

pub(crate) fn steps(
    table: &DeclarationsTable,
    kind: Kind,
    pallet: &str,
    member: &str,
    states: Option<&RangeInclusive<u32>>,
    charge: &mut Charge,
    scratch: &mut Charge,
) -> Result<Vec<Row>, StoreError> {
    let Some(states) = states else { return Ok(Vec::new()) };
    let name = (kind.code(), pallet);
    let mut rows = Vec::new();
    let mut first = *states.start();
    let last = *states.end();
    if first > 0 {
        let mut input = Input::Recorded { table, state: first };
        if let Some(row) = input.load(kind, pallet, member, charge)? {
            history::push(&mut rows, row, scratch)?;
        }
        if first == last {
            return Ok(rows);
        }
        first += 1;
    }
    for item in table.range((name, (member, first))..=(name, (member, last)))? {
        crate::import::check(charge)?;
        let (key, value) = item?;
        let state = key.value().1.1;
        let row = stored(kind, state, value.value(), charge, scratch)?;
        history::push(&mut rows, row, scratch)?;
    }
    Ok(rows)
}

fn stored(
    kind: Kind,
    state: u32,
    value: &[u8],
    charge: &mut Charge,
    scratch: &mut Charge,
) -> Result<Row, StoreError> {
    let mut bytes = charge.split(0);
    let (step, retained): (Option<Declaration>, Vec<[u8; code::HASH_BYTES]>) =
        shukuzo_core::scale::decode_all_with(
            value,
            |count| Ok(bytes.grow(count)?),
            StoreError::from,
        )?;
    scratch.absorb(bytes.split(size_of_val(retained.as_slice())));
    if matches!(step, Some(Declaration { data: Err(_), prefix: _ })) {
        charge.absorb(bytes);
    }
    row_of(kind, state, step, retained, charge)
}

fn row_of(
    kind: Kind,
    state: u32,
    step: Option<Declaration>,
    retained: Vec<[u8; code::HASH_BYTES]>,
    charge: &mut Charge,
) -> Result<Row, StoreError> {
    let mut references = References::default();
    let definition = match step {
        Some(Declaration { prefix, data: Ok(data) }) => {
            charge.grow(history::arc_bytes::<Definition>())?;
            let definition = Definition::read(kind, prefix.as_ref(), &data, charge)?;
            references = definition.references();
            Ok(Some(Arc::new(definition)))
        }
        Some(Declaration { prefix: _, data: Err(reason) }) => {
            charge.grow(history::arc_bytes::<Unread>())?;
            Err(Arc::new(reason))
        }
        None => Ok(None),
    };
    Ok(Row { state, definition, references, retained })
}

fn dependencies<T: Default, F: FnMut(OuterEnum) -> Result<(T, References), StoreError>>(
    mut needed: References,
    mut load: F,
) -> Result<[T; 2], StoreError> {
    let mut layouts = [T::default(), T::default()];
    let [call, event] = &mut layouts;
    let mut call = Some(call);
    let mut event = Some(event);
    // Bound: each pass takes one of two slots until no needed slot remains or loading fails.
    loop {
        let (kind, slot) = if needed.calls
            && let Some(slot) = call.take()
        {
            (OuterEnum::Call, slot)
        } else if needed.events
            && let Some(slot) = event.take()
        {
            (OuterEnum::Event, slot)
        } else {
            return Ok(layouts);
        };
        let (layout, references) = load(kind)?;
        *slot = layout;
        needed.calls |= references.calls;
        needed.events |= references.events;
    }
}

fn layout(row: Option<&Row>) -> (Outer, References) {
    let Some(row) = row else { return (None, References::default()) };
    let outer = match &row.definition {
        Err(reason) => Some(Err(Arc::clone(reason))),
        Ok(None) => None,
        Ok(Some(held)) => {
            let Definition::Outer(stored) = held.as_ref() else { unreachable!("outer row") };
            Some(Ok(stored.clone()))
        }
    };
    (outer, row.references)
}

/// Every change of the name along the selections in one captured publication.
pub(crate) fn read(
    table: &DeclarationsTable,
    kind: Kind,
    pallet: &str,
    member: &str,
    states: &RangeInclusive<u32>,
    output: &mut Charge,
) -> Result<Vec<(u32, Held)>, StoreError> {
    let mut kept = output.split(0);
    let charge = &mut kept;
    let mut scratch = charge.split(0);
    let readable = readable(table, states)?;
    let names = steps(table, kind, pallet, member, readable.as_ref(), charge, &mut scratch)?;
    let family = if !member.is_empty()
        && matches!(kind, Kind::Call | Kind::Event | Kind::Error | Kind::Index)
    {
        steps(table, kind, pallet, "", readable.as_ref(), charge, &mut scratch)?
    } else {
        Vec::new()
    };
    let mut rows = Vec::new();
    // Name, family and retained-prefix steps are all written at selection boundaries.
    let mut selected = code::declared::selections(table, states.clone())?.peekable();
    if !matches!(selected.peek(), Some(Ok((state, _))) if state <= states.start()) {
        history::push(&mut rows, (0, Held::Untyped(None)), charge)?;
    }
    for selection in selected {
        crate::import::check(charge)?;
        let (state, runtime) = selection?;
        let Some(held) = step_held(state, &runtime, &names, &family, &rows, charge)? else {
            continue;
        };
        if matches!(held, Held::Unread(_) | Held::Untyped(Some(_)))
            || rows.last().is_none_or(|(_, last)| last != &held)
        {
            // Keep the code of the run already in force at the first state.
            if state <= *states.start() {
                rows.clear();
            }
            history::push(&mut rows, (state, held), charge)?;
        }
    }
    output.absorb(kept);
    Ok(rows)
}

fn step_held(
    state: u32,
    runtime: &Runtime,
    names: &[Row],
    family: &[Row],
    rows: &[(u32, Held)],
    charge: &mut Charge,
) -> Result<Option<Held>, StoreError> {
    let &Runtime::Read(code) = runtime else {
        return Ok(Some(match runtime {
            Runtime::Unread(code) => Held::Untyped(Some(*code)),
            Runtime::Missing => Held::Untyped(None),
            Runtime::Read(_) => unreachable!("handled above"),
        }));
    };
    if let Some(Row { definition: Err(reason), state: _, references: _, retained: _ }) =
        at(family, state)
    {
        return Ok(Some(Held::Unread(Arc::clone(reason))));
    }
    let Some(row) = at(names, state) else { return Ok(Some(Held::UNDECLARED)) };
    match &row.definition {
        Err(reason) => Ok(Some(Held::Unread(Arc::clone(reason)))),
        Ok(_)
            if row.state < state
                && matches!(rows.last(), Some((_, Held::Typed { declared: _, retained: _ }))) =>
        {
            Ok(None)
        }
        Ok(definition) => Ok(Some(Held::Typed {
            declared: definition.as_ref().map(|def| (Arc::clone(def), code)),
            retained: retained(&row.retained, rows, charge)?,
        })),
    }
}

/// Resolves only the outer declarations reachable from `trees` at source state `state`, together
/// with the source-state interval over which those outer declarations remain unchanged.
pub(crate) fn outers_at(
    read: &redb::ReadTransaction,
    state: u32,
    needed: References,
    charge: &mut Charge,
) -> Result<(RangeInclusive<u32>, [Layout; 2]), StoreError> {
    if !needed.calls && !needed.events {
        return Ok((0..=u32::MAX, [None, None]));
    }
    let table = read.open_table(code::declared::DECLARATIONS)?;
    let mut kept = charge.split(0);
    let (span, layouts) = load_outers_in(&table, state, u32::MAX, needed, &mut kept)?;
    let outers = require_outers(layouts)?;
    charge.absorb(kept);
    Ok((span, outers))
}

fn load_outers_in(
    table: &DeclarationsTable,
    state: u32,
    end: u32,
    needed: References,
    charge: &mut Charge,
) -> Result<(RangeInclusive<u32>, [Option<Outer>; 2]), StoreError> {
    let (mut start, mut bound) = (0_u32, end);
    let mut input = Input::Recorded { table, state };
    let layouts = dependencies(needed, |kind| {
        let name = match kind {
            OuterEnum::Call => Kind::OuterCall,
            OuterEnum::Event => Kind::OuterEvent,
        };
        let row = input.load(name, "", "", charge)?;
        if let Some(row) = &row {
            start = start.max(row.state);
        }
        bound = bound.min(outer_end(table, name, state, bound)?);
        let (outer, references) = layout(row.as_ref());
        Ok((Some(outer), references))
    })?;
    Ok((start..=bound, layouts))
}

fn require_outers(layouts: [Option<Outer>; 2]) -> Result<[Layout; 2], StoreError> {
    let [call, event] = layouts;
    let call = call.map(|outer| required(&outer, OuterEnum::Call).cloned()).transpose()?;
    let event = event.map(|outer| required(&outer, OuterEnum::Event).cloned()).transpose()?;
    Ok([call, event])
}

fn outer_end(
    table: &DeclarationsTable,
    name: Kind,
    state: u32,
    end: u32,
) -> Result<u32, StoreError> {
    if state < end {
        let key = (name.code(), "");
        let mut changes = table.range((key, ("", state + 1))..=(key, ("", end)))?;
        if let Some((next, _)) = changes.next().transpose()? {
            return Ok(next.value().1.1 - 1);
        }
    }
    Ok(end)
}

type Layout = Option<Stored>;
type NameKey = redb::AccessGuard<'static, ((u8, &'static str), (&'static str, u32))>;
type NameRows = redb::Range<'static, ((u8, &'static str), (&'static str, u32)), &'static [u8]>;
type DeclarationsTable =
    redb::ReadOnlyTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>;
type DeclarationsWriteTable<'read> =
    redb::Table<'read, ((u8, &'static str), (&'static str, u32)), &'static [u8]>;

/// When the caller needs a value's outer bindings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum ValueUse {
    /// Render a projected value or compare it with the preceding value.
    Always,
    /// Only render if a referenced outer changes during the run.
    OnChange,
}

/// The declaration changes of one kind, in pallet, member and source-state order.
pub struct Definitions {
    table: DeclarationsTable,
    rows: Peekable<Enumerate<NameRows>>,
    through: u32,
}

/// Stateless resume key for [`Definitions::try_new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resume<'key> {
    /// Pallet name of the last delivered run.
    pub pallet: &'key str,
    /// Member name of the last delivered run.
    pub member: &'key str,
    /// Inclusive end state of the last delivered run.
    pub end: u32,
}

impl Definitions {
    /// Reads the named declarations through a source state without resolving their children.
    /// When `after` is `Some`, seeks directly past that run in the table.
    pub fn try_new(
        view: &ReadView,
        kind: Kind,
        through: u32,
        after: Option<&Resume<'_>>,
    ) -> Result<Self, StoreError> {
        let table = view.committed().read.open_table(code::declared::DECLARATIONS)?;
        let end = ((kind.code() + 1, ""), ("", 0));
        let rows = match after {
            Some(Resume { pallet, member, end: state }) => {
                let bound = if *state >= through { u32::MAX } else { *state };
                table.range((
                    core::ops::Bound::Excluded(((kind.code(), *pallet), (*member, bound))),
                    core::ops::Bound::Excluded(end),
                ))?
            }
            None => {
                let first = ((kind.code(), ""), ("", 0));
                table.range(first..end)?
            }
        }
        .enumerate()
        .peekable();
        Ok(Self { table, rows, through })
    }

    /// Resolves a value's reachable references through their next change.
    pub fn layout(
        &self,
        needed: References,
        states: &RangeInclusive<u32>,
        usage: ValueUse,
        charge: &mut Charge,
    ) -> Result<Option<(u32, [Layout; 2])>, StoreError> {
        let (state, end) = (*states.start(), *states.end());
        if !needed.calls && !needed.events {
            return Ok((usage == ValueUse::Always).then_some((end, [None, None])));
        }
        // Either outer can reach the other, but unchanged keys need no decoding.
        if usage == ValueUse::OnChange
            && outer_end(&self.table, Kind::OuterCall, state, end)? == end
            && outer_end(&self.table, Kind::OuterEvent, state, end)? == end
        {
            return Ok(None);
        }
        let (span, layouts) = load_outers_in(&self.table, state, end, needed, charge)?;
        if usage == ValueUse::OnChange && *span.end() == end {
            return Ok(None);
        }
        Ok(Some((*span.end(), require_outers(layouts)?)))
    }

    /// Reads the next present step. Keep its charge until the step is dropped.
    pub fn next_run(&mut self, charge: &mut Charge) -> Result<Option<DefinitionRun>, StoreError> {
        // Bound: consume at least one name row on each pass.
        loop {
            let Some((position, row)) = self.rows.next() else { return Ok(None) };
            crate::import::check_batch(charge, position)?;
            let (key, value) = row?;
            let (owner, (member, state)) = key.value();
            if owner.1.is_empty() || state > self.through {
                continue;
            }
            let mut rest = value.value();
            let step: Option<Declaration> = shukuzo_core::scale::decode_prefix_with(
                &mut rest,
                |count| Ok(charge.grow(count)?),
                StoreError::from,
            )?;
            let Some(step) = step else { continue };
            // Retained prefixes follow the canonical step and may change on their own.
            let (encoded, _) = value.value().split_at(value.value().len() - rest.len());
            let mut end = self.through;
            // Bound: consume only repeated steps of this name.
            while let Some((offset, Ok((next, bytes)))) = self.rows.peek() {
                let (pallet, (name, at)) = next.value();
                if pallet != owner || name != member || at > end {
                    break;
                }
                if !bytes.value().starts_with(encoded) {
                    end = at - 1;
                    break;
                }
                crate::import::check_batch(charge, *offset)?;
                let _ = self.rows.next();
            }
            // reason: a failed read is not the end of the run.
            if let Some((_, failed)) = self.rows.next_if(|(_, taken)| taken.is_err()) {
                let _ = failed?;
            }
            return Ok(Some(DefinitionRun { key, step, states: state..=end }));
        }
    }
}

impl fmt::Debug for Definitions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Definitions").field("through", &self.through).finish_non_exhaustive()
    }
}

/// One name's uninterrupted definition, excluding changes to retained storage prefixes.
pub struct DefinitionRun {
    key: NameKey,
    step: Declaration,
    states: RangeInclusive<u32>,
}

impl DefinitionRun {
    /// Source states before the next change of this name.
    pub fn states(&self) -> &RangeInclusive<u32> {
        &self.states
    }

    /// The pallet or API and its member, with an empty member for a family failure.
    pub fn name(&self) -> (&str, &str) {
        let ((_, pallet), (member, _)) = self.key.value();
        (pallet, member)
    }

    /// The recorded reason the name could not be declared.
    pub fn reason(&self) -> Option<&Unread> {
        self.step.data.as_ref().err()
    }

    /// Reads the name's own type trees without resolving any outer declarations.
    pub fn definition(&self, charge: &mut Charge) -> Result<Definition, StoreError> {
        let kind = Kind::of(self.key.value().0.0)?;
        let data = self
            .step
            .data
            .as_ref()
            .map_err(|reason| StoreError::UnreadDeclaration(Box::new(reason.clone())))?;
        Definition::read(kind, self.step.prefix.as_ref(), data, charge)
    }
}

impl fmt::Debug for DefinitionRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefinitionRun")
            .field("name", &self.name())
            .field("states", &self.states)
            .finish_non_exhaustive()
    }
}

/// The source of a point declaration, either captured in `declarations/1` or freshly compiled.
enum Input<'read> {
    Recorded { table: &'read DeclarationsTable, state: u32 },
    Written { table: Box<DeclarationsWriteTable<'read>>, state: u32 },
    Fresh(code::declared::compile::Names),
}

fn load_table<T: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>>(
    table: &T,
    state: u32,
    kind: Kind,
    pallet: &str,
    member: &str,
    charge: &mut Charge,
) -> Result<Option<Row>, StoreError> {
    let name = (kind.code(), pallet);
    let mut range = table.range((name, (member, 0))..=(name, (member, state)))?;
    let last = range.next_back().transpose()?;
    let Some((key, value)) = last else { return Ok(None) };
    let mut scratch = charge.split(0);
    let mut row = stored(kind, key.value().1.1, value.value(), charge, &mut scratch)?;
    row.retained = Vec::new();
    Ok(Some(row))
}

fn collect_indices<
    T: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
>(
    table: &T,
    state: u32,
    entries: &mut BTreeSet<Entry>,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    let start = (Kind::Index.code(), "");
    let end = (Kind::Index.code() + 1, "");
    let mut current = String::new();
    let mut active = false;
    for item in table.range((start, ("", 0))..(end, ("", 0)))? {
        let (key, value) = item?;
        let (_, (path, at)) = key.value();
        let changed = path != current;
        if changed && active {
            insert_index(&current, entries, charge)?;
        }
        if changed {
            current.clear();
            current.push_str(path);
            active = false;
        }
        if at <= state {
            // A stored row encodes `(Option<Declaration>, Vec<[u8; 32]>)`.
            active = value.value().first() == Some(&1);
        }
    }
    if active {
        insert_index(&current, entries, charge)?;
    }
    Ok(())
}

impl Input<'_> {
    fn load(
        &mut self,
        kind: Kind,
        pallet: &str,
        member: &str,
        charge: &mut Charge,
    ) -> Result<Option<Row>, StoreError> {
        match self {
            Self::Fresh(names) => {
                let name = code::declared::Name::new(kind, pallet, member);
                names
                    .get(&name)
                    .map(|step| row_of(kind, 0, Some(step.clone()), Vec::new(), charge))
                    .transpose()
            }
            Self::Recorded { table, state } => {
                load_table(*table, *state, kind, pallet, member, charge)
            }
            Self::Written { table, state } => {
                load_table(table.as_ref(), *state, kind, pallet, member, charge)
            }
        }
    }

    fn take(
        &mut self,
        kind: Kind,
        pallet: &str,
        member: &str,
        outers: &mut OuterCache,
        charge: &mut Charge,
    ) -> Result<Option<Resolved>, StoreError> {
        let row = self.load(kind, pallet, member, charge)?;
        let Some(row) = row else { return Ok(None) };
        self.resolve(&row, outers, charge)
    }

    fn resolve(
        &mut self,
        row: &Row,
        outers: &mut OuterCache,
        charge: &mut Charge,
    ) -> Result<Option<Resolved>, StoreError> {
        let definition = match &row.definition {
            Err(reason) => return Err(StoreError::UnreadDeclaration(Box::new((**reason).clone()))),
            Ok(None) => return Ok(None),
            Ok(Some(held)) => Arc::clone(held),
        };
        let outer =
            dependencies(row.references, |outer_kind| outers.load(self, outer_kind, charge))?;
        Ok(Some(Resolved { definition, outer }))
    }

    fn storage(
        &mut self,
        name: &StorageName,
        outers: &mut OuterCache,
        charge: &mut Charge,
    ) -> Result<Resolved, StoreError> {
        let resolved = self
            .take(Kind::Storage, &name.pallet, &name.name, outers, charge)?
            .ok_or(StoreError::RecordMismatch)?;
        if !matches!(
            resolved.definition.as_ref(),
            Definition::Storage { prefix, entry: _ } if *prefix == name.prefix
        ) {
            return Err(StoreError::RecordMismatch);
        }
        Ok(resolved)
    }
}

pub(crate) fn storage_at(
    table: &DeclarationsTable,
    state: u32,
    name: &StorageName,
    charge: &mut Charge,
) -> Result<Resolved, StoreError> {
    let selected = code::declared::selections(table, 0..=state)?.next_back().transpose()?;
    let Some((_, Runtime::Read(_))) = selected else { return Err(StoreError::RecordMismatch) };
    let mut input = Input::Recorded { table, state };
    let mut kept = charge.split(0);
    let resolved = input.storage(name, &mut OuterCache::default(), &mut kept)?;
    charge.absorb(kept);
    Ok(resolved)
}

/// Cached shared outer-enum layouts for one point read.
#[derive(Default)]
struct OuterCache {
    slots: [Option<(Outer, References)>; 2],
}

impl OuterCache {
    fn load(
        &mut self,
        input: &mut Input<'_>,
        kind: OuterEnum,
        charge: &mut Charge,
    ) -> Result<(Outer, References), StoreError> {
        let slot = kind.slot(self.slots.each_mut());
        if let Some((layout, refs)) = slot {
            return Ok((layout.clone(), *refs));
        }
        let name = kind.slot([Kind::OuterCall, Kind::OuterEvent]);
        let loaded = input.load(name, "", "", charge)?;
        let pair = layout(loaded.as_ref());
        *slot = Some(pair.clone());
        Ok(pair)
    }
}

/// One selected runtime's declarations, reading each requested name and shared outer once.
pub(crate) struct Point<'read> {
    input: Input<'read>,
    outcomes: Outcomes,
    charge: Charge,
    outers: OuterCache,
    storages: BTreeMap<[u8; code::HASH_BYTES], Resolved>,
}

impl<'read> Point<'read> {
    pub(crate) fn recorded(
        table: &'read DeclarationsTable,
        prepared: &redb::ReadOnlyTable<[u8; code::HASH_BYTES], &'static [u8]>,
        state: u32,
        code: &[u8; code::HASH_BYTES],
        mut charge: Charge,
    ) -> Result<Self, StoreError> {
        let Selected { resolution: Some(Ok(outcomes)), spec: _, metadata: _ } =
            selected(prepared, code, &mut charge)?
        else {
            return Err(StoreError::RecordMismatch);
        };
        Ok(Self::new(Input::Recorded { table, state }, outcomes, charge))
    }

    pub(crate) fn written(
        table: DeclarationsWriteTable<'read>,
        state: u32,
        outcomes: Outcomes,
    ) -> Self {
        Self::new(Input::Written { table: Box::new(table), state }, outcomes, Charge::default())
    }

    pub(crate) fn fresh(metadata: &crate::runtime::Metadata) -> Result<Self, StoreError> {
        let input = Input::Fresh(metadata.names()?);
        let outcomes = metadata
            .resolution()
            .as_ref()
            .map_err(|reason| StoreError::UnreadDeclaration(Box::new(reason.clone())))?
            .clone();
        Ok(Self::new(input, outcomes, Charge::default()))
    }

    /// All active index entries declared at this point.
    pub(crate) fn indices(&self, charge: &mut Charge) -> Result<BTreeSet<Entry>, StoreError> {
        let mut entries = BTreeSet::new();
        match &self.input {
            Input::Fresh(names) => {
                for name in names.keys().filter(|name| name.kind == Kind::Index) {
                    insert_index(&name.member, &mut entries, charge)?;
                }
            }
            Input::Recorded { table, state } => {
                collect_indices(*table, *state, &mut entries, charge)?;
            }
            Input::Written { table, state } => {
                collect_indices(table.as_ref(), *state, &mut entries, charge)?;
            }
        }
        Ok(entries)
    }

    pub(crate) fn event_source(&self) -> Result<Option<&StorageName>, StoreError> {
        let events = match &self.outcomes.events {
            Ok(events) => events,
            Err(reason) => {
                return Err(match reason {
                    Unread::UnknownType { id, entry: _ } => StoreError::UnknownType { id: *id },
                    Unread::Version(_) | Unread::Invalid(_) => {
                        StoreError::UnreadDeclaration(Box::new(reason.clone()))
                    }
                });
            }
        };
        let [event] = events.as_slice() else { return Ok(None) };
        Ok(Some(event))
    }

    pub(crate) fn address(
        &self,
        resolved: &Resolved,
        charge: &mut Charge,
    ) -> Result<Option<Arc<Signer>>, StoreError> {
        let Ok(address) = &self.outcomes.address else { return Ok(None) };
        let has_one = matches!(address, Address::One { path: _, id: _ });
        let envelope = resolved.envelope();
        let selected = if has_one {
            Some(resolved.bind(&envelope.root.components[0], &envelope.definitions)?)
        } else {
            None
        };
        let signer = Signer::try_new(&envelope.root, selected.as_ref(), charge)
            .map_err(crate::import::index::extract::alignment_error)?;
        charge.grow(history::arc_bytes::<Signer>())?;
        Ok(Some(Arc::new(signer)))
    }

    /// Reads one index domain if declared at this point.
    pub(crate) fn index(
        &mut self,
        path: &Path<PortableForm>,
        charge: &mut Charge,
    ) -> Result<Option<Resolved>, StoreError> {
        let member = path.segments.join("::");
        if let Some(family) = self.input.load(Kind::Index, "", "", charge)?
            && let Err(reason) = family.definition
        {
            return Err(StoreError::UnreadDeclaration(Box::new((*reason).clone())));
        }
        self.input.take(Kind::Index, "", &member, &mut self.outers, charge)
    }

    /// Reads one storage entry declared at this point.
    pub(crate) fn storage(
        &mut self,
        name: &StorageName,
        charge: &mut Charge,
    ) -> Result<Resolved, StoreError> {
        if let Some(cached) = self.storages.get(&name.prefix) {
            return Ok(cached.clone());
        }
        let resolved = self.input.storage(name, &mut self.outers, charge)?;
        self.charge
            .grow(crate::availability::tree_bytes::<([u8; code::HASH_BYTES], Resolved)>(1)?)?;
        let _ = self.storages.insert(name.prefix, resolved.clone());
        Ok(resolved)
    }

    /// Reads the unique event-record storage entry, or returns the admission failure if event
    /// discovery failed on this runtime.
    pub(crate) fn event_storage(
        &mut self,
        charge: &mut Charge,
    ) -> Result<Option<(StorageName, Resolved)>, StoreError> {
        let Some(event) = self.event_source()?.cloned() else { return Ok(None) };
        let resolved = self.storage(&event, charge)?;
        Ok(Some((event, resolved)))
    }

    /// Builds the signer extractor for this runtime's declared extrinsic envelope.
    pub(crate) fn signer(
        &mut self,
        charge: &mut Charge,
    ) -> Result<Option<Arc<Signer>>, StoreError> {
        let Some(resolved) = self.body(charge)? else { return Ok(None) };
        self.address(&resolved, charge)
    }

    pub(crate) fn body(&mut self, charge: &mut Charge) -> Result<Option<Resolved>, StoreError> {
        match self.input.take(Kind::Extension, "", "", &mut self.outers, charge) {
            Err(StoreError::UnreadDeclaration(_)) => Ok(None),
            result => result,
        }
    }

    fn new(input: Input<'read>, outcomes: Outcomes, charge: Charge) -> Self {
        Self { input, outcomes, charge, outers: OuterCache::default(), storages: BTreeMap::new() }
    }
}

fn insert_index(
    path: &str,
    entries: &mut BTreeSet<Entry>,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    if !path.is_empty() {
        let count = path.split("::").count();
        charge.grow(
            crate::availability::tree_bytes::<Entry>(1)? + path.len() + count * size_of::<String>(),
        )?;
        let segments = path.split("::").map(String::from).collect();
        let _ = entries.insert(Entry::Index(Path { segments }));
    }
    Ok(())
}

struct Selected {
    spec: u32,
    resolution: Option<Resolution>,
    metadata: bool,
}

fn selected(
    prepared: &redb::ReadOnlyTable<[u8; code::HASH_BYTES], &'static [u8]>,
    code: &[u8; code::HASH_BYTES],
    charge: &mut Charge,
) -> Result<Selected, StoreError> {
    let row = prepared.get(code)?.ok_or(StoreError::MissingRecord)?;
    let row: crate::runtime::RuntimeRow<Resolution> = shukuzo_core::scale::decode_all_with(
        row.value(),
        |bytes| Ok(charge.grow(bytes)?),
        StoreError::from,
    )?;
    Ok(Selected {
        spec: row.version.spec_version,
        resolution: row.selected.map(|choice| choice.and_then(|(resolution, _)| resolution)),
        metadata: row.version.api_version(&crate::runtime::METADATA_API).is_some(),
    })
}

/// Every complete execution interval meeting the request, from the first recorded selection.
pub(crate) fn visit<F: FnMut(RangeInclusive<u32>, Runtime) -> Result<bool, StoreError>>(
    read: &redb::ReadTransaction,
    blocks: &RangeInclusive<u32>,
    head: u32,
    mut emit: F,
) -> Result<(), StoreError> {
    if blocks.is_empty() || *blocks.start() > head {
        return Ok(());
    }
    let table = read.open_table(code::declared::DECLARATIONS)?;
    let mut current: Option<Runtime> = None;
    let mut first = 0;
    for selection in
        code::declared::selections(&table, code::state(*blocks.start()).0..=code::state(head).0)?
    {
        let (state, runtime) = selection?;
        if state != 0 {
            if let Some(previous) = current
                && state >= *blocks.start()
                && !emit(first..=state, previous)?
            {
                return Ok(());
            }
            if state >= *blocks.end() {
                return Ok(());
            }
            first = state + 1;
        }
        current = Some(runtime);
    }
    if let Some(previous) = current {
        let _ = emit(first..=head, previous)?;
    }
    Ok(())
}

/// Visits every selected runtime meeting `blocks`, charging each row's resolution to `charge`.
pub(crate) fn runtimes<F: FnMut(Run, Charge) -> Result<bool, StoreError>>(
    read: &redb::ReadTransaction,
    blocks: &RangeInclusive<u32>,
    head: u32,
    charge: &mut Charge,
    mut emit: F,
) -> Result<(), StoreError> {
    let prepared = read.open_table(crate::runtime::PREPARED)?;
    visit(read, blocks, head, |blocks, runtime| {
        let Some(code) = runtime.code() else { return Ok(true) };
        let mut owner = charge.split(0);
        let Selected { spec, resolution: Some(resolution), metadata: _ } =
            selected(&prepared, &code, &mut owner)?
        else {
            return Err(StoreError::RecordMismatch);
        };
        emit(Run { blocks, spec, resolution }, owner)
    })
}

/// The post-state runtime holding at `block`, with its complete post-state interval through `head`.
pub(crate) fn post_state_runtime(
    read: &redb::ReadTransaction,
    block: u32,
    head: u32,
    charge: &mut Charge,
) -> Result<Option<Run>, StoreError> {
    if block > head {
        return Ok(None);
    }
    let table = read.open_table(code::declared::DECLARATIONS)?;
    let mut current: Option<(u32, Runtime)> = None;
    let mut end = head;
    for selection in code::declared::selections(&table, block..=head)? {
        let (state, runtime) = selection?;
        if state <= block {
            current = Some((state, runtime));
        } else {
            end = state.saturating_sub(1);
            break;
        }
    }
    let Some((start, runtime)) = current else { return Ok(None) };
    let Some(code) = runtime.code() else { return Ok(None) };
    let prepared = read.open_table(crate::runtime::PREPARED)?;
    let Selected { spec, resolution: Some(resolution), metadata: _ } =
        selected(&prepared, &code, charge)?
    else {
        return Err(StoreError::RecordMismatch);
    };
    Ok(Some(Run { blocks: start..=end, spec, resolution }))
}

/// The source state of missing code and the executing block of an absent API are distinct.
fn unavailable(
    read: &redb::ReadTransaction,
    code: Option<&[u8; code::HASH_BYTES]>,
    block: u32,
    charge: &mut Charge,
) -> StoreError {
    let Some(code) = code else { return StoreError::MissingCode { block: code::state(block).0 } };
    match read
        .open_table(crate::runtime::PREPARED)
        .map_err(StoreError::from)
        .and_then(|table| selected(&table, code, charge))
    {
        Err(error) => error,
        Ok(Selected { metadata: false, spec: _, resolution: _ }) => {
            StoreError::MissingMetadataApi { block }
        }
        Ok(Selected { resolution: Some(Err(reason)), spec: _, metadata: _ }) => {
            StoreError::UnreadDeclaration(Box::new(reason))
        }
        Ok(Selected { resolution: Some(Ok(_)) | None, spec: _, metadata: _ }) => {
            StoreError::RecordMismatch
        }
    }
}

/// Requires a readable selected runtime for every block in `blocks`, checking held `:code`
/// availability before interpreting declarations.
pub(crate) fn require(
    chain: &crate::chain::Chain,
    current: &crate::store::Committed,
    blocks: &RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    let states = code::parents(blocks);
    let held = history::kept(chain, current, &states, charge)?;
    let missing = crate::availability::unkept_in(&held, &states)
        .map(|state| if state == *states.start() { *blocks.start() } else { state + 1 });
    // State s types block s + 1, and state zero also types genesis.
    if let Some(end) = match missing {
        Some(block) => block.checked_sub(1),
        None => Some(*blocks.end()),
    } {
        visit(&current.read, blocks, end, |interval, runtime| match runtime {
            Runtime::Read(_) => Ok(true),
            Runtime::Unread(_) | Runtime::Missing => {
                let block = (*interval.start()).max(*blocks.start());
                Err(unavailable(&current.read, runtime.code().as_ref(), block, charge))
            }
        })?;
    }
    if let Some(block) = missing {
        return Err(StoreError::MissingHistory { block });
    }
    Ok(())
}

type IdentityRuns = Vec<(RangeInclusive<u32>, Option<[u8; crate::runtime::DIGEST_BYTES]>)>;

/// The execution metadata identities over `blocks` in `current`, `None` where `:code` is not kept
/// or its runtime is unread.
pub(crate) fn identities(
    chain: &crate::chain::Chain,
    current: &crate::store::Committed,
    blocks: &RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<IdentityRuns, StoreError> {
    let mut working = charge.split(0);
    let held = history::kept(chain, current, &code::parents(blocks), &mut working)?;
    let prepared = current.read.open_table(crate::runtime::PREPARED)?;
    let mut runs = IdentityRuns::new();
    visit(&current.read, blocks, *blocks.end(), |interval, runtime| {
        let start = (*interval.start()).max(*blocks.start());
        let end = (*interval.end()).min(*blocks.end());
        if start > end {
            return Ok(true);
        }
        let identity = match runtime {
            Runtime::Read(code) => {
                let mut scratch = charge.split(0);
                let Selected { resolution: Some(Ok(outcomes)), spec: _, metadata: _ } =
                    selected(&prepared, &code, &mut scratch)?
                else {
                    return Err(StoreError::RecordMismatch);
                };
                Some(outcomes.identity)
            }
            Runtime::Unread(_) | Runtime::Missing => None,
        };
        for (sub, is_kept) in crate::close::changes::split_kept(start..=end, &held, &mut working)? {
            let value = if is_kept { identity } else { None };
            if let Some((last_range, last_id)) = runs.last_mut()
                && *last_id == value
                && last_range.end().checked_add(1) == Some(*sub.start())
            {
                *last_range = *last_range.start()..=*sub.end();
            } else {
                history::push(&mut runs, (sub, value), charge)?;
            }
        }
        Ok(true)
    })?;
    Ok(runs)
}

/// One declared pallet error arm active at a source state.
#[derive(Debug, Clone, Decode, Encode)]
pub struct ErrorArm {
    /// The declaring pallet's name.
    pub pallet: String,
    /// The declared error variant's name.
    pub name: String,
    /// The resolved `Definition::Error` with any required outer declarations.
    pub resolved: Resolved,
}

/// The lookup result for one `(pallet_index, error_index)` pair at a source state.
#[derive(Debug, Clone, Decode, Encode)]
pub enum ErrorEntry {
    /// A unique declared error arm for this index pair.
    One(ErrorArm),
    /// More than one active error arm claims this index pair.
    Ambiguous(Vec<String>),
}

/// An unread `Kind::Error` declaration retained for a source-state interval.
#[derive(Debug, Decode, Encode)]
pub struct UnreadError {
    /// The pallet name of the unread error declaration.
    pub pallet: String,
    /// The error variant name of the unread error declaration.
    pub member: String,
    /// Why the error declaration could not be read.
    pub reason: Arc<Unread>,
}

const _: () = assert!(size_of::<UnreadError>() <= 64, "unread error stays within one cache line");

/// The error declarations active across one unchanged source-state interval.
#[derive(Debug, Decode, Encode)]
pub enum ErrorDeclarations {
    /// The runtime at this interval is typed; each active `Kind::Error` arm is indexed by
    /// `[pallet_index, error_index]`, and any unread error declarations are retained.
    Typed {
        /// Active error arms keyed by `[pallet_index, error_index]`.
        entries: BTreeMap<[u8; 2], ErrorEntry>,
        /// Any unread error declarations at this state.
        unread: Vec<UnreadError>,
    },
    /// No readable runtime metadata is selected at this interval.
    Untyped,
}

/// All `Kind::Error` declarations holding at a source state, together with the exact source-state
/// interval over which both the selected runtime and every error row remain unchanged.
#[derive(Debug, Decode, Encode)]
pub struct ErrorsAt {
    /// The source-state interval over which `state` holds unchanged.
    pub states: RangeInclusive<u32>,
    /// The active error declarations or untyped state.
    pub state: ErrorDeclarations,
}

struct ErrorCollector<'read> {
    input: Input<'read>,
    outers: OuterCache,
    entries: BTreeMap<[u8; 2], ErrorEntry>,
    unread: Vec<UnreadError>,
}

impl ErrorCollector<'_> {
    fn finish_group(
        &mut self,
        pallet: &str,
        member: &str,
        latest: Option<(u32, Vec<u8>)>,
        charge: &mut Charge,
    ) -> Result<(), StoreError> {
        let Some((at, bytes)) = latest else { return Ok(()) };
        let mut scratch = charge.split(0);
        let row = stored(Kind::Error, at, &bytes, charge, &mut scratch)?;
        match row.definition {
            Err(reason) => {
                charge.grow(pallet.len() + member.len())?;
                history::push(
                    &mut self.unread,
                    UnreadError {
                        pallet: String::from(pallet),
                        member: String::from(member),
                        reason,
                    },
                    charge,
                )?;
            }
            Ok(None) => {}
            Ok(Some(definition)) => {
                let Definition::Error(arm) = definition.as_ref() else {
                    return Err(StoreError::RecordMismatch);
                };
                let indices = arm.root.indices;
                let outer = dependencies(row.references, |kind| {
                    self.outers.load(&mut self.input, kind, charge)
                })?;
                let resolved = Resolved { definition, outer };
                self.insert_entry(indices, pallet, member, resolved, charge)?;
            }
        }
        Ok(())
    }

    fn insert_entry(
        &mut self,
        indices: [u8; 2],
        pallet: &str,
        member: &str,
        resolved: Resolved,
        charge: &mut Charge,
    ) -> Result<(), StoreError> {
        match self.entries.entry(indices) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                charge.grow(
                    crate::availability::tree_bytes::<([u8; 2], ErrorEntry)>(1)?
                        + pallet.len()
                        + member.len(),
                )?;
                let _ = slot.insert(ErrorEntry::One(ErrorArm {
                    pallet: String::from(pallet),
                    name: String::from(member),
                    resolved,
                }));
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                charge.grow(pallet.len() + member.len() + 1)?;
                let label = format!("{pallet}.{member}");
                match slot.get_mut() {
                    ErrorEntry::One(existing) => {
                        charge.grow(
                            2 * size_of::<String>()
                                + existing.pallet.len()
                                + existing.name.len()
                                + 1,
                        )?;
                        let first = format!("{}.{}", existing.pallet, existing.name);
                        *slot.get_mut() = ErrorEntry::Ambiguous(vec![first, label]);
                    }
                    ErrorEntry::Ambiguous(names) => {
                        history::push(names, label, charge)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Reads all active `Kind::Error` declarations holding at source state `state`.
pub(crate) fn errors_at(
    table: &DeclarationsTable,
    state: u32,
    head: Option<u32>,
    charge: &mut Charge,
) -> Result<ErrorsAt, StoreError> {
    let Some(head) = head else {
        return Ok(ErrorsAt { states: 0..=u32::MAX, state: ErrorDeclarations::Untyped });
    };
    if state > head {
        return Ok(ErrorsAt {
            states: head.saturating_add(1)..=u32::MAX,
            state: ErrorDeclarations::Untyped,
        });
    }
    let mut valid_from = 0;
    let mut valid_until = head;
    let mut active = None;
    for row in code::declared::selections(table, state..=head)? {
        let (at, runtime) = row?;
        if at <= state {
            valid_from = at;
            active = Some(runtime);
        } else {
            valid_until = at - 1;
            break;
        }
    }
    if !matches!(active, Some(Runtime::Read(_))) {
        return Ok(ErrorsAt {
            states: valid_from..=valid_until,
            state: ErrorDeclarations::Untyped,
        });
    }

    let mut collector = ErrorCollector {
        input: Input::Recorded { table, state },
        outers: OuterCache::default(),
        entries: BTreeMap::new(),
        unread: Vec::new(),
    };

    let start = (Kind::Error.code(), "");
    let end = (Kind::Error.code() + 1, "");
    let mut current: Option<(String, String)> = None;
    let mut latest = None;
    let (mut names, mut bytes) = (charge.split(0), charge.split(0));
    let rows = table.range((start, ("", 0))..(end, ("", 0)))?;
    for (position, item) in rows.enumerate() {
        crate::import::check_batch(charge, position)?;
        let (key, value) = item?;
        let ((_, pallet), (member, at)) = key.value();
        if current
            .as_ref()
            .is_none_or(|(prev_pallet, prev_member)| prev_pallet != pallet || prev_member != member)
        {
            if let Some((prev_pallet, prev_member)) = current.take() {
                collector.finish_group(&prev_pallet, &prev_member, latest.take(), charge)?;
            }
            names.resize(pallet.len() + member.len())?;
            current = Some((String::from(pallet), String::from(member)));
        }
        if at <= state {
            valid_from = valid_from.max(at);
            drop(latest.take());
            bytes.resize(value.value().len())?;
            latest = Some((at, Vec::from(value.value())));
        } else {
            valid_until = valid_until.min(at - 1);
        }
    }
    if let Some((prev_pallet, prev_member)) = current.take() {
        collector.finish_group(&prev_pallet, &prev_member, latest.take(), charge)?;
    }

    Ok(ErrorsAt {
        states: valid_from..=valid_until,
        state: ErrorDeclarations::Typed { entries: collector.entries, unread: collector.unread },
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use core::sync::atomic::{AtomicBool, Ordering};

    use redb::ReadableDatabase as _;
    use redb::backends::InMemoryBackend;

    use super::*;

    pub(crate) fn resolved(definition: Arc<Definition>, outer: [Outer; 2]) -> Resolved {
        Resolved { definition, outer }
    }

    #[test]
    fn a_failed_read_past_a_definition_is_not_its_end() {
        let fail = Arc::new(AtomicBool::new(false));
        let backend = code::tests::Fault { bytes: InMemoryBackend::new(), read: Arc::clone(&fail) };
        let db = redb::Builder::new().set_cache_size(0).create_with_backend(backend).unwrap();
        // reason: retained bytes after the step spread its unchanged rows over several pages.
        let step = Some(Declaration { prefix: None, data: Err(Unread::Version(13)) });
        let row = (step, [0_u8; 64]).encode();
        let write = db.begin_write().unwrap();
        {
            let mut table = write.open_table(code::declared::DECLARATIONS).unwrap();
            for state in 0_u32..512 {
                let key = ((Kind::Storage.code(), "Alpha"), ("Item", state));
                let _ = table.insert(key, row.as_slice()).unwrap();
            }
        }
        write.commit().unwrap();
        for failing in [false, true] {
            let table = db.begin_read().unwrap().open_table(code::declared::DECLARATIONS).unwrap();
            let rows = table.range(((Kind::Storage.code(), ""), ("", 0))..).unwrap();
            let mut definitions =
                Definitions { table, rows: rows.enumerate().peekable(), through: 1000 };
            assert!(definitions.rows.peek().is_some());
            fail.store(failing, Ordering::Relaxed);
            let run = definitions.next_run(&mut Charge::default());
            if failing {
                assert!(matches!(run, Err(StoreError::AccessDatabase(_))));
            } else {
                assert_eq!(run.unwrap().unwrap().states(), &(0..=1000));
            }
        }
    }
}
