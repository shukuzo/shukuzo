//! What the chain's runtimes declare under each name, held by the state it changes at.
#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive writes the variant index as a cast and a conversion this code cannot name"
)]

use core::fmt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) mod compile;
pub(crate) mod definition;
pub(crate) mod reader;

pub use definition::{Arm, Constant, Definition, Domain, Hashers, Method, References, Storage};
use parity_scale_codec::{Decode, Encode};
pub use reader::{
    DefinitionRun, Definitions, ErrorArm, ErrorDeclarations, ErrorEntry, ErrorsAt, EventRecord,
    Resolved, Resume, Retained, Row, UnreadError, ValueUse,
};
use redb::{ReadableTable as _, TableDefinition, WriteTransaction};
pub use shukuzo_core::extrinsic::Envelope;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::declaration::{Address, Outer};
use sp_core::H256;

use crate::code::history::{self, CodeHash};
use crate::{Store, StoreError, code};

/// The consensus slot duration the selected code declares, or why it has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Duration {
    Declared(u64),
    None,
    Differ { aura: u64, babe: u64 },
}

/// The declaration history: for each name, a row at every source state from which the selected
/// runtime declares it otherwise than the runtime before. References resolve in the
/// runtime typing each block. The key is the name's kind and pallet, then
/// its member and that state; the value holds the canonical declaration
/// and the retained prefixes. A storage entry, a call and an event are named by their pallet
/// and their own name. The extrinsic envelope has the one empty
/// name of its kind. The rows of the empty storage name hold the code selected from each state
/// where it changes, or that its runtime has no metadata this node reads; before the first of
/// them none has. A function of `code` and the chain's substitutes, written in the transaction
/// of every `code` write; its last row, under [`REVISION`], counts the transactions that changed
/// the others.
pub(crate) const DECLARATIONS: Declarations = TableDefinition::new("declarations");

/// The key of the row that counts the changes of the others, after every name's.
const REVISION: ((u8, &str), (&str, u32)) = ((u8::MAX, ""), ("", 0));

/// How many transactions have changed the rows of `table`: what a reader declares from them is
/// good for one value of it.
pub(crate) fn revision<
    Table: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
>(
    table: &Table,
) -> Result<u64, StoreError> {
    match table.get(REVISION)? {
        Some(row) => Ok(shukuzo_core::scale::decode_all(row.value())?),
        None => Ok(0),
    }
}

type Declarations =
    TableDefinition<'static, ((u8, &'static str), (&'static str, u32)), &'static [u8]>;

type Table<'transaction> =
    redb::Table<'transaction, ((u8, &'static str), (&'static str, u32)), &'static [u8]>;

/// What a declared name is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, Encode)]
pub enum Kind {
    /// A storage entry of a pallet.
    Storage,
    /// A call of a pallet.
    Call,
    /// An event of a pallet.
    Event,
    /// The extrinsic envelope under its empty name: the address, the signature, the call and
    /// every extension of every version.
    Extension,
    /// A pallet error.
    Error,
    /// A pallet constant.
    Constant,
    /// A runtime API method.
    Api,
    /// A pallet view function.
    View,
    /// The actual outer call, independent of any pallet's declared calls.
    OuterCall,
    /// The actual outer event.
    OuterEvent,
    /// The reversible storage key sources and all declarations at one path.
    Index,
    /// Every readable runtime declares the pair of optional event entry and signer path.
    /// A gap in this timeline marks missing or unreadable metadata.
    Sources,
}

impl Kind {
    const fn tag(self) -> u8 {
        match self {
            Self::Storage => 0,
            Self::Call => 1,
            Self::Event => 2,
            Self::Extension => 3,
            Self::Error => 4,
            Self::Constant => 5,
            Self::Api => 6,
            Self::View => 7,
            Self::OuterCall => 8,
            Self::OuterEvent => 9,
            Self::Index => 10,
            Self::Sources => 11,
        }
    }

    fn of(tag: u8) -> Result<Self, StoreError> {
        match tag {
            0 => Ok(Self::Storage),
            1 => Ok(Self::Call),
            2 => Ok(Self::Event),
            3 => Ok(Self::Extension),
            4 => Ok(Self::Error),
            5 => Ok(Self::Constant),
            6 => Ok(Self::Api),
            7 => Ok(Self::View),
            8 => Ok(Self::OuterCall),
            9 => Ok(Self::OuterEvent),
            10 => Ok(Self::Index),
            11 => Ok(Self::Sources),
            _ => Err(StoreError::RecordMismatch),
        }
    }
}

/// A reader's decoder for a declaration, resolved against the code in force at its state.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Held {
    /// The runtimes from this state on answer for their metadata.
    Typed {
        /// The name's own declaration and the code whose facts type this row.
        declared: Option<(Arc<Definition>, [u8; code::HASH_BYTES])>,
        /// The earlier prefixes of the name that no runtime has declared since, ascending:
        /// their rows read as removed.
        retained: Vec<Retained>,
    },
    /// The name is declared, but its own type could not be read.
    Unread(Arc<Unread>),
    /// The runtime selected from this state has no metadata this node reads.
    Untyped(Option<[u8; code::HASH_BYTES]>),
}

impl Held {
    const UNDECLARED: Self = Self::Typed { declared: None, retained: Vec::new() };

    /// The name's own failure, distinct from the runtime's metadata failure.
    pub fn reason(&self) -> Option<&Unread> {
        match self {
            Self::Unread(reason) => Some(reason),
            Self::Typed { declared: _, retained: _ } | Self::Untyped(_) => None,
        }
    }
}

/// Why a declaration cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Unread {
    /// An earlier metadata format without a portable registry.
    Version(u32),
    /// A plain entry whose declared value type is absent.
    UnknownType {
        /// The pallet and entry.
        entry: String,
        /// The missing registry id.
        id: u32,
    },
    /// The decoder's error for the declaration.
    Invalid(String),
}

impl fmt::Display for Unread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Version(version) => write!(f, "metadata version {version}"),
            Self::UnknownType { entry, id } => {
                write!(f, "{entry}: {}", StoreError::UnknownType { id: *id })
            }
            Self::Invalid(reason) => f.write_str(reason),
        }
    }
}

/// A name's canonical SCALE payload. Only a storage name owns a prefix.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Declaration {
    pub prefix: Option<[u8; code::HASH_BYTES]>,
    pub data: Result<Vec<u8>, Unread>,
}

type Step = Option<Arc<Declaration>>;

/// A declared storage entry with its physical key prefix.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StorageName {
    /// The declaring pallet.
    pub pallet: String,
    /// The declared entry name.
    pub name: String,
    /// The key derived from its declared storage prefix and entry name.
    pub prefix: [u8; code::HASH_BYTES],
}

const _: () = assert!(
    size_of::<StorageName>() <= 2 * size_of::<String>() + code::HASH_BYTES,
    "a storage name keeps the two names and one prefix"
);

/// The matches of the structural rules. Registry positions belong only to this runtime.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Outcomes {
    /// The metadata identity used by the decoder.
    pub identity: [u8; code::HASH_BYTES],
    /// The outer call and event matches.
    pub outer: Outer,
    /// All event-record entries.
    pub events: Result<Vec<StorageName>, Unread>,
    /// All SDK account types.
    pub accounts: Vec<u32>,
    /// Paths of the address's accounts, or why its envelope cannot be read.
    pub address: Result<Address, Unread>,
}

impl Outcomes {
    /// The unique event-record source, when there is one.
    pub fn event(&self) -> Option<Entry> {
        let [event] = self.events.as_deref().ok()? else { return None };
        Some(Entry::Main(Key::Prefix(event.prefix)))
    }

    /// The unique event-record entry name and prefix, when there is one.
    pub fn event_source(&self) -> Option<&StorageName> {
        let [event] = self.events.as_deref().ok()? else { return None };
        Some(event)
    }

    /// The registry position of the single account node in this address.
    pub fn signer(&self) -> Option<u32> {
        self.address.as_ref().ok()?.signer()
    }
}

/// What the metadata of a prepared code declares, or why it cannot be read.
pub type Resolution = Result<Outcomes, Unread>;

/// The structural facts of a code and the full interval of blocks it executed.
#[derive(Debug, Decode, Encode)]
pub struct Run {
    /// The first and last block typed by this selection, including genesis for state zero.
    pub blocks: core::ops::RangeInclusive<u32>,
    /// The spec version of the selected code.
    pub spec: u32,
    /// The outcome held beside the selected metadata.
    pub resolution: Resolution,
}

/// The code selected from a state, including a code whose metadata cannot be read.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Runtime {
    /// Code with readable metadata.
    Read([u8; code::HASH_BYTES]),
    /// Code whose metadata could not be read.
    Unread([u8; code::HASH_BYTES]),
    /// No code is recorded for the state.
    Missing,
}

impl Runtime {
    pub(crate) fn code(&self) -> Option<[u8; code::HASH_BYTES]> {
        match self {
            Self::Read(code) | Self::Unread(code) => Some(*code),
            Self::Missing => None,
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Name {
    kind: Kind,
    pallet: String,
    member: String,
}

impl Name {
    fn new(kind: Kind, pallet: &str, member: &str) -> Self {
        Self { kind, pallet: String::from(pallet), member: String::from(member) }
    }

    /// The key of the name's row at state `block`.
    fn key(&self, block: u32) -> ((u8, &str), (&str, u32)) {
        ((self.kind.tag(), &self.pallet), (&self.member, block))
    }
}

/// The table as its writer decides it: each name's declarations by the state they start at,
/// from which the retained prefixes and the rows follow.
#[derive(Default)]
struct History {
    names: BTreeMap<Name, BTreeMap<u32, Step>>,
    selected: BTreeMap<u32, Runtime>,
}

struct Admission {
    runtime: Runtime,
    names: compile::Names,
}

impl Admission {
    fn missing() -> Self {
        Self { runtime: Runtime::Missing, names: BTreeMap::new() }
    }

    fn new(code: &[u8; code::HASH_BYTES], names: compile::Names) -> Self {
        // A readable runtime always declares at least the envelope row.
        let runtime = if names.is_empty() { Runtime::Unread(*code) } else { Runtime::Read(*code) };
        Self { runtime, names }
    }
}

/// Drops each step that repeats the one before it, `initial` before the first.
fn distinct<T: PartialEq + Clone>(steps: &mut BTreeMap<u32, T>, initial: &T) {
    let mut last = initial.clone();
    steps.retain(|_, step| *step != core::mem::replace(&mut last, step.clone()));
}

/// The step in force at state `at`.
fn in_force<T>(steps: &BTreeMap<u32, T>, at: u32) -> Option<&T> {
    steps.range(..=at).next_back().map(|(_, step)| step)
}

/// The first state at or after `from` from which a name declares the prefix `owned` lists.
fn again(owned: &[(u32, Option<u32>)], from: u32) -> Option<u32> {
    owned
        .iter()
        .filter(|(_, until)| until.is_none_or(|until| until > from))
        .map(|(start, _)| (*start).max(from))
        .min()
}

/// The states from and until which a name declares each storage prefix.
type Owned = BTreeMap<[u8; code::HASH_BYTES], Vec<(u32, Option<u32>)>>;

/// The prefixes that a storage name's `steps` leave without any name declaring them at once:
/// each with the state it is left at and the state from which a name declares it again.
fn lost(
    steps: &BTreeMap<u32, Step>,
    owned: &Owned,
) -> Vec<([u8; code::HASH_BYTES], u32, Option<u32>)> {
    let mut lost = Vec::new();
    let mut later = steps.iter().skip(1);
    for step in steps.values() {
        let Some((block, next)) = later.next() else { break };
        let Some(prefix) = step.as_ref().and_then(|step| step.prefix) else { continue };
        if next.as_ref().and_then(|following| following.prefix) == Some(prefix) {
            continue;
        }
        let until = owned.get(&prefix).and_then(|owned| again(owned, *block));
        if until != Some(*block) {
            lost.push((prefix, *block, until));
        }
    }
    lost
}

impl History {
    fn load(table: &Table<'_>) -> Result<Self, StoreError> {
        let mut history = Self::default();
        for row in table.range(..REVISION)? {
            let (key, value) = row?;
            let ((tag, pallet), (member, block)) = key.value();
            let kind = Kind::of(tag)?;
            if kind == Kind::Storage && pallet.is_empty() {
                let runtime = shukuzo_core::scale::decode_all(value.value())?;
                let _ = history.selected.insert(block, runtime);
            } else {
                let name = Name::new(kind, pallet, member);
                let (declared, _): (Step, Vec<[u8; code::HASH_BYTES]>) =
                    shukuzo_core::scale::decode_all(value.value())?;
                let _ = history.names.entry(name).or_default().insert(block, declared);
            }
        }
        history.settle();
        Ok(history)
    }

    fn settle(&mut self) {
        for steps in self.names.values_mut() {
            distinct(steps, &None);
        }
        self.names.retain(|_, steps| !steps.is_empty());
        let mut last = None;
        self.selected.retain(|_, step| last.replace(step.clone()).as_ref() != Some(step));
    }

    /// Keeps the first known state after the insertion as a boundary even for names whose
    /// declaration was identical on both sides before the insertion.
    fn replace(&mut self, first: u32, next: Option<u32>) -> Option<u32> {
        let mut after = None;
        if let Some(next) = next {
            let resumed = in_force(&self.selected, next).cloned().unwrap_or(Runtime::Missing);
            let _ = self.selected.insert(next, resumed);
            // A newly inserted source must end even when the next runtime is unreadable.
            let _ = self.names.entry(Name::new(Kind::Sources, "", "")).or_default();
            for (&at, selected) in self.selected.range(next..) {
                if matches!(selected, Runtime::Read(_)) {
                    after = Some(at);
                    break;
                }
            }
        }
        self.selected.retain(|at, _| *at < first || next.is_some_and(|end| *at >= end));
        for (name, steps) in &mut self.names {
            let resume = if name.kind == Kind::Sources { next } else { after };
            if let Some(at) = resume {
                let resumed = in_force(steps, at).cloned().unwrap_or(None);
                let _ = steps.insert(at, resumed);
            }
            steps.retain(|at, _| *at < first || resume.is_some_and(|end| *at >= end));
        }
        after
    }

    fn select(&mut self, at: u32, admission: Admission, after: Option<u32>) {
        let Admission { runtime, names } = admission;
        for (name, steps) in &mut self.names {
            let known = matches!(runtime, Runtime::Read(_)) || name.kind == Kind::Sources;
            if known
                && !names.contains_key(name)
                && in_force(steps, at).is_some_and(Option::is_some)
            {
                let _ = steps.insert(at, None);
            }
        }
        for (name, declaration) in names {
            let steps = self.names.entry(name).or_default();
            if in_force(steps, at).and_then(Option::as_deref) == Some(&declaration) {
                continue;
            }
            if let Some(end) = after {
                let _ = steps.entry(end).or_insert(None);
            }
            let _ = steps.insert(at, Some(Arc::new(declaration)));
        }
        let _ = self.selected.insert(at, runtime);
    }

    fn rows(&self) -> BTreeMap<(Name, u32), Vec<u8>> {
        let mut owned = Owned::new();
        for steps in self.names.values() {
            let mut later = steps.keys().skip(1);
            for (block, step) in steps {
                let until = later.next().copied();
                if let Some(prefix) = step.as_ref().and_then(|step| step.prefix) {
                    owned.entry(prefix).or_default().push((*block, until));
                }
            }
        }
        let mut rows = BTreeMap::new();
        for (name, steps) in &self.names {
            // reason: only a storage entry has a prefix whose rows outlast its declaration.
            let lost = match name.kind {
                Kind::Storage => lost(steps, &owned),
                Kind::Call
                | Kind::Event
                | Kind::Extension
                | Kind::Error
                | Kind::Constant
                | Kind::Api
                | Kind::View
                | Kind::OuterCall
                | Kind::OuterEvent
                | Kind::Index
                | Kind::Sources => Vec::new(),
            };
            let changes: BTreeSet<u32> = steps
                .keys()
                .copied()
                .chain(lost.iter().filter_map(|(_, _, until)| *until))
                .collect();
            for at in changes {
                let mut retained: Vec<_> = lost
                    .iter()
                    .filter(|(_, from, until)| *from <= at && until.is_none_or(|until| at < until))
                    .map(|(prefix, _, _)| *prefix)
                    .collect();
                retained.sort_unstable();
                retained.dedup();
                let declared = in_force(steps, at).expect("a retained prefix follows a step");
                let _ = rows.insert((name.clone(), at), (declared, retained).encode());
            }
        }
        for (block, selected) in &self.selected {
            let _ = rows.insert((Name::new(Kind::Storage, "", ""), *block), selected.encode());
        }
        rows
    }

    /// Makes `table` hold exactly this history's rows, writing only those that differ.
    fn write(mut self, table: &mut Table<'_>) -> Result<(), StoreError> {
        self.settle();
        let mut rows = self.rows();
        let mut stale = Vec::new();
        for row in table.range(..REVISION)? {
            let (key, value) = row?;
            let ((tag, pallet), (member, block)) = key.value();
            let at = (Name::new(Kind::of(tag)?, pallet, member), block);
            if rows.get(&at).is_some_and(|held| held == value.value()) {
                let _ = rows.remove(&at);
            } else {
                stale.push(at);
            }
        }
        for (name, block) in &stale {
            let _ = table.remove(name.key(*block))?;
        }
        for ((name, block), held) in &rows {
            let _ = table.insert(name.key(*block), held.as_slice())?;
        }
        if !(stale.is_empty() && rows.is_empty()) {
            // reason: one step per transaction never reaches the end of `u64`.
            let changed = revision(&*table)? + 1;
            let _ = table.insert(REVISION, changed.encode().as_slice())?;
        }
        Ok(())
    }
}

/// The runtimes of the code that `identity` names from state `block`, each with the state it is
/// selected from, below `until`: the recorded code, replaced where the chain's substitute names
/// its spec (see `code::replaced`). Missing metadata is derived from the selected code's blob
/// and recorded in `write`.
fn boundaries<B: AsRef<[u8]>, F: FnOnce() -> Result<Option<B>, StoreError>>(
    write: &WriteTransaction,
    store: &Store,
    recorded: &(u32, Option<H256>),
    until: Option<u32>,
    blob: F,
) -> Result<Vec<(u32, Admission)>, StoreError> {
    let (block, identity) = *recorded;
    let runtimes = store.runtimes();
    let Some(hash) = identity else { return Ok(vec![(block, Admission::missing())]) };
    let Some(admitted) = runtimes.admitted(write, &hash.0, blob)? else {
        return Ok(vec![(block, Admission::missing())]);
    };
    let replacement = code::replaced(store.chain(), u32::MAX, admitted.version().spec_version)
        .filter(|(from, _)| until.is_none_or(|until| *from < until));
    let mut selected = Vec::new();
    if replacement.as_ref().is_none_or(|(from, _)| *from > block) {
        selected.push((block, Admission::new(&hash.0, runtimes.declared(write, admitted)?)));
    }
    if let Some((from, code)) = replacement {
        let replacement_hash = code.hash();
        let substitute = runtimes
            .admitted(write, &replacement_hash, || Ok(Some(code.blob())))?
            .ok_or(StoreError::MissingRecord)?;
        selected.push((
            block.max(from),
            Admission::new(&replacement_hash, runtimes.declared(write, substitute)?),
        ));
    }
    Ok(selected)
}

/// Brings the declaration history to the code that `write` records at `block`: the runtimes
/// selected from that state are decided against the one before them, and the first runtime
/// after them against theirs, so one rule serves a code recorded at the head and one recorded
/// below another. Missing metadata is derived from `blob`.
pub(crate) fn admit<B: AsRef<[u8]>, F: FnOnce() -> Result<Option<B>, StoreError>>(
    write: &WriteTransaction,
    store: &Store,
    block: u32,
    blob: F,
) -> Result<(), StoreError> {
    let codes = write.open_table(history::IDENTITIES)?;
    let Some(identity) = history::recorded::<CodeHash, _>(&codes, block)? else {
        return Err(StoreError::MissingRecord);
    };
    let next = match block.checked_add(1) {
        Some(above) => codes.range(above..)?.next().transpose()?.map(|(number, _)| number.value()),
        None => None,
    };
    drop(codes);
    let mut table = write.open_table(DECLARATIONS)?;
    let mut history = History::load(&table)?;
    let after = history.replace(block, next);
    for (at, admission) in boundaries(write, store, &(block, identity), next, blob)? {
        history.select(at, admission, after);
    }
    history.write(&mut table)
}

/// Derives the whole declaration history from the codes `write` records, as [`admit`] decides
/// each: for a store that held none, and for one that forgot a code, where no row may name it.
/// A code whose facts `runtimes` lacks is read from the state that holds it.
pub(crate) fn fold(write: &WriteTransaction, store: &Store) -> Result<(), StoreError> {
    let mut codes = Vec::new();
    for row in write.open_table(history::IDENTITIES)?.iter()? {
        let (block, identity) = row?;
        codes.push((block.value(), identity.value().map(H256::from)));
    }
    let mut history = History::default();
    let mut later = codes.iter().skip(1);
    for recorded in &codes {
        let until = later.next().map(|(block, _)| *block);
        let selected = boundaries(write, store, recorded, until, || {
            let code = recorded.1.map(|hash| history::runtime(store, &hash.0, None)).transpose()?;
            Ok(code.map(|code| Vec::from(code.blob())))
        })?;
        for (at, admission) in selected {
            history.select(at, admission, None);
        }
    }
    history.write(&mut write.open_table(DECLARATIONS)?)
}

/// Names declared by a readable runtime in the requested source states.
pub(crate) fn names<
    Table: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
>(
    table: &Table,
    kind: Kind,
    states: core::ops::RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
    let mut names = BTreeMap::<String, BTreeSet<String>>::new();
    // Missing and unread runtimes leave the preceding name steps in place.
    let mut from = None;
    for selection in selections(table, states.clone())?.rev() {
        crate::import::check(charge)?;
        let (state, runtime) = selection?;
        if matches!(runtime, Runtime::Read(_)) {
            from = Some(state.max(*states.start()));
        }
        if state <= *states.start() {
            break;
        }
    }
    let Some(from) = from else { return Ok(names) };
    let (first, end) = (kind.tag(), kind.tag().saturating_add(1));
    let rows = table.range(((first, ""), ("", 0))..((end, ""), ("", 0)))?;
    for (position, row) in rows.enumerate() {
        crate::import::check_batch(charge, position)?;
        let (key, value) = row?;
        let ((_, pallet), (member, block)) = key.value();
        if pallet.is_empty() || block > *states.end() {
            continue;
        }
        if member.is_empty() && !matches!(kind, Kind::Call | Kind::Event | Kind::Error) {
            continue;
        }
        // The leading Option tag records presence even when the type is unreadable.
        if Option::<()>::decode(&mut value.value())?.is_some() {
            if !names.contains_key(pallet) {
                charge.grow(
                    crate::availability::tree_bytes::<(String, BTreeSet<String>)>(1)?
                        + pallet.len(),
                )?;
                let _ = names.insert(String::from(pallet), BTreeSet::new());
            }
            let entries = names.get_mut(pallet).expect("the pallet was just inserted");
            if !entries.contains(member) {
                charge.grow(crate::availability::tree_bytes::<String>(1)? + member.len())?;
                let _ = entries.insert(String::from(member));
            }
        } else if block <= from
            && let Some(entries) = names.get_mut(pallet)
        {
            let _ = entries.remove(member);
        }
    }
    // An unread family has a pallet and no individual arms to list.
    names.retain(|_, members| members.remove("") || !members.is_empty());
    Ok(names)
}

type SelectionRow<'row> = Result<
    (
        redb::AccessGuard<'row, ((u8, &'static str), (&'static str, u32))>,
        redb::AccessGuard<'row, &'static [u8]>,
    ),
    redb::StorageError,
>;

fn selection(row: SelectionRow<'_>) -> Result<(u32, Runtime), StoreError> {
    let (key, value) = row?;
    Ok((key.value().1.1, shukuzo_core::scale::decode_all(value.value())?))
}

/// The empty storage name records the execution choice, including codes without metadata.
pub(crate) fn selections<
    R: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
>(
    table: &R,
    states: core::ops::RangeInclusive<u32>,
) -> Result<impl DoubleEndedIterator<Item = Result<(u32, Runtime), StoreError>>, StoreError> {
    let runtime = (Kind::Storage.tag(), "");
    let (first, last) = states.into_inner();
    let start = if first != 0
        && let Some((previous, _)) =
            table.range((runtime, ("", 0))..=(runtime, ("", first)))?.next_back().transpose()?
    {
        previous.value().1.1
    } else {
        first
    };
    Ok(table.range((runtime, ("", start))..=(runtime, ("", last)))?.map(selection))
}

/// An uninterrupted interval executed by one code, even if its metadata is unreadable.
#[derive(Debug, Decode, Encode)]
pub struct Execution {
    /// The blocks the code executed, including genesis for state zero.
    pub blocks: core::ops::RangeInclusive<u32>,
    /// The executed code hash after substitution.
    pub hash: [u8; code::HASH_BYTES],
}

/// Lists the codes that executed the blocks through the requested head.
pub fn executed_codes(
    view: &crate::ReadView,
    capture: &code::Capture,
    blocks: &core::ops::RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<Execution>, StoreError> {
    let mut runs = Vec::<Execution>::new();
    if blocks.is_empty() {
        return Ok(runs);
    }
    charge.reserve(&mut runs, capture.sources().len())?;
    let mut expected = *blocks.start();
    for run in code::typing(capture.sources(), blocks) {
        let block = *run.blocks.start();
        if block > expected {
            return Err(StoreError::MissingHistory { block: expected });
        }
        let source = run.value.ok_or(StoreError::MissingCode { block })?;
        let hash = if source.replacement_possible() {
            let table = view.committed().read.open_table(DECLARATIONS)?;
            let (_, runtime) = selections(&table, 0..=source.state)?
                .next_back()
                .transpose()?
                .ok_or(StoreError::MissingRecord)?;
            runtime.code().ok_or(StoreError::RecordMismatch)?
        } else {
            source.stored_hash().0
        };
        let end = *run.blocks.end();
        if let Some(last) = runs.last_mut()
            && last.hash == hash
        {
            last.blocks = *last.blocks.start()..=end;
        } else {
            runs.push(Execution { blocks: run.blocks, hash });
        }
        if end == *blocks.end() {
            return Ok(runs);
        }
        expected = end + 1;
    }
    Err(StoreError::MissingHistory { block: expected })
}
