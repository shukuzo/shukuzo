//! What the chain's runtimes declare under each name, held by the state it changes at.
#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive writes the variant index as a cast and a conversion this code cannot name"
)]

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use frame_decode::storage::StorageInfo;
use parity_scale_codec::{Decode, Encode};
use redb::{ReadableTable as _, TableDefinition, WriteTransaction};
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::{OuterEnum, Schema};
use sp_core::H256;

use crate::code::history::{self, CodeHash, HASH_LEN};
use crate::runtime::{Cache, Facts, Prepared};
use crate::{Store, StoreError, code};

/// The consensus slot duration the selected code declares, or why it has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Duration {
    Declared(u64),
    None,
    Differ { aura: u64, babe: u64 },
}

/// The declaration history: for each name, a row at every source state from which the selected
/// runtime declares it otherwise than the runtime before, so a reader of the name loads one
/// runtime per declaration and none per upgrade. The key is the name's kind and pallet, then
/// its member and that state; the value is the SCALE encoding of [`Held`]. A storage entry, a call and an
/// event are named by their pallet and their own name; the extrinsic envelope has the one empty
/// name of its kind. The rows of the empty storage name hold the code selected from each state
/// where it changes, or that its runtime has no metadata this node reads; before the first of
/// them none has. A function of `code/1` and the chain's substitutes, written in the transaction
/// of every `code/1` write; its last row, under [`REVISION`], counts the transactions that changed
/// the others.
pub(crate) const DECLARATIONS: Declarations = TableDefinition::new("declarations/1");

/// The key of the row that counts the changes of the others, after every name's.
const REVISION: ((u8, &str), (&str, u32)) = ((u8::MAX, ""), ("", 0));

/// How many transactions have changed the rows of `table`: what a reader declares from them is
/// good for one value of it.
pub(crate) fn revision(
    table: &impl redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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
}

impl Kind {
    const fn tag(self) -> u8 {
        match self {
            Self::Storage => 0,
            Self::Call => 1,
            Self::Event => 2,
            Self::Extension => 3,
        }
    }

    fn of(tag: u8) -> Result<Self, StoreError> {
        match tag {
            0 => Ok(Self::Storage),
            1 => Ok(Self::Call),
            2 => Ok(Self::Event),
            3 => Ok(Self::Extension),
            _ => Err(StoreError::RecordMismatch),
        }
    }
}

/// One row of the declaration history: what holds for a name from the row's state on.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Held {
    /// The runtimes from this state on answer for their metadata.
    Typed {
        /// The name's storage prefix, zero for a name that is no storage entry, and the first
        /// code that declares it this way, whose facts type every state of the row; `None`
        /// where no runtime declares the name. Under the empty storage name, the code selected
        /// from the row's state.
        declared: Option<([u8; HASH_LEN], [u8; HASH_LEN])>,
        /// The earlier prefixes of the name that no runtime has declared since, ascending:
        /// their rows read as removed.
        retained: Vec<[u8; HASH_LEN]>,
    },
    /// The runtime selected from this state has no metadata this node reads.
    Untyped(Option<[u8; code::HASH_BYTES]>),
}

impl Held {
    const UNDECLARED: Self = Self::Typed { declared: None, retained: Vec::new() };
}

/// A name's declaration from one state on: its prefix, zero for a name that is no storage entry,
/// and the first code declaring it so.
type Step = Option<([u8; HASH_LEN], [u8; HASH_LEN])>;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Name {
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
    selected: BTreeMap<u32, Selected<[u8; code::HASH_BYTES]>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Selected<T> {
    Typed(T),
    Untyped(Option<[u8; code::HASH_BYTES]>),
}

impl<T> Selected<T> {
    fn typed(self) -> Option<T> {
        match self {
            Self::Typed(value) => Some(value),
            Self::Untyped(_) => None,
        }
    }
}

/// One runtime's declarations: the selected code and its facts.
struct Declaring {
    code: [u8; HASH_LEN],
    facts: Arc<Facts>,
}

/// The members of a declaration, each by its name and its type.
type Members<'facts> = Vec<(Option<Cow<'facts, str>>, u32)>;

/// The form in which one runtime declares a name.
enum Form<'facts> {
    /// A storage entry's prefix with its hashers, types and default.
    Storage { prefix: &'facts [u8; HASH_LEN], info: &'facts StorageInfo<'static, u32> },
    /// The members of a call or of an event, or the roots of the extrinsic envelope, which is
    /// general or is not.
    Members { general: bool, members: Members<'facts> },
}

impl Form<'_> {
    fn prefix(&self) -> [u8; HASH_LEN] {
        match self {
            Self::Storage { prefix, info: _ } => **prefix,
            Self::Members { general: _, members: _ } => [0; HASH_LEN],
        }
    }

    /// Whether this form under `own` and `peer` under `other` read alike. A storage entry
    /// decodes under its declaration, so every type is the same one, found in the first of
    /// `same`; members are typed alone, so the pairs of the second are the same to them.
    fn alike(
        &self,
        own: &Schema,
        peer: &Self,
        other: &Schema,
        same: &mut [BTreeSet<(u32, u32)>; 2],
    ) -> bool {
        let [strict, opaque] = same;
        match (self, peer) {
            (Self::Storage { prefix, info }, Self::Storage { prefix: held, info: earlier }) => {
                prefix == held && same_storage(own, info, other, earlier, strict)
            }
            (
                Self::Members { general, members },
                Self::Members { general: was_general, members: earlier },
            ) => general == was_general && same_members(own, members, other, earlier, opaque),
            (Self::Storage { prefix: _, info: _ }, Self::Members { general: _, members: _ })
            | (Self::Members { general: _, members: _ }, Self::Storage { prefix: _, info: _ }) => {
                false
            }
        }
    }
}

/// Whether `members` under `own` and `peers` under `other` have the same names and types, a
/// pair of `same` being one type.
fn same_members(
    own: &Schema,
    members: &Members<'_>,
    other: &Schema,
    peers: &Members<'_>,
    same: &mut BTreeSet<(u32, u32)>,
) -> bool {
    if members.len() != peers.len() {
        return false;
    }
    // reason: of one length, so each member meets its peer.
    for ((name, id), (peer_name, peer_id)) in members.iter().zip(peers) {
        if name != peer_name || !own.identical(*id, other, *peer_id, same) {
            return false;
        }
    }
    true
}

type Forms<'facts> = BTreeMap<(Kind, &'facts str, &'facts str), Form<'facts>>;

impl Declaring {
    /// The runtime of `prepared`, the facts of `code`; `None` where it has no metadata this
    /// node reads.
    fn of(
        runtimes: &Cache,
        code: &[u8; code::HASH_BYTES],
        prepared: &Prepared,
    ) -> Result<Option<Self>, StoreError> {
        let Some(metadata) = prepared.metadata()? else { return Ok(None) };
        // reason: a runtime whose metadata this node cannot type still executes its blocks; its
        // states are held as unknown and their typed reads refused.
        let Ok(Some(facts)) = runtimes.facts(&metadata.identity(), || Ok(Some(metadata.clone())))
        else {
            return Ok(None);
        };
        if facts.pallets().is_err() {
            return Ok(None);
        }
        Ok(Some(Self { code: *code, facts }))
    }

    fn select(
        runtimes: &Cache,
        hash: &[u8; code::HASH_BYTES],
        prepared: &Prepared,
    ) -> Result<Selected<Self>, StoreError> {
        let runtime = Self::of(runtimes, hash, prepared)?;
        Ok(match runtime {
            Some(runtime) => Selected::Typed(runtime),
            None => Selected::Untyped(Some(*hash)),
        })
    }

    /// The form of every name the runtime declares.
    fn forms(&self) -> Result<Forms<'_>, StoreError> {
        let mut forms = BTreeMap::new();
        for pallet in self.facts.pallets()? {
            for (name, entry, info) in pallet.entries() {
                let Entry::Main(Key::Prefix(prefix)) = entry else {
                    unreachable!("a declared entry is the prefix of its pallet and name")
                };
                let _ = forms
                    .insert((Kind::Storage, pallet.name(), name), Form::Storage { prefix, info });
            }
        }
        let types = self.facts.types();
        for (kind, outer) in [(Kind::Call, OuterEnum::Call), (Kind::Event, OuterEnum::Event)] {
            for (pallet, variant) in types.outer_variants(outer) {
                let members = variant
                    .fields
                    .iter()
                    .map(|field| (field.name.as_deref().map(Cow::Borrowed), field.ty.id))
                    .collect();
                let name = (kind, pallet, variant.name.as_str());
                let _ = forms.insert(name, Form::Members { general: false, members });
            }
        }
        // reason: a runtime whose envelope this node cannot read declares none, and a read of
        // its bodies is refused.
        if let Ok((general, roots)) = shukuzo_core::extrinsic::table::envelope(types) {
            let members =
                roots.into_iter().map(|(name, id)| (Some(Cow::Owned(name)), id)).collect();
            let _ = forms.insert((Kind::Extension, "", ""), Form::Members { general, members });
        }
        Ok(forms)
    }
}

/// Whether two storage declarations decode and type alike: the same default, hashers and types.
fn same_storage(
    own: &Schema,
    info: &StorageInfo<'static, u32>,
    other: &Schema,
    peer: &StorageInfo<'static, u32>,
    same: &mut BTreeSet<(u32, u32)>,
) -> bool {
    if info.default_value != peer.default_value
        || info.use_old_v9_storage_hashers != peer.use_old_v9_storage_hashers
        || info.keys.len() != peer.keys.len()
    {
        return false;
    }
    // reason: of one length, so each key meets its peer.
    for (key, other_key) in info.keys.iter().zip(peer.keys.iter()) {
        if key.hasher != other_key.hasher
            || !own.identical(key.key_id, other, other_key.key_id, same)
        {
            return false;
        }
    }
    own.identical(info.value_id, other, peer.value_id, same)
}

/// Drops each step that repeats the one before it, `initial` before the first.
fn distinct<T: PartialEq + Clone>(steps: &mut BTreeMap<u32, T>, initial: &T) {
    let mut last = initial.clone();
    steps.retain(|_, step| *step != core::mem::replace(&mut last, step.clone()));
}

/// The step in force at state `at`.
fn in_force<T>(steps: &BTreeMap<u32, T>, at: u32) -> Option<&T> {
    steps.iter().take_while(|(block, _)| **block <= at).last().map(|(_, step)| step)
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
type Owned = BTreeMap<[u8; HASH_LEN], Vec<(u32, Option<u32>)>>;

/// The prefixes that a storage name's `steps` leave without any name declaring them at once:
/// each with the state it is left at and the state from which a name declares it again.
fn lost(steps: &BTreeMap<u32, Step>, owned: &Owned) -> Vec<([u8; HASH_LEN], u32, Option<u32>)> {
    let mut lost = Vec::new();
    let mut later = steps.iter().skip(1);
    for step in steps.values() {
        let Some((block, next)) = later.next() else { break };
        let Some((prefix, _)) = step else { continue };
        if next.is_some_and(|(kept, _)| kept == *prefix) {
            continue;
        }
        let until = owned.get(prefix).and_then(|owned| again(owned, *block));
        if until != Some(*block) {
            lost.push((*prefix, *block, until));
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
            match shukuzo_core::scale::decode_all(value.value())? {
                Held::Untyped(code) => {
                    let _ = history.selected.insert(block, Selected::Untyped(code));
                }
                Held::Typed { declared, retained: _ }
                    if kind == Kind::Storage && pallet.is_empty() =>
                {
                    let (_, code) = declared.ok_or(StoreError::MissingRecord)?;
                    let _ = history.selected.insert(block, Selected::Typed(code));
                }
                Held::Typed { declared, retained: _ } => {
                    let name = Name::new(kind, pallet, member);
                    let _ = history.names.entry(name).or_default().insert(block, declared);
                }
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
        distinct(&mut self.selected, &Selected::Untyped(None));
    }

    /// The code selected at state `at`, where its runtime answers for its metadata.
    fn code_at(&self, at: u32) -> Option<[u8; code::HASH_BYTES]> {
        in_force(&self.selected, at).copied().and_then(Selected::typed)
    }

    /// The first state at or after `from` whose runtime answers for its metadata.
    fn first_known(&self, from: u32) -> Option<u32> {
        if self.code_at(from).is_some() {
            return Some(from);
        }
        self.selected
            .iter()
            .find(|(at, code)| **at > from && matches!(code, Selected::Typed(_)))
            .map(|(at, _)| *at)
    }

    /// The last state at or before `at` whose runtime answers for its metadata.
    fn last_known(&self, at: u32) -> Option<u32> {
        if self.code_at(at).is_some() {
            return Some(at);
        }
        self.selected
            .range(..=at)
            .rev()
            .find_map(|(block, selected)| selected.typed().map(|_| *block))
    }

    /// Forgets what was decided for the states from `first` to `last`, to the end without one.
    fn clear(&mut self, first: u32, last: Option<u32>) {
        for steps in self.names.values_mut() {
            steps.retain(|block, _| *block < first || last.is_some_and(|last| *block > last));
        }
    }

    /// Records the runtime selected from state `at`, decided against `earlier`, the one before
    /// it, whose place it takes where it has metadata.
    fn select(
        &mut self,
        at: u32,
        earlier: &mut Option<Declaring>,
        declaring: Selected<Declaring>,
    ) -> Result<(), StoreError> {
        let code = match declaring {
            Selected::Typed(selected) => {
                self.decide(at, earlier.as_ref(), &selected)?;
                let code = selected.code;
                *earlier = Some(selected);
                Selected::Typed(code)
            }
            Selected::Untyped(code) => Selected::Untyped(code),
        };
        let _ = self.selected.insert(at, code);
        Ok(())
    }

    /// Records at state `at` each name `new` declares otherwise than `earlier`, the runtime
    /// selected before it.
    fn decide(
        &mut self,
        at: u32,
        earlier: Option<&Declaring>,
        new: &Declaring,
    ) -> Result<(), StoreError> {
        if earlier.is_some_and(|earlier| {
            earlier.code == new.code || Arc::ptr_eq(&earlier.facts, &new.facts)
        }) {
            return Ok(());
        }
        let before = match earlier {
            Some(earlier) => earlier.forms()?,
            None => BTreeMap::new(),
        };
        let after = new.forms()?;
        let types = new.facts.types();
        // reason: a call or event value inside a member stays opaque and decodes under its own
        // block's metadata, so the two runtimes' enums are one type to the members around it.
        let opaque = earlier
            .into_iter()
            .flat_map(|earlier| earlier.facts.types().outer())
            .zip(types.outer())
            .filter_map(|(own, peer)| own.zip(peer))
            .collect();
        let mut same = [BTreeSet::new(), opaque];
        for (&(kind, pallet, member), form) in &after {
            let unchanged = match (earlier, before.get(&(kind, pallet, member))) {
                (Some(runtime), Some(held)) => {
                    held.alike(runtime.facts.types(), form, types, &mut same)
                }
                (None, _) | (Some(_), None) => false,
            };
            if !unchanged {
                let step = Some((form.prefix(), new.code));
                let name = Name::new(kind, pallet, member);
                let _ = self.names.entry(name).or_default().insert(at, step);
            }
        }
        for &(kind, pallet, member) in before.keys() {
            if !after.contains_key(&(kind, pallet, member)) {
                let name = Name::new(kind, pallet, member);
                let _ = self.names.entry(name).or_default().insert(at, None);
            }
        }
        Ok(())
    }

    /// The table's rows.
    fn rows(&self) -> BTreeMap<(Name, u32), Held> {
        let mut owned = Owned::new();
        for (name, steps) in &self.names {
            let mut later = steps.keys().skip(1);
            for (block, step) in steps {
                let until = later.next().copied();
                if let Some((prefix, _)) = step
                    && name.kind == Kind::Storage
                {
                    owned.entry(*prefix).or_default().push((*block, until));
                }
            }
        }
        let mut rows = BTreeMap::new();
        for (name, steps) in &self.names {
            // reason: only a storage entry has a prefix whose rows outlast its declaration.
            let lost = match name.kind {
                Kind::Storage => lost(steps, &owned),
                Kind::Call | Kind::Event | Kind::Extension => Vec::new(),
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
                let declared = in_force(steps, at).copied().flatten();
                let _ = rows.insert((name.clone(), at), Held::Typed { declared, retained });
            }
        }
        for (block, selected) in &self.selected {
            let held = match selected {
                Selected::Typed(code) => {
                    Held::Typed { declared: Some(([0; HASH_LEN], *code)), retained: Vec::new() }
                }
                Selected::Untyped(code) => Held::Untyped(*code),
            };
            let _ = rows.insert((Name::new(Kind::Storage, "", ""), *block), held);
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
            if rows.get(&at).is_some_and(|held| held.encode() == value.value()) {
                let _ = rows.remove(&at);
            } else {
                stale.push(at);
            }
        }
        for (name, block) in &stale {
            let _ = table.remove(name.key(*block))?;
        }
        for ((name, block), held) in &rows {
            let _ = table.insert(name.key(*block), held.encode().as_slice())?;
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
/// its spec (see `code::replaced`). The metadata a selected code lacks in `runtimes/2` is derived from
/// its blob and recorded in `write`.
fn boundaries<B: AsRef<[u8]>, F: FnOnce() -> Result<Option<B>, StoreError>>(
    write: &WriteTransaction,
    store: &Store,
    recorded: &(u32, Option<H256>),
    until: Option<u32>,
    blob: F,
) -> Result<Vec<(u32, Selected<Declaring>)>, StoreError> {
    let (block, identity) = *recorded;
    let runtimes = store.runtimes();
    let Some(hash) = identity else { return Ok(vec![(block, Selected::Untyped(None))]) };
    let Some(admitted) = runtimes.admitted(write, &hash.0, blob)? else {
        return Ok(vec![(block, Selected::Untyped(None))]);
    };
    let replacement = code::replaced(store.chain(), u32::MAX, admitted.version().spec_version)
        .filter(|(from, _)| until.is_none_or(|until| *from < until));
    let Some((from, replacement)) = replacement else {
        let prepared = runtimes.declared(write, admitted)?;
        return Ok(vec![(block, Declaring::select(runtimes, &hash.0, &prepared)?)]);
    };
    let substitute =
        runtimes.admitted(write, &replacement.hash(), || Ok(Some(replacement.blob())))?;
    let replaced = match substitute {
        Some(substitute) => {
            let prepared = runtimes.declared(write, substitute)?;
            Declaring::select(runtimes, &replacement.hash(), &prepared)?
        }
        None => return Err(StoreError::MissingRecord),
    };
    // reason: a code replaced from its first state declares nothing, so only its version is read.
    Ok(if from > block {
        let prepared = runtimes.declared(write, admitted)?;
        vec![(block, Declaring::select(runtimes, &hash.0, &prepared)?), (from, replaced)]
    } else {
        vec![(block, replaced)]
    })
}

/// The runtime of the selected code `code`, from the facts `write` holds of it; `None` where
/// it holds none.
fn runtime(
    write: &WriteTransaction,
    runtimes: &Cache,
    code: Option<&[u8; HASH_LEN]>,
) -> Result<Option<Declaring>, StoreError> {
    let Some(code) = code else { return Ok(None) };
    let Some(admitted) = runtimes.admitted(write, code, || Ok(None::<&[u8]>))? else {
        return Ok(None);
    };
    let prepared = runtimes.declared(write, admitted)?;
    Declaring::of(runtimes, code, &prepared)
}

/// Decides the states of the code `recorded` in `code/1`, which the next recorded code ends at
/// `until`, against `earlier`, the runtime selected before them; returns the last runtime
/// with metadata.
fn extend<B: AsRef<[u8]>>(
    history: &mut History,
    write: &WriteTransaction,
    store: &Store,
    recorded: &(u32, Option<H256>),
    until: Option<u32>,
    mut earlier: Option<Declaring>,
    blob: impl FnOnce() -> Result<Option<B>, StoreError>,
) -> Result<Option<Declaring>, StoreError> {
    let selected = boundaries(write, store, recorded, until, blob)?;
    for (at, declaring) in selected {
        history.select(at, &mut earlier, declaring)?;
    }
    Ok(earlier)
}

/// Brings the declaration history to the code that `write` records at `block`: the runtimes
/// selected from that state are decided against the one before them, and the first runtime
/// after them against theirs, so one rule serves a code recorded at the head and one recorded
/// below another. The metadata `runtimes/2` lacks for the code is derived from `blob`.
pub(crate) fn admit<B: AsRef<[u8]>>(
    write: &WriteTransaction,
    store: &Store,
    block: u32,
    blob: impl FnOnce() -> Result<Option<B>, StoreError>,
) -> Result<(), StoreError> {
    let codes = write.open_table(history::IDENTITIES)?;
    let Some(identity) = history::recorded::<CodeHash>(&codes, block)? else {
        return Err(StoreError::MissingRecord);
    };
    let next = match block.checked_add(1) {
        Some(above) => codes.range(above..)?.next().transpose()?.map(|(number, _)| number.value()),
        None => None,
    };
    drop(codes);
    let runtimes = store.runtimes();
    let mut table = write.open_table(DECLARATIONS)?;
    let mut history = History::load(&table)?;
    // reason: the code after this one keeps what it is; only what its first runtime is decided
    // against changes.
    let resumed =
        next.and_then(|later| in_force(&history.selected, later).map(|code| (later, *code)));
    let after = next.and_then(|later| history.first_known(later));
    let before = block.checked_sub(1).and_then(|at| history.last_known(at));
    let earlier = runtime(write, runtimes, before.and_then(|at| history.code_at(at)).as_ref())?;
    history.clear(block, after);
    history.selected.retain(|at, _| *at < block || next.is_some_and(|later| *at >= later));
    if let Some((later, code)) = resumed {
        let _ = history.selected.insert(later, code);
    }
    let last = extend(&mut history, write, store, &(block, identity), next, earlier, blob)?;
    if let Some(resuming) = after
        && let Some(following) = runtime(write, runtimes, history.code_at(resuming).as_ref())?
    {
        history.decide(resuming, last.as_ref(), &following)?;
    }
    history.write(&mut table)
}

/// Derives the whole declaration history from the codes `write` records, as [`admit`] decides
/// each: for a store that held none, and for one that forgot a code, where no row may name it.
/// A code whose facts `runtimes/2` lacks is read from the state that holds it.
pub(crate) fn fold(write: &WriteTransaction, store: &Store) -> Result<(), StoreError> {
    let mut codes = Vec::new();
    for row in write.open_table(history::IDENTITIES)?.iter()? {
        let (block, identity) = row?;
        codes.push((block.value(), identity.value().map(H256::from)));
    }
    let mut history = History::default();
    let mut earlier = None;
    let mut later = codes.iter().skip(1);
    for recorded in &codes {
        let until = later.next().map(|(block, _)| *block);
        earlier = extend(&mut history, write, store, recorded, until, earlier, || {
            let code = recorded.1.map(|hash| history::runtime(store, &hash.0, None)).transpose()?;
            Ok(code.map(|code| Vec::from(code.blob())))
        })?;
    }
    history.write(&mut write.open_table(DECLARATIONS)?)
}

/// Every name of `kind` in `table` that a runtime selected at or below state `through`
/// declares, each pallet with its members.
pub(crate) fn names(
    table: &impl redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
    kind: Kind,
    through: u32,
) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
    let mut names = BTreeMap::<String, BTreeSet<String>>::new();
    let (first, end) = (kind.tag(), kind.tag().saturating_add(1));
    for row in table.range(((first, ""), ("", 0))..((end, ""), ("", 0)))? {
        let (key, _) = row?;
        let ((_, pallet), (member, block)) = key.value();
        if !pallet.is_empty() && block <= through {
            let _ = names.entry(String::from(pallet)).or_default().insert(String::from(member));
        }
    }
    Ok(names)
}

/// The rows of `pallet`.`member` in `table`, ascending by the state each holds from, with the
/// states whose runtime has no metadata as [`Held::Untyped`]; the states before the first row
/// have none.
pub(crate) fn read(
    table: &impl redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
    kind: Kind,
    pallet: &str,
    member: &str,
) -> Result<Vec<(u32, Held)>, StoreError> {
    let mut names = BTreeMap::new();
    let mut known = BTreeMap::new();
    let name = (kind.tag(), pallet);
    for row in table.range((name, (member, 0))..=(name, (member, u32::MAX)))? {
        let (key, value) = row?;
        let _ = names.insert(key.value().1.1, shukuzo_core::scale::decode_all(value.value())?);
    }
    for row in selections(table)? {
        let (at, held) = row?;
        let _ = known.insert(at, matches!(held, Held::Typed { declared: _, retained: _ }));
    }
    let changes: BTreeSet<u32> = names.keys().chain(known.keys()).copied().collect();
    let mut rows: Vec<(u32, Held)> = Vec::new();
    for at in changes {
        let held = if in_force(&known, at).copied().unwrap_or(false) {
            in_force(&names, at).cloned().unwrap_or(Held::UNDECLARED)
        } else {
            Held::Untyped(None)
        };
        if rows.last().map(|(_, last)| last).unwrap_or(&Held::Untyped(None)) != &held {
            rows.push((at, held));
        }
    }
    Ok(rows)
}

type SelectionRow<'row> = Result<
    (
        redb::AccessGuard<'row, ((u8, &'static str), (&'static str, u32))>,
        redb::AccessGuard<'row, &'static [u8]>,
    ),
    redb::StorageError,
>;

fn selection(row: SelectionRow<'_>) -> Result<(u32, Held), StoreError> {
    let (key, value) = row?;
    Ok((key.value().1.1, shukuzo_core::scale::decode_all(value.value())?))
}

/// The empty storage name records the execution choice, including codes without metadata.
pub(crate) fn selections<
    R: redb::ReadableTable<((u8, &'static str), (&'static str, u32)), &'static [u8]>,
>(
    table: &R,
) -> Result<impl Iterator<Item = Result<(u32, Held), StoreError>>, StoreError> {
    let runtime = (Kind::Storage.tag(), "");
    Ok(table.range((runtime, ("", 0))..=(runtime, ("", u32::MAX)))?.map(selection))
}
