pub(crate) mod boundary;
pub(crate) mod closing;
pub(crate) mod domain;
mod encoding;
pub use encoding::LookupEncoding;
pub(crate) mod extract;
pub(crate) mod fill;
pub(crate) mod fold;
pub(crate) mod identity;
pub(crate) mod membership;
pub(crate) mod prepare;
pub(crate) mod snapshot;
pub(crate) mod stream;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::alignment::AlignmentError;

use crate::code::declared::Resolved;
use crate::code::declared::reader::Point;
use crate::file::raw::Presence;
pub(crate) use crate::import::index::snapshot::{Rows, RunBuilder, Runs, Scratch};
use crate::{StoreError, availability, file, import};

/// Bytes of a SCALE `Compact<u32>` at its widest.
const COMPACT_LEN: usize = 5;

/// Bytes of a keyed event's key suffix: its pallet index, its variant index and its position.
const EVENT_SUFFIX_BYTES: usize = 2 + COMPACT_LEN;

/// Pallet indices a byte names.
const PALLET_COUNT: usize = 256;

/// One index's resolved declaration, compiled value domain, and posting sources for a runtime run.
#[derive(Clone)]
pub(crate) struct IndexRun {
    pub(crate) index: Resolved,
    pub(crate) domain: Result<Arc<domain::TypeDomain>, Arc<AlignmentError>>,
    pub(crate) sources: BTreeMap<Entry, Source>,
}

impl IndexRun {
    pub(crate) fn domain(&self) -> Result<&Arc<domain::TypeDomain>, StoreError> {
        self.domain.as_ref().map_err(|error| StoreError::InvalidIndexDomain(Arc::clone(error)))
    }
}

/// One source entry posting into an index run.
#[derive(Clone)]
pub(crate) enum Source {
    Keys { storage: Resolved, positions: Vec<(usize, usize)>, keys: Arc<[Program]> },
    Events { storage: Resolved },
}

/// The first history point, which every store holding history has.
pub(crate) fn first_point(metadata: &redb::ReadOnlyTable<u8, u32>) -> Result<u32, StoreError> {
    let Some(point) = crate::store::metadata_row(metadata, crate::store::FIRST)? else {
        return Err(StoreError::MissingHead);
    };
    Ok(point)
}

/// The state an index file's storage rows derive after, `parent` being its first block's parent
/// state, or the snapshot block. The index's membership at the first history point `history` is
/// its snapshot there, so a changes file starting at that point derives storage presence changes
/// only after it, and its bodies from its first block.
pub(crate) fn derived_after(kind: &file::Storage, parent: u32, history: u32) -> u32 {
    match kind {
        file::Storage::Snapshot(_) => parent,
        file::Storage::Changes(_) => parent.max(history),
    }
}

/// Derives an index's snapshot at a block from its declarations alone: a closing from the state it
/// applied, a fill from the state pruning kept with the block.
pub(crate) type Full<'full> = dyn Fn(&Entry, &[(RangeInclusive<u32>, Option<IndexRun>)], u32) -> Result<Runs, StoreError>
    + 'full;

fn snapshot_declarations<'schemas>(
    index: &Entry,
    schemas: &'schemas [(RangeInclusive<u32>, Option<IndexRun>)],
    point: u32,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<(Selection<'schemas>, Charge), StoreError> {
    let mut metadata = import::charge(budget, 0)?;
    let selection = declarations(
        &file::Storage::Snapshot(index.clone()),
        &(point..=point),
        schemas,
        &mut metadata,
    )?;
    Ok((selection, metadata))
}

pub(crate) fn snapshot_from_state<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    builder: RunBuilder,
    state: &B,
    index: &Entry,
    declarations: &[(RangeInclusive<u32>, Option<IndexRun>)],
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<Runs, StoreError> {
    import::require_active(active)?;
    let (Selection { runs, required: _ }, _metadata) =
        snapshot_declarations(index, declarations, builder.point(), budget)?;
    let declared = runs
        .first()
        .expect("a selection holds at least one declaration")
        .sources
        .ok_or(StoreError::UnsupportedMetadata)?;
    let domain = declared.domain()?;
    snapshot_keys(builder, declared, domain, budget, active, |prefix, append| {
        snapshot_state_keys(state, prefix, append)
    })
}

fn snapshot_state_keys<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    state: &B,
    prefix: &[u8],
    append: &mut dyn FnMut(&[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut args = sp_state_machine::IterArgs::default();
    args.prefix = Some(prefix);
    let Ok(keys) = state.keys(args) else { return Err(StoreError::ReadState) };
    for key in keys {
        let Ok(key) = key else { return Err(StoreError::ReadState) };
        let Some(_) = key.strip_prefix(prefix) else { return Err(StoreError::UnexpectedKey) };
        append(&key)?;
    }
    Ok(())
}

fn snapshot_keys<
    F: FnMut(&[u8], &mut dyn FnMut(&[u8]) -> Result<(), StoreError>) -> Result<(), StoreError>,
>(
    mut snapshot: RunBuilder,
    declared: &IndexRun,
    domain: &domain::TypeDomain,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
    mut scan: F,
) -> Result<Runs, StoreError> {
    let point = snapshot.point();
    for (entry, source) in &declared.sources {
        let Source::Keys { storage, positions, keys } = source else { continue };
        import::require_active(active)?;
        // reason: index storage sources are always main storage prefixes.
        let Entry::Main(Key::Prefix(prefix)) = entry else { unreachable!("index storage source") };
        scan(prefix.as_slice(), &mut |key| {
            let suffix = key.get(prefix.len()..).expect("a scanned key starts with its prefix");
            import::require_active(active)?;
            let mut scratch = import::charge(budget, 0)?;
            let projected = extract::storage_members(
                storage,
                keys,
                positions,
                entry,
                key,
                point,
                &mut scratch,
            )?;
            let mut members = BTreeSet::new();
            scratch.grow(availability::tree_bytes::<std::borrow::Cow<'_, [u8]>>(
                projected.len() * 2,
            )?)?;
            for member in projected {
                let bytes = domain
                    .encoded(member.declaration, member.bytes, &mut scratch)
                    .map_err(extract::alignment_error)?;
                let _ = members.insert(bytes);
            }
            for member in members {
                snapshot.push(indexed(
                    &(member.as_ref(), entry, suffix),
                    point,
                    Presence::Present,
                ))?;
            }
            Ok(())
        })?;
    }
    import::require_active(active)?;
    snapshot.finish()
}

/// One index changes file a closing derives.
pub(crate) struct Wanted<'index> {
    /// The index the file belongs to.
    index: &'index Entry,
    /// The kind of occurrence this physical region certifies.
    occurrence: identity::Occurrence,
    /// The index's declarations over the closing's blocks.
    declarations: &'index [(RangeInclusive<u32>, Option<IndexRun>)],
    /// The blocks the file covers.
    blocks: RangeInclusive<u32>,
    /// The prefixes a lookup keeps of the rows; a closing keeps them all.
    prefixes: Option<&'index [&'index [u8]]>,
}

impl<'index> Wanted<'index> {
    pub(crate) const fn new(
        index: &'index Entry,
        declarations: &'index [(RangeInclusive<u32>, Option<IndexRun>)],
        blocks: RangeInclusive<u32>,
        occurrence: identity::Occurrence,
    ) -> Self {
        Self { index, occurrence, declarations, blocks, prefixes: None }
    }

    pub(crate) const fn occurrence(&self) -> identity::Occurrence {
        self.occurrence
    }

    pub(crate) const fn prefixes(&self) -> Option<&'index [&'index [u8]]> {
        self.prefixes
    }

    pub(crate) fn within(&self, blocks: RangeInclusive<u32>) -> Self {
        Self {
            index: self.index,
            occurrence: self.occurrence,
            declarations: self.declarations,
            blocks,
            prefixes: self.prefixes,
        }
    }

    pub(crate) const fn index(&self) -> &'index Entry {
        self.index
    }

    pub(crate) const fn blocks(&self) -> &RangeInclusive<u32> {
        &self.blocks
    }

    /// The region of a lookup that keeps only the rows under `prefixes`.
    pub(crate) const fn under(mut self, prefixes: &'index [&'index [u8]]) -> Self {
        self.prefixes = Some(prefixes);
        self
    }
}

pub(crate) fn schemas(
    point: &mut Point<'_>,
    selected: Option<&BTreeSet<Entry>>,
    charge: &mut Charge,
) -> Result<BTreeMap<Entry, IndexRun>, StoreError> {
    let event = point.event_storage(charge)?;
    let mut scratch = charge.split(0);
    let wanted = match selected {
        Some(entries) => availability::entries(
            entries.iter().filter(|entry| matches!(entry, Entry::Index(_))),
            &mut scratch,
        )?,
        None => point.indices(&mut scratch)?,
    };
    let mut key_programs: BTreeMap<[u8; crate::code::HASH_BYTES], Arc<[Program]>> = BTreeMap::new();
    let mut indices = BTreeMap::new();
    for entry in wanted {
        let Entry::Index(path) = &entry else { continue };
        let Some(index) = point.index(path, charge)? else { continue };
        let domain = match domain::TypeDomain::new(&index, charge) {
            Ok(domain) => Ok(domain),
            Err(StoreError::InvalidIndexDomain(error)) => Err(error),
            Err(error) => return Err(error),
        };
        let mut sources = BTreeMap::new();
        for (name, raw_positions) in &index.domain().sources {
            let storage = point.storage(name, charge)?;
            let keys = match key_programs.get(&name.prefix) {
                Some(compiled) => Arc::clone(compiled),
                None => {
                    let compiled = compile_key_programs(&storage, charge)?;
                    scratch.grow(availability::tree_bytes::<(
                        [u8; crate::code::HASH_BYTES],
                        Arc<[Program]>,
                    )>(1)?)?;
                    let _ = key_programs.insert(name.prefix, Arc::clone(&compiled));
                    compiled
                }
            };
            let entry_decl = storage.storage();
            let mut positions = Vec::new();
            charge.reserve(&mut positions, raw_positions.len())?;
            for &raw in raw_positions {
                let part = usize::try_from(raw).ok().ok_or(StoreError::CountOverflow)?;
                let key_tree = entry_decl.root.keys.get(part).ok_or(StoreError::RecordMismatch)?;
                let site = storage.bind(key_tree, &entry_decl.definitions)?;
                let slot = domain::position(index.domain(), &site, &mut scratch)
                    .map_err(extract::alignment_error)?
                    .ok_or(StoreError::RecordMismatch)?;
                positions.push((part, slot));
            }
            let source_entry = Entry::Main(Key::Prefix(name.prefix));
            charge.grow(
                availability::tree_bytes::<(Entry, Source)>(1)?
                    + availability::entry_bytes(&source_entry)?,
            )?;
            let _ = sources.insert(source_entry, Source::Keys { storage, positions, keys });
        }
        if let Some((event_name, event_storage)) = &event {
            let event_entry = Entry::Main(Key::Prefix(event_name.prefix));
            if let btree_map::Entry::Vacant(slot) = sources.entry(event_entry) {
                charge.grow(
                    availability::tree_bytes::<(Entry, Source)>(1)?
                        + availability::entry_bytes(slot.key())?,
                )?;
                let _ = slot.insert(Source::Events { storage: event_storage.clone() });
            }
        }
        charge.grow(
            availability::tree_bytes::<(Entry, IndexRun)>(1)? + availability::entry_bytes(&entry)?,
        )?;
        let _ = indices.insert(entry, IndexRun { index, domain, sources });
    }
    Ok(indices)
}

fn compile_key_programs(
    storage: &Resolved,
    charge: &mut Charge,
) -> Result<Arc<[Program]>, StoreError> {
    let entry_decl = storage.storage();
    let mut programs = Vec::new();
    charge.reserve(&mut programs, entry_decl.root.keys.len())?;
    for key_tree in &entry_decl.root.keys {
        let site = storage.bind(key_tree, &entry_decl.definitions)?;
        programs.push(Program::skip_declared(site, charge).map_err(extract::alignment_error)?);
    }
    Ok(Arc::from(programs))
}

/// The declaration runs over one file's blocks and the entries they declare.
struct Selection<'schemas> {
    runs: Vec<Declaration<'schemas>>,
    required: BTreeSet<Entry>,
}

fn declarations<'schemas>(
    kind: &file::Storage,
    range: &RangeInclusive<u32>,
    schemas: &'schemas [(RangeInclusive<u32>, Option<IndexRun>)],
    admit: &mut Charge,
) -> Result<Selection<'schemas>, StoreError> {
    if !matches!(
        kind,
        file::Storage::Snapshot(Entry::Index(_)) | file::Storage::Changes(Entry::Index(_))
    ) {
        return Err(StoreError::InvalidTag);
    }
    let point = if matches!(kind, file::Storage::Snapshot(_)) {
        *range.start()
    } else {
        let Some(point) = range.start().checked_sub(1) else {
            return Err(StoreError::MalformedPage);
        };
        point
    };
    let points = range.clone();
    let from = schemas.partition_point(|(run, _)| *run.end() < point);
    let to = schemas.partition_point(|(run, _)| run.start() <= points.end());
    let selected = schemas.get(from..to).ok_or(StoreError::MissingMetadata { block: point })?;
    let mut runs = Vec::new();
    admit.reserve(&mut runs, selected.len())?;
    for (run, schema) in selected {
        let start = (*run.start()).max(point);
        let end = (*run.end()).min(*points.end());
        runs.push(Declaration { blocks: start..=end, sources: schema.as_ref() });
    }
    let mut end: Option<u32> = None;
    let mut required = BTreeSet::new();
    for Declaration { blocks: source, sources: declaration } in &runs {
        #[expect(
            clippy::disallowed_methods,
            reason = "the first schema run starts at the point; every other starts after the previous run's end"
        )]
        let next = end.map_or(Some(point), |end| end.checked_add(1));
        if next.as_ref() != Some(source.start()) {
            return Err(StoreError::MissingMetadata { block: point });
        }
        end = Some(*source.end());
        if source.end() >= points.start() && declaration.is_none() {
            return Err(StoreError::UnknownIndex { block: (*source.start()).max(*points.start()) });
        }
        for (declared, _) in declaration
            .iter()
            .flat_map(|run| run.sources.iter())
            .filter(|(_, item)| matches!(item, Source::Keys { storage: _, positions: _, keys: _ }))
        {
            if !required.contains(declared) {
                admit.grow(declared.encoded_size() + availability::tree_bytes::<Entry>(2)?)?;
                let _ = required.insert(declared.clone());
            }
        }
    }
    if end != Some(*points.end()) {
        return Err(StoreError::MissingMetadata { block: point });
    }
    runs.dedup_by(merge);
    Ok(Selection { runs, required })
}

/// A block range and the sources declared over it.
pub(crate) struct Declaration<'sources> {
    blocks: RangeInclusive<u32>,
    sources: Option<&'sources IndexRun>,
}

const _: () = assert!(
    size_of::<Declaration<'_>>() == 24,
    "a declaration run holds a block range and an optional index run reference",
);

/// Joins `next` into `previous` when both declare one membership, ending where `next` ends.
fn merge(next: &mut Declaration<'_>, previous: &mut Declaration<'_>) -> bool {
    if !same(previous.sources, next.sources) {
        return false;
    }
    previous.blocks = *previous.blocks.start()..=*next.blocks.end();
    true
}

/// What one key's membership fold in one plan reads and where it emits its rows.
struct KeyFold<'fold, 'sources> {
    /// The plan's declarations in block order.
    schemas: &'fold [Declaration<'sources>],
    /// The plan's changed blocks.
    points: &'fold RangeInclusive<u32>,
    /// The storage entry of the key.
    entry: &'fold Entry,
    /// The full storage key.
    key: &'fold [u8],
    /// Receives the encoded membership rows.
    output: &'fold mut Vec<file::Row>,
    /// Admits the bytes the rows and the workspace grow by.
    admit: &'fold mut Charge,
    /// The representative domains of the declaration runs and their boundary comparisons.
    domains: &'fold membership::Domains,
}

/// One key's membership fold in one plan: its presence after the folded blocks, the latest
/// block's write, and the plan's current declaration.
struct Folded {
    present: bool,
    written: Option<(u32, bool)>,
    selected: usize,
}

impl Folded {
    pub(crate) fn new(presence: Presence) -> Self {
        Self { present: matches!(presence, Presence::Present), written: None, selected: 0 }
    }

    /// Folds the key's write of `block`, which leaves it as `presence` says; a write of a later
    /// block emits every earlier transition. Writes up to `point` set the parent presence.
    fn write(
        &mut self,
        block: u32,
        presence: Presence,
        point: u32,
        fold: &mut KeyFold<'_, '_>,
    ) -> Result<(), StoreError> {
        let present = matches!(presence, Presence::Present);
        if block <= point {
            self.present = present;
            return Ok(());
        }
        if !fold.points.contains(&block) {
            return Ok(());
        }
        if let Some((written, _)) = self.written
            && written != block
        {
            self.written(fold)?;
        }
        self.written = Some((block, present));
        Ok(())
    }

    /// Ends the key, emitting its remaining transitions.
    fn end(&mut self, fold: &mut KeyFold<'_, '_>) -> Result<(), StoreError> {
        self.written(fold)?;
        self.boundaries(None, fold)
    }

    /// Emits the boundaries before the latest written block, then that block's transition.
    fn written(&mut self, fold: &mut KeyFold<'_, '_>) -> Result<(), StoreError> {
        let Some((block, present)) = self.written.take() else { return Ok(()) };
        self.boundaries(Some(block), fold)?;
        self.event(block, Some(present), fold)
    }

    /// Emits each declaration boundary of the fold's points before `before`.
    fn boundaries(
        &mut self,
        before: Option<u32>,
        fold: &mut KeyFold<'_, '_>,
    ) -> Result<(), StoreError> {
        // Bound: each pass advances `self.selected` by at least one run until `fold.schemas` ends.
        while let Some(start) = fold
            .schemas
            .get(self.selected + 1)
            .map(|row| *row.blocks.start())
            .filter(|block| fold.points.contains(block))
            && before.is_none_or(|before| start < before)
        {
            self.event(start, None, fold)?;
        }
        Ok(())
    }

    /// Selects the first declaration run that reaches `block`.
    fn select(&mut self, schemas: &[Declaration<'_>], block: u32) {
        // Bound: each pass increments `self.selected` until a run in `schemas` covers `block`.
        loop {
            let run = schemas.get(self.selected).expect("a declaration covers every folded block");
            if *run.blocks.end() >= block {
                break;
            }
            self.selected += 1;
        }
    }

    /// Emits the membership transition of one block's write or declaration boundary.
    fn event(
        &mut self,
        block: u32,
        write: Option<bool>,
        fold: &mut KeyFold<'_, '_>,
    ) -> Result<(), StoreError> {
        let KeyFold { schemas, entry: source, key, admit, points: _, output, domains } = fold;
        let entry = *source;
        // reason: the caller derives membership only from main storage entries.
        let Entry::Main(prefix) = entry else {
            unreachable!("a membership source is main storage")
        };
        if key.strip_prefix(prefix.bytes()).is_none() {
            return Err(StoreError::UnexpectedKey);
        }
        let before = self.present;
        if let Some(present) = write {
            self.present = present;
        }
        let previous = self.selected;
        self.select(schemas, block);
        let unchanged = before == self.present && previous == self.selected;
        // A key present before and after under one declaration keeps its members.
        if unchanged && before {
            return Ok(());
        }
        let before_declared = declared_at(schemas, previous, entry);
        let after_declared = declared_at(schemas, self.selected, entry);
        let before = if before { Presence::Present } else { Presence::Absent };
        let after = if self.present { Presence::Present } else { Presence::Absent };
        let boundary =
            if previous != self.selected { domains.boundary(self.selected) } else { None };
        let transition = membership::Transition {
            entry,
            key,
            block,
            before: domains.state(previous, before_declared, before),
            after: domains.state(self.selected, after_declared, after),
            boundary,
            written: write.is_some(),
        };
        transition.rows(admit, output)
    }
}

/// The key source declaration of `entry` in run `at`, if the run declares one.
fn declared_at<'sources>(
    schemas: &[Declaration<'sources>],
    at: usize,
    entry: &Entry,
) -> Option<&'sources Source> {
    let run = schemas.get(at).expect("a folded declaration index is in range");
    run.sources
        .and_then(|run| run.sources.get(entry))
        .filter(|source| matches!(source, Source::Keys { storage: _, positions: _, keys: _ }))
}

/// The index row of `term` at `block`, encoded once into the buffer that becomes the row.
pub(crate) fn indexed<Term: Encode>(term: &Term, block: u32, presence: Presence) -> file::Row {
    let mut key = Vec::with_capacity(term.encoded_size() + file::raw::PRESENCE_BYTES);
    term.encode_to(&mut key);
    file::raw::presence(key, block, presence)
}

pub(crate) fn ranges(
    schemas: &[(RangeInclusive<u32>, Option<IndexRun>)],
) -> Vec<RangeInclusive<u32>> {
    let mut ranges: Vec<RangeInclusive<u32>> = Vec::new();
    for (range, schema) in schemas {
        if schema.is_none() {
            continue;
        }
        if let Some(previous) = ranges.last_mut()
            && previous.end().checked_add(1).as_ref() == Some(range.start())
        {
            *previous = *previous.start()..=*range.end();
        } else {
            ranges.push(range.clone());
        }
    }
    ranges
}

/// The signed account of one stored extrinsic and where the extrinsic lies.
#[derive(Clone, Copy)]
pub(crate) struct Signed<'body> {
    /// The encoded account.
    pub account: &'body [u8],
    /// The block that holds it.
    pub block: u32,
    /// Its position in the block's body.
    pub position: u32,
}

/// The event entry of each declaration over `blocks`, with its storage and index run.
type Events<'declarations> = Vec<Event<'declarations>>;

/// One declaration's event entry and its storage over its blocks.
struct Event<'declarations> {
    blocks: RangeInclusive<u32>,
    entry: &'declarations Entry,
    storage: &'declarations Resolved,
    run: &'declarations IndexRun,
}

fn events<'declarations>(
    declarations: &'declarations [(RangeInclusive<u32>, Option<IndexRun>)],
    blocks: &RangeInclusive<u32>,
    admit: &mut Charge,
) -> Result<Events<'declarations>, StoreError> {
    let mut events = Vec::new();
    let from = declarations.partition_point(|(range, _)| range.end() < blocks.start());
    let to = declarations.partition_point(|(range, _)| range.start() <= blocks.end());
    let selected =
        declarations.get(from..to).ok_or(StoreError::MissingMetadata { block: *blocks.start() })?;
    for (range, run) in selected {
        let range = (*range.start()).max(*blocks.start())..=(*range.end()).min(*blocks.end());
        let Some(run) = run.as_ref() else { continue };
        let Some((entry, Source::Events { storage })) =
            run.sources.iter().find(|(_, source)| matches!(source, Source::Events { storage: _ }))
        else {
            continue;
        };
        admit.grow(3 * size_of::<Event<'_>>())?;
        events.push(Event { blocks: range, entry, storage, run });
    }
    Ok(events)
}

/// The key suffix of a keyed event, its pallet index, variant index and event position, with
/// the bytes it uses; `None` for an event no index keys.
fn event_suffix(
    event: &[u8],
    keyed: &[bool; PALLET_COUNT],
    position: u32,
) -> Option<([u8; EVENT_SUFFIX_BYTES], usize)> {
    let &[pallet, variant] = event.first_chunk()?;
    if keyed.get(usize::from(pallet)) != Some(&true) {
        return None;
    }
    let mut suffix = [0_u8; EVENT_SUFFIX_BYTES];
    let mut cursor = suffix.as_mut_slice();
    (pallet, variant, Compact(position)).encode_to(&mut cursor);
    let used = EVENT_SUFFIX_BYTES - cursor.len();
    Some((suffix, used))
}

/// Whether two declarations derive one membership from the same keys. The event entry contributes
/// no membership, so a change of its type alone keeps it.
fn same(left: Option<&IndexRun>, right: Option<&IndexRun>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            if left.index != right.index {
                return false;
            }
            let mut left = left.sources.iter().filter(|(_, source)| {
                matches!(source, Source::Keys { storage: _, positions: _, keys: _ })
            });
            let mut right = right.sources.iter().filter(|(_, source)| {
                matches!(source, Source::Keys { storage: _, positions: _, keys: _ })
            });
            // Bound: each pass consumes one entry from both finite source iterators until either ends.
            loop {
                match (left.next(), right.next()) {
                    (
                        Some((
                            left_entry,
                            Source::Keys {
                                storage: left_storage,
                                positions: left_positions,
                                keys: _,
                            },
                        )),
                        Some((
                            right_entry,
                            Source::Keys {
                                storage: right_storage,
                                positions: right_positions,
                                keys: _,
                            },
                        )),
                    ) if left_entry == right_entry
                        && left_positions == right_positions
                        && same_keys(left_storage, right_storage) => {}
                    (None, None) => return true,
                    _ => return false,
                }
            }
        }
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

fn same_keys(left: &Resolved, right: &Resolved) -> bool {
    let left_decl = left.storage();
    let right_decl = right.storage();
    let same_root = left_decl.root.hashers == right_decl.root.hashers
        && left_decl.root.keys == right_decl.root.keys;
    same_root && left_decl.definitions == right_decl.definitions && left.outer == right.outer
}

#[cfg(test)]
pub(crate) mod tests;
