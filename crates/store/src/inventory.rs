//! Each main entry's merkle values and each child trie's root over the blocks of the files that
//! hold them: Merkle files for main entries, `ChildRoots` snapshot and changes files for child
//! tries. Nothing here is stored; every fact derives from the rows of its source file.

use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::collections::BTreeMap;

use shukuzo_core::merkle::{self, Entry, Key, StorageBytes};
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

use crate::StoreError;
use crate::file::{self, Chain, Kind, Storage};
use crate::store::Published;

pub(crate) type Content = Option<StorageBytes<Vec<u8>>>;
type Transitions = Vec<(u32, Content)>;

#[derive(Debug, PartialEq)]
enum Known {
    Absent,
    Present { hashed: bool, bytes: Vec<u8> },
}

impl Known {
    fn value(self) -> Content {
        match self {
            Self::Absent => None,
            Self::Present { hashed, bytes } => Some(StorageBytes { hashed, bytes }),
        }
    }
}

/// One entry's value at its source's first block, and its changes after it. None/Some
/// transitions are absence and reappearance.
#[derive(Debug, PartialEq)]
struct Fact {
    /// `None` where the source does not hold its first block, as a changes-only source does not.
    first: Option<Known>,
    changes: Transitions,
}

/// Whether complete native commitments cover every incoming transition in `blocks`
/// without a write to this main-trie key. A source's first row is its base state.
pub(crate) fn unwritten(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
) -> Result<bool, StoreError> {
    let Entry::Main(key) = entry else { return Ok(false) };
    let merkle = Kind::Chain(Chain::Merkle);
    let (mut next, end) = (*blocks.start(), *blocks.end());
    for ((kind, _), record) in catalogue.overlapping(&merkle, &blocks) {
        let domain = file::domain(kind, &record.record().range);
        if domain.first == domain.last || domain.last < next {
            continue;
        }
        if domain.first >= next {
            return Ok(false);
        }
        let through = end.min(domain.last);
        let pin = record.held(chain, kind);
        let mut rows = file::raw::paged::rows::KeyRows::new(pin.sized()?, next..=through, None);
        rows.seek_versions(Vec::from(key.bytes()));
        if rows.version()?.is_some() {
            return Ok(false);
        }
        if through == end {
            return Ok(true);
        }
        next = through + 1;
    }
    Ok(false)
}

/// The first and last block of an inventory source's facts, and whether its first block holds
/// every entry it names.
pub(crate) fn source(kind: &Kind, range: &file::Range) -> Option<(u32, u32, bool)> {
    match kind {
        Kind::Chain(Chain::Merkle) => {
            let file::Domain { first, last } = file::domain(kind, range);
            Some((first, last, true))
        }
        Kind::Storage(Storage::Snapshot(Entry::Main(Key::ChildRoots))) => {
            let blocks = range.blocks();
            Some((*blocks.start(), *blocks.end(), true))
        }
        Kind::Storage(Storage::Changes(Entry::Main(Key::ChildRoots))) => {
            let blocks = range.blocks();
            Some((blocks.start().saturating_sub(1), *blocks.end(), false))
        }
        Kind::Storage(_) | Kind::Chain(Chain::Block) => None,
    }
}

/// Whether a source's first block holds every entry it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coverage {
    /// The first block holds every entry.
    Complete,
    /// The first block may lack an entry the source names.
    Partial,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Read {
    Constant,
    Absent,
    Regained,
}

/// The source `pin`'s fact for one `key` through `last`, read from that key's versions only:
/// the value at the source's first block `first` where `coverage` is complete, normalized from
/// its neighbours' keys in the first block when comparing values, and its changes after
/// it. `None` when `cancelled`.
fn entry_fact(
    pin: &crate::pin::Pin<'_>,
    first: u32,
    last: u32,
    coverage: Coverage,
    key: &[u8],
    cancelled: &dyn Fn() -> bool,
    read: Read,
) -> Result<Option<Fact>, StoreError> {
    let main = matches!(pin.kind(), Kind::Chain(Chain::Merkle));
    let domain = file::domain(pin.kind(), pin.declared_range());
    let (region, opening) = pin.region()?;
    let workspace = pin.region_bytes(&region)?;
    let mut changes = if domain.first <= last {
        let pages = pin.opened(&region, opening, workspace)?;
        let versions = match read {
            Read::Absent => Some(read_membership(pages, key, last)?),
            Read::Constant | Read::Regained => {
                let mut rows =
                    file::raw::paged::rows::KeyRows::new(pages, domain.first..=last, None);
                rows.seek_versions(Vec::from(key));
                read_versions(&mut rows, cancelled)?
            }
        };
        let Some(versions) = versions else { return Ok(None) };
        versions
    } else {
        Vec::new()
    };
    if coverage == Coverage::Partial {
        return Ok(Some(Fact { first: None, changes }));
    }
    if changes.first().is_none_or(|(block, _)| *block != first) {
        return Ok(Some(Fact { first: Some(Known::Absent), changes }));
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the check above returned unless changes has a first element"
    )]
    let (_, first_value) = changes.remove(0);
    let Some(StorageBytes { hashed, bytes: mut value }) = first_value else {
        return Err(StoreError::MalformedPage);
    };
    if read != Read::Absent && main && matches!(Entry::of(key), Key::Prefix(_) | Key::ChildRoots) {
        let Some(normalized) = normalized_first(pin, workspace, first, key, &value, cancelled)?
        else {
            return Ok(None);
        };
        value = normalized;
    }
    Ok(Some(Fact { first: Some(Known::Present { hashed, bytes: value }), changes }))
}

fn read_membership(
    mut pages: file::raw::Pages<'_>,
    key: &[u8],
    last: u32,
) -> Result<Transitions, StoreError> {
    let mut changes = Vec::new();
    let mut decoding = file::raw::paged::Decoding::default();
    let Some(mut run) = pages.run_of(&mut decoding, key)? else { return Ok(changes) };
    let mut previous = None;
    for version in 0..run.versions()? {
        let (block, deleted) = run.block(version);
        if block > last {
            break;
        }
        let present = !deleted;
        if previous != Some(present) {
            let value = if present { Some(StorageBytes::inline(Vec::new())) } else { None };
            changes.push((block, value));
            previous = Some(present);
        }
    }
    Ok(changes)
}

fn read_versions(
    rows: &mut file::raw::paged::rows::KeyRows<'_>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<Transitions>, StoreError> {
    let mut changes = Vec::new();
    loop {
        if cancelled() {
            return Ok(None);
        }
        let Some(required) = rows.required()? else { break };
        for row in rows.read(required)?.into_iter().flatten() {
            let value = file::storage(row.payload())?;
            changes.push((row.block, value.map(StorageBytes::into_owned)));
        }
    }
    Ok(Some(changes))
}

/// `value` of the main entry `key` at its source's `first` block, normalized from the neighbours
/// of `key` in that block. `None` when `cancelled`.
fn normalized_first(
    pin: &crate::pin::Pin<'_>,
    workspace: usize,
    first: u32,
    key: &[u8],
    value: &[u8],
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<Vec<u8>>, StoreError> {
    let Some(depth) = base_depth(pin, workspace, first, key, &mut unreserved, cancelled)? else {
        return Ok(None);
    };
    let closest = merkle::closest_descendant(key, depth, key.len() * 2, value)?;
    Ok(Some(closest.0.into_boxed_slice().into_vec()))
}

/// The depth of a native boundary node, using the keys present at its source's first block.
pub(crate) fn base_depth(
    pin: &crate::pin::Pin<'_>,
    workspace: usize,
    first: u32,
    key: &[u8],
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<usize>, StoreError> {
    let mut keys = pin.scan_keys(workspace, first..=first, None)?;
    let ControlFlow::Continue(before) = preceding(&mut keys, key, reserve, cancelled)? else {
        return Ok(None);
    };
    if cancelled() {
        return Ok(None);
    }
    reserve(key.len())?;
    keys.seek_key(Bound::Excluded(Vec::from(key)));
    let after = keys.key_in(&Bound::Unbounded, reserve, &|| false)?;
    let neighbours = [before.as_deref(), Some(key), after.as_deref()];
    reserve(4 * size_of::<usize>())?;
    let depths = merkle::descendant_depths(neighbours.into_iter().flatten());
    Ok(depths.get(usize::from(before.is_some())).copied())
}

/// Finds a smaller key with the longest shared nibble prefix at the source's base block.
fn preceding(
    keys: &mut file::raw::paged::rows::KeyRows<'_>,
    key: &[u8],
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    cancelled: &dyn Fn() -> bool,
) -> Result<ControlFlow<(), Option<Vec<u8>>>, StoreError> {
    let mut before = None;
    let mut possible = 0..key.len() * 2;
    while possible.start < possible.end {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        let middle = possible.start.midpoint(possible.end);
        let prefix = key.get(..middle.div_ceil(2)).expect("the prefix cannot exceed the key");
        reserve(prefix.len())?;
        let mut from = Vec::from(prefix);
        if !middle.is_multiple_of(2) {
            let last = from.last_mut().expect("an odd prefix holds at least one byte");
            *last &= 0xF0;
        }
        keys.seek_key(Bound::Included(from));
        let found = keys.key_in(&Bound::Unbounded, reserve, &|| false)?;
        if let Some(found) = found.filter(|found| found.as_slice() < key) {
            // The lexicographic interval from this lower prefix through the key shares the prefix.
            before = Some(found);
            possible.start = middle + 1;
        } else {
            possible.end = middle;
        }
    }
    Ok(ControlFlow::Continue(before))
}

/// A reservation that charges nothing, for a read whose workspace the caller already holds.
#[expect(
    clippy::unnecessary_wraps,
    reason = "it stands where a reservation that can refuse is passed, and the type is that callable's"
)]
fn unreserved(_: usize) -> Result<(), StoreError> {
    Ok(())
}

/// Constant value transitions proved by this entry's rows in its inventory sources only.
/// Unequal or unknown incoming values remain uncovered; snapshots alone prove no incoming
/// transition. These are candidate-completeness ranges, never complete raw-write history.
/// Streams one source's rows of the entry at a time in source order. Constant intervals are
/// released once no later source can precede them; expired known states are discarded.
/// Exact for every block of `blocks`; a range can start below them.
pub(crate) fn entry_constant<'inputs>(
    chain: &sp_core::H256,
    published: &'inputs Published,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    cancelled: &'inputs dyn Fn() -> bool,
) -> impl Iterator<Item = Result<ControlFlow<(), RangeInclusive<u32>>, StoreError>> {
    entry_constant_counting(chain, published, entry, blocks, cancelled, || {})
}

/// As [`entry_constant`], and calls `examined` for each catalogue row it takes up as a source.
fn entry_constant_counting<'inputs>(
    chain: &sp_core::H256,
    published: &'inputs Published,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    cancelled: &'inputs dyn Fn() -> bool,
    examined: impl Fn() + Copy,
) -> impl Iterator<Item = Result<ControlFlow<(), RangeInclusive<u32>>, StoreError>> {
    entry_ranges(chain, &published.catalogue, entry, blocks, cancelled, examined, Read::Constant)
}

/// Known empty ranges of one entry, established by exact Merkle and child-root key seeks.
pub(crate) fn absent_ranges(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
) -> impl Iterator<Item = Result<ControlFlow<(), RangeInclusive<u32>>, StoreError>> {
    entry_ranges(chain, catalogue, entry, blocks, &|| false, || {}, Read::Absent)
}

/// Gaps between authenticated states whose selected entry has the same value at both
/// endpoints. The caller needs a materialized earlier endpoint and no intervening file writes.
/// Every gap ending in `blocks` is reported.
pub(crate) fn regained(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
) -> impl Iterator<Item = Result<ControlFlow<(), RangeInclusive<u32>>, StoreError>> {
    entry_ranges(chain, catalogue, entry, blocks, &|| false, || {}, Read::Regained)
}

/// One entry's ranges of `read`, exact for every block of `blocks`. The sources read start at
/// the block before them: a Constant there compares with its predecessor. A Merkle source is
/// complete, so the walk lowers only across a Merkle gap, to the known value Regained compares.
/// A child's partial changes carry the value known from the latest `ChildRoots` snapshot before
/// them; changes merge only between consecutive snapshots and a gap holds none, so the walk
/// starts at that snapshot.
fn entry_ranges<'inputs>(
    chain: &sp_core::H256,
    catalogue: &'inputs crate::store::Catalogue,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    cancelled: &'inputs dyn Fn() -> bool,
    examined: impl Fn() + Copy,
    read: Read,
) -> impl Iterator<Item = Result<ControlFlow<(), RangeInclusive<u32>>, StoreError>> {
    let end = *blocks.end();
    let from = blocks.start().saturating_sub(1);
    let roots = Entry::Main(Key::ChildRoots);
    let low = match entry {
        Entry::Main(_) => {
            catalogue.last_block(&Kind::Chain(Chain::Merkle), from).unwrap_or(from).min(from)
        }
        Entry::Child(_) => crate::state::kept::latest(catalogue, &roots, from)
            .map(|snapshot| snapshot.key.1)
            .unwrap_or(0),
        Entry::Extrinsics | Entry::Index(_) => from,
    };
    let key = match entry {
        Entry::Main(key) => Vec::from(key.bytes()),
        Entry::Child(key) => [DEFAULT_CHILD_STORAGE_KEY_PREFIX, key.as_ref()].concat(),
        Entry::Extrinsics | Entry::Index(_) => Vec::new(),
    };
    let kinds = match entry {
        Entry::Main(_) => [Some(Kind::Chain(Chain::Merkle)), None],
        Entry::Child(_) => [
            Some(Kind::Storage(Storage::Snapshot(roots.clone()))),
            Some(Kind::Storage(Storage::Changes(roots))),
        ],
        Entry::Extrinsics | Entry::Index(_) => [None, None],
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "the count must follow each row as the lazy head stream pulls it, and a loop would collect the rows"
    )]
    let heads = kinds.map(|kind| {
        kind.map(|kind| {
            catalogue
                .overlapping(&kind, &(low..=end))
                .inspect(move |_| examined())
                .map_while(move |(row_key, record)| source_head(end, row_key, record))
                .fuse()
                .peekable()
        })
    });
    let mut constants = Constants {
        chain: *chain,
        key,
        read,
        cancelled,
        heads,
        known: BTreeMap::new(),
        ranges: BTreeMap::new(),
    };
    let mut done = false;
    core::iter::from_fn(move || {
        if done {
            return None;
        }
        match constants.step() {
            Ok(Some(next)) => {
                if next.is_break() {
                    done = true;
                }
                Some(Ok(next))
            }
            Ok(None) => {
                done = true;
                None
            }
            Err(error) => {
                done = true;
                Some(Err(error))
            }
        }
    })
}

/// The head of the source of the file at `key`, with its last block cut at `end`, or `None` when
/// the source starts after `end` or is no inventory source.
fn source_head<'inputs>(
    end: u32,
    key: &'inputs (Kind, u32),
    record: &'inputs crate::pin::Kept,
) -> Option<(Head, (&'inputs Kind, &'inputs crate::pin::Kept))> {
    let (kind, from) = key;
    let (first, last, complete) = source(kind, &record.record().range)?;
    if first <= end {
        let head = Head { first, incomplete: !complete, last: last.min(end), from: *from };
        Some((head, (kind, record)))
    } else {
        None
    }
}

/// A source's order: its first block, whether it is incomplete, its last block and its file's
/// first block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Head {
    first: u32,
    incomplete: bool,
    last: u32,
    from: u32,
}

/// The streaming state of [`entry_constant`]: the source heads still to read, the values known
/// through each block, and the constant intervals not yet released.
struct Constants<'inputs, H: Iterator> {
    chain: sp_core::H256,
    key: Vec<u8>,
    read: Read,
    cancelled: &'inputs dyn Fn() -> bool,
    heads: [Option<core::iter::Peekable<H>>; 2],
    known: BTreeMap<u32, (u32, Content)>,
    ranges: BTreeMap<u32, u32>,
}

impl<'inputs, H: Iterator<Item = (Head, (&'inputs Kind, &'inputs crate::pin::Kept))>>
    Constants<'inputs, H>
{
    /// The next released interval, `Break` once cancelled, or `None` when the sources end.
    fn step(&mut self) -> Result<Option<ControlFlow<(), RangeInclusive<u32>>>, StoreError> {
        loop {
            if (self.cancelled)() {
                return Ok(Some(ControlFlow::Break(())));
            }
            let mut next: Option<(usize, Head)> = None;
            for (index, slot) in self.heads.iter_mut().enumerate() {
                let Some(source) = slot.as_mut().and_then(core::iter::Peekable::peek) else {
                    continue;
                };
                if next.is_none_or(|(_, earliest)| source.0 < earliest) {
                    next = Some((index, source.0));
                }
            }
            if let Some((&first, _)) = self.ranges.first_key_value()
                && next.is_none_or(|(_, head)| head.first > first)
            {
                // reason: first_key_value found this pending interval above.
                let (start, last) = self
                    .ranges
                    .first_entry()
                    .expect("first_key_value found this pending interval")
                    .remove_entry();
                return Ok(Some(ControlFlow::Continue(start..=last)));
            }
            let Some((index, _)) = next else { return Ok(None) };
            // reason: next contains only a head whose peek returned a source.
            let (head, (kind, record)) = self
                .heads
                .get_mut(index)
                .and_then(Option::as_mut)
                .expect("next selected a head with a source")
                .next()
                .expect("selected head has a source");
            if !self.observe(head, kind, record)? {
                return Ok(Some(ControlFlow::Break(())));
            }
        }
    }

    fn observe(
        &mut self,
        head: Head,
        kind: &Kind,
        record: &crate::pin::Kept,
    ) -> Result<bool, StoreError> {
        let Head { first, incomplete, last, from: _ } = head;
        let earlier = if self.read == Read::Regained {
            self.known
                .values()
                .max_by_key(|(through, _)| *through)
                .filter(|(through, _)| through.saturating_add(1) < first)
                .cloned()
        } else {
            None
        };
        self.known.retain(|_, (through, _)| *through >= first.saturating_sub(1));
        let pin = record.held(&self.chain, kind);
        let coverage = if incomplete { Coverage::Partial } else { Coverage::Complete };
        let Some(fact) =
            entry_fact(&pin, first, last, coverage, &self.key, self.cancelled, self.read)?
        else {
            return Ok(false);
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the range has no lower bound, so its bounds cannot be inverted"
        )]
        let current = match fact.first.map(Known::value) {
            Some(value) => Some(value),
            None => self
                .known
                .range(..=first)
                .rev()
                .find(|(_, (through, _))| *through >= first)
                .map(|(_, (_, value))| value.clone()),
        };
        if let (Some((before, previous)), Some(current)) = (earlier, &current)
            && &previous == current
        {
            constant_range(&mut self.ranges, before, first);
        }
        if self.read == Read::Constant
            && first > 0
            && let Some(current) = &current
        {
            #[expect(
                clippy::disallowed_methods,
                reason = "the range has no lower bound, so its bounds cannot be inverted"
            )]
            let prior =
                self.known.range(..first).rev().find(|(_, (through, _))| *through >= first - 1);
            if prior.is_some_and(|(_, (_, prior))| prior == current) {
                constant_range(&mut self.ranges, first, first);
            }
        }
        self.transitions(fact.changes, first, last, current)
    }

    /// Records the constant intervals and known values of one source's `changes` from its block
    /// `first` through `last`, from the value `current` at its first block. False when cancelled.
    fn transitions(
        &mut self,
        changes: Transitions,
        first: u32,
        last: u32,
        mut current: Option<Content>,
    ) -> Result<bool, StoreError> {
        let mut start = first;
        for (at, value) in changes {
            if (self.cancelled)() {
                return Ok(false);
            }
            if at < start {
                return Err(StoreError::InvalidOrder);
            }
            if at > last {
                break;
            }
            if let Some(previous) = &current
                && start < at
            {
                known_interval(&mut self.known, start, at - 1, previous)?;
                self.emit_unchanged(start, at - 1, previous);
            }
            if self.read == Read::Constant
                && let Some(previous) = &current
                && previous == &value
            {
                constant_range(&mut self.ranges, at, at);
            }
            current = Some(value);
            start = at;
        }
        if let Some(value) = &current {
            known_interval(&mut self.known, start, last, value)?;
            self.emit_unchanged(start, last, value);
        }
        Ok(true)
    }

    fn emit_unchanged(&mut self, first: u32, last: u32, value: &Content) {
        match self.read {
            Read::Constant if first < last => constant_range(&mut self.ranges, first + 1, last),
            Read::Absent if value.is_none() => constant_range(&mut self.ranges, first, last),
            Read::Constant | Read::Absent | Read::Regained => {}
        }
    }
}

fn constant_range(ranges: &mut BTreeMap<u32, u32>, first: u32, last: u32) {
    let through = ranges.entry(first).or_insert(last);
    *through = (*through).max(last);
}

fn known_interval(
    known: &mut BTreeMap<u32, (u32, Content)>,
    first: u32,
    last: u32,
    value: &Content,
) -> Result<(), StoreError> {
    if let Some((through, prior)) = known.get_mut(&first) {
        if prior != value {
            return Err(StoreError::RecordMismatch);
        }
        *through = (*through).max(last);
        return Ok(());
    }
    let _ = known.insert(first, (last, value.clone()));
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    const BLOCKS_PER_FILE: u32 = 32;

    use super::*;

    /// The membership of a named main entry in a covering native source.
    pub(crate) fn main_member(
        chain: &sp_core::H256,
        record: &crate::pin::Kept,
        key: &[u8],
        block: u32,
    ) -> bool {
        let kind = Kind::Chain(Chain::Merkle);
        let pin = record.held(chain, &kind);
        let first = file::domain(&kind, &record.record().range).first;
        let fact = entry_fact(&pin, first, block, Coverage::Complete, key, &|| false, Read::Absent)
            .unwrap()
            .unwrap();
        match fact.changes.last() {
            Some((_, value)) => value.is_some(),
            None => matches!(fact.first, Some(Known::Present { .. })),
        }
    }

    /// A file row's key, block and value.
    type Written<'a> = (&'a [u8], u32, Option<&'a [u8]>);

    /// Writes `rows` of key, block and value as the file of `kind` over `range`, and returns
    /// its record.
    pub(crate) fn written(
        store: &crate::Store,
        kind: &Kind,
        range: file::Range,
        rows: &[Written<'_>],
    ) -> file::Record {
        let mut rows: Vec<_> = rows
            .iter()
            .map(|(key, block, value)| {
                file::raw::storage(key, *block, value.map(StorageBytes::inline), 1 << 20).unwrap()
            })
            .collect();
        rows.sort_by(|left, right| left.key().cmp(right.key()).then(left.block.cmp(&right.block)));
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (store, kind, &range), &rows, 32 << 20)
                .unwrap();
        let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
        file::Record {
            file: claim.file,
            range,
            crc: claim.footer_crc,
            writes: file::LogicalWrites::default(),
        }
    }

    #[test]
    fn base_prefix_search_ignores_later_keys() {
        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let kind = Kind::Chain(Chain::Merkle);
        let record = written(
            &store,
            &kind,
            file::Range::Changes(2..=3),
            &[
                (&[0x12], 1, Some(&[1])),
                (&[0x40, 0x01], 1, Some(&[1])),
                (&[0x40, 0x17], 1, Some(&[1])),
                (&[0x40, 0x18], 2, Some(&[1])),
                (&[0x40, 0x19], 1, Some(&[1])),
            ],
        );
        let mut published = store.core().facts();
        published.insert(store.core(), &(kind.clone(), 2), &record).unwrap();
        let held = published.catalogue.get(&(kind.clone(), 2)).unwrap();
        let pin = held.held(&store.chain().genesis_hash(), &kind);
        let mut keys = file::raw::paged::rows::KeyRows::new(pin.sized().unwrap(), 1..=1, None);
        assert_eq!(
            preceding(&mut keys, &[0x40, 0x19], &mut unreserved, &|| false)
                .unwrap()
                .continue_value()
                .unwrap()
                .as_deref(),
            Some([0x40, 0x17].as_slice()),
        );
        assert_eq!(
            preceding(&mut keys, &[0x12], &mut unreserved, &|| false).unwrap(),
            ControlFlow::Continue(None),
        );
    }

    #[test]
    fn entry_transition_candidates_ignore_unrelated_changes_and_preserve_unknown_edges() {
        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        child_membership_changes(&store);
        let wanted = Entry::Main(Key::Short(b"wanted".to_vec().into_boxed_slice()));
        let budget = crate::store::tests::budget();
        for changed in [false, true] {
            let mut published = store.core().facts();
            let kind = Kind::Chain(Chain::Merkle);
            let mut rows: Vec<Written<'_>> = vec![
                (b"foreign", 1, Some(&[1])),
                (b"foreign", 2, Some(&[9])),
                (b"wanted", 1, Some(&[1])),
            ];
            if changed {
                rows.push((b"wanted", 2, Some(&[2])));
            }
            let record = written(&store, &kind, file::Range::Changes(2..=3), &rows);
            published.insert(store.core(), &(kind.clone(), 2), &record).unwrap();
            let chain = store.chain().genesis_hash();
            assert_eq!(unwritten(&chain, &published.catalogue, &wanted, 2..=3).unwrap(), !changed);
            assert!(unwritten(&chain, &published.catalogue, &wanted, 3..=3).unwrap());
            assert!(!unwritten(&chain, &published.catalogue, &wanted, 1..=3).unwrap());
            assert!(!unwritten(&chain, &published.catalogue, &wanted, 3..=4).unwrap());
            let before = budget.remaining();
            let constant = entry_constant(&chain, &published, &wanted, 0..=3, &|| false)
                .map(|range| range.unwrap().continue_value().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                constant.iter().any(|range| range.contains(&2)),
                !changed,
                "an unrelated entry does not remove a constant value transition; a changed root never proves its incoming transition"
            );
            assert!(constant.iter().any(|range| range.contains(&3)));
            assert!(
                !constant.iter().any(|range| range.contains(&1)),
                "a source's first known state does not invent its predecessor"
            );
            assert_eq!(before, budget.remaining());
            drop(constant);
            assert_eq!(budget.remaining(), before);
        }
        for seeded in [false, true] {
            let mut published = store.core().facts();
            let child = Entry::Child(b"absent".to_vec().into_boxed_slice());
            let other = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"other"].concat();
            for snapshot in [true, false].into_iter().filter(|snapshot| !*snapshot || seeded) {
                let kind = Kind::Storage(if snapshot {
                    Storage::Snapshot(Entry::Main(Key::ChildRoots))
                } else {
                    Storage::Changes(Entry::Main(Key::ChildRoots))
                });
                let (range, from) = if snapshot {
                    (file::Range::Snapshot(1), 1)
                } else {
                    (file::Range::Changes(2..=3), 2)
                };
                let record = written(
                    &store,
                    &kind,
                    range,
                    &[(other.as_slice(), from, Some(&[from as u8][..]))],
                );
                published.insert(store.core(), &(kind.clone(), from), &record).unwrap();
            }
            let constant =
                entry_constant(&store.chain().genesis_hash(), &published, &child, 0..=3, &|| false)
                    .map(|range| range.unwrap().continue_value().unwrap())
                    .collect::<Vec<_>>();
            assert_eq!(
                constant.iter().any(|range| range.contains(&2)),
                seeded,
                "partial ChildRoots inherit absence only from a known exact predecessor"
            );
            assert_eq!(constant.iter().any(|range| range.contains(&3)), seeded);
            drop(constant);
        }
        let wanted = Entry::Main(Key::Short(b"six".to_vec().into_boxed_slice()));
        let mut published = store.core().facts();
        // Overlapping sources, each inside one file range: every half range starts a source
        // that runs to its file range's end.
        for window in 0_u32..128 {
            let first = (window * 16).max(1);
            let last = (first / BLOCKS_PER_FILE + 1) * BLOCKS_PER_FILE - 1;
            let kind = Kind::Chain(Chain::Merkle);
            let values: Vec<_> =
                (0..=8_u32).map(|offset| [if offset % 2 == 0 { 1 } else { 2 }]).collect();
            let rows: Vec<_> = values
                .iter()
                .zip(0..)
                .map(|(value, offset)| (b"six".as_slice(), first - 1 + offset, Some(&value[..])))
                .collect();
            let record = written(&store, &kind, file::Range::Changes(first..=last), &rows);
            published.insert(store.core(), &(kind.clone(), first), &record).unwrap();
        }
        let bounded = std::sync::Arc::new(shukuzo_core::memory::Budget::new(64 << 10).unwrap());
        let before = bounded.remaining();
        let chain = store.chain().genesis_hash();
        let examined = core::cell::Cell::new(0);
        let count = || examined.set(examined.get() + 1);
        let historical =
            entry_constant_counting(&chain, &published, &wanted, 0..=12, &|| false, &count)
                .map(|next| next.unwrap().continue_value().unwrap())
                .collect::<Vec<_>>();
        assert_eq!(historical, vec![9..=12]);
        assert_eq!(examined.get(), 1, "a historical head examines only its source");
        examined.set(0);
        let last =
            entry_constant_counting(&chain, &published, &wanted, 2033..=2040, &|| false, &count)
                .map(|next| next.unwrap().continue_value().unwrap())
                .collect::<Vec<_>>();
        assert!(last.iter().any(|range| range.contains(&2040)));
        assert_eq!(
            examined.get(),
            2,
            "a query in the last file examines the two sources overlapping it, not the 126 before"
        );
        assert_eq!(bounded.remaining(), before);
        let polls = core::cell::Cell::new(0);
        let stopped_before_source = || {
            polls.set(polls.get() + 1);
            true
        };
        examined.set(0);
        let mut historical = entry_constant_counting(
            &chain,
            &published,
            &wanted,
            0..=12,
            &stopped_before_source,
            &count,
        );
        assert!(historical.next().unwrap().unwrap().is_break());
        assert!(historical.next().is_none());
        assert_eq!(polls.get(), 1);
        assert_eq!(examined.get(), 0, "cancellation precedes catalogue head examination");
        drop(historical);
        assert_eq!(bounded.remaining(), before);
        let mut emitted = 0;
        for range in entry_constant(
            &chain,
            &published,
            &wanted,
            0..=64
                * crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()])
                    .requested_blocks_per_file()
                    .unwrap()
                    .get()
                - 1,
            &|| false,
        ) {
            let range = match range {
                Ok(ControlFlow::Continue(range)) => range,
                Ok(ControlFlow::Break(())) => {
                    panic!("an uncancelled constant stream stopped")
                }
                Err(error) => panic!(
                    "constant transition preparation retained earlier source cohorts: {error:?}"
                ),
            };
            assert!(range.start() <= range.end());
            emitted += 1;
        }
        assert!(emitted >= 64, "the bound must cover multiple actual source Facts");
        assert_eq!(bounded.remaining(), before);
        let polls = core::cell::Cell::new(0);
        let stopped = || {
            polls.set(polls.get() + 1);
            polls.get() == 7
        };
        let mut constants = entry_constant(
            &chain,
            &published,
            &wanted,
            0..=64
                * crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()])
                    .requested_blocks_per_file()
                    .unwrap()
                    .get()
                - 1,
            &stopped,
        );
        assert!(constants.any(|next| next.unwrap().is_break()));
        assert_eq!(polls.get(), 7);
        drop(constants);
        assert_eq!(bounded.remaining(), before);
    }

    /// For every start S, a walk over S..=E answers each block of S..=E as the walk from genesis
    /// does: Absent and Constant membership, and every Regained gap ending at or after S. The main
    /// entry's Merkle sources leave gaps; the child's ChildRoots changes merge between snapshots.
    #[test]
    fn bounded_walks_answer_as_the_walk_from_genesis() {
        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let merkle = Kind::Chain(Chain::Merkle);
        let snapshot = Kind::Storage(Storage::Snapshot(Entry::Main(Key::ChildRoots)));
        let changes = Kind::Storage(Storage::Changes(Entry::Main(Key::ChildRoots)));
        let mut published = store.core().facts();
        let mut add =
            |key: &[u8], kind: &Kind, range: file::Range, versions: &[(u32, Option<u8>)]| {
                let rows: Vec<Written<'_>> = versions
                    .iter()
                    .map(|(block, value)| (key, *block, value.as_ref().map(core::slice::from_ref)))
                    .collect();
                let from = *range.blocks().start();
                let record = written(&store, kind, range, &rows);
                published.insert(store.core(), &(kind.clone(), from), &record).unwrap();
            };
        // Merkle gaps at 15..=19, 29..=31 and 41; equal values across the first and the last.
        let main = b"k".as_slice();
        add(
            main,
            &merkle,
            file::Range::Changes(1..=10),
            &[(0, Some(1)), (2, None), (5, Some(1)), (8, Some(2))],
        );
        add(main, &merkle, file::Range::Changes(11..=14), &[(10, Some(2)), (12, None)]);
        add(main, &merkle, file::Range::Changes(21..=28), &[(22, Some(2)), (25, None)]);
        add(main, &merkle, file::Range::Changes(33..=40), &[(32, Some(3))]);
        add(main, &merkle, file::Range::Changes(43..=50), &[(42, Some(3)), (46, Some(3))]);
        // ChildRoots snapshots at 1, 14, 20 and 28, changes between them, a gap at 15..=19.
        let child = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"c"].concat();
        add(&child, &snapshot, file::Range::Snapshot(1), &[(1, Some(1))]);
        add(
            &child,
            &changes,
            file::Range::Changes(2..=10),
            &[(3, None), (6, Some(1)), (9, Some(2))],
        );
        add(&child, &changes, file::Range::Changes(11..=14), &[(12, Some(3))]);
        add(&child, &snapshot, file::Range::Snapshot(14), &[(14, Some(3))]);
        add(&child, &snapshot, file::Range::Snapshot(20), &[(20, Some(3))]);
        add(&child, &changes, file::Range::Changes(21..=28), &[(22, None), (25, Some(4))]);
        add(&child, &snapshot, file::Range::Snapshot(28), &[(28, Some(4))]);
        add(&child, &changes, file::Range::Changes(29..=31), &[(30, Some(5))]);
        let chain = store.chain().genesis_hash();
        let end = 50;
        let walk = |entry: &Entry, blocks: RangeInclusive<u32>, read: Read| {
            entry_ranges(&chain, &published.catalogue, entry, blocks, &|| false, || {}, read)
                .map(|range| range.unwrap().continue_value().unwrap())
                .collect::<Vec<_>>()
        };
        let reads =
            [("Constant", Read::Constant), ("Absent", Read::Absent), ("Regained", Read::Regained)];
        for entry in [
            Entry::Main(Key::Short(b"k".to_vec().into_boxed_slice())),
            Entry::Child(b"c".to_vec().into_boxed_slice()),
        ] {
            let full = reads.map(|(_, read)| walk(&entry, 0..=end, read));
            assert!(full.iter().all(|ranges| !ranges.is_empty()), "{entry:?}: {full:?}");
            for start in 0..=end {
                for ((name, read), full) in reads.into_iter().zip(&full) {
                    let bounded = walk(&entry, start..=end, read);
                    if read == Read::Regained {
                        let ending = |gaps: &[RangeInclusive<u32>]| {
                            gaps.iter()
                                .filter(|gap| *gap.end() >= start)
                                .map(|gap| (*gap.start(), *gap.end()))
                                .collect::<std::collections::BTreeSet<_>>()
                        };
                        assert_eq!(ending(&bounded), ending(full), "{entry:?} {name} from {start}");
                        continue;
                    }
                    for block in start..=end {
                        let held = |ranges: &[RangeInclusive<u32>]| {
                            ranges.iter().any(|range| range.contains(&block))
                        };
                        assert_eq!(
                            held(&bounded),
                            held(full),
                            "{entry:?} {name} from {start} at {block}"
                        );
                    }
                }
            }
        }
    }

    fn child_membership_changes(store: &crate::Store) {
        let child = Entry::Child(b"selected".to_vec().into_boxed_slice());
        let key = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"selected"].concat();
        let kind = Kind::Storage(Storage::Changes(Entry::Main(Key::ChildRoots)));
        let record = written(
            store,
            &kind,
            file::Range::Changes(1..=6),
            &[
                (&key, 1, Some(&[1])),
                (&key, 2, Some(&[2])),
                (&key, 3, None),
                (&key, 4, None),
                (&key, 5, Some(&[])),
                (&key, 6, Some(&[3])),
            ],
        );
        let mut published = store.core().facts();
        published.insert(store.core(), &(kind, 1), &record).unwrap();
        let chain = store.chain().genesis_hash();
        let empty = absent_ranges(&chain, &published.catalogue, &child, 0..=6)
            .map(|range| range.unwrap().continue_value().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(empty, vec![3..=4]);
    }

    /// Deriving a source and reading one key's facts poll cancellation between pages and stop
    /// at the first cancelled poll, before the rest of the file is read.
    #[test]
    fn source_reads_stop_at_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        // reason: the source's blocks 2 through 64 lie inside one file range.
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            128,
        );
        let kind = Kind::Chain(Chain::Merkle);
        let values: Vec<_> = (1..=64_u32).map(|block| [block as u8]).collect();
        let rows: Vec<Written<'_>> = values
            .iter()
            .zip(1..)
            .map(|(value, block)| (b"k".as_slice(), block, Some(&value[..])))
            .collect();
        let record = written(&store, &kind, file::Range::Changes(2..=64), &rows);
        let mut published = store.core().facts();
        published.insert(store.core(), &(kind.clone(), 2), &record).unwrap();
        let pin = published
            .catalogue
            .get(&(kind.clone(), 2))
            .unwrap()
            .held(&store.chain().genesis_hash(), &kind);
        let polls = core::cell::Cell::new(0);
        let counted = |stop: usize| {
            let polls = &polls;
            move || {
                polls.set(polls.get() + 1);
                polls.get() >= stop
            }
        };
        let never = counted(usize::MAX);
        let stopped = counted(2);
        assert!(
            entry_fact(&pin, 1, 64, Coverage::Complete, b"k", &never, Read::Constant)
                .unwrap()
                .is_some()
        );
        let versions = polls.replace(0);
        assert!(versions > 3, "the key spans {versions} pages");
        assert!(
            entry_fact(&pin, 1, 64, Coverage::Complete, b"k", &stopped, Read::Constant)
                .unwrap()
                .is_none()
        );
        assert_eq!(polls.get(), 2, "the read stops at its stopping poll");
    }
}
