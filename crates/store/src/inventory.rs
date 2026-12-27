//! Each main entry's merkle values and each child trie's root over the blocks of the files that
//! hold them: Merkle files for main entries, `ChildRoots` snapshot and changes files for child
//! tries. Nothing here is stored; every fact derives from the rows of its source file.

use core::ops::{Bound, RangeInclusive};
use std::collections::BTreeMap;
use std::sync::Arc;

use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{self, Entry, Key, StorageBytes};
use sp_storage::well_known_keys;

use crate::StoreError;
use crate::file::{self, Chain, Kind, Storage};
use crate::store::Published;

pub(crate) type Content = Option<StorageBytes<Vec<u8>>>;
type Transitions = Vec<(u32, Content)>;

/// One entry's value at its source's first block, and its changes after it. None/Some
/// transitions are absence and reappearance.
#[derive(Debug, PartialEq)]
struct Fact {
    /// `None` where the source does not hold its first block, as a changes-only source does not.
    first: Option<Content>,
    changes: Transitions,
}

/// Only the import's initial inventory can supply a missing snapshot's empty base.
pub(crate) fn excluded_at_start(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    start: u32,
) -> Result<bool, StoreError> {
    let (kind, key) = match entry {
        Entry::Main(key) => (Kind::Chain(Chain::Merkle), Vec::from(key.bytes())),
        Entry::Child(child) => (
            Kind::Storage(Storage::Snapshot(Entry::Main(Key::ChildRoots))),
            [well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, child.as_ref()].concat(),
        ),
        Entry::Extrinsics | Entry::Index(_) => return Ok(false),
    };
    let Some((_, record)) = catalogue.overlapping(&kind, &(start..=start)).next() else {
        return Ok(false);
    };
    if file::domain(&kind, &record.record().range).first != start {
        return Ok(false);
    }
    let pin = record.held(chain, &kind);
    no_version(&pin, key, start..=start)
}

fn no_version(
    pin: &crate::pin::Pin<'_>,
    key: Vec<u8>,
    blocks: RangeInclusive<u32>,
) -> Result<bool, StoreError> {
    let mut rows = file::raw::paged::rows::KeyRows::new(pin.sized()?, blocks, None);
    rows.seek_versions(key, crate::generation::Direction::Forward);
    Ok(rows.version()?.is_none())
}

/// The first and last block of an inventory source's facts, and whether its first block holds
/// every entry it names.
fn source(kind: &Kind, range: &file::Range) -> Option<(u32, u32, Coverage)> {
    match kind {
        Kind::Chain(Chain::Merkle) => {
            let file::Domain { first, last } = file::domain(kind, range);
            Some((first, last, Coverage::Complete))
        }
        Kind::Storage(Storage::Snapshot(Entry::Main(Key::ChildRoots))) => {
            let blocks = range.blocks();
            Some((*blocks.start(), *blocks.end(), Coverage::Complete))
        }
        Kind::Storage(Storage::Changes(Entry::Main(Key::ChildRoots))) => {
            let blocks = range.blocks();
            Some((blocks.start().saturating_sub(1), *blocks.end(), Coverage::Partial))
        }
        Kind::Storage(_) | Kind::Chain(Chain::Block) => None,
    }
}

/// Whether a source's first block holds every entry it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Coverage {
    /// The first block holds every entry.
    Complete,
    /// The first block may lack an entry the source names.
    Partial,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Read {
    Constant,
    Regained,
}

/// The source `pin`'s fact for one `key` through `last`, read from that key's versions only:
/// the value at the source's first block `first` where `coverage` is complete, normalized from
/// its neighbours' keys in the first block when comparing values, and its changes after
/// it. The charge holds the changes, and while they are read their reader.
fn entry_fact(
    pin: &crate::pin::Pin<'_>,
    first: u32,
    last: u32,
    coverage: Coverage,
    key: &[u8],
    budget: Option<&Arc<Budget>>,
) -> Result<(Fact, Charge), StoreError> {
    if budget.is_some_and(|budget| !budget.active()) {
        return Err(StoreError::QueryClosed);
    }
    let main = matches!(pin.kind(), Kind::Chain(Chain::Merkle));
    let domain = file::domain(pin.kind(), pin.declared_range());
    let (region, opening) = pin.region()?;
    let workspace = pin.region_bytes(&region)?;
    let mut held = crate::import::charge(budget, workspace)?;
    let mut changes = if domain.first <= last {
        let pages = pin.opened(&region, opening, workspace)?;
        let mut rows = file::raw::paged::rows::KeyRows::new(pages, domain.first..=last, None);
        rows.seek_versions(Vec::from(key), crate::generation::Direction::Forward);
        read_versions(&mut rows, &mut held)?
    } else {
        Vec::new()
    };
    if coverage == Coverage::Partial {
        held.shrink(workspace);
        return Ok((Fact { first: None, changes }, held));
    }
    if changes.first().is_none_or(|(block, _)| *block != first) {
        held.shrink(workspace);
        return Ok((Fact { first: Some(None), changes }, held));
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the check above returned unless changes has a first element"
    )]
    let (_, first_value) = changes.remove(0);
    let Some(StorageBytes { hashed, bytes: mut value }) = first_value else {
        return Err(StoreError::MalformedPage);
    };
    if main && matches!(Entry::of(key), Key::Prefix(_) | Key::ChildRoots) {
        value = normalized_first(pin, workspace, first, key, &value)?;
    }
    held.shrink(workspace);
    Ok((Fact { first: Some(Some(StorageBytes { hashed, bytes: value })), changes }, held))
}

fn read_versions(
    rows: &mut file::raw::paged::rows::KeyRows<'_>,
    held: &mut Charge,
) -> Result<Transitions, StoreError> {
    let mut changes = Vec::new();
    // Bound: each pass consumes at least one row from `rows` until EOF or error.
    while let Some(required) = rows.required()? {
        let _row_guard =
            crate::import::charge(held.budget(), required.saturating_sub(rows.key_scan_bytes()?))?;
        for row in rows.read(required)?.into_iter().flatten() {
            held.grow(size_of::<(u32, Content)>() + row.payload().len())?;
            changes.push((row.block, row.into_stored()?));
        }
    }
    Ok(changes)
}

/// `value` of the main entry `key` at its source's `first` block, normalized from the neighbours
/// of `key` in that block.
fn normalized_first(
    pin: &crate::pin::Pin<'_>,
    workspace: usize,
    first: u32,
    key: &[u8],
    value: &[u8],
) -> Result<Vec<u8>, StoreError> {
    let depth = base_depth(pin, workspace, first, key)?;
    Ok(merkle::closest_descendant(key, depth, key.len() * 2, value)?)
}

/// The depth of a native boundary node, using the keys present at its source's first block.
fn base_depth(
    pin: &crate::pin::Pin<'_>,
    workspace: usize,
    first: u32,
    key: &[u8],
) -> Result<usize, StoreError> {
    let mut keys = pin.scan_keys(workspace, first..=first, None)?;
    let before = preceding(&mut keys, key)?;
    keys.seek_key(Bound::Excluded(Vec::from(key)));
    let after = keys.key_in(&Bound::Unbounded, &mut |_| Ok(()))?;
    let neighbours = [before.as_deref(), Some(key), after.as_deref()];
    let depths = merkle::descendant_depths(neighbours.into_iter().flatten());
    // reason: descendant_depths returns one depth per neighbour, including the key itself.
    Ok(*depths.get(usize::from(before.is_some())).expect("the key has a depth"))
}

/// Finds a smaller key with the longest shared nibble prefix at the source's base block.
fn preceding(
    keys: &mut file::raw::paged::rows::KeyRows<'_>,
    key: &[u8],
) -> Result<Option<Vec<u8>>, StoreError> {
    let mut before = None;
    let mut possible = 0..key.len() * 2;
    // Bound: binary search halves `possible` each pass until empty or error.
    while possible.start < possible.end {
        let middle = possible.start.midpoint(possible.end);
        keys.seek_key(Bound::Included(crate::nodes::head::lowest(key, middle)));
        let found = keys.key_in(&Bound::Unbounded, &mut |_| Ok(()))?;
        if let Some(found) = found.filter(|found| found.as_slice() < key) {
            // The lexicographic interval from this lower prefix through the key shares the prefix.
            before = Some(found);
            possible.start = middle + 1;
        } else {
            possible.end = middle;
        }
    }
    Ok(before)
}

/// Constant value transitions proved by this entry's rows in its inventory sources only.
/// Unequal or unknown incoming values remain uncovered; snapshots alone prove no incoming
/// transition. These are candidate-completeness ranges, never complete raw-write history.
/// Streams one source's rows of the entry at a time in source order. Constant intervals are
/// released once no later source can precede them; expired known states are discarded.
/// Exact for every block of `blocks`; a range can start below them.
pub(crate) fn entry_constant(
    chain: &sp_core::H256,
    published: &Published,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> impl Iterator<Item = Result<RangeInclusive<u32>, StoreError>> {
    entry_ranges(chain, &published.catalogue, entry, blocks, Read::Constant, budget)
}

/// Gaps between authenticated states whose selected entry has the same value at both
/// endpoints. The caller needs a materialized earlier endpoint and no intervening file writes.
/// Every gap ending in `blocks` is reported.
pub(crate) fn regained(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> impl Iterator<Item = Result<RangeInclusive<u32>, StoreError>> {
    entry_ranges(chain, catalogue, entry, blocks, Read::Regained, budget)
}

/// One entry's ranges of `read`, exact for every block of `blocks`. The sources read start at
/// the block before them: a Constant there compares with its predecessor. A Merkle source is
/// complete, so the walk lowers only across a Merkle gap, to the known value Regained compares.
/// A child's partial changes carry the value known from the latest `ChildRoots` snapshot before
/// them; changes merge only between consecutive snapshots and a gap holds none, so the walk
/// starts at that snapshot.
fn entry_ranges(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    read: Read,
    budget: Option<&Arc<Budget>>,
) -> impl Iterator<Item = Result<RangeInclusive<u32>, StoreError>> {
    let end = *blocks.end();
    let from = blocks.start().saturating_sub(1);
    let roots = Entry::Main(Key::ChildRoots);
    let (low, key, kinds) = match entry {
        Entry::Main(key) => (
            catalogue.last_block(&Kind::Chain(Chain::Merkle), from).unwrap_or(from).min(from),
            Vec::from(key.bytes()),
            [Some(Kind::Chain(Chain::Merkle)), None],
        ),
        Entry::Child(key) => (
            crate::state::kept::holding::latest(catalogue, &roots, from)
                .map(|snapshot| snapshot.key.1)
                .unwrap_or(0),
            [well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, key.as_ref()].concat(),
            [
                Some(Kind::Storage(Storage::Snapshot(roots.clone()))),
                Some(Kind::Storage(Storage::Changes(roots))),
            ],
        ),
        Entry::Extrinsics | Entry::Index(_) => (from, Vec::new(), [None, None]),
    };
    let heads =
        kinds.map(|kind| kind.map(|kind| source_heads(catalogue, &kind, low, end).peekable()));
    let mut constants = Constants {
        chain: *chain,
        key,
        read,
        heads,
        known: BTreeMap::new(),
        ranges: BTreeMap::new(),
        budget: budget.cloned(),
    };
    let mut done = false;
    core::iter::from_fn(move || {
        if done {
            return None;
        }
        let next = constants.step();
        done = !matches!(next, Ok(Some(_)));
        next.transpose()
    })
}

/// The heads of the overlapping sources of `requested`, cut at `end`.
fn source_heads<'inputs>(
    catalogue: &'inputs crate::store::Catalogue,
    requested: &Kind,
    low: u32,
    end: u32,
) -> impl Iterator<Item = (Head, (&'inputs Kind, &'inputs crate::pin::Kept))> + use<'inputs> {
    let mut remaining = Some(catalogue.overlapping(requested, &(low..=end)));
    core::iter::from_fn(move || {
        let mut rows = remaining.take()?;
        let ((kind, from), record) = rows.next()?;
        let (first, last, coverage) = source(kind, &record.record().range)?;
        if first > end {
            return None;
        }
        let head = Head { first, coverage, last: last.min(end), from: *from };
        remaining = Some(rows);
        Some((head, (kind, record)))
    })
}

/// A source's order: its first block, whether it is incomplete, its last block and its file's
/// first block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Head {
    first: u32,
    coverage: Coverage,
    last: u32,
    from: u32,
}

/// The streaming state of [`entry_constant`]: the source heads still to read, the values known
/// through each block, and the constant intervals not yet released.
struct Constants<H: Iterator> {
    chain: sp_core::H256,
    key: Vec<u8>,
    read: Read,
    heads: [Option<core::iter::Peekable<H>>; 2],
    known: BTreeMap<u32, Known>,
    ranges: BTreeMap<u32, u32>,
    budget: Option<Arc<Budget>>,
}

/// A value the entry has from one block `through` another.
struct Known {
    through: u32,
    value: Content,
    #[expect(dead_code, reason = "accounts for the value while it is kept")]
    charge: Charge,
}

impl<'inputs, H: Iterator<Item = (Head, (&'inputs Kind, &'inputs crate::pin::Kept))>> Constants<H> {
    /// The next released interval, or `None` when the sources end.
    fn step(&mut self) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        // Bound: each pass emits a pending range or consumes a source head until empty or error.
        loop {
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
                return Ok(Some(start..=last));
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
            self.observe(head, kind, record)?;
        }
    }

    fn observe(
        &mut self,
        head: Head,
        kind: &Kind,
        record: &crate::pin::Kept,
    ) -> Result<(), StoreError> {
        let Head { first, coverage, last, from: _ } = head;
        let earlier = if self.read == Read::Regained {
            self.known
                .values()
                .max_by_key(|known| known.through)
                .filter(|known| known.through.saturating_add(1) < first)
                .map(|known| (known.through, known.value.clone()))
        } else {
            None
        };
        self.known.retain(|_, known| known.through >= first.saturating_sub(1));
        let pin = record.held(&self.chain, kind);
        let (fact, _held_guard) =
            entry_fact(&pin, first, last, coverage, &self.key, self.budget.as_ref())?;
        #[expect(
            clippy::disallowed_methods,
            reason = "the range has no lower bound, so its bounds cannot be inverted"
        )]
        let current = match fact.first {
            Some(value) => Some(value),
            None => self
                .known
                .range(..=first)
                .rev()
                .find(|(_, known)| known.through >= first)
                .map(|(_, known)| known.value.clone()),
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
                self.known.range(..first).rev().find(|(_, known)| known.through >= first - 1);
            if prior.is_some_and(|(_, prior)| &prior.value == current) {
                constant_range(&mut self.ranges, first, first);
            }
        }
        self.transitions(fact.changes, first, last, current)
    }

    /// Records the constant intervals and known values of one source's `changes` from its block
    /// `first` through `last`, from the value `current` at its first block.
    fn transitions(
        &mut self,
        changes: Transitions,
        first: u32,
        last: u32,
        mut current: Option<Content>,
    ) -> Result<(), StoreError> {
        let mut start = first;
        for (at, value) in changes {
            if at < start {
                return Err(StoreError::InvalidOrder);
            }
            if at > last {
                break;
            }
            if let Some(previous) = &current
                && start < at
            {
                self.known_interval(start, at - 1, previous)?;
                self.emit_unchanged(start, at - 1);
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
            self.known_interval(start, last, value)?;
            self.emit_unchanged(start, last);
        }
        Ok(())
    }

    fn emit_unchanged(&mut self, first: u32, last: u32) {
        if self.read == Read::Constant && first < last {
            constant_range(&mut self.ranges, first + 1, last);
        }
    }

    fn known_interval(&mut self, first: u32, last: u32, value: &Content) -> Result<(), StoreError> {
        if let Some(known) = self.known.get_mut(&first) {
            if known.value != *value {
                return Err(StoreError::RecordMismatch);
            }
            known.through = known.through.max(last);
            return Ok(());
        }
        let bytes =
            size_of::<(u32, Known)>() + value.iter().map(|value| value.bytes.len()).sum::<usize>();
        let charge = crate::import::charge(self.budget.as_ref(), bytes)?;
        let _ = self.known.insert(first, Known { through: last, value: value.clone(), charge });
        Ok(())
    }
}

fn constant_range(ranges: &mut BTreeMap<u32, u32>, first: u32, last: u32) {
    let through = ranges.entry(first).or_insert(last);
    *through = (*through).max(last);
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
        let (fact, _) = entry_fact(&pin, first, block, Coverage::Complete, key, None).unwrap();
        match fact.changes.last() {
            Some((_, value)) => value.is_some(),
            None => matches!(fact.first, Some(Some(_))),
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
        let mut output = tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (store, kind, &range), &rows, 32 << 20)
                .unwrap();
        let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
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
            preceding(&mut keys, &[0x40, 0x19]).unwrap().as_deref(),
            Some([0x40, 0x17].as_slice()),
        );
        assert_eq!(preceding(&mut keys, &[0x12]).unwrap(), None);
    }

    #[test]
    fn entry_transition_candidates_ignore_unrelated_changes_and_preserve_unknown_edges() {
        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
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
            let opened = store.core().shared.open_files.count().get();
            let left = Arc::new(Budget::try_new(1 << 20).unwrap().while_active(|| false));
            let mut constant = entry_constant(&chain, &published, &wanted, 0..=3, Some(&left));
            assert!(
                matches!(constant.next(), Some(Err(StoreError::QueryClosed))),
                "a source opened for a caller that has left"
            );
            assert_eq!(store.core().shared.open_files.count().get(), opened);
            let before = budget.remaining();
            let constant = entry_constant(&chain, &published, &wanted, 0..=3, Some(&budget))
                .map(Result::unwrap)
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
            let held = published.catalogue.get(&(kind, 2)).unwrap();
            let pin = held.held(&chain, &Kind::Chain(Chain::Merkle));
            let workspace = pin.region_bytes(&pin.region().unwrap().0).unwrap();
            let tight = Arc::new(Budget::try_new(workspace).unwrap());
            let mut constant = entry_constant(&chain, &published, &wanted, 0..=3, Some(&tight));
            assert!(
                matches!(constant.next(), Some(Err(StoreError::InsufficientMemory))),
                "a version read beyond its budget"
            );
        }
        for seeded in [false, true] {
            let mut published = store.core().facts();
            let child = Entry::Child(b"absent".to_vec().into_boxed_slice());
            let other = [well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"other"].concat();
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
                entry_constant(&store.chain().genesis_hash(), &published, &child, 0..=3, None)
                    .map(Result::unwrap)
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
        let chain = store.chain().genesis_hash();
        let historical = entry_constant(&chain, &published, &wanted, 0..=12, None)
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        assert_eq!(historical, vec![9..=12]);
        let last = entry_constant(&chain, &published, &wanted, 2033..=2040, None)
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        assert!(last.iter().any(|range| range.contains(&2040)));
        let kind = Kind::Chain(Chain::Merkle);
        let tail = source_heads(&published.catalogue, &kind, 2032, 2040);
        assert_eq!(tail.map(|(head, _)| head.from).collect::<Vec<_>>(), [2016, 2032]);
        let walk = |files| {
            let ((emitted, live), peak) = crate::tests::allocated(|| {
                let mut live = 0;
                let mut emitted = 0;
                for range in entry_constant(
                    &chain,
                    &published,
                    &wanted,
                    0..=files * BLOCKS_PER_FILE - 1,
                    None,
                ) {
                    let range = range.unwrap();
                    assert!(range.start() <= range.end());
                    live = live.max(crate::tests::live());
                    emitted += 1;
                }
                (emitted, live)
            });
            assert!(emitted >= files);
            (live, peak)
        };
        // Each file keeps its checked region. Measure the walker after those regions are resident.
        let _ = walk(64);
        let short = walk(4);
        let long = walk(64);
        assert!(long.0 <= short.0 && long.1 <= short.1, "{short:?} {long:?}");
    }

    /// For every start S, a walk over S..=E answers each block of S..=E as the walk from genesis
    /// does: Constant membership, and every Regained gap ending at or after S. The main
    /// entry's Merkle sources leave gaps; the child's `ChildRoots` changes merge between snapshots.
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
        let child = [well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"c"].concat();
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
            entry_ranges(&chain, &published.catalogue, entry, blocks, read, None)
                .map(Result::unwrap)
                .collect::<Vec<_>>()
        };
        let reads = [("Constant", Read::Constant), ("Regained", Read::Regained)];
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
}
