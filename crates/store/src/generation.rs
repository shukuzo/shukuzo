use core::cmp::Ordering;
use core::ops::{Bound, RangeInclusive};
use shukuzo_core::merkle::StorageBytes;
use std::sync::{Arc, Weak};

use arc_swap::ArcSwapOption;
use event_listener::Event;
use shukuzo_core::merkle;

use crate::StoreError;
use crate::changes::Changes;

/// Which way a read walks its rows or blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// In ascending order.
    Forward,
    /// In descending order.
    Reverse,
}

/// What a lookup in a generation finds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Lookup<T> {
    /// A drain cleared the generation: the caller resolves its ordinal in the current catalogue.
    Cleared,
    /// The generation holds no such row.
    Absent,
    /// What the lookup's receiver made of the row it found.
    Found(T),
}

impl<T> Lookup<T> {
    /// The lookup of a generation that is not cleared and found `found`.
    fn held(found: Option<T>) -> Self {
        match found {
            Some(found) => Self::Found(found),
            None => Self::Absent,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum KeyRef<'key> {
    Storage { child: Option<&'key [u8]>, key: &'key [u8] },
    Merkle(&'key [u8]),
}

/// The finalized blocks of one generation and its writer-capacity token.
struct Map {
    source: Arc<crate::state::Lineage>,
    token: Arc<WriterToken>,
}

impl Map {
    /// The sources of the held block.
    fn sources(&self) -> &crate::state::Lineage {
        &self.source
    }
}

/// One writer generation's token. Selected transition sources do not borrow writer capacity.
#[clippy::has_significant_drop]
pub(crate) struct WriterToken(Arc<Event>);

/// The row an ordered read resumes after: its block and its key.
#[derive(Clone, Copy)]
pub(crate) struct Resume<'key> {
    /// The block whose version the row is.
    pub block: u32,
    /// The row's key.
    pub key: &'key [u8],
}

impl Drop for WriterToken {
    fn drop(&mut self) {
        self.0.notify(usize::MAX);
    }
}

pub(crate) struct Generation {
    map: ArcSwapOption<Map>,
}

/// Counts one storage row a cursor visits, for the tests that count the rows it visits.
fn visited() {
    cfg_select! {
        test => tests::TRANSITION_ROWS.set(tests::TRANSITION_ROWS.get() + 1),
        _ => {}
    }
}

impl Generation {
    pub(crate) fn new(released: Arc<Event>) -> Arc<Self> {
        Arc::new(Self {
            map: ArcSwapOption::from_pointee(Map {
                source: Arc::new(crate::state::Lineage::new(Box::from([]))),
                token: Arc::new(WriterToken(released)),
            }),
        })
    }

    /// Builds one unpublished successor for the complete finality batch's part in this generation.
    /// Earlier captures keep their own payloads while the successor is prepared.
    pub(crate) fn prepare(&self, blocks: &[crate::state::BlockOverlay]) -> Arc<Self> {
        // reason: the writing owner prepares only its active, undrained generation.
        let root = self.map.load_full().expect("active generation has a map");
        let token = &root.token;
        let previous = root.sources().overlays();
        let selected: Box<[_]> = previous.iter().chain(blocks).cloned().collect();
        Arc::new(Self {
            map: ArcSwapOption::from_pointee(Map {
                source: Arc::new(crate::state::Lineage::new(selected)),
                token: Arc::clone(token),
            }),
        })
    }

    /// Installs an admitted successor after the finality transaction commits.
    pub(crate) fn install(&self, next: &Self) {
        self.map.store(next.map.swap(None));
    }

    /// Every block's changes, in block order, or none once the drain cleared the generation.
    pub(crate) fn payloads(&self) -> Option<Vec<Arc<Changes>>> {
        self.map.load_full().map(|root| root.sources().payloads())
    }

    pub(crate) fn source(&self) -> Option<Arc<crate::state::Lineage>> {
        self.map.load_full().map(|root| Arc::clone(&root.source))
    }

    /// The held handles this generation keeps, in block order, each owning its block's journal;
    /// none once cleared.
    pub(crate) fn handles(&self) -> Vec<crate::state::BlockOverlay> {
        match self.map.load_full().as_deref() {
            Some(root) => Vec::from(root.sources().overlays()),
            None => Vec::new(),
        }
    }

    /// The caller installs the matching open-file owner before clearing this slot. A reader of
    /// the root keeps the writer token; selected sources retain their payloads independently.
    #[expect(
        clippy::disallowed_types,
        reason = "the drain waits for the last reader of the token through a handle that must not keep the token alive"
    )]
    pub(crate) fn clear(&self) -> Weak<WriterToken> {
        // reason: only the closing owner clears, once, a generation it drained from its map.
        let root = self.map.swap(None).expect("cleared generation has a map");
        for block in root.sources().overlays() {
            block.release();
        }
        Arc::downgrade(&root.token)
    }

    /// Visits one row in block/key order with its generation kept through `receive`: a storage
    /// row of `entry` under `prefix`, or a Merkle row where there is no entry.
    /// Main keys are complete storage keys; child keys are complete within their child trie.
    pub(crate) fn ordered_next<T>(
        &self,
        entry: Option<&merkle::Entry>,
        prefix: Option<&[u8]>,
        blocks: RangeInclusive<u32>,
        after: Option<&Resume<'_>>,
        direction: Direction,
        receive: impl FnOnce(&[u8], u32, Option<StorageBytes<&[u8]>>) -> Result<T, StoreError>,
    ) -> Result<Lookup<T>, StoreError> {
        let Some(root) = self.map.load_full() else { return Ok(Lookup::Cleared) };
        Ok(Lookup::held(lineage_next(
            root.sources().changes(),
            entry,
            prefix,
            blocks,
            after,
            direction,
            receive,
        )?))
    }
}

/// The next row of immutable payloads in block and key order.
pub(crate) fn lineage_next<T>(
    indexed: &[Arc<Changes>],
    entry: Option<&merkle::Entry>,
    prefix: Option<&[u8]>,
    blocks: RangeInclusive<u32>,
    after: Option<&Resume<'_>>,
    direction: Direction,
    receive: impl FnOnce(&[u8], u32, Option<StorageBytes<&[u8]>>) -> Result<T, StoreError>,
) -> Result<Option<T>, StoreError> {
    let Some((changes, index)) = lineage_start(indexed, entry, prefix, blocks, after, direction)
    else {
        return Ok(None);
    };
    let key = match key(changes, index) {
        KeyRef::Storage { child: _, key } | KeyRef::Merkle(key) => key,
    };
    receive(key, changes.number(), value(changes, index)).map(Some)
}

fn lineage_start<'held>(
    indexed: &'held [Arc<Changes>],
    entry: Option<&merkle::Entry>,
    prefix: Option<&[u8]>,
    blocks: RangeInclusive<u32>,
    after: Option<&Resume<'_>>,
    direction: Direction,
) -> Option<(&'held Changes, u32)> {
    let selected = match (direction, after) {
        (Direction::Reverse, Some(&Resume { block, key: _ })) => {
            *blocks.start()..=block.min(*blocks.end())
        }
        (Direction::Forward, Some(&Resume { block, key: _ })) => {
            block.max(*blocks.start())..=*blocks.end()
        }
        (_, None) => blocks.clone(),
    };
    if selected.is_empty() {
        return None;
    }
    let first = indexed.partition_point(|changes| changes.number() < *selected.start());
    let last = indexed.partition_point(|changes| changes.number() <= *selected.end());
    let mut range = indexed
        .get(first..last)
        .expect("the selected blocks are a nonempty range, so the partition points are ordered")
        .iter();
    if direction == Direction::Reverse {
        range.rev().find_map(|changes| {
            find_row(changes, entry, prefix, after, direction).map(|index| (&**changes, index))
        })
    } else {
        range.find_map(|changes| {
            find_row(changes, entry, prefix, after, direction).map(|index| (&**changes, index))
        })
    }
}

/// The next bounded group of versions from one captured block, in the cursor's order.
pub(crate) fn lineage_storage<'held>(
    indexed: &'held [Arc<Changes>],
    entry: &merkle::Entry,
    prefix: &[u8],
    blocks: RangeInclusive<u32>,
    after: Option<&Resume<'_>>,
    direction: Direction,
    limits: (usize, usize),
) -> Option<(
    (u32, &'held [u8]),
    impl ExactSizeIterator<Item = crate::file::Version<'held>> + use<'held>,
)> {
    let (limit, bytes) = limits;
    let (changes, item) =
        lineage_start(indexed, Some(entry), Some(prefix), blocks, after, direction)?;
    let rows = match entry {
        merkle::Entry::Main(_) => changes.main(),
        merkle::Entry::Child(child) => namespace(changes, Some(child))?,
        merkle::Entry::Extrinsics | merkle::Entry::Index(_) => return None,
    };
    let at = usize::try_from(item - rows.item(0)).expect("an item position fits usize");
    let extent = if matches!(entry, merkle::Entry::Main(merkle::Key::Short(_))) {
        at..at + 1
    } else if direction == Direction::Reverse {
        let first = rows.partition_point(|key| key < prefix);
        first.max((at + 1).saturating_sub(limit))..at + 1
    } else {
        let end = rows.partition_point(|key| key < prefix || key.starts_with(prefix));
        at..end.min(at.saturating_add(limit))
    };
    let indices = crate::import::cursor::ordered(extent, direction);
    let mut used = 0_usize;
    let mut count = 0;
    let mut last = None;
    for index in indices.clone() {
        let (key, value) = rows.row(index);
        let value_bytes = match value {
            Some(value) => value.len(),
            None => 0,
        };
        used = used.saturating_add(key.len() + value_bytes);
        if count != 0 && used > bytes {
            break;
        }
        last = Some(key);
        count += 1;
    }
    let last = last?;
    let versions = indices.take(count).map(move |index| storage_version(changes, &rows, index));
    Some(((changes.number(), last), versions))
}

fn storage_version<'held>(
    changes: &'held Changes,
    rows: &crate::changes::StorageRows<'held>,
    index: usize,
) -> crate::file::Version<'held> {
    let (key, value) = rows.row(index);
    crate::file::Version {
        key,
        block: changes.number(),
        value: value.map(|bytes| StorageBytes {
            hashed: crate::state::hashed(changes.version(), bytes.len()),
            bytes,
        }),
    }
}

pub(crate) struct Rows {
    changes: Arc<Changes>,
    item: u32,
    end: u32,
    key: (u32, u32),
}

const _: () = assert!(size_of::<Rows>() == 24, "the DiffCursor heap entry stays at 24 bytes");

impl Rows {
    pub(crate) fn new(
        changes: Arc<Changes>,
        child: Option<&[u8]>,
        prefix: &[u8],
        after: Option<&[u8]>,
    ) -> Option<Self> {
        let rows = namespace(&changes, child)?;
        let from = match after {
            Some(after) => Bound::Excluded(after),
            None => Bound::Included(prefix),
        };
        let item = rows_from(&rows, &from)?;
        let end = rows.item(rows.partition_point(|key| key < prefix || key.starts_with(prefix)));
        if item >= end {
            return None;
        }
        let key = changes.storage_extent(item);
        visited();
        Some(Self { changes, item, end, key })
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.changes.span(self.key.0, self.key.1)
    }

    pub(crate) fn advance(mut self) -> Option<Self> {
        self.item += 1;
        if self.item == self.end {
            return None;
        }
        self.key = self.changes.storage_extent(self.item);
        visited();
        Some(self)
    }
}

impl Ord for Rows {
    fn cmp(&self, other: &Self) -> Ordering {
        other.key().cmp(self.key()).then(self.changes.number().cmp(&other.changes.number()))
    }
}

impl PartialOrd for Rows {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Rows {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Rows {}

/// The row of `changes` that a cursor in `after`'s block continues with, in the entry and prefix
/// of `selected`, or in the merkle rows where there is no entry.
fn find_row(
    changes: &Changes,
    entry: Option<&merkle::Entry>,
    prefix: Option<&[u8]>,
    after: Option<&Resume<'_>>,
    direction: Direction,
) -> Option<u32> {
    let after = after.filter(|after| after.block == changes.number()).map(|after| after.key);
    match entry {
        Some(entry) => storage_index(changes, entry, prefix, after, direction),
        None => {
            let index = if direction == Direction::Reverse {
                merkle_point(changes, |key| after.is_none_or(|after| key < after)).checked_sub(1)
            } else {
                Some(merkle_point(changes, |key| after.is_some_and(|after| key <= after)))
            }?;
            if index < changes.merkle_len() { Some(merkle_row(changes, index)) } else { None }
        }
    }
}

/// The first position of `changes`' merkle rows that `before` does not hold for.
fn merkle_point(changes: &Changes, before: impl Fn(&[u8]) -> bool) -> usize {
    let (mut low, mut high) = (0, changes.merkle_len());
    while low < high {
        let middle = low + (high - low) / 2;
        if before(changes.merkle(middle).key) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// The Merkle write, including a deletion, for this exact key.
pub(crate) fn merkle_written<'changes>(
    changes: &'changes Changes,
    key: &[u8],
) -> Option<crate::changes::MerkleRow<'changes>> {
    let position = merkle_point(changes, |candidate| candidate < key);
    if position == changes.merkle_len() {
        return None;
    }
    let row = changes.merkle(position);
    if row.key == key { Some(row) } else { None }
}

/// The position among `changes`' merkle rows of the row index `index`, which is not below them.
fn merkle_position(changes: &Changes, index: u32) -> usize {
    usize::try_from(index - changes.merkle_item()).expect("a row index fits the address space")
}

/// The row index of the merkle row at `position`.
fn merkle_row(changes: &Changes, position: usize) -> u32 {
    changes.merkle_item() + u32::try_from(position).expect("a merkle position is a row index")
}

/// The rows of `child`'s namespace in `changes`, where it writes any.
pub(crate) fn namespace<'changes>(
    changes: &'changes Changes,
    child: Option<&[u8]>,
) -> Option<crate::changes::StorageRows<'changes>> {
    match child {
        None => Some(changes.main()),
        Some(child) => {
            let children = changes.children_len();
            let (mut low, mut high) = (0, children);
            while low < high {
                let middle = low + (high - low) / 2;
                match changes.child(middle).0.cmp(child) {
                    Ordering::Less => low = middle + 1,
                    Ordering::Greater => high = middle,
                    Ordering::Equal => return Some(changes.child(middle).1),
                }
            }
            None
        }
    }
}

/// The first storage row of `changes` in `child`'s namespace from `from` on.
pub(crate) fn storage_from(
    changes: &Changes,
    child: Option<&[u8]>,
    from: &Bound<&[u8]>,
) -> Option<u32> {
    // reason: a block that wrote nothing in this child has no row there.
    rows_from(&namespace(changes, child)?, from)
}

/// The first of `rows` from `from` on.
pub(crate) fn rows_from(
    rows: &crate::changes::StorageRows<'_>,
    from: &Bound<&[u8]>,
) -> Option<u32> {
    let row = rows.partition_point(|key| match *from {
        Bound::Included(from) => key < from,
        Bound::Excluded(from) => key <= from,
        Bound::Unbounded => false,
    });
    if row < rows.len() { Some(rows.item(row)) } else { None }
}

/// The row of `changes` that wrote `key` in `child`'s namespace.
pub(crate) fn written(changes: &Changes, child: Option<&[u8]>, key: &[u8]) -> Option<u32> {
    let index = storage_from(changes, child, &Bound::Included(key))?;
    if self::key(changes, index) == (KeyRef::Storage { child, key }) { Some(index) } else { None }
}

/// The number of change rows counted against finality admission.
pub(crate) fn change_count(changes: &Changes) -> usize {
    usize::try_from(changes.items()).expect("a row count fits the address space")
}

pub(crate) fn storage_indices(changes: &Changes) -> core::ops::Range<u32> {
    0..changes.merkle_item()
}

pub(crate) fn key(changes: &Changes, index: u32) -> KeyRef<'_> {
    if index >= changes.merkle_item() {
        return KeyRef::Merkle(changes.merkle(merkle_position(changes, index)).key);
    }
    let child = changes.child_of(index).map(|child| changes.child(child).0);
    KeyRef::Storage { child, key: changes.storage_key(index) }
}

pub(crate) fn value(changes: &Changes, index: u32) -> Option<StorageBytes<&[u8]>> {
    if index >= changes.merkle_item() {
        let value = changes.merkle(merkle_position(changes, index)).value;
        return value;
    }
    let (_, value) = changes.storage_row(index);
    value.map(|value| StorageBytes {
        hashed: crate::state::hashed(changes.version(), value.len()),
        bytes: value,
    })
}

fn storage_index(
    changes: &Changes,
    entry: &merkle::Entry,
    selected: Option<&[u8]>,
    after: Option<&[u8]>,
    direction: Direction,
) -> Option<u32> {
    match entry {
        merkle::Entry::Main(entry) => {
            // reason: an absent query prefix selects the complete main entry.
            let prefix = match selected {
                Some(prefix) => prefix,
                None => entry.bytes(),
            };
            let rows = changes.main();
            let short = matches!(entry, merkle::Key::Short(_));
            let index = if direction == Direction::Reverse {
                // A reverse cursor that resumes below `after` takes the keys at or before the
                // prefix selection: a short entry selects the key itself, any other every key
                // under `prefix`.
                rows.partition_point(|key| before_reverse(key, prefix, entry, after)).checked_sub(1)
            } else {
                Some(
                    rows.partition_point(|key| {
                        key < prefix || after.is_some_and(|after| key <= after)
                    }),
                )
            }?;
            let (key, _) = rows.get(index)?;
            if key.starts_with(prefix) && (!short || key == entry.bytes()) {
                Some(rows.item(index))
            } else {
                None
            }
        }
        merkle::Entry::Child(child) => {
            let rows = namespace(changes, Some(child))?;
            #[expect(
                clippy::disallowed_methods,
                reason = "an absent query prefix selects every key of the child entry"
            )]
            let prefix = selected.unwrap_or_default();
            let index =
                if direction == Direction::Reverse {
                    rows.partition_point(|key| {
                        (key < prefix || key.starts_with(prefix))
                            && after.is_none_or(|after| key < after)
                    })
                    .checked_sub(1)
                } else {
                    Some(rows.partition_point(|key| {
                        key < prefix || after.is_some_and(|after| key <= after)
                    }))
                }?;
            rows.get(index).filter(|(key, _)| key.starts_with(prefix)).map(|_| rows.item(index))
        }
        merkle::Entry::Extrinsics | merkle::Entry::Index(_) => None,
    }
}

/// Whether a main key lies in the part a reverse cursor that resumes below `after` skips to: the
/// keys at or before the prefix selection, where a short entry selects the key itself.
fn before_reverse(
    key: &[u8],
    prefix: &[u8],
    entry: &merkle::Key<Box<[u8]>>,
    after: Option<&[u8]>,
) -> bool {
    let on_prefix = if matches!(entry, merkle::Key::Short(_)) {
        key == prefix
    } else {
        key.starts_with(prefix)
    };
    (key < prefix || on_prefix) && after.is_none_or(|after| key < after)
}

#[cfg(test)]
pub(crate) mod tests {
    impl Generation {
        pub(crate) fn rows(
            &self,
            blocks: &RangeInclusive<u32>,
            child: Option<&[u8]>,
            prefix: &[u8],
            after: Option<&[u8]>,
        ) -> Option<Vec<Rows>> {
            let root = self.map.load_full()?;
            let first =
                root.sources().overlays().partition_point(|block| block.number() < *blocks.start());
            let last =
                root.sources().overlays().partition_point(|block| block.number() <= *blocks.end());
            let mut rows = Vec::with_capacity(last - first);
            let window = root
                .sources()
                .overlays()
                .get(first..last)
                .expect("the partition points are ordered");
            for block in window {
                if let Some(row) = Rows::new(block.payload()?, child, prefix, after) {
                    rows.push(row);
                }
            }
            Some(rows)
        }
    }

    use super::merkle::{Entry, Key};
    use sp_storage::StateVersion;

    use super::*;

    std::thread_local! {
        #[expect(
            clippy::disallowed_types,
            reason = "a test counter that one thread reads and writes"
        )]
        pub(crate) static TRANSITION_ROWS: core::cell::Cell<usize> =
            const { core::cell::Cell::new(0) };
    }

    /// What a lookup in a generation no drain cleared found.
    pub(crate) fn held<T>(lookup: Lookup<T>) -> Option<T> {
        match lookup {
            Lookup::Cleared => panic!("the generation is not cleared"),
            Lookup::Absent => None,
            Lookup::Found(found) => Some(found),
        }
    }

    impl Generation {
        pub(crate) fn append(&self, blocks: &[Arc<Changes>]) -> Result<(), StoreError> {
            // reason: a generation's blocks use one journal owner.
            let rows = match self
                .map
                .load_full()
                .as_deref()
                .and_then(|root| root.sources().overlays().last())
            {
                Some(block) => Arc::clone(block.rows()),
                None => Arc::new(crate::state::NonCanonicalOverlay::unbounded()),
            };
            let blocks: Result<Vec<_>, StoreError> = blocks
                .iter()
                .map(|changes| {
                    crate::state::BlockOverlay::new(
                        Arc::clone(&rows),
                        Arc::clone(changes),
                        crate::changes::Journal::default(),
                    )
                })
                .collect();
            let next = self.prepare(&blocks?);
            self.install(&next);
            Ok(())
        }

        /// This generation's current root, which borrows the generation's token as a call's read
        /// does, until the returned owner drops.
        pub(crate) fn root(&self) -> Option<Box<dyn core::any::Any>> {
            self.map.load_full().map(|root| -> Box<dyn core::any::Any> { Box::new(root) })
        }

        /// The changes this generation holds, in block order.
        pub(crate) fn blocks(&self) -> Vec<Arc<Changes>> {
            match self.map.load_full().as_deref() {
                Some(root) => root
                    .sources()
                    .overlays()
                    .iter()
                    .map(|block| block.payload().expect("a loaded generation keeps its payloads"))
                    .collect(),
                None => Vec::new(),
            }
        }
    }

    pub(crate) fn changes(number: u32) -> Arc<Changes> {
        Arc::new(
            Changes::new(
                number,
                StateVersion::V1,
                vec![(b"a".to_vec(), Some(vec![7; 64])), (b"z".to_vec(), None)],
                vec![(
                    b"child".to_vec(),
                    vec![(b"a".to_vec(), Some(vec![])), (b"b".to_vec(), None)],
                )],
                vec![
                    (Key::Short(b"a".as_slice().into()), Some(StorageBytes::inline(vec![1]))),
                    (Key::Prefix([b'z'; 32]), None),
                ],
            )
            .unwrap(),
        )
    }

    /// The native row for an exact key in one block of a generation.
    fn storage_at(
        generation: &Generation,
        child: Option<&[u8]>,
        key: &[u8],
        block: u32,
    ) -> Lookup<Option<StorageBytes<Vec<u8>>>> {
        let entry = match child {
            Some(child) => Entry::Child(child.into()),
            None => Entry::Main(Entry::of(key).into_owned()),
        };
        generation
            .ordered_next(
                Some(&entry),
                Some(key),
                block..=block,
                None,
                Direction::Forward,
                |found, number, value| {
                    assert_eq!(found, key);
                    assert_eq!(number, block);
                    Ok(value.map(StorageBytes::into_owned))
                },
            )
            .unwrap()
    }

    #[test]
    fn versions_preserve_deletion_and_storage_representation() {
        let first = changes(9);
        let second = changes(10);
        let (mut main, mut children, merkle) = second.parts();
        main[0].1 = None;
        children[0].1[0].1 = Some(vec![4]);
        let second = Arc::new(Changes::new(10, second.version(), main, children, merkle).unwrap());
        let generation = Generation::new(Arc::new(Event::new()));
        generation.append(&[first, second]).unwrap();
        assert_eq!(
            storage_at(&generation, None, b"a", 9),
            Lookup::Found(Some(StorageBytes::hashed(vec![7; 64])))
        );
        assert_eq!(storage_at(&generation, None, b"a", 10), Lookup::Found(None));
        assert_eq!(
            storage_at(&generation, Some(b"child"), b"a", 9),
            Lookup::Found(Some(StorageBytes::inline(vec![])))
        );
        assert_eq!(storage_at(&generation, Some(b"missing"), b"a", 10), Lookup::Absent);
        let rows: u32 = generation.payloads().unwrap().iter().map(|changes| changes.items()).sum();
        assert_eq!(rows, 12);
        let _ = generation.clear();
        // The receiver in storage_at would also fail if the cleared generation called it.
        let found = generation
            .ordered_next(None, None, 0..=u32::MAX, None, Direction::Forward, |_, _, _| {
                panic!("a cleared generation calls no receiver")
            })
            .unwrap();
        assert_eq!(found, Lookup::<()>::Cleared);
        assert_eq!(storage_at(&generation, None, b"a", 10), Lookup::Cleared);
    }

    #[test]
    fn block_cursor_borrows_before_materializing_and_resumes_without_a_source() {
        let generation = Generation::new(Arc::new(Event::new()));
        generation.append(&[changes(9), changes(10)]).unwrap();
        let entry = Entry::Child(b"child".as_slice().into());
        let mut after: Option<(u32, Vec<u8>)> = None;
        let mut seen = Vec::new();
        loop {
            let position = after.as_ref().map(|(block, key)| Resume { block: *block, key });
            let next = held(
                generation
                    .ordered_next(
                        Some(&entry),
                        Some(b"".as_slice()),
                        9..=10,
                        position.as_ref(),
                        Direction::Forward,
                        |key, block, value| {
                            // The map, the call and this load each hold the root.
                            assert!(Arc::strong_count(&generation.map.load_full().unwrap()) >= 3);
                            Ok((block, key.to_vec(), value.map(StorageBytes::into_owned)))
                        },
                    )
                    .unwrap(),
            );
            let Some((block, key, value)) = next else {
                break;
            };
            after = Some((block, key.clone()));
            seen.push((block, key, value));
        }
        assert_eq!(
            seen,
            vec![
                (9, b"a".to_vec(), Some(StorageBytes::inline(vec![]))),
                (9, b"b".to_vec(), None),
                (10, b"a".to_vec(), Some(StorageBytes::inline(vec![]))),
                (10, b"b".to_vec(), None)
            ]
        );
        let refused = generation
            .ordered_next(
                Some(&entry),
                Some(b"".as_slice()),
                9..=10,
                None,
                Direction::Forward,
                |key, _, value| {
                    assert_eq!(key, b"a");
                    assert_eq!(value, Some(StorageBytes::inline(&[][..])));
                    Err::<(), _>(StoreError::InsufficientMemory)
                },
            )
            .unwrap_err();
        assert_eq!(refused.kind(), crate::ErrorKind::Exhausted);
        let _ = generation.clear();
        assert_eq!(
            generation
                .ordered_next(
                    Some(&entry),
                    Some(b"".as_slice()),
                    9..=10,
                    None,
                    Direction::Forward,
                    |_, _, _| Ok(())
                )
                .unwrap(),
            Lookup::Cleared
        );
    }

    #[test]
    fn block_cursor_seeks_selected_prefix() {
        let normal = Generation::new(Arc::new(Event::new()));
        normal.append(&[changes(9), changes(10)]).unwrap();
        let entry = Entry::Child(b"child".as_slice().into());
        {
            let generation = normal;
            let row = generation
                .ordered_next(
                    Some(&entry),
                    Some(b"b".as_slice()),
                    9..=10,
                    None,
                    Direction::Forward,
                    |key, block, value| {
                        assert_eq!(key, b"b");
                        assert!(value.is_none());
                        Ok(block)
                    },
                )
                .unwrap();
            assert_eq!(row, Lookup::Found(9));
            assert_eq!(
                generation
                    .ordered_next(
                        Some(&entry),
                        Some(b"c".as_slice()),
                        9..=10,
                        None,
                        Direction::Forward,
                        |_, _, _| Ok(())
                    )
                    .unwrap(),
                Lookup::Absent
            );
        }
    }

    #[test]
    fn merkle_cursor_keeps_chronology_and_tombstones() {
        let generation = Generation::new(Arc::new(Event::new()));
        generation.append(&[changes(9), changes(10)]).unwrap();
        let mut after: Option<(u32, Vec<u8>)> = None;
        let mut seen = Vec::new();
        loop {
            let position = after.as_ref().map(|(block, key)| Resume { block: *block, key });
            let Some(row) = held(
                generation
                    .ordered_next(
                        None,
                        None,
                        9..=10,
                        position.as_ref(),
                        Direction::Forward,
                        |key, block, value| {
                            Ok((block, key.to_vec(), value.map(StorageBytes::into_owned)))
                        },
                    )
                    .unwrap(),
            ) else {
                break;
            };
            after = Some((row.0, row.1.clone()));
            seen.push(row);
        }
        assert_eq!(
            seen,
            vec![
                (9, b"a".to_vec(), Some(StorageBytes::inline(vec![1]))),
                (9, vec![b'z'; 32], None),
                (10, b"a".to_vec(), Some(StorageBytes::inline(vec![1]))),
                (10, vec![b'z'; 32], None)
            ]
        );
        let _ = generation.clear();
        assert_eq!(
            generation
                .ordered_next(None, None, 9..=10, None, Direction::Forward, |_, _, _| Ok(()))
                .unwrap(),
            Lookup::Cleared
        );
    }

    #[test]
    fn reverse_block_cursor_matches_forward_for_all_namespaces() {
        let map = Generation::new(Arc::new(Event::new()));
        let inputs = [changes(0), changes(u32::MAX)].map(|input| {
            let (mut main, children, merkle) = input.parts();
            main.insert(1, (b"aa".to_vec(), None));
            for key in [1_u8, 0] {
                main.insert(0, ([vec![42; 32], vec![key]].concat(), Some(vec![key])));
            }
            Arc::new(Changes::new(input.number(), input.version(), main, children, merkle).unwrap())
        });
        map.append(&inputs).unwrap();
        let prefix = [42_u8; 32];
        let child = Entry::Child(b"child".as_slice().into());
        {
            let generation = map;
            for (entry, prefix) in [
                (Some(Entry::Main(Key::Prefix(prefix))), prefix.as_slice()),
                (Some(Entry::Main(Entry::of(b"a").into_owned())), b"a".as_slice()),
                (Some(child.clone()), b"".as_slice()),
                (Some(child.clone()), b"b".as_slice()),
                (Some(child.clone()), b"missing".as_slice()),
                (None, b"".as_slice()),
            ] {
                let mut forward = Vec::new();
                let mut backward = Vec::new();
                for (direction, output) in
                    [(Direction::Forward, &mut forward), (Direction::Reverse, &mut backward)]
                {
                    let mut after: Option<(u32, Vec<u8>)> = None;
                    loop {
                        let receive = |key: &[u8], block, value: Option<StorageBytes<&[u8]>>| {
                            // The map, the call and this load each hold the root.
                            assert!(Arc::strong_count(&generation.map.load_full().unwrap()) >= 3);
                            Ok((block, key.to_vec(), value.map(StorageBytes::into_owned)))
                        };
                        let position =
                            after.as_ref().map(|(block, key)| Resume { block: *block, key });
                        let prefix = entry.as_ref().map(|_| prefix);
                        let row = held(
                            generation
                                .ordered_next(
                                    entry.as_ref(),
                                    prefix,
                                    0..=u32::MAX,
                                    position.as_ref(),
                                    direction,
                                    receive,
                                )
                                .unwrap(),
                        );
                        let Some(row) = row else { break };
                        assert!(output.len() < 20, "exclusive resume did not advance");
                        after = Some((row.0, row.1.clone()));
                        output.push(row);
                    }
                }
                forward.reverse();
                assert_eq!(backward, forward);
                if prefix != b"missing" {
                    assert!(!backward.is_empty(), "selected namespace must produce rows");
                }
                if matches!(entry, Some(Entry::Main(Key::Short(_)))) {
                    assert!(
                        !backward.is_empty(),
                        "short key must survive a later prefix extension"
                    );
                    assert!(backward.iter().all(|row| row.1 == b"a"));
                }
            }
        }
    }

    #[test]
    fn selected_block_streams_release_the_generation_root() {
        let generations = [0, 1].map(|_| Generation::new(Arc::new(Event::new())));
        for (generation, number, keys) in [
            (&generations[0], 32, vec![b"a".to_vec()]),
            (&generations[1], 64, vec![b"z1".to_vec(), b"z2".to_vec()]),
        ] {
            generation
                .append(&[Arc::new(
                    Changes::new(
                        number,
                        StateVersion::V1,
                        keys.into_iter().map(|key| (key, None)).collect(),
                        Vec::new(),
                        Vec::new(),
                    )
                    .unwrap(),
                )])
                .unwrap();
        }
        let mut selected = std::collections::BinaryHeap::new();
        let roots = generations
            .iter()
            .map(|generation| {
                selected.extend(generation.rows(&(32..=95), None, b"", None).unwrap());
                Arc::downgrade(&generation.map.load_full().unwrap())
            })
            .collect::<Vec<_>>();
        let payloads = generations
            .each_ref()
            .map(|generation| Arc::downgrade(&generation.payloads().unwrap()[0]));
        let borrowed = generations.each_ref().map(|generation| generation.clear());
        assert!(roots.iter().all(|root| root.strong_count() == 0));
        assert_eq!(borrowed.each_ref().map(Weak::strong_count), [0, 0]);
        assert_eq!(payloads.each_ref().map(Weak::strong_count), [1, 1]);
        for (key, remaining) in [(b"a".as_slice(), [0, 1]), (b"z1", [0, 1]), (b"z2", [0, 0])] {
            let row = selected.pop().unwrap();
            assert_eq!(row.key(), key);
            if let Some(row) = row.advance() {
                selected.push(row);
            }
            assert_eq!(payloads.each_ref().map(Weak::strong_count), remaining);
        }
        assert!(selected.is_empty());
    }

    #[test]
    fn selected_block_streams_own_payloads_without_borrowing_writer_capacity() {
        let generation = Generation::new(Arc::new(Event::new()));
        generation.append(&(0..32).map(changes).collect::<Vec<_>>()).unwrap();
        let selected = generation.rows(&(0..=31), None, b"", None).unwrap();
        let payloads: Vec<_> = generation.payloads().unwrap().iter().map(Arc::downgrade).collect();
        let root = generation.map.load_full().unwrap();
        assert_eq!(
            Arc::strong_count(&root),
            2,
            "selected streams retain no complete generation root"
        );
        assert!(size_of::<Rows>() <= 24, "stream_bytes={}", size_of::<Rows>());
        drop(root);
        let borrowed = generation.clear();
        assert_eq!(borrowed.strong_count(), 0);
        assert!(payloads.iter().all(|payload| payload.strong_count() == 1));
        drop(selected);
        assert!(payloads.iter().all(|payload| payload.strong_count() == 0));
    }

    #[test]
    fn selected_sources_release_payloads_on_last_drop() {
        let changes = changes(9);
        let weak = Arc::downgrade(&changes);
        let generation = Generation::new(Arc::new(Event::new()));
        generation.append(&[Arc::clone(&changes)]).unwrap();
        let payloads = generation.payloads().unwrap();
        assert!(payloads.len() == 1 && Arc::ptr_eq(&payloads[0], &changes));
        drop((payloads, changes));
        let old = generation.map.load_full().unwrap();
        let held = Arc::clone(old.sources().overlays()[0].rows());
        let later = tests::changes(10);
        let later_payload = Arc::downgrade(&later);
        let next = generation.prepare(&[crate::state::BlockOverlay::new(
            held,
            later,
            crate::changes::Journal::default(),
        )
        .unwrap()]);
        let rows = |generation: &Generation| {
            generation.payloads().unwrap().iter().map(|changes| changes.items()).sum::<u32>()
        };
        assert_eq!(rows(&generation), 6);
        assert_eq!(rows(&next), 12);
        assert_eq!(storage_at(&generation, None, b"a", 10), Lookup::Absent);
        let answer = Lookup::Found(Some(StorageBytes::hashed(vec![7; 64])));
        assert_eq!(storage_at(&next, None, b"a", 10), answer);
        generation.install(&next);
        assert_eq!(rows(&generation), 12);
        assert_eq!(storage_at(&generation, None, b"a", 10), answer);
        let _ = generation.clear();
        assert!(weak.upgrade().is_some(), "the selected root owns its original payload");
        assert!(later_payload.upgrade().is_none(), "the selected root never owns the later block");
        let entry = Entry::Main(Entry::of(b"a").into_owned());
        assert_eq!(
            lineage_next(
                old.source.changes(),
                Some(&entry),
                Some(b"a"),
                9..=9,
                None,
                Direction::Forward,
                |_, block, value| { Ok((block, value.map(|value| value.bytes.to_vec()))) },
            )
            .unwrap(),
            Some((9, Some(vec![7; 64]))),
            "the selected root's rows survive clear"
        );
        drop(old);
        assert!(weak.upgrade().is_none(), "the last source releases its payload");
    }
}
