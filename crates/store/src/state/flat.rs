//! The flat state of each trie kind in three tables. `head` holds a row for each key live at the
//! applied block: its trie form, the block that wrote it, the file ranges in which the key was
//! written, and its value where it has at most [`BOUND`] bytes, else the value's blake2-256 hash,
//! whose bytes `values` holds. `graves` holds the block and ranges of each key dead at the
//! applied block whose versions kept files still hold. A read at any block gets the key's row
//! once: its value answers wherever its block is not after the read's, and otherwise its ranges
//! name the file holding the version.

use core::ops::RangeInclusive;

use parity_scale_codec::{Compact, Decode as _, Encode as _};
use redb::{ReadableTable, TableDefinition, TableHandle as _};
use shukuzo_core::merkle::StorageBytes;

use crate::StoreError;
use crate::store::Stored;

/// The most bytes of a value its head row holds. A longer value is held in `values` and its head
/// row holds its hash, so a row is at most a key and 45 bytes and a leaf of `head` one page.
pub(crate) const BOUND: usize = 32;

/// The bytes of a value's hash in its head row.
const HASH: usize = 32;

/// The encoding of no ranges: a zero count.
const NONE: &[u8] = &[0];
const HASHED: u8 = 1;
const OUT: u8 = 2;

/// The key of a main trie row.
pub(crate) type MainKey = &'static [u8];

/// The key of a child trie row: the child's prefixed storage key and the key.
pub(crate) type ChildKey = (&'static [u8], &'static [u8]);

/// The tables of one trie kind.
pub(crate) struct Definitions<K: redb::Key + 'static> {
    /// The live keys' rows.
    pub head: TableDefinition<'static, K, Row<'static>>,
    /// The values longer than [`BOUND`] by key.
    pub values: TableDefinition<'static, K, &'static [u8]>,
    /// The dead keys' histories.
    pub graves: TableDefinition<'static, K, History<'static>>,
}

impl<K: redb::Key + 'static> Clone for Definitions<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K: redb::Key + 'static> Copy for Definitions<K> {}

/// The main trie's tables.
pub(crate) const MAIN: Definitions<MainKey> = Definitions {
    head: TableDefinition::new("head"),
    values: TableDefinition::new("values"),
    graves: TableDefinition::new("graves"),
};

/// The child tries' tables, by prefixed child storage key and key.
pub(crate) const CHILDREN: Definitions<ChildKey> = Definitions {
    head: TableDefinition::new("child_head"),
    values: TableDefinition::new("child_values"),
    graves: TableDefinition::new("child_graves"),
};

/// One trie kind's tables in a write transaction.
pub(crate) struct Trie<'transaction, K: redb::Key + 'static> {
    pub head: redb::Table<'transaction, K, Row<'static>>,
    pub values: redb::Table<'transaction, K, &'static [u8]>,
    pub graves: redb::Table<'transaction, K, History<'static>>,
}

impl<'transaction, K: redb::Key + 'static> Trie<'transaction, K> {
    pub(crate) fn open(
        write: &'transaction redb::WriteTransaction,
        tables: &Definitions<K>,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            head: write.open_table(tables.head)?,
            values: write.open_table(tables.values)?,
            graves: write.open_table(tables.graves)?,
        })
    }
}

/// A write transaction's main and child flat tables.
pub(crate) struct Tables<'transaction> {
    /// The main trie's tables by key.
    pub main: Trie<'transaction, MainKey>,
    /// The child tries' tables by prefixed child storage key and key.
    pub children: Trie<'transaction, ChildKey>,
}

impl<'transaction> Tables<'transaction> {
    pub(crate) fn open(write: &'transaction redb::WriteTransaction) -> Result<Self, StoreError> {
        Ok(Self { main: Trie::open(write, &MAIN)?, children: Trie::open(write, &CHILDREN)? })
    }
}

/// Creates the six tables of a new state database.
pub(crate) fn create(write: &redb::WriteTransaction) -> Result<(), StoreError> {
    drop(Tables::open(write)?);
    Ok(())
}

/// Deletes the six tables, which a state import then writes from empty.
pub(crate) fn delete(write: &redb::WriteTransaction) -> Result<(), StoreError> {
    let _ = write.delete_table(MAIN.head)?;
    let _ = write.delete_table(MAIN.values)?;
    let _ = write.delete_table(MAIN.graves)?;
    let _ = write.delete_table(CHILDREN.head)?;
    let _ = write.delete_table(CHILDREN.values)?;
    let _ = write.delete_table(CHILDREN.graves)?;
    Ok(())
}

/// The block that wrote a key's version at the applied block, or the block of the state the
/// store imported where that state supplied it, and the file ranges in which the key was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct History<'bytes> {
    pub block: u32,
    /// [`Ranges`]' encoding.
    pub ranges: &'bytes [u8],
}

impl<'bytes> History<'bytes> {
    pub(crate) fn new(block: u32, ranges: &'bytes Ranges) -> Self {
        Self { block, ranges: &ranges.0 }
    }

    /// The history of a key the imported state at `block` supplies: no file range.
    pub(crate) const fn at(block: u32) -> Self {
        Self { block, ranges: NONE }
    }

    /// The runs of consecutive file ranges in which the key was written, ascending.
    pub(crate) fn runs(&self) -> impl Iterator<Item = RangeInclusive<u32>> + use<'bytes> {
        decode_runs(self.ranges)
    }

    /// The greatest file range at or before `range` in which the key was written.
    pub(crate) fn latest(&self, range: u32) -> Option<u32> {
        self.runs()
            .take_while(|run| *run.start() <= range)
            .last()
            .map(|run| (*run.end()).min(range))
    }

    /// The least file range at or after `range` in which the key was written.
    pub(crate) fn next(&self, range: u32) -> Option<u32> {
        self.runs().find(|run| *run.end() >= range).map(|run| (*run.start()).max(range))
    }

    /// Splits `data` into the block and the ranges, checked with `CHECK`, and what follows them.
    fn decode<const CHECK: bool>(
        data: &'bytes [u8],
    ) -> Result<(Self, &'bytes [u8]), parity_scale_codec::Error> {
        let (block, rest) = data.split_first_chunk::<4>().ok_or("a flat row's block")?;
        let block = u32::from_le_bytes(*block);
        if !CHECK && let Some((&0, after)) = rest.split_first() {
            return Ok((Self { block, ranges: NONE }, after));
        }
        let mut after = rest;
        let count = Compact::<u32>::decode(&mut after)?.0;
        let mut end: Option<u32> = None;
        for _ in 0..count {
            let first = Compact::<u32>::decode(&mut after)?.0;
            let more = Compact::<u32>::decode(&mut after)?.0;
            if CHECK {
                if end.is_some_and(|end| first <= end.saturating_add(1)) {
                    return Err(parity_scale_codec::Error::from(
                        "flat row runs overlap or are adjacent",
                    ));
                }
                end = Some(first.checked_add(more).ok_or("flat row run overflows")?);
            }
        }
        let ranges = rest.get(..rest.len() - after.len()).ok_or("a flat row's ranges")?;
        Ok((Self { block, ranges }, after))
    }

    fn encode_to(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.block.to_le_bytes());
        bytes.extend_from_slice(self.ranges);
    }
}

/// Where a live key's value is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Held<'bytes> {
    /// In the row: at most [`BOUND`] bytes.
    Inline(&'bytes [u8]),
    /// In `values`; the row holds its blake2-256 hash.
    Out(&'bytes [u8; HASH]),
}

/// A live key's head row: its trie form, where its value is, and its history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Row<'bytes> {
    /// Whether the trie holds the value hashed, in a value node of its own.
    pub hashed: bool,
    pub held: Held<'bytes>,
    pub history: History<'bytes>,
}

impl<'bytes> Row<'bytes> {
    /// The value where the row holds it, else its hash.
    pub(crate) fn payload(&self) -> &'bytes [u8] {
        match self.held {
            Held::Inline(bytes) => bytes,
            Held::Out(hash) => hash.as_slice(),
        }
    }

    /// The value where the row holds it.
    pub(crate) fn inline(&self) -> Option<StorageBytes<&'bytes [u8]>> {
        match self.held {
            Held::Inline(bytes) => Some(StorageBytes { hashed: self.hashed, bytes }),
            Held::Out(_) => None,
        }
    }

    fn decode<const CHECK: bool>(data: &'bytes [u8]) -> Result<Self, parity_scale_codec::Error> {
        let (&flags, rest) = data.split_first().ok_or("a flat row's flags")?;
        if !CHECK && flags & OUT != 0 {
            let (block, rest) = rest.split_first_chunk::<4>().ok_or("a flat row's block")?;
            let (ranges, hash) = rest.split_last_chunk::<HASH>().ok_or("a long value's hash")?;
            let history = History { block: u32::from_le_bytes(*block), ranges };
            return Ok(Self { hashed: flags & HASHED != 0, held: Held::Out(hash), history });
        }
        let (history, payload) = History::decode::<CHECK>(rest)?;
        let held = if flags & OUT != 0 {
            let Ok(hash) = <&[u8; HASH]>::try_from(payload) else {
                return Err(parity_scale_codec::Error::from("a long value's hash"));
            };
            Held::Out(hash)
        } else {
            Held::Inline(payload)
        };
        if CHECK
            && (flags & !(HASHED | OUT) != 0
                || matches!(held, Held::Inline(bytes) if bytes.len() > BOUND))
        {
            return Err(parity_scale_codec::Error::from(
                "a flat row has invalid flags or a long value inline",
            ));
        }
        Ok(Self { hashed: flags & HASHED != 0, held, history })
    }

    fn encode(&self) -> Vec<u8> {
        let (flag, payload) = match self.held {
            Held::Inline(bytes) => (0, bytes),
            Held::Out(hash) => (OUT, hash.as_slice()),
        };
        let mut bytes = Vec::with_capacity(1 + 4 + self.history.ranges.len() + payload.len());
        bytes.push(if self.hashed { HASHED | flag } else { flag });
        self.history.encode_to(&mut bytes);
        bytes.extend_from_slice(payload);
        bytes
    }
}

impl redb::Value for Row<'_> {
    type SelfType<'bytes>
        = Row<'bytes>
    where
        Self: 'bytes;
    type AsBytes<'row>
        = Vec<u8>
    where
        Self: 'row;

    fn fixed_width() -> Option<usize> {
        None
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> Row<'bytes>
    where
        Self: 'bytes,
    {
        // reason: redb Value receives only bytes produced by this type's as_bytes.
        Row::decode::<false>(data).expect("redb stores only admitted or locally encoded head rows")
    }

    fn as_bytes<'value, 'bytes: 'value>(value: &'value Row<'bytes>) -> Vec<u8>
    where
        Self: 'bytes,
    {
        value.encode()
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::state::flat::Head")
    }
}

impl redb::Value for History<'_> {
    type SelfType<'bytes>
        = History<'bytes>
    where
        Self: 'bytes;
    type AsBytes<'row>
        = Vec<u8>
    where
        Self: 'row;

    fn fixed_width() -> Option<usize> {
        None
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> History<'bytes>
    where
        Self: 'bytes,
    {
        // reason: redb Value receives only bytes produced by this type's as_bytes.
        let (block, ranges) = data.split_first_chunk::<4>().expect("admitted or encoded grave");
        History { block: u32::from_le_bytes(*block), ranges }
    }

    fn as_bytes<'value, 'bytes: 'value>(value: &'value History<'bytes>) -> Vec<u8>
    where
        Self: 'bytes,
    {
        let mut bytes = Vec::with_capacity(4 + value.ranges.len());
        value.encode_to(&mut bytes);
        bytes
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::state::flat::Grave")
    }
}

/// A stored head row, checked: the open's build of the head tries reads every row through this
/// before any typed read of the table.
pub(crate) fn admitted(data: &[u8]) -> Result<Row<'_>, StoreError> {
    let Ok(row) = Row::decode::<true>(data) else { return Err(StoreError::MalformedRecord) };
    Ok(row)
}

/// Checks every grave of the state database `read` reads against its checked encoding: the
/// integrity check's pass, since a read interprets a grave's runs unchecked (`decode_runs`).
pub(crate) fn check_graves(read: &redb::ReadTransaction) -> Result<(), StoreError> {
    check_graves_in(read, MAIN.graves)?;
    check_graves_in(read, CHILDREN.graves)
}

fn check_graves_in<K: redb::Key + 'static>(
    read: &redb::ReadTransaction,
    table: TableDefinition<'_, K, History<'static>>,
) -> Result<(), StoreError> {
    let rows =
        read.open_table(TableDefinition::<K, Stored<History<'static>>>::new(table.name()))?;
    for row in rows.iter()? {
        let (_, row) = row?;
        let Ok((_, [])) = History::decode::<true>(row.value()) else {
            return Err(StoreError::MalformedRecord);
        };
    }
    Ok(())
}

/// A key's flat state a read got: its head row, with the `values` row of a long value, or its
/// grave.
pub(crate) struct Found {
    row: Kept,
    external: Option<redb::AccessGuard<'static, &'static [u8]>>,
}

/// The row a key's flat state is kept in.
pub(crate) enum Kept {
    Head(redb::AccessGuard<'static, Row<'static>>),
    Grave(redb::AccessGuard<'static, History<'static>>),
}

impl Kept {
    pub(crate) fn history(&self) -> History<'_> {
        match self {
            Self::Head(head) => head.value().history,
            Self::Grave(grave) => grave.value(),
        }
    }
}

/// What a lookup of a key's flat state reads from its row: the row, or with [`Found`] also a live
/// key's long value.
pub(crate) trait Lookup: Sized {
    fn read<K: redb::Key + 'static>(
        row: Kept,
        values: &redb::ReadOnlyTable<K, &'static [u8]>,
        key: &K::SelfType<'_>,
    ) -> Result<Self, StoreError>;
}

impl Lookup for Kept {
    fn read<K: redb::Key + 'static>(
        row: Kept,
        _: &redb::ReadOnlyTable<K, &'static [u8]>,
        _: &K::SelfType<'_>,
    ) -> Result<Self, StoreError> {
        Ok(row)
    }
}

impl Lookup for Found {
    /// `row`, with the `values` row of a long value.
    fn read<K: redb::Key + 'static>(
        row: Kept,
        values: &redb::ReadOnlyTable<K, &'static [u8]>,
        key: &K::SelfType<'_>,
    ) -> Result<Self, StoreError> {
        let external = match &row {
            Kept::Head(head) if matches!(head.value().held, Held::Out(_)) => {
                Some(values.get(key)?.ok_or(StoreError::MissingRecord)?)
            }
            Kept::Head(_) | Kept::Grave(_) => None,
        };
        Ok(Self { row, external })
    }
}

impl Found {
    /// A dead key's state, its grave.
    pub(crate) const fn dead(grave: redb::AccessGuard<'static, History<'static>>) -> Self {
        Self { row: Kept::Grave(grave), external: None }
    }

    pub(crate) fn history(&self) -> History<'_> {
        self.row.history()
    }

    /// The value, `None` for a dead key.
    pub(crate) fn value(&self) -> Option<StorageBytes<&[u8]>> {
        let Kept::Head(head) = &self.row else { return None };
        let row = head.value();
        Some(match &self.external {
            Some(external) => StorageBytes { hashed: row.hashed, bytes: external.value() },
            // reason: `read` reads the `values` row of every row that does not hold its value.
            None => row.inline().expect("a head row without a read long value holds its value"),
        })
    }
}

/// `key`'s head row in `head`, with its long value from `values`, where the key is live.
pub(crate) fn live<K: redb::Key + 'static>(
    head: &redb::ReadOnlyTable<K, Row<'static>>,
    values: &redb::ReadOnlyTable<K, &'static [u8]>,
    key: &K::SelfType<'_>,
) -> Result<Option<Found>, StoreError> {
    head.get(key)?.map(|row| Found::read(Kept::Head(row), values, key)).transpose()
}

/// `key`'s head row in `head`, or else its grave in `graves`, read as `T`.
pub(crate) fn find<T: Lookup, K: redb::Key + 'static>(
    head: &redb::ReadOnlyTable<K, Row<'static>>,
    values: &redb::ReadOnlyTable<K, &'static [u8]>,
    graves: &redb::ReadOnlyTable<K, History<'static>>,
    key: &K::SelfType<'_>,
) -> Result<Option<T>, StoreError> {
    if let Some(row) = head.get(key)? {
        return T::read(Kept::Head(row), values, key).map(Some);
    }
    graves.get(key)?.map(|grave| T::read(Kept::Grave(grave), values, key)).transpose()
}

/// A live key's value: in its head row, or in `values`.
pub(crate) struct Value<'row> {
    hashed: bool,
    /// The value its head row holds, empty where `external` holds it.
    inline: &'row [u8],
    external: Option<redb::AccessGuard<'row, &'static [u8]>>,
}

impl Value<'_> {
    pub(crate) fn get(&self) -> StorageBytes<&[u8]> {
        let bytes = match &self.external {
            Some(external) => external.value(),
            None => self.inline,
        };
        StorageBytes { hashed: self.hashed, bytes }
    }
}

/// The value of `key`, whose head row is `row`: the row's own, or read from `values`.
pub(crate) fn value<'row, K: redb::Key + 'static, V: ReadableTable<K, &'static [u8]>>(
    values: &'row V,
    key: K::SelfType<'_>,
    row: &Row<'row>,
) -> Result<Value<'row>, StoreError> {
    held(row, || Ok(values.get(key)?))
}

/// The value in `row` or the one `read_external` finds in `values`. A long value without a
/// corresponding row is missing.
pub(crate) fn held<
    'row,
    F: FnOnce() -> Result<Option<redb::AccessGuard<'row, &'static [u8]>>, StoreError>,
>(
    row: &Row<'row>,
    read_external: F,
) -> Result<Value<'row>, StoreError> {
    let hashed = row.hashed;
    match row.held {
        Held::Inline(inline) => Ok(Value { hashed, inline, external: None }),
        Held::Out(_) => match read_external()? {
            Some(bytes) => Ok(Value { hashed, inline: &[], external: Some(bytes) }),
            None => Err(StoreError::MissingRecord),
        },
    }
}

fn decode_runs(mut ranges: &[u8]) -> impl Iterator<Item = RangeInclusive<u32>> {
    // reason: a row's ranges are only ever its own encoding; check-store checks stored graves.
    let count = Compact::<u32>::decode(&mut ranges).expect("a stored run count").0;
    let count = usize::try_from(count).expect("a run count fits in usize");
    core::iter::repeat_with(move || {
        // reason: each run encoded by `Ranges::of` has a compact start and length minus one.
        let first = Compact::<u32>::decode(&mut ranges).expect("a stored run start").0;
        let more = Compact::<u32>::decode(&mut ranges).expect("a stored run length").0;
        first..=first + more
    })
    .take(count)
}

/// File ranges as SCALE runs of consecutive range numbers: a `Compact` count, then each run's
/// first range and its length less one, ascending. A key written in every range since its first
/// costs one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ranges(Vec<u8>);

impl Ranges {
    /// The runs of `ranges`, ascending and each at least one range from the next.
    pub(crate) fn of<Input: Iterator<Item = RangeInclusive<u32>>>(ranges: Input) -> Self {
        let mut joined: Vec<RangeInclusive<u32>> = Vec::new();
        for run in ranges {
            match joined.last_mut() {
                Some(last) if last.end().checked_add(1) == Some(*run.start()) => {
                    *last = *last.start()..=*run.end();
                }
                _ => joined.push(run),
            }
        }
        let mut bytes = Vec::new();
        let count = u32::try_from(joined.len()).expect("a row holds fewer than 2^32 runs");
        Compact(count).encode_to(&mut bytes);
        for run in joined {
            Compact(*run.start()).encode_to(&mut bytes);
            Compact(run.end() - run.start()).encode_to(&mut bytes);
        }
        Self(bytes)
    }

    /// `history`'s ranges with `range` added: its own encoding when a run already holds `range`,
    /// as it does for a key written again in the range that last wrote it.
    pub(crate) fn with(history: Option<&History<'_>>, range: u32) -> Self {
        let Some(history) = history else { return Self::of(core::iter::once(range..=range)) };
        if history.latest(range) == Some(range) {
            return Self(Vec::from(history.ranges));
        }
        let below = history.runs().take_while(|run| *run.end() < range);
        let above = history.runs().skip_while(|run| *run.start() < range);
        Self::of(below.chain(core::iter::once(range..=range)).chain(above))
    }

    /// `history`'s ranges without `range`.
    pub(crate) fn without(history: &History<'_>, range: u32) -> Self {
        Self::of(history.runs().flat_map(|run| split(run, range)))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0 == [0]
    }
}

/// `run` without `range`: the parts of it below and above `range`.
fn split(run: RangeInclusive<u32>, range: u32) -> impl Iterator<Item = RangeInclusive<u32>> {
    let below =
        if *run.start() < range { Some(*run.start()..=(*run.end()).min(range - 1)) } else { None };
    let above =
        if *run.end() > range { Some((*run.start()).max(range + 1)..=*run.end()) } else { None };
    let parts = if run.contains(&range) { [below, above] } else { [Some(run), None] };
    parts.into_iter().flatten()
}

/// Writes `value` as `key`'s head row with `history`, and the value into `values` where it is
/// longer than [`BOUND`]. Returns whether it is; a key whose long value `values` held before
/// keeps that row, which a short value leaves to its caller to remove.
fn put<K: redb::Key + 'static>(
    trie: &mut Trie<'_, K>,
    key: &K::SelfType<'_>,
    value: &StorageBytes<&[u8]>,
    history: &History<'_>,
) -> Result<bool, StoreError> {
    let StorageBytes { hashed, bytes } = *value;
    if bytes.len() > BOUND {
        let hash = sp_core::hashing::blake2_256(bytes);
        let _ = trie.head.insert(key, Row { hashed, held: Held::Out(&hash), history: *history })?;
        let _ = trie.values.insert(key, bytes)?;
        return Ok(true);
    }
    let _ = trie.head.insert(key, Row { hashed, held: Held::Inline(bytes), history: *history })?;
    Ok(false)
}

/// Writes `value` of `key`, a key of the state imported at `block`. Returns whether the key held
/// a value before.
pub(crate) fn import<K: redb::Key + 'static>(
    trie: &mut Trie<'_, K>,
    key: &K::SelfType<'_>,
    value: &StorageBytes<&[u8]>,
    block: u32,
) -> Result<bool, StoreError> {
    let before = trie.head.get(key)?.map(|row| matches!(row.value().held, Held::Out(_)));
    if !put(trie, key, value, &History::at(block))? && before == Some(true) {
        let _ = trie.values.remove(key)?;
    }
    Ok(before.is_some())
}

/// Writes a drained generation's newest version of `key`: `value`, or its deletion, at `block`,
/// with `range`, the file range holding the generation, among the key's ranges. Returns whether
/// the key held a value before.
pub(crate) fn write<K: redb::Key + 'static>(
    trie: &mut Trie<'_, K>,
    key: &K::SelfType<'_>,
    value: Option<&StorageBytes<&[u8]>>,
    block: u32,
    range: u32,
) -> Result<bool, StoreError> {
    let was_live;
    let (external, dead, ranges) = match trie.head.get(key)? {
        Some(row) => {
            was_live = true;
            let row = row.value();
            (matches!(row.held, Held::Out(_)), false, Ranges::with(Some(&row.history), range))
        }
        None => {
            was_live = false;
            match trie.graves.get(key)? {
                Some(grave) => (false, true, Ranges::with(Some(&grave.value()), range)),
                None => (false, false, Ranges::with(None, range)),
            }
        }
    };
    let history = History::new(block, &ranges);
    match value {
        Some(value) => {
            if !put(trie, key, value, &history)? && external {
                let _ = trie.values.remove(key)?;
            }
            if dead {
                let _ = trie.graves.remove(key)?;
            }
        }
        None => {
            if was_live {
                let _ = trie.head.remove(key)?;
            }
            if external {
                let _ = trie.values.remove(key)?;
            }
            let _ = trie.graves.insert(key, history)?;
        }
    }
    Ok(was_live)
}

/// Writes `key`'s head row again with the ranges `change` derives from its history, its value
/// and block kept; `change` answering `None` leaves the row as it is. The row's value or hash is
/// copied once, to release the table's borrow. Returns whether the key has a head row.
fn rehead<K: redb::Key + 'static, F: FnOnce(&History<'_>) -> Option<Ranges>>(
    head: &mut redb::Table<'_, K, Row<'static>>,
    key: &K::SelfType<'_>,
    change: F,
) -> Result<bool, StoreError> {
    let Some(guard) = head.get(key)? else { return Ok(false) };
    let row = guard.value();
    let Some(ranges) = change(&row.history) else { return Ok(true) };
    let external = matches!(row.held, Held::Out(_));
    let (hashed, payload, block) = (row.hashed, Vec::from(row.payload()), row.history.block);
    drop(guard);
    let held = if external {
        Held::Out(
            <&[u8; HASH]>::try_from(payload.as_slice()).expect("a hash copied from a head row"),
        )
    } else {
        Held::Inline(&payload)
    };
    let _ = head.insert(key, Row { hashed, held, history: History::new(block, &ranges) })?;
    Ok(true)
}

/// Revises only the range list of an existing row. A grave without ranges has no history left.
fn update_ranges<K: redb::Key + 'static, F: Fn(&History<'_>) -> Option<Ranges>>(
    trie: &mut Trie<'_, K>,
    key: &K::SelfType<'_>,
    change: F,
) -> Result<(), StoreError> {
    if rehead(&mut trie.head, key, &change)? {
        return Ok(());
    }
    let (block, ranges) = {
        let Some(row) = trie.graves.get(key)? else { return Ok(()) };
        let grave = row.value();
        let Some(ranges) = change(&grave) else { return Ok(()) };
        (grave.block, ranges)
    };
    if ranges.is_empty() {
        let _ = trie.graves.remove(key)?;
    } else {
        let _ = trie.graves.insert(key, History::new(block, &ranges))?;
    }
    Ok(())
}

/// Drops file range `range`, whose kept files no longer hold `key`, from the key's ranges. A
/// grave left with none is removed: no kept file holds its history. A key whose row no longer
/// names the range, or that has none left, was forgotten by a pruning pass whose chain database
/// commit a crash lost, which the next pass repeats.
pub(crate) fn forget<K: redb::Key + 'static>(
    trie: &mut Trie<'_, K>,
    key: &K::SelfType<'_>,
    range: u32,
) -> Result<(), StoreError> {
    update_ranges(trie, key, |history| {
        if history.runs().any(|run| run.contains(&range)) {
            Some(Ranges::without(history, range))
        } else {
            None
        }
    })
}

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing;

#[cfg(test)]
pub(crate) mod tests {
    use redb::{ReadableTable as _, ReadableTableMetadata as _, Value as _};
    use shukuzo_core::merkle::StorageBytes;

    use crate::state::flat::{History, Ranges, Row, Trie};

    mod reads;
    mod scans;

    impl Ranges {
        /// Ascending ranges, each once.
        pub(crate) fn ascending(ranges: impl IntoIterator<Item = u32>) -> Self {
            Self::of(ranges.into_iter().map(|range| range..=range))
        }
    }

    /// Sets `key`'s flat state: `value` with `history` as its head row, or with `None` a grave.
    pub(crate) fn set<K: redb::Key + 'static>(
        trie: &mut Trie<'_, K>,
        key: &K::SelfType<'_>,
        value: Option<StorageBytes<&[u8]>>,
        history: History<'_>,
    ) {
        let external = trie
            .head
            .remove(key)
            .unwrap()
            .is_some_and(|row| matches!(row.value().held, crate::state::flat::Held::Out(_)));
        match value {
            Some(value) => {
                if !crate::state::flat::put(trie, key, &value, &history).unwrap() && external {
                    let _ = trie.values.remove(key).unwrap();
                }
                let _ = trie.graves.remove(key).unwrap();
            }
            None => {
                if external {
                    let _ = trie.values.remove(key).unwrap();
                }
                let _ = trie.graves.insert(key, history).unwrap();
            }
        }
    }

    /// Sets `key`'s flat state in `tables` of `write`: `value` written at `block` in no file
    /// range, or with `None` a grave at `block`.
    pub(crate) fn insert<K: redb::Key + 'static>(
        write: &redb::WriteTransaction,
        tables: crate::state::flat::Definitions<K>,
        key: K::SelfType<'_>,
        value: Option<StorageBytes<&[u8]>>,
        block: u32,
    ) {
        let mut trie = Trie::open(write, &tables).unwrap();
        set(&mut trie, &key, value, History::at(block));
    }

    /// A key's flat state as a test reads it: its value, `None` for a grave, its block and runs.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct Fact {
        pub value: Option<StorageBytes<Vec<u8>>>,
        pub block: u32,
        pub runs: Vec<core::ops::RangeInclusive<u32>>,
    }

    fn fact_of(value: Option<StorageBytes<&[u8]>>, history: &History<'_>) -> Fact {
        Fact {
            value: value
                .map(|value| StorageBytes { hashed: value.hashed, bytes: value.bytes.to_vec() }),
            block: history.block,
            runs: history.runs().collect(),
        }
    }

    /// `key`'s flat state in `tables` of `read`: its head row with its value, or its grave.
    pub(crate) fn fact<K: redb::Key + 'static>(
        read: &redb::ReadTransaction,
        tables: crate::state::flat::Definitions<K>,
        key: K::SelfType<'_>,
    ) -> Option<Fact> {
        let found = crate::state::flat::find::<crate::state::flat::Found, _>(
            &read.open_table(tables.head).unwrap(),
            &read.open_table(tables.values).unwrap(),
            &read.open_table(tables.graves).unwrap(),
            &key,
        )
        .unwrap()?;
        Some(fact_of(found.value(), &found.history()))
    }

    /// Every key's flat state in `tables` of `read`, by encoded key, with the `values` rows no
    /// head row names.
    pub(crate) fn facts<K: redb::Key + 'static>(
        read: &redb::ReadTransaction,
        tables: crate::state::flat::Definitions<K>,
    ) -> (std::collections::BTreeMap<Vec<u8>, Fact>, usize) {
        let head = read.open_table(tables.head).unwrap();
        let values = read.open_table(tables.values).unwrap();
        let mut facts = std::collections::BTreeMap::new();
        let mut referenced = 0;
        for row in head.iter().unwrap() {
            let (key, row) = row.unwrap();
            let value = crate::state::flat::value(&values, key.value(), &row.value()).unwrap();
            referenced += usize::from(value.external.is_some());
            let encoded = K::as_bytes(&key.value()).as_ref().to_vec();
            let _ = facts.insert(encoded, fact_of(Some(value.get()), &row.value().history));
        }
        for row in read.open_table(tables.graves).unwrap().iter().unwrap() {
            let (key, grave) = row.unwrap();
            let encoded = K::as_bytes(&key.value()).as_ref().to_vec();
            assert!(facts.insert(encoded, fact_of(None, &grave.value())).is_none());
        }
        let stray = usize::try_from(values.len().unwrap()).unwrap() - referenced;
        (facts, stray)
    }

    fn history(ranges: &Ranges) -> History<'_> {
        History::new(7, ranges)
    }

    #[test]
    fn rows_round_trip_their_value_block_and_ranges() {
        let hash = [0xAB; crate::state::flat::HASH];
        let cases = [
            Ranges::ascending([1, 2, 3, 9, 4_000]),
            Ranges::ascending([]),
            Ranges::ascending([0]),
            Ranges::ascending([1, 3, 5, 100, 20_000, 1_100_000_000]),
        ];
        for ranges in &cases {
            for block in [42, 8_874_495] {
                let grave = History::new(block, ranges);
                let encoded_grave = History::as_bytes(&grave);
                let (checked_grave, trailing) =
                    History::decode::<true>(&encoded_grave).expect("valid grave");
                assert_eq!(trailing, b"");
                assert_eq!(checked_grave, grave);
                assert_eq!(History::from_bytes(&encoded_grave), checked_grave);
                for hashed in [false, true] {
                    for held in [
                        crate::state::flat::Held::Inline(&[][..]),
                        crate::state::flat::Held::Inline(&b"value"[..]),
                        crate::state::flat::Held::Inline(&[0x5A; crate::state::flat::BOUND][..]),
                        crate::state::flat::Held::Out(&hash),
                    ] {
                        let row = Row { hashed, held, history: grave };
                        let encoded = Row::as_bytes(&row);
                        let checked = Row::decode::<true>(&encoded).expect("valid row");
                        let unchecked = Row::decode::<false>(&encoded).expect("unchecked row");
                        assert_eq!(unchecked, checked);
                        assert_eq!(checked, row);
                        assert_eq!(crate::state::flat::admitted(&encoded).unwrap(), row);
                        assert_eq!(Row::from_bytes(&encoded), checked);
                    }
                }
            }
        }
        let ranges = &cases[0];
        let runs = history(ranges).runs().collect::<Vec<_>>();
        assert_eq!(runs, [1..=3, 9..=9, 4_000..=4_000]);
        assert_eq!(Ranges::ascending([]).0, [0]);
        assert!(Ranges::ascending([]).is_empty());
    }

    #[test]
    fn admission_refuses_a_long_inline_value_and_a_short_hash() {
        let ranges = Ranges::ascending([1]);
        let long = [1; crate::state::flat::BOUND + 1];
        let row = Row {
            hashed: true,
            held: crate::state::flat::Held::Inline(&long),
            history: History::new(1, &ranges),
        };
        assert!(matches!(
            crate::state::flat::admitted(&Row::as_bytes(&row)),
            Err(crate::StoreError::MalformedRecord)
        ));
        let mut short = Row::as_bytes(&Row {
            hashed: true,
            held: crate::state::flat::Held::Out(&[1; 32]),
            history: History::new(1, &ranges),
        });
        let _ = short.pop();
        assert!(matches!(
            crate::state::flat::admitted(&short),
            Err(crate::StoreError::MalformedRecord)
        ));
    }

    #[test]
    fn older_fixture_ranges_preserve_the_head_until_the_last_grave_range_is_pruned() {
        let directory = shukuzo_test_utils::directory::scratch();
        let db = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let mut trie = Trie::open(&write, &crate::state::flat::MAIN).unwrap();
        let key = b"key".as_slice();
        let value = StorageBytes { hashed: false, bytes: b"new".as_slice() };
        assert!(!crate::state::flat::write(&mut trie, &key, Some(&value), 64, 2).unwrap());
        crate::state::flat::testing::remember(&mut trie, &key, 0).unwrap();
        {
            let row = trie.head.get(key).unwrap().unwrap();
            assert_eq!(row.value().payload(), value.bytes);
            assert_eq!(row.value().history, History::new(64, &Ranges::ascending([0, 2])));
        }
        assert!(crate::state::flat::write(&mut trie, &key, None, 65, 2).unwrap());
        crate::state::flat::testing::remember(&mut trie, &key, 1).unwrap();
        for range in [0, 1] {
            crate::state::flat::forget(&mut trie, &key, range).unwrap();
        }
        assert_eq!(
            trie.graves.get(key).unwrap().unwrap().value(),
            History::new(65, &Ranges::ascending([2]))
        );
        crate::state::flat::forget(&mut trie, &key, 2).unwrap();
        assert!(trie.graves.get(key).unwrap().is_none());
    }

    #[test]
    fn check_store_refuses_a_grave_with_bytes_past_its_ranges() {
        let directory = tempfile::tempdir().unwrap();
        let db = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let graves = redb::TableDefinition::<
            crate::state::flat::MainKey,
            crate::store::Stored<History<'_>>,
        >::new(redb::TableHandle::name(&crate::state::flat::MAIN.graves));
        let ranges = Ranges::ascending([1, 5]);
        let grave = History::as_bytes(&History::new(1, &ranges));
        let long = [grave.as_slice(), &[0]].concat();
        for (bytes, refused) in [(grave.as_slice(), false), (long.as_slice(), true)] {
            let write = db.begin_write().unwrap();
            crate::state::flat::create(&write).unwrap();
            let _ = write.open_table(graves).unwrap().insert(&b"key"[..], bytes).unwrap();
            write.commit().unwrap();
            let checked =
                crate::state::flat::check_graves(&redb::ReadableDatabase::begin_read(&db).unwrap());
            assert!(matches!(
                (checked, refused),
                (Ok(()), false) | (Err(crate::StoreError::MalformedRecord), true)
            ));
        }
    }

    #[test]
    fn a_key_written_in_every_range_costs_one_run() {
        let mut ranges = Ranges::with(None, 2_166);
        for range in 2_167..2_300 {
            ranges = Ranges::with(Some(&history(&ranges)), range);
        }
        let whole = 2_166..=2_299;
        assert_eq!(history(&ranges).runs().collect::<Vec<_>>(), [whole]);
        // A count, two bytes of first range and two of length.
        assert_eq!(ranges.0.len(), 5);
        let first = Ranges::with(None, 2_166);
        let written = Row::as_bytes(&Row {
            hashed: true,
            held: crate::state::flat::Held::Inline(b"value"),
            history: history(&first),
        });
        assert_eq!(written.len(), 1 + 4 + 1 + 2 + 1 + b"value".len());
    }

    #[test]
    fn ranges_join_split_and_select() {
        let ranges = Ranges::ascending([3, 5, 6, 10]);
        let held = history(&ranges);
        assert_eq!(held.latest(2), None);
        assert_eq!(held.latest(3), Some(3));
        assert_eq!(held.latest(4), Some(3));
        assert_eq!(held.latest(6), Some(6));
        assert_eq!(held.latest(9), Some(6));
        assert_eq!(held.latest(u32::MAX), Some(10));
        assert_eq!(held.next(0), Some(3));
        assert_eq!(held.next(4), Some(5));
        assert_eq!(held.next(6), Some(6));
        assert_eq!(held.next(7), Some(10));
        assert_eq!(held.next(11), None);
        for (added, expected) in [
            (4, vec![3..=6, 10..=10]),
            (0, vec![0..=0, 3..=3, 5..=6, 10..=10]),
            (5, vec![3..=3, 5..=6, 10..=10]),
            (11, vec![3..=3, 5..=6, 10..=11]),
            (20, vec![3..=3, 5..=6, 10..=10, 20..=20]),
        ] {
            let with = Ranges::with(Some(&held), added);
            assert_eq!(history(&with).runs().collect::<Vec<_>>(), expected, "{added}");
        }
        for (removed, expected) in [
            (5, vec![3..=3, 6..=6, 10..=10]),
            (6, vec![3..=3, 5..=5, 10..=10]),
            (4, vec![3..=3, 5..=6, 10..=10]),
            (10, vec![3..=3, 5..=6]),
        ] {
            let without = Ranges::without(&held, removed);
            assert_eq!(history(&without).runs().collect::<Vec<_>>(), expected, "{removed}");
        }
        let one = Ranges::ascending([4]);
        assert!(Ranges::without(&history(&one), 4).is_empty());
        let three = Ranges::ascending([4, 5, 6]);
        assert_eq!(
            history(&Ranges::without(&history(&three), 5)).runs().collect::<Vec<_>>(),
            [4..=4, 6..=6]
        );
        let histories: [&[u32]; 6] =
            [&[], &[5], &[1, 2, 3], &[1, 2, 3, 9, 4_000], &[4, 6], &[0, 1, 7, 8, 9, 11]];
        for held in histories {
            let ranges = Ranges::ascending(held.iter().copied());
            for range in 0..=12 {
                let mut set = held.iter().copied().collect::<std::collections::BTreeSet<_>>();
                let _ = set.insert(range);
                let expected = Ranges::ascending(set);
                assert_eq!(Ranges::with(Some(&history(&ranges)), range), expected);
            }
            if held.is_empty() {
                assert_eq!(Ranges::with(None, 3), Ranges::ascending([3]));
            }
        }
    }
}
