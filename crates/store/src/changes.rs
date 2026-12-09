use shukuzo_core::merkle::StorageBytes;

use crate::StoreError;
use crate::block::Key;
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use redb::{Table, TableDefinition};
use sp_state_machine::{ChildStorageCollection, StorageCollection};
use sp_storage::StateVersion;

/// Stack buffer size for streaming `Changes` reads and buffered zstd writes.
const READ_BUFFER: usize = 4096;

/// Maximum byte slice growth per read iteration on untrusted `Changes` streams.
const READ_CHUNK: usize = 65_536;

/// Initial item reservation cap when streaming untrusted `Changes` counts.
const INITIAL_ITEMS: usize = 64;

/// Length in bytes of a main-trie boundary prefix key (`merkle::Key::Prefix`).
const PREFIX_BYTES: usize = 32;

/// Maximum encoded length of a SCALE `Compact<u32>`.
const COMPACT_MAX_BYTES: usize = 5;

/// Bits per word in the compact `u64` bitsets.
const BITS_PER_WORD: usize = 64;

/// Bit 31 of `merkle_and_version` stores `StateVersion::V1`; bits `0..31` store `merkle`.
/// Every format-3 storage row encodes to at least 2 bytes, so any `Changes` fitting `u32::MAX`
/// bytes has strictly fewer than `2^31` storage rows.
const VERSION_BIT: u32 = 1 << 31;

/// Metadata allocated only when a block has deletions, children, or merkle flags.
struct Extra {
    /// One bit per item (`0..items`), set where the item is a deletion (`None`); empty when none.
    absent: Box<[u64]>,
    /// Two bits per merkle item (`m = 0..merkle_len`): bit `2 * m` is `hashed`, bit `2 * m + 1`
    /// is `Key::ChildRoots` (whose key occupies zero bytes in `keys`); empty when all zero.
    merkle_flags: Box<[u64]>,
    /// Each child's key end offset in `keys` and first storage item, in child order.
    children: Box<[(u32, u32)]>,
}

/// Canonical changes shared by held blocks and finalized generations; no full state or node cache.
/// No copy exists: every owner shares one `Arc`. Keys and values live in flat exact-size byte
/// slices indexed by full-width `u32` end offsets, so lookups and ordered steps read in place
/// without decoding SCALE length prefixes: storage items `0..merkle` (main rows, then each child's
/// rows), then merkle items `merkle..items`, with child keys at the end of `keys`.
pub(crate) struct Changes {
    number: u32,
    /// First merkle item in bits `0..31` and `StateVersion` in bit 31.
    merkle_and_version: u32,
    /// Item keys (`0..items`) followed by child keys (`0..children`).
    keys: Box<[u8]>,
    /// Present item values (`0..items`); absent items contribute zero bytes.
    values: Box<[u8]>,
    /// Full-width `(key_end, val_end)` offsets of each item (`0..items`).
    ends: Box<[(u32, u32)]>,
    /// Deletions, merkle flags and child index; `None` when all three are empty.
    extra: Option<Box<Extra>>,
}

const _: () = assert!(size_of::<Changes>() == 64, "Changes keeps a 64-byte inline header");

/// A run of storage rows of one namespace, read in place.
#[derive(Clone)]
pub(crate) struct StorageRows<'changes> {
    changes: &'changes Changes,
    items: core::ops::Range<u32>,
}

impl<'changes> StorageRows<'changes> {
    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The row at `index`, which the caller keeps below `len`.
    pub(crate) fn row(&self, index: usize) -> (&'changes [u8], Option<&'changes [u8]>) {
        self.changes.storage_row(self.item(index))
    }

    pub(crate) fn get(&self, index: usize) -> Option<(&'changes [u8], Option<&'changes [u8]>)> {
        if index < self.len() { Some(self.row(index)) } else { None }
    }

    /// The key of the row at `index`, without reading its value.
    pub(crate) fn key_at(&self, index: usize) -> Option<&'changes [u8]> {
        if index < self.len() { Some(self.changes.storage_key(self.item(index))) } else { None }
    }

    /// The item of the row at `index`.
    pub(crate) fn item(&self, index: usize) -> u32 {
        self.items.start + narrow(index)
    }

    pub(crate) fn iter(
        &self,
    ) -> impl DoubleEndedIterator<Item = (&'changes [u8], Option<&'changes [u8]>)> + ExactSizeIterator
    {
        let changes = self.changes;
        self.items.clone().map(move |item| changes.storage_row(item))
    }

    /// The number of leading rows whose key satisfies `before`, as `slice::partition_point`.
    pub(crate) fn partition_point(&self, mut before: impl FnMut(&'changes [u8]) -> bool) -> usize {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if before(self.changes.storage_key(self.item(middle))) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// The owned rows, for the SDK calls that take a `StorageCollection`.
    pub(crate) fn to_vec(&self) -> StorageCollection {
        self.iter().map(|(key, value)| (Vec::from(key), value.map(Vec::from))).collect()
    }
}

/// The refusal of changes whose offsets would not fit a `u32`.
const BEYOND_OFFSETS: &str = "encoding beyond u32 offsets";

/// An offset or count as an index.
fn widen(value: u32) -> usize {
    usize::try_from(value).expect("a u32 fits in usize on every target")
}

/// A length or position the checked buffer bounds, as an offset or count.
fn narrow(value: usize) -> u32 {
    u32::try_from(value).expect("a length within the checked buffer fits a u32")
}

/// Marks bit `index` in a compact `u64` bitset, allocating only when a bit is marked.
fn mark_bit(bits: &mut Vec<u64>, index: usize) {
    let word = index / BITS_PER_WORD;
    let bit = narrow(index % BITS_PER_WORD);
    if bits.len() <= word {
        bits.resize(word + 1, 0);
    }
    if let Some(slot) = bits.get_mut(word) {
        *slot |= 1_u64.wrapping_shl(bit);
    }
}

/// Whether bit `index` is set in a compact `u64` bitset.
fn bit_set(bits: &[u64], index: usize) -> bool {
    let word = index / BITS_PER_WORD;
    let bit = narrow(index % BITS_PER_WORD);
    bits.get(word).is_some_and(|slot| (slot & 1_u64.wrapping_shl(bit)) != 0)
}

/// Packs `merkle` (strictly below `2^31`) and `version` into one `u32`.
fn pack_merkle_version(merkle: u32, version: StateVersion) -> u32 {
    // reason: every format-3 storage row encodes to at least 2 bytes, so `merkle < 2^31`.
    assert!(merkle < VERSION_BIT, "merkle item count fits in 31 bits");
    match version {
        StateVersion::V0 => merkle,
        StateVersion::V1 => merkle | VERSION_BIT,
    }
}

/// Start and end key offsets for `index` in `ends`.
fn key_span(ends: &[(u32, u32)], index: usize) -> (usize, usize) {
    let start = match index.checked_sub(1) {
        Some(previous) => widen(ends.get(previous).expect("an index below the item count").0),
        None => 0,
    };
    let end = widen(ends.get(index).expect("an index below the item count").0);
    (start, end)
}

/// Start and end value offsets for `index` in `ends`.
fn value_span(ends: &[(u32, u32)], index: usize) -> (usize, usize) {
    let start = match index.checked_sub(1) {
        Some(previous) => widen(ends.get(previous).expect("an index below the item count").1),
        None => 0,
    };
    let end = widen(ends.get(index).expect("an index below the item count").1);
    (start, end)
}

/// One merkle row of a block's changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MerkleRow<'input> {
    /// The key's main-trie bytes, which `Entry::of` maps back to its key.
    pub key: &'input [u8],
    /// The flagged value, or `None` for a removal.
    pub value: Option<StorageBytes<&'input [u8]>>,
}

/// Exact format-3 SCALE byte size and flat-buffer capacities of owned changes.
struct Measured {
    scale: u64,
    items: usize,
    keys: usize,
    values: usize,
}

/// Exact byte length of `Compact::<u32>(length)` in SCALE, refusing lengths past `u32::MAX`.
fn compact_size(length: usize) -> Result<u64, StoreError> {
    let Ok(narrowed) = u32::try_from(length) else { return Err(StoreError::ChangesTooLarge) };
    Ok(if narrowed < 1 << 6 {
        1
    } else if narrowed < 1 << 14 {
        2
    } else if narrowed < 1 << 30 {
        4
    } else {
        5
    })
}

/// Adds `added` to `total`, refusing when the format-3 SCALE size exceeds `u32::MAX`.
fn add_scale(total: &mut u64, added: u64) -> Result<(), StoreError> {
    let Some(next) = total.checked_add(added) else { return Err(StoreError::ChangesTooLarge) };
    if next > u64::from(u32::MAX) {
        return Err(StoreError::ChangesTooLarge);
    }
    *total = next;
    Ok(())
}

/// Adds the SCALE encoded length of a byte vector of `length` bytes to `total`.
fn add_scale_bytes(total: &mut u64, length: usize) -> Result<(), StoreError> {
    add_scale(total, compact_size(length)?)?;
    let Ok(wide) = u64::try_from(length) else { return Err(StoreError::ChangesTooLarge) };
    add_scale(total, wide)
}

/// Whether `key` is canonical under `merkle::Entry::of`, matching `merkle::Key::decode`.
fn canonical_merkle_key(key: &shukuzo_core::merkle::Key<Box<[u8]>>) -> bool {
    let prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    match key {
        shukuzo_core::merkle::Key::Prefix(bytes) => !bytes.starts_with(prefix),
        shukuzo_core::merkle::Key::Short(bytes) => {
            bytes.len() < PREFIX_BYTES && !bytes.starts_with(prefix)
        }
        shukuzo_core::merkle::Key::ChildRoots => true,
    }
}

/// Accumulates format-3 SCALE size and flat sizes for one storage collection.
fn measure_storage(rows: &StorageCollection, measured: &mut Measured) -> Result<(), StoreError> {
    add_scale(&mut measured.scale, compact_size(rows.len())?)?;
    for (key, value) in rows {
        add_scale_bytes(&mut measured.scale, key.len())?;
        measured.keys += key.len();
        measured.items += 1;
        match value {
            None => add_scale(&mut measured.scale, 1)?,
            Some(bytes) => {
                add_scale(&mut measured.scale, 1)?;
                add_scale_bytes(&mut measured.scale, bytes.len())?;
                measured.values += bytes.len();
            }
        }
    }
    Ok(())
}

/// Accumulates format-3 SCALE size and flat sizes for `merkle`.
fn measure_merkle(
    merkle: &[crate::unfinalized::MerkleRow],
    measured: &mut Measured,
) -> Result<(), StoreError> {
    add_scale(&mut measured.scale, compact_size(merkle.len())?)?;
    for (key, value) in merkle {
        assert!(canonical_merkle_key(key), "encoded changes always walk");
        match key {
            shukuzo_core::merkle::Key::Prefix(_) => {
                add_scale(&mut measured.scale, 33)?;
                measured.keys += 32;
            }
            shukuzo_core::merkle::Key::Short(bytes) => {
                add_scale(&mut measured.scale, 1)?;
                add_scale_bytes(&mut measured.scale, bytes.len())?;
                measured.keys += bytes.len();
            }
            shukuzo_core::merkle::Key::ChildRoots => add_scale(&mut measured.scale, 1)?,
        }
        measured.items += 1;
        match value {
            None => add_scale(&mut measured.scale, 1)?,
            Some(stored) => {
                add_scale(&mut measured.scale, 2)?;
                add_scale_bytes(&mut measured.scale, stored.bytes.len())?;
                measured.values += stored.bytes.len();
            }
        }
    }
    Ok(())
}

/// Measures exact format-3 SCALE size and flat capacities, refusing inputs beyond `u32::MAX`.
fn measure(
    main: &StorageCollection,
    children: &ChildStorageCollection,
    merkle: &[crate::unfinalized::MerkleRow],
) -> Result<Measured, StoreError> {
    let mut measured = Measured { scale: 5, items: 0, keys: 0, values: 0 };
    measure_storage(main, &mut measured)?;
    add_scale(&mut measured.scale, compact_size(children.len())?)?;
    for (child, rows) in children {
        add_scale_bytes(&mut measured.scale, child.len())?;
        measured.keys += child.len();
        measure_storage(rows, &mut measured)?;
    }
    measure_merkle(merkle, &mut measured)?;
    Ok(measured)
}

/// Flat-buffer accumulator shared by `Changes::new` and streaming `Changes::read`.
struct Builder {
    keys: Vec<u8>,
    values: Vec<u8>,
    ends: Vec<(u32, u32)>,
    absent: Vec<u64>,
    merkle_flags: Vec<u64>,
}

impl Builder {
    fn exact(measured: &Measured) -> Self {
        Self {
            keys: Vec::with_capacity(measured.keys),
            values: Vec::with_capacity(measured.values),
            ends: Vec::with_capacity(measured.items),
            absent: Vec::new(),
            merkle_flags: Vec::new(),
        }
    }

    fn streaming(initial_items: usize) -> Self {
        Self {
            keys: Vec::new(),
            values: Vec::new(),
            ends: Vec::with_capacity(initial_items),
            absent: Vec::new(),
            merkle_flags: Vec::new(),
        }
    }

    fn push_storage(&mut self, key: &[u8], value: Option<&[u8]>) {
        let item = self.ends.len();
        self.keys.extend_from_slice(key);
        match value {
            Some(bytes) => self.values.extend_from_slice(bytes),
            None => mark_bit(&mut self.absent, item),
        }
        self.ends.push((narrow(self.keys.len()), narrow(self.values.len())));
    }

    fn push_merkle(
        &mut self,
        merkle_index: usize,
        key: &shukuzo_core::merkle::Key<Box<[u8]>>,
        value: Option<&StorageBytes<Vec<u8>>>,
    ) {
        let item = self.ends.len();
        match key {
            shukuzo_core::merkle::Key::Prefix(bytes) => self.keys.extend_from_slice(bytes),
            shukuzo_core::merkle::Key::Short(bytes) => self.keys.extend_from_slice(bytes),
            shukuzo_core::merkle::Key::ChildRoots => {
                mark_bit(&mut self.merkle_flags, 2 * merkle_index + 1);
            }
        }
        match value {
            None => mark_bit(&mut self.absent, item),
            Some(stored) => {
                if stored.hashed {
                    mark_bit(&mut self.merkle_flags, 2 * merkle_index);
                }
                self.values.extend_from_slice(&stored.bytes);
            }
        }
        self.ends.push((narrow(self.keys.len()), narrow(self.values.len())));
    }

    fn finish(
        self,
        number: u32,
        version: StateVersion,
        merkle: u32,
        children: Vec<(u32, u32)>,
    ) -> Changes {
        let extra = if self.absent.is_empty() && self.merkle_flags.is_empty() && children.is_empty()
        {
            None
        } else {
            Some(Box::new(Extra {
                absent: self.absent.into_boxed_slice(),
                merkle_flags: self.merkle_flags.into_boxed_slice(),
                children: children.into_boxed_slice(),
            }))
        };
        Changes {
            number,
            merkle_and_version: pack_merkle_version(merkle, version),
            keys: self.keys.into_boxed_slice(),
            values: self.values.into_boxed_slice(),
            ends: self.ends.into_boxed_slice(),
            extra,
        }
    }
}

/// Whether a decoded merkle key's bytes were stored in `keys` or are `Key::ChildRoots`.
enum MerkleKeyKind {
    Stored,
    ChildRoots,
}

/// Buffered reader enforcing the `u32::MAX` inner format-3 SCALE byte limit without an
/// intermediate full-frame buffer.
struct Limited<R> {
    inner: R,
    buf: [u8; READ_BUFFER],
    pos: usize,
    filled: usize,
    count: u64,
    io_failed: bool,
}

impl<R: std::io::Read> Limited<R> {
    fn new(inner: R) -> Self {
        Self { inner, buf: [0; READ_BUFFER], pos: 0, filled: 0, count: 0, io_failed: false }
    }

    fn check_limit(&mut self, added: u64) -> Result<(), parity_scale_codec::Error> {
        let Some(next) = self.count.checked_add(added) else {
            return Err(parity_scale_codec::Error::from(BEYOND_OFFSETS));
        };
        if next > u64::from(u32::MAX) {
            return Err(parity_scale_codec::Error::from(BEYOND_OFFSETS));
        }
        self.count = next;
        Ok(())
    }

    fn refill(&mut self) -> Result<usize, parity_scale_codec::Error> {
        loop {
            match self.inner.read(&mut self.buf) {
                Ok(read) => {
                    self.pos = 0;
                    self.filled = read;
                    return Ok(read);
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => {
                    self.io_failed = true;
                    return Err(parity_scale_codec::Error::from("unreadable Changes input"));
                }
            }
        }
    }

    fn read_exact_inner(&mut self, mut dest: &mut [u8]) -> Result<(), parity_scale_codec::Error> {
        while !dest.is_empty() {
            match self.inner.read(dest) {
                Ok(0) => return Err(parity_scale_codec::Error::from("not enough Changes input")),
                Ok(read) => {
                    let Some((_, tail)) = dest.split_at_mut_checked(read) else {
                        return Err(parity_scale_codec::Error::from("not enough Changes input"));
                    };
                    dest = tail;
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => {
                    self.io_failed = true;
                    return Err(parity_scale_codec::Error::from("unreadable Changes input"));
                }
            }
        }
        Ok(())
    }

    fn read_bytes_into(
        &mut self,
        dest: &mut Vec<u8>,
        length: u32,
    ) -> Result<(), parity_scale_codec::Error> {
        let mut remaining = widen(length);
        if remaining == 0 {
            return Ok(());
        }
        self.check_limit(u64::from(length))?;
        if dest.is_empty() && remaining <= READ_CHUNK {
            dest.reserve_exact(remaining);
        }
        while remaining > 0 {
            if self.pos < self.filled {
                let take = remaining.min(self.filled - self.pos);
                let chunk = self
                    .buf
                    .get(self.pos..self.pos + take)
                    .expect("buffered bytes lie within the read buffer");
                dest.extend_from_slice(chunk);
                self.pos += take;
                remaining -= take;
            } else if remaining <= self.buf.len() {
                if self.refill()? == 0 {
                    return Err(parity_scale_codec::Error::from("not enough Changes input"));
                }
            } else {
                let step = remaining.min(READ_CHUNK);
                let start = dest.len();
                dest.resize(start + step, 0);
                let target =
                    dest.get_mut(start..start + step).expect("resized buffer holds the read step");
                self.read_exact_inner(target)?;
                remaining -= step;
            }
        }
        Ok(())
    }

    fn ensure_eof(&mut self) -> Result<(), parity_scale_codec::Error> {
        if self.pos < self.filled || self.refill()? != 0 {
            return Err(parity_scale_codec::Error::from("trailing Changes input"));
        }
        Ok(())
    }
}

impl<R: std::io::Read> parity_scale_codec::Input for Limited<R> {
    fn remaining_len(&mut self) -> Result<Option<usize>, parity_scale_codec::Error> {
        Ok(None)
    }

    fn read(&mut self, mut into: &mut [u8]) -> Result<(), parity_scale_codec::Error> {
        let Ok(length) = u64::try_from(into.len()) else {
            return Err(parity_scale_codec::Error::from(BEYOND_OFFSETS));
        };
        self.check_limit(length)?;
        while !into.is_empty() {
            if self.pos == self.filled && self.refill()? == 0 {
                return Err(parity_scale_codec::Error::from("not enough Changes input"));
            }
            let take = into.len().min(self.filled - self.pos);
            let Some((head, tail)) = into.split_at_mut_checked(take) else {
                return Err(parity_scale_codec::Error::from("not enough Changes input"));
            };
            let source = self
                .buf
                .get(self.pos..self.pos + take)
                .expect("buffered bytes lie within the read buffer");
            // reason: both slices have length `take`.
            for (dst, &src) in head.iter_mut().zip(source) {
                *dst = src;
            }
            self.pos += take;
            into = tail;
        }
        Ok(())
    }
}

/// One SCALE vector length from `input`.
fn read_length<R: std::io::Read>(input: &mut Limited<R>) -> Result<u32, parity_scale_codec::Error> {
    Ok(Compact::<u32>::decode(input)?.0)
}

/// Reads `count` storage rows directly into `builder`.
fn read_storage_rows<R: std::io::Read>(
    input: &mut Limited<R>,
    count: u32,
    builder: &mut Builder,
) -> Result<(), parity_scale_codec::Error> {
    for _ in 0..count {
        let item = builder.ends.len();
        let key_len = read_length(input)?;
        input.read_bytes_into(&mut builder.keys, key_len)?;
        match u8::decode(input)? {
            0 => mark_bit(&mut builder.absent, item),
            1 => {
                let value_len = read_length(input)?;
                input.read_bytes_into(&mut builder.values, value_len)?;
            }
            _ => return Err(parity_scale_codec::Error::from("invalid Option discriminant")),
        }
        builder.ends.push((narrow(builder.keys.len()), narrow(builder.values.len())));
    }
    Ok(())
}

/// Reads one canonical merkle key into `keys` or reports `ChildRoots`.
fn read_merkle_key<R: std::io::Read>(
    input: &mut Limited<R>,
    keys: &mut Vec<u8>,
) -> Result<MerkleKeyKind, parity_scale_codec::Error> {
    let child_prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    match u8::decode(input)? {
        0 => {
            let start = keys.len();
            input.read_bytes_into(keys, 32)?;
            let prefix = keys.get(start..).expect("merkle prefix was appended");
            if prefix.starts_with(child_prefix) {
                return Err(parity_scale_codec::Error::from("noncanonical main-trie entry"));
            }
            Ok(MerkleKeyKind::Stored)
        }
        1 => {
            let length = read_length(input)?;
            if widen(length) >= PREFIX_BYTES {
                return Err(parity_scale_codec::Error::from("noncanonical main-trie entry"));
            }
            let start = keys.len();
            input.read_bytes_into(keys, length)?;
            let short = keys.get(start..).expect("short merkle key was appended");
            if short.starts_with(child_prefix) {
                return Err(parity_scale_codec::Error::from("noncanonical main-trie entry"));
            }
            Ok(MerkleKeyKind::Stored)
        }
        2 => Ok(MerkleKeyKind::ChildRoots),
        _ => Err(parity_scale_codec::Error::from("invalid Key variant")),
    }
}

/// Reads `count` legacy format-3 merkle rows directly into `builder`.
fn read_merkle_rows<R: std::io::Read>(
    input: &mut Limited<R>,
    count: u32,
    builder: &mut Builder,
) -> Result<(), parity_scale_codec::Error> {
    for merkle_index in 0..widen(count) {
        let item = builder.ends.len();
        if matches!(read_merkle_key(input, &mut builder.keys)?, MerkleKeyKind::ChildRoots) {
            mark_bit(&mut builder.merkle_flags, 2 * merkle_index + 1);
        }
        match u8::decode(input)? {
            0 => mark_bit(&mut builder.absent, item),
            1 => {
                if bool::decode(input)? {
                    mark_bit(&mut builder.merkle_flags, 2 * merkle_index);
                }
                let value_len = read_length(input)?;
                input.read_bytes_into(&mut builder.values, value_len)?;
            }
            _ => return Err(parity_scale_codec::Error::from("invalid Option discriminant")),
        }
        builder.ends.push((narrow(builder.keys.len()), narrow(builder.values.len())));
    }
    Ok(())
}

/// Stack sink for encoding `Compact<u32>` without heap allocation.
struct StackBytes {
    bytes: [u8; COMPACT_MAX_BYTES],
    len: usize,
}

impl parity_scale_codec::Output for StackBytes {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            let slot = self.bytes.get_mut(self.len).expect("compact u32 fits in 5 bytes");
            *slot = byte;
            self.len += 1;
        }
    }
}

/// Writes `value` as a SCALE `Compact<u32>` without heap allocation.
fn write_compact(writer: &mut impl std::io::Write, value: u32) -> Result<(), StoreError> {
    let mut stack = StackBytes { bytes: [0; COMPACT_MAX_BYTES], len: 0 };
    Compact(value).encode_to(&mut stack);
    let encoded = stack.bytes.get(..stack.len).expect("compact u32 fits in 5 bytes");
    writer.write_all(encoded).map_err(StoreError::Write)
}

/// Writes `bytes` as a SCALE byte vector (`Compact(len)` then raw bytes).
fn write_bytes(writer: &mut impl std::io::Write, bytes: &[u8]) -> Result<(), StoreError> {
    write_compact(writer, narrow(bytes.len()))?;
    writer.write_all(bytes).map_err(StoreError::Write)
}

/// Writes `rows` in canonical format-3 SCALE layout.
fn write_storage_rows(
    writer: &mut impl std::io::Write,
    rows: &StorageRows<'_>,
) -> Result<(), StoreError> {
    write_compact(writer, narrow(rows.len()))?;
    for (key, value) in rows.iter() {
        write_bytes(writer, key)?;
        match value {
            None => writer.write_all(&[0]).map_err(StoreError::Write)?,
            Some(bytes) => {
                writer.write_all(&[1]).map_err(StoreError::Write)?;
                write_bytes(writer, bytes)?;
            }
        }
    }
    Ok(())
}

/// Writes `changes`' number, version, main and child storage rows in format-3 SCALE layout.
fn write_storage_encoded(
    writer: &mut impl std::io::Write,
    changes: &Changes,
) -> Result<(), StoreError> {
    writer.write_all(&changes.number.to_le_bytes()).map_err(StoreError::Write)?;
    let inner = match changes.version() {
        StateVersion::V0 => 0_u8,
        StateVersion::V1 => 1_u8,
    };
    writer.write_all(&[inner]).map_err(StoreError::Write)?;
    write_storage_rows(writer, &changes.main())?;
    write_compact(writer, narrow(changes.children_len()))?;
    for (child, rows) in changes.children() {
        write_bytes(writer, child)?;
        write_storage_rows(writer, &rows)?;
    }
    Ok(())
}

impl Changes {
    pub(crate) fn number(&self) -> u32 {
        self.number
    }

    pub(crate) fn version(&self) -> StateVersion {
        if (self.merkle_and_version & VERSION_BIT) == 0 {
            StateVersion::V0
        } else {
            StateVersion::V1
        }
    }

    fn absent_bits(&self) -> &[u64] {
        match &self.extra {
            Some(extra) => &extra.absent,
            None => &[],
        }
    }

    fn merkle_flag_bits(&self) -> &[u64] {
        match &self.extra {
            Some(extra) => &extra.merkle_flags,
            None => &[],
        }
    }

    fn child_entries(&self) -> &[(u32, u32)] {
        match &self.extra {
            Some(extra) => &extra.children,
            None => &[],
        }
    }

    /// The changes of block `number` under `version`, packed once into flat exact-size buffers,
    /// refused when their format-3 SCALE encoding would not fit a `u32`.
    pub(crate) fn new(
        number: u32,
        version: StateVersion,
        main: StorageCollection,
        children: ChildStorageCollection,
        merkle: impl AsRef<[crate::unfinalized::MerkleRow]>,
    ) -> Result<Self, StoreError> {
        let merkle = merkle.as_ref();
        let measured = measure(&main, &children, merkle)?;
        let mut builder = Builder::exact(&measured);
        for (key, value) in main {
            builder.push_storage(&key, value.as_deref());
        }
        let mut pending_children = Vec::with_capacity(children.len());
        for (child, rows) in children {
            let first = narrow(builder.ends.len());
            for (key, value) in rows {
                builder.push_storage(&key, value.as_deref());
            }
            pending_children.push((child, first));
        }
        let merkle_start = narrow(builder.ends.len());
        for (index, (key, value)) in merkle.iter().enumerate() {
            builder.push_merkle(index, key, value.as_ref());
        }
        let mut child_index = Vec::with_capacity(pending_children.len());
        for (child, first) in pending_children {
            builder.keys.extend_from_slice(&child);
            child_index.push((narrow(builder.keys.len()), first));
        }
        Ok(builder.finish(number, version, merkle_start, child_index))
    }

    /// Decodes format-3 SCALE changes directly from `input` into flat buffers.
    fn decode_stream<R: std::io::Read>(
        input: &mut Limited<R>,
    ) -> Result<Self, parity_scale_codec::Error> {
        let number = u32::decode(input)?;
        let version = StateVersion::decode(input)?;
        let main_count = read_length(input)?;
        let mut builder = Builder::streaming(widen(main_count).min(INITIAL_ITEMS));
        read_storage_rows(input, main_count, &mut builder)?;
        let child_count = read_length(input)?;
        let mut child_keys = Vec::new();
        let mut child_meta = Vec::with_capacity(widen(child_count).min(INITIAL_ITEMS));
        for _ in 0..child_count {
            let key_len = read_length(input)?;
            input.read_bytes_into(&mut child_keys, key_len)?;
            let first = narrow(builder.ends.len());
            child_meta.push((narrow(child_keys.len()), first));
            let row_count = read_length(input)?;
            read_storage_rows(input, row_count, &mut builder)?;
        }
        let merkle_start = narrow(builder.ends.len());
        let merkle_count = read_length(input)?;
        read_merkle_rows(input, merkle_count, &mut builder)?;
        input.ensure_eof()?;
        let base = narrow(builder.keys.len());
        builder.keys.extend_from_slice(&child_keys);
        let children = child_meta.into_iter().map(|(end, first)| (base + end, first)).collect();
        Ok(builder.finish(number, version, merkle_start, children))
    }

    /// The changes and their version that the store's own `bytes` encode: one zstd frame of their
    /// format-3 SCALE encoding, streamed directly into flat buffers.
    pub(crate) fn read(bytes: &[u8]) -> Result<(StateVersion, Self), StoreError> {
        let opened = zstd::stream::read::Decoder::with_buffer(bytes);
        let Ok(decoder) = opened else { return Err(StoreError::MalformedRecord) };
        let mut limited = Limited::new(decoder);
        let version = match StateVersion::decode(&mut limited) {
            Ok(version) => version,
            Err(_) if limited.io_failed => return Err(StoreError::MalformedRecord),
            Err(error) => return Err(StoreError::Decode(error)),
        };
        limited.count = 0;
        match Self::decode_stream(&mut limited) {
            Ok(changes) => Ok((version, changes)),
            Err(_) if limited.io_failed => Err(StoreError::MalformedRecord),
            Err(error) => Err(StoreError::Decode(error)),
        }
    }

    fn item_key(&self, item: u32) -> &[u8] {
        let (start, end) = key_span(&self.ends, widen(item));
        self.keys.get(start..end).expect("item key offsets lie within keys")
    }

    fn item_value(&self, item: u32) -> Option<&[u8]> {
        if bit_set(self.absent_bits(), widen(item)) {
            return None;
        }
        let (start, end) = value_span(&self.ends, widen(item));
        Some(self.values.get(start..end).expect("item value offsets lie within values"))
    }

    /// The key of the storage row at `item`, read directly from flat offsets.
    pub(crate) fn storage_key(&self, item: u32) -> &[u8] {
        self.item_key(item)
    }

    /// The value of the storage row at `item`, without reading its key.
    pub(crate) fn storage_value(&self, item: u32) -> Option<&[u8]> {
        self.item_value(item)
    }

    /// The storage row at `item`.
    pub(crate) fn storage_row(&self, item: u32) -> (&[u8], Option<&[u8]>) {
        (self.item_key(item), self.item_value(item))
    }

    /// The first item of child `index`'s rows; past the last child, the first merkle item.
    fn section(&self, index: usize) -> u32 {
        match self.child_entries().get(index) {
            Some((_, first)) => *first,
            None => self.merkle_item(),
        }
    }

    pub(crate) fn main(&self) -> StorageRows<'_> {
        let end = self.section(0);
        StorageRows { changes: self, items: 0..end }
    }

    /// How many children the changes write.
    pub(crate) fn children_len(&self) -> usize {
        self.child_entries().len()
    }

    /// The child at `index` in child order: its storage key and its rows.
    pub(crate) fn child(&self, index: usize) -> (&[u8], StorageRows<'_>) {
        let children = self.child_entries();
        let &(end, first) = children.get(index).expect("an index below the child count");
        let start = match index.checked_sub(1) {
            Some(previous) => {
                widen(children.get(previous).expect("previous child lies in bounds").0)
            }
            None => match self.ends.last() {
                Some(&(last, _)) => widen(last),
                None => 0,
            },
        };
        let key = self.keys.get(start..widen(end)).expect("child key offsets lie within keys");
        (key, StorageRows { changes: self, items: first..self.section(index + 1) })
    }

    pub(crate) fn children(&self) -> impl ExactSizeIterator<Item = (&[u8], StorageRows<'_>)> {
        (0..self.children_len()).map(|index| self.child(index))
    }

    /// The child holding the storage `item`, by position.
    pub(crate) fn child_of(&self, item: u32) -> Option<usize> {
        self.child_entries().partition_point(|(_, first)| *first <= item).checked_sub(1)
    }

    pub(crate) fn merkle_len(&self) -> usize {
        self.ends.len() - widen(self.merkle_item())
    }

    /// The key bytes of the merkle row at `index`, without reading its value.
    pub(crate) fn merkle_key(&self, index: usize) -> &[u8] {
        if bit_set(self.merkle_flag_bits(), 2 * index + 1) {
            sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX
        } else {
            self.item_key(self.merkle_item() + narrow(index))
        }
    }

    /// The merkle row at `index`.
    pub(crate) fn merkle(&self, index: usize) -> MerkleRow<'_> {
        let item = self.merkle_item() + narrow(index);
        MerkleRow {
            key: self.merkle_key(index),
            value: self.item_value(item).map(|bytes| StorageBytes {
                hashed: bit_set(self.merkle_flag_bits(), 2 * index),
                bytes,
            }),
        }
    }

    pub(crate) fn merkle_rows(&self) -> impl ExactSizeIterator<Item = MerkleRow<'_>> {
        (0..self.merkle_len()).map(|index| self.merkle(index))
    }

    /// The first merkle item.
    pub(crate) fn merkle_item(&self) -> u32 {
        self.merkle_and_version & !VERSION_BIT
    }

    /// The owned merkle delta, for `MerkleValues::apply`, which consumes one.
    pub(crate) fn merkle_delta(&self) -> crate::unfinalized::MerkleDelta {
        self.merkle_rows()
            .map(|MerkleRow { key, value }| {
                (
                    shukuzo_core::merkle::Entry::of(key).into_owned(),
                    value.map(StorageBytes::into_owned),
                )
            })
            .collect()
    }

    /// The owned child rows, for the SDK calls that take a `ChildStorageCollection`.
    pub(crate) fn children_vec(&self) -> ChildStorageCollection {
        self.children().map(|(child, rows)| (Vec::from(child), rows.to_vec())).collect()
    }
}

/// The writes and deletions of a main or child trie.
pub(crate) type Updates<B> = Vec<(B, Option<B>)>;

/// Canonical storage order includes the SDK's unordered child groups.
pub(crate) fn normalize<B: Ord>(main: &mut Updates<B>, children: &mut Vec<(B, Updates<B>)>) {
    crate::unfinalized::normalize(main, core::mem::swap);
    crate::unfinalized::normalize(children, Vec::append);
    for (_, delta) in children {
        crate::unfinalized::normalize(delta, core::mem::swap);
    }
}

/// Absence means imported without state; a held payload is immutable through finality.
pub(crate) const CHANGES: TableDefinition<'_, Key, Option<&'static [u8]>> =
    TableDefinition::new("changes");
/// Only unfinalized rows have an import order, independent of their changes payload.
pub(crate) const ORDER: TableDefinition<'_, Key, u64> = TableDefinition::new("import_order");
pub(crate) fn insert(
    table: &mut Table<'_, Key, Option<&'static [u8]>>,
    key: &Key,
    changes: Option<(StateVersion, &Changes)>,
) -> Result<(), StoreError> {
    let changes = changes.map(|(version, changes)| row(version, changes)).transpose()?;
    let _ = table.insert(key, changes.as_deref())?;
    Ok(())
}

/// The `changes` row of `changes` under the block's extrinsics-root `version`: one zstd frame of
/// the version, then the changes' format-3 SCALE bytes with no merkle rows, streamed directly.
pub(crate) fn row(version: StateVersion, changes: &Changes) -> Result<Vec<u8>, StoreError> {
    use std::io::Write as _;
    let encoder = zstd::stream::Encoder::new(Vec::new(), zstd::DEFAULT_COMPRESSION_LEVEL)
        .map_err(StoreError::Write)?;
    let mut writer = std::io::BufWriter::with_capacity(READ_BUFFER, encoder);
    let outer = match version {
        StateVersion::V0 => 0_u8,
        StateVersion::V1 => 1_u8,
    };
    writer.write_all(&[outer]).map_err(StoreError::Write)?;
    // reason: reload derives the merkle delta from the storage rows its header root checks, so
    // the row keeps none.
    write_storage_encoded(&mut writer, changes)?;
    writer.write_all(&[0]).map_err(StoreError::Write)?;
    writer
        .into_inner()
        .map_err(|error| StoreError::Write(error.into_error()))?
        .finish()
        .map_err(StoreError::Write)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    impl Changes {
        /// Every item: the storage rows, then the merkle rows.
        pub(crate) fn items(&self) -> u32 {
            narrow(self.ends.len())
        }

        /// The exact byte length of the flat values buffer.
        pub(crate) fn values_len(&self) -> usize {
            self.values.len()
        }

        /// Decodes raw inner format-3 SCALE bytes through the same streaming decoder as `read`.
        pub(crate) fn walked(encoded: &[u8]) -> Result<Self, parity_scale_codec::Error> {
            if u32::try_from(encoded.len()).is_err() {
                return Err(parity_scale_codec::Error::from(BEYOND_OFFSETS));
            }
            let mut limited = Limited::new(encoded);
            Self::decode_stream(&mut limited)
        }
    }

    /// The `changes` row an earlier build wrote: the version, then the changes' whole SCALE encoding
    /// with their merkle rows, which reads still decode and reload ignores.
    pub(crate) fn earlier_row(version: StateVersion, changes: &Changes) -> Vec<u8> {
        zstd::stream::encode_all(
            [version.encode(), changes.encoded()].concat().as_slice(),
            zstd::DEFAULT_COMPRESSION_LEVEL,
        )
        .expect("an in-memory zstd frame")
    }

    impl Changes {
        /// Reconstructs canonical format-3 SCALE bytes for equality and wire-format checks.
        pub(crate) fn encoded(&self) -> Vec<u8> {
            let mut out = Vec::new();
            write_storage_encoded(&mut out, self).unwrap();
            let merkle = self.merkle_delta();
            merkle.encode_to(&mut out);
            out
        }

        /// The owned rows, for tests that edit changes and build them again.
        pub(crate) fn parts(
            &self,
        ) -> (StorageCollection, ChildStorageCollection, crate::unfinalized::MerkleDelta) {
            (self.main().to_vec(), self.children_vec(), self.merkle_delta())
        }
    }

    /// Changes with main, child and merkle rows, deletions and hashed and inline values.
    fn sample() -> Changes {
        use shukuzo_core::merkle;
        Changes::new(
            7,
            StateVersion::V1,
            vec![
                (b"a".to_vec(), Some(vec![1; 40])),
                (b"b".to_vec(), None),
                (b"c".to_vec(), Some(vec![2])),
            ],
            vec![
                (b"first".to_vec(), vec![(b"x".to_vec(), Some(vec![3]))]),
                (b"second".to_vec(), vec![(b"y".to_vec(), None), (b"z".to_vec(), Some(vec![4]))]),
            ],
            vec![
                (merkle::Key::Prefix([5; 32]), Some(StorageBytes::hashed(vec![6; 32]))),
                (merkle::Key::Short(b"a".to_vec().into()), Some(StorageBytes::inline(vec![1; 40]))),
                (merkle::Key::ChildRoots, None),
            ],
        )
        .unwrap()
    }

    #[test]
    fn changes_rows_round_trip_with_their_outer_version() {
        let changes = sample();
        let (main, children, merkle) = changes.parts();
        assert_eq!(changes.encoded(), (7u32, StateVersion::V1, &main, &children, &merkle).encode());
        assert_eq!(
            changes.main().iter().collect::<Vec<_>>(),
            [(&b"a"[..], Some(&[1; 40][..])), (&b"b"[..], None), (&b"c"[..], Some(&[2][..]))]
        );
        assert_eq!(changes.children_len(), 2);
        assert_eq!(changes.child(1).0, b"second");
        assert_eq!(changes.child(1).1.row(1), (&b"z"[..], Some(&[4][..])));
        assert_eq!(changes.child_of(changes.child(1).1.item(0)), Some(1));
        assert_eq!(changes.merkle_len(), 3);
        assert_eq!(
            changes.merkle(2),
            MerkleRow {
                key: sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX,
                value: None
            }
        );
        for outer in [StateVersion::V0, StateVersion::V1] {
            let row = row(outer, &changes).unwrap();
            let (version, decoded) = Changes::read(&row).unwrap();
            assert_eq!(version, outer);
            assert_eq!(decoded.version(), StateVersion::V1);
            assert_eq!(decoded.number, 7);
            assert_eq!(
                decoded.encoded(),
                (7u32, StateVersion::V1, &main, &children, Vec::<()>::new()).encode(),
                "a row keeps no merkle rows"
            );
            assert_eq!(decoded.parts(), (main.clone(), children.clone(), Vec::new()));
        }
    }

    #[test]
    fn changes_reading_refuses_what_decoding_refused() {
        let encoded = sample().encoded();
        let refused = |bytes: Vec<u8>| {
            assert!(Changes::walked(&bytes).is_err(), "{bytes:?}");
        };
        refused(encoded[..encoded.len() - 1].to_vec());
        refused([&encoded[..], &[0]].concat());
        let empty = |merkle: &[u8]| {
            [
                &7u32.encode()[..],
                &StateVersion::V1.encode(),
                &Compact(0u32).encode(),
                &Compact(0u32).encode(),
                merkle,
            ]
            .concat()
        };
        let _ = Changes::walked(&empty(&Compact(0u32).encode())).unwrap();
        let one = |row: &[u8]| empty(&[&Compact(1u32).encode()[..], row].concat());
        refused(one(&[3, 0]));
        refused(one(&[2, 2]));
        refused(one(&[2, 1, 2, 0]));
        refused(one(&[&[1u8][..], &vec![7u8; 32].encode(), &[0]].concat()));
        refused(one(&[
            &[1u8][..],
            &sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec().encode(),
            &[0],
        ]
        .concat()));
        refused([&7u32.encode()[..], &[2], &encoded[5..]].concat());
        let storage = |row: &[u8]| {
            [
                &7u32.encode()[..],
                &StateVersion::V1.encode(),
                &Compact(1u32).encode(),
                row,
                &Compact(0u32).encode(),
                &Compact(0u32).encode(),
            ]
            .concat()
        };
        let _ = Changes::walked(&storage(&[&b"k".to_vec().encode()[..], &[0]].concat())).unwrap();
        refused(storage(&[&b"k".to_vec().encode()[..], &[2]].concat()));
        let mut bad_prefix = [0_u8; 32];
        let child_prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
        bad_prefix[..child_prefix.len()].copy_from_slice(child_prefix);
        refused(one(&[&[0_u8][..], &bad_prefix, &[0]].concat()));
        let mut bad_short = child_prefix.to_vec();
        bad_short.push(b'x');
        refused(one(&[&[1_u8][..], &bad_short.encode(), &[0]].concat()));
    }

    #[test]
    fn compact_size_and_u32_scale_limits_match_codec_boundaries() {
        for value in [0_u32, 1, 63, 64, 16_383, 16_384, (1 << 30) - 1, 1 << 30, u32::MAX] {
            let expected = u64::try_from(Compact(value).encoded_size()).unwrap();
            assert_eq!(compact_size(widen(value)).unwrap(), expected, "value={value}");
        }
        let mut at_limit = u64::from(u32::MAX) - 1;
        add_scale(&mut at_limit, 1).unwrap();
        assert_eq!(at_limit, u64::from(u32::MAX));
        assert!(matches!(add_scale(&mut at_limit, 1), Err(StoreError::ChangesTooLarge)));

        let mut limited = Limited::new(&[][..]);
        limited.check_limit(u64::from(u32::MAX)).unwrap();
        assert!(limited.check_limit(1).is_err());
    }

    #[test]
    fn flat_changes_and_streaming_row_match_oracle_across_shapes() {
        let child_prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
        let large_value = vec![0xAB_u8; READ_CHUNK + 4_123];
        let many_main: StorageCollection = (0_u16..140)
            .map(|index| {
                let key = format!("k{index:04}").into_bytes();
                let value = if index % 3 == 0 {
                    None
                } else if index == 139 {
                    Some(large_value.clone())
                } else if index % 5 == 0 {
                    Some(Vec::new())
                } else {
                    Some(vec![u8::try_from(index % 251).unwrap(); usize::from(index % 70) + 1])
                };
                (key, value)
            })
            .collect();
        let many_merkle: crate::unfinalized::MerkleDelta = (0_u16..70)
            .map(|index| {
                let key = if index == 0 {
                    shukuzo_core::merkle::Key::Short(Box::from(&[][..]))
                } else if index == 69 {
                    shukuzo_core::merkle::Key::ChildRoots
                } else if index % 2 == 0 {
                    let mut prefix = [0_u8; 32];
                    prefix[0..2].copy_from_slice(&index.to_be_bytes());
                    shukuzo_core::merkle::Key::Prefix(prefix)
                } else {
                    shukuzo_core::merkle::Key::Short(
                        format!("s{index:02}").into_bytes().into_boxed_slice(),
                    )
                };
                let value = match index % 3 {
                    0 => None,
                    1 => Some(StorageBytes::inline(vec![u8::try_from(index).unwrap(); 12])),
                    _ => Some(StorageBytes::hashed(vec![u8::try_from(index).unwrap(); 32])),
                };
                (key, value)
            })
            .collect();

        let cases = vec![
            (0_u32, StateVersion::V0, Vec::new(), Vec::new(), Vec::new()),
            (
                1,
                StateVersion::V1,
                vec![(b"empty".to_vec(), Some(Vec::new())), (b"gone".to_vec(), None)],
                vec![(b"empty_child".to_vec(), Vec::new())],
                vec![(
                    shukuzo_core::merkle::Key::ChildRoots,
                    Some(StorageBytes::hashed(vec![9; 32])),
                )],
            ),
            (
                99,
                StateVersion::V1,
                many_main,
                vec![
                    (
                        b"alpha".to_vec(),
                        vec![(b"a".to_vec(), None), (b"b".to_vec(), Some(vec![7; 5_000]))],
                    ),
                    (b"beta".to_vec(), vec![(b"c".to_vec(), Some(Vec::new()))]),
                ],
                many_merkle,
            ),
        ];

        for (number, version, main, children, merkle) in cases {
            let changes =
                Changes::new(number, version, main.clone(), children.clone(), merkle.clone())
                    .unwrap();
            let expected_full = (number, version, &main, &children, &merkle).encode();
            assert_eq!(changes.encoded(), expected_full);
            assert_eq!(changes.parts(), (main.clone(), children.clone(), merkle.clone()));
            for (index, (key, value)) in main.iter().enumerate() {
                let item = changes.main().item(index);
                assert_eq!(changes.storage_key(item), key.as_slice());
                assert_eq!(changes.storage_value(item), value.as_deref());
                assert_eq!(changes.main().key_at(index), Some(key.as_slice()));
            }
            for (index, (key, value)) in merkle.iter().enumerate() {
                let expected_key = match key {
                    shukuzo_core::merkle::Key::ChildRoots => child_prefix,
                    other => other.bytes(),
                };
                assert_eq!(changes.merkle_key(index), expected_key);
                assert_eq!(
                    changes.merkle(index).value.map(StorageBytes::into_owned),
                    value.clone(),
                );
            }

            let legacy = earlier_row(version, &changes);
            let (legacy_ver, legacy_decoded) = Changes::read(&legacy).unwrap();
            assert_eq!(legacy_ver, version);
            assert_eq!(legacy_decoded.encoded(), expected_full);
            assert_eq!(legacy_decoded.parts(), (main.clone(), children.clone(), merkle));

            for outer in [StateVersion::V0, StateVersion::V1] {
                let streamed = row(outer, &changes).unwrap();
                let expected_storage =
                    (outer, number, version, &main, &children, Vec::<()>::new()).encode();
                let contiguous = zstd::stream::encode_all(
                    expected_storage.as_slice(),
                    zstd::DEFAULT_COMPRESSION_LEVEL,
                )
                .unwrap();
                assert_eq!(streamed, contiguous);
                let (read_outer, read_changes) = Changes::read(&streamed).unwrap();
                assert_eq!(read_outer, outer);
                assert_eq!(read_changes.parts(), (main.clone(), children.clone(), Vec::new()));
            }
        }
    }

    #[test]
    fn streaming_changes_read_bounds_heap_on_malformed_lengths_and_preserves_error_kinds() {
        assert!(matches!(Changes::read(b"not zstd bytes"), Err(StoreError::MalformedRecord)));
        let bad_scale = zstd::stream::encode_all(
            &[1_u8, 7, 0, 0, 0, 2, 0, 0, 0][..],
            zstd::DEFAULT_COMPRESSION_LEVEL,
        )
        .unwrap();
        assert!(matches!(Changes::read(&bad_scale), Err(StoreError::Decode(_))));

        let huge_main = [
            &1_u8.encode()[..],
            &1_u32.encode(),
            &StateVersion::V1.encode(),
            &Compact(u32::MAX).encode(),
        ]
        .concat();
        let huge_key = [
            &1_u8.encode()[..],
            &1_u32.encode(),
            &StateVersion::V1.encode(),
            &Compact(1_u32).encode(),
            &Compact(100_000_000_u32).encode(),
        ]
        .concat();
        for payload in [huge_main, huge_key] {
            let frame =
                zstd::stream::encode_all(payload.as_slice(), zstd::DEFAULT_COMPRESSION_LEVEL)
                    .unwrap();
            let (result, peak) = crate::tests::allocated(|| Changes::read(&frame));
            assert!(matches!(result, Err(StoreError::Decode(_))));
            assert!(peak < 128 * 1024, "peak={peak}");
        }
    }
}
