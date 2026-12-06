//! Kept history files' rows, frames and read accounting (SHUKUZO 3.11). Every row region of a
//! kept file is paged.

use shukuzo_core::merkle::{Entry, StorageBytes};
pub mod paged;

use crate::{ErrorKind, StoreError};
pub(crate) use paged::{BlockScan, Pages};
use parity_scale_codec::{Compact, CompactLen, Decode as _, Encode};
use std::fs::File;
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;

pub(crate) const DECODE_BYTES: usize = 128 << 10;

/// The writer's zstd level.
pub(crate) const LEVEL: i32 = 3;

pub(crate) fn length(value: usize) -> Result<u32, StoreError> {
    let Ok(length) = u32::try_from(value) else { return Err(StoreError::InvalidExtent) };
    Ok(length)
}
fn word(out: &mut Vec<u8>, value: u32) {
    out.extend(value.to_le_bytes());
}
fn blob(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), StoreError> {
    word(out, length(bytes.len())?);
    out.extend(bytes);
    Ok(())
}

pub(crate) fn add(left: u64, right: u64) -> Result<u64, StoreError> {
    let Some(sum) = left.checked_add(right) else { return Err(StoreError::InvalidExtent) };
    Ok(sum)
}
pub(crate) fn mul(left: u64, right: u64) -> Result<u64, StoreError> {
    let Some(product) = left.checked_mul(right) else { return Err(StoreError::InvalidExtent) };
    Ok(product)
}
pub(crate) fn size(value: u64) -> Result<usize, StoreError> {
    let Ok(size) = usize::try_from(value) else { return Err(StoreError::InvalidExtent) };
    Ok(size)
}
pub(crate) fn field<'bytes>(
    input: &mut &'bytes [u8],
    count: usize,
) -> Result<&'bytes [u8], StoreError> {
    let Some((head, tail)) = input.split_at_checked(count) else {
        return Err(StoreError::UnexpectedEnd);
    };
    *input = tail;
    Ok(head)
}
pub(crate) fn u32le(input: &mut &[u8]) -> Result<u32, StoreError> {
    let Some(&bytes) = field(input, 4)?.first_chunk::<4>() else {
        return Err(StoreError::UnexpectedEnd);
    };
    Ok(u32::from_le_bytes(bytes))
}
pub(crate) fn u64le(input: &mut &[u8]) -> Result<u64, StoreError> {
    let Some(&bytes) = field(input, 8)?.first_chunk::<8>() else {
        return Err(StoreError::UnexpectedEnd);
    };
    Ok(u64::from_le_bytes(bytes))
}
pub(crate) fn compact(out: &mut Vec<u8>, value: u64) {
    Encode::encode_to(&Compact(value), out);
}
pub(crate) fn compact_len(value: u64) -> usize {
    <Compact<u64> as CompactLen<u64>>::compact_len(&value)
}
/// Upstream `Compact` decoding, which refuses every noncanonical encoding (rule 10).
pub(crate) fn read_compact(input: &mut &[u8]) -> Result<u64, StoreError> {
    Ok(Compact::<u64>::decode(input)?.0)
}
pub(crate) fn read(file: &File, at: u64, count: usize) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::new();
    let Ok(()) = out.try_reserve_exact(count) else { return Err(StoreError::OutOfMemory) };
    out.resize(count, 0);
    file.read_exact_at(&mut out, at).map_err(StoreError::Read)?;
    Ok(out)
}
/// `count` bytes at `at` read into the buffer they are shared in, so no second copy is ever live.
pub(crate) fn read_shared(file: &File, at: u64, count: usize) -> Result<Arc<[u8]>, StoreError> {
    let mut out: Arc<[u8]> = core::iter::repeat_n(0, count).collect();
    // reason: the bytes were just allocated and have one owner.
    let buffer = Arc::get_mut(&mut out).expect("a fresh allocation has one owner");
    file.read_exact_at(buffer, at).map_err(StoreError::Read)?;
    Ok(out)
}
/// Reserves the required capacity for a writer buffer, doubling its old capacity when it grows.
pub(crate) fn reserve<T>(out: &mut Vec<T>, capacity: usize) -> Result<(), StoreError> {
    if capacity > out.capacity() {
        let Some(grown) = out.capacity().checked_mul(2) else {
            return Err(StoreError::InvalidExtent);
        };
        exact(out, capacity.max(grown))?;
    }
    Ok(())
}

pub(crate) fn exact<T>(out: &mut Vec<T>, capacity: usize) -> Result<(), StoreError> {
    if capacity > out.capacity() && out.try_reserve_exact(capacity - out.len()).is_err() {
        return Err(StoreError::OutOfMemory);
    }
    Ok(())
}

pub(crate) fn spare<T>(out: &mut Vec<T>, additional: usize) -> Result<(), StoreError> {
    let Some(capacity) = out.len().checked_add(additional) else {
        return Err(StoreError::InvalidExtent);
    };
    reserve(out, capacity)
}

pub(crate) fn extend<T: Copy>(out: &mut Vec<T>, values: &[T]) -> Result<(), StoreError> {
    spare(out, values.len())?;
    out.extend_from_slice(values);
    Ok(())
}

/// The remaining workspace of a bounded native file read.
pub(crate) struct Workspace {
    limit: usize,
    used: usize,
}

impl Workspace {
    pub(crate) fn bounded(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    pub(crate) fn hold(&mut self, bytes: usize) -> Result<(), StoreError> {
        let used = self.used.checked_add(bytes).ok_or(StoreError::InvalidExtent)?;
        if used > self.limit {
            return Err(StoreError::InsufficientMemory);
        }
        self.used = used;
        Ok(())
    }

    pub(crate) fn release(&mut self, bytes: usize) {
        self.used = self.used.checked_sub(bytes).expect("released workspace was held");
    }
}

/// Makes room for one more item in `items`, doubling a full buffer once `admit` takes the bytes
/// of the slots it adds, so the bytes admitted follow the capacity and each item moves a bounded
/// number of times.
pub(crate) fn room<T>(
    items: &mut Vec<T>,
    admit: impl FnOnce(usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    if items.len() < items.capacity() {
        return Ok(());
    }
    let more = items.capacity().max(4);
    let Some(bytes) = more.checked_mul(size_of::<T>()) else {
        return Err(StoreError::SizeOverflow);
    };
    admit(bytes)?;
    let Ok(()) = items.try_reserve_exact(more) else { return Err(StoreError::OutOfMemory) };
    Ok(())
}

/// Z(x), `ZSTD_compressBound`.
pub(crate) fn bound(value: u64) -> Result<u64, StoreError> {
    let Ok(bound) = u64::try_from(zstd::zstd_safe::compress_bound(size(value)?)) else {
        return Err(StoreError::InvalidExtent);
    };
    Ok(bound)
}
/// Arc's counts and allocation padding use the cache owner's bound.
pub(crate) fn shared_bytes(value: u64) -> Result<u64, StoreError> {
    let Ok(padding) = u64::try_from(3 * size_of::<usize>() - 1) else {
        return Err(StoreError::InvalidExtent);
    };
    add(value, padding)
}
/// A miss holds compressed+decoded, then decoded+Arc while transferring immutable bytes.
pub(crate) fn frame_bytes(value: u64) -> Result<u64, StoreError> {
    add(value, bound(value)?.max(shared_bytes(value)?))
}

/// A written file and its footer's CRC32C.
#[derive(Debug, Clone)]
pub struct Claim {
    /// The written file.
    pub file: crate::File,
    /// The CRC32C of the file's footer.
    pub footer_crc: u32,
}

/// Read counters of one file reader.
#[derive(Debug, Clone, Default)]
pub struct Reads {
    /// Span reads requested of the file.
    pub span_requests: u64,
    /// Bytes requested from the file.
    pub requested_bytes: u64,
    /// Pages decompressed.
    pub unit_decodes: u64,
    /// Decoded pages a reader took from the store's cache instead of decompressing them.
    pub cache_hits: u64,
    /// Rows reconstructed from their pages.
    pub logical_decodes: u64,
}

/// RFC 8878's frame header, checked before decompression: zstd magic (no skippable frame),
/// content size present and equal to the declared decoded length, no checksum, no dictionary id,
/// single segment or a window at most the decoded length, and the frame ending at its length.
pub(crate) fn frame_header(frame: &[u8], decoded: u32) -> Result<(), StoreError> {
    let [0x28, 0xB5, 0x2F, 0xFD, descriptor, rest @ ..] = frame else { return Err(refused()) };
    let single = descriptor & 0x20 != 0;
    // The low bits are the dictionary id flag, the checksum flag and a reserved bit.
    if descriptor & 0x0F != 0 {
        return Err(refused());
    }
    if !single {
        let Some(window) = rest.first() else { return Err(refused()) };
        let base = 1_u64.unbounded_shl(10 + u32::from(window >> 3_u8));
        if base + (base / 8) * u64::from(window & 7) > u64::from(decoded) {
            return Err(refused());
        }
    }
    let Ok(content) = zstd::zstd_safe::get_frame_content_size(frame) else { return Err(refused()) };
    let Ok(compressed) = zstd::zstd_safe::find_frame_compressed_size(frame) else {
        return Err(refused());
    };
    if content != Some(u64::from(decoded)) || compressed != frame.len() {
        return Err(refused());
    }
    Ok(())
}

fn refused() -> StoreError {
    StoreError::MalformedFrame
}

/// The native block payload's header and borrowed `block::Proofs` bytes.
pub(crate) fn block_payload(payload: &[u8]) -> Result<(&[u8], Option<&[u8]>), StoreError> {
    let mut input = payload;
    let header_bytes = u32le(&mut input)?;
    let header = field(&mut input, size(u64::from(header_bytes))?)?;
    let [tag] = field(&mut input, 1)? else { return Err(StoreError::UnexpectedEnd) };
    let proofs = match tag {
        0 => None,
        1 => {
            let proofs_bytes = u32le(&mut input)?;
            Some(field(&mut input, size(u64::from(proofs_bytes))?)?)
        }
        _ => return Err(StoreError::InvalidTag),
    };
    if !input.is_empty() {
        return Err(StoreError::UnexpectedBytes);
    }
    crate::block::proofs(proofs, |_, _| {})?;
    Ok((header, proofs))
}

pub(crate) fn local_error(
    file: &crate::File,
    checked: Option<&parking_lot::Mutex<crate::pin::Checked>>,
    error: StoreError,
) -> StoreError {
    if error.kind() != ErrorKind::Source {
        return error;
    }
    if let Some(checked) = checked {
        checked.lock().damaged(&file.hash());
    }
    StoreError::MalformedFile { file: *file }
}

/// The row sizes a full cursor over one file needs workspace for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowBounds {
    /// The largest owned row: key and native payload.
    pub maximum: usize,
    /// The largest `required` a full key-order cursor over this file returns.
    pub page: usize,
    /// Chronological workspace; converted to an allocation size only for that order.
    pub chronological: u64,
}

/// Counts the bytes one row moved within its own buffer, for the test that proves a read moves
/// them once.
fn moved(bytes: usize) {
    cfg_select! {
        test => tests::reads::MOVED.set(tests::reads::MOVED.get() + bytes),
        _ => {
            let _ = bytes;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadKind {
    Storage,
    Merkle,
    Index,
    Block,
    Extrinsic,
}

/// The order of two keys of `kind`; a Merkle key is a canonical merkle entry.
pub(crate) fn key_order(
    kind: PayloadKind,
    left: &[u8],
    right: &[u8],
) -> Result<core::cmp::Ordering, StoreError> {
    if matches!(kind, PayloadKind::Merkle) {
        let left_owned = Entry::of(left).into_owned();
        let right_owned = Entry::of(right).into_owned();
        if left_owned.bytes() != left || right_owned.bytes() != right {
            return Err(StoreError::MalformedPage);
        }
    }
    Ok(left.cmp(right))
}

/// One raw row, owned by the source iterator and accepted against its allocation budget.
#[derive(Debug, Clone, Eq)]
#[expect(
    clippy::partial_pub_fields,
    reason = "the block takes any value and is read as a field across the crate; the buffer and its key end keep the invariant"
)]
pub struct Row {
    bytes: Vec<u8>,
    key_end: usize,
    /// The block the row belongs to.
    pub block: u32,
    seed: bool,
}

impl PartialEq for Row {
    fn eq(&self, other: &Self) -> bool {
        self.block == other.block && self.key_end == other.key_end && self.bytes == other.bytes
    }
}

impl Row {
    #[cfg(any(test, feature = "testing"))]
    /// Builds a row from its key and native payload, refused when it exceeds `allowance` bytes.
    pub fn new(
        key: &[u8],
        block: u32,
        payload: &[u8],
        allowance: usize,
    ) -> Result<Self, StoreError> {
        let mut bytes = buffer(allowed(key.len(), payload.len(), allowance)?)?;
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(payload);
        Ok(Self { bytes, key_end: key.len(), block, seed: false })
    }

    /// The block the retained version records, if it records the write.
    pub const fn write_block(&self) -> Option<u32> {
        if self.seed { None } else { Some(self.block) }
    }

    /// The row's key.
    #[expect(
        clippy::same_name_method,
        reason = "callers outside the crate read a row's key without importing the trait"
    )]
    pub fn key(&self) -> &[u8] {
        self.bytes.get(..self.key_end).expect("a row's key ends within its bytes")
    }
    /// The row's native payload.
    pub fn payload(&self) -> &[u8] {
        self.bytes.get(self.key_end..).expect("a row's key ends within its bytes")
    }

    /// The storage version the row holds.
    pub fn version(&self) -> Result<crate::file::Version<'_>, StoreError> {
        crate::file::Version::checked(self.key(), self.block, self.payload())
    }

    /// The body version a body file's row holds.
    pub fn body_version(&self) -> Result<crate::file::Version<'_>, StoreError> {
        crate::file::Version::native(PayloadKind::Extrinsic, self.key(), self.block, self.payload())
    }
    #[expect(
        clippy::same_name_method,
        reason = "the crate's callers on a row read its length without importing the trait"
    )]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.len()
    }
    /// The row buffer's allocated capacity in bytes.
    #[expect(
        clippy::same_name_method,
        reason = "callers outside the crate read a row's capacity without importing the trait"
    )]
    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    pub(crate) fn into_payload(mut self) -> Vec<u8> {
        assert!(self.key_end <= self.bytes.len());
        #[expect(
            clippy::disallowed_methods,
            reason = "the assertion above keeps the source range within the row"
        )]
        self.bytes.copy_within(self.key_end.., 0);
        self.bytes.truncate(self.bytes.len() - self.key_end);
        self.bytes
    }

    /// The stored value of this storage row, `None` for a deletion: its buffer, given up by its
    /// key and its payload's prefix in one move.
    pub(crate) fn into_stored(mut self) -> Result<Option<StorageBytes<Vec<u8>>>, StoreError> {
        let Some(StorageBytes { hashed, bytes: value }) = crate::file::storage(self.payload())?
        else {
            return Ok(None);
        };
        let (start, length) = (self.bytes.len() - value.len(), value.len());
        moved(length);
        #[expect(
            clippy::disallowed_methods,
            reason = "start is the row's length less the length of a suffix of it"
        )]
        self.bytes.copy_within(start.., 0);
        self.bytes.truncate(length);
        Ok(Some(StorageBytes { hashed, bytes: self.bytes }))
    }
}

/// A storage projection keeping the logical key, version and deletion status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRow {
    /// The logical key.
    pub key: Vec<u8>,
    /// The block of the version.
    pub block: u32,
    /// Whether the version holds a value rather than a deletion.
    pub present: bool,
}

/// A present version's key and value.
pub type Present<V> = Option<(Vec<u8>, V)>;

/// What every projection of a stored version tells about it: its key, its block and its size.
pub trait RowFacts {
    /// The logical key.
    fn key(&self) -> &[u8];
    /// The block of the version.
    fn block(&self) -> u32;
    /// The bytes the row holds.
    fn bytes(&self) -> usize;
    /// The bytes the row has reserved.
    fn capacity(&self) -> usize;
}

/// The native value and key projections share decoding and the point winner fold.
pub trait StorageRow: RowFacts + Clone {
    /// What a present version yields besides its key.
    type Value;
    /// Whether the projection keeps values.
    const VALUES: bool;
    /// A row of `key` and `block` for the stored `value`, `None` for a deletion, within `allowance` bytes.
    #[expect(
        clippy::large_types_passed_by_value,
        reason = "callers across the crate pass the stored value by value"
    )]
    fn storage(
        key: &[u8],
        block: u32,
        value: Option<StorageBytes<&[u8]>>,
        allowance: usize,
    ) -> Result<Self, StoreError>;
    /// A row of `key` whose native payload of `payload` bytes `fill` appends to the row's own
    /// buffer, so the payload is written once, where the row keeps it.
    fn filled<F: FnOnce(&mut Vec<u8>) -> Result<(), StoreError>>(
        key: &[u8],
        block: u32,
        payload: usize,
        allowance: usize,
        fill: F,
    ) -> Result<Self, StoreError>;
    /// Whether the row carries state without its write block.
    fn seed(self) -> Self {
        self
    }

    /// The key and value of a present version, `None` for a deletion.
    fn into_value(self) -> Result<Present<Self::Value>, StoreError>;
    /// The value of a present version read into `value`, which a key projection drops unread.
    fn value(stored: StorageBytes<Vec<u8>>) -> Self::Value;
    /// The bytes a row spends on `value`.
    #[expect(
        clippy::large_types_passed_by_value,
        reason = "callers across the crate pass the stored value by value"
    )]
    fn payload_bytes(value: Option<StorageBytes<&[u8]>>) -> usize;
}

impl RowFacts for Row {
    // claim(recursion-budget): this calls the inherent method of the same name, not itself.
    fn key(&self) -> &[u8] {
        self.key()
    }
    fn block(&self) -> u32 {
        self.block
    }
    // claim(recursion-budget): this calls the inherent method of the same name, not itself.
    fn bytes(&self) -> usize {
        self.bytes()
    }
    // claim(recursion-budget): this calls the inherent method of the same name, not itself.
    fn capacity(&self) -> usize {
        self.capacity()
    }
}

impl StorageRow for Row {
    type Value = StorageBytes<Vec<u8>>;
    const VALUES: bool = true;
    // claim(recursion-budget): this calls the module function of the same name, not itself.
    fn storage(
        key: &[u8],
        block: u32,
        value: Option<StorageBytes<&[u8]>>,
        allowance: usize,
    ) -> Result<Self, StoreError> {
        storage(key, block, value, allowance)
    }
    fn filled<F: FnOnce(&mut Vec<u8>) -> Result<(), StoreError>>(
        key: &[u8],
        block: u32,
        payload: usize,
        allowance: usize,
        fill: F,
    ) -> Result<Self, StoreError> {
        let mut bytes = buffer(allowed(key.len(), payload, allowance)?)?;
        bytes.extend_from_slice(key);
        fill(&mut bytes)?;
        Ok(Self { bytes, key_end: key.len(), block, seed: false })
    }
    fn seed(mut self) -> Self {
        self.seed = self.block != 0;
        self
    }

    fn into_value(mut self) -> Result<Option<(Vec<u8>, Self::Value)>, StoreError> {
        let Some(StorageBytes { hashed, bytes: value }) = crate::file::storage(self.payload())?
        else {
            return Ok(None);
        };
        if self.key_end <= value.len() {
            let key = Vec::from(self.key());
            #[expect(
                clippy::disallowed_methods,
                reason = "a parsed storage payload holds a tag and a length, five bytes, after the key"
            )]
            let _ = self.bytes.drain(..self.key_end + 5);
            Ok(Some((key, StorageBytes { hashed, bytes: self.bytes })))
        } else {
            let value = Vec::from(value);
            self.bytes.truncate(self.key_end);
            Ok(Some((self.bytes, StorageBytes { hashed, bytes: value })))
        }
    }
    fn value(stored: StorageBytes<Vec<u8>>) -> Self::Value {
        stored
    }
    fn payload_bytes(value: Option<StorageBytes<&[u8]>>) -> usize {
        match value {
            Some(value) => 5 + value.bytes.len(),
            None => 1,
        }
    }
}

impl RowFacts for KeyRow {
    fn key(&self) -> &[u8] {
        &self.key
    }
    fn block(&self) -> u32 {
        self.block
    }
    fn bytes(&self) -> usize {
        self.key.len() + 1
    }
    fn capacity(&self) -> usize {
        self.key.capacity()
    }
}

impl StorageRow for KeyRow {
    type Value = ();
    const VALUES: bool = false;
    fn storage(
        key: &[u8],
        block: u32,
        value: Option<StorageBytes<&[u8]>>,
        allowance: usize,
    ) -> Result<Self, StoreError> {
        let mut owned_key = buffer(allowed(key.len(), 0, allowance)?)?;
        owned_key.extend_from_slice(key);
        Ok(Self { key: owned_key, block, present: value.is_some() })
    }
    /// A key row reads no value: a deletion's native payload is its one tag byte.
    fn filled<F: FnOnce(&mut Vec<u8>) -> Result<(), StoreError>>(
        key: &[u8],
        block: u32,
        payload: usize,
        allowance: usize,
        _fill: F,
    ) -> Result<Self, StoreError> {
        Self::storage(
            key,
            block,
            if payload != 1 { Some(StorageBytes::inline(&[])) } else { None },
            allowance,
        )
    }
    fn into_value(self) -> Result<Option<(Vec<u8>, Self::Value)>, StoreError> {
        Ok(if self.present { Some((self.key, ())) } else { None })
    }
    fn value(_: StorageBytes<Vec<u8>>) -> Self::Value {}
    fn payload_bytes(_: Option<StorageBytes<&[u8]>>) -> usize {
        1
    }
}

fn row_bytes(key: usize, payload: usize) -> Result<usize, StoreError> {
    let Some(total) = key.checked_add(payload) else { return Err(StoreError::InvalidExtent) };
    let _ = length(key)?;
    let _ = length(payload)?;
    Ok(total)
}

/// [`row_bytes`], refusing a row beyond `allowance` before it is allocated.
fn allowed(key: usize, payload: usize, allowance: usize) -> Result<usize, StoreError> {
    let total = row_bytes(key, payload)?;
    if total > allowance {
        return Err(StoreError::InsufficientMemory);
    }
    Ok(total)
}

fn buffer(total: usize) -> Result<Vec<u8>, StoreError> {
    let mut bytes = Vec::new();
    let Ok(()) = bytes.try_reserve_exact(total) else { return Err(StoreError::OutOfMemory) };
    Ok(bytes)
}

/// The key and encoded storage payload bytes of one native row.
pub(crate) fn storage_bytes(
    key: &[u8],
    value: Option<&StorageBytes<&[u8]>>,
) -> Result<usize, StoreError> {
    key.len().checked_add(Row::payload_bytes(value.copied())).ok_or(StoreError::SizeOverflow)
}

/// Copies a native storage or Merkle row directly into its native payload.
#[expect(
    clippy::large_types_passed_by_value,
    reason = "callers across the crate pass the stored value by value"
)]
pub(crate) fn storage(
    key: &[u8],
    block: u32,
    value: Option<StorageBytes<&[u8]>>,
    allowance: usize,
) -> Result<Row, StoreError> {
    let native = Row::payload_bytes(value);
    let mut payload = buffer(allowed(key.len(), native, allowance)?)?;
    payload.extend_from_slice(key);
    let key_end = payload.len();
    match value {
        None => payload.push(0),
        Some(StorageBytes { hashed, bytes }) => {
            payload.push(1 + u8::from(hashed));
            blob(&mut payload, bytes)?;
        }
    }
    Ok(Row { bytes: payload, key_end, block, seed: false })
}

/// The bytes [`owned`] allocates for `version` of `entry`.
pub(crate) fn owned_bytes(
    version: &crate::file::Version<'_>,
    entry: Option<&Entry>,
) -> Result<usize, StoreError> {
    if !matches!(entry, Some(Entry::Extrinsics)) {
        return row_bytes(version.key.len(), Row::payload_bytes(version.value));
    }
    let Some(StorageBytes { hashed: _, bytes }) = version.value else {
        return Err(StoreError::InvalidTag);
    };
    row_bytes(4, bytes.len().checked_add(1).ok_or(StoreError::InvalidExtent)?)
}

/// The owned row of `version` of `entry`, a body for extrinsics, refused when it exceeds
/// `allowance` bytes.
pub(crate) fn owned(
    version: &crate::file::Version<'_>,
    entry: Option<&Entry>,
    allowance: usize,
) -> Result<Row, StoreError> {
    if !matches!(entry, Some(Entry::Extrinsics)) {
        return storage(version.key, version.block, version.value, allowance);
    }
    let Some(StorageBytes { hashed, bytes }) = version.value else {
        return Err(StoreError::InvalidTag);
    };
    let state = if hashed { sp_storage::StateVersion::V1 } else { sp_storage::StateVersion::V0 };
    body(version.block, state, &[bytes], allowance)
}

/// The payload bytes of a present empty value, the longer of the two presence payloads.
pub(crate) const PRESENCE_BYTES: usize = 5;

/// Whether a key is a member: in an index's membership, or held by an index row.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Presence {
    /// The key is not a member; its index row is a deletion.
    Absent,
    /// The key is a member; its index row holds an empty value.
    Present,
}

/// The storage row of `key` holding an empty value when [`Presence::Present`], or a deletion. The
/// key's buffer becomes the row's, so a caller that reserves [`PRESENCE_BYTES`] more moves no byte.
pub(crate) fn presence(mut key: Vec<u8>, block: u32, presence: Presence) -> Row {
    let key_end = key.len();
    match presence {
        Presence::Present => {
            key.push(1);
            word(&mut key, 0);
        }
        Presence::Absent => key.push(0),
    }
    Row { bytes: key, key_end, block, seed: false }
}

/// Copies authenticated header and justification bytes without re-encoding them.
pub(crate) fn block(
    number: u32,
    header: &[u8],
    proofs: Option<&[u8]>,
    allowance: usize,
) -> Result<Row, StoreError> {
    let Some(mut bytes) = header.len().checked_add(5) else {
        return Err(StoreError::InvalidExtent);
    };
    if let Some(blob) = proofs {
        let Some(total) = bytes.checked_add(4).and_then(|sum| sum.checked_add(blob.len())) else {
            return Err(StoreError::InvalidExtent);
        };
        bytes = total;
    }
    let mut payload = buffer(allowed(4, bytes, allowance)?)?;
    payload.extend_from_slice(&number.to_be_bytes());
    blob(&mut payload, header)?;
    match proofs {
        None => payload.push(0),
        Some(value) => {
            payload.push(1);
            blob(&mut payload, value)?;
        }
    }
    Ok(Row { bytes: payload, key_end: 4, block: number, seed: false })
}

/// A block's body row: its number, then the tag of its extrinsics root's state version (1 V0, 2
/// V1) and its extrinsics as the network encodes them, `Vec<OpaqueExtrinsic>::encode()`, copied
/// once from `encoded`, the consecutive parts of that encoding.
pub(crate) fn body(
    number: u32,
    version: sp_storage::StateVersion,
    encoded: &[&[u8]],
    allowance: usize,
) -> Result<Row, StoreError> {
    let mut payload = 1_usize;
    for part in encoded {
        let Some(total) = payload.checked_add(part.len()) else {
            return Err(StoreError::InvalidExtent);
        };
        payload = total;
    }
    let mut bytes = buffer(allowed(4, payload, allowance)?)?;
    bytes.extend_from_slice(&number.to_be_bytes());
    bytes.push(1 + u8::from(version == sp_storage::StateVersion::V1));
    for part in encoded {
        bytes.extend_from_slice(part);
    }
    Ok(Row { bytes, key_end: 4, block: number, seed: false })
}

/// One writer's zstd compression context at [`LEVEL`] and the output it writes each frame into,
/// both reused for every frame, which carries its content size and neither checksum nor
/// dictionary id.
pub(crate) struct Encoder {
    context: zstd::zstd_safe::CCtx<'static>,
    output: Vec<u8>,
}

impl Encoder {
    /// Allocates the native compression context, which can fail, and sets its parameters.
    pub(crate) fn allocate() -> Result<Self, StoreError> {
        use zstd::zstd_safe::CParameter;
        let Some(mut context) = zstd::zstd_safe::CCtx::try_create() else {
            return Err(StoreError::OutOfMemory);
        };
        for parameter in [
            CParameter::CompressionLevel(LEVEL),
            CParameter::ContentSizeFlag(true),
            CParameter::ChecksumFlag(false),
            CParameter::DictIdFlag(false),
        ] {
            let _ = context.set_parameter(parameter).map_err(failure)?;
        }
        Ok(Self { context, output: Vec::new() })
    }

    /// The frame of `raw`, valid until the next frame.
    pub(crate) fn compress(&mut self, raw: &[u8]) -> Result<&[u8], StoreError> {
        if raw.is_empty() {
            return Err(StoreError::UnexpectedEnd);
        }
        let bound = zstd::zstd_safe::compress_bound(raw.len());
        self.output.clear();
        let Ok(()) = self.output.try_reserve_exact(bound) else {
            return Err(StoreError::OutOfMemory);
        };
        // reason: zstd-safe writes into the reserved capacity and sets the length it wrote.
        let _ = self.context.compress2(&mut self.output, raw).map_err(failure)?;
        Ok(&self.output)
    }
}

fn failure(error: usize) -> StoreError {
    StoreError::Compress(error)
}

pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    crc32c::crc32c(bytes)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::tests::allocated;
    use sp_storage::StateVersion;

    /// Heap bound for one pinned zstd context compressing frames of up to 64 KiB.
    pub(crate) const ENCODE_BYTES: usize = 3 << 20;

    impl Row {
        pub(crate) fn from_payload(
            key: &[u8],
            block: u32,
            mut payload: Vec<u8>,
            allowance: usize,
        ) -> Result<Self, StoreError> {
            let total = allowed(key.len(), payload.len(), allowance)?;
            payload
                .try_reserve_exact(total - payload.len())
                .map_err(|_| StoreError::OutOfMemory)?;
            payload.extend_from_slice(key);
            #[expect(
                clippy::disallowed_methods,
                reason = "the payload was just extended by the key, so the distance is within its length"
            )]
            payload.rotate_right(key.len());
            Ok(Self { bytes: payload, key_end: key.len(), block, seed: false })
        }
    }

    /// Value pages decoded through a writer-returned reader, which closing must not read back.
    #[expect(
        clippy::disallowed_types,
        reason = "reader threads add to the count while the test reads it"
    )]
    pub(crate) static WRITTEN_PAYLOAD_DECODES: core::sync::atomic::AtomicUsize =
        core::sync::atomic::AtomicUsize::new(0);

    /// Logical-count walks of a writer-returned reader, whose writer already counted its rows.
    #[expect(
        clippy::disallowed_types,
        reason = "reader threads add to the count while the test reads it"
    )]
    pub(crate) static WRITTEN_LOGICAL_COUNTS: core::sync::atomic::AtomicUsize =
        core::sync::atomic::AtomicUsize::new(0);

    /// Reads of kept files by file hash, so closing tests can name every read of a file the same
    /// closing wrote. A test's counts are its own `Sink`, which only the threads it names count
    /// into; the table never grows while it counts, and threads without a sink allocate nothing.
    pub(crate) mod reads {
        use sp_core::H256;

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        #[expect(
            clippy::field_scoped_visibility_modifiers,
            reason = "the tests across the crate read the counts as fields"
        )]
        pub(crate) struct Counts {
            /// Region reader opens through the store's cache.
            pub(crate) opens: usize,
            /// Value and array pages decoded.
            pub(crate) payload_decodes: usize,
            /// Run, header and more pages decoded outside a flat rows join.
            pub(crate) keys_decodes: usize,
            /// Run, header and more pages decoded while recording joins the file's keys to their
            /// flat rows.
            pub(crate) joined_keys_decodes: usize,
            /// Pages taken from the store's cache instead of decompressed.
            pub(crate) cache_hits: usize,
            /// Long runs' headers checked.
            pub(crate) long_header_checks: usize,
            /// Walks of the file's Keys that join its keys to their flat rows.
            pub(crate) walks: usize,
            pub(crate) repeated_walks: usize,
        }

        /// One test's counts, which every thread it counts on adds to.
        pub(crate) struct Sink {
            counts: parking_lot::Mutex<Vec<(H256, Counts)>>,
            walked: parking_lot::Mutex<Vec<(H256, u64)>>,
        }

        std::thread_local! {
            /// PageIndex checks this thread made, one per region read from its file rather than
            /// the store's cache.
            #[expect(
                clippy::disallowed_types,
                reason = "a counter of one thread, which no other thread reads"
            )]
            pub(crate) static INDEX_CHECKS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
            /// Bytes this thread's rows moved within their own buffers after a read filled them.
            #[expect(
                clippy::disallowed_types,
                reason = "a counter of one thread, which no other thread reads"
            )]
            pub(crate) static MOVED: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
            /// Keys dictionaries this thread prepared for decoding.
            #[expect(
                clippy::disallowed_types,
                reason = "a counter of one thread, which no other thread reads"
            )]
            pub(crate) static DICTIONARY_PREPARES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
            #[expect(
                clippy::disallowed_types,
                reason = "a flag of one thread, which no other thread reads"
            )]
            static JOINING: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
            /// The sink this thread's reads count into; a thread without one counts nothing.
            static SINK: parking_lot::Mutex<Option<std::sync::Arc<Sink>>> =
                const { parking_lot::Mutex::new(None) };
        }

        impl Sink {
            /// Empty counts with room for `files`, so counting allocates nothing.
            pub(crate) fn new(files: usize) -> std::sync::Arc<Self> {
                std::sync::Arc::new(Self {
                    counts: parking_lot::Mutex::new(Vec::with_capacity(files)),
                    walked: parking_lot::Mutex::new(Vec::with_capacity(files)),
                })
            }

            /// Makes the calling thread's reads count here.
            pub(crate) fn count(self: &std::sync::Arc<Self>) {
                SINK.with(|sink| *sink.lock() = Some(std::sync::Arc::clone(self)));
            }

            /// The counts of the file `hash`; a file no reader touched counted nothing.
            pub(crate) fn of(&self, hash: H256) -> Counts {
                match self.counts.lock().iter().find(|(held, _)| *held == hash) {
                    Some((_, counts)) => *counts,
                    None => Counts::default(),
                }
            }

            fn add(&self, hash: H256, count: impl FnOnce(&mut Counts)) {
                let mut counts = self.counts.lock();
                match counts.iter_mut().find(|(held, _)| *held == hash) {
                    Some((_, counts)) => count(counts),
                    None => {
                        let mut counted = Counts::default();
                        count(&mut counted);
                        counts.push((hash, counted));
                    }
                }
            }

            fn walk(&self, hash: H256, region: u64) {
                let repeated = {
                    let mut walked = self.walked.lock();
                    let repeated = walked.contains(&(hash, region));
                    if !repeated {
                        walked.push((hash, region));
                    }
                    repeated
                };
                self.add(hash, |counts| {
                    counts.walks += 1;
                    counts.repeated_walks += usize::from(repeated);
                });
            }
        }

        pub(crate) fn add(hash: Option<H256>, count: impl FnOnce(&mut Counts)) {
            SINK.with(|sink| {
                if let (Some(sink), Some(hash)) = (&*sink.lock(), hash) {
                    sink.add(hash, count);
                }
            });
        }

        /// Counts the reads of `pools`' threads and the calling thread into new counts with room
        /// for `files`, which `of` then reads on the calling thread.
        pub(crate) fn reset(pools: [&rayon::ThreadPool; 2], files: usize) {
            let sink = Sink::new(files);
            for pool in pools {
                let _ = pool.broadcast(|_| sink.count());
            }
            sink.count();
        }

        /// The counts of the file `hash` since this thread's last `reset`.
        pub(crate) fn of(hash: H256) -> Counts {
            SINK.with(|sink| match &*sink.lock() {
                Some(sink) => sink.of(hash),
                None => panic!("reads counted without a reset on this thread"),
            })
        }

        pub(crate) fn walk(hash: Option<H256>, region: u64) {
            SINK.with(|sink| {
                if let (Some(sink), Some(hash)) = (&*sink.lock(), hash) {
                    sink.walk(hash, region);
                }
            });
        }

        pub(crate) fn keys(hash: Option<H256>) {
            let joining = JOINING.get();
            add(hash, |counts| {
                if joining {
                    counts.joined_keys_decodes += 1;
                } else {
                    counts.keys_decodes += 1;
                }
            });
        }

        /// Marks the calling thread as joining a file's keys to their flat rows until the guard
        /// drops.
        #[clippy::has_significant_drop]
        pub(crate) struct Joining;

        impl Joining {
            pub(crate) fn enter() -> Self {
                JOINING.set(true);
                Self
            }
        }

        impl Drop for Joining {
            fn drop(&mut self) {
                JOINING.set(false);
            }
        }
    }

    #[test]
    fn block_justifications_preserve_tagged_bytes_and_refuse_invalid_facts() {
        let proofs = Encode::encode(&vec![
            (2_u64, (*b"FRNK", vec![3_u8, 4])),
            (u64::MAX, (*b"TEST", vec![8])),
        ]);
        let row = block(9, b"header", Some(&proofs), 4096).unwrap();
        let (header, found) = block_payload(row.payload()).unwrap();
        assert_eq!(header, b"header");
        assert_eq!(found, Some(proofs.as_slice()));
        assert!(crate::block::proofs(Some(&proofs[..proofs.len() - 1]), |_, _| {}).is_err());
        let mut trailing = proofs.clone();
        trailing.push(0);
        assert!(crate::block::proofs(Some(&trailing), |_, _| {}).is_err());
        let narrow = Encode::encode(&vec![(2_u32, (*b"FRNK", vec![3_u8, 4]))]);
        assert!(
            crate::block::proofs(Some(&narrow), |_, _| {}).is_err(),
            "a proof records a whole appended count"
        );
    }

    /// The reused context stays within `ENCODE_BYTES` over frames of every size the writer makes,
    /// a reused context writes the bytes a fresh one does, and into the output it already holds.
    #[test]
    fn pinned_native_encoder_fits_its_source_derived_owner() {
        let mut input = vec![0_u8; 64 << 10];
        let mut word = 1_u32;
        for byte in &mut input {
            word ^= word << 13;
            word ^= word >> 17;
            word ^= word << 5;
            *byte = word as u8;
        }
        let mut reused = Encoder::allocate().unwrap();
        for length in [1, 4096, 32 << 10, 64 << 10] {
            let frame = reused.compress(&input[..length]).unwrap().to_vec();
            assert!(reused.context.sizeof() <= ENCODE_BYTES);
            let mut fresh = Encoder::allocate().unwrap();
            assert_eq!(frame, fresh.compress(&input[..length]).unwrap());
        }
        let _ = allocated(|| {
            for length in [1, 4096, 32 << 10, 64 << 10] {
                let _ = reused.compress(&input[..length]).unwrap();
            }
        });
        assert_eq!(crate::tests::calls(), 0, "frames reuse the largest output");
    }

    #[test]
    fn pinned_native_decoder_fits_its_charged_owner() {
        let context = zstd::zstd_safe::DCtx::create();
        assert!(context.sizeof() <= DECODE_BYTES);
    }

    #[test]
    fn native_rows_enforce_the_received_allocation_budget() {
        let key = vec![7_u8; (1 << 20) + 1];
        let row = storage(&key, 1, Some(StorageBytes::inline(b"")), key.len() + 5).unwrap();
        assert_eq!(row.key(), key);
        assert_eq!(row.payload(), [1, 0, 0, 0, 0]);
        assert_eq!(row.capacity(), key.len() + 5);
        assert_eq!(row.key().as_ptr().wrapping_add(key.len()), row.payload().as_ptr());
        assert_eq!(
            storage(&key, 1, Some(StorageBytes::inline(b"")), key.len() + 4).unwrap_err().kind(),
            ErrorKind::Exhausted
        );
        assert_eq!(storage(b"k", 2, None, 2).unwrap().payload(), [0]);
        assert_eq!(
            block(3, b"h", Some(b"p"), 15).unwrap().payload(),
            [1, 0, 0, 0, b'h', 1, 1, 0, 0, 0, b'p']
        );
        assert_eq!(block(3, b"h", Some(b"p"), 14).unwrap_err().kind(), ErrorKind::Exhausted);
        assert_eq!(body(4, StateVersion::V0, &[&[0]], 6).unwrap().payload(), [1, 0]);
        assert_eq!(body(4, StateVersion::V1, &[&[0]], 5).unwrap_err().kind(), ErrorKind::Exhausted);
    }

    #[test]
    fn crc32c_uses_castagnoli() {
        const BYTEWISE: crc::Crc<u32, crc::Table<1>> =
            crc::Crc::<u32, crc::Table<1>>::new(&crc::CRC_32_ISCSI);
        assert_eq!(checksum(b"123456789"), 0xE306_9283);
        assert_eq!(BYTEWISE.checksum(b"123456789"), 0xE306_9283);
        let input: Vec<u8> = (0..8225_usize)
            .map(|index| (index as u8).wrapping_mul(37).wrapping_add((index >> 3) as u8))
            .collect();
        for length in [0, 1, 15, 16, 17, 255, 256, 257, 4095, 4096, 4097, 8193] {
            for offset in [0, 1, 7, 15, 16, 31] {
                let bytes = &input[offset..offset + length];
                let expected = BYTEWISE.checksum(bytes);
                assert_eq!(checksum(bytes), expected, "length {length}, offset {offset}");
                for chunk in [1, 7, 15, 16, 17, 255, 256, 257, 4096] {
                    let mut bytewise = BYTEWISE.digest();
                    let mut appended = 0;
                    for bytes in bytes.chunks(chunk) {
                        bytewise.update(bytes);
                        appended = crc32c::crc32c_append(appended, bytes);
                    }
                    assert_eq!(
                        bytewise.finalize(),
                        expected,
                        "bytewise length {length}, offset {offset}, chunk {chunk}"
                    );
                    assert_eq!(
                        appended, expected,
                        "appended length {length}, offset {offset}, chunk {chunk}"
                    );
                }
            }
        }
    }
    #[test]
    fn flags_empty_and_proof_presence_are_distinct() {
        let value_row = |value| storage(b"k", 1, value, 4096).unwrap();
        assert_ne!(value_row(None).payload(), value_row(Some(StorageBytes::inline(b""))).payload());
        assert_eq!(value_row(Some(StorageBytes::hashed(&[7; 32]))).payload()[0], 2);
        let block_row = |proofs| block(2, &[1], proofs, 4096).unwrap();
        assert_ne!(block_row(None).payload(), block_row(Some(&[0])).payload());
        let empty = body(2, StateVersion::V1, &[&[0]], 4096).unwrap();
        assert_eq!(empty.key(), 2_u32.to_be_bytes());
        assert_eq!(empty.payload(), [2, 0]);
        assert_eq!(
            storage(&[1], 1, Some(StorageBytes::inline(&[1; 64])), 1).unwrap_err().kind(),
            ErrorKind::Exhausted
        );
    }
    #[test]
    fn empty_and_skippable_units_are_refused() {
        let skippable = [0x50, 0x2A, 0x4D, 0x18, 0, 0, 0, 0];
        assert!(frame_header(&skippable, 0).is_err());
        let mut encoder = Encoder::allocate().unwrap();
        let frame = encoder.compress(b"unit").unwrap();
        frame_header(frame, 4).unwrap();
        assert!(frame_header(frame, 5).is_err());
        assert_eq!(
            Encoder::allocate().unwrap().compress(&[]).unwrap_err().kind(),
            ErrorKind::Source
        );
    }

    #[test]
    fn frame_headers_are_constrained() {
        let payload = vec![7; 1024];
        let mut compressor = zstd::bulk::Compressor::new(3).unwrap();
        compressor.set_parameter(zstd::zstd_safe::CParameter::ChecksumFlag(true)).unwrap();
        let checksummed = compressor.compress(&payload).unwrap();
        assert_eq!(zstd::bulk::decompress(&checksummed, payload.len()).unwrap(), payload);
        assert!(frame_header(&checksummed, 1024).is_err());
        let frame = Encoder::allocate().unwrap().compress(&payload).unwrap().to_vec();
        frame_header(&frame, 1024).unwrap();
        let edited = |edit: &dyn Fn(&mut Vec<u8>)| {
            let mut bytes = frame.clone();
            edit(&mut bytes);
            bytes
        };
        let cases: [(&str, Vec<u8>); 7] = [
            ("checksum flag", edited(&|frame| frame[4] |= 0x04)),
            ("dictionary id flag", edited(&|frame| frame[4] |= 0x01)),
            ("reserved bit", edited(&|frame| frame[4] |= 0x08)),
            ("content size absent", edited(&|frame| frame[4] &= 0x1F)),
            (
                "skippable frame",
                edited(&|frame| frame[..4].copy_from_slice(&[0x50, 0x2A, 0x4D, 0x18])),
            ),
            ("trailing byte", edited(&|frame| frame.push(0))),
            ("truncated frame", edited(&|frame| frame.truncate(frame.len() - 1))),
        ];
        for (what, bytes) in cases {
            assert!(frame_header(&bytes, 1024).is_err(), "{what} accepted");
        }
        assert!(frame_header(&frame, 1025).is_err(), "declared length above the frame accepted");
    }

    #[test]
    fn frame_window_is_bounded_by_the_decoded_length() {
        let payload = vec![7; 1024];
        let frame = zstd::bulk::compress(&payload, 3).unwrap();
        assert_eq!(frame[4] & 0x60, 0x60);
        let mut windowed = frame[..5].to_vec();
        windowed[4] &= !0x20;
        windowed.push(0);
        windowed.extend_from_slice(&frame[5..]);
        frame_header(&windowed, 1024).unwrap();
        windowed[5] = 0x58;
        assert_eq!(zstd::bulk::decompress(&windowed, payload.len()).unwrap(), payload);
        assert!(frame_header(&windowed, 1024).is_err());
    }

    #[test]
    fn bounded_reads_refuse_growth_without_changing_the_held_bytes() {
        for prepaid in [0, 17, usize::MAX - 1] {
            let mut account = Workspace::bounded(prepaid);
            let error = account.hold(prepaid + 1).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Exhausted);
            assert_eq!(account.used, 0);
            assert_eq!(account.limit, prepaid);

            account.hold(prepaid).unwrap();
            let error = account.hold(1).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Exhausted);
            assert_eq!(account.used, prepaid);
            assert_eq!(account.limit, prepaid);

            account.release(prepaid);
            account.hold(prepaid).unwrap();
            assert_eq!(account.used, prepaid);
            assert_eq!(account.limit, prepaid);
        }
    }

    #[test]
    fn writer_capacity_refuses_an_impossible_allocation() {
        let mut values = vec![7_u8];
        let before = values.capacity();
        let (result, peak) = allocated(|| exact(&mut values, usize::MAX));
        assert!(matches!(result, Err(StoreError::OutOfMemory)));
        assert_eq!(peak, 0);
        assert_eq!(values, [7_u8]);
        assert_eq!(values.capacity(), before);
    }
}
