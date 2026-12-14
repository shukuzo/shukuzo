#![expect(
    clippy::pub_use,
    reason = "readers across the workspace name the row types at `file::Row` and `file::Reads`, and tests the test support at `file::`"
)]

use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;
use std::{fs, io};

use parity_scale_codec::{Decode, DecodeWithMemTracking, Encode};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;

use crate::StoreError;
use crate::store::Stored;

/// The version of the index files this binary derives, carried in their files-table kind.
pub(crate) const INDEX_VERSION: u8 = 2;

/// The rows one batch of a history read holds at most.
pub const PAGE_ROWS: u32 = 512;
/// The row bytes one batch of a point read holds at most.
pub(crate) const PAGE_BYTES: usize = 32 << 10;
pub(crate) mod packed;
pub mod raw;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
#[cfg(any(test, feature = "testing"))]
pub use testing::{ReadFile, read_selected_test, read_test, write_test};

#[cfg(test)]
pub(crate) mod tests;

/// The input of a native reader: a writer's or an external import's own descriptor, or a kept or
/// spilled file's identity, whose one descriptor every reader of the file shares.
pub(crate) enum Input<'pin> {
    Shared(Arc<fs::File>),
    Identity(std::borrow::Cow<'pin, Arc<crate::pin::Identity>>),
}

impl Input<'_> {
    pub(crate) fn file(&self) -> Result<&fs::File, StoreError> {
        match self {
            Self::Shared(input) => Ok(input),
            Self::Identity(identity) => identity.input(),
        }
    }
}

pub(crate) use raw::block_payload;
pub use raw::{Reads, Row};

/// Fixed Rust page and metadata workspace admitted before a raw cursor is opened.
pub const READ_BYTES: usize = 384 << 10;

/// One stored version borrowed while its reader holds the bytes.
///
/// A body is never deleted; its value holds the body, and `hashed` whether its block's state
/// version is 1.
#[derive(Debug, Clone, Copy)]
pub struct Version<'row> {
    /// The complete stored key.
    pub key: &'row [u8],
    /// The block of this version.
    pub block: u32,
    /// The checked native value, absent for a deletion.
    pub value: Option<StorageBytes<&'row [u8]>>,
}

impl<'row> Version<'row> {
    pub(crate) fn checked(
        key: &'row [u8],
        block: u32,
        payload: &'row [u8],
    ) -> Result<Self, StoreError> {
        Ok(Self { key, block, value: storage(payload)? })
    }

    /// The version a native payload of `kind` holds.
    pub(crate) fn native(
        kind: raw::PayloadKind,
        key: &'row [u8],
        block: u32,
        payload: &'row [u8],
    ) -> Result<Self, StoreError> {
        match kind {
            raw::PayloadKind::Storage | raw::PayloadKind::Merkle | raw::PayloadKind::Index => {
                Self::checked(key, block, payload)
            }
            raw::PayloadKind::Extrinsic => {
                let (version, body) = body_payload(payload)?;
                Ok(Self::body(key, block, version, body))
            }
            raw::PayloadKind::Block => {
                Ok(Self { key, block, value: Some(StorageBytes { hashed: false, bytes: payload }) })
            }
        }
    }

    /// The version of a block's body.
    pub(crate) fn body(
        key: &'row [u8],
        block: u32,
        version: sp_storage::StateVersion,
        body: &'row [u8],
    ) -> Self {
        let hashed = version == sp_storage::StateVersion::V1;
        Self { key, block, value: Some(StorageBytes { hashed, bytes: body }) }
    }

    /// The extrinsics of a body's version, as [`extrinsics`] walks a body file's row.
    pub fn extrinsics(&self) -> Result<Extrinsics<'row>, StoreError> {
        let Some(StorageBytes { hashed, bytes }) = self.value else {
            return Err(StoreError::InvalidTag);
        };
        let version =
            if hashed { sp_storage::StateVersion::V1 } else { sp_storage::StateVersion::V0 };
        body_extrinsics(self.key, version, bytes)
    }
}

/// A native storage value, borrowed without allocating.
pub fn storage(payload: &[u8]) -> Result<Option<StorageBytes<&[u8]>>, StoreError> {
    let Some((&tag, bytes)) = payload.split_first() else {
        return Err(StoreError::UnexpectedEnd);
    };
    if tag == 0 && bytes.is_empty() {
        return Ok(None);
    }
    let Some((prefix, value)) = bytes.split_first_chunk::<4>() else {
        return Err(StoreError::InvalidTag);
    };
    if !matches!(tag, 1 | 2) {
        return Err(StoreError::InvalidTag);
    }
    let Ok(length) = usize::try_from(u32::from_le_bytes(*prefix)) else {
        return Err(StoreError::MalformedPage);
    };
    if value.len() != length {
        return Err(StoreError::MalformedPage);
    }
    Ok(Some(StorageBytes { hashed: tag == 2, bytes: value }))
}

/// The bytes of the key of a body file's row: its block number.
const BODY_KEY_BYTES: usize = 4;

/// The extrinsics of a body file's row, in order.
///
/// A block's number keys the row, which holds its state version's tag and its body as the network
/// encodes it. Each item is one extrinsic's ordinal, whether its extrinsics root hashes it and its
/// SCALE encoding, found by reading each length; an empty body yields the one item
/// `(None, false, [])` that stands for it.
pub fn extrinsics<'payload>(
    key: &[u8],
    payload: &'payload [u8],
) -> Result<Extrinsics<'payload>, StoreError> {
    let (version, body) = body_payload(payload)?;
    body_extrinsics(key, version, body)
}

/// A body file row's state version and body.
fn body_payload(payload: &[u8]) -> Result<(sp_storage::StateVersion, &[u8]), StoreError> {
    let Some((tag, body)) = payload.split_first() else { return Err(StoreError::InvalidTag) };
    let version = match tag {
        1 => sp_storage::StateVersion::V0,
        2 => sp_storage::StateVersion::V1,
        _ => return Err(StoreError::InvalidTag),
    };
    Ok((version, body))
}

fn body_extrinsics<'body>(
    key: &[u8],
    version: sp_storage::StateVersion,
    body: &'body [u8],
) -> Result<Extrinsics<'body>, StoreError> {
    if key.len() != BODY_KEY_BYTES {
        return Err(StoreError::MalformedPage);
    }
    let walk = crate::block::extrinsics(body, || StoreError::MalformedBody)?;
    let empty = walk.left() == 0;
    Ok(Extrinsics { walk, version, empty, next: 0 })
}

/// One extrinsic of a body file row; the empty body's one item has no ordinal and no bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extrinsic<'payload> {
    /// The extrinsic's position in its body.
    pub ordinal: Option<u32>,
    /// Whether the extrinsics root hashes the extrinsic.
    pub hashed: bool,
    /// The extrinsic's SCALE encoding.
    pub encoded: &'payload [u8],
}

/// A walk over a body file row's extrinsics: see [`extrinsics`].
pub struct Extrinsics<'payload> {
    walk: crate::block::Extrinsics<'payload>,
    version: sp_storage::StateVersion,
    empty: bool,
    next: u32,
}

impl fmt::Debug for Extrinsics<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Extrinsics").field("next", &self.next).finish_non_exhaustive()
    }
}

impl Extrinsics<'_> {
    /// Where the next extrinsic starts in its body.
    pub(crate) fn offset(&self) -> usize {
        self.walk.offset()
    }

    /// The extrinsics the walk has left to yield, the empty body's one item counted.
    pub(crate) fn left(&self) -> u32 {
        self.walk.left() + u32::from(self.empty)
    }
}

impl<'payload> Iterator for Extrinsics<'payload> {
    type Item = Result<Extrinsic<'payload>, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.empty {
            self.empty = false;
            // reason: a walk with no extrinsic left yields only trailing bytes' refusal.
            let marker = Extrinsic { ordinal: None, hashed: false, encoded: &[] };
            return Some(match self.walk.next() {
                None => Ok(marker),
                Some(end) => end.map(|_| marker),
            });
        }
        let (encoded, _) = match self.walk.next()? {
            Ok(extrinsic) => extrinsic,
            Err(error) => return Some(Err(error)),
        };
        let index = self.next;
        self.next += 1;
        let hashed = crate::state::hashed(self.version, encoded.len());
        Some(Ok(Extrinsic { ordinal: Some(index), hashed, encoded }))
    }
}

/// Whether a file of `kind` holds a trie's storage: changes or a snapshot of the main trie or a
/// child trie, whose regions share a Keys dictionary and whose segments form arrays.
pub(crate) fn trie(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Storage(
            Storage::Changes(Entry::Main(_) | Entry::Child(_))
                | Storage::Snapshot(Entry::Main(_) | Entry::Child(_))
        )
    )
}

pub(crate) fn payload_kind(kind: &Kind) -> raw::PayloadKind {
    packed::RegionRole::of(kind).payload()
}

/// The blocks a file's or a region's payload spans, both ends inside.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Domain {
    /// The first block.
    pub first: u32,
    /// The last block.
    pub last: u32,
}

impl Domain {
    /// The blocks from the first to the last.
    pub(crate) const fn blocks(self) -> RangeInclusive<u32> {
        self.first..=self.last
    }
}

/// Native payload domain, including a Merkle changes file's verification base.
pub(crate) fn domain(kind: &Kind, range: &Range) -> Domain {
    packed::Kind::of(kind).domain(range)
}

/// A catalogued file's record with its logical writes decoded.
pub type Record = RecordOf<LogicalWrites>;

/// A catalogued file's identity, range, footer CRC and logical writes, stored in the layout of the
/// tuple of its fields in order. `Writes` is the logical writes, or their undecoded encoding.
#[derive(Debug, Clone, PartialEq, Eq, Encode)]
pub struct RecordOf<Writes> {
    /// The file's identity.
    pub file: File,
    /// The blocks and kind of the file.
    pub range: Range,
    /// The CRC of the file's footer.
    pub crc: u32,
    /// The logical writes the file keeps.
    pub writes: Writes,
}

impl<Writes: redb::Value + 'static> redb::Value for RecordOf<Writes> {
    type SelfType<'value>
        = RecordOf<Writes::SelfType<'value>>
    where
        Self: 'value;
    type AsBytes<'value>
        = Vec<u8>
    where
        Self: 'value;

    fn fixed_width() -> Option<usize> {
        // plainstyle-allow(wide-tuple): records written before are redb's encoding of this tuple.
        <(File, Range, u32, Writes) as redb::Value>::fixed_width()
    }

    fn from_bytes<'data>(data: &'data [u8]) -> Self::SelfType<'data>
    where
        Self: 'data,
    {
        // plainstyle-allow(wide-tuple): records written before are redb's encoding of this tuple.
        let stored = <(File, Range, u32, Writes) as redb::Value>::from_bytes(data);
        RecordOf { file: stored.0, range: stored.1, crc: stored.2, writes: stored.3 }
    }

    fn as_bytes<'value, 'stored: 'value>(
        value: &'value Self::SelfType<'stored>,
    ) -> Self::AsBytes<'value>
    where
        Self: 'stored,
    {
        // Each field's own encoding, framed as the tuple frames its fields, so no field is cloned
        // into a tuple of values.
        let file = <File as redb::Value>::as_bytes(&value.file);
        let range = <Range as redb::Value>::as_bytes(&value.range);
        let writes = Writes::as_bytes(&value.writes);
        // plainstyle-allow(wide-tuple): records written before are redb's encoding of this tuple.
        let encoded = (file.as_ref(), range.as_ref(), value.crc, writes.as_ref());
        // plainstyle-allow(wide-tuple): records written before are redb's encoding of this tuple.
        <(Stored<File>, Stored<Range>, u32, Stored<Writes>) as redb::Value>::as_bytes(&encoded)
    }

    fn type_name() -> redb::TypeName {
        // plainstyle-allow(wide-tuple): records written before are redb's encoding of this tuple.
        <(File, Range, u32, Writes) as redb::Value>::type_name()
    }
}

/// Logical writes kept by one local generation file, in native entry order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Decode, DecodeWithMemTracking, Encode)]
pub struct LogicalWrites(Vec<(Entry, u64)>);

impl LogicalWrites {
    pub(crate) fn new(rows: Vec<(Entry, u64)>) -> Result<Self, StoreError> {
        if rows.iter().any(|(_, count)| *count == 0)
            || rows.array_windows().any(|[left, right]| left.0 >= right.0)
        {
            return Err(StoreError::InvalidOrder);
        }
        Ok(Self(rows))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &(Entry, u64)> {
        self.0.iter()
    }

    /// A shared file lists only the entries with a nonzero count.
    pub(crate) fn count(&self, entry: &Entry) -> u64 {
        match self.0.binary_search_by(|(held, _)| held.cmp(entry)) {
            Ok(at) => self.0.get(at).expect("the search found this entry").1,
            Err(_) => 0,
        }
    }

    pub(crate) fn into_rows(self) -> Vec<(Entry, u64)> {
        self.0
    }
}

/// A state history file's contents for one storage entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, DecodeWithMemTracking)]
pub enum Storage {
    /// The entry's changes over a block range.
    Changes(Entry),
    /// The entry's complete state at one block.
    Snapshot(Entry),
}

impl Encode for Storage {
    fn size_hint(&self) -> usize {
        match self {
            Self::Changes(entry) | Self::Snapshot(entry) => 1 + entry.size_hint(),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Changes(entry) => {
                0_u8.encode_to(dest);
                entry.encode_to(dest);
            }
            Self::Snapshot(entry) => {
                1_u8.encode_to(dest);
                entry.encode_to(dest);
            }
        }
    }
}

impl parity_scale_codec::EncodeLike for Storage {}

impl Decode for Storage {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Changes(Entry::decode(input)?)),
            1 => Ok(Self::Snapshot(Entry::decode(input)?)),
            _ => Err(parity_scale_codec::Error::from(
                "Could not decode `Storage`, variant doesn't exist",
            )),
        }
    }
}

/// A chain history file's contents, whose tags follow those of [`Storage`] in a [`Kind`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, DecodeWithMemTracking)]
pub enum Chain {
    /// A full canonical boundary inventory at the first domain block, then changes whose
    /// Prefix and `ChildRoots` nodes are standalone suffix roots at their entry's full key depth.
    /// Short rows keep their inline value or V1 hash; a deletion removes the entry.
    Merkle,
    /// Canonical headers, bodies and justifications.
    Block,
}

impl Encode for Chain {
    fn size_hint(&self) -> usize {
        1
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Merkle => 2_u8.encode_to(dest),
            Self::Block => 3_u8.encode_to(dest),
        }
    }
}

impl parity_scale_codec::EncodeLike for Chain {}

impl Decode for Chain {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            2 => Ok(Self::Merkle),
            3 => Ok(Self::Block),
            _ => Err(parity_scale_codec::Error::from(
                "Could not decode `Chain`, variant doesn't exist",
            )),
        }
    }
}

/// A file's kind: state history of one storage entry, or chain history.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// State history of one storage entry.
    Storage(Storage),
    /// Chain history.
    Chain(Chain),
}

impl From<Storage> for Kind {
    fn from(kind: Storage) -> Self {
        Self::Storage(kind)
    }
}

impl TryFrom<Kind> for Storage {
    type Error = StoreError;
    fn try_from(kind: Kind) -> Result<Self, StoreError> {
        match kind {
            Kind::Storage(kind) => Ok(kind),
            Kind::Chain(_) => Err(StoreError::InvalidTag),
        }
    }
}

impl fmt::Debug for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(kind) => kind.fmt(f),
            Self::Chain(kind) => kind.fmt(f),
        }
    }
}

impl Kind {
    /// The version this binary writes for a derived kind, which only the index files are; kept
    /// kinds carry none.
    pub(crate) fn derived(&self) -> Option<u8> {
        if matches!(
            self,
            Self::Storage(Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_)))
        ) {
            Some(INDEX_VERSION)
        } else {
            None
        }
    }
}

impl Encode for Kind {
    fn size_hint(&self) -> usize {
        #[expect(
            clippy::disallowed_methods,
            reason = "a kind that is not derived encodes no version"
        )]
        let derived = self.derived().map_or(0, |version| version.size_hint());
        match self {
            Self::Storage(kind) => kind.size_hint() + derived,
            Self::Chain(kind) => kind.size_hint(),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Storage(kind) => kind.encode_to(dest),
            Self::Chain(kind) => kind.encode_to(dest),
        }
        if let Some(version) = self.derived() {
            version.encode_to(dest);
        }
    }
}

impl DecodeWithMemTracking for Kind {}
impl Decode for Kind {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let kind = match u8::decode(input)? {
            0 => Self::Storage(Storage::Changes(Entry::decode(input)?)),
            1 => Self::Storage(Storage::Snapshot(Entry::decode(input)?)),
            2 => Self::Chain(Chain::Merkle),
            3 => Self::Chain(Chain::Block),
            _ => return Err(parity_scale_codec::Error::from("invalid Kind variant")),
        };
        match kind.derived() {
            Some(version) if u8::decode(input)? != version => {
                Err(parity_scale_codec::Error::from("derived Kind of another version"))
            }
            Some(_) | None => Ok(kind),
        }
    }
}

/// Files block facts; this value does not authenticate a file.
#[derive(Debug, Clone, PartialEq, Eq, DecodeWithMemTracking)]
pub enum Range {
    /// The complete state at one block.
    Snapshot(u32),
    /// Changes over a block range.
    Changes(RangeInclusive<u32>),
    /// A kept segment of a small close or an execution interval, which its range merge
    /// replaces; its file declares the `Changes` range of the same blocks.
    Segment(RangeInclusive<u32>),
}

impl Encode for Range {
    fn size_hint(&self) -> usize {
        match self {
            Self::Snapshot(block) => 1 + block.size_hint(),
            Self::Changes(blocks) | Self::Segment(blocks) => 1 + Encode::size_hint(blocks),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Snapshot(block) => {
                0_u8.encode_to(dest);
                block.encode_to(dest);
            }
            Self::Changes(blocks) => {
                1_u8.encode_to(dest);
                blocks.encode_to(dest);
            }
            Self::Segment(blocks) => {
                2_u8.encode_to(dest);
                blocks.encode_to(dest);
            }
        }
    }
}

impl parity_scale_codec::EncodeLike for Range {}

impl Decode for Range {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Snapshot(u32::decode(input)?)),
            1 => Ok(Self::Changes(RangeInclusive::decode(input)?)),
            2 => Ok(Self::Segment(RangeInclusive::decode(input)?)),
            _ => Err(parity_scale_codec::Error::from(
                "Could not decode `Range`, variant doesn't exist",
            )),
        }
    }
}

impl Range {
    pub(crate) fn blocks(&self) -> RangeInclusive<u32> {
        match self {
            Self::Snapshot(block) => *block..=*block,
            Self::Changes(blocks) | Self::Segment(blocks) => blocks.clone(),
        }
    }

    /// The range a file of this record declares: a segment's file is a changes file.
    pub(crate) fn file(&self) -> Self {
        match self {
            Self::Snapshot(block) => Self::Snapshot(*block),
            Self::Changes(blocks) | Self::Segment(blocks) => Self::Changes(blocks.clone()),
        }
    }
}

impl redb::Key for Kind {
    fn compare(data1: &[u8], data2: &[u8]) -> core::cmp::Ordering {
        data1.cmp(data2)
    }
}

/// Implements `redb::Value` for each listed type, stored as its SCALE encoding under the given
/// type name.
///
/// `scale_value!(Kind => "shukuzo::file::Kind")` expands to:
///
/// ```text
/// impl redb::Value for Kind {
///     type SelfType<'value> = Self;
///     type AsBytes<'value> = Vec<u8>;
///
///     fn fixed_width() -> Option<usize> {
///         None
///     }
///
///     fn from_bytes<'data>(mut data: &'data [u8]) -> Self
///     where
///         Self: 'data,
///     {
///         // reason: redb hands back only the bytes `as_bytes` wrote.
///         Self::decode(&mut data).expect("a stored value decodes as encoded")
///     }
///
///     fn as_bytes<'value, 'stored: 'value>(value: &'value Self) -> Vec<u8>
///     where
///         Self: 'stored,
///     {
///         value.encode()
///     }
///
///     fn type_name() -> redb::TypeName {
///         redb::TypeName::new("shukuzo::file::Kind")
///     }
/// }
/// ```
macro_rules! scale_value {
    ($($stored:ty => $name:literal),+ $(,)?) => {
        $(
            impl redb::Value for $stored {
                type SelfType<'value> = Self;
                type AsBytes<'value> = Vec<u8>;

                fn fixed_width() -> Option<usize> {
                    None
                }

                fn from_bytes<'data>(mut data: &'data [u8]) -> Self
                where
                    Self: 'data,
                {
                    // reason: redb hands back only the bytes `as_bytes` wrote.
                    Self::decode(&mut data).expect("a stored value decodes as encoded")
                }

                fn as_bytes<'value, 'stored: 'value>(value: &'value Self) -> Vec<u8>
                where
                    Self: 'stored,
                {
                    value.encode()
                }

                fn type_name() -> redb::TypeName {
                    redb::TypeName::new($name)
                }
            }
        )+
    };
}

scale_value!(
    Kind => "shukuzo::file::Kind",
    Range => "shukuzo::file::Range",
    LogicalWrites => "shukuzo::file::LogicalWrites",
);

/// A decoded identity claims bytes; it proves no file content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, DecodeWithMemTracking, Encode)]
pub struct File {
    hash: H256,
    bytes: u64,
}

/// A writer passing its bytes to `output` while computing their [`File`] identity, so a file
/// written here is hashed as it is written; [`File::import`] hashes a reader through it.
pub(crate) struct Identity<W> {
    output: W,
    hash: blake2b_simd::State,
    bytes: u64,
}

impl<W> Identity<W> {
    pub(crate) fn new(output: W) -> Self {
        Self { output, hash: blake2b_simd::Params::new().hash_length(32).to_state(), bytes: 0 }
    }

    /// The identity of the bytes written, and the output they went to.
    pub(crate) fn finish(self) -> (File, W) {
        let file =
            File { hash: H256::from_slice(self.hash.finalize().as_bytes()), bytes: self.bytes };
        (file, self.output)
    }
}

impl<W: io::Write> io::Write for Identity<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.output.write(buf)?;
        let kept = buf.get(..written).expect("a write reports at most the bytes it was given");
        let _ = self.hash.update(kept);
        self.bytes += u64::try_from(written).expect("a written length fits 64 bits");
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

impl File {
    /// Hashes from the caller's current position through EOF without seeking.
    pub fn import(reader: &mut dyn io::Read) -> io::Result<Self> {
        let mut identity = Identity::new(io::sink());
        let _ = io::copy(reader, &mut identity)?;
        Ok(identity.finish().0)
    }

    /// The BLAKE2b-256 hash of the file's bytes.
    pub fn hash(&self) -> H256 {
        self.hash
    }

    /// The file's length in bytes.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The file's name: its hash in lowercase hex.
    pub fn name(&self) -> String {
        format!("{:x}", self.hash)
    }
}

/// The bytes of a file's hash.
const HASH_BYTES: usize = 32;

impl redb::Value for File {
    type SelfType<'value> = Self;
    type AsBytes<'value> = <([u8; HASH_BYTES], u64) as redb::Value>::AsBytes<'value>;

    fn fixed_width() -> Option<usize> {
        <([u8; HASH_BYTES], u64) as redb::Value>::fixed_width()
    }

    fn from_bytes<'data>(data: &'data [u8]) -> Self::SelfType<'data>
    where
        Self: 'data,
    {
        let (hash, bytes) = <([u8; HASH_BYTES], u64) as redb::Value>::from_bytes(data);
        Self { hash: H256::from(hash), bytes }
    }

    fn as_bytes<'value, 'stored: 'value>(
        value: &'value Self::SelfType<'stored>,
    ) -> Self::AsBytes<'value>
    where
        Self: 'stored,
    {
        <([u8; HASH_BYTES], u64) as redb::Value>::as_bytes(&(value.hash.0, value.bytes))
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::File")
    }
}
