use core::ops::{Bound, RangeInclusive};

use parity_scale_codec::{Decode as _, Encode};
use redb::{AccessGuard, ReadTransaction, ReadableTable as _, Table, TableDefinition};
use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::{ConsensusEngineId, Justification, Justifications};
use sp_storage::StateVersion;

use crate::StoreError;

/// The bytes of a block hash.
pub(crate) const HASH_LEN: usize = 32;

/// A block row's key: the block's number, then its hash, so rows order by number. Stored in the
/// layout of the tuple of its fields in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Encode)]
pub(crate) struct Key {
    /// The block's number.
    pub number: u32,
    /// The block's hash.
    pub hash: [u8; HASH_LEN],
}

impl redb::Key for Key {
    fn compare(data1: &[u8], data2: &[u8]) -> core::cmp::Ordering {
        <(u32, [u8; HASH_LEN]) as redb::Key>::compare(data1, data2)
    }
}

/// A block's header, body version, proofs and revision; later facts advance the revision, which
/// closing compares. Stored in the layout of the tuple of its fields in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode)]
pub(crate) struct Row<'bytes> {
    /// The SCALE-encoded header.
    pub header: &'bytes [u8],
    /// Whether the kept body's state version is V1; `None` when no body is kept.
    pub body: Option<bool>,
    /// The SCALE-encoded proofs, each with the append count of the commit adding it.
    pub proofs: Option<&'bytes [u8]>,
    /// The revision later facts advance.
    pub revision: u32,
}

/// Implements redb's value layout using its encoding of the tuple of fields.
///
/// `tuple_values!(Key as Key: (u32, [u8; HASH_LEN]) => 'data, Key(number, hash))` expands to:
///
/// ```text
/// impl redb::Value for Key {
///     type SelfType<'data> = Key where Self: 'data;
///     type AsBytes<'value> = Vec<u8> where Self: 'value;
///
///     fn fixed_width() -> Option<usize> {
///         <(u32, [u8; HASH_LEN]) as redb::Value>::fixed_width()
///     }
///
///     fn from_bytes<'data>(data: &'data [u8]) -> Self::SelfType<'data>
///     where Self: 'data {
///         let (number, hash) = <(u32, [u8; HASH_LEN]) as redb::Value>::from_bytes(data);
///         Key { number, hash }
///     }
///
///     fn as_bytes<'value, 'data: 'value>(value: &'value Self::SelfType<'data>) -> Vec<u8>
///     where Self: 'data {
///         <(u32, [u8; HASH_LEN]) as redb::Value>::as_bytes(&(value.number, value.hash))
///     }
///
///     fn type_name() -> redb::TypeName {
///         <(u32, [u8; HASH_LEN]) as redb::Value>::type_name()
///     }
/// }
/// ```
macro_rules! tuple_values {
    ($($stored:ty as $value:ty : $tuple:ty => $data:lifetime, $record:ident($($field:ident),+));+ $(;)?) => {
        $(
            impl redb::Value for $stored {
                type SelfType<$data> = $value where Self: $data;
                type AsBytes<'value> = Vec<u8> where Self: 'value;

                fn fixed_width() -> Option<usize> {
                    <$tuple as redb::Value>::fixed_width()
                }

                fn from_bytes<$data>(data: &$data [u8]) -> Self::SelfType<$data>
                where Self: $data {
                    let ($($field),+) = <$tuple as redb::Value>::from_bytes(data);
                    $record { $($field),+ }
                }

                fn as_bytes<'value, $data: 'value>(value: &'value Self::SelfType<$data>) -> Vec<u8>
                where Self: $data {
                    <$tuple as redb::Value>::as_bytes(&($(value.$field),+))
                }

                fn type_name() -> redb::TypeName {
                    <$tuple as redb::Value>::type_name()
                }
            }
        )+
    };
}

tuple_values!(
    Key as Key: (u32, [u8; HASH_LEN]) => 'data, Key(number, hash);
    Row<'static> as Row<'data>: (&'static [u8], Option<bool>, Option<&'static [u8]>, u32) =>
        'data, Row(header, body, proofs, revision);
);

/// The proofs a block keeps, each with the [`crate::store::APPENDED`] count of the commit that
/// appended it: a capture holding an earlier count omits it.
pub(crate) type Proofs = Vec<(u64, Justification)>;
/// The count a proof records when the commit bringing it is the first to finalize, import or
/// bootstrap its block. No capture holds the block before that commit, so every capture reading
/// the block selects the proof, and recording no append keeps the row, and the block file
/// closing writes from it, independent of when other commits appended proofs.
pub(crate) const FINALIZED: u64 = 0;
/// Kept block rows, keyed by block number and hash.
pub(crate) const BLOCKS: TableDefinition<'_, Key, Row<'static>> = TableDefinition::new("blocks");
/// A block's body as the network encodes it, `Vec<OpaqueExtrinsic>::encode()`, as `sc-client-db`
/// keeps one BODY value per block: written and removed with its block row's marker, so an empty
/// body is the zero-count value.
pub(crate) const BODIES: TableDefinition<'_, Key, &'static [u8]> = TableDefinition::new("bodies");

/// The state version a row's stored flag records; `None` where the row keeps no body.
pub(crate) fn version(stored: Option<bool>) -> Option<StateVersion> {
    stored.map(|v1| if v1 { StateVersion::V1 } else { StateVersion::V0 })
}

fn write_body(
    table: &mut Table<'_, Key, &'static [u8]>,
    key: &Key,
    version: StateVersion,
    body: &[u8],
) -> Result<bool, StoreError> {
    let _ = table.insert(*key, body)?;
    Ok(version == StateVersion::V1)
}

/// The error a malformed body refuses with: kept damage for the open row, a malformed source row
/// for a body file's row, whose reader marks its file damaged.
pub(crate) type Refuse = fn() -> StoreError;

/// [`Refuse`] for a body file's row: a malformed source row, whose reader marks its file damaged.
const fn malformed_file_body() -> StoreError {
    StoreError::MalformedBody
}

/// [`Refuse`] for an open body row: kept damage.
pub(crate) const fn damaged() -> StoreError {
    StoreError::MalformedRecord
}

/// The extrinsics of a body, in order: each one's SCALE encoding and the payload after its
/// length, found by reading each length and skipping its payload, without decoding a payload;
/// a malformed body is refused with `refuse`.
pub(crate) fn extrinsics(value: &[u8], refuse: Refuse) -> Result<Extrinsics<'_>, StoreError> {
    let mut rest = value;
    let Ok(left) = parity_scale_codec::Compact::<u32>::decode(&mut rest) else {
        return Err(refuse());
    };
    let left = left.0;
    // reason: each extrinsic takes at least its length's byte, so a count beyond the row's bytes
    // is refused before a reader reserves for it.
    let Ok(count) = usize::try_from(left) else { return Err(refuse()) };
    if count > rest.len() {
        return Err(refuse());
    }
    Ok(Extrinsics { value, at: value.len() - rest.len(), left, refuse })
}

/// A walk over a body row's extrinsics: the row, the offset of the next extrinsic and how many
/// the row's count leaves.
pub(crate) struct Extrinsics<'row> {
    value: &'row [u8],
    at: usize,
    left: u32,
    refuse: Refuse,
}

impl<'row> Extrinsics<'row> {
    /// The offset of the next extrinsic in the body.
    pub(crate) fn offset(&self) -> usize {
        self.at
    }

    /// The extrinsics the walk has left to yield.
    pub(crate) fn left(&self) -> u32 {
        self.left
    }

    fn extrinsic(&mut self) -> Result<(&'row [u8], &'row [u8]), StoreError> {
        let start = self.value.get(self.at..).expect("the walk's offset stays within its row");
        let mut after_length = start;
        let Ok(length) = parity_scale_codec::Compact::<u32>::decode(&mut after_length) else {
            return Err((self.refuse)());
        };
        let length = length.0;
        let Ok(length) = usize::try_from(length) else { return Err((self.refuse)()) };
        let prefix = start.len() - after_length.len();
        let Some(encoded) = prefix.checked_add(length).and_then(|end| start.get(..end)) else {
            return Err((self.refuse)());
        };
        self.at += encoded.len();
        let payload = encoded.get(prefix..).expect("an encoding holds its length prefix");
        Ok((encoded, payload))
    }
}

impl<'row> Iterator for Extrinsics<'row> {
    /// An extrinsic's SCALE encoding and its payload.
    type Item = Result<(&'row [u8], &'row [u8]), StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 {
            if self.at == self.value.len() {
                return None;
            }
            self.at = self.value.len();
            return Some(Err((self.refuse)()));
        }
        let next = self.extrinsic();
        self.left = match next {
            Ok(_) => self.left - 1,
            Err(_) => {
                self.at = self.value.len();
                0
            }
        };
        Some(next)
    }
}

/// The body of block `number` in a body file's region: its one run, whose value is the body's
/// state version tag and the body as the network encodes it, handed to `read` as it is kept.
pub(crate) fn file_body<T, F: FnOnce(&[u8], Refuse) -> Result<T, StoreError>>(
    pages: &mut crate::file::raw::Pages<'_>,
    decoding: &mut crate::file::raw::paged::Decoding,
    number: u32,
    read: F,
) -> Result<T, StoreError> {
    let found =
        pages.written(decoding, &number.to_be_bytes(), number, |stored| tagged(stored, read))?;
    let Some(body) = found else { return Err(StoreError::MalformedBody) };
    Ok(body)
}

/// `stored`, a body row's value after its version tag, handed to `read`.
fn tagged<T, F: FnOnce(&[u8], Refuse) -> Result<T, StoreError>>(
    stored: &[u8],
    read: F,
) -> Result<T, StoreError> {
    let Some(body) = stored.get(1..) else { return Err(malformed_file_body()) };
    read(body, malformed_file_body)
}

pub(crate) fn remove(
    blocks: &mut Table<'_, Key, Row<'static>>,
    bodies: &mut Table<'_, Key, &'static [u8]>,
    key: &Key,
) -> Result<(), StoreError> {
    let _ = bodies.remove(*key)?;
    let _ = blocks.remove(*key)?;
    Ok(())
}

/// Records the block `hash` with `header`, its body and its `justifications`. Later facts advance
/// the row's revision; the body row is written only when first supplied. Each proof added
/// records `appended`, the [`crate::store::APPENDED`] count of the commit adding it: a commit
/// adding a proof to a block finalized before it advances that count first, and a commit
/// finalizing the block records [`FINALIZED`].
pub(crate) fn insert<'proof, Incoming: IntoIterator<Item = (ConsensusEngineId, &'proof [u8])>>(
    table: &mut Table<'_, Key, Row<'static>>,
    bodies: &mut Table<'_, Key, &'static [u8]>,
    hash: &H256,
    header: &Header,
    body: Option<&(StateVersion, &[u8])>,
    justifications: Incoming,
    appended: u64,
) -> Result<(), StoreError> {
    let mut incoming = justifications.into_iter().peekable();
    let key = Key { number: header.number, hash: hash.0 };
    let existing = table.get(key)?;
    let Some(previous) = existing.as_ref().map(AccessGuard::value) else {
        drop(existing);
        let header = header.encode();
        let body =
            body.map(|&(version, body)| write_body(bodies, &key, version, body)).transpose()?;
        let proofs: Vec<_> = incoming.map(|proof| (appended, proof)).collect();
        let proofs = if proofs.is_empty() { None } else { Some(proofs.encode()) };
        let row = Row { header: header.as_slice(), body, proofs: proofs.as_deref(), revision: 0 };
        let _ = table.insert(key, row)?;
        return Ok(());
    };
    let body = body
        .filter(|_| previous.body.is_none())
        .map(|&(version, body)| write_body(bodies, &key, version, body))
        .transpose()?;
    let proofs = if incoming.peek().is_some() {
        let mut held = Vec::new();
        proofs(previous.proofs, |stamp, proof| held.push((stamp, proof)))?;
        let before = held.len();
        for (engine, proof) in incoming {
            if !held.iter().any(|(_, (held, _))| *held == engine) {
                held.push((appended, (engine, proof)));
            }
        }
        if held.len() != before { Some(held.encode()) } else { None }
    } else {
        None
    };
    if body.is_none() && proofs.is_none() {
        return Ok(());
    }
    let revision = next(previous.revision)?;
    let stored = Vec::from(previous.header);
    let body = match body {
        Some(body) => Some(body),
        None => previous.body,
    };
    let proofs = match proofs {
        Some(proofs) => Some(proofs),
        None => previous.proofs.map(Vec::from),
    };
    drop(existing);
    let row = Row { header: stored.as_slice(), body, proofs: proofs.as_deref(), revision };
    let _ = table.insert(key, row)?;
    Ok(())
}

fn next(revision: u32) -> Result<u32, StoreError> {
    let Some(next) = revision.checked_add(1) else { return Err(StoreError::OrdinalOverflow) };
    Ok(next)
}

/// Reads each proof of `bytes`, the SCALE encoding of [`Proofs`], borrowing its payload.
pub(crate) fn proofs<'bytes, F: FnMut(u64, (ConsensusEngineId, &'bytes [u8]))>(
    bytes: Option<&'bytes [u8]>,
    mut read: F,
) -> Result<(), StoreError> {
    let Some(mut bytes) = bytes else { return Ok(()) };
    let count = parity_scale_codec::Compact::<u32>::decode(&mut bytes)?;
    for _ in 0..count.0 {
        let added = u64::decode(&mut bytes)?;
        let engine = ConsensusEngineId::decode(&mut bytes)?;
        let length = parity_scale_codec::Compact::<u32>::decode(&mut bytes)?.0;
        let Ok(length) = usize::try_from(length) else {
            return Err(StoreError::from(parity_scale_codec::Error::from(
                "Not enough data to fill buffer",
            )));
        };
        let Some((payload, rest)) = bytes.split_at_checked(length) else {
            return Err(StoreError::from(parity_scale_codec::Error::from(
                "Not enough data to fill buffer",
            )));
        };
        bytes = rest;
        read(added, (engine, payload));
    }
    if !bytes.is_empty() {
        return Err(StoreError::from(parity_scale_codec::Error::from("trailing SCALE bytes")));
    }
    Ok(())
}

/// The proofs of `bytes` that a read at appended count `appended` holds.
pub(crate) fn justifications(
    bytes: Option<&[u8]>,
    appended: u64,
) -> Result<Option<Justifications>, StoreError> {
    let mut kept: Option<Justifications> = None;
    proofs(bytes, |added, (engine, payload)| {
        if added > appended {
            return;
        }
        let proof = (engine, Vec::from(payload));
        match &mut kept {
            Some(kept) => {
                let _ = kept.append(proof);
            }
            None => kept = Some(Justifications::from(proof)),
        }
    })?;
    Ok(kept)
}

/// The row at `number`, none above `through`, the highest block the caller reads: the finalized
/// head for client reads, the committed head for extents.
pub(crate) fn at(
    table: &redb::ReadOnlyTable<Key, Row<'static>>,
    number: u32,
    through: Option<u32>,
) -> Result<Option<(H256, AccessGuard<'static, Row<'static>>)>, StoreError> {
    let Some(through) = through else { return Ok(None) };
    if number > through {
        return Ok(None);
    }
    Ok(table
        .range(Key { number, hash: [0; HASH_LEN] }..=Key { number, hash: [u8::MAX; HASH_LEN] })?
        .next()
        .transpose()?
        .map(|(key, row)| (H256::from(key.value().hash), row)))
}

/// A commit removes displaced forks in its transaction, leaving one row per committed number.
pub(crate) fn rows(
    read: &ReadTransaction,
    blocks: RangeInclusive<u32>,
    committed: u32,
) -> Result<redb::Range<'static, Key, Row<'static>>, StoreError> {
    rows_in(&read.open_table(BLOCKS)?, blocks, committed)
}

/// The rows of `blocks` through `through`, the highest block the caller reads: the finalized head
/// for client reads, the committed head for extents.
pub(crate) fn rows_in(
    table: &redb::ReadOnlyTable<Key, Row<'static>>,
    blocks: RangeInclusive<u32>,
    through: u32,
) -> Result<redb::Range<'static, Key, Row<'static>>, StoreError> {
    let start = Key { number: *blocks.start(), hash: [0; HASH_LEN] };
    let end = (*blocks.end()).min(through);
    let end = if *blocks.start() > end {
        Bound::Excluded(start)
    } else {
        Bound::Included(Key { number: end, hash: [u8::MAX; HASH_LEN] })
    };
    Ok(table.range((Bound::Included(start), end))?)
}

#[cfg(test)]
pub(crate) mod tests;
