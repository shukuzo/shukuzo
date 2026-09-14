use crate::decode::program::Program;
use crate::decode::{Column, DecodeError, admission};
use crate::encode::{self, EncodeError};
use crate::error::ErrorKind;
use crate::memory::Charge;
use crate::schema::Schema;
use arrow::array::{Array, ArrayRef, AsArray as _, FixedSizeBinaryArray};
use arrow::datatypes::{DataType, FieldRef};
use core::{error, fmt};
use frame_decode::storage::StorageHasher;
use std::sync::Arc;

/// Reasons storage keys are not decoded or encoded.
#[derive(Debug)]
pub enum StorageError {
    /// A reversible key part's hash prefix differs from the hash of its bytes.
    HashMismatch {
        /// Position of the key part.
        part: usize,
    },
    /// A key part's values do not decode; the inner error says why.
    InvalidKey(DecodeError),
    /// A key part's values do not encode; the inner error says why.
    InvalidValue(EncodeError),
    /// A hashed key part has no hash at a row, or its column is not the hash column of its
    /// hasher.
    MissingHash,
    /// A key part has no program of its schema root.
    MissingProgram {
        /// Position of the key part.
        part: usize,
    },
    /// A storage key continues after its last part.
    UnexpectedBytes {
        /// Bytes after the last part.
        count: usize,
    },
    /// A storage key ends inside a key part's hash.
    UnexpectedEnd {
        /// Position of the key part.
        part: usize,
        /// Bytes the key has left at the part.
        available: usize,
    },
}

impl StorageError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::HashMismatch { part: _ }
            | Self::MissingHash
            | Self::MissingProgram { part: _ }
            | Self::UnexpectedBytes { count: _ }
            | Self::UnexpectedEnd { part: _, available: _ } => ErrorKind::Source,
            Self::InvalidKey(source) => source.kind(),
            Self::InvalidValue(source) => source.kind(),
        }
    }
}

impl From<DecodeError> for StorageError {
    fn from(source: DecodeError) -> Self {
        Self::InvalidKey(source)
    }
}

impl From<EncodeError> for StorageError {
    fn from(source: EncodeError) -> Self {
        Self::InvalidValue(source)
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HashMismatch { part } => {
                write!(f, "key part {part} does not match its reversible hash prefix")
            }
            Self::InvalidKey(_) => f.write_str("storage key part does not decode"),
            Self::InvalidValue(_) => f.write_str("storage key part does not encode"),
            Self::MissingHash => f.write_str("storage key part has no hash of its hasher"),
            Self::MissingProgram { part } => {
                write!(f, "storage key part {part} does not match its schema root")
            }
            Self::UnexpectedBytes { count } => {
                write!(f, "storage key has {count} unconsumed suffix bytes")
            }
            Self::UnexpectedEnd { part, available } => {
                write!(f, "key part {part} has {available} bytes, fewer than its hash")
            }
        }
    }
}

impl error::Error for StorageError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InvalidKey(source) => Some(source),
            Self::InvalidValue(source) => Some(source),
            Self::HashMismatch { part: _ }
            | Self::MissingHash
            | Self::MissingProgram { part: _ }
            | Self::UnexpectedBytes { count: _ }
            | Self::UnexpectedEnd { part: _, available: _ } => None,
        }
    }
}

/// Typed key columns whose reconstruction matches every complete storage suffix.
/// The schema's first roots and ordered hashers come from one portable `StorageInfo`.
///
#[derive(Debug)]
pub struct KeyBatch<'programs> {
    parts: Vec<Part<'programs>>,
}

#[derive(Debug)]
enum Part<'programs> {
    Value { column: Column<'programs> },
    Hash { field: FieldRef, value: ArrayRef },
}

impl<'programs> KeyBatch<'programs> {
    /// Keep the charge alive while the returned arrays are in use.
    pub fn new(
        keys: &'programs [Program],
        hashers: &[StorageHasher],
        suffixes: &[&[u8]],
        admit: &mut Charge,
    ) -> Result<Self, StorageError> {
        let count = admission::multiply(suffixes.len(), 2)?;
        admission::vector::<&[u8]>(admit, count)?;
        admission::vector::<Part<'_>>(admit, hashers.len())?;
        let mut scratch = Vec::with_capacity(count);
        scratch.resize(suffixes.len(), &[][..]);
        scratch.extend_from_slice(suffixes);
        let Some((starts, cursors)) = scratch.split_at_mut_checked(suffixes.len()) else {
            unreachable!("the scratch holds twice the suffixes")
        };
        let mut parts = Vec::with_capacity(hashers.len());
        for (index, &hasher) in hashers.iter().enumerate() {
            let Some(program) = keys.get(index) else {
                return Err(StorageError::MissingProgram { part: index });
            };
            let width = hasher.len_excluding_key();
            // reason: `starts` is the first half of the scratch and `cursors` the second, so both hold one entry per suffix.
            for (start, cursor) in starts.iter_mut().zip(cursors.iter_mut()) {
                *start = *cursor;
                let Some(rest) = cursor.get(width..) else {
                    return Err(StorageError::UnexpectedEnd {
                        part: index,
                        available: cursor.len(),
                    });
                };
                *cursor = rest;
            }
            parts.push(match reversible(hasher) {
                Some(reversible) => {
                    let bytes = cursors.iter().map(|cursor| cursor.len()).sum();
                    let column = program
                        .decoder(cursors.len(), bytes, admit)?
                        .extend(cursors, admit)?
                        .finish(admit)?;
                    if width != 0 {
                        check_prefixes(reversible, width, index, starts, cursors)?;
                    }
                    Part::Value { column }
                }
                None => hash_part(program, width, starts, admit)?,
            });
        }
        for cursor in cursors {
            if !cursor.is_empty() {
                return Err(StorageError::UnexpectedBytes { count: cursor.len() });
            }
        }
        Ok(Self { parts })
    }

    /// Each key part's field and column: decoded values for reversible hashers, hashes otherwise.
    pub fn columns(&self) -> Columns<'_, 'programs> {
        Columns { parts: self.parts.iter() }
    }
}

/// The key parts of a [`KeyBatch`], in key order.
#[derive(Debug)]
pub struct Columns<'batch, 'programs> {
    parts: core::slice::Iter<'batch, Part<'programs>>,
}

impl<'batch> Iterator for Columns<'batch, '_> {
    type Item = (&'batch FieldRef, &'batch ArrayRef);

    fn next(&mut self) -> Option<Self::Item> {
        self.parts.next().map(|part| match part {
            Part::Value { column } => (column.field(), column.value()),
            Part::Hash { field, value } => (field, value),
        })
    }
}

/// The raw hash bytes of one key part as a fixed-size binary column.
fn hash_part<'programs>(
    program: &Program,
    width: usize,
    starts: &[&[u8]],
    admit: &mut Charge,
) -> Result<Part<'programs>, StorageError> {
    let field = program.field();
    let bytes = admission::multiply(width, starts.len())?;
    let allocation = admission::multiply(bytes, 3)?
        .checked_add(field.size())
        .ok_or(DecodeError::AllocationOverflow)?;
    admission::builder_header(admit)?;
    admission::reserve(admit, allocation)?;
    let bits =
        i32::try_from(width).expect("a storage hash is at most 32 bytes, far below i32::MAX");
    let hashes = match width {
        HASH_128_BYTES => hash_bytes::<HASH_128_BYTES>(starts),
        HASH_256_BYTES => hash_bytes::<HASH_256_BYTES>(starts),
        _ => unreachable!("an opaque storage key has a 128-bit or 256-bit hash"),
    };
    Ok(Part::Hash {
        field: Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(DataType::FixedSizeBinary(bits))
                .with_nullable(false),
        ),
        value: Arc::new(FixedSizeBinaryArray::new(bits, arrow::buffer::Buffer::from(hashes), None)),
    })
}

/// Copies the hash at the start of each input into one buffer at its declared width.
fn hash_bytes<const WIDTH: usize>(starts: &[&[u8]]) -> Vec<u8> {
    let mut hashes = Vec::with_capacity(starts.len());
    for start in starts {
        let hash = start.first_chunk::<WIDTH>().expect("each start holds the hash");
        hashes.push(*hash);
    }
    hashes.into_flattened()
}

/// Checks that each reversible key's hash prefix matches the bytes it hashes.
fn check_prefixes(
    reversible: Prefix,
    width: usize,
    index: usize,
    starts: &[&[u8]],
    cursors: &[&[u8]],
) -> Result<(), StorageError> {
    // reason: `starts` and `cursors` are the two halves of one scratch and have one length.
    for (start, rest) in starts.iter().zip(cursors) {
        let expected = start.get(width..start.len() - rest.len()).map(reversible);
        if expected.as_ref().and_then(|prefix| prefix.get(..width)) != start.get(..width) {
            return Err(StorageError::HashMismatch { part: index });
        }
    }
    Ok(())
}

/// The hash a reversible hasher writes before a key's SCALE bytes.
type Prefix = fn(&[u8]) -> [u8; HASH_128_BYTES];

/// The width of a 128-bit storage hash, in bytes.
const HASH_128_BYTES: usize = 16;

/// The width of a 256-bit storage hash, in bytes.
const HASH_256_BYTES: usize = 32;

/// `hasher`'s [`Prefix`]; `None` where `hasher` keeps only a hash.
fn reversible(hasher: StorageHasher) -> Option<Prefix> {
    match hasher {
        StorageHasher::Identity => Some(|_| [0; HASH_128_BYTES]),
        StorageHasher::Twox64Concat => Some(|key| {
            let mut prefix = [0; HASH_128_BYTES];
            let hash = sp_crypto_hashing::twox_64(key);
            *prefix.first_chunk_mut().expect("the prefix holds the hash") = hash;
            prefix
        }),
        StorageHasher::Blake2_128Concat => Some(sp_crypto_hashing::blake2_128),
        StorageHasher::Blake2_128
        | StorageHasher::Blake2_256
        | StorageHasher::Twox128
        | StorageHasher::Twox256 => None,
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "a key part is bound once per column and read by reference for each row, and a box would allocate at each bind"
)]
enum Encoder<'input> {
    Reversible(encode::Rows<'input>),
    Hash(&'input FixedSizeBinaryArray),
}

/// Bind one declared storage-key part to its immutable Arrow values.
pub fn key<'input>(
    hasher: StorageHasher,
    schema: &'input Schema,
    column: usize,
    value: &'input dyn Array,
) -> Result<Key<'input>, StorageError> {
    let width = hasher.len_excluding_key();
    let encoder = if hasher.ends_with_key() {
        Encoder::Reversible(encode::prefixed(schema, column, value, width)?)
    } else {
        let Some(hashes) = value.as_fixed_size_binary_opt() else {
            return Err(StorageError::MissingHash);
        };
        if column >= schema.columns().len() || usize::try_from(hashes.value_length()) != Ok(width) {
            return Err(StorageError::MissingHash);
        }
        Encoder::Hash(hashes)
    };
    Ok(Key { hasher, encoder })
}

/// One storage-key part bound to its Arrow values, returned by [`key`]: it builds the part of any row.
pub struct Key<'input> {
    /// The hasher the part is declared with.
    hasher: StorageHasher,
    /// Where the part's bytes come from: the encoded value or a column of hashes.
    encoder: Encoder<'input>,
}

impl fmt::Debug for Key<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Key").field("hasher", &self.hasher).finish_non_exhaustive()
    }
}

impl Key<'_> {
    /// The key part of row `row`: the hash prefix followed by the encoded value, or the stored hash.
    ///
    /// # Errors
    ///
    /// [`StorageError`] when the row is missing, its hash is null, or its value does not fit the schema.
    pub fn row(&self, row: usize) -> Result<Vec<u8>, StorageError> {
        match &self.encoder {
            Encoder::Reversible(encode) => {
                let mut key = encode.row(row)?;
                match self.hasher {
                    StorageHasher::Identity => {}
                    StorageHasher::Twox64Concat => {
                        hash_prefix(&mut key, sp_crypto_hashing::twox_64);
                    }
                    StorageHasher::Blake2_128Concat => {
                        hash_prefix(&mut key, sp_crypto_hashing::blake2_128);
                    }
                    StorageHasher::Blake2_128
                    | StorageHasher::Blake2_256
                    | StorageHasher::Twox128
                    | StorageHasher::Twox256 => unreachable!("the hasher keeps the key's bytes"),
                }
                Ok(key)
            }
            Encoder::Hash(hashes) => {
                if row >= hashes.len() || hashes.is_null(row) {
                    return Err(StorageError::MissingHash);
                }
                Ok(Vec::from(hashes.value(row)))
            }
        }
    }
}

/// Writes the hash of a reversible key's SCALE bytes into its reserved prefix.
fn hash_prefix<const WIDTH: usize>(key: &mut [u8], hash: impl FnOnce(&[u8]) -> [u8; WIDTH]) {
    let (prefix, value) = key.split_first_chunk_mut::<WIDTH>().expect("a key has its prefix");
    *prefix = hash(value);
}
