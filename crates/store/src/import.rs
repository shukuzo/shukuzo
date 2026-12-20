//! Importing history, and the memory budgets reads charge.

#[cfg(any(test, feature = "testing"))]
use core::fmt;
#[cfg(any(test, feature = "testing"))]
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{BinaryBuilder, BooleanBuilder, RecordBatch, UInt32Builder};
use rustix::event::{self, PollFd, PollFlags, Timespec};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};

#[cfg(any(test, feature = "testing"))]
use crate::pin::Pin;
use crate::{StoreError, file, schema};

/// A synchronous reader waits for one answer at a time. EOF or another request
/// before the answer has been delivered ends its read.
pub fn waiting<F: std::os::fd::AsFd>(reader: &F) -> bool {
    let mut readers = [PollFd::new(reader, PollFlags::IN)];
    rustix::io::retry_on_intr(|| event::poll(&mut readers, Some(&Timespec::default()))) == Ok(0)
}

/// Check that the reader still wants the next pass.
pub fn check(charge: &Charge) -> Result<(), StoreError> {
    if charge.active() { Ok(()) } else { Err(StoreError::QueryClosed) }
}

/// Bytes of input a serving thread may process before returning its place.
pub const PASS_BYTES: usize = 64 << 10;

#[derive(Default)]
pub(crate) struct Pass(usize);

impl Pass {
    pub(crate) fn row(&mut self, charge: &Charge, bytes: usize) -> Result<(), StoreError> {
        if charge.budget().is_none() {
            return Ok(());
        }
        if bytes > self.0 {
            check(charge)?;
            self.0 = PASS_BYTES;
        }
        self.0 = self.0.saturating_sub(bytes);
        Ok(())
    }
}

/// Check a reader between bounded batches of rows.
pub fn check_batch(charge: &Charge, row: usize) -> Result<(), StoreError> {
    if row.is_multiple_of(file::raw::paged::ROWS) {
        check(charge)?;
    }
    Ok(())
}

pub(crate) fn same(left: Option<&Arc<Budget>>, right: Option<&Arc<Budget>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

pub(crate) fn charge(budget: Option<&Arc<Budget>>, bytes: usize) -> Result<Charge, StoreError> {
    if let Some(budget) = budget {
        return Ok(budget.charge(bytes)?);
    }
    let mut charge = Charge::default();
    charge.grow(bytes)?;
    Ok(charge)
}

pub(crate) mod blocks;
pub mod cursor;
pub use crate::generation::Direction;
pub use crate::import::blocks::{Blocks, HeaderProof, HeaderSteps};
pub(crate) mod history;
pub(crate) mod index;
pub use crate::import::history::point::Rows;
pub use crate::import::history::{History, LookupMetadata, Requested, indexed_from, keys_after};
pub use crate::import::index::LookupEncoding;
pub use crate::import::index::identity::Occurrence;
pub use crate::import::index::prepare::{CandidatePosition, Candidates, Index, LookupDeclarations};

/// A storage row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Row {
    /// The storage key.
    pub key: Vec<u8>,
    /// The block that wrote the row.
    pub block: u32,
    /// The value, flagged when it is the value's hash, or `None` for a deletion.
    pub value: Option<StorageBytes<Vec<u8>>>,
}

/// A batch's bytes beyond which it ends before reaching `DataFusion`'s row count.
///
/// Values reach megabytes, as `:code` and block bodies do, a decoded row of a wide enum holds
/// every variant's slots, and each batch a query reads is charged to its pool.
pub const BATCH_BYTES: usize = 8 << 20;

/// The largest byte offset a signed 32-bit Arrow binary column holds.
const MAX_OFFSET: usize = 2_147_483_647;
const _: () = assert!(
    BATCH_BYTES <= MAX_OFFSET,
    "one batch fits within an Arrow 32-bit binary column offset",
);

/// A file whose complete point or range was checked against authenticated commitments.
#[cfg(any(test, feature = "testing"))]
pub struct Changes {
    pin: Pin<'static>,
}

#[cfg(any(test, feature = "testing"))]
impl fmt::Debug for Changes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Changes")
            .field("kind", self.kind())
            .field("range", &self.range())
            .finish_non_exhaustive()
    }
}

/// The additional allocation allowance for mapping these versions of `entry` while their bytes
/// remain live.
///
/// It includes Arrow buffers, offsets, validity, and complete-key reconstruction; a body maps to
/// one Arrow row per extrinsic.
pub fn batch_bytes(entry: &Entry, rows: &[file::Version<'_>]) -> Result<usize, StoreError> {
    let mut total: usize = 512;
    for row in rows {
        let outputs = match entry {
            Entry::Extrinsics => {
                let left = row.extrinsics()?.left();
                let Ok(left) = usize::try_from(left) else { return Err(StoreError::SizeOverflow) };
                left
            }
            Entry::Main(_) | Entry::Child(_) | Entry::Index(_) => 1,
        };
        let doubled =
            row.key.len().checked_add(value_len(row)).and_then(|bytes| bytes.checked_mul(2));
        let Some(mapped) = outputs.checked_mul(128) else { return Err(StoreError::SizeOverflow) };
        let Some(bytes) = doubled
            .and_then(|bytes| bytes.checked_add(mapped))
            .and_then(|bytes| bytes.checked_add(total))
        else {
            return Err(StoreError::SizeOverflow);
        };
        total = bytes;
    }
    Ok(total)
}

/// Whether the empty body's marker row counts as a row of a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Empty {
    /// The marker row of an empty body counts.
    Include,
    /// The marker row of an empty body does not count.
    Exclude,
}

/// Whether a batch's key column holds each key whole or without its entry prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keys {
    /// The complete key, including the main-storage entry prefix.
    Complete,
    /// The key after the entry prefix.
    Suffix,
}

/// The rows [`batch`] maps these versions of `entry` to, checked as [`batch`] checks them.
///
/// No Arrow columns are built. A body gives one row per extrinsic, and the empty body's marker
/// row only with [`Empty::Include`]; a storage entry gives one row per version.
pub fn count(entry: &Entry, rows: &[file::Version<'_>], empty: Empty) -> Result<usize, StoreError> {
    let prefix = match entry {
        Entry::Main(key) => key.bytes(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
    };
    let mut count: usize = 0;
    for row in rows {
        if !row.key.starts_with(prefix) {
            return Err(StoreError::UnexpectedKey);
        }
        if matches!(entry, Entry::Extrinsics) {
            for extrinsic in row.extrinsics()? {
                let file::Extrinsic { ordinal: index, hashed: _, encoded: _ } = extrinsic?;
                count += usize::from(index.is_some() || empty == Empty::Include);
            }
        } else {
            count += 1;
        }
    }
    Ok(count)
}

/// Maps one admitted delivery of versions into canonical Arrow input columns.
///
/// Complete keys include the main-storage entry prefix; typed storage decoding consumes suffixes
/// instead. A body's empty marker row is mapped only with [`Empty::Include`].
pub fn batch(
    entry: &Entry,
    rows: &[file::Version<'_>],
    keys: Keys,
    empty: Empty,
) -> Result<RecordBatch, StoreError> {
    let prefix = match entry {
        Entry::Main(key) => key.bytes(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
    };
    if rows.iter().any(|row| !row.key.starts_with(prefix)) {
        return Err(StoreError::UnexpectedKey);
    }
    if matches!(entry, Entry::Extrinsics) {
        return bodies(rows, empty);
    }
    let (name, start) = match keys {
        Keys::Complete => ("key", 0),
        Keys::Suffix => ("suffix", prefix.len()),
    };
    let encoded = rows
        .iter()
        .map(|row| (row, row.key.get(start..).expect("every key starts with its entry prefix")));
    let key_bytes = binary_length(encoded.clone().map(|(_, key)| key.len()))?;
    let value_bytes = binary_length(rows.iter().map(value_len))?;
    let mut key_column = BinaryBuilder::with_capacity(rows.len(), key_bytes);
    let mut blocks = UInt32Builder::with_capacity(rows.len());
    let mut hashed = BooleanBuilder::with_capacity(rows.len());
    let mut values = BinaryBuilder::with_capacity(rows.len(), value_bytes);
    for (row, key) in encoded {
        blocks.append_value(row.block);
        key_column.append_value(key);
        match row.value {
            Some(StorageBytes { hashed: hash, bytes: value }) => {
                hashed.append_value(hash);
                values.append_value(value);
            }
            None => {
                hashed.append_null();
                values.append_null();
            }
        }
    }
    Ok(RecordBatch::try_new(
        schema::raw(name, "value"),
        vec![
            Arc::new(key_column.finish()),
            Arc::new(blocks.finish()),
            Arc::new(hashed.finish()),
            Arc::new(values.finish()),
        ],
    )?)
}

/// Maps bodies to Arrow columns, one row per extrinsic.
fn bodies(rows: &[file::Version<'_>], empty: Empty) -> Result<RecordBatch, StoreError> {
    let (mut outputs, mut value_bytes) = (0_usize, 0_usize);
    for row in rows {
        let left = row.extrinsics()?.left();
        outputs = usize::try_from(left)
            .ok()
            .and_then(|left| outputs.checked_add(left))
            .ok_or(StoreError::CountOverflow)?;
        value_bytes = value_bytes
            .checked_add(value_len(row))
            .filter(|total| *total <= MAX_OFFSET)
            .ok_or(StoreError::ColumnTooLarge)?;
    }
    let mut indexes = UInt32Builder::with_capacity(outputs);
    let mut blocks = UInt32Builder::with_capacity(outputs);
    let mut hashed = BooleanBuilder::with_capacity(outputs);
    let mut values = BinaryBuilder::with_capacity(outputs, value_bytes);
    for row in rows {
        for extrinsic in row.extrinsics()? {
            let file::Extrinsic { ordinal: index, hashed: hash, encoded: value } = extrinsic?;
            if index.is_none() && empty == Empty::Exclude {
                continue;
            }
            blocks.append_value(row.block);
            indexes.append_option(index);
            hashed.append_value(hash);
            match index {
                Some(_) => values.append_value(value),
                None => values.append_null(),
            }
        }
    }
    Ok(RecordBatch::try_new(
        schema::bodies(None),
        vec![
            Arc::new(indexes.finish()),
            Arc::new(blocks.finish()),
            Arc::new(hashed.finish()),
            Arc::new(values.finish()),
        ],
    )?)
}

/// The bytes of a version's value, none for a deletion.
fn value_len(row: &file::Version<'_>) -> usize {
    match row.value {
        Some(value) => value.bytes.len(),
        None => 0,
    }
}

fn binary_length<Lengths: Iterator<Item = usize>>(lengths: Lengths) -> Result<usize, StoreError> {
    let mut bytes: usize = 0;
    for length in lengths {
        let Some(total) = bytes.checked_add(length).filter(|total| *total <= MAX_OFFSET) else {
            return Err(StoreError::ColumnTooLarge);
        };
        bytes = total;
    }
    Ok(bytes)
}

#[cfg(any(test, feature = "testing"))]
impl Changes {
    pub(crate) fn open(pin: Pin<'static>) -> Result<Self, StoreError> {
        if !matches!(pin.kind(), file::Kind::Storage(_)) {
            return Err(StoreError::InvalidTag);
        }
        pin.validate_file()?;
        Ok(Self { pin })
    }

    /// Reader metadata ownership admitted before cloning the bound entry or allocating its declaration.
    pub fn read_bytes(&self) -> Result<usize, StoreError> {
        let (region, _) = self.pin.region()?;
        self.pin.region_bytes(&region)
    }

    /// Opens a bounded key-ordered cursor over this captured file.
    pub fn scan_keys(
        &self,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
        allowance: usize,
    ) -> Result<file::raw::paged::rows::KeyRows<'_>, StoreError> {
        self.pin.scan_keys(allowance, blocks, prefix)
    }

    /// Opens a bounded forward block-ordered cursor over this captured file.
    pub fn scan_blocks(
        &self,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
        allowance: usize,
    ) -> Result<file::raw::paged::rows::BlockRows<'_>, StoreError> {
        self.pin.scan_blocks(allowance, blocks, prefix, Direction::Forward)
    }

    /// The file's identity.
    pub fn file(&self) -> file::File {
        self.pin.file()
    }

    /// ```compile_fail,E0308
    /// use shukuzo_store::import::Changes;
    /// use shukuzo_store::file::Chain;
    /// fn chain_file(changes: &Changes) -> &Chain { changes.kind() }
    /// ```
    pub fn kind(&self) -> &file::Storage {
        let file::Kind::Storage(kind) = self.pin.kind() else {
            // reason: the only constructor accepts only storage files.
            unreachable!("Changes::open accepts only storage files");
        };
        kind
    }

    /// The blocks the file holds history for.
    pub fn range(&self) -> RangeInclusive<u32> {
        self.pin.range()
    }
}

/// Refuses work for a caller that has gone.
pub(crate) fn require_active<Active: Fn() -> bool + ?Sized>(
    active: Option<&Active>,
) -> Result<(), StoreError> {
    if active.is_some_and(|active| !active()) { Err(StoreError::QueryClosed) } else { Ok(()) }
}

/// Counts the stored file of `kind` at `from` against pruning; the caller holds the files lock.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn held(
    store: &Arc<crate::Store>,
    kind: &file::Kind,
    from: u32,
) -> Result<Pin<'static>, StoreError> {
    if !matches!(kind, file::Kind::Storage(_)) {
        return Err(StoreError::InvalidTag);
    }
    crate::pin::open_with(store, kind, from, crate::store::FileAccess::Public)
}

#[cfg(test)]
pub(crate) mod tests;
