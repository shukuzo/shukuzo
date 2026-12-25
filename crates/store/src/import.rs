//! Importing history, and the memory budgets reads charge.

#[cfg(any(test, feature = "testing"))]
use core::fmt;
#[cfg(any(test, feature = "testing"))]
use core::ops::RangeInclusive;
use std::sync::Arc;

use rustix::event::{self, PollFd, PollFlags, Timespec};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;

#[cfg(any(test, feature = "testing"))]
use crate::pin::Pin;
use crate::{StoreError, file};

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
pub use crate::import::history::point::page::{Columns, Page, Strings};
pub use crate::import::history::point::{Answer, Rows, Unread};
pub use crate::import::history::{History, Requested, indexed_from, keys_after};
pub use crate::import::index::LookupEncoding;
pub use crate::import::index::identity::Occurrence;
pub use crate::import::index::items::Posting;
pub use crate::import::index::prepare::{CandidatePosition, Candidates, Index, LookupDeclarations};

/// A batch's bytes beyond which it ends before reaching `DataFusion`'s row count.
///
/// Values reach megabytes, as `:code` and block bodies do, a decoded row of a wide enum holds
/// every variant's slots, and each batch a query reads is charged to its pool.
pub const BATCH_BYTES: usize = 8 << 20;

/// A file whose complete point or range was checked against authenticated commitments.
#[cfg(any(test, feature = "testing"))]
pub struct Changes {
    pin: Pin<'static>,
    kind: file::Storage,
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

/// Whether the empty body's marker row counts as a row of a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Empty {
    /// The marker row of an empty body counts.
    Include,
    /// The marker row of an empty body does not count.
    Exclude,
}

/// The rows these versions of `entry` give, refusing a key outside the entry.
///
/// A body gives one row per extrinsic, and the empty body's marker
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

#[cfg(any(test, feature = "testing"))]
impl Changes {
    pub(crate) fn open(pin: Pin<'static>) -> Result<Self, StoreError> {
        let file::Kind::Storage(kind) = pin.kind().clone() else {
            return Err(StoreError::InvalidTag);
        };
        pin.validate_file()?;
        Ok(Self { pin, kind })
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
    pub const fn kind(&self) -> &file::Storage {
        &self.kind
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
