//! The rows a state read returns, in columns.

use parity_scale_codec::{Decode, Encode};
use shukuzo_core::memory::Charge;

use crate::StoreError;
use crate::availability::Provenance;
use crate::file::Row;

/// The columns a state read asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct Columns {
    /// Whether the page holds each row's whole key.
    pub keys: bool,
    /// Which write each row counts as. The page holds the rows' blocks where they are reported.
    pub blocks: Provenance,
    /// Whether the page holds each row's stored value.
    pub values: bool,
}

/// Byte strings one after another in one buffer.
#[derive(Debug, Clone, Default, PartialEq, Eq, Decode, Encode)]
pub struct Strings {
    ends: Vec<u32>,
    bytes: Vec<u8>,
}

impl Strings {
    /// The string at `index`, or `None` past the last.
    pub fn get(&self, index: usize) -> Option<&[u8]> {
        let end = usize::try_from(*self.ends.get(index)?).expect("a u32 fits in a pointer width");
        let start = index.checked_sub(1).and_then(|before| self.ends.get(before));
        let start = start.copied().unwrap_or(0);
        let start = usize::try_from(start).expect("a u32 fits in a pointer width");
        // reason: each string ends at or after the one before it, within the buffer.
        Some(self.bytes.get(start..end).expect("a string lies inside its buffer"))
    }

    /// How many bytes all of them take.
    pub const fn bytes(&self) -> usize {
        self.bytes.len()
    }

    /// Adds `string` after the others; `charge` holds what they reserve.
    pub fn push(&mut self, string: &[u8], charge: &mut Charge) -> Result<(), StoreError> {
        charge.extend(&mut self.bytes, string)?;
        let end = u32::try_from(self.bytes.len()).map_err(|_error| StoreError::SizeOverflow)?;
        Ok(charge.extend(&mut self.ends, &[end])?)
    }
}

/// One page of an entry's live rows at one block, in key order. A column the read did not ask for
/// is empty.
#[derive(Debug, Clone, Default, PartialEq, Eq, Decode, Encode)]
pub struct Page {
    /// How many rows the page holds.
    pub rows: u32,
    /// The rows' whole keys.
    pub keys: Strings,
    /// The blocks that wrote the rows.
    pub blocks: Vec<u32>,
    /// The rows' stored values.
    pub values: Strings,
    /// The latest block of a snapshot that supplied a row, which keeps no write block for it.
    pub seeded: Option<u32>,
    /// The last key read, which the next page starts after; `None` once every row is read.
    pub after: Option<Vec<u8>>,
}

impl Page {
    /// The bytes the page has reserved.
    pub(crate) fn capacity(&self) -> usize {
        let after = self.after.as_ref().map(Vec::capacity).unwrap_or(0);
        let blocks = self.blocks.capacity() * size_of::<u32>();
        self.keys.capacity() + blocks + self.values.capacity() + after
    }

    /// Adds `row` with every column; a deletion adds nothing.
    pub fn push(&mut self, row: &Row, charge: &mut Charge) -> Result<(), StoreError> {
        let version = row.version()?;
        let Some(value) = version.value else { return Ok(()) };
        self.keys.push(version.key, charge)?;
        charge.extend(&mut self.blocks, &[version.block])?;
        self.values.push(value.bytes, charge)?;
        if row.write_block().is_none() {
            self.seeded = self.seeded.max(Some(version.block));
        }
        self.rows += 1;
        Ok(())
    }
}

/// A page being read.
pub(crate) struct Filling {
    pub columns: Columns,
    pub page: Page,
    /// Holds what the page's columns reserve.
    pub charge: Charge,
}

impl Filling {
    /// Adds the row of `key` written at `block`, or passes a deletion, whose `value` is `None`.
    /// Returns the bytes added.
    pub(crate) fn push(
        &mut self,
        key: &[u8],
        block: u32,
        value: Option<&[u8]>,
    ) -> Result<usize, StoreError> {
        let after = self.page.after.get_or_insert_default();
        after.clear();
        self.charge.extend(after, key)?;
        let Some(value) = value else { return Ok(0) };
        let reported = self.columns.blocks == Provenance::Reported;
        let mut bytes = 0;
        if self.columns.keys {
            bytes += size_of::<u32>() + key.len();
            self.page.keys.push(key, &mut self.charge)?;
        }
        if reported {
            bytes += size_of::<u32>();
            self.charge.extend(&mut self.page.blocks, &[block])?;
        }
        if self.columns.values {
            bytes += size_of::<u32>() + value.len();
        }
        admission.hold(3 * bytes)?;
        if self.columns.keys {
            self.page.keys.push(key)?;
        }
        if reported {
            self.page.blocks.push(block);
        }
        if self.columns.values {
            self.page.values.push(value)?;
        }
        self.page.rows += 1;
        Ok(bytes)
    }
}
