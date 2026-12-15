//! Writes inline values and offsets straight into the result's view buffer.

use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryViewArray, ByteView, NullBufferBuilder, StringViewArray};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::datatypes::DataType;
use parity_scale_codec::{Compact, Decode as _};

use crate::decode::program::{self, Leaf, Padded};
use crate::decode::{DecodeError, admission};
use crate::memory::{Charge, MemoryError};

/// The view for each arm in declaration order. Long names share one immutable block.
pub(super) struct Tags {
    views: Box<[u128]>,
    names: Buffer,
}

impl Tags {
    pub(super) fn new<'name, Names: ExactSizeIterator<Item = &'name str>>(
        names: Names,
        charge: &mut Charge,
    ) -> Result<Self, DecodeError> {
        admission::vector::<u128>(charge, names.len())?;
        let mut views = Vec::with_capacity(names.len());
        let mut bytes = Vec::new();
        for name in names {
            if name.len() > program::INLINE_NAME_BYTES {
                admission::vector::<u8>(charge, name.len())?;
            }
            views.push(view(&mut bytes, name.as_bytes())?);
        }
        Ok(Self { views: views.into_boxed_slice(), names: Buffer::from_vec(bytes) })
    }

    pub(super) fn bytes(&self) -> usize {
        size_of_val(self.views.as_ref()) + self.names.capacity()
    }
}

pub(super) struct Views {
    rows: Vec<u128>,
    valid: NullBufferBuilder,
    bytes: Vec<u8>,
    blocks: Vec<Buffer>,
}

const MAX_UTF8_CHAR_BYTES: usize = 4;

impl Padded for Views {
    fn written(&self) -> usize {
        self.rows.len()
    }

    fn pad(&mut self, count: usize) {
        self.rows.resize(self.rows.len() + count, 0);
        self.valid.append_n_nulls(count);
    }
}

impl Views {
    pub(crate) fn new(rows: usize) -> Self {
        Self {
            rows: Vec::with_capacity(rows),
            valid: NullBufferBuilder::new(rows),
            bytes: Vec::new(),
            blocks: Vec::new(),
        }
    }

    pub(crate) fn write(
        &mut self,
        leaf: Leaf,
        input: &mut &[u8],
        admit: &mut Charge,
    ) -> Result<(), DecodeError> {
        let mut buffer = [0; MAX_UTF8_CHAR_BYTES];
        let mut account_buffer = [0; crate::ss58::MAX_TEXT];
        let bytes = match leaf {
            Leaf::Char => {
                let code = u32::decode(input)?;
                let value = char::from_u32(code).ok_or(DecodeError::InvalidChar { code })?;
                value.encode_utf8(&mut buffer).as_bytes()
            }
            Leaf::Account(format) => {
                let raw = program::take(input, crate::ss58::ACCOUNT_BYTES)?;
                let account = <&[u8; crate::ss58::ACCOUNT_BYTES]>::try_from(raw)
                    .expect("an account leaf reads 32 bytes");
                format.encode(account, &mut account_buffer).as_bytes()
            }
            Leaf::Bytes(Some(0)) => &[],
            Leaf::Str | Leaf::Bytes(None) => {
                let length = Compact::<u32>::decode(input)?.0;
                let bytes = program::take(input, program::to_usize(length))?;
                if matches!(leaf, Leaf::Str) {
                    let _ = core::str::from_utf8(bytes)?;
                }
                bytes
            }
            Leaf::Bool
            | Leaf::U8
            | Leaf::U16
            | Leaf::U32
            | Leaf::U64
            | Leaf::U128
            | Leaf::I8
            | Leaf::I16
            | Leaf::I32
            | Leaf::I64
            | Leaf::I128
            | Leaf::Wide
            | Leaf::Compact(_)
            | Leaf::Bytes(Some(1..)) => {
                unreachable!("only text and variable bytes write views")
            }
        };
        self.append(bytes, admit)
    }

    pub(super) fn append(&mut self, bytes: &[u8], admit: &mut Charge) -> Result<(), DecodeError> {
        if bytes.len() > program::INLINE_NAME_BYTES {
            program::extent(self.bytes.len(), program::to_u64(bytes.len()))?;
            let needed = self
                .bytes
                .len()
                .checked_add(bytes.len())
                .ok_or(DecodeError::Memory(MemoryError::Overflow))?;
            if needed > self.bytes.capacity() {
                let limit = program::to_usize(i32::MAX.unsigned_abs());
                let next = self.bytes.capacity().saturating_mul(2).min(limit).max(needed);
                let grow = next - self.bytes.capacity();
                let before = admit.bytes();
                admission::vector::<u8>(admit, grow)?;
                if self.bytes.try_reserve_exact(next - self.bytes.len()).is_err() {
                    admit.shrink(admit.bytes() - before);
                    return Err(DecodeError::Memory(MemoryError::Allocation));
                }
            }
        }
        self.rows.push(view(&mut self.bytes, bytes)?);
        self.valid.append_non_null();
        Ok(())
    }

    pub(super) fn block(&mut self, tags: &Tags, admit: &mut Charge) -> Result<u32, DecodeError> {
        if tags.names.is_empty() {
            return Ok(0);
        }
        if let Some(position) = self.blocks.iter().position(|block| block.ptr_eq(&tags.names)) {
            return u32::try_from(position).map_err(|_| DecodeError::LengthOverflow);
        }
        let block = u32::try_from(self.blocks.len()).map_err(|_| DecodeError::LengthOverflow)?;
        admission::reserve(admit, tags.names.capacity())?;
        admit.reserve(&mut self.blocks, 1).map_err(DecodeError::Memory)?;
        self.blocks.push(tags.names.clone());
        Ok(block)
    }

    pub(super) fn tag(&mut self, tags: &Tags, block: u32, position: usize) {
        let value = *tags.views.get(position).expect("one view per declared arm");
        let view = ByteView::from(value);
        let value = if block != 0 && program::to_usize(view.length) > program::INLINE_NAME_BYTES {
            view.with_buffer_index(block).as_u128()
        } else {
            value
        };
        self.rows.push(value);
        self.valid.append_non_null();
    }

    pub(super) fn finish(mut self, data: &DataType) -> ArrayRef {
        if !self.bytes.is_empty() {
            self.blocks.push(Buffer::from_vec(self.bytes));
        }
        let rows = ScalarBuffer::from(self.rows);
        let valid = self.valid.finish();
        if *data == DataType::BinaryView {
            Arc::new(BinaryViewArray::new(rows, self.blocks, valid))
        } else {
            Arc::new(StringViewArray::new(rows, self.blocks, valid))
        }
    }
}

fn view(bytes: &mut Vec<u8>, value: &[u8]) -> Result<u128, DecodeError> {
    let offset = u32::try_from(bytes.len()).map_err(|_| DecodeError::LengthOverflow)?;
    if value.len() > program::INLINE_NAME_BYTES {
        program::extent(bytes.len(), program::to_u64(value.len()))?;
        bytes.extend_from_slice(value);
    }
    Ok(arrow::array::make_view(value, 0, offset))
}
