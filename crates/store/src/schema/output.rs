use crate::StoreError;
use arrow::array::{
    Array as _, ArrayData, ArrayRef, AsArray as _, FixedSizeListArray, ListArray, RecordBatch,
    RecordBatchOptions, StructArray, make_array,
};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::DataType;
use foldhash::fast::FixedState;
use parking_lot::Mutex;
use shukuzo_core::decode::Depth;
use shukuzo_core::memory::Charge;
use std::collections::HashSet;
use std::sync::Arc;

/// Returns a batch whose Arrow buffers keep the reservation for its output. A slice, projected
/// child or individual buffer can outlive the producer and every other column.
pub fn owned<T: Send + Sync + 'static>(
    batch: RecordBatch,
    reservation: T,
) -> Result<RecordBatch, StoreError> {
    let (schema, mut columns, rows) = batch.into_parts();
    let owner = Arc::new(reservation);
    for column in &mut columns {
        *column =
            make_array(own_data(column.to_data(), &mut |buffer| Ok(owned_buffer(buffer, &owner)))?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(schema, columns, &options)?)
}

/// Retains the bounded decoder's finished result through every shared column or buffer.
pub fn array(value: &ArrayRef, mut charge: Charge) -> Result<ArrayRef, StoreError> {
    charge.resize(value.get_array_memory_size())?;
    let owner = Arc::new(charge);
    Ok(make_array(own_data(value.to_data(), &mut |buffer| Ok(owned_buffer(buffer, &owner)))?))
}

/// Attaches the allocation used by a bounded decoder to its finished batch.
pub(crate) fn export(batch: RecordBatch, mut charge: Charge) -> Result<RecordBatch, StoreError> {
    if charge.budget().is_none() {
        return Ok(batch);
    }
    charge.resize(batch.get_array_memory_size())?;
    owned(batch, charge)
}

/// Gives a decoded body batch's buffers the admission that was used to build them.
pub fn publish(batch: RecordBatch, mut admit: Charge) -> Result<RecordBatch, StoreError> {
    let (schema, mut columns, rows) = batch.into_parts();
    let mut layout = admit.split(0);
    let base = size_of::<RecordBatch>() + columns.capacity() * size_of::<ArrayRef>();
    layout.grow(base + size_of::<Mutex<Charge>>() + 2 * size_of::<usize>())?;
    let mut output = Publication {
        owner: Arc::new(Mutex::new(Charge::default())),
        seen: HashSet::with_hasher(FixedState::default()),
        payload: 0,
        retained: layout.bytes(),
        workspace: 0,
        scratch: 0,
        allocation: layout,
    };
    for column in &mut columns {
        *column = output.array(column, Depth::ROOT)?;
    }
    let Publication { owner, seen, payload, retained, workspace: _, scratch: _, mut allocation } =
        output;
    drop(seen);
    let spare = admit.bytes().checked_sub(payload).ok_or(StoreError::MissingAdmission)?;
    admit.shrink(spare);
    allocation.resize(retained)?;
    allocation.absorb(admit);
    // The batch is still local, so all aliases begin retaining this allocation together.
    *owner.lock() = allocation;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(schema, columns, &options)?)
}

struct Publication {
    owner: Arc<Mutex<Charge>>,
    seen: HashSet<usize, FixedState>,
    payload: usize,
    retained: usize,
    workspace: usize,
    scratch: usize,
    allocation: Charge,
}

impl Publication {
    fn reserve(&mut self, retained: usize, workspace: usize) -> Result<(), StoreError> {
        self.retained = self.retained.checked_add(retained).ok_or(StoreError::SizeOverflow)?;
        let needed = self
            .retained
            .checked_add(self.workspace)
            .and_then(|bytes| bytes.checked_add(self.scratch))
            .and_then(|bytes| bytes.checked_add(workspace))
            .ok_or(StoreError::SizeOverflow)?;
        if needed > self.allocation.bytes() {
            // Small descriptors share a grant. If the pool is tight, ask for just the bytes used.
            let spare = needed.saturating_add(16 * 1024);
            if self.allocation.resize(spare).is_err() {
                self.allocation.resize(needed)?;
            }
        }
        Ok(())
    }

    fn buffer(&mut self, buffer: Buffer) -> Result<Buffer, StoreError> {
        let capacity = buffer.capacity();
        if capacity == 0 {
            return Ok(buffer);
        }
        let address = buffer.data_ptr().addr().get();
        if self.seen.len() == self.seen.capacity() && !self.seen.contains(&address) {
            // While the map grows both its old and its new table are live.
            let new = (self.seen.len() + 1)
                .checked_mul(8 * (size_of::<usize>() + 1))
                .and_then(|bytes| bytes.checked_add(64))
                .ok_or(StoreError::SizeOverflow)?;
            self.reserve(0, new)?;
            let Ok(()) = self.seen.try_reserve(1) else { return Err(StoreError::OutOfMemory) };
            self.workspace = new / 2;
        }
        if self.seen.insert(address) {
            self.payload = self.payload.checked_add(capacity).ok_or(StoreError::SizeOverflow)?;
        }
        // The bytes owner, its Arc-backed Arrow header and their reference counts.
        self.reserve(size_of::<Bytes<Mutex<Charge>>>() + 12 * size_of::<usize>(), 0)?;
        Ok(owned_buffer(buffer, &self.owner))
    }

    fn validity(&mut self, nulls: Option<&NullBuffer>) -> Result<Option<NullBuffer>, StoreError> {
        nulls.map(|nulls| owned_nulls(nulls.clone(), &mut |buffer| self.buffer(buffer))).transpose()
    }

    fn array(&mut self, value: &ArrayRef, depth: Depth) -> Result<ArrayRef, StoreError> {
        let below = depth.descend().expect("a schema's column nests within the walk budget");
        let count = value.len();
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "the body codec uses struct, list, fixed list and leaf arrays"
        )]
        match value.data_type() {
            DataType::Struct(fields) => {
                self.reserve(
                    size_of::<StructArray>()
                        + size_of::<ArrayRef>() * fields.len()
                        + 2 * size_of::<usize>(),
                    0,
                )?;
                let source = value.as_struct();
                let mut values = Vec::with_capacity(fields.len());
                for member in source.columns() {
                    values.push(self.array(member, below)?);
                }
                let validity = self.validity(source.nulls())?;
                Ok(Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    values,
                    validity,
                    count,
                )?))
            }
            DataType::List(item) => {
                self.reserve(size_of::<ListArray>() + 2 * size_of::<usize>(), 0)?;
                let source = value.as_list::<i32>();
                let values = self.array(source.values(), below)?;
                let offsets = self.buffer(source.offsets().inner().inner().clone())?;
                let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
                let validity = self.validity(source.nulls())?;
                Ok(Arc::new(ListArray::try_new(Arc::clone(item), offsets, values, validity)?))
            }
            DataType::FixedSizeList(item, width) => {
                self.reserve(size_of::<FixedSizeListArray>() + 2 * size_of::<usize>(), 0)?;
                let source = value.as_fixed_size_list();
                let values = self.array(source.values(), below)?;
                let validity = self.validity(source.nulls())?;
                Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                    Arc::clone(item),
                    *width,
                    values,
                    validity,
                    count,
                )?))
            }
            _ => self.leaf(value),
        }
    }

    fn leaf(&mut self, value: &ArrayRef) -> Result<ArrayRef, StoreError> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only Arrow view layouts have separate external buffers"
        )]
        let external = match value.data_type() {
            DataType::Utf8View => value.as_string_view().data_buffers().len(),
            DataType::BinaryView => value.as_binary_view().data_buffers().len(),
            _ => 0,
        };
        let width = value.get_array_memory_size() - value.get_buffer_memory_size();
        let views = external.checked_mul(size_of::<Buffer>()).ok_or(StoreError::SizeOverflow)?;
        self.scratch =
            self.scratch.max(2 * size_of::<ArrayData>() + views + 3 * size_of::<Buffer>());
        self.reserve(width + views + 2 * size_of::<usize>(), 0)?;
        Ok(make_array(own_data(value.to_data(), &mut |buffer| self.buffer(buffer))?))
    }
}

struct Bytes<T> {
    data: Buffer,
    _reservation: Arc<T>,
}

// claim(banned-trait-impl): `bytes::Bytes::from_owner` requires the owner to implement `AsRef<[u8]>`.
impl<T> AsRef<[u8]> for Bytes<T> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_slice()
    }
}

fn owned_buffer<T: Send + Sync + 'static>(buffer: Buffer, owner: &Arc<T>) -> Buffer {
    if buffer.capacity() == 0 {
        return buffer;
    }
    Buffer::from(bytes::Bytes::from_owner(Bytes { data: buffer, _reservation: Arc::clone(owner) }))
}

fn own_data(
    data: ArrayData,
    attach: &mut impl FnMut(Buffer) -> Result<Buffer, StoreError>,
) -> Result<ArrayData, StoreError> {
    let (data_type, len, nulls, offset, mut buffers, children) = data.into_parts();
    for buffer in &mut buffers {
        *buffer = attach(core::mem::take(buffer))?;
    }
    let children: Result<Vec<_>, _> =
        children.into_iter().map(|child| own_data(child, attach)).collect();
    let nulls = nulls.map(|nulls| owned_nulls(nulls, attach)).transpose()?;
    let layout = ArrayData::builder(data_type).len(len).offset(offset);
    Ok(layout.buffers(buffers).child_data(children?).nulls(nulls).build()?)
}

fn owned_nulls(
    nulls: NullBuffer,
    attach: &mut impl FnMut(Buffer) -> Result<Buffer, StoreError>,
) -> Result<NullBuffer, StoreError> {
    let bits = nulls.into_inner();
    let offset = bits.offset();
    let len = bits.len();
    Ok(NullBuffer::new(BooleanBuffer::new(attach(bits.into_inner())?, offset, len)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryViewArray, UInt32Array};
    use arrow::datatypes::Field;
    use shukuzo_core::memory::Budget;

    #[test]
    fn publication_refunds_a_refused_layout_and_retains_escaped_payload() {
        let payload = [8; 64];
        let bytes = BinaryViewArray::from(vec![payload.as_slice()]);
        let address = bytes.data_buffers()[0].as_ptr();
        let bytes: ArrayRef = Arc::new(bytes);
        let index: ArrayRef = Arc::new(UInt32Array::from(vec![4]));
        let nested = StructArray::from(vec![
            (Arc::new(Field::new("payload", DataType::BinaryView, false)), bytes),
            (Arc::new(Field::new("index", DataType::UInt32, false)), index),
        ]);
        let nested: ArrayRef = Arc::new(nested);
        let batch = RecordBatch::try_from_iter([("body", nested)]).unwrap();
        let charge = batch.get_array_memory_size();
        let tight = Arc::new(Budget::new(charge + 512).unwrap());
        let error = publish(batch.clone(), tight.charge(charge).unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::InsufficientMemory));
        assert_eq!(tight.remaining_shared(), tight.limit());

        let room = Arc::new(Budget::new(64 << 10).unwrap());
        let result = publish(batch, room.charge(charge).unwrap()).unwrap();
        let escaped =
            result.column(0).as_struct().column(0).as_binary_view().data_buffers()[0].clone();
        assert_eq!(escaped.as_ptr(), address);
        drop(result);
        assert!(room.limit() - room.remaining_shared() >= payload.len());
        assert_eq!(escaped.as_slice(), payload);
        drop(escaped);
        assert_eq!(room.remaining_shared(), room.limit());
    }
}
