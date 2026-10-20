use crate::StoreError;
use arrow::array::{ArrayData, ArrayRef, RecordBatch, RecordBatchOptions, make_array};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use shukuzo_core::memory::Charge;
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
        *column = make_array(owned_data(column.to_data(), &owner)?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(schema, columns, &options)?)
}

/// Retains the bounded decoder's finished result through every shared column or buffer.
pub fn array(value: &ArrayRef, mut charge: Charge) -> Result<ArrayRef, StoreError> {
    charge.resize(value.get_array_memory_size())?;
    Ok(make_array(owned_data(value.to_data(), &Arc::new(charge))?))
}

/// Attaches the allocation used by a bounded decoder to its finished batch.
pub(crate) fn export(batch: RecordBatch, mut charge: Charge) -> Result<RecordBatch, StoreError> {
    if charge.budget().is_none() {
        return Ok(batch);
    }
    charge.resize(batch.get_array_memory_size())?;
    owned(batch, charge)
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

fn owned_data<T: Send + Sync + 'static>(
    data: ArrayData,
    owner: &Arc<T>,
) -> Result<ArrayData, StoreError> {
    let (data_type, len, nulls, offset, mut buffers, children) = data.into_parts();
    for buffer in &mut buffers {
        *buffer = owned_buffer(core::mem::take(buffer), owner);
    }
    let children: Result<Vec<_>, _> =
        children.into_iter().map(|child| owned_data(child, owner)).collect();
    let nulls = nulls.map(|nulls| owned_nulls(nulls, owner));
    let layout = ArrayData::builder(data_type).len(len).offset(offset);
    Ok(layout.buffers(buffers).child_data(children?).nulls(nulls).build()?)
}

fn owned_nulls<T: Send + Sync + 'static>(nulls: NullBuffer, owner: &Arc<T>) -> NullBuffer {
    let bits = nulls.into_inner();
    let offset = bits.offset();
    let len = bits.len();
    NullBuffer::new(BooleanBuffer::new(owned_buffer(bits.into_inner(), owner), offset, len))
}
