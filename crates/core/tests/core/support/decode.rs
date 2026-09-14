use arrow::array::ArrayRef;
use arrow::datatypes::FieldRef;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::schema::Schema;
use std::sync::Arc;

/// One root's rows, decoded by the root's program.
pub struct Decoded {
    field: FieldRef,
    value: ArrayRef,
}

impl Decoded {
    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    pub fn value(&self) -> &ArrayRef {
        &self.value
    }
}

/// `program`'s rows of `inputs`, each consumed whole.
pub fn rows(program: &Program, inputs: &[&[u8]]) -> Result<Decoded, DecodeError> {
    let mut charge = Charge::default();
    let mut decoder = program.decoder(0, 0, &mut charge)?;
    for input in inputs {
        let (next, rest) = decoder.append(input, &mut charge)?;
        assert_eq!(rest, [0u8; 0]);
        decoder = next;
    }
    let column = decoder.finish(&mut charge)?;
    Ok(Decoded { field: Arc::clone(column.field()), value: Arc::clone(column.value()) })
}

/// The first value of `input` at `schema`'s `root`; `input` keeps the bytes after it.
pub fn column(schema: &Schema, root: usize, input: &mut &[u8]) -> Result<Decoded, DecodeError> {
    let program = Program::new(schema, root)?;
    let mut charge = Charge::default();
    let (decoder, rest) = program.decoder(0, 0, &mut charge)?.append(input, &mut charge)?;
    let column = decoder.finish(&mut charge)?;
    *input = rest;
    Ok(Decoded { field: Arc::clone(column.field()), value: Arc::clone(column.value()) })
}

pub fn assert_bytes(left: &ArrayRef, right: &ArrayRef) {
    fn data(left: &arrow::array::ArrayData, right: &arrow::array::ArrayData) {
        assert_eq!(left.data_type(), right.data_type());
        assert_eq!((left.len(), left.offset()), (right.len(), right.offset()));
        assert_eq!(left.buffers(), right.buffers());
        assert_eq!(
            left.nulls().map(|nulls| (nulls.offset(), nulls.inner().values())),
            right.nulls().map(|nulls| (nulls.offset(), nulls.inner().values())),
        );
        assert_eq!(left.child_data().len(), right.child_data().len());
        for (left, right) in left.child_data().iter().zip(right.child_data()) {
            data(left, right);
        }
    }
    data(&left.to_data(), &right.to_data());
}

/// A whole program for every root of `schema`, as a storage entry holds them.
pub fn programs(schema: &Schema) -> Vec<Program> {
    (0..schema.columns().len()).map(|column| Program::new(schema, column).unwrap()).collect()
}

/// A fresh account for a decoder with an explicit byte limit.
pub fn limited(limit: usize) -> Charge {
    Arc::new(Budget::new(limit).unwrap()).charge(0).unwrap()
}

/// Absolute reservations observed in order, including rollback and release.
pub fn reservations(limit: usize) -> (Charge, Arc<std::sync::Mutex<Vec<usize>>>) {
    let sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&sizes);
    let account = Budget::with_reservation(limit, move |size| {
        observed.lock().unwrap().push(size);
        Ok(())
    })
    .unwrap();
    (Arc::new(account).charge(0).unwrap(), sizes)
}
