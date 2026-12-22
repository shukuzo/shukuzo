use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::FieldRef;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::{Budget, Charge, MemoryError};

use crate::support::schema::Declared;

/// One root's rows, decoded by the root's program.
#[derive(Debug)]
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
    let mut decoder = program.decoder(0, &mut charge)?;
    for input in inputs {
        let (next, rest) = decoder.append(input, &mut charge)?;
        assert_eq!(rest, [0_u8; 0]);
        decoder = next;
    }
    let column = decoder.finish(&mut charge)?;
    Ok(Decoded { field: Arc::clone(column.field()), value: Arc::clone(column.value()) })
}

/// The first value of `input` at `declared`; `input` keeps the bytes after it.
pub fn column(declared: &Declared, input: &mut &[u8]) -> Result<Decoded, DecodeError> {
    let program = declared.program();
    let mut charge = Charge::default();
    let (decoder, rest) = program.decoder(0, &mut charge)?.append(input, &mut charge)?;
    let column = decoder.finish(&mut charge)?;
    *input = rest;
    Ok(Decoded { field: Arc::clone(column.field()), value: Arc::clone(column.value()) })
}

/// Strips column-location wrappers to inspect the underlying decode error.
pub fn cause(mut error: &DecodeError) -> &DecodeError {
    while let DecodeError::Column { source, field: _, position: _ } = error {
        error = source;
    }
    error
}

/// A fresh account for a decoder with an explicit byte limit.
pub fn limited(limit: usize) -> Charge {
    Arc::new(Budget::try_new(limit).unwrap()).charge(0).unwrap()
}

/// Absolute reservations observed in order, including rollback and release.
pub fn reservations(limit: usize) -> (Charge, Arc<std::sync::Mutex<Vec<usize>>>) {
    let sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&sizes);
    let account = Budget::with_reservation(usize::MAX, move |size| {
        observed.lock().unwrap().push(size);
        if size > limit { Err(MemoryError::Exhausted) } else { Ok(()) }
    })
    .unwrap();
    (Arc::new(account).charge(0).unwrap(), sizes)
}
