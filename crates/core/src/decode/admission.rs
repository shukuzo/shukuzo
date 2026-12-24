use crate::decode::DecodeError;
use crate::memory::{Charge, MemoryError};

pub(crate) fn reserve(admit: &mut Charge, bytes: usize) -> Result<(), DecodeError> {
    admit.grow(bytes).map_err(|error| match error {
        MemoryError::Exhausted => DecodeError::InsufficientMemory { requested: bytes },
        MemoryError::Overflow
        | MemoryError::Reservation(_)
        | MemoryError::Allocation
        | MemoryError::InvalidLimit
        | MemoryError::CannotWait => DecodeError::Memory(error),
    })
}

pub(crate) fn multiply(count: usize, bytes: usize) -> Result<usize, DecodeError> {
    let Some(product) = count.checked_mul(bytes) else {
        return Err(DecodeError::Memory(MemoryError::Overflow));
    };
    Ok(product)
}

/// A Vec doubles its capacity; three copies cover the old and new allocations together.
pub(crate) fn vector<T>(admit: &mut Charge, count: usize) -> Result<(), DecodeError> {
    reserve(admit, multiply(count, 3 * size_of::<T>())?)
}
