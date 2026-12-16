//! Program decoder consistency checks across batching, projection, and skipping.

use crate::decode::DecodeError;

mod batch;
mod differential;

fn cause(mut error: &DecodeError) -> &DecodeError {
    while let DecodeError::Column { source, field: _, position: _ } = error {
        error = source;
    }
    error
}

/// Compares the malformed-input refusals emitted by two decoders.
pub(crate) fn same_refusal(reference: &DecodeError, decoded: &DecodeError) -> bool {
    match (cause(reference), cause(decoded)) {
        (DecodeError::UnexpectedEnd, DecodeError::UnexpectedEnd)
        | (DecodeError::RecursionTooDeep, DecodeError::RecursionTooDeep)
        | (DecodeError::ValueTooDeep, DecodeError::ValueTooDeep)
        | (DecodeError::LengthOverflow, DecodeError::LengthOverflow)
        | (DecodeError::NonzeroPadding, DecodeError::NonzeroPadding)
        | (
            DecodeError::Memory(crate::memory::MemoryError::Overflow),
            DecodeError::Memory(crate::memory::MemoryError::Overflow),
        ) => true,
        (DecodeError::Decode(first), DecodeError::Decode(second)) => first == second,
        (DecodeError::MalformedText(first), DecodeError::MalformedText(second)) => first == second,
        (
            DecodeError::UnknownVariant { index: first },
            DecodeError::UnknownVariant { index: second },
        ) => first == second,
        (DecodeError::InvalidChar { code: first }, DecodeError::InvalidChar { code: second }) => {
            first == second
        }
        (DecodeError::Extent { items: first }, DecodeError::Extent { items: second }) => {
            first == second
        }
        (
            DecodeError::MissingDeclaration { path: first },
            DecodeError::MissingDeclaration { path: second },
        ) => first == second,
        _ => false,
    }
}
