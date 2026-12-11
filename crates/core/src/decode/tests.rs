//! The program held to scale-decode's visitor, the decoder it replaced: both decode the same
//! generated values of every portable type and must give the same columns and refusals.

use crate::decode::DecodeError;

mod batch;
mod differential;
mod records;
mod visitor;

/// Reasons the reference visitor refuses a value: the decoder's own refusal, or upstream's.
#[derive(Debug)]
pub(crate) enum ReferenceError {
    /// A refusal the reference shares with the decoder.
    Decode(DecodeError),
    /// A refusal of upstream's visitor.
    Visit(scale_decode::visitor::DecodeError),
}

impl From<DecodeError> for ReferenceError {
    fn from(source: DecodeError) -> Self {
        Self::Decode(source)
    }
}

impl From<scale_decode::visitor::DecodeError> for ReferenceError {
    fn from(source: scale_decode::visitor::DecodeError) -> Self {
        Self::Visit(source)
    }
}

impl ReferenceError {
    /// The decoder's refusal of the same value.
    pub(crate) fn decoded(self) -> DecodeError {
        match self {
            Self::Decode(source) => source,
            Self::Visit(scale_decode::visitor::DecodeError::NotEnoughInput) => {
                DecodeError::UnexpectedEnd
            }
            Self::Visit(scale_decode::visitor::DecodeError::VariantNotFound(index)) => {
                DecodeError::UnknownVariant { index }
            }
            Self::Visit(scale_decode::visitor::DecodeError::InvalidChar(code)) => {
                DecodeError::InvalidChar { code }
            }
            Self::Visit(scale_decode::visitor::DecodeError::InvalidStr(source)) => {
                DecodeError::MalformedText(source)
            }
            Self::Visit(scale_decode::visitor::DecodeError::CodecError(source)) => {
                DecodeError::Decode(source)
            }
            Self::Visit(scale_decode::visitor::DecodeError::TypeResolvingError(text))
                if text == DecodeError::RecursionTooDeep.to_string() =>
            {
                DecodeError::RecursionTooDeep
            }
            Self::Visit(other) => panic!("the decoder has no refusal like {other:?}"),
        }
    }
}

/// Compares the malformed-input refusals emitted by the reference and program walkers.
pub(crate) fn same_refusal(reference: &DecodeError, decoded: &DecodeError) -> bool {
    match (reference, decoded) {
        (DecodeError::UnexpectedEnd, DecodeError::UnexpectedEnd)
        | (DecodeError::RecursionTooDeep, DecodeError::RecursionTooDeep)
        | (DecodeError::ValueTooDeep, DecodeError::ValueTooDeep)
        | (DecodeError::LengthOverflow, DecodeError::LengthOverflow)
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
        (DecodeError::InvalidChar { code: first }, DecodeError::InvalidChar { code: second })
        | (DecodeError::InvalidPadding { ty: first }, DecodeError::InvalidPadding { ty: second }) => {
            first == second
        }
        (
            DecodeError::ColumnTooLong { ty: first, items: first_items },
            DecodeError::ColumnTooLong { ty: second, items: second_items },
        ) => first == second && first_items == second_items,
        _ => false,
    }
}
