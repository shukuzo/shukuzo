//! Bounds memory use and nesting depth during SCALE decoding.

use core::fmt;

use parity_scale_codec::{Decode, DecodeLimit as _, Input, MemTrackingInput};

use crate::error::ErrorKind;

/// Largest total allocation one decode may request.
pub const MAX_DECODE_BYTES: usize = 1 << 30;

/// Accepted nesting ceiling; first-party traversals count their root as one.
pub const MAX_DEPTH: u16 = 64;

/// Nesting of one recursive type's values beyond its first, as
/// `frame_support::MAX_EXTRINSIC_DEPTH` bounds nested calls; the validated graph bounds acyclic depth.
pub(crate) const MAX_RECURSION: u16 = 256;

/// Reasons a bounded SCALE decode is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScaleError {
    /// The codec refused the bytes, or a bound refused the value they declare.
    Decode(parity_scale_codec::Error),
    /// Bytes follow the one value; their count is attached.
    UnexpectedBytes {
        /// Bytes after the value.
        count: usize,
    },
}

impl ScaleError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::Decode(_) | Self::UnexpectedBytes { count: _ } => ErrorKind::Source,
        }
    }
}

impl From<parity_scale_codec::Error> for ScaleError {
    fn from(source: parity_scale_codec::Error) -> Self {
        Self::Decode(source)
    }
}

impl fmt::Display for ScaleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decode(_) => f.write_str("SCALE value does not decode"),
            Self::UnexpectedBytes { count } => {
                write!(f, "SCALE value is followed by {count} trailing bytes")
            }
        }
    }
}

impl core::error::Error for ScaleError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Decode(source) => Some(source),
            Self::UnexpectedBytes { count: _ } => None,
        }
    }
}

/// Decodes one `T` from the front of `bytes` and advances past it, refusing total allocation
/// beyond [`MAX_DECODE_BYTES`] and nesting beyond [`MAX_DEPTH`].
pub fn decode_prefix<T: Decode>(bytes: &mut &[u8]) -> Result<T, ScaleError> {
    // The codec limit is exclusive.
    Ok(T::decode_with_depth_limit(
        depth(),
        &mut MemTrackingInput::new(bytes, MAX_DECODE_BYTES + 1),
    )?)
}

/// Decodes exactly one `T`, refusing trailing bytes, allocation beyond [`MAX_DECODE_BYTES`]
/// and nesting beyond [`MAX_DEPTH`].
pub fn decode_all<T: Decode>(mut bytes: &[u8]) -> Result<T, ScaleError> {
    let value = decode_prefix(&mut bytes)?;
    complete(value, bytes)
}

/// Decodes a prefix within an exclusive allocation limit and returns the bytes requested by
/// the codec. The caller uses that count when allocating against a shared, stack-local limit.
pub fn decode_prefix_counted<T: Decode>(
    bytes: &mut &[u8],
    limit: usize,
) -> Result<(T, usize), ScaleError> {
    let mut input = MemTrackingInput::new(bytes, limit);
    let value = T::decode_with_depth_limit(depth(), &mut input)?;
    Ok((value, input.used_mem()))
}

/// Decodes one complete value under the same exclusive limit as [`decode_prefix_counted`].
pub fn decode_all_counted<T: Decode>(
    mut bytes: &[u8],
    limit: usize,
) -> Result<(T, usize), ScaleError> {
    let value = decode_prefix_counted(&mut bytes, limit)?;
    complete(value, bytes)
}

/// Decodes one `T` and advances the input, asking `admit` before each codec allocation.
///
/// The first admission error is returned unchanged. Only codec errors, including excessive
/// depth, go through `invalid`. Use a type that reports its allocations to the codec input.
pub fn decode_prefix_with<
    T: Decode,
    E,
    Admit: FnMut(usize) -> Result<(), E>,
    Invalid: Fn(ScaleError) -> E,
    Source: Input,
>(
    input: &mut Source,
    admit: Admit,
    invalid: Invalid,
) -> Result<T, E> {
    admitted(input, depth(), admit, invalid)
}

fn admitted<
    T: Decode,
    E,
    Source: Input,
    Admit: FnMut(usize) -> Result<(), E>,
    Invalid: Fn(ScaleError) -> E,
>(
    input: &mut Source,
    limit: u32,
    mut admit: Admit,
    invalid: Invalid,
) -> Result<T, E> {
    let mut refused = None;
    let mut admitted = Admitted {
        input,
        admit: |requested| {
            if refused.is_none() {
                match admit(requested) {
                    Ok(()) => return Ok(()),
                    Err(error) => refused = Some(error),
                }
            }
            Err(parity_scale_codec::Error::from("SCALE allocation admission refused"))
        },
    };
    let result = T::decode_with_depth_limit(limit, &mut admitted);
    match refused {
        Some(refused) => Err(refused),
        None => result.map_err(|source| invalid(ScaleError::Decode(source))),
    }
}

/// Decodes exactly one `T` with caller-defined allocation admission and error mapping.
/// The mapper also handles trailing bytes.
pub fn decode_all_with<
    T: Decode,
    E,
    Admit: FnMut(usize) -> Result<(), E>,
    Invalid: Fn(ScaleError) -> E,
>(
    bytes: &[u8],
    admit: Admit,
    invalid: Invalid,
) -> Result<T, E> {
    decode_all_with_depth(bytes, depth(), admit, invalid)
}

/// As [`decode_all_with`], with the reference depth of the encoded type.
pub fn decode_all_with_depth<
    T: Decode,
    E,
    Admit: FnMut(usize) -> Result<(), E>,
    Invalid: Fn(ScaleError) -> E,
>(
    mut bytes: &[u8],
    limit: u32,
    admit: Admit,
    invalid: Invalid,
) -> Result<T, E> {
    let mut slice = Slice(&mut bytes);
    let value = admitted(&mut slice, limit, admit, &invalid)?;
    complete(value, bytes).map_err(invalid)
}

pub(crate) struct Slice<'call, 'bytes>(&'call mut &'bytes [u8]);

impl<'call, 'bytes> Slice<'call, 'bytes> {
    pub(crate) const fn new(bytes: &'call mut &'bytes [u8]) -> Self {
        Self(bytes)
    }
}

impl Input for Slice<'_, '_> {
    #[inline]
    fn remaining_len(&mut self) -> Result<Option<usize>, parity_scale_codec::Error> {
        Ok(Some(self.0.len()))
    }

    #[inline]
    fn read(&mut self, into: &mut [u8]) -> Result<(), parity_scale_codec::Error> {
        let Some((head, tail)) = self.0.split_at_checked(into.len()) else {
            return Err(parity_scale_codec::Error::from("Not enough data to fill buffer"));
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "head has into.len() elements: it was cut by split_at_checked above"
        )]
        into.copy_from_slice(head);
        *self.0 = tail;
        Ok(())
    }

    #[inline]
    fn read_byte(&mut self) -> Result<u8, parity_scale_codec::Error> {
        let Some((&first, tail)) = self.0.split_first() else {
            return Err(parity_scale_codec::Error::from("Not enough data to fill buffer"));
        };
        *self.0 = tail;
        Ok(first)
    }
}

fn complete<T>(value: T, bytes: &[u8]) -> Result<T, ScaleError> {
    if bytes.is_empty() {
        Ok(value)
    } else {
        Err(ScaleError::UnexpectedBytes { count: bytes.len() })
    }
}

fn depth() -> u32 {
    u32::from(MAX_DEPTH)
}

struct Admitted<'call, I, A> {
    input: &'call mut I,
    admit: A,
}

impl<I: Input, A: FnMut(usize) -> Result<(), parity_scale_codec::Error>> Input
    for Admitted<'_, I, A>
{
    #[inline]
    fn remaining_len(&mut self) -> Result<Option<usize>, parity_scale_codec::Error> {
        self.input.remaining_len()
    }

    #[inline]
    fn read(&mut self, into: &mut [u8]) -> Result<(), parity_scale_codec::Error> {
        self.input.read(into)
    }

    #[inline]
    fn read_byte(&mut self) -> Result<u8, parity_scale_codec::Error> {
        self.input.read_byte()
    }

    #[inline]
    fn on_before_alloc_mem(&mut self, bytes: usize) -> Result<(), parity_scale_codec::Error> {
        (self.admit)(bytes)
    }
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;

    use parity_scale_codec::{Compact, Encode as _};

    use super::*;
    use crate::memory::{Budget, MemoryError};

    #[test]
    fn decode_all_refuses_trailing_bytes() {
        let error = decode_all::<u16>(&[1, 0, 9, 9]).unwrap_err();
        assert_eq!(error, ScaleError::UnexpectedBytes { count: 2 });
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(crate::error::report(&error), "SCALE value is followed by 2 trailing bytes");
        let mapped = Cell::new(0);
        let error = decode_all_with::<u16, _, _, _>(
            &[1, 0, 9, 9],
            |_| panic!("u16 never requests memory"),
            |error| {
                mapped.set(mapped.get() + 1);
                error
            },
        )
        .unwrap_err();
        assert_eq!(error, ScaleError::UnexpectedBytes { count: 2 });
        assert_eq!(mapped.get(), 1);
    }

    #[test]
    fn decode_prefix_keeps_the_codec_refusal() {
        let mut bytes = &[1_u8][..];
        let Err(ScaleError::Decode(source)) = decode_prefix::<u16>(&mut bytes) else {
            panic!("a short u16 decoded");
        };
        let error = ScaleError::Decode(source.clone());
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(crate::error::report(&error), format!("SCALE value does not decode: {source}"));
    }

    #[derive(Debug)]
    struct Request<const FIRST: usize, const SECOND: usize>;

    impl<const FIRST: usize, const SECOND: usize> Decode for Request<FIRST, SECOND> {
        fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
            input.on_before_alloc_mem(FIRST)?;
            input.on_before_alloc_mem(SECOND)?;
            Ok(Self)
        }
    }

    #[test]
    fn fixed_bound_is_inclusive_and_overflow_is_refused() {
        let _exact = decode_all::<Request<MAX_DECODE_BYTES, 0>>(&[]).unwrap();
        let over = decode_all::<Request<MAX_DECODE_BYTES, 1>>(&[]).unwrap_err();
        let overflow = decode_all::<Request<1, { usize::MAX }>>(&[]).unwrap_err();
        for error in [over, overflow] {
            assert_eq!(
                error,
                ScaleError::Decode("Heap memory limit exceeded while decoding".into())
            );
        }
    }

    const CAPACITY: usize = 8;
    #[test]
    fn counted_decoding_keeps_the_exclusive_limit_and_codec_cause() {
        let value = vec![7_u8; CAPACITY];
        let mut encoded = value.encode();
        encoded.push(0);
        let mut prefix = encoded.as_slice();
        let (decoded, used) = decode_prefix_counted::<Vec<u8>>(&mut prefix, CAPACITY + 1).unwrap();
        assert_eq!(decoded, value);
        assert_eq!(used, CAPACITY);
        assert_eq!(prefix, [0]);
        assert_eq!(
            decode_all_counted::<Vec<u8>>(&encoded, CAPACITY + 1).unwrap_err(),
            ScaleError::UnexpectedBytes { count: 1 }
        );
        let mut input = encoded.as_slice();
        let mut sdk = MemTrackingInput::new(&mut input, CAPACITY);
        let expected = Vec::<u8>::decode(&mut sdk).unwrap_err();
        assert_eq!(
            decode_all_counted::<Vec<u8>>(&encoded, CAPACITY).unwrap_err(),
            ScaleError::Decode(expected)
        );
        assert!(matches!(decode_all_counted::<Request<0, 0>>(&[], 0), Err(ScaleError::Decode(_))));
    }

    #[derive(Debug)]
    struct Nesting;

    impl Decode for Nesting {
        fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
            let depth = input.read_byte()?;
            for _ in 0..depth {
                input.descend_ref()?;
            }
            for _ in 0..depth {
                input.ascend_ref();
            }
            Ok(Self)
        }
    }

    #[test]
    fn depth_limit_is_shared() {
        let limit = u8::try_from(MAX_DEPTH).unwrap();
        let _exact = decode_all::<Nesting>(&[limit]).unwrap();
        let over = decode_all::<Nesting>(&[limit + 1]).unwrap_err();
        let mut bytes = &[limit + 1][..];
        let error = decode_prefix_with::<Nesting, _, _, _, _>(
            &mut bytes,
            |_| panic!("depth requires no allocation"),
            core::convert::identity,
        )
        .unwrap_err();
        assert_eq!(error, over);
        assert_eq!(
            error,
            ScaleError::Decode("Maximum recursion depth reached when decoding".into())
        );
        assert_eq!(bytes, <&[u8]>::default());
    }

    #[test]
    fn prefix_reads_advance_and_share_one_allocation_budget() {
        let input = (vec![1_u8; 3], vec![2_u8; 3], 9_u8).encode();
        let mut budget = Budget::try_new(5).unwrap();
        let mut bytes = input.as_slice();
        let first = decode_prefix_with::<Vec<u8>, _, _, _, _>(
            &mut bytes,
            |bytes| budget.spend(bytes),
            |error| panic!("first value should decode: {error}"),
        )
        .unwrap();
        assert_eq!(first, vec![1; 3]);
        assert_eq!(bytes, &[Compact(3_u8).encode()[0], 2, 2, 2, 9]);
        let error = decode_prefix_with::<Vec<u8>, _, _, _, _>(
            &mut bytes,
            |bytes| budget.spend(bytes),
            |error| panic!("the mapper must not replace the typed refusal: {error}"),
        )
        .unwrap_err();
        assert!(matches!(error, MemoryError::Exhausted));
        assert_eq!(bytes, &[2, 2, 2, 9]);
        assert_eq!(budget.remaining(), 2);
    }

    #[derive(Debug)]
    struct Retries;

    impl Decode for Retries {
        fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
            drop(input.on_before_alloc_mem(4));
            drop(input.on_before_alloc_mem(1));
            Ok(Self)
        }
    }

    #[test]
    fn a_decoder_retry_cannot_replace_the_first_refusal() {
        let error = decode_all_with::<Retries, _, _, _>(
            &[],
            |bytes| {
                assert_eq!(bytes, 4);
                Err(bytes)
            },
            |error| panic!("the first refusal survives the retry: {error}"),
        )
        .unwrap_err();
        assert_eq!(error, 4);
    }
}
