//! Decodes extrinsics and presents a block's extrinsics as an Arrow table.

use core::{error, fmt};

use frame_decode::extrinsics::ExtrinsicInfoError;
use parity_scale_codec::{Compact, Decode as _};

use crate::decode::DecodeError;
use crate::error::ErrorKind;
use crate::schema::SchemaError;

mod account;
pub mod table;

/// Reasons extrinsics or their metadata are refused.
#[derive(Debug)]
pub enum ExtrinsicError {
    /// The codec refused an extrinsic's envelope bytes.
    Decode(parity_scale_codec::Error),
    /// A component of an extrinsic does not decode; the inner error says why.
    InvalidComponent(DecodeError),
    /// The metadata gives the components no schema; the inner error says why.
    InvalidSchema(SchemaError),
    /// An extrinsic's compact length differs from the bytes that follow it.
    LengthMismatch {
        /// Length the prefix declares.
        declared: u32,
        /// Bytes that follow the prefix.
        available: usize,
    },
    /// The extrinsic type declares no `Call` parameter.
    MissingCall,
    /// The metadata's extrinsic signature is not read; the boxed error says why.
    ReadSignature(Box<ExtrinsicInfoError<'static>>),
    /// The input ends inside a signed account.
    UnexpectedEnd,
    /// An extension version refers to a declaration the metadata does not hold.
    UnknownExtension {
        /// The extension version.
        version: u8,
        /// The absent declaration's index.
        index: u32,
    },
    /// An extrinsic names an extension version its metadata does not declare.
    UnknownVersion {
        /// The undeclared version.
        version: u8,
    },
    /// A signed address does not name an account under this declaration.
    UnsupportedSignedAddress,
}

impl ExtrinsicError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::Decode(_)
            | Self::LengthMismatch { declared: _, available: _ }
            | Self::MissingCall
            | Self::ReadSignature(_)
            | Self::UnexpectedEnd
            | Self::UnsupportedSignedAddress
            | Self::UnknownExtension { version: _, index: _ }
            | Self::UnknownVersion { version: _ } => ErrorKind::Source,
            Self::InvalidComponent(source) => source.kind(),
            Self::InvalidSchema(source) => source.kind(),
        }
    }
}

impl From<parity_scale_codec::Error> for ExtrinsicError {
    fn from(source: parity_scale_codec::Error) -> Self {
        Self::Decode(source)
    }
}

impl From<DecodeError> for ExtrinsicError {
    fn from(source: DecodeError) -> Self {
        Self::InvalidComponent(source)
    }
}

impl From<SchemaError> for ExtrinsicError {
    fn from(source: SchemaError) -> Self {
        Self::InvalidSchema(source)
    }
}

impl fmt::Display for ExtrinsicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decode(_) => f.write_str("extrinsic envelope does not decode"),
            Self::InvalidComponent(_) => f.write_str("extrinsic component does not decode"),
            Self::InvalidSchema(_) => f.write_str("extrinsic metadata gives no schema"),
            Self::LengthMismatch { declared, available } => {
                write!(f, "extrinsic length {declared} differs from the {available} bytes after it")
            }
            Self::MissingCall => f.write_str("the extrinsic type declares no Call parameter"),
            Self::ReadSignature(_) => f.write_str("extrinsic signature metadata is not read"),
            Self::UnexpectedEnd => f.write_str("input ends inside a signed account"),
            Self::UnsupportedSignedAddress => {
                f.write_str("the signed address does not name an account")
            }
            Self::UnknownExtension { version, index } => {
                write!(f, "extension version {version} refers to absent declaration {index}")
            }
            Self::UnknownVersion { version } => {
                write!(f, "extrinsic requires undeclared extension version {version}")
            }
        }
    }
}

impl error::Error for ExtrinsicError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Decode(source) => Some(source),
            Self::InvalidComponent(source) => Some(source),
            Self::InvalidSchema(source) => Some(source),
            Self::ReadSignature(source) => Some(source.as_ref()),
            Self::LengthMismatch { declared: _, available: _ }
            | Self::MissingCall
            | Self::UnexpectedEnd
            | Self::UnsupportedSignedAddress
            | Self::UnknownExtension { version: _, index: _ }
            | Self::UnknownVersion { version: _ } => None,
        }
    }
}

/// The bytes after an extrinsic's compact length, which must cover them exactly.
fn payload(mut encoded: &[u8]) -> Result<&[u8], ExtrinsicError> {
    let Compact(declared) = Compact::<u32>::decode(&mut encoded)?;
    if usize::try_from(declared) != Ok(encoded.len()) {
        return Err(ExtrinsicError::LengthMismatch { declared, available: encoded.len() });
    }
    Ok(encoded)
}
