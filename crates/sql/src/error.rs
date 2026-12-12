use core::{error, fmt};

use crate::session::Depth;
use datafusion::common::{self, DataFusionError, Diagnostic};
use shukuzo_core::encode::EncodeError;
use shukuzo_core::schema::SchemaError;
use shukuzo_store::{ErrorKind, StoreError};

#[cfg(test)]
mod tests;

/// Reasons a relation of the crate fails on its own rather than in the store. Each reaches
/// `DataFusion` as an external error, which the Flight server answers by its [`SqlError::kind`].
#[derive(Debug)]
pub(crate) enum SqlError {
    /// Arrow refused to build a batch.
    BuildBatch(arrow::error::ArrowError),
    /// A count of runtime runs does not fit its type.
    CountOverflow,
    /// Call inputs do not encode as SCALE; the inner error says why.
    InvalidArrays(EncodeError),
    /// The block range of a read is empty.
    InvalidRange,
    /// Call inputs do not select a schema; the inner error says why.
    InvalidSchema(SchemaError),
    /// The timestamp at `block` is not an integer Unix millisecond timestamp.
    InvalidTimestamp {
        /// The block whose timestamp is rejected.
        block: u32,
    },
    /// The timestamp's SCALE bytes do not decode.
    MalformedTimestamp {
        /// The block whose timestamp is rejected.
        block: u32,
        /// The SCALE decoder's failure.
        error: parity_scale_codec::Error,
    },
    /// The executing runtime's timestamp declaration could not be read.
    TimestampSource {
        /// The first block whose declaration could not be read.
        block: u32,
        /// The metadata reader's failure.
        error: Box<StoreError>,
    },
    /// The requested history lies past the imported head `head`.
    MissingHistory {
        /// The imported head.
        head: u32,
    },
    /// The allocator refused a request.
    OutOfMemory,
    /// The client refused to pin a block.
    PinBlock(Box<sc_client_api::blockchain::Error>),
    /// The store failed; the inner error says why.
    Read(StoreError),
    /// The query's memory pool refused a reservation.
    Reserve(Box<DataFusionError>),
    /// The allocator refused capacity for the state fold.
    ReserveRows(std::collections::TryReserveError),
    /// A size does not fit its type.
    SizeOverflow,
}

impl SqlError {
    /// The class the Flight server answers this failure with.
    pub(crate) fn kind(&self) -> ErrorKind {
        match self {
            Self::BuildBatch(source) => {
                if matches!(
                    source,
                    arrow::error::ArrowError::MemoryError(_)
                        | arrow::error::ArrowError::OffsetOverflowError(_)
                ) {
                    ErrorKind::Exhausted
                } else {
                    ErrorKind::Source
                }
            }
            Self::CountOverflow
            | Self::OutOfMemory
            | Self::Reserve(_)
            | Self::ReserveRows(_)
            | Self::SizeOverflow => ErrorKind::Exhausted,
            Self::InvalidArrays(source) => core_kind(source.kind()),
            Self::InvalidRange
            | Self::InvalidTimestamp { block: _ }
            | Self::MalformedTimestamp { block: _, error: _ } => ErrorKind::Source,
            Self::TimestampSource { block: _, error } => error.kind(),
            Self::InvalidSchema(source) => core_kind(source.kind()),
            Self::MissingHistory { head: _ } => ErrorKind::Unavailable,
            Self::PinBlock(source) => {
                if matches!(**source, sc_client_api::blockchain::Error::UnknownBlock(_)) {
                    ErrorKind::Unavailable
                } else {
                    ErrorKind::Backend
                }
            }
            Self::Read(source) => source.kind(),
        }
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BuildBatch(_) => f.write_str("arrow refused to build a batch"),
            Self::CountOverflow => f.write_str("run count overflows"),
            Self::InvalidArrays(_) => f.write_str("call inputs do not encode"),
            Self::InvalidRange => f.write_str("availability requires a nonempty block range"),
            Self::InvalidSchema(_) => f.write_str("call inputs do not select a schema"),
            Self::InvalidTimestamp { block } => write!(
                f,
                "timestamp at block {block}: value is not an integer Unix millisecond timestamp representable as Int64"
            ),
            Self::MalformedTimestamp { block, error: _ } => {
                write!(f, "timestamp at block {block} does not decode")
            }
            Self::TimestampSource { block, error: _ } => {
                write!(f, "timestamp declaration at block {block} could not be read")
            }
            Self::MissingHistory { head } => {
                write!(f, "requested history exceeds imported head {head}")
            }
            Self::OutOfMemory | Self::ReserveRows(_) => {
                f.write_str("allocator refused the request")
            }
            Self::PinBlock(_) => f.write_str("client refused to pin the block"),
            Self::Read(source) => fmt::Display::fmt(source, f),
            Self::Reserve(_) => f.write_str("memory pool refused the reservation"),
            Self::SizeOverflow => f.write_str("size overflows"),
        }
    }
}

impl error::Error for SqlError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::BuildBatch(source) => Some(source),
            Self::InvalidArrays(source) => Some(source),
            Self::InvalidSchema(source) => Some(source),
            Self::MalformedTimestamp { block: _, error } => Some(error),
            Self::TimestampSource { block: _, error } => Some(error.as_ref()),
            Self::PinBlock(source) => Some(source.as_ref()),
            Self::Read(source) => Some(source),
            Self::Reserve(source) => Some(source.as_ref()),
            Self::ReserveRows(source) => Some(source),
            Self::CountOverflow
            | Self::InvalidRange
            | Self::InvalidTimestamp { block: _ }
            | Self::MissingHistory { head: _ }
            | Self::OutOfMemory
            | Self::SizeOverflow => None,
        }
    }
}

impl From<arrow::error::ArrowError> for SqlError {
    fn from(source: arrow::error::ArrowError) -> Self {
        Self::BuildBatch(source)
    }
}

impl From<StoreError> for SqlError {
    fn from(source: StoreError) -> Self {
        Self::Read(source)
    }
}

/// The transport class of a core failure.
const fn core_kind(kind: shukuzo_core::error::ErrorKind) -> ErrorKind {
    match kind {
        shukuzo_core::error::ErrorKind::Source => ErrorKind::Source,
        shukuzo_core::error::ErrorKind::Exhausted => ErrorKind::Exhausted,
    }
}

/// The text of a statement's failure for the person who wrote it, on one line.
///
/// Each operation comes first, then the reason that ended it. The engine's class of the failure
/// is the transport's status code and is not repeated as text, and where the engine words a
/// failure for its user, those words are the failure's.
pub fn wording(failure: &DataFusionError) -> String {
    // reason: the engine words some refusals over several lines.
    words(failure, Depth::ROOT)
        .lines()
        .map(str::trim_ascii)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// The words of `failure`, which past `depth` nested failures reads as the engine displays it.
fn words(failure: &DataFusionError, depth: Depth) -> String {
    let Some(below) = depth.descend() else { return format!("{failure}") };
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match failure {
        DataFusionError::Context(operation, cause) => {
            format!("{operation}: {}", words(cause, below))
        }
        DataFusionError::Diagnostic(diagnostic, _) => advice(diagnostic),
        DataFusionError::Shared(cause) => words(cause, below),
        DataFusionError::Collection(failures) => {
            let each: Vec<_> = failures.iter().map(|one| words(one, below)).collect();
            each.join("; ")
        }
        DataFusionError::External(source) => causes(source.as_ref(), below),
        DataFusionError::ArrowError(source, _) => causes(source.as_ref(), below),
        DataFusionError::SQL(source, _) => format!("{source}"),
        DataFusionError::SchemaError(source, _) => schema(source),
        DataFusionError::Internal(reason) => format!("internal error: {reason}"),
        other => other.message().into_owned(),
    }
}

/// What the engine tells the statement's author: the fault, then each note and each help.
fn advice(diagnostic: &Diagnostic) -> String {
    let mut text = diagnostic.message.clone();
    let notes = diagnostic.notes.iter().map(|note| &note.message);
    for more in notes.chain(diagnostic.helps.iter().map(|help| &help.message)) {
        text.push_str("; ");
        text.push_str(more);
    }
    text
}

/// A name that two columns answer to, said as what the author changes.
fn schema(failure: &common::SchemaError) -> String {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match failure {
        common::SchemaError::AmbiguousReference { field } => match &field.relation {
            Some(relation) => format!(
                "the output has the column {relation}.{name} and another column named {name}; give one of them another name with AS",
                name = field.name
            ),
            None => format!(
                "column {name} is in more than one relation; write it with its relation, as in relation.{name}",
                name = field.name
            ),
        },
        other => format!("{other}"),
    }
}

/// An error and its causes, each once: a layer of the engine in its [`words`], any other as it
/// displays itself, which for an upstream layer includes its cause.
fn causes(failure: &(dyn error::Error + 'static), depth: Depth) -> String {
    let layers = core::iter::successors(Some(failure), |&layer| {
        if layer.is::<DataFusionError>() { None } else { layer.source() }
    });
    shukuzo_core::error::joined(layers.map(|layer| said(layer, depth)))
}

/// What one layer adds to the text.
fn said(layer: &(dyn error::Error + 'static), depth: Depth) -> String {
    // reason: Arrow displays an error it only carries under its own class name.
    let carried = matches!(layer.downcast_ref(), Some(arrow::error::ArrowError::ExternalError(_)));
    match layer.downcast_ref::<DataFusionError>() {
        Some(engine) => words(engine, depth),
        None if carried => String::new(),
        None => format!("{layer}"),
    }
}

/// Converts a typed upstream or store error once, naming the operation it ended.
pub(crate) fn external<E>(operation: &'static str) -> impl Fn(E) -> DataFusionError + Copy
where
    Box<dyn error::Error + Send + Sync>: From<E>,
{
    move |failure| converted(failure).context(operation)
}

/// Converts a typed upstream or store error once, for a caller that names its operation.
pub(crate) fn converted<E>(failure: E) -> DataFusionError
where
    Box<dyn error::Error + Send + Sync>: From<E>,
{
    let source = Box::<dyn error::Error + Send + Sync>::from(failure);
    match source.downcast::<StoreError>() {
        Ok(store) => {
            let error = store.reservation();
            if let StoreError::MemoryAdmission(admission) = error {
                match admission.downcast::<DataFusionError>() {
                    Ok(refusal) => *refusal,
                    Err(admission) => DataFusionError::External(admission),
                }
            } else {
                DataFusionError::External(Box::new(error))
            }
        }
        Err(source) => DataFusionError::External(source),
    }
}
