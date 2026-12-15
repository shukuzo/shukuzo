use core::{error, fmt};

use crate::{flight, session};
use arrow::error::ArrowError;
use datafusion::common::{self, DataFusionError, Diagnostic};
use datafusion::sql::sqlparser::parser::ParserError;
use shukuzo_core::schema::SchemaError;
use shukuzo_kernel::limits::Depth;
use shukuzo_store::{ErrorKind, StoreError};
use tonic::{Code, Status};

#[cfg(test)]
mod tests;

pub(crate) mod declared;

/// Reasons a relation of the crate fails on its own rather than in the store. Each reaches
/// `DataFusion` as an external error, which the Flight server answers by its [`SqlError::kind`].
#[derive(Debug)]
pub(crate) enum SqlError {
    /// A scan of `blocks` reaches below the lowest block this node keeps.
    BlockNotKept {
        /// The lowest kept block.
        from: u32,
        /// The session's block.
        head: u32,
    },
    /// A batch of the answer does not build.
    BuildBatch(ArrowError),
    /// A count of runtime runs does not fit its type.
    CountOverflow,
    /// Expanding `WITH` names exceeds the expression and relation limit.
    ExpandedTooLarge,
    /// Call inputs do not select a schema; the inner error says why.
    InvalidSchema(SchemaError),
    /// A `TIMESTAMP AS OF` argument is not a time.
    MalformedTime {
        /// The argument as the statement wrote it.
        written: String,
    },
    /// A `VERSION AS OF` argument is not a block number.
    MalformedVersion {
        /// The argument as the statement wrote it.
        written: String,
        /// The session's block.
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
    /// A size does not fit its type.
    SizeOverflow,
    /// The statement holds more bytes than a statement may.
    StatementTooLong {
        /// The statement's bytes.
        bytes: usize,
    },
    /// The statement nests expression subqueries past the allowed depth.
    SubqueriesTooDeep,
    /// A scan would need a runtime before the first executing code this store holds.
    TimeBound {
        /// The requested projection or predicate.
        written: Box<str>,
        /// The relation's block column.
        column: &'static str,
        /// The first timed block.
        from: u32,
        /// The untimed part of the scan.
        first: u32,
        /// The last untimed block in the scan.
        last: u32,
    },
    /// The requested time lies outside the timed blocks of this session.
    TimeRange {
        /// What the statement wrote.
        written: Box<str>,
        /// The first and last timed blocks, if any.
        span: Option<Box<(u32, String, String)>>,
        /// The session's block.
        head: u32,
    },
    /// The statement holds more tokens than a statement may.
    TooManyTokens {
        /// The statement's tokens, whitespace and comments aside.
        tokens: usize,
    },
    /// The runtime does not supply the one declaration the read needs.
    Undeclared { written: Box<str>, first: u32, last: u32, spec: u32, outcome: Box<str> },
    /// A `VERSION AS OF` block lies past the session's block.
    VersionTooLarge {
        /// The relation as the statement named it.
        relation: String,
        /// The block asked for.
        block: u32,
        /// The session's block.
        head: u32,
    },
}

impl SqlError {
    /// The class the Flight server answers this failure with.
    pub(crate) fn kind(&self) -> ErrorKind {
        match self {
            Self::BuildBatch(source) => {
                if matches!(source, ArrowError::MemoryError(_) | ArrowError::OffsetOverflowError(_))
                {
                    ErrorKind::Exhausted
                } else {
                    ErrorKind::Source
                }
            }
            Self::BlockNotKept { from: _, head: _ } => ErrorKind::Unavailable,
            Self::CountOverflow
            | Self::ExpandedTooLarge
            | Self::OutOfMemory
            | Self::Reserve(_)
            | Self::SizeOverflow
            | Self::StatementTooLong { bytes: _ }
            | Self::SubqueriesTooDeep
            | Self::TooManyTokens { tokens: _ } => ErrorKind::Exhausted,
            Self::MalformedTime { written: _ }
            | Self::MalformedVersion { written: _, head: _ }
            | Self::TimeRange { written: _, span: _, head: _ }
            | Self::TimeBound { written: _, column: _, from: _, first: _, last: _ }
            | Self::Undeclared { written: _, first: _, last: _, spec: _, outcome: _ }
            | Self::VersionTooLarge { relation: _, block: _, head: _ } => ErrorKind::Request,
            Self::InvalidSchema(source) => core_kind(source.kind()),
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
            Self::BlockNotKept { from, head } => write!(
                f,
                "blocks: this node keeps blocks {from} to {head}. Bound number at or after {from}."
            ),
            Self::BuildBatch(_) => f.write_str("a batch of the answer does not build"),
            Self::CountOverflow => f.write_str("run count overflows"),
            Self::ExpandedTooLarge => write!(
                f,
                "the statement comes to more than {} expressions and relations once each WITH name stands for its body.",
                session::MAX_STATEMENT_TOKENS
            ),
            Self::InvalidSchema(_) => f.write_str("call inputs do not select a schema"),
            Self::MalformedTime { written } => write!(
                f,
                "TIMESTAMP AS OF {written}: not a time. Write a date ('2024-03-01') or a time with its offset ('2024-03-01T12:00:00Z')."
            ),
            Self::MalformedVersion { written, head } => {
                write!(f, "VERSION AS OF {written}: a block is a number from 0 to {head}.")
            }
            Self::TimeBound { written, column, from, first, last } => write!(
                f,
                "{written}: this node holds the runtime from block {from}. Blocks {first}..={last} are headers whose time it cannot state. Write WHERE {column} >= {from}, or select the columns without timestamp."
            ),
            Self::TimeRange { written, span, head } => match span.as_deref() {
                Some((from, first, last)) => write!(
                    f,
                    "{written}: this node keeps blocks from {first} (block {from}) to {last} (block {head})."
                ),
                None => write!(
                    f,
                    "{written}: this node holds no timed block through the session block {head}."
                ),
            },
            Self::OutOfMemory => f.write_str("allocator refused the request"),
            Self::PinBlock(_) => f.write_str("client refused to pin the block"),
            Self::Read(source) => fmt::Display::fmt(source, f),
            // reason: the pool words its refusal whole, so the reservation adds nothing to it.
            Self::Reserve(source) => fmt::Display::fmt(&wording(source), f),
            Self::SizeOverflow => f.write_str("size overflows"),
            Self::StatementTooLong { bytes } => write!(
                f,
                "the statement is {bytes} bytes; a statement has at most {}. Pass long values as parameters.",
                session::max_statement_bytes()
            ),
            Self::SubqueriesTooDeep => write!(
                f,
                "the statement nests subqueries more than {} deep once each WITH name stands for its body.",
                session::MAX_SUBQUERY_DEPTH
            ),
            Self::TooManyTokens { tokens } => write!(
                f,
                "the statement has {tokens} tokens; a statement has at most {}.",
                session::MAX_STATEMENT_TOKENS
            ),
            Self::Undeclared { written, first, last, spec, outcome } => {
                write!(
                    f,
                    "{written} over blocks {first} to {last}: the runtime of these blocks (spec {spec}) declares {outcome}"
                )
            }
            Self::VersionTooLarge { relation, block, head } => write!(
                f,
                "{relation} VERSION AS OF {block}: this session reads up to block {head}."
            ),
        }
    }
}

impl error::Error for SqlError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::BuildBatch(source) => Some(source),
            Self::InvalidSchema(source) => Some(source),
            Self::PinBlock(source) => Some(source.as_ref()),
            Self::Read(source) => Some(source),
            Self::Reserve(source) => Some(source.as_ref()),
            Self::BlockNotKept { from: _, head: _ }
            | Self::CountOverflow
            | Self::ExpandedTooLarge
            | Self::MalformedTime { written: _ }
            | Self::MalformedVersion { written: _, head: _ }
            | Self::OutOfMemory
            | Self::SizeOverflow
            | Self::StatementTooLong { bytes: _ }
            | Self::SubqueriesTooDeep
            | Self::TooManyTokens { tokens: _ }
            | Self::TimeRange { written: _, span: _, head: _ }
            | Self::TimeBound { written: _, column: _, from: _, first: _, last: _ }
            | Self::Undeclared { written: _, first: _, last: _, spec: _, outcome: _ }
            | Self::VersionTooLarge { relation: _, block: _, head: _ } => None,
        }
    }
}

impl From<ArrowError> for SqlError {
    fn from(source: ArrowError) -> Self {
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

/// A statement's failure as its author reads it, and the class the transport answers it with.
#[derive(Debug)]
pub struct Refusal {
    code: Code,
    text: String,
}

impl Refusal {
    /// A statement past the slots, each of whose `bytes` pools is at work or being read.
    pub(crate) fn full(bytes: usize) -> Self {
        Self::new(
            Code::ResourceExhausted,
            format!(
                "this statement: {} statements are at work or being read, the most this node holds at once, each with {bytes} bytes. Send it again when one has ended.",
                flight::SLOTS
            ),
        )
    }

    /// A result whose slot went to another statement before its reader fetched it.
    pub(crate) fn unfetched() -> Self {
        Self::new(
            Code::Aborted,
            String::from(
                "this result was planned and not fetched, and its place went to another statement; send the statement again.",
            ),
        )
    }

    /// A result whose slot went to another statement while its reader did not read it.
    pub(crate) fn unread() -> Self {
        Self::new(
            Code::Aborted,
            String::from(
                "this result was being fetched and not read further, and its place went to another statement; send the statement again.",
            ),
        )
    }

    /// A request header `name` the node does not read.
    pub(crate) fn header(name: &str) -> Self {
        Self::new(
            Code::InvalidArgument,
            format!(
                "header {name}: the node reads one header, shukuzo-at (a block number or hash)."
            ),
        )
    }

    /// A client that logs in.
    pub(crate) fn login() -> Self {
        Self::new(
            Code::Unimplemented,
            String::from("the node has no users or passwords; connect without them."),
        )
    }

    /// A Flight SQL command the node does not answer, named by its message type `url`.
    pub(crate) fn unanswered(url: &str) -> Self {
        // reason: a type URL without a dot is its own name.
        let name = url.rsplit_once('.').map(|(_, name)| name).unwrap_or(url);
        Self::new(Code::Unimplemented, format!("the node does not answer {name}."))
    }

    /// A transaction.
    pub(crate) fn transaction() -> Self {
        Self::new(
            Code::Unimplemented,
            String::from("the node's tables are read-only; there are no transactions."),
        )
    }

    const fn new(code: Code, text: String) -> Self {
        Self { code, text }
    }

    /// A failure of the node itself, which no statement avoids.
    fn defect(reason: impl fmt::Display) -> Self {
        Self::new(
            Code::Internal,
            format!(
                "the node failed on this statement: {reason}. This is a defect of the node; report it with the statement."
            ),
        )
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl error::Error for Refusal {}

impl From<Refusal> for Status {
    fn from(refusal: Refusal) -> Self {
        Self::new(refusal.code, refusal.text)
    }
}

/// The transport class of a store or crate failure.
const fn code(kind: ErrorKind) -> Code {
    match kind {
        ErrorKind::Unavailable => Code::NotFound,
        ErrorKind::Request | ErrorKind::Source => Code::InvalidArgument,
        ErrorKind::Exhausted => Code::ResourceExhausted,
        ErrorKind::Backend | ErrorKind::Damaged | ErrorKind::Newer => Code::Internal,
        ErrorKind::Ended => Code::Unavailable,
    }
}

/// A statement's failure for the person who wrote it, on one line.
///
/// Each operation comes first, then the reason that ended it. The class of the failure is the
/// transport's status code and is not repeated as text, and where the engine words a failure for
/// its user, those words are the failure's.
pub fn wording(failure: &DataFusionError) -> Refusal {
    let Refusal { code, text } = words(failure, session::STATEMENT);
    // reason: the engine words some refusals over several lines.
    let lines: Vec<_> = text.lines().map(str::trim_ascii).filter(|line| !line.is_empty()).collect();
    Refusal { code, text: lines.join(" ") }
}

/// The words of `failure`, a failure nested past `depth` being the node's defect.
fn words(failure: &DataFusionError, depth: Depth) -> Refusal {
    let Some(below) = depth.descend() else {
        return Refusal::defect("its failure nests past the depth a walk follows");
    };
    match failure {
        DataFusionError::ArrowError(source, _) => arrow(source, below),
        DataFusionError::SQL(source, _) => Refusal::new(Code::InvalidArgument, parsed(source)),
        DataFusionError::NotImplemented(text) => {
            Refusal::new(Code::Unimplemented, String::from(text))
        }
        DataFusionError::Plan(text) | DataFusionError::Configuration(text) => {
            Refusal::new(Code::InvalidArgument, String::from(text))
        }
        DataFusionError::SchemaError(source, _) => {
            Refusal::new(Code::InvalidArgument, schema(source))
        }
        DataFusionError::Execution(text) => Refusal::new(Code::Internal, String::from(text)),
        DataFusionError::ResourcesExhausted(text) => {
            Refusal::new(Code::ResourceExhausted, String::from(text))
        }
        DataFusionError::External(source) => causes(source.as_ref(), below),
        DataFusionError::Context(operation, cause) => {
            let Refusal { code, text } = words(cause, below);
            Refusal { code, text: format!("{operation}: {text}") }
        }
        DataFusionError::Diagnostic(diagnostic, cause) => {
            Refusal { code: words(cause, below).code, text: advice(diagnostic) }
        }
        DataFusionError::Collection(failures) => {
            let mut each = failures.iter().map(|one| words(one, below));
            let Some(Refusal { code, mut text }) = each.next() else {
                return Refusal::defect("the engine reported an empty list of failures");
            };
            for one in each {
                text.push_str("; ");
                text.push_str(&one.text);
            }
            Refusal { code, text }
        }
        DataFusionError::Shared(cause) => words(cause, below),
        DataFusionError::Internal(reason)
        | DataFusionError::Substrait(reason)
        | DataFusionError::Ffi(reason) => Refusal::defect(reason),
        DataFusionError::ExecutionJoin(source) => Refusal::defect(source),
        DataFusionError::ObjectStore(source) => Refusal::defect(source),
        DataFusionError::IoError(source) => Refusal::defect(source),
    }
}

/// The words of an Arrow failure, without the class Arrow prefixes to its reason.
fn arrow(failure: &ArrowError, depth: Depth) -> Refusal {
    match failure {
        ArrowError::ExternalError(source) => causes(source.as_ref(), depth),
        ArrowError::DivideByZero => {
            Refusal::new(Code::InvalidArgument, String::from("division by zero"))
        }
        ArrowError::ArithmeticOverflow(reason)
        | ArrowError::CastError(reason)
        | ArrowError::ComputeError(reason)
        | ArrowError::InvalidArgumentError(reason)
        | ArrowError::ParseError(reason) => {
            Refusal::new(Code::InvalidArgument, String::from(reason))
        }
        ArrowError::MemoryError(reason) => {
            Refusal::new(Code::ResourceExhausted, String::from(reason))
        }
        ArrowError::OffsetOverflowError(offset) => Refusal::new(
            Code::ResourceExhausted,
            format!(
                "a column of one batch reached offset {offset}, past what its offsets hold. Read fewer blocks or fewer columns."
            ),
        ),
        ArrowError::NotYetImplemented(reason) => {
            Refusal::new(Code::Unimplemented, String::from(reason))
        }
        ArrowError::AvroError(reason)
        | ArrowError::CDataInterface(reason)
        | ArrowError::CsvError(reason)
        | ArrowError::IoError(reason, _)
        | ArrowError::IpcError(reason)
        | ArrowError::JsonError(reason)
        | ArrowError::ParquetError(reason)
        | ArrowError::SchemaError(reason) => Refusal::defect(reason),
        ArrowError::DictionaryKeyOverflowError | ArrowError::RunEndIndexOverflowError => {
            Refusal::defect(failure)
        }
    }
}

/// The parser's words, with the position first where the parser gives one.
fn parsed(failure: &ParserError) -> String {
    match failure {
        ParserError::ParserError(said) | ParserError::TokenizerError(said) => positioned(said),
        ParserError::RecursionLimitExceeded => String::from("recursion limit exceeded"),
    }
}

/// The parser's words with the position they end in, where they have one, written first.
fn positioned(said: &str) -> String {
    match located(said) {
        Some((reason, line, column)) => format!("line {line}, column {column}: {reason}"),
        None => String::from(said),
    }
}

/// The reason, line and column of the parser's words.
fn located(said: &str) -> Option<(&str, &str, &str)> {
    let (reason, at) = said.rsplit_once(" at Line: ")?;
    let (line, column) = at.split_once(", Column: ")?;
    Some((reason, line, column))
}

/// What the engine tells the statement's author: the fault, then each note and each help.
fn advice(diagnostic: &Diagnostic) -> String {
    let mut text = positioned(&diagnostic.message);
    let notes = diagnostic.notes.iter().map(|note| &note.message);
    for more in notes.chain(diagnostic.helps.iter().map(|help| &help.message)) {
        text.push_str("; ");
        text.push_str(more);
    }
    text
}

/// A column the statement names or writes twice, said as what the author changes.
fn schema(failure: &common::SchemaError) -> String {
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
        common::SchemaError::DuplicateQualifiedField { qualifier, name } => format!(
            "{qualifier}.{name}: the output has two columns of this name. Give one of them another name with AS."
        ),
        common::SchemaError::DuplicateUnqualifiedField { name } => format!(
            "{name}: the output has two columns of this name. Give one of them another name with AS."
        ),
        common::SchemaError::FieldNotFound { field, valid_fields } => {
            if valid_fields.is_empty() {
                format!("{field}: no such column.")
            } else {
                let names: Vec<_> = valid_fields.iter().map(common::Column::flat_name).collect();
                format!("{field}: no such column. Its columns are {}.", names.join(", "))
            }
        }
    }
}

/// A failure below the engine and its causes, each once, classed by its first layer: a layer of
/// the engine or of Arrow in its words, a transport status as it is, any other as it displays
/// itself, which for an upstream layer includes its cause.
fn causes(failure: &(dyn error::Error + 'static), depth: Depth) -> Refusal {
    if let Some(engine) = failure.downcast_ref::<DataFusionError>() {
        return words(engine, depth);
    }
    if let Some(source) = failure.downcast_ref::<ArrowError>() {
        return arrow(source, depth);
    }
    if let Some(status) = failure.downcast_ref::<Status>() {
        return Refusal::new(status.code(), String::from(status.message()));
    }
    let Some(below) = depth.descend() else {
        return Refusal::defect("its failure nests past the depth a walk follows");
    };
    let class = if let Some(own) = failure.downcast_ref::<SqlError>() {
        code(own.kind())
    } else if let Some(store) = failure.downcast_ref::<StoreError>() {
        code(store.kind())
    } else {
        Code::Internal
    };
    let cause = failure.source().map(|cause| causes(cause, below).text);
    Refusal::new(
        class,
        shukuzo_core::error::joined(core::iter::once(format!("{failure}")).chain(cause)),
    )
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
    DataFusionError::External(match source.downcast::<StoreError>() {
        Ok(store) => {
            let error = store.reservation();
            // reason: the store carries the pool's refusal, which says itself why.
            if let StoreError::MemoryAdmission(admission) = error {
                admission
            } else {
                Box::new(error)
            }
        }
        Err(source) => source,
    })
}
