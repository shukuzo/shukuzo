use core::{error, fmt};

use arrow::error::ArrowError;
use datafusion::common::{self, DataFusionError, Diagnostic};
use datafusion::sql::sqlparser::parser::ParserError;
use shukuzo_core::schema::SchemaError;
use shukuzo_store::{ErrorKind, StoreError};
use tonic::{Code, Status};

use crate::session;

#[cfg(test)]
mod tests;

pub(crate) mod declared;

/// Reasons a relation of the crate fails on its own rather than in the store. Each reaches
/// `DataFusion` as an external error, which the Flight server answers by its [`SqlError::kind`].
#[derive(Debug)]
pub(crate) enum SqlError {
    /// A scan of `blocks` reaches below the lowest block this node keeps.
    BlockNotKept(Box<str>),
    /// A batch of the answer does not build.
    BuildBatch(ArrowError),
    /// A selected column is unavailable over part of the scan.
    ColumnBound(Box<str>),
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
    /// The store failed; the inner error says why.
    Read(StoreError),
    /// The statement nests expression subqueries past the allowed depth.
    SubqueriesTooDeep,
    /// The requested time lies outside the timed blocks of this session.
    TimeRange {
        /// What the statement wrote.
        written: Box<str>,
        /// The first and last timed blocks, if any.
        span: Option<Box<(u32, String, String)>>,
        /// The session's block.
        head: u32,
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
            Self::BlockNotKept(_) => ErrorKind::Unavailable,
            Self::MalformedTime { written: _ }
            | Self::MalformedVersion { written: _, head: _ }
            | Self::SubqueriesTooDeep
            | Self::TimeRange { written: _, span: _, head: _ }
            | Self::ColumnBound(_)
            | Self::Undeclared { written: _, first: _, last: _, spec: _, outcome: _ }
            | Self::VersionTooLarge { relation: _, block: _, head: _ } => ErrorKind::Request,
            Self::InvalidSchema(source) => core_kind(source.kind()),
            Self::Read(source) => source.kind(),
        }
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BuildBatch(_) => f.write_str("a batch of the answer does not build"),
            Self::InvalidSchema(_) => f.write_str("call inputs do not select a schema"),
            Self::MalformedTime { written } => {
                write!(
                    f,
                    "TIMESTAMP AS OF {written}: not a timestamp, date, or time with its offset."
                )
            }
            Self::BlockNotKept(message) | Self::ColumnBound(message) => f.write_str(message),
            Self::MalformedVersion { written, head } => {
                write!(f, "VERSION AS OF {written}: a block is a number from 0 to {head}.")
            }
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
            Self::Read(source) => source.fmt_fact(f),
            Self::SubqueriesTooDeep => write!(
                f,
                "the statement nests expression subqueries more than {} deep once each WITH name stands for its body; the engine's validation doubles per level.",
                session::MAX_SUBQUERY_DEPTH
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
            Self::Read(source) => Some(source),
            Self::BlockNotKept(_)
            | Self::MalformedTime { written: _ }
            | Self::MalformedVersion { written: _, head: _ }
            | Self::SubqueriesTooDeep
            | Self::TimeRange { written: _, span: _, head: _ }
            | Self::ColumnBound(_)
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
pub(crate) struct Refusal {
    code: Code,
    text: String,
}

impl Refusal {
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
        Self::new(Code::Unimplemented, String::from("the node has no users or passwords."))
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
    fn defect<Reason: fmt::Display>(reason: Reason) -> Self {
        Self::new(
            Code::Internal,
            format!("the node failed on this statement: {reason}. This is a defect of the node."),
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
pub(crate) fn wording(failure: &DataFusionError) -> Refusal {
    let Refusal { code, text } = words(failure);
    // reason: the engine words some refusals over several lines.
    let lines: Vec<_> = text.lines().map(str::trim_ascii).filter(|line| !line.is_empty()).collect();
    Refusal { code, text: lines.join(" ") }
}

enum WordsStep<'error> {
    Eval(&'error DataFusionError),
    Prefix(&'error str),
    Diagnostic { diagnostic: &'error Diagnostic, ambiguous: bool },
    Join(usize),
}

/// The words of `failure`.
fn words(failure: &DataFusionError) -> Refusal {
    let mut stack = vec![WordsStep::Eval(failure)];
    let mut values: Vec<Refusal> = Vec::new();
    // Bound: each pop evaluates one error node or combines already-popped results.
    while let Some(step) = stack.pop() {
        match step {
            WordsStep::Eval(current) => eval_word(current, &mut stack, &mut values),
            WordsStep::Prefix(operation) => {
                let Refusal { code, text } =
                    values.pop().expect("every Context pushes one cause before its Prefix");
                values.push(Refusal { code, text: format!("{operation}: {text}") });
            }
            WordsStep::Diagnostic { diagnostic, ambiguous } => {
                let refusal =
                    values.pop().expect("every Diagnostic pushes one cause before its step");
                if ambiguous {
                    values.push(refusal);
                } else {
                    values.push(Refusal { code: refusal.code, text: advice(diagnostic) });
                }
            }
            WordsStep::Join(count) => {
                let joined = join_refusals(&mut values, count);
                values.push(joined);
            }
        }
    }
    values.pop().expect("root error produces one refusal")
}

fn eval_word<'error>(
    current: &'error DataFusionError,
    stack: &mut Vec<WordsStep<'error>>,
    values: &mut Vec<Refusal>,
) {
    match current {
        DataFusionError::ArrowError(source, _) => values.push(arrow(source)),
        DataFusionError::SQL(source, _) => {
            values.push(Refusal::new(Code::InvalidArgument, parsed(source)));
        }
        DataFusionError::NotImplemented(text) => {
            values.push(Refusal::new(Code::Unimplemented, String::from(text)));
        }
        DataFusionError::Plan(text) | DataFusionError::Configuration(text) => {
            values.push(Refusal::new(Code::InvalidArgument, String::from(text)));
        }
        DataFusionError::SchemaError(source, _) => {
            values.push(Refusal::new(Code::InvalidArgument, schema(source)));
        }
        DataFusionError::Execution(text) => {
            values.push(Refusal::new(Code::Internal, String::from(text)));
        }
        DataFusionError::ResourcesExhausted(text) => {
            values.push(Refusal::new(Code::ResourceExhausted, String::from(text)));
        }
        DataFusionError::External(source) => values.push(causes(source.as_ref())),
        DataFusionError::Context(operation, cause) => {
            stack.push(WordsStep::Prefix(operation));
            stack.push(WordsStep::Eval(cause));
        }
        DataFusionError::Diagnostic(diagnostic, cause) => {
            let ambiguous = matches!(
                cause.as_ref(),
                DataFusionError::SchemaError(source, _)
                    if matches!(source.as_ref(), common::SchemaError::AmbiguousReference { field: _ })
            );
            stack.push(WordsStep::Diagnostic { diagnostic, ambiguous });
            stack.push(WordsStep::Eval(cause));
        }
        DataFusionError::Collection(failures) => push_collection(failures, stack, values),
        DataFusionError::Shared(cause) => stack.push(WordsStep::Eval(cause)),
        DataFusionError::Internal(reason)
        | DataFusionError::Substrait(reason)
        | DataFusionError::Ffi(reason) => values.push(Refusal::defect(reason)),
        DataFusionError::ExecutionJoin(source) => values.push(Refusal::defect(source)),
        DataFusionError::ObjectStore(source) => values.push(Refusal::defect(source)),
        DataFusionError::IoError(source) => values.push(Refusal::defect(source)),
    }
}

fn push_collection<'error>(
    failures: &'error [DataFusionError],
    stack: &mut Vec<WordsStep<'error>>,
    values: &mut Vec<Refusal>,
) {
    if failures.is_empty() {
        values.push(Refusal::defect("the engine reported an empty list of failures"));
        return;
    }
    stack.push(WordsStep::Join(failures.len()));
    for item in failures.iter().rev() {
        stack.push(WordsStep::Eval(item));
    }
}

fn join_refusals(values: &mut Vec<Refusal>, count: usize) -> Refusal {
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        if let Some(part) = values.pop() {
            parts.push(part);
        }
    }
    parts.reverse();
    let mut each = parts.into_iter();
    let Some(Refusal { code, mut text }) = each.next() else {
        return Refusal::defect("the engine reported an empty list of failures");
    };
    for one in each {
        text.push_str("; ");
        text.push_str(&one.text);
    }
    Refusal { code, text }
}

/// The words of an Arrow failure, without the class Arrow prefixes to its reason.
fn arrow(failure: &ArrowError) -> Refusal {
    match failure {
        ArrowError::ExternalError(source) => causes(source.as_ref()),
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
            format!("a column of one batch reached offset {offset}, past what its offsets hold."),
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

/// What the engine tells the statement's author: the fault, then each factual note.
fn advice(diagnostic: &Diagnostic) -> String {
    let mut text = positioned(&diagnostic.message);
    for note in &diagnostic.notes {
        text.push_str("; ");
        text.push_str(&note.message);
    }
    text
}

/// A column the statement names or writes twice.
fn schema(failure: &common::SchemaError) -> String {
    match failure {
        common::SchemaError::AmbiguousReference { field } => match &field.relation {
            Some(relation) => format!(
                "the output has the column {relation}.{name} and another column named {name}",
                name = field.name
            ),
            None => format!("column {name} is in more than one relation", name = field.name),
        },
        common::SchemaError::DuplicateQualifiedField { qualifier, name } => {
            format!("{qualifier}.{name}: the output has two columns of this name.")
        }
        common::SchemaError::DuplicateUnqualifiedField { name } => {
            format!("{name}: the output has two columns of this name.")
        }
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

/// A store refusal formatted for statements, without the operator recovery suffix.
pub(crate) fn store_fact(error: &StoreError) -> String {
    format!("{}", fmt::from_fn(|output| error.fmt_fact(output)))
}

/// A failure below the engine and its causes, each once, classed by its first layer: a layer of
/// the engine or of Arrow in its words, a transport status as it is, any other as it displays
/// itself, which for an upstream layer includes its cause.
fn causes(failure: &(dyn error::Error + 'static)) -> Refusal {
    if let Some(engine) = failure.downcast_ref::<DataFusionError>() {
        return words(engine);
    }
    if let Some(source) = failure.downcast_ref::<ArrowError>() {
        return arrow(source);
    }
    if let Some(status) = failure.downcast_ref::<Status>() {
        return Refusal::new(status.code(), String::from(status.message()));
    }
    let (class, head) = if let Some(own) = failure.downcast_ref::<SqlError>() {
        (code(own.kind()), format!("{own}"))
    } else if let Some(store) = failure.downcast_ref::<StoreError>() {
        (code(store.kind()), store_fact(store))
    } else {
        (Code::Internal, format!("{failure}"))
    };
    let cause = failure.source().map(|cause| causes(cause).text);
    Refusal::new(class, shukuzo_core::error::joined(core::iter::once(head).chain(cause)))
}

/// Restores a statement failure with the operation that issued the request.
pub(crate) fn remote(
    operation: &'static str,
) -> impl Fn(crate::boundary::Failure) -> DataFusionError + Copy {
    move |failure| failure.into_error().context(operation)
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
