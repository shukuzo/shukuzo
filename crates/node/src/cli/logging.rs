//! The process's one event stream.
//!
//! It carries Shukuzo's events and every `tracing` event and `log` record of
//! the SDK, filtered by the `--log` directives and `RUST_LOG` as sc-tracing filters them, and
//! written to standard error by one of three renderers: a terminal, logfmt, or JSON.

use chrono::{DateTime, Local, SecondsFormat, Utc};
use core::fmt::Write as _;
use core::time::Duration;
use core::{error, fmt};
use parking_lot::Mutex;
use serde_json::{Map, Value};
use std::ffi::OsStr;
use std::io::{IsTerminal as _, Write};
use std::time::SystemTime;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_log::{AsLog as _, NormalizeEvent as _};
use tracing_subscriber::filter::ParseError;
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::{EnvFilter, Layer, Registry, reload};

pub mod event;

#[cfg(test)]
pub(crate) mod tests;

/// sc-tracing's default directives (`substrate/client/tracing/src/logging/mod.rs:123-155` at the
/// pinned revision), with information narrowed to Shukuzo's own events, whose lines replace
/// sc-informant's and sc-cli's banner; SDK warnings and errors stay, and `--log` or `RUST_LOG` widen
/// any target as on an SDK node.
const DIRECTIVES: [&str; 13] = [
    "warn",
    "shukuzo=info",
    "ws=off",
    "yamux=off",
    "regalloc=off",
    "cranelift_codegen=off",
    "cranelift_wasm=warn",
    "hyper=warn",
    "trust_dns_proto=off",
    "hickory_proto=off",
    "libp2p_mdns::behaviour::iface=off",
    "rustls::common_state=off",
    "rustls::conn=off",
];

/// The SDK task manager logs every end of an essential task as its failure
/// (`substrate/client/service/src/task_manager/mod.rs:281-284`), and during a stop every essential
/// task ends: the fork-aware transaction pool's blocking `sync_bridge_task` ends only when the pool
/// drops (`transaction-pool/src/fork_aware_txpool/tx_mem_pool.rs:871-875`), whatever the teardown
/// order.
const STOPPING: &str = "sc_service::task_manager=off";

/// The low open-file limit below which sc-cli warns (`sc_cli::RECOMMENDED_OPEN_FILE_DESCRIPTOR_LIMIT`).
const FILE_DESCRIPTORS: u64 = 10_000;

/// A status line is redrawn in place on a terminal; elsewhere it is written at most this often, the
/// heartbeat of a node whose permanent lines have stopped.
const HEARTBEAT: Duration = Duration::from_secs(60);

/// The column where a terminal line's text begins: the time, two spaces, the event word in ten
/// columns, two spaces. Continuation lines indent to it.
const TEXT_COLUMN: usize = 8 + 2 + 10 + 2;

/// The one renderer `--log-format` selects; the terminal and logfmt are chosen by standard error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    /// One JSON object per line.
    Json,
}

/// How lines reach standard error.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Mode {
    /// A person's terminal: local time, the event word, colour where allowed, a pinned status line.
    Terminal {
        colour: bool,
    },
    /// logfmt with a UTC time.
    Logfmt,
    /// logfmt under journald, the time replaced by the sd-daemon priority prefix (`sd-daemon(3)`).
    Journal,
    Json,
}

/// The filter of the installed subscriber, which a stop narrows.
pub type Filter = reload::Handle<EnvFilter, Registry>;

/// Reasons the event stream is not installed or not narrowed.
#[derive(Debug)]
pub enum LoggingError {
    /// The `log` records were not routed to `tracing`: a logger is already installed.
    InstallLogger(log::SetLoggerError),
    /// The subscriber was not installed: another is already the global default.
    InstallSubscriber(tracing::subscriber::SetGlobalDefaultError),
    /// A directive of `--log` or `RUST_LOG` does not parse.
    InvalidDirective {
        /// The directive.
        directive: Box<str>,
        /// Why it does not parse.
        source: ParseError,
    },
    /// The directive of a stop does not parse.
    MalformedDirective(ParseError),
    /// Standard error's device and inode were not read.
    ReadMetadata(std::io::Error),
    /// The installed filter was not replaced.
    Reload(reload::Error),
}

impl fmt::Display for LoggingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InstallLogger(source) => fmt::Display::fmt(source, f),
            Self::InstallSubscriber(source) => fmt::Display::fmt(source, f),
            Self::InvalidDirective { directive, source: _ } => {
                write!(f, "log filter directive {directive}")
            }
            Self::MalformedDirective(source) => fmt::Display::fmt(source, f),
            Self::ReadMetadata(source) => fmt::Display::fmt(source, f),
            Self::Reload(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl error::Error for LoggingError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InstallLogger(source) => Some(source),
            Self::InstallSubscriber(source) => Some(source),
            Self::InvalidDirective { directive: _, source } | Self::MalformedDirective(source) => {
                Some(source)
            }
            Self::ReadMetadata(source) => Some(source),
            Self::Reload(source) => Some(source),
        }
    }
}

/// Installs the panic handler, the logger and the raised open-file limit.
///
/// This is sc-cli's `CliConfiguration::init` (`config.rs:636-688`) with Shukuzo's renderers. sc-tracing's `LoggerBuilder` builds only its
/// own format, so the subscriber is assembled here from its parts: an `EnvFilter` of its directives
/// and `tracing-log`'s `LogTracer` for the SDK's `log` records. The SDK's log reloading, detailed
/// output and profiling options configure that format only, so the node decides them
/// (`cli::options::DECIDED`).
pub fn init(
    log: &[String],
    format: Option<LogFormat>,
    rust_log: Option<&OsStr>,
    no_color: Option<&OsStr>,
    journal_stream: Option<&OsStr>,
) -> Result<Filter, LoggingError> {
    #[expect(
        clippy::disallowed_macros,
        reason = "the version the panic report names is the package version, which only the manifest states"
    )]
    let version = env!("CARGO_PKG_VERSION");
    sp_panic_handler::set("", version);
    let mut filter = EnvFilter::default();
    let directives = DIRECTIVES
        .into_iter()
        .chain(rust_log.and_then(OsStr::to_str).into_iter().flat_map(|value| value.split(',')))
        .chain(log.iter().flat_map(|value| value.split(',')))
        .filter(|directive| !directive.is_empty());
    for directive in directives {
        filter = filter.add_directive(directive.parse().map_err(|source| {
            LoggingError::InvalidDirective { directive: Box::from(directive), source }
        })?);
    }
    // reason: sc-tracing reads an absent hint as information (`logging/mod.rs:80-90`).
    let level = match <EnvFilter as Layer<Registry>>::max_level_hint(&filter) {
        Some(level) => level,
        None => tracing::level_filters::LevelFilter::INFO,
    };
    // reason: the runtime's `max_level` host call reads this level, so it formats no record a production
    // build compiles out.
    tracing_log::LogTracer::builder()
        .with_max_level(level.as_log().min(log::STATIC_MAX_LEVEL))
        .init()
        .map_err(LoggingError::InstallLogger)?;
    #[expect(
        clippy::disallowed_methods,
        reason = "the global subscriber owns standard error for the life of the process; main's handle is borrowed by `run`"
    )]
    let terminal = std::io::stderr().is_terminal();
    let mode = match format {
        Some(LogFormat::Json) => Mode::Json,
        None if terminal => Mode::Terminal { colour: no_color.is_none_or(OsStr::is_empty) },
        None if journal(journal_stream)? => Mode::Journal,
        None => Mode::Logfmt,
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "the logger owns the wall clock that dates each line, as sc-tracing's `FastLocalTime` reads it"
    )]
    let clock = SystemTime::now;
    let (filter, handle) = reload::Layer::new(filter);
    #[expect(
        clippy::disallowed_methods,
        reason = "the global subscriber owns standard error for the life of the process; main's handle is borrowed by `run`"
    )]
    let stderr = Box::new(std::io::stderr());
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(filter).with(Output::new(mode, clock, width, stderr)),
    )
    .map_err(LoggingError::InstallSubscriber)?;
    match fdlimit::raise_fd_limit() {
        Ok(fdlimit::Outcome::LimitRaised { to, from: _ }) if to < FILE_DESCRIPTORS => {
            event::Warning::DescriptorLimit { limit: to, recommended: FILE_DESCRIPTORS }.emit()
        }
        Ok(_) => {}
        Err(error) => {
            event::Warning::DescriptorError { error: &error, recommended: FILE_DESCRIPTORS }.emit()
        }
    }
    Ok(handle)
}

/// Narrows `filter` for a stop, during which the SDK task manager reports every essential task's
/// end as its failure.
pub fn stopping(filter: &Filter) -> Result<(), LoggingError> {
    let directive = STOPPING.parse().map_err(LoggingError::MalformedDirective)?;
    filter
        .modify(|filter| *filter = core::mem::take(filter).add_directive(directive))
        .map_err(LoggingError::Reload)?;
    Ok(())
}

/// The terminal's width in columns.
fn width() -> usize {
    usize::from(console::Term::stderr().size().1)
}

/// Whether standard error is the journal stream systemd names in `JOURNAL_STREAM`, its device and
/// inode (`systemd.exec(5)`), and not a redirection the variable was inherited across.
fn journal(stream: Option<&OsStr>) -> Result<bool, LoggingError> {
    use std::os::fd::AsFd as _;
    use std::os::unix::fs::MetadataExt as _;
    let Some(stream) = stream else { return Ok(false) };
    // The descriptor itself: `/dev/stderr` is absent without `/dev`, and macOS reports the device
    // node rather than the file it names.
    #[expect(
        clippy::disallowed_methods,
        reason = "the journal check reads the descriptor the global subscriber writes to"
    )]
    let descriptor =
        std::io::stderr().as_fd().try_clone_to_owned().map_err(LoggingError::ReadMetadata)?;
    let stderr = std::fs::File::from(descriptor).metadata().map_err(LoggingError::ReadMetadata)?;
    Ok(stream.to_str() == Some(format!("{}:{}", stderr.dev(), stderr.ino()).as_str()))
}

/// One event: its level, target, constant message and typed fields in their written order.
#[derive(Debug)]
pub(crate) struct Record<'event> {
    level: Level,
    target: &'event str,
    message: String,
    fields: Vec<(&'static str, Value)>,
    operator: bool,
    colour: Option<bool>,
    phrase: String,
    status: bool,
    last: bool,
}

/// The callsite names of Shukuzo's own events: one with a permanent line, a status line, or the
/// line after which no status line is drawn.
const OPERATOR: &str = "shukuzo.operator";
const STATUS: &str = "shukuzo.status";
const LAST: &str = "shukuzo.last";

impl<'event> Record<'event> {
    fn new(event: &'event Event<'_>, colour: Option<bool>) -> Self {
        let (level, target) = match event.normalized_metadata() {
            Some(metadata) => (*metadata.level(), metadata.target()),
            None => (*event.metadata().level(), event.metadata().target()),
        };
        let name = event.metadata().name();
        let operator = matches!(name, OPERATOR | STATUS | LAST)
            && (target == "shukuzo" || target.starts_with("shukuzo::"));
        let mut record = Self {
            level,
            target,
            message: String::new(),
            fields: Vec::new(),
            operator,
            colour,
            phrase: String::new(),
            status: operator && name == STATUS,
            last: operator && name == LAST,
        };
        event.record(&mut record);
        record
    }

    fn records(&self, field: &Field) -> bool {
        let plain_field = self.colour.is_none() && field.name() != "__operator";
        !self.operator || field.name() == "message" || plain_field
    }

    fn is_shukuzo(&self) -> bool {
        self.target == "shukuzo" || self.target.starts_with("shukuzo::")
    }

    fn push(&mut self, field: &Field, value: Value) {
        match (field.name(), value) {
            ("message", Value::String(message)) => self.message = message,
            // reason: `tracing-log` carries a record's origin as fields its normalized metadata
            // already states.
            (name, _) if name.starts_with("log.") => {}
            (name, value) => self.fields.push((name, value)),
        }
    }
}

impl Visit for Record<'_> {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if self.records(field) {
            self.push(field, Value::from(value));
        }
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        if self.records(field) {
            self.push(field, Value::from(value));
        }
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        if self.records(field) {
            self.push(field, Value::from(value));
        }
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        if self.records(field) {
            self.push(field, Value::from(value));
        }
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if self.records(field) {
            self.push(field, Value::from(value));
        }
    }
    fn record_error(&mut self, field: &Field, value: &(dyn error::Error + 'static)) {
        if self.records(field) {
            self.push(field, Value::from(shukuzo_core::error::report(value)));
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if self.operator && field.name() == "__operator" {
            match self.colour {
                Some(true) => self.phrase = format!("{value:#?}"),
                Some(false) => self.phrase = format!("{value:?}"),
                None => {}
            }
        } else if self.records(field) {
            self.push(field, Value::from(format!("{value:?}")));
        }
    }
}

/// What one record writes.
#[derive(Debug, PartialEq)]
pub(crate) enum Rendered {
    /// A permanent line.
    Line(String),
    /// The status line: pinned on a terminal, a heartbeat elsewhere.
    Status(String),
    /// A permanent line after which no status line is drawn.
    Last(String),
}

/// How a level is written.
struct LevelStyle {
    /// The logfmt word.
    logfmt: &'static str,
    /// The terminal word.
    terminal: &'static str,
    /// The terminal colour.
    colour: &'static str,
    /// The sd-daemon priority.
    priority: u8,
}

fn level(level: Level) -> LevelStyle {
    match level {
        Level::ERROR => LevelStyle { logfmt: "ERROR", terminal: "Error", colour: RED, priority: 3 },
        Level::WARN => {
            LevelStyle { logfmt: "WARN", terminal: "Warning", colour: YELLOW, priority: 4 }
        }
        Level::INFO => LevelStyle { logfmt: "INFO", terminal: "Info", colour: BOLD, priority: 6 },
        Level::DEBUG => {
            LevelStyle { logfmt: "DEBUG", terminal: "Debug", colour: BOLD, priority: 7 }
        }
        Level::TRACE => {
            LevelStyle { logfmt: "TRACE", terminal: "Trace", colour: BOLD, priority: 7 }
        }
    }
}

/// `record` at `time` in `mode`.
pub(crate) fn render(record: &Record<'_>, time: DateTime<Local>, mode: Mode) -> Rendered {
    let line = match mode {
        Mode::Terminal { colour: true } => return terminal(record, time, Colour::Styled),
        Mode::Terminal { colour: false } => return terminal(record, time, Colour::Plain),
        Mode::Logfmt => format!(
            "{} {}",
            time.with_timezone(&Utc).to_rfc3339_opts(SecondsFormat::Millis, true),
            logfmt(record)
        ),
        Mode::Journal => format!("<{}>{}", level(record.level).priority, logfmt(record)),
        Mode::Json => {
            let mut object = Map::new();
            let _ = object.insert(
                String::from("time"),
                Value::from(time.with_timezone(&Utc).to_rfc3339_opts(SecondsFormat::Millis, true)),
            );
            let _ = object.insert(String::from("level"), Value::from(level(record.level).logfmt));
            let _ = object.insert(String::from("target"), Value::from(record.target));
            let _ = object.insert(String::from("message"), Value::from(record.message.clone()));
            object.extend(
                record.fields.iter().map(|(name, value)| (String::from(*name), value.clone())),
            );
            format!("{}", Value::Object(object))
        }
    };
    if record.status { Rendered::Status(line) } else { Rendered::Line(line) }
}

/// Control characters, an SDK message's colour escapes among them, never reach a line as
/// themselves.
fn printable(text: &str) -> String {
    let mut printable = String::new();
    for character in text.chars() {
        if character.is_control() {
            printable.extend(character.escape_default());
        } else {
            printable.push(character);
        }
    }
    printable
}

/// A field's value as written: a string without its quotes, its control characters escaped.
fn plain(value: &Value) -> String {
    match value {
        Value::String(text) => printable(text),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            format!("{value}")
        }
    }
}

/// A record's level, message and fields; an SDK record's also its target, which names its crate.
fn logfmt(record: &Record<'_>) -> String {
    let mut line = format!("{:<5} {}", level(record.level).logfmt, printable(&record.message));
    if !record.is_shukuzo() {
        write!(line, " target={}", printable(record.target)).expect("a String accepts every write");
    }
    for (name, value) in &record.fields {
        let value = match value {
            Value::String(text) if text.is_empty() || text.contains([' ', '"', '=', '\\']) => {
                // reason: Rust's string escape quotes and escapes control characters once.
                format!("{text:?}")
            }
            Value::String(_)
            | Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::Array(_)
            | Value::Object(_) => plain(value),
        };
        write!(line, " {name}={value}").expect("a String accepts every write");
    }
    line
}

const DIM: &str = "\x1b[2m";
const BOLD: &str = "\x1b[1m";
const YELLOW: &str = "\x1b[1;33m";
const RED: &str = "\x1b[1;31m";
const RESET: &str = "\x1b[0m";

/// `text` in `style`, or as it is where there is none.
fn styled(text: &str, style: Option<&str>) -> String {
    match style {
        Some(style) => format!("{style}{text}{RESET}"),
        None => String::from(text),
    }
}

/// Whether a terminal line carries colour escapes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Colour {
    /// The line is text only.
    Plain,
    /// The line carries colour escapes.
    Styled,
}

fn terminal(record: &Record<'_>, time: DateTime<Local>, colour: Colour) -> Rendered {
    let coloured = colour == Colour::Styled;
    let shukuzo = record.is_shukuzo();
    if record.status {
        return Rendered::Status(format!("  {}", record.phrase));
    }
    let LevelStyle { terminal: word, colour: style, logfmt: _, priority: _ } = level(record.level);
    let (word, text) = match (shukuzo, record.level) {
        (true, Level::INFO) => (
            record.message.as_str(),
            if record.operator { record.phrase.clone() } else { foreign(record) },
        ),
        (true, _) => (word, if record.operator { record.phrase.clone() } else { foreign(record) }),
        // reason: an SDK event's target names its crate, as sc-tracing's lines name it.
        (false, _) => (word, format!("{}  {}", printable(record.target), foreign(record))),
    };
    let indent = format!("\n{:TEXT_COLUMN$}", "");
    let line = format!(
        "{}  {}  {}",
        styled(&format!("{}", time.format("%H:%M:%S")), if coloured { Some(DIM) } else { None }),
        styled(&format!("{word:>10}"), if coloured { Some(style) } else { None }),
        text.replace('\n', &indent)
    );
    if record.last { Rendered::Last(line) } else { Rendered::Line(line) }
}

/// An event's message and fields as written, its control characters escaped.
fn foreign(record: &Record<'_>) -> String {
    core::iter::once(printable(&record.message))
        .chain(record.fields.iter().map(|(name, value)| format!("{name}={}", plain(value))))
        .collect::<Vec<_>>()
        .join("  ")
}

/// `number` with thousands separators, its sign kept.
pub(crate) fn grouped(number: impl fmt::Display) -> String {
    let text = format!("{number}");
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", text.as_str()),
    };
    let mut grouped = String::from(sign);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];

/// How many of one binary unit make the next.
const UNIT_STEP: f64 = 1_024.0;

/// A size from this value in its unit is shown without a decimal.
const WHOLE_FROM: f64 = 100.0;

/// A duration below this many milliseconds is shown in milliseconds.
const MILLISECONDS_BELOW: u64 = 100;

/// `bytes` in a binary unit: one decimal below a hundred, none above, and none for bytes.
pub(crate) fn size(bytes: u64) -> String {
    #[expect(
        clippy::as_conversions,
        clippy::cast_precision_loss,
        reason = "integer to float: the nearest f64 of a byte count is shown to at most three digits"
    )]
    let mut value = bytes as f64;
    let mut unit = UNITS[0];
    for next in &UNITS[1..] {
        if value < UNIT_STEP {
            break;
        }
        value /= UNIT_STEP;
        unit = next;
    }
    if unit == "B" || value >= WHOLE_FROM {
        format!("{value:.0} {unit}")
    } else {
        format!("{value:.1} {unit}")
    }
}

/// A duration as one token: `38 ms`, `0.9 s`, `5m43s`, `1h12m`.
pub(crate) fn duration(milliseconds: u64) -> String {
    let seconds = milliseconds / 1000;
    match seconds {
        0 if milliseconds < MILLISECONDS_BELOW => format!("{milliseconds} ms"),
        0..60 => format!(
            "{:.1} s",
            f64::from(u32::try_from(milliseconds).expect("under a minute fits in u32")) / 1000.0
        ),
        60..3600 => format!("{}m{:02}s", seconds / 60, seconds % 60),
        _ => format!("{}h{:02}m", seconds / 3600, seconds % 3600 / 60),
    }
}

/// A hash or peer identity shortened to its ends: `0x8c1f...20ab`.
fn short(text: &str, head: usize) -> String {
    let characters: Vec<char> = text.chars().collect();
    if characters.len() <= head + 5 {
        return String::from(text);
    }
    let start: String = characters.iter().take(head).collect();
    let end: String = characters.iter().skip(characters.len() - 4).collect();
    format!("{start}\u{2026}{end}")
}

/// `count` of `noun`, plural but for one.
pub(crate) fn counted(count: u64, noun: &str) -> String {
    match count {
        1 => format!("1 {noun}"),
        _ => format!("{} {noun}s", grouped(count)),
    }
}

/// The present segments, separated by two spaces.
fn joined(segments: Vec<Option<String>>) -> String {
    segments.into_iter().flatten().collect::<Vec<_>>().join("  ")
}

/// The present words of one segment, separated by one space.
fn spaced(words: Vec<Option<String>>) -> String {
    words.into_iter().flatten().collect::<Vec<_>>().join(" ")
}

/// What the writer holds: the pinned status line, if one is drawn, the last heartbeat, and
/// whether the stop has written its last line.
struct Screen {
    writer: Box<dyn Write + Send>,
    pinned: Option<String>,
    heartbeat: Option<SystemTime>,
    stopped: bool,
}

/// The layer writing every record that passes the filter.
pub(crate) struct Output {
    mode: Mode,
    clock: fn() -> SystemTime,
    width: fn() -> usize,
    screen: Mutex<Screen>,
}

/// Clears the terminal line the cursor is on.
const CLEAR: &str = "\r\x1b[2K";

impl Output {
    pub(crate) fn new(
        mode: Mode,
        clock: fn() -> SystemTime,
        width: fn() -> usize,
        writer: Box<dyn Write + Send>,
    ) -> Self {
        Self {
            mode,
            clock,
            width,
            screen: Mutex::new(Screen { writer, pinned: None, heartbeat: None, stopped: false }),
        }
    }

    fn write(&self, record: &Record<'_>, now: SystemTime) -> std::io::Result<()> {
        let mut guard = self.screen.lock();
        let screen = &mut *guard;
        let terminal = matches!(self.mode, Mode::Terminal { colour: _ });
        let held_back = !terminal
            && screen.heartbeat.is_some_and(|last| {
                !now.duration_since(last).is_ok_and(|since| since >= HEARTBEAT)
            });
        if record.status && (screen.stopped || held_back) {
            return Ok(());
        }
        let rendered = render(record, DateTime::<Local>::from(now), self.mode);
        let clear = if terminal && screen.pinned.is_some() { CLEAR } else { "" };
        match rendered {
            Rendered::Line(line) => {
                writeln!(screen.writer, "{clear}{line}")?;
                if let Some(pinned) = &screen.pinned {
                    write!(screen.writer, "{pinned}")?;
                }
            }
            Rendered::Last(line) => {
                screen.pinned = None;
                screen.stopped = true;
                writeln!(screen.writer, "{clear}{line}")?;
            }
            Rendered::Status(line) if terminal => {
                // reason: a pinned line wider than the terminal wraps, and clearing redraws only its
                // last row.
                let line = console::truncate_str(&line, (self.width)(), "\u{2026}").into_owned();
                if screen.pinned.as_ref() != Some(&line) {
                    write!(screen.writer, "{CLEAR}{line}")?;
                    screen.pinned = Some(line);
                }
            }
            Rendered::Status(line) => {
                writeln!(screen.writer, "{line}")?;
                screen.heartbeat = Some(now);
            }
        }
        screen.writer.flush()
    }
}

impl<S: Subscriber> Layer<S> for Output {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let now = (self.clock)();
        let colour = match self.mode {
            Mode::Terminal { colour } => Some(colour),
            Mode::Logfmt | Mode::Journal | Mode::Json => None,
        };
        let record = Record::new(event, colour);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "a line standard error cannot take has nowhere else to go"
        )]
        let _: std::io::Result<()> = self.write(&record, now);
    }
}
