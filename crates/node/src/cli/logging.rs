//! The process's one event stream.
//!
//! It carries Shukuzo's events and every `tracing` event and `log` record of
//! the SDK, filtered by the `--log` directives and `RUST_LOG` as sc-tracing filters them, and
//! written to standard error, one line per event.

use core::{error, fmt};
use std::ffi::OsStr;
use std::io::IsTerminal as _;

use chrono::{DateTime, Utc};
use tracing::Level;
use tracing_log::{AsLog as _, NormalizeEvent as _};
use tracing_subscriber::filter::ParseError;
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{EnvFilter, Layer, Registry};

pub mod event;

#[cfg(test)]
pub(crate) mod tests;

/// sc-tracing's default directives (`substrate/client/tracing/src/logging/mod.rs:123-155` at the
/// pinned revision), with information narrowed to Shukuzo's own events, whose lines replace
/// sc-informant's and sc-cli's banner; SDK warnings and errors stay, and `--log` or `RUST_LOG` widen
/// any target as on an SDK node.
const DIRECTIVES: [&str; 8] = [
    "warn",
    "shukuzo=info",
    "yamux=off",
    "cranelift_codegen=off",
    "hickory_proto=off",
    "libp2p_mdns::behaviour::iface=off",
    "rustls::common_state=off",
    "rustls::conn=off",
];

/// The executor reports the runtime and its page count as separate fields.
#[derive(Default)]
struct Compilation {
    message: String,
    pages: u64,
}

impl tracing::field::Visit for Compilation {
    fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn fmt::Debug) {
        self.message = format!("{value:?}");
    }

    fn record_u64(&mut self, _: &tracing::field::Field, value: u64) {
        self.pages = value;
    }
}

/// The first word names our progress. Diagnostics and library records lead with their level.
struct Line(fn() -> DateTime<Utc>);

impl<
    S: tracing::Subscriber + for<'span> LookupSpan<'span>,
    N: for<'writer> FormatFields<'writer> + 'static,
> FormatEvent<S, N> for Line
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> fmt::Result {
        let normalized = event.normalized_metadata();
        let metadata = match &normalized {
            Some(metadata) => metadata,
            None => event.metadata(),
        };
        let target = metadata.target();
        let level = *metadata.level();
        let local = target == "shukuzo" || target.starts_with("shukuzo::");
        let own = local && normalized.is_none() && level <= Level::INFO;
        let mut text = if own && metadata.name() == "compile_runtime" {
            let mut compilation = Compilation::default();
            event.record(&mut compilation);
            format!("{}, {}", compilation.message, counted(compilation.pages, "heap page"))
        } else {
            let mut fields = String::new();
            ctx.format_fields(Writer::new(&mut fields), event)?;
            fields
        };
        if text.contains(char::is_control) {
            text = text.escape_debug().collect();
        }
        let (word, colour) = match level {
            Level::ERROR => ("Error", "\x1b[1;31m"),
            Level::WARN => ("Warning", "\x1b[1;33m"),
            Level::INFO => ("Info", "\x1b[1;32m"),
            Level::DEBUG => ("Debug", "\x1b[1m"),
            Level::TRACE => ("Trace", "\x1b[1m"),
        };
        let (word, body) = if own && level == Level::INFO {
            text.split_once(' ').unwrap_or((&text, ""))
        } else {
            (word, text.as_str())
        };
        let (dim, bold, reset) =
            if writer.has_ansi_escapes() { ("\x1b[2m", colour, "\x1b[0m") } else { ("", "", "") };
        let now = (self.0)();
        let time = now.format("%Y-%m-%d %H:%M:%S%.3fZ");
        write!(writer, "{dim}{time}{reset} {bold}{word:>11}{reset}")?;
        if !own {
            if target.contains(char::is_control) {
                write!(writer, " {}:", target.escape_debug())?;
            } else {
                write!(writer, " {target}:")?;
            }
        }
        if !body.is_empty() {
            writer.write_char(' ')?;
            writer.write_str(body)?;
        }
        writeln!(writer)
    }
}

/// Reasons the event stream is not installed.
#[derive(Debug)]
pub enum LoggingError {
    /// The subscriber was not installed: another is already the global default.
    InstallSubscriber(tracing::subscriber::SetGlobalDefaultError),
    /// A directive of `RUST_LOG` does not parse.
    InvalidDirective {
        /// The directive.
        directive: Box<str>,
        /// Why it does not parse.
        source: ParseError,
    },
}

impl fmt::Display for LoggingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InstallSubscriber(source) => fmt::Display::fmt(source, f),
            Self::InvalidDirective { directive, source: _ } => {
                write!(f, "log filter directive {directive}")
            }
        }
    }
}

impl error::Error for LoggingError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InstallSubscriber(source) => error::Error::source(source),
            Self::InvalidDirective { directive: _, source } => Some(source),
        }
    }
}

/// Raises the process's open-file soft limit to its hard limit, emitting a diagnostic event on
/// refusal.
pub fn raise_fd_limit() {
    if let Err(error) = fdlimit::raise_fd_limit() {
        event::Diagnostic::Descriptors { error: &error }.emit();
    }
}

/// Installs the global tracing subscriber and routes `log` records into it.
///
/// If a `log` logger is already installed, its max level is updated and subscriber installation
/// still proceeds. Raising the open-file descriptor limit is handled separately by
/// [`raise_fd_limit`].
///
/// This is sc-cli's `CliConfiguration::init` (`config.rs:636-688`). sc-tracing's `LoggerBuilder`
/// builds only its own format, so the subscriber is assembled here from its parts: an `EnvFilter`
/// of its directives, `tracing-subscriber`'s formatter, coloured on a terminal unless
/// `--disable-log-color` is given or `NO_COLOR` is set and not empty,
/// and `tracing-log`'s `LogTracer` for the SDK's `log` records. The SDK's log reloading, detailed
/// output and profiling options configure that format only, so the node decides them
/// (`cli::options::DECIDED`).
pub fn init(
    log: &crate::cli::Log,
    rust_log: Option<&OsStr>,
    no_color: Option<&OsStr>,
) -> Result<(), LoggingError> {
    let mut filter = EnvFilter::default();
    let directives = DIRECTIVES
        .into_iter()
        .chain(rust_log.and_then(OsStr::to_str).into_iter().flat_map(|value| value.split(',')))
        .filter(|directive| !directive.is_empty());
    for directive in directives {
        filter = filter.add_directive(directive.parse().map_err(|source| {
            LoggingError::InvalidDirective { directive: Box::from(directive), source }
        })?);
    }
    for directive in &log.directives {
        filter = filter.add_directive(directive.clone());
    }
    // reason: sc-tracing reads an absent hint as information (`logging/mod.rs:80-90`).
    let level = match <EnvFilter as Layer<Registry>>::max_level_hint(&filter) {
        Some(level) => level,
        None => tracing::level_filters::LevelFilter::INFO,
    };
    // reason: the runtime's `max_level` host call reads this level, so it formats no record a
    // production build compiles out; an already-installed `log` logger must not skip subscriber setup.
    let max_log_level = level.as_log().min(log::STATIC_MAX_LEVEL);
    if tracing_log::LogTracer::builder().with_max_level(max_log_level).init().is_err() {
        log::set_max_level(max_log_level);
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the global subscriber owns standard error for the life of the process; main's handle is borrowed by `run`"
    )]
    let output = tracing_subscriber::fmt::layer()
        .event_format(Line(Utc::now))
        .with_writer(std::io::stderr)
        .with_ansi(
            log.colored && std::io::stderr().is_terminal() && no_color.is_none_or(OsStr::is_empty),
        );
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(filter).with(output),
    )
    .map_err(LoggingError::InstallSubscriber)?;
    Ok(())
}

const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];

/// How many of one binary unit make the next.
const UNIT_STEP: f64 = 1_024.0;

/// A size from this value in its unit is shown without a decimal.
const WHOLE_FROM: f64 = 100.0;

/// A duration below this many milliseconds is shown in milliseconds.
const MILLISECONDS_BELOW: u64 = 100;

/// `number` with thousands separators, its sign kept.
pub(crate) fn grouped<Number: fmt::Display>(number: Number) -> String {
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

/// `count` of `noun`, plural but for one.
pub(crate) fn counted(count: u64, noun: &str) -> String {
    match count {
        1 => format!("1 {noun}"),
        _ => format!("{} {noun}s", grouped(count)),
    }
}

/// `bytes` in a binary unit: one decimal below a hundred, none above, and none for bytes.
pub(crate) fn size(bytes: u64) -> String {
    let mut value = crate::cast::round_u64_to_f64(bytes);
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
pub(crate) fn duration(milliseconds: u64) -> impl fmt::Display {
    let seconds = milliseconds / 1000;
    fmt::from_fn(move |output| match seconds {
        0 if milliseconds < MILLISECONDS_BELOW => write!(output, "{milliseconds} ms"),
        0..60 => write!(
            output,
            "{:.1} s",
            f64::from(u32::try_from(milliseconds).expect("under a minute fits in u32"))
                / 1_000.0_f64
        ),
        60..3600 => write!(output, "{}m{:02}s", seconds / 60, seconds % 60),
        _ => write!(output, "{}h{:02}m", seconds / 3600, seconds % 3600 / 60),
    })
}

/// A count with the time it took, as in `2 peers in 7.0 s`.
pub fn timed(count: usize, noun: &str, milliseconds: u64) -> String {
    let count = counted(crate::cast::widen_usize_to_u64(count), noun);
    format!("{count} in {}", duration(milliseconds))
}
