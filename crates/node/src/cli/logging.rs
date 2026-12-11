//! The process's one event stream.
//!
//! It carries Shukuzo's events and every `tracing` event and `log` record of
//! the SDK, filtered by the `--log` directives and `RUST_LOG` as sc-tracing filters them, and
//! written to standard error by `tracing-subscriber`'s formatter: one line per event, its message
//! and then its fields.

use core::{error, fmt};
use std::ffi::OsStr;
use std::io::IsTerminal as _;
use tracing_log::AsLog as _;
use tracing_subscriber::filter::ParseError;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::{EnvFilter, Layer, Registry};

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

/// The low open-file limit below which sc-cli warns (`sc_cli::RECOMMENDED_OPEN_FILE_DESCRIPTOR_LIMIT`).
const FILE_DESCRIPTORS: u64 = 10_000;

/// Reasons the event stream is not installed.
#[derive(Debug)]
pub enum LoggingError {
    /// The `log` records were not routed to `tracing`: a logger is already installed.
    InstallLogger(log::SetLoggerError),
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
            Self::InstallLogger(source) => fmt::Display::fmt(source, f),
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
            Self::InstallLogger(source) => error::Error::source(source),
            Self::InstallSubscriber(source) => error::Error::source(source),
            Self::InvalidDirective { directive: _, source } => Some(source),
        }
    }
}

/// Installs the panic handler, the logger and the raised open-file limit.
///
/// This is sc-cli's `CliConfiguration::init` (`config.rs:636-688`). sc-tracing's `LoggerBuilder`
/// builds only its own format, so the subscriber is assembled here from its parts: an `EnvFilter`
/// of its directives, `tracing-subscriber`'s formatter, coloured on a terminal unless
/// `--disable-log-color` is given or `NO_COLOR` is set and not empty, as sc-tracing colours it,
/// and `tracing-log`'s `LogTracer` for the SDK's `log` records. The SDK's log reloading, detailed
/// output and profiling options configure that format only, so the node decides them
/// (`cli::options::DECIDED`).
pub fn init(
    log: &crate::cli::Log,
    rust_log: Option<&OsStr>,
    no_color: Option<&OsStr>,
) -> Result<(), LoggingError> {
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
    let output = tracing_subscriber::fmt::layer().with_writer(std::io::stderr).with_ansi(
        log.colored && std::io::stderr().is_terminal() && no_color.is_none_or(OsStr::is_empty),
    );
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(filter).with(output),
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
    Ok(())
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

/// `count` of `noun`, plural but for one.
pub(crate) fn counted(count: u64, noun: &str) -> String {
    match count {
        1 => format!("1 {noun}"),
        _ => format!("{} {noun}s", grouped(count)),
    }
}
