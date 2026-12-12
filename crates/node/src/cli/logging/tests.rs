use crate::cli::logging::event;
use chrono::DateTime;
use core::time::Duration;
use parking_lot::Mutex;
use std::process::{Command, Stdio};
use std::sync::Arc;
use tracing_subscriber::layer::SubscriberExt as _;

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The node's formatter writing to `writer`, without colour and time, so a test reads each
/// event's level, target, message and fields.
fn output<W: std::io::Write + Clone + Send + Sync + 'static, S>(
    writer: W,
) -> impl tracing_subscriber::Layer<S>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    tracing_subscriber::fmt::layer()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .without_time()
}

/// A subscriber writing lines for this thread while the guard lives, and what it wrote.
pub(crate) fn collecting() -> (tracing::dispatcher::DefaultGuard, impl Fn() -> String) {
    let buffer = Buffer::default();
    let dispatch =
        tracing::Dispatch::new(tracing_subscriber::registry().with(output(buffer.clone())));
    let guard = shukuzo_test_support::capture::register(&dispatch);
    (guard, move || String::from_utf8(buffer.0.lock().clone()).unwrap())
}

/// What a test subscriber has written, which a test waits on.
#[derive(Clone, Default)]
pub(crate) struct Written(Arc<(Mutex<Vec<u8>>, parking_lot::Condvar)>);

impl Written {
    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.0.lock().clone()).unwrap()
    }

    /// Waits until `line` has been written, for at most `limit`, and returns whether it was.
    pub(crate) fn wait(&self, line: &str, limit: Duration) -> bool {
        let (bytes, written) = &*self.0;
        let mut bytes = bytes.lock();
        // reason: the condition variable's timeout is only the test's failure bound.
        let _timed_out = written.wait_while_for(
            &mut bytes,
            |bytes| !String::from_utf8_lossy(bytes).contains(line),
            limit,
        );
        String::from_utf8_lossy(&bytes).contains(line)
    }
}

impl std::io::Write for Written {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.0.lock().extend_from_slice(buf);
        let _ = self.0.1.notify_all();
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Signals each event at `target` the subscriber is asked to enable, before its filter decides,
/// so a test observes an event that the filter refuses.
struct Attempted {
    target: &'static str,
    attempted: std::sync::mpsc::SyncSender<()>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Attempted {
    fn enabled(
        &self,
        metadata: &tracing::Metadata<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        if metadata.target() == self.target {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the first attempt is the signal; a full channel already holds it"
            )]
            let _: Result<(), std::sync::mpsc::TrySendError<()>> = self.attempted.try_send(());
        }
        true
    }
}

/// Signals the close of each span named `name`, once everything holding it has dropped.
struct Closed {
    name: &'static str,
    closed: std::sync::mpsc::SyncSender<()>,
}

impl<S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>>
    tracing_subscriber::Layer<S> for Closed
{
    fn on_close(&self, id: tracing::span::Id, context: tracing_subscriber::layer::Context<'_, S>) {
        if context.span(&id).is_some_and(|span| span.name() == self.name) {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the first close is the signal; a full channel already holds it"
            )]
            let _: Result<(), std::sync::mpsc::TrySendError<()>> = self.closed.try_send(());
        }
    }
}

/// A subscriber writing lines under an `info` filter, for each thread it is set on; what it
/// wrote; a signal of each event at
/// `target` it is asked to enable, whether or not the filter enables it; and a signal of the
/// close of each span named `span`.
pub(crate) fn filtered(
    target: &'static str,
    span: &'static str,
) -> (tracing::Dispatch, Written, [std::sync::mpsc::Receiver<()>; 2]) {
    let written = Written::default();
    let (attempted, attempts) = std::sync::mpsc::sync_channel(1);
    let (closed, closes) = std::sync::mpsc::sync_channel(1);
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new("info"))
            .with(output(written.clone()))
            .with(Attempted { target, attempted })
            .with(Closed { name: span, closed }),
    );
    (dispatch, written, [attempts, closes])
}

/// What `emit`'s events write.
pub(crate) fn capture(emit: impl FnOnce()) -> String {
    let buffer = Buffer::default();
    shukuzo_test_support::capture::scope(
        tracing_subscriber::registry().with(output(buffer.clone())),
        emit,
    );
    let bytes = buffer.0.lock().clone();
    String::from_utf8(bytes).unwrap()
}

#[test]
fn typed_events_escape_their_values() {
    let written = capture(|| {
        event::Ending::Query { status: "ready\n\x1b[31m" }.emit();
    });
    assert_eq!(written.lines().count(), 1, "{written}");
    assert!(!written.contains('\x1b'), "{written}");
    assert!(written.contains("Query status="), "{written}");
}

#[test]
fn typed_events_keep_native_target_and_level_filtering() {
    let buffer = Buffer::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new("off,shukuzo::query=info,shukuzo::node=error"))
        .with(output(buffer.clone()));
    shukuzo_test_support::capture::scope(subscriber, || {
        event::Ending::Query { status: "ready" }.emit();
        event::Ending::Stopping { signal: "interrupt" }.emit();
        event::Ending::Failed { error: "disk full", status: 1 }.emit();
    });
    let bytes = buffer.0.lock();
    let written = core::str::from_utf8(&bytes).unwrap();
    let lines: Vec<&str> = written.lines().collect();
    assert_eq!(lines.len(), 1, "{written}");
    assert!(lines[0].contains("ERROR shukuzo::node: Failed "), "{written}");
    drop(bytes);

    let debug_buffer = Buffer::default();
    let debug_subscriber = tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new("off,shukuzo::query=debug"))
        .with(output(debug_buffer.clone()));
    shukuzo_test_support::capture::scope(debug_subscriber, || {
        event::Ending::Query { status: "ready" }.emit();
        event::Ending::Failed { error: "disk full", status: 1 }.emit();
    });
    let bytes = debug_buffer.0.lock();
    let written = core::str::from_utf8(&bytes).unwrap();
    let lines: Vec<&str> = written.lines().collect();
    assert_eq!(lines.len(), 1, "{written}");
    assert!(lines[0].contains("DEBUG shukuzo::query: Query "), "{written}");
}

/// The public listeners' warning states that they have no authentication and no encryption and
/// that a proxy must provide both.
#[test]
fn public_listeners_warning_names_the_proxy() {
    let written = capture(|| {
        event::Serving::Public { addresses: "0.0.0.0:8815" }.emit();
    });
    assert!(written.contains(" WARN "), "{written}");
    assert!(
        written.trim_end().ends_with(
            "Public addresses=\"0.0.0.0:8815\" authentication=\"none\" encryption=\"none\" \
             proxy=\"required\""
        ),
        "{written}"
    );
}

/// The hard fork's line names the start that continues the node, with the restart policies that
/// make it.
#[test]
fn crossed_names_the_restart() {
    let written = capture(|| {
        event::Ending::Crossed { set: 7, block: 2 }.emit();
    });
    assert!(
        written.trim_end().ends_with(
            " INFO shukuzo::node: Crossed set=7 block=2 action=\"start again, as systemd \
             Restart=always or docker --restart unless-stopped does\""
        ),
        "{written}"
    );
}

/// Every line names its target, an SDK line's among them, which names its crate.
#[test]
fn lines_keep_sdk_targets() {
    let written = capture(|| {
        event::Ending::Query { status: "ready" }.emit();
        tracing::warn!(target: "sc_network", "Dropped");
        tracing::event!(target: "sc_service", tracing::Level::ERROR, log.line = 283, "Failed.");
    });
    let lines: Vec<&str> = written.lines().collect();
    assert_eq!(lines.len(), 3, "{written}");
    assert!(lines[0].contains("shukuzo::query: Query"), "{written}");
    assert!(lines[1].ends_with("WARN sc_network: Dropped"), "{written}");
    // reason: a bridged `log` record's location fields are the formatter's, not the line's.
    assert!(lines[2].ends_with("ERROR sc_service: Failed."), "{written}");
}

/// Each event writes its message and every given field; an absent optional field is left out.
#[test]
fn every_event_states_its_fields() {
    let error = std::io::Error::other("setrlimit refused");
    let written = capture(|| {
        event::Opening::Genesis { hash: "0x2f05" }.emit();
        event::Opening::NewData { path: "/data/store" }.emit();
        event::Opening::Resumed { from: 1023, to: 2047 }.emit();
        event::Opening::WarpSync.emit();
        event::Opening::FullSync { best: 7 }.emit();
        event::Opening::Decided { options: "--name, --sync" }.emit();
        event::Opening::Archive.emit();
        event::Settling::Recovering.emit();
        event::Settling::Finishing { from: 1023, to: 2047 }.emit();
        event::Settling::Validating.emit();
        event::Deriving::default()
            .announce(&(4096..=8191), crate::informant::Moment::now().instant);
        event::Network::Connected { peers: 8, ms: Some(2900) }.emit();
        event::Network::Connected { peers: 1, ms: None }.emit();
        event::Network::Live { best: 11, finalized: 9 }.emit();
        event::Serving::History { from: 0, to: 9_691_135 }.emit();
        event::Serving::Unserved { range: 2, bytes: 4_294_967_296 }.emit();
        event::Warp::Proof { block: 9, ms: 4800 }.emit();
        event::Warp::State { bytes: 3_435_973_837, ms: 343_000 }.emit();
        event::Blocks::Imported { block: 12, hash: "0x8c1f", finalized: 10 }.emit();
        event::Blocks::Reorg { block: 13, hash: "0x44e1", replaces: "0x90bd", ancestor: 12 }.emit();
        event::Execution::Restart { from: 1023, to: 2047 }.emit();
        event::Execution::Unsaved { at: 1023, to: 2047 }.emit();
        event::Execution::Retired { at: 1023 }.emit();
        event::Warning::Descriptors { error: &error }.emit();
        event::Warning::Discarded {
            path: "/data/store/executions/0-1",
            cause: "database file is empty",
        }
        .emit();
        event::Warning::Damaged {
            error: "execution checkpoint /data/store/executions/0-1/state.redb is damaged: \
                    database file is empty; the next start discards and recomputes it",
        }
        .emit();
        event::Warning::Spent { peer: "12D3KooWtest", from: "10", max: 128 }.emit();
        event::Ending::Waiting { tasks: "closing", closing: Some((1023, 2047)), seconds: 59 }
            .emit();
        event::Ending::Held { holders: "closing" }.emit();
        event::Ending::Stopped { block: None, uptime_ms: 61_000, running: Some("closing") }.emit();
    });
    assert_eq!(
        written.lines().collect::<Vec<_>>(),
        [
            " INFO shukuzo::node: Genesis hash=\"0x2f05\"",
            " INFO shukuzo::store: Data path=\"/data/store\" new=true",
            " INFO shukuzo::store: Resumed from=1023 to=2047",
            " INFO shukuzo::sync: Sync mode=\"warp\"",
            " INFO shukuzo::sync: Sync mode=\"full\" best=7",
            " INFO shukuzo::node: Options no_effect=\"--name, --sync\"",
            " INFO shukuzo::store: Pruning archive=\"archive-canonical\"",
            " INFO shukuzo::store: Recovering",
            " INFO shukuzo::store: Finishing from=1023 to=2047",
            " INFO shukuzo::store: Validating",
            " INFO shukuzo::store: Deriving block=4096 to=8191",
            " INFO shukuzo::network: Connected peers=8 ms=2900",
            " INFO shukuzo::network: Connected peers=1",
            " INFO shukuzo::sync: Live best=11 finalized=9",
            " INFO shukuzo::serve: History from=0 to=9691135",
            " WARN shukuzo::serve: Unserved range=2 bytes=4294967296",
            " INFO shukuzo::sync: Warp phase=\"finality proofs verified\" block=9 ms=4800",
            " INFO shukuzo::sync: Warp phase=\"state imported\" bytes=3435973837 ms=343000",
            " INFO shukuzo::import: Imported block=12 hash=\"0x8c1f\" finalized=10",
            " INFO shukuzo::import: Reorg block=13 hash=\"0x44e1\" replaces=\"0x90bd\" ancestor=12",
            "DEBUG shukuzo::sync: Execution resumed=1023 to=2047",
            "DEBUG shukuzo::sync: Execution saved=1023 to=2047",
            "DEBUG shukuzo::sync: Execution discarded=1023",
            " WARN shukuzo::node: Descriptors error=setrlimit refused",
            " WARN shukuzo::sync: Checkpoint discarded=\"/data/store/executions/0-1\" cause=\"database file is empty\" recomputing=true",
            " WARN shukuzo::store: Checkpoint error=\"execution checkpoint /data/store/executions/0-1/state.redb is damaged: database file is empty; the next start discards and recomputes it\"",
            " WARN shukuzo::sync: Spent peer=\"12D3KooWtest\" from=\"10\" max=128",
            " INFO shukuzo::node: Waiting tasks=\"closing\" from=1023 to=2047 seconds=59",
            " WARN shukuzo::node: Waiting held=\"closing\"",
            " INFO shukuzo::node: Stopped uptime_ms=61000 running=\"closing\"",
        ],
        "{written}"
    );
    let (_, section) = include_str!("../../../../../SHUKUZO.md")
        .split_once("\n### 10.1 Operator output\n")
        .unwrap();
    let (table, _) = section.split_once("\n## 11. ").unwrap();
    let mut missing = Vec::new();
    for line in written.lines() {
        let (level, event) = line.split_once(": ").unwrap();
        let level = level.split_whitespace().next().unwrap().to_ascii_lowercase();
        let words = event.split(' ').take_while(|word| !word.contains('=')).collect::<Vec<_>>();
        let word = format!("`{}`", words.join(" "));
        let documented = table.lines().filter(|row| row.starts_with("| `")).any(|row| {
            let mut cells = row.split('|').skip(1);
            cells.next().unwrap().contains(&word) && cells.next().unwrap().contains(&level)
        });
        if !documented {
            missing.push(format!("{level} {word}"));
        }
    }
    assert!(missing.is_empty(), "SHUKUZO.md section 10.1 has no row for {}", missing.join(", "));
}

/// The derivation of index files states its progress as it begins and then at most every 5
/// seconds, with the time left at its rate so far.
#[test]
fn a_derivation_states_its_progress_every_five_seconds() {
    let began = crate::informant::Moment::now().instant;
    let written = capture(|| {
        let mut deriving = event::Deriving::default();
        for (block, seconds) in [(0, 0), (4096, 2), (8192, 6), (12_288, 9), (16_384, 12)] {
            deriving.announce(&(block..=20_479), began + Duration::from_secs(seconds));
        }
    });
    assert_eq!(
        written.lines().collect::<Vec<_>>(),
        [
            " INFO shukuzo::store: Deriving block=0 to=20479",
            " INFO shukuzo::store: Deriving block=8192 to=20479 eta_ms=9000",
            " INFO shukuzo::store: Deriving block=16384 to=20479 eta_ms=3000",
        ],
        "{written}"
    );
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test runs itself as a child process and hands the case and the logger's variables through the environment"
)]
fn logger_initialization_uses_directives() {
    shukuzo_test_utils::process::alone(|| {
        const CASE: &str = "SHUKUZO_LOGGING_CASE";
        if let Some(case) = std::env::var_os(CASE) {
            let case = case.to_str().unwrap();
            let mut arguments = vec!["shukuzo", "--chain=chain.json"];
            if case == "command" {
                arguments.extend(["--log", ",shukuzo=debug,sc_network=error,"]);
            }
            let arguments: Vec<std::ffi::OsString> =
                arguments.into_iter().map(Into::into).collect();
            let cli = crate::cli::options::parse(&arguments).unwrap();
            let initialized = crate::cli::logging::init(
                &cli.log,
                std::env::var_os("RUST_LOG").as_deref(),
                std::env::var_os("NO_COLOR").as_deref(),
            );
            if case == "invalid_environment" {
                let error = initialized.expect_err("invalid log directive");
                assert_eq!(error.to_string(), "log filter directive shukuzo=invalid");
                return;
            }
            initialized.unwrap();
            tracing::debug!(target: "shukuzo", "logging_debug");
            tracing::info!(target: "shukuzo", "logging_info");
            tracing::error!(target: "shukuzo", "logging_error");
            tracing::info!(target: "sc_network", "logging_sdk_info");
            tracing::warn!(target: "sc_network", "logging_sdk_warn");
            tracing::error!(target: "sc_network", "logging_sdk_error");
            tracing::error!(target: "ws", "logging_disabled");
            return;
        }

        let directory = shukuzo_test_utils::directory::scratch();
        let thread = std::thread::current();
        let name = thread.name().unwrap();
        for case in ["default", "environment", "command", "invalid_environment"] {
            let path = directory.path().join(case);
            let stderr = std::fs::File::create(&path).unwrap();
            let mut process = Command::new(std::env::current_exe().unwrap());
            let _ = process
                .args(["--exact", name, "--nocapture", "--test-threads", "1"])
                .env(CASE, case)
                .env_remove("RUST_LOG")
                .env("NO_COLOR", "1")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(stderr);
            if matches!(case, "environment" | "command") {
                let _ = process.env("RUST_LOG", ",shukuzo=error,sc_network=info,");
            } else if case == "invalid_environment" {
                let _ = process.env("RUST_LOG", "shukuzo=invalid");
            }
            let mut child = process.spawn().unwrap();
            let status =
                shukuzo_test_utils::wait::exit(&mut child, shukuzo_test_utils::wait::ANSWER);
            let text = std::fs::read_to_string(&path).unwrap();
            assert!(status.success(), "{case}: {status}: {text}");
            if case == "invalid_environment" {
                assert!(text.is_empty(), "{case}: {text}");
                continue;
            }
            for (message, enabled) in [
                ("logging_debug", case == "command"),
                ("logging_info", case != "environment"),
                ("logging_error", true),
                ("logging_sdk_info", case == "environment"),
                ("logging_sdk_warn", case != "command"),
                ("logging_sdk_error", true),
                ("logging_disabled", false),
            ] {
                assert_eq!(text.contains(message), enabled, "{case}: {message}: {text}");
            }
            assert!(!text.contains('\u{1b}'), "{case}: {text}");
            for line in text.lines().filter(|line| line.contains("logging_")) {
                let (time, _) = line.split_once(' ').unwrap();
                assert!(DateTime::parse_from_rfc3339(time).is_ok(), "{case}: {line}");
                assert!(time.ends_with('Z'), "{case}: {line}");
            }
        }
    });
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test runs itself as a child process and hands the case and the logger's variables through the environment"
)]
fn terminal_initialization_honours_absent_empty_and_nonempty_no_color() {
    use nix::errno::Errno;
    use nix::fcntl::{FcntlArg, FdFlag, fcntl};
    use std::io::{IsTerminal as _, Read as _};

    shukuzo_test_utils::process::alone(|| {
        const CASE: &str = "SHUKUZO_LOGGING_TERMINAL";
        if let Some(case) = std::env::var_os(CASE) {
            assert!(std::io::stderr().is_terminal());
            let log = crate::cli::Log { directives: Vec::new(), colored: case != "disabled" };
            crate::cli::logging::init(
                &log,
                std::env::var_os("RUST_LOG").as_deref(),
                std::env::var_os("NO_COLOR").as_deref(),
            )
            .unwrap();
            tracing::error!(target: "shukuzo", "terminal_colour");
            return;
        }

        let thread = std::thread::current();
        let name = thread.name().unwrap();
        for (case, no_color, colour) in [
            ("child", None, true),
            ("child", Some(""), true),
            ("child", Some("1"), false),
            ("disabled", None, false),
        ] {
            let terminal = nix::pty::openpty(None, None).unwrap();
            for descriptor in [&terminal.master, &terminal.slave] {
                let _ = fcntl(descriptor, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).unwrap();
            }
            let mut process = Command::new(std::env::current_exe().unwrap());
            let _ = process
                .args(["--exact", name, "--nocapture", "--test-threads", "1"])
                .env(CASE, case)
                .env("TERM", "xterm-256color")
                .env_remove("RUST_LOG")
                .env_remove("NO_COLOR")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::from(terminal.slave));
            if let Some(value) = no_color {
                let _ = process.env("NO_COLOR", value);
            }
            let mut child = process.spawn().unwrap();
            drop(process);
            let master = std::fs::File::from(terminal.master);
            // The master is read while the child writes: macOS discards what is unread when the
            // last slave closes, where Linux keeps it.
            let (status, written) = std::thread::scope(|scope| {
                let reader = std::thread::Builder::new()
                    .spawn_scoped(scope, || {
                        let mut written = Vec::new();
                        match (&master).read_to_end(&mut written) {
                            Ok(_) => {}
                            // reason: Linux returns EIO on a pseudo-terminal master after its last
                            // slave closes.
                            Err(error) => assert_eq!(error.raw_os_error(), Some(Errno::EIO as i32)),
                        }
                        written
                    })
                    .unwrap();
                let status =
                    shukuzo_test_utils::wait::exit(&mut child, shukuzo_test_utils::wait::ANSWER);
                (status, String::from_utf8(reader.join().unwrap()).unwrap())
            });
            assert!(status.success(), "{case} {no_color:?}: {status}: {written}");
            let line = written.lines().find(|line| line.contains("terminal_colour")).unwrap();
            assert_eq!(line.contains("\x1b[31mERROR"), colour, "{case} {no_color:?}: {line}");
            assert_eq!(line.contains('\u{1b}'), colour, "{case} {no_color:?}: {line}");
        }
    });
}
