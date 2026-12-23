use core::time::Duration;
use std::io::{IsTerminal as _, Read as _};
use std::process::{Command, Stdio};
use std::sync::Arc;

use chrono::DateTime;
use nix::errno::Errno;
use nix::fcntl::{FcntlArg, FdFlag};
use parking_lot::Mutex;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::cli::logging::{Line, event};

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

/// A fixed clock keeps the whole log line reproducible.
fn output<
    W: std::io::Write + Clone + Send + Sync + 'static,
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
>(
    writer: W,
) -> impl tracing_subscriber::Layer<S> {
    tracing_subscriber::fmt::layer()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .event_format(Line(|| DateTime::UNIX_EPOCH))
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
pub(crate) fn capture<F: FnOnce()>(emit: F) -> String {
    let buffer = Buffer::default();
    shukuzo_test_support::capture::scope(
        tracing_subscriber::registry().with(output(buffer.clone())),
        emit,
    );
    let bytes = buffer.0.lock().clone();
    String::from_utf8(bytes).unwrap().replace("1970-01-01 00:00:00.000Z ", "")
}

#[test]
fn lines_align_the_action_and_keep_library_fields() {
    for (colour, expected) in [
        (
            false,
            concat!(
                "1970-01-01 00:00:00.000Z    Imported #12\n",
                "1970-01-01 00:00:00.000Z     Warning Service disabled: busy\n",
                "1970-01-01 00:00:00.000Z       Error sc_service: Failed. code=2\n",
            ),
        ),
        (
            true,
            concat!(
                "\x1b[2m1970-01-01 00:00:00.000Z\x1b[0m \x1b[1;32m   Imported\x1b[0m #12\n",
                "\x1b[2m1970-01-01 00:00:00.000Z\x1b[0m \x1b[1;33m    Warning\x1b[0m Service disabled: busy\n",
                "\x1b[2m1970-01-01 00:00:00.000Z\x1b[0m \x1b[1;31m      Error\x1b[0m sc_service: Failed. code=2\n",
            ),
        ),
    ] {
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let layer = tracing_subscriber::fmt::layer()
            .event_format(Line(|| DateTime::UNIX_EPOCH))
            .with_writer(move || writer.clone())
            .with_ansi(colour);
        shukuzo_test_support::capture::scope(tracing_subscriber::registry().with(layer), || {
            event::Blocks::Imported { block: 12 }.emit();
            event::Serving::Disabled { error: &std::io::Error::other("busy") }.emit();
            tracing::error!(target: "sc_service", { "log.line" = 283, code = 2 }, "Failed.");
        });
        assert_eq!(String::from_utf8(buffer.0.lock().clone()).unwrap(), expected);
    }
}

#[test]
fn events_escape_controls_in_the_gutter_and_message() {
    let written = capture(|| {
        event::Opening::NewData { path: "ready\x1b[31m" }.emit();
        event::Ending::Failed { error: "bad\x1b[2J", status: 1 }.emit();
        event::Ending::Query { status: "ready\n\x1b[31m" }.emit();
        tracing::info!(target: "shukuzo", "First\nword followed by text");
        tracing::warn!(target: "shukuzo", "bad\x01value");
    });
    assert_eq!(written.lines().count(), 5, "{written}");
    assert!(written.lines().all(|line| !line.contains(char::is_control)), "{written}");
    assert!(written.contains("First\\nword followed by text"), "{written}");
    assert!(written.contains("Debug shukuzo::query: Query finished status="), "{written}");
}

#[test]
fn bridged_records_cannot_imitate_progress() {
    let written = capture(|| {
        for target in ["shukuzo::import", "runtime\n\x1b[31m"] {
            tracing_log::format_trace(
                &log::Record::builder()
                    .target(target)
                    .level(log::Level::Info)
                    .args(format_args!("Imported #12"))
                    .build(),
            )
            .unwrap();
        }
    });
    assert_eq!(
        written,
        "       Info shukuzo::import: Imported #12\n       Info runtime\\n\\u{1b}[31m: Imported #12\n"
    );
}

#[test]
fn operator_messages_use_the_documented_vocabulary() {
    let error = std::io::Error::other("setrlimit refused");
    let written = capture(|| {
        event::Opening::Shukuzo {
            version: "1",
            chain: "Local",
            role: "an authority",
            sealing: Some("manual"),
        }
        .emit();
        event::Opening::Genesis { hash: "0x2f05" }.emit();
        event::Opening::NewData { path: "/data/store" }.emit();
        event::Opening::Resumed { from: 1023, to: 2047 }.emit();
        event::Opening::WarpSync.emit();
        event::Opening::FullSync { best: 7 }.emit();
        event::Opening::Decided { options: "--db-cache, --in-peers" }.emit();
        event::Opening::Archive.emit();
        event::Settling::Loading.emit();
        event::Settling::Finishing { from: 1023, to: 2047 }.emit();
        event::Network::Connected { peers: 8, ms: Some(2900) }.emit();
        event::Network::Connected { peers: 1, ms: None }.emit();
        event::Network::Live { best: 11, finalized: 9 }.emit();
        event::Serving::P2P { address: "/ip4/127.0.0.1/tcp/30333/p2p/12D3KooWtest" }.emit();
        event::Serving::Rpc { addresses: "127.0.0.1:9944" }.emit();
        event::Serving::Rpc { addresses: "127.0.0.1:9944,[::1]:9944" }.emit();
        event::Serving::Public { addresses: "0.0.0.0:8815" }.emit();
        event::Ending::Crossed { set: 7, block: 2 }.emit();
        event::Serving::History { from: 0, to: 9_691_135 }.emit();
        event::Serving::Unserved { range: 2, bytes: 4_294_967_296 }.emit();
        event::Warp::Proof { block: 9, ms: 4800 }.emit();
        event::Warp::State { block: 9, bytes: 3_435_973_837, ms: 343_000 }.emit();
        event::Blocks::Imported { block: 12 }.emit();
        event::Blocks::Side { block: 12, hash: "0x8c1f" }.emit();
        event::Blocks::Reorg { block: 13, hash: "0x44e1", replaces: "0x90bd", ancestor: 12 }.emit();
        event::Diagnostic::Descriptors { error: &error }.emit();
        event::Diagnostic::Spent { peer: "12D3KooWtest", from: "10", max: 128 }.emit();
        event::Ending::Waiting { tasks: "closing", closing: Some((1023, 2047)), seconds: 59 }
            .emit();
        event::Ending::Held { holders: "closing" }.emit();
        event::Ending::Stopped { block: None, uptime_ms: 61_000, running: Some("closing") }.emit();
    });
    assert_eq!(
        written.lines().collect::<Vec<_>>(),
        [
            "   Starting Shukuzo 1 on Local as an authority, sealing manual",
            "    Genesis 0x2f05",
            "    Created store at /data/store",
            "    Resumed closing blocks #1023 to #2047",
            "    Syncing in warp mode",
            "    Syncing in full mode from #7",
            "   Ignoring options with no effect: --db-cache, --in-peers",
            "    Keeping finalized history only (archive-canonical)",
            "    Loading the store",
            "  Finishing blocks #1023 to #2047",
            "  Connected to 8 peers in 2.9 s",
            "  Connected to 1 peer",
            "     Synced to #11, finalized #9",
            "  Listening on /ip4/127.0.0.1/tcp/30333/p2p/12D3KooWtest",
            "    Running JSON-RPC server: addr=127.0.0.1:9944,",
            "    Running JSON-RPC server: addr=127.0.0.1:9944,[::1]:9944",
            "    Warning Public listeners without authentication or encryption: 0.0.0.0:8815. Use a proxy",
            "    Crossed into authority set 7 at #2. Restart the node to continue",
            "    Serving history from #0 to #9691135",
            "    Warning Cannot serve history range 2 (4.0 GiB exceeds the protocol limit)",
            "   Verified finality to #9 in 4.8 s",
            "   Imported state of #9, 3.2 GiB in 5m43s",
            "   Imported #12",
            "   Imported #12 0x8c1f on a fork",
            "      Reorg at #12, #13 0x44e1 replaces 0x90bd",
            "    Warning Cannot raise the open file limit: setrlimit refused",
            "      Debug shukuzo::sync: Spent duplicate request budget peer=\"12D3KooWtest\" from=\"10\" max=128",
            "    Waiting for closing blocks #1023 to #2047, 59 seconds left",
            "    Warning Still waiting for the store to close (closing)",
            "    Stopped after 1m01s, still running: closing",
        ],
    );
    let document = include_str!("../../../../../website/src/content/docs/log-events.md");
    for line in written.lines() {
        let word = line.split_whitespace().next().unwrap();
        assert!(
            word == "Debug"
                || document.contains(&format!("`{word}"))
                || document.contains(&format!(" {word} ")),
            "{word} is not documented in log-events.md"
        );
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test runs itself as a child process and hands the case and the logger's variables through the environment"
)]
fn logger_initialization_uses_directives() {
    shukuzo_test_utils::process::alone(|| {
        let case_key = "SHUKUZO_LOGGING_CASE";
        if let Some(case) = std::env::var_os(case_key) {
            let case = case.to_str().unwrap();
            let mut arguments = vec!["shukuzo", "--chain=chain.json"];
            if case == "command" {
                arguments.extend([
                    "--log",
                    ",shukuzo=debug,sc_network=error,shukuzo::query=debug,shukuzo::node=off,",
                ]);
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
            event::Ending::Query { status: "ready" }.emit();
            event::Ending::Stopping { signal: shukuzo_store::Cause::Interrupt }.emit();
            event::Ending::Failed { error: "disk full", status: 1 }.emit();
            tracing::debug!(target: "shukuzo", "logging_debug");
            tracing::info!(target: "shukuzo", "logging_info");
            tracing::error!(target: "shukuzo", "logging_error");
            tracing::info!(target: "sc_network", "logging_sdk_info");
            tracing::warn!(target: "sc_network", "logging_sdk_warn");
            tracing::error!(target: "sc_network", "logging_sdk_error");
            tracing::error!(target: "yamux", "logging_disabled");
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
                .env(case_key, case)
                .env_remove("RUST_LOG")
                .env("NO_COLOR", "1")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(stderr);
            if matches!(case, "environment" | "command") {
                let _ = process.env(
                    "RUST_LOG",
                    ",shukuzo=error,sc_network=info,shukuzo::query=info,shukuzo::node=error,",
                );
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
            let messages = [
                ("Debug shukuzo::query: Query finished ", case == "command"),
                ("Error disk full (exit status 1)", case != "command"),
                ("Stopping on SIGINT", case == "default"),
                ("logging_debug", case == "command"),
                ("logging_info", case != "environment"),
                ("logging_error", true),
                ("logging_sdk_info", case == "environment"),
                ("logging_sdk_warn", case != "command"),
                ("logging_sdk_error", true),
                ("logging_disabled", false),
            ];
            assert_eq!(
                text.lines().count(),
                messages.iter().filter(|(_, enabled)| *enabled).count(),
                "{case}: {text}"
            );
            for (message, enabled) in messages {
                assert_eq!(
                    text.matches(message).count(),
                    usize::from(enabled),
                    "{case}: {message}: {text}"
                );
            }
            assert!(!text.contains('\u{1b}'), "{case}: {text}");
            for line in text.lines().filter(|line| line.contains("logging_")) {
                let time = &line[..24];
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
    shukuzo_test_utils::process::alone(|| {
        let case_key = "SHUKUZO_LOGGING_TERMINAL";
        if let Some(case) = std::env::var_os(case_key) {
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
                let _ =
                    nix::fcntl::fcntl(descriptor, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).unwrap();
            }
            let mut process = Command::new(std::env::current_exe().unwrap());
            let _ = process
                .args(["--exact", name, "--nocapture", "--test-threads", "1"])
                .env(case_key, case)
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
                            // reason: the Linux kernel returns EIO on the master after the
                            // last pseudo-terminal slave closes.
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
            assert_eq!(
                line.contains("\x1b[1;31m      Error"),
                colour,
                "{case} {no_color:?}: {line}"
            );
            assert_eq!(line.contains('\u{1b}'), colour, "{case} {no_color:?}: {line}");
        }
    });
}
