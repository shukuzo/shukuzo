use crate::cli::logging::{Mode, Output, event};
use chrono::{DateTime, Local};
use core::time::Duration;
use parking_lot::Mutex;
use sc_cli::CliConfiguration as _;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::SystemTime;
use tracing_subscriber::layer::SubscriberExt as _;

/// 2026-10-15T10:31:12.418Z, every line's time.
fn clock() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(1_792_060_272_418)
}

/// A terminal as wide as every screen's lines.
fn wide() -> usize {
    200
}

/// The local time of day of `time`, as a terminal line shows it.
pub(crate) fn local(time: SystemTime) -> String {
    DateTime::<Local>::from(time).format("%H:%M:%S").to_string()
}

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

/// What `emit`'s events write in `mode` on a terminal `width` columns wide, at `clock`'s time.
fn written(mode: Mode, width: fn() -> usize, emit: impl FnOnce()) -> String {
    let buffer = Buffer::default();
    let subscriber = tracing_subscriber::registry().with(Output::new(
        mode,
        clock,
        width,
        Box::new(buffer.clone()),
    ));
    shukuzo_test_support::capture::scope(subscriber, emit);
    let bytes = buffer.0.lock().clone();
    String::from_utf8(bytes).unwrap()
}

/// A subscriber writing `mode` lines for this thread while the guard lives, and what it wrote.
pub(crate) fn collecting(mode: Mode) -> (tracing::dispatcher::DefaultGuard, impl Fn() -> String) {
    let buffer = Buffer::default();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(Output::new(
        mode,
        clock,
        wide,
        Box::new(buffer.clone()),
    )));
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

/// A subscriber writing `mode` lines under a reloadable `info` filter, for each thread it is set
/// on; the filter's handle, as `init` returns it; what it wrote; a signal of each event at
/// `target` it is asked to enable, whether or not the filter enables it; and a signal of the
/// close of each span named `span`.
pub(crate) fn filtered(
    mode: Mode,
    target: &'static str,
    span: &'static str,
) -> (tracing::Dispatch, crate::cli::logging::Filter, Written, [std::sync::mpsc::Receiver<()>; 2]) {
    let written = Written::default();
    let (attempted, attempts) = std::sync::mpsc::sync_channel(1);
    let (closed, closes) = std::sync::mpsc::sync_channel(1);
    let (filter, handle) =
        tracing_subscriber::reload::Layer::new(tracing_subscriber::EnvFilter::new("info"));
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(filter)
            .with(Output::new(mode, clock, wide, Box::new(written.clone())))
            .with(Attempted { target, attempted })
            .with(Closed { name: span, closed }),
    );
    (dispatch, handle, written, [attempts, closes])
}

/// What `emit`'s events write in `mode`, at `clock`'s time.
pub(crate) fn capture(mode: Mode, emit: impl FnOnce()) -> String {
    written(mode, wide, emit)
}

pub(crate) fn terminal() -> Mode {
    Mode::Terminal { colour: false }
}

pub(crate) const CLEAR: &str = "\r\x1b[2K";
const GENESIS: &str = "0x2f0555cc76fc2840a25a6ea3b9637146806f1f44b090c175ffde2a7e5ab36c03";
const HASH: &str = "0x8c1fe0a94b2d7f61c03e5a8d9b17f4c26e0a3d58b9c71e24f6a0d3b85c2e20ab";
const PEER: &str = "12D3KooWQ8bTn4QpMhQ6Bv3Xr9sYk2GzLwJc5HdRtVuFz7d";
const STORE: &str = "/home/operator/.local/share/shukuzo/chains/finney/store";
const GIB: u64 = 1 << 30;

fn first_start() {
    event::Opening::Shukuzo { version: "0.1.0", chain: "Bittensor finney" }.emit();
    event::Opening::Genesis { hash: GENESIS }.emit();
    event::Opening::NewData { path: STORE }.emit();
    event::Opening::WarpSync.emit();
    event::Serving::P2P { addresses: "/ip4/0.0.0.0/tcp/30333", peer_id: PEER }.emit();
    event::Serving::Rpc { addresses: "127.0.0.1:9944" }.emit();
    event::Serving::FlightSql { addresses: "127.0.0.1:50051" }.emit();
    event::Network::Connected { peers: 8, ms: Some(2_900) }.emit();
    event::Warp::Proof { block: 9_285_380, ms: 4_800 }.emit();
    event::Status::Warp {
        step: "downloading state",
        percent: Some(61),
        done: Some(GIB * 19 / 10),
        peers: 8,
    }
    .emit();
    event::Warp::State { bytes: GIB * 32 / 10, ms: 343_000 }.emit();
    event::Network::Closed { from: 9_285_380, to: 9_285_380, ms: 6_000 }.emit();
    event::Network::Live { best: 9_285_391, finalized: 9_285_389 }.emit();
}

fn live() {
    event::Blocks::Imported {
        block: 9_285_402,
        hash: HASH,
        extrinsics: Some(41),
        finalized: 9_285_400,
    }
    .emit();
    event::Backfill::Progress {
        percent: 41,
        from: 5_120_000,
        to: 9_285_380,
        rate: Some(2_140),
        eta_ms: Some(4_320_000),
    }
    .emit();
    event::Blocks::Reorg {
        block: 9_285_410,
        hash: "0x44e1000000000000000000000000000000000000000000000000000000aa03",
        replaces: "0x90bd0000000000000000000000000000000000000000000000000000000071c2",
        ancestor: 9_285_409,
    }
    .emit();
    event::Status::Live {
        best: 9_285_410,
        finalized: 9_285_408,
        peers: 8,
        backfill: Some(41),
        inbound: Some(1_468_006),
        outbound: Some(122_880),
    }
    .emit();
}

const LEFT: &str = "2026-10-15T10:38:57.000Z";
const LAST: &str = "2026-10-15T10:39:02.000Z";

fn stall() {
    event::Warning::Stalled {
        seconds: 60,
        peers: 0,
        last_peer_left: Some(LEFT),
        last_block: 9_285_452,
        last_block_at: Some(LAST),
        external: "none",
        listen: "/ip4/0.0.0.0/tcp/30333",
    }
    .emit();
    event::Network::Connected { peers: 1, ms: None }.emit();
}

fn fatal() {
    event::Ending::Failed { error: "cannot open the store: /home/operator/.local/share/shukuzo/chains/finney/store is locked by process 4121", status: 1 }.emit();
}

fn interrupt() {
    event::Ending::Stopping { signal: "interrupt" }.emit();
    event::Ending::Waiting { tasks: "closing", closing: Some((9_280_800, 9_287_999)), seconds: 59 }
        .emit();
    event::Ending::Stopped { block: Some(9_285_610), uptime_ms: 2_455_000, running: None }.emit();
}

fn restart() {
    event::Opening::Shukuzo { version: "0.1.0", chain: "Bittensor finney" }.emit();
    event::Opening::Genesis { hash: GENESIS }.emit();
    event::Settling::announce(shukuzo_store::Settling::Recovering);
    event::Settling::announce(shukuzo_store::Settling::Closing(9_272_608..=9_280_799));
    event::Settling::announce(shukuzo_store::Settling::Validating);
    event::Opening::Data {
        path: STORE,
        bytes: GIB * 14 / 10,
        best: 9_285_610,
        finalized: 9_285_608,
    }
    .emit();
    event::Opening::Resumed { from: 9_280_800, to: 9_287_999 }.emit();
    event::Network::Connected { peers: 8, ms: Some(1_800) }.emit();
    event::Blocks::Catchup { blocks: 22, block: 9_285_632, ms: 900 }.emit();
    event::Network::Live { best: 9_285_632, finalized: 9_285_630 }.emit();
}

/// `lines`, each `{time}` replaced by the local time of every line, as written.
fn lines(lines: &[&str]) -> String {
    let time = local(clock());
    lines.iter().map(|line| format!("{}\n", line.replace("{time}", &time))).collect()
}

fn at(time: &str) -> String {
    local(DateTime::parse_from_rfc3339(time).unwrap().into())
}

#[test]
fn every_screen_renders_as_designed() {
    let warp = "  Warp  downloading state  61%  1.9 GiB  8 peers";
    assert_eq!(
        capture(terminal(), first_start),
        lines(&[
            "{time}     Shukuzo  0.1.0  Bittensor finney",
            &format!("{{time}}     Genesis  {GENESIS}"),
            &format!("{{time}}        Data  {STORE}  new store"),
            "{time}        Sync  warp to the head, then history backfill",
            "{time}         P2P  /ip4/0.0.0.0/tcp/30333  12D3KooWQ8\u{2026}Fz7d",
            "{time}         RPC  127.0.0.1:9944",
            "{time}  Flight SQL  127.0.0.1:50051",
            "{time}   Connected  8 peers in 2.9 s",
            "{time}        Warp  finality proofs verified to #9,285,380  in 4.8 s",
        ]) + &format!("{CLEAR}{warp}")
            + &format!(
                "{CLEAR}{}{warp}",
                lines(&["{time}        Warp  state imported  3.2 GiB  in 5m43s"])
            )
            + &format!(
                "{CLEAR}{}{warp}",
                lines(&["{time}      Closed  snapshot at #9,285,380  in 6.0 s"])
            )
            + &format!(
                "{CLEAR}{}{warp}",
                lines(&["{time}        Live  best #9,285,391  finalized #9,285,389"])
            )
    );
    assert_eq!(
        capture(terminal(), live),
        lines(&[
            "{time}    Imported  #9,285,402  0x8c1f\u{2026}20ab  41 extrinsics  finalized #9,285,400",
            "{time}    Backfill  41%  #5,120,000 to #9,285,380  2,140 blocks/s  eta 1h12m",
            "{time}       Reorg  #9,285,410  0x44e1\u{2026}aa03 replaces 0x90bd\u{2026}71c2  common ancestor #9,285,409",
        ]) + &format!(
            "{CLEAR}  Live  best #9,285,410  finalized #9,285,408  8 peers  backfill 41%  in 1.4 MiB/s  out 120 KiB/s"
        )
    );
    assert_eq!(
        capture(terminal(), stall),
        lines(&[
            "{time}     Warning  best block unchanged for 60 s",
            &format!("                      peers       0, last peer left at {}", at(LEFT)),
            &format!("                      last block  #9,285,452 at {}", at(LAST)),
            "                      external    no address discovered for /ip4/0.0.0.0/tcp/30333",
            "{time}   Connected  1 peer",
        ])
    );
    assert_eq!(
        capture(terminal(), fatal),
        lines(&[
            "{time}       Error  cannot open the store: /home/operator/.local/share/shukuzo/chains/finney/store is locked by process 4121",
            "                      exit status 1",
        ])
    );
    assert_eq!(
        capture(terminal(), interrupt),
        lines(&[
            "{time}    Stopping  interrupt received, Ctrl-C again stops now and closing resumes at next start",
            "{time}     Waiting  closing range #9,280,800 to #9,287,999  59 s left",
            "{time}     Stopped  store consistent at #9,285,610  uptime 40m55s",
        ])
    );
    assert_eq!(
        capture(terminal(), || {
            event::Ending::Crossed { set: 7, block: 4_589_686 }.emit();
        }),
        lines(&["{time}     Crossed  hard fork to set 7 at #4,589,686  the next start continues"])
    );
    assert_eq!(
        capture(terminal(), || {
            event::Ending::Stopping { signal: "terminate" }.emit();
            event::Ending::Stopped { block: None, uptime_ms: 61_000, running: Some("closing") }
                .emit();
        }),
        lines(&[
            "{time}    Stopping  terminate received, a second signal stops now and closing resumes at next start",
            "{time}     Stopped  store consistent  uptime 1m01s  closing still running",
        ])
    );
    assert_eq!(
        capture(terminal(), || {
            let error = std::io::Error::other("setrlimit refused");
            event::Warning::DescriptorError { error: &error, recommended: 10_000 }.emit();
        }),
        lines(&[
            "{time}     Warning  open-file limit below the recommended 10,000  setrlimit refused"
        ])
    );
    let discarded = || {
        let cause = std::io::Error::other("database file is empty");
        event::Warning::Discarded { path: "/data/store/executions/0", cause: &cause }.emit();
    };
    assert_eq!(
        capture(terminal(), discarded),
        lines(&[
            "{time}     Warning  execution checkpoint /data/store/executions/0 discarded  database file is empty  its blocks execute again"
        ])
    );
    assert_eq!(
        capture(Mode::Logfmt, discarded),
        lines(&[
            "2026-10-15T10:31:12.418Z WARN  Checkpoint discarded=/data/store/executions/0 cause=\"database file is empty\""
        ])
    );
    assert_eq!(
        capture(terminal(), restart),
        lines(&[
            "{time}     Shukuzo  0.1.0  Bittensor finney",
            &format!("{{time}}     Genesis  {GENESIS}"),
            "{time}  Recovering  the store as the last run left it",
            "{time}   Finishing  closing range #9,272,608 to #9,280,799",
            "{time}  Validating  executed ranges",
            &format!(
                "{{time}}        Data  {STORE}  1.4 GiB  best #9,285,610  finalized #9,285,608"
            ),
            "{time}     Resumed  closing range #9,280,800 to #9,287,999",
            "{time}   Connected  8 peers in 1.8 s",
            "{time}    Imported  22 blocks to #9,285,632 in 0.9 s",
            "{time}        Live  best #9,285,632  finalized #9,285,630",
        ])
    );
    let piped = || {
        live();
        stall();
    };
    assert_eq!(
        capture(Mode::Logfmt, piped),
        lines(&[
            &format!(
                "2026-10-15T10:31:12.418Z INFO  Imported block=9285402 hash={HASH} extrinsics=41 finalized=9285400"
            ),
            "2026-10-15T10:31:12.418Z INFO  Backfill percent=41 from=5120000 to=9285380 rate=2140 eta_ms=4320000",
            "2026-10-15T10:31:12.418Z INFO  Reorg block=9285410 hash=0x44e1000000000000000000000000000000000000000000000000000000aa03 replaces=0x90bd0000000000000000000000000000000000000000000000000000000071c2 ancestor=9285409",
            "2026-10-15T10:31:12.418Z INFO  Status phase=live best=9285410 finalized=9285408 peers=8 backfill=41 inbound=1468006 outbound=122880",
            "2026-10-15T10:31:12.418Z WARN  Stalled seconds=60 peers=0 last_peer_left=2026-10-15T10:38:57.000Z last_block=9285452 last_block_at=2026-10-15T10:39:02.000Z external=none listen=/ip4/0.0.0.0/tcp/30333",
            "2026-10-15T10:31:12.418Z INFO  Connected peers=1",
        ])
    );
    assert_eq!(
        capture(Mode::Journal, || {
            stall();
            fatal();
        }),
        lines(&[
            "<4>WARN  Stalled seconds=60 peers=0 last_peer_left=2026-10-15T10:38:57.000Z last_block=9285452 last_block_at=2026-10-15T10:39:02.000Z external=none listen=/ip4/0.0.0.0/tcp/30333",
            "<6>INFO  Connected peers=1",
            "<3>ERROR Failed error=\"cannot open the store: /home/operator/.local/share/shukuzo/chains/finney/store is locked by process 4121\" status=1",
        ])
    );
    assert_eq!(
        capture(Mode::Json, live).lines().next().unwrap(),
        format!(
            "{{\"time\":\"2026-10-15T10:31:12.418Z\",\"level\":\"INFO\",\"target\":\"shukuzo::import\",\"message\":\"Imported\",\"block\":9285402,\"hash\":\"{HASH}\",\"extrinsics\":41,\"finalized\":9285400}}"
        )
    );
}

#[test]
fn no_escape_reaches_a_non_terminal() {
    let emit = || {
        first_start();
        live();
        stall();
        tracing::warn!(target: "sc_network", peer = "\x1b[31mred card\x1b[0m\r\n", "\x1b[1mBold\x1b[0m line\r");
        tracing::event!(target: "sc_service", tracing::Level::ERROR, log.line = 283, "Essential task failed.");
        interrupt();
    };
    for mode in [Mode::Logfmt, Mode::Journal, Mode::Json, terminal()] {
        let written = capture(mode, emit);
        let written = match mode {
            // reason: a terminal's status line is redrawn in place; nothing else may be.
            Mode::Terminal { .. } => written.replace(CLEAR, ""),
            Mode::Logfmt | Mode::Journal | Mode::Json => written,
        };
        assert!(!written.contains(['\x1b', '\r']), "{mode:?}: {written:?}");
        assert!(written.ends_with('\n'), "{mode:?}: {written:?}");
        assert!(!written.contains("log.line") && !written.contains("283"), "{mode:?}: {written:?}");
        // reason: an escaped control character is escaped once.
        assert!(!written.contains("\\\\"), "{mode:?}: {written:?}");
        // reason: an SDK line names its crate, so lines at a widened filter tell their origins
        // apart.
        assert!(
            written.contains("sc_network") && written.contains("sc_service"),
            "{mode:?}: {written:?}"
        );
    }
    let written = capture(Mode::Terminal { colour: true }, stall);
    assert!(
        written.starts_with(&format!(
            "\x1b[2m{}\x1b[0m  \x1b[1;33m   Warning\x1b[0m  ",
            local(clock())
        )),
        "{written:?}"
    );
}

#[test]
fn pinned_status_fits_the_terminal() {
    fn narrow() -> usize {
        40
    }
    let status = || {
        event::Status::Live {
            best: 9_285_410,
            finalized: 9_285_408,
            peers: 8,
            backfill: None,
            inbound: None,
            outbound: None,
        }
        .emit();
    };
    let written = written(terminal(), narrow, || {
        status();
        status();
        event::Ending::Stopping { signal: "interrupt" }.emit();
        status();
    });
    let drawn: Vec<&str> = written.split(CLEAR).filter(|part| !part.is_empty()).collect();
    assert_eq!(drawn.len(), 2, "{written:?}");
    assert_eq!(drawn[0], "  Live  best #9,285,410  finalized #9,2\u{2026}");
    assert_eq!(drawn[0].chars().count(), 40);
    assert!(drawn[1].contains("Stopping"), "{written:?}");
    assert!(!drawn[1].contains("Live"), "{written:?}");
}

#[test]
fn nonterminal_heartbeat_keeps_its_boundary_when_the_clock_moves_backwards() {
    for mode in [Mode::Logfmt, Mode::Journal, Mode::Json] {
        let buffer = Buffer::default();
        let output = Output::new(mode, clock, wide, Box::new(buffer.clone()));
        let status = || crate::cli::logging::Record {
            level: tracing::Level::INFO,
            target: "shukuzo::status",
            message: "Status".into(),
            fields: vec![("phase", "live".into())],
            operator: true,
            colour: None,
            phrase: String::new(),
            status: true,
            last: false,
        };
        for (at, lines) in [
            (clock(), 1),
            (clock() + Duration::from_millis(59_999), 1),
            (clock() - Duration::from_secs(1), 1),
            (clock() + Duration::from_secs(60), 2),
            (clock() + Duration::from_secs(119), 2),
            (clock() + Duration::from_secs(120), 3),
        ] {
            output.write(&status(), at).unwrap();
            let bytes = buffer.0.lock();
            assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), lines);
        }
    }
}

#[test]
fn typed_events_keep_internal_fields_out_of_machine_output() {
    for mode in [Mode::Logfmt, Mode::Journal, Mode::Json] {
        let written = capture(mode, || {
            event::Ending::Query { status: "ready\n\x1b[31m" }.emit();
        });
        assert!(!written.contains("__operator"), "{written}");
        if matches!(mode, Mode::Json) {
            let object: serde_json::Value = serde_json::from_str(written.trim()).unwrap();
            assert_eq!(object["status"], "ready\n\x1b[31m");
            assert_eq!(object.as_object().unwrap().len(), 5);
        }
    }
}

#[test]
fn foreign_fields_cannot_classify_an_operator_event() {
    for mode in [terminal(), Mode::Logfmt, Mode::Journal, Mode::Json] {
        let written = capture(mode, || {
            tracing::info!(name: "shukuzo.status", target: "foreign", __operator = "ordinary", "Status");
        });
        assert!(written.contains("foreign"), "{written}");
        assert!(written.contains("__operator"), "{written}");
        assert!(!written.contains(CLEAR), "{written}");
    }
}

#[test]
fn typed_terminal_values_escape_input_and_forward_colour() {
    let event = event::Blocks::Imported {
        block: 1,
        hash: "0x1234567890abcdef\n\x1b[31m",
        extrinsics: None,
        finalized: 1,
    };
    let plain = event.to_string();
    let coloured = format!("{event:#}");
    assert!(!plain.contains('\n'));
    assert!(!plain.contains('\x1b'));
    assert!(coloured.contains(crate::cli::logging::DIM));
    assert_eq!(console::strip_ansi_codes(&coloured), plain);
    let query = event::Ending::Query { status: "a\nb\x1b" };
    assert_eq!(query.to_string(), "a\\nb\\u{1b}");
}

#[test]
fn typed_events_keep_native_target_and_level_filtering() {
    let buffer = Buffer::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new("off,shukuzo::query=info,shukuzo::node=error"))
        .with(Output::new(Mode::Json, clock, wide, Box::new(buffer.clone())));
    shukuzo_test_support::capture::scope(subscriber, || {
        event::Ending::Query { status: "ready" }.emit();
        event::Ending::Stopping { signal: "interrupt" }.emit();
        event::Ending::Failed { error: "disk full", status: 1 }.emit();
    });
    let bytes = buffer.0.lock();
    let written = core::str::from_utf8(&bytes).unwrap();
    let objects: Vec<serde_json::Value> =
        written.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    assert_eq!(objects.len(), 2);
    assert_eq!(objects[0]["message"], "Query");
    assert_eq!(objects[0]["target"], "shukuzo::query");
    assert_eq!(objects[1]["message"], "Failed");
    assert_eq!(objects[1]["level"], "ERROR");
}

/// The `--flight-external` warning states in every machine format, not only on a terminal, that
/// Flight SQL has no authentication and no encryption and that a proxy must provide both.
#[test]
fn flight_external_warning_names_the_proxy_in_every_format() {
    for mode in [Mode::Logfmt, Mode::Journal, Mode::Json] {
        let written = capture(mode, || {
            event::Serving::FlightSqlExternal { addresses: "0.0.0.0:8815" }.emit();
        });
        if matches!(mode, Mode::Json) {
            let object: serde_json::Value = serde_json::from_str(written.trim()).unwrap();
            assert_eq!(object["level"], "WARN", "{written}");
            assert_eq!(object["authentication"], "none", "{written}");
            assert_eq!(object["encryption"], "none", "{written}");
            assert_eq!(object["proxy"], "required", "{written}");
        } else {
            assert!(
                written.trim_end().ends_with(
                    "Flight SQL addresses=0.0.0.0:8815 authentication=none encryption=none \
                     proxy=required"
                ),
                "{written}"
            );
        }
    }
}

/// Refusing `--detailed-log-output` leaves SDK targets in logfmt and every event's target in JSON.
#[test]
fn native_formats_keep_targets_when_detailed_output_is_refused() {
    let refused = crate::cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        "chain.json",
        "--detailed-log-output",
    ])
    .unwrap_err()
    .to_string();
    assert_eq!(refused.lines().count(), 1, "{refused}");
    assert!(refused.starts_with("error: --detailed-log-output: refused; "), "{refused}");
    assert!(refused.contains("omit --detailed-log-output."), "{refused}");
    let emit = || {
        event::Ending::Query { status: "ready" }.emit();
        tracing::warn!(target: "sc_network", "Dropped");
    };
    let logfmt = written(Mode::Logfmt, wide, emit);
    let lines: Vec<&str> = logfmt.lines().collect();
    assert_eq!(lines.len(), 2, "{logfmt}");
    assert!(!lines[0].contains("target="), "{logfmt}");
    assert!(lines[1].ends_with("WARN  Dropped target=sc_network"), "{logfmt}");
    let json = written(Mode::Json, wide, emit);
    let targets: Vec<serde_json::Value> = json
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["target"].clone())
        .collect();
    assert_eq!(targets, ["shukuzo::query", "sc_network"], "{json}");
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test runs itself as a child process and hands the case and the logger's variables through the environment"
)]
fn logger_initialization_uses_directives_and_the_actual_journal_stream() {
    use std::os::unix::fs::MetadataExt as _;

    shukuzo_test_utils::process::alone(|| {
        const CASE: &str = "SHUKUZO_LOGGING_CASE";
        if let Some(case) = std::env::var_os(CASE) {
            let case = case.to_str().unwrap();
            let mut arguments = vec!["shukuzo", "--chain=chain.json"];
            if case == "command" {
                arguments.extend(["--log", ",shukuzo=debug,sc_network=error,"]);
            } else if case == "invalid_command" {
                arguments.extend(["--log", "shukuzo=invalid"]);
            } else if case == "json" {
                arguments.extend(["--log-format", "json"]);
            }
            let cli = crate::cli::Cli::try_from_iter(arguments).unwrap();
            let crate::cli::Subcommand::Run(run) = &cli.command else {
                panic!("run");
            };
            let initialized = crate::cli::logging::init(
                run.shared_params(),
                cli.log_format,
                std::env::var_os("RUST_LOG").as_deref(),
                std::env::var_os("NO_COLOR").as_deref(),
                std::env::var_os("JOURNAL_STREAM").as_deref(),
            );
            if case.starts_with("invalid_") {
                let error = initialized.expect_err("invalid log directive");
                assert_eq!(error.to_string(), "log filter directive shukuzo=invalid");
                return;
            }
            let _filter = initialized.unwrap();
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
        for case in [
            "default",
            "environment",
            "command",
            "invalid_environment",
            "invalid_command",
            "journal",
            "redirected",
            "json",
        ] {
            let path = directory.path().join(case);
            let stderr = std::fs::File::create(&path).unwrap();
            let metadata = stderr.metadata().unwrap();
            let mut process = Command::new(std::env::current_exe().unwrap());
            let _ = process
                .args(["--exact", name, "--nocapture", "--test-threads", "1"])
                .env(CASE, case)
                .env_remove("RUST_LOG")
                .env_remove("JOURNAL_STREAM")
                .env("NO_COLOR", "1")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(stderr);
            if matches!(case, "environment" | "command") {
                let _ = process.env("RUST_LOG", ",shukuzo=error,sc_network=info,");
            } else if case == "invalid_environment" {
                let _ = process.env("RUST_LOG", "shukuzo=invalid");
            }
            if matches!(case, "journal" | "json") {
                let _ =
                    process.env("JOURNAL_STREAM", format!("{}:{}", metadata.dev(), metadata.ino()));
            } else if case == "redirected" {
                let _ = process.env("JOURNAL_STREAM", "0:0");
            }
            let mut child = process.spawn().unwrap();
            let status =
                shukuzo_test_utils::wait::exit(&mut child, shukuzo_test_utils::wait::ANSWER);
            let text = std::fs::read_to_string(&path).unwrap();
            assert!(status.success(), "{case}: {status}: {text}");
            if case.starts_with("invalid_") {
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
                match case {
                    "journal" => assert!(line.starts_with('<'), "{line}"),
                    "json" => {
                        let value: serde_json::Value = serde_json::from_str(line).unwrap();
                        assert!(value["message"].as_str().unwrap().starts_with("logging_"));
                    }
                    _ => {
                        let (time, _) = line.split_once(' ').unwrap();
                        assert!(DateTime::parse_from_rfc3339(time).is_ok(), "{case}: {line}");
                        assert!(time.ends_with('Z'), "{case}: {line}");
                    }
                }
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
    use nix::fcntl::{FcntlArg, FdFlag, OFlag, fcntl};
    use std::io::{IsTerminal as _, Read as _};

    shukuzo_test_utils::process::alone(|| {
        const CASE: &str = "SHUKUZO_LOGGING_TERMINAL";
        if std::env::var_os(CASE).is_some() {
            assert!(std::io::stderr().is_terminal());
            let cli = crate::cli::Cli::try_from_iter(["shukuzo", "--chain=chain.json"]).unwrap();
            let crate::cli::Subcommand::Run(run) = &cli.command else {
                panic!("run");
            };
            let _filter = crate::cli::logging::init(
                run.shared_params(),
                None,
                std::env::var_os("RUST_LOG").as_deref(),
                std::env::var_os("NO_COLOR").as_deref(),
                std::env::var_os("JOURNAL_STREAM").as_deref(),
            )
            .unwrap();
            tracing::error!(target: "shukuzo", "terminal_colour");
            return;
        }

        let thread = std::thread::current();
        let name = thread.name().unwrap();
        for no_color in [None, Some(""), Some("1")] {
            let terminal = nix::pty::openpty(None, None).unwrap();
            for descriptor in [&terminal.master, &terminal.slave] {
                let _ = fcntl(descriptor, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).unwrap();
            }
            let _ = fcntl(&terminal.master, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).unwrap();
            let mut process = Command::new(std::env::current_exe().unwrap());
            let _ = process
                .args(["--exact", name, "--nocapture", "--test-threads", "1"])
                .env(CASE, "child")
                .env("TERM", "xterm-256color")
                .env_remove("RUST_LOG")
                .env_remove("JOURNAL_STREAM")
                .env_remove("NO_COLOR")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::from(terminal.slave));
            if let Some(value) = no_color {
                let _ = process.env("NO_COLOR", value);
            }
            let mut child = process.spawn().unwrap();
            drop(process);
            let status =
                shukuzo_test_utils::wait::exit(&mut child, shukuzo_test_utils::wait::ANSWER);
            let mut written = String::new();
            let read = std::fs::File::from(terminal.master).read_to_string(&mut written);
            match read {
                Ok(_) => {}
                // reason: Linux returns EIO on a pseudo-terminal master after its last slave closes.
                Err(error) => assert_eq!(error.raw_os_error(), Some(Errno::EIO as i32)),
            }
            assert!(status.success(), "{no_color:?}: {status}: {written}");
            let line = written.lines().find(|line| line.contains("terminal_colour")).unwrap();
            let colour = no_color.is_none_or(str::is_empty);
            assert_eq!(line.contains("\x1b[1;31m"), colour, "{no_color:?}: {line}");
            assert_eq!(line.contains('\u{1b}'), colour, "{no_color:?}: {line}");
        }
    });
}
