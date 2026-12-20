use core::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::RpcModule;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use serde::{Deserialize, Serialize};
use sp_core::H256;
use tokio::sync::watch;

use crate::cli::logging;
use crate::informant::{Moment, Status, WarpStep};
use crate::warp::Warping;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Phase {
    Warp,
    Headers,
    History,
    Sync,
    Waiting,
    Live,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
struct History {
    from: u32,
    to: u32,
    gap: Option<u32>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct Warp {
    step: WarpStep,
    target: Option<u32>,
    bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
struct Executing {
    block: u32,
    elapsed_ms: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct Response {
    name: String,
    version: String,
    uptime_ms: u64,
    age_ms: u64,
    best: u32,
    best_hash: H256,
    finalized: u32,
    finalized_hash: H256,
    genesis_hash: H256,
    peers: u32,
    target: Option<u32>,
    rate: Option<f64>,
    phase: Phase,
    warp: Option<Warp>,
    waiting: Option<u32>,
    reason: Option<String>,
    executing: Option<Executing>,
    drained: u32,
    applied: u32,
    history: Option<History>,
}

fn warp_progress(warp: &Warping) -> Option<Warp> {
    let step = crate::informant::warping(warp)?;
    let (target, bytes) = match warp {
        Warping::Receiving { number, bytes, hash: _ } => (Some(*number), Some(*bytes)),
        Warping::Waiting { number, hash: _ } | Warping::Importing { number, hash: _ } => {
            (Some(*number), None)
        }
        Warping::Proving(_)
        | Warping::Unproven
        | Warping::Headers { to: _, next: _ }
        | Warping::History(_) => (None, None),
    };
    Some(Warp { step, target, bytes })
}

impl Response {
    pub(crate) fn render(&self, uri: &url::Url) -> String {
        format!(
            "{} {}  running {}  observed {} ago\n\n\
             Chain     best #{}  finalized #{}  {}\n\
             Store     drained #{}  applied #{}\n\
             {}\
             {}\n\
             {}\
             Serving   RPC {}\n",
            self.name.escape_debug(),
            self.version.escape_debug(),
            logging::duration(self.uptime_ms),
            logging::duration(self.age_ms),
            logging::grouped(self.best),
            logging::grouped(self.finalized),
            logging::counted(u64::from(self.peers), "peer"),
            logging::grouped(self.drained),
            logging::grouped(self.applied),
            self.history(),
            self.progress(),
            self.activity(),
            uri,
        )
    }

    fn capture(status: &Status, at: Instant) -> Self {
        let info = &status.store.info;
        let warp = status.warp.as_ref().and_then(warp_progress);
        Self {
            name: String::from(crate::cli::NAME),
            version: String::from(crate::cli::version()),
            uptime_ms: crate::informant::millis(at, status.started.instant),
            age_ms: crate::informant::millis(at, status.at.instant),
            best: info.best_number,
            best_hash: info.best_hash,
            finalized: info.finalized_number,
            finalized_hash: info.finalized_hash,
            genesis_hash: info.genesis_hash,
            peers: status.sync.num_peers,
            target: status.target(),
            rate: status.rate,
            phase: status.stage().phase(),
            warp,
            waiting: status.waiting,
            reason: status.reason(),
            executing: status.executing.map(|(block, since)| Executing {
                block,
                elapsed_ms: crate::informant::millis(at, since),
            }),
            drained: status.store.drained,
            applied: status.store.applied,
            history: status.store.history.map(|history| History {
                from: history.from,
                to: history.to,
                gap: history.gap,
            }),
        }
    }

    fn history(&self) -> String {
        let mut lines = String::new();
        if let Some(History { from, to, gap }) = self.history {
            write!(
                lines,
                "History   states #{} to #{}, ",
                logging::grouped(from),
                logging::grouped(to)
            )
            .expect("a String accepts every write");
            match gap {
                Some(gap) => writeln!(lines, "gap from #{}", logging::grouped(gap)),
                None => writeln!(lines, "complete"),
            }
            .expect("a String accepts every write");
        }
        lines
    }

    /// The active head execution line, present only while a head block executes.
    fn activity(&self) -> String {
        match self.executing {
            Some(Executing { block, elapsed_ms }) => {
                format!(
                    "Active    executing #{} ({})\n",
                    logging::grouped(block),
                    logging::duration(elapsed_ms)
                )
            }
            None => String::new(),
        }
    }

    /// The sync line with any active warp, target, rate or wait reason.
    fn progress(&self) -> String {
        let phase = match self.phase {
            Phase::Warp => "warp",
            Phase::Headers => "headers",
            Phase::History => "history",
            Phase::Sync => "sync",
            Phase::Waiting => "waiting",
            Phase::Live => "live",
        };
        let mut progress = format!("Sync      {phase}");
        if let Some(warp) = &self.warp {
            write!(progress, "  {}", warp.step.as_str()).expect("a String accepts every write");
            if let Some(target) = warp.target {
                write!(progress, " #{}", logging::grouped(target))
                    .expect("a String accepts every write");
            }
            if let Some(received) = warp.bytes {
                write!(progress, "  {}", logging::size(received))
                    .expect("a String accepts every write");
            }
        }
        if let Some(target) = self.target {
            write!(
                progress,
                "  target #{}  {} remaining",
                logging::grouped(target),
                logging::counted(u64::from(target.saturating_sub(self.best)), "block")
            )
            .expect("a String accepts every write");
        }
        if let Some(rate) = self.rate {
            write!(progress, "  {} blocks/s", logging::event::rate(rate))
                .expect("a String accepts every write");
        }
        if let Some(reason) = &self.reason {
            write!(progress, "  {}", reason.escape_debug()).expect("a String accepts every write");
        }
        progress
    }
}

/// Captures the initial status before the informant's first tick so `shukuzo_status` never waits.
pub(crate) fn initial_status(
    trigger: crate::informant::Trigger,
    started: &Moment,
    store: &shukuzo_store::Store,
) -> Arc<Status> {
    Arc::new(Status {
        trigger,
        at: *started,
        started: *started,
        store: shukuzo_store::metrics::Status::capture(store),
        ready_transactions: 0,
        sync: sc_network_sync::SyncStatus {
            state: sc_network_sync::SyncState::Idle,
            best_seen_block: None,
            num_peers: 0,
            queued_blocks: 0,
            state_sync: None,
            warp_sync: None,
        },
        warp: None,
        waiting: None,
        counts: crate::backfill::Counts::default(),
        executing: None,
        announced: None,
        disconnects: (0, None),
        rate: None,
    })
}

enum StatusError {
    Params(Box<ErrorObjectOwned>),
    Unavailable,
}

impl From<StatusError> for ErrorObjectOwned {
    fn from(error: StatusError) -> Self {
        match error {
            StatusError::Params(inner) => *inner,
            StatusError::Unavailable => Self::owned(-32000, "status publisher ended", None::<()>),
        }
    }
}

pub(crate) fn module(
    status: watch::Receiver<Option<Arc<Status>>>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(status);
    let _ = module.register_method("shukuzo_status", |params, source, _| {
        let _: Option<[(); 0]> =
            params.parse().map_err(|error| StatusError::Params(Box::new(error)))?;
        let published = source.borrow();
        let Some(current) = published.as_ref() else { return Err(StatusError::Unavailable) };
        Ok::<_, StatusError>(Response::capture(current, Moment::now().instant))
    })?;
    Ok(module.remove_context())
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use sc_network_sync::{SyncState, SyncStatus, WarpSyncPhase};
    use shukuzo_store::chain::Request;
    use shukuzo_store::{Store, metrics};
    use shukuzo_test_support::{history, spec};
    use sp_core::H256;

    use crate::informant::rpc::{Response, module};
    use crate::informant::{Moment, Status};
    use crate::warp::Warping;

    fn sample_status(store: &Store, at: &Moment, warp: Option<Warping>) -> Status {
        Status {
            at: *at,
            started: *at,
            store: metrics::Status::capture(store),
            ready_transactions: 0,
            sync: SyncStatus {
                state: SyncState::Idle,
                best_seen_block: None,
                num_peers: 1,
                queued_blocks: 0,
                state_sync: None,
                warp_sync: None,
            },
            warp,
            waiting: None,
            counts: crate::backfill::Counts::default(),
            executing: None,
            announced: None,
            disconnects: (0, None),
            rate: None,
            trigger: crate::informant::Trigger::Peers,
        }
    }

    #[test]
    fn rpc_status_keeps_active_warp_steps() {
        let (_directory, store, _) = crate::tests::closing_store();
        let at = Moment::now();
        let warp_response =
            |warp| Response::capture(&sample_status(&store, &at, Some(warp)), at.instant);
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        let target = Some(8_867_448);
        for (warp, step, target, bytes, line) in [
            (
                Warping::Waiting { number: 8_867_448, hash: H256::repeat_byte(7) },
                "waiting",
                target,
                None,
                "Sync      warp  waiting for peers serving state #8,867,448",
            ),
            (
                Warping::Unproven,
                "unproven",
                None,
                None,
                "Sync      warp  waiting for a peer that proves finality",
            ),
            (
                Warping::Receiving {
                    number: 8_867_448,
                    hash: H256::repeat_byte(7),
                    bytes: 1 << 20,
                },
                "receiving",
                target,
                Some(1 << 20),
                "Sync      warp  downloading state #8,867,448  1.0 MiB",
            ),
            (
                Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: 3 }),
                "awaiting_peers",
                None,
                None,
                "Sync      warp  waiting for peers",
            ),
            (
                Warping::Proving(WarpSyncPhase::DownloadingWarpProofs),
                "downloading_warp_proofs",
                None,
                None,
                "Sync      warp  downloading finality proofs",
            ),
            (
                Warping::Proving(WarpSyncPhase::DownloadingTargetBlock),
                "downloading_target_block",
                None,
                None,
                "Sync      warp  downloading the target block",
            ),
            (
                Warping::Importing { number: 8_867_448, hash: H256::repeat_byte(7) },
                "importing",
                target,
                None,
                "Sync      warp  importing state #8,867,448",
            ),
        ] {
            let response = warp_response(warp);
            let value = serde_json::to_value(&response).unwrap();
            assert_eq!(value["phase"], "warp");
            assert_eq!(value["peers"], 1);
            assert!(value["waiting"].is_null());
            assert_eq!(
                value["warp"],
                serde_json::json!({
                    "step": step, "target": target, "bytes": bytes,
                })
            );
            assert!(response.render(&uri).lines().any(|actual| actual == line));
        }
        for phase in [
            WarpSyncPhase::DownloadingState,
            WarpSyncPhase::ImportingState,
            WarpSyncPhase::DownloadingBlocks(8_867_448),
            WarpSyncPhase::Complete,
        ] {
            let response = warp_response(Warping::Proving(phase));
            let value = serde_json::to_value(&response).unwrap();
            assert_eq!(value["phase"], "live");
            assert!(value["warp"].is_null());
        }
    }

    #[test]
    fn status_names_the_history_gap_after_warp() {
        let initial = crate::tests::chain(&[spec::small_genesis()]);
        let headers =
            history::chain(1, initial.genesis().hash(), [initial.genesis().state_root; 4]);
        let (chain, storage) = Request::try_new(
            &spec::small(&[spec::fork(1, (headers[3].hash(), 4))]),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = shukuzo_store::testing::open(
            directory.path(),
            chain,
            Some(shukuzo_store::pruning::Pruning { states: None, blocks: None }),
            shukuzo_store::sync::testing::observed,
        );
        let observe = || {
            let at = Moment::now();
            let mut status = sample_status(&store, &at, None);
            status.sync.num_peers = 0;
            Response::capture(&status, at.instant)
        };
        let empty = observe();
        let target = store.authority_set().advance(&headers[3..4], None).unwrap().unwrap();
        let rows = shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1);
        shukuzo_store::testing::bootstrap(&store, rows, &target);
        assert_eq!(store.window().start, 0);
        let warped = observe();
        assert_eq!(
            serde_json::to_value(&warped).unwrap()["history"],
            serde_json::json!({ "from": 0, "to": 4, "gap": 0 })
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        assert!(
            warped
                .render(&uri)
                .lines()
                .any(|line| line == "History   states #0 to #4, gap from #0")
        );
        assert!(serde_json::to_value(&empty).unwrap()["history"].is_null());
        assert!(!empty.render(&uri).contains("History"));
    }

    #[test]
    fn response_tolerates_unknown_fields_and_live_times() {
        let (_directory, store, _) = crate::tests::closing_store();
        let started = Moment::now();
        let mut status = sample_status(&store, &started, None);
        status.at = Moment {
            instant: started.instant + Duration::from_secs(10),
            wall: started.wall + Duration::from_secs(10),
        };
        status.announced = Some(100);
        status.sync.state = SyncState::Downloading { target: 100 };
        status.rate = Some(0.25);
        status.executing = Some((1, started.instant + Duration::from_secs(8)));
        status.store.held =
            Some(shukuzo_store::ImportHold::Branch(shukuzo_store::BelowCommitted {
                block: 9,
                branch: 8,
                committed: 10,
            }));
        let request_at = started.instant + Duration::from_secs(13);
        let mut response = Response::capture(&status, request_at);
        let mut value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["uptime_ms"], 13_000);
        assert_eq!(value["age_ms"], 3_000);
        assert_eq!(value["phase"], "sync");
        assert_eq!(value["rate"], 0.25);
        assert_eq!(value.get("eta_ms"), None);
        assert_eq!(value.get("validated"), None);
        assert_eq!(value.get("refused"), None);
        assert_eq!(value["executing"], serde_json::json!({ "block": 1, "elapsed_ms": 5_000 }));
        assert!(
            value["reason"].as_str().unwrap().contains("#9 branches at #8 below committed #10")
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        let rendered = response.render(&uri);
        assert!(
            rendered.lines().any(|line| line == "Store     drained #0  applied #0"),
            "{rendered}"
        );
        assert!(
            rendered.lines().any(|line| line == "Active    executing #1 (5.0 s)"),
            "{rendered}"
        );
        assert!(
            rendered.lines().any(|line| {
                line.starts_with("Sync      sync")
                    && line.contains("0.25 blocks/s")
                    && line.contains("  #9 branches at #8 below committed #10")
            }),
            "{rendered}"
        );

        response.rate = Some(3172.0);
        assert!(response.progress().contains("3,172 blocks/s"));
        let _ = value
            .as_object_mut()
            .unwrap()
            .insert(String::from("future_field"), serde_json::json!(123));
        let decoded: Response = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.uptime_ms, 13_000);
    }

    #[test]
    fn held_store_without_sync_reports_waiting_phase() {
        let (_directory, store, _) = crate::tests::closing_store();
        let at = Moment::now();
        let mut status = sample_status(&store, &at, None);
        status.store.held =
            Some(shukuzo_store::ImportHold::Branch(shukuzo_store::BelowCommitted {
                block: 9,
                branch: 8,
                committed: 10,
            }));
        let response = Response::capture(&status, at.instant);
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["phase"], "waiting");
        assert!(
            value["reason"].as_str().unwrap().contains("#9 branches at #8 below committed #10")
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        assert!(
            response
                .render(&uri)
                .lines()
                .any(|line| line.starts_with("Sync      waiting  #9 branches at #8"))
        );
    }

    #[test]
    fn sync_rate_excludes_the_warp_target_jump() {
        let (_directory, store, _) = crate::tests::closing_store();
        let mut at = Moment::now();
        let mut informant = crate::informant::Informant::new(at.instant);
        for (best, warp, rate) in
            [(0, Some(Warping::Unproven), None), (100, None, None), (105, None, Some(1.0))]
        {
            at.instant += Duration::from_secs(5);
            let mut status = sample_status(&store, &at, warp);
            status.store.info.best_number = best;
            status.sync.state = SyncState::Downloading { target: 200 };
            status.announced = Some(200);
            let written = crate::cli::logging::tests::capture(|| {
                informant.observed(&mut status, || (Vec::new(), Vec::new()));
            });
            assert_eq!(Response::capture(&status, at.instant).rate, rate);
            assert_eq!(written.contains(" blocks/s"), rate.is_some(), "{written}");
        }
    }

    #[test]
    fn log_and_rpc_share_one_phase_and_derived_sync_rate() {
        let started = Moment::now().instant;
        let (_directory, store, _) = crate::tests::closing_store();
        let hold = shukuzo_store::ImportHold::Branch(shukuzo_store::BelowCommitted {
            block: 9,
            branch: 8,
            committed: 10,
        });
        let tick = |at, best, target, peers, warp: Option<Warping>, waiting, held| {
            let mut status = sample_status(
                &store,
                &Moment { instant: at, wall: std::time::SystemTime::UNIX_EPOCH },
                warp,
            );
            status.store.info.best_number = best;
            status.store.info.finalized_number = best.saturating_sub(2);
            status.store.held = held;
            status.announced = target;
            status.sync.num_peers = peers;
            status.waiting = waiting;
            if let Some(target) = target
                && status.warp.is_none()
            {
                status.sync.state = SyncState::Downloading { target };
            }
            status
        };
        for (case, target, peers, warp, waiting, held, expected) in [
            ("warp", Some(200), 1, Some(Warping::Unproven), None, None, "warp"),
            ("sync", Some(200), 1, None, None, None, "sync"),
            ("held", None, 1, None, None, Some(hold), "waiting"),
            ("no peers", None, 0, None, None, None, "waiting"),
            ("backfill wait", None, 1, None, Some(50), None, "waiting"),
            ("live", None, 1, None, None, None, "live"),
        ] {
            let mut informant = crate::informant::Informant::new(started);
            let mut first = tick(started, 100, target, peers, warp.clone(), waiting, held.clone());
            let _ = crate::cli::logging::tests::capture(|| {
                informant.observed(&mut first, || (Vec::new(), Vec::new()));
            });
            let at = started + Duration::from_secs(if expected == "live" { 60 } else { 10 });
            let mut second = tick(at, 105, target, peers, warp, waiting, held);
            if expected == "live" {
                second.announced = Some(106);
            }
            let written = crate::cli::logging::tests::capture(|| {
                informant.observed(&mut second, || (Vec::new(), Vec::new()));
            });
            let line = written.trim();
            let response = Response::capture(&second, at);
            let rpc = serde_json::to_value(&response).unwrap();
            let prefix = match expected {
                "warp" => "Waiting for a peer that proves finality",
                "sync" => "Syncing #105 of #200",
                "live" => "Live #105",
                _ => "Waiting at #105",
            };
            assert!(line.starts_with(prefix), "{case}: {written}");
            assert_eq!(rpc["phase"], expected, "{case}: {rpc}");
            assert_eq!(rpc.get("eta_ms"), None, "{case}: {rpc}");
            if expected == "live" {
                assert_eq!(rpc["target"], 106);
                assert!(response.progress().contains("1 block remaining"));
            }
            if expected == "sync" {
                assert_eq!(rpc["rate"], 0.5, "{case}: {rpc}");
                assert!(line.ends_with("0.50 blocks/s"), "{written}");
            } else {
                assert!(rpc["rate"].is_null(), "{case}: {rpc}");
            }
            if expected == "waiting" {
                let reason = rpc["reason"].as_str().unwrap();
                assert!(line.ends_with(reason), "{case}: {written}");
            } else {
                assert!(rpc["reason"].is_null(), "{case}: {rpc}");
            }
        }
    }

    #[tokio::test]
    async fn ended_publisher_completes_an_unavailable_status() {
        let (published, source) = tokio::sync::watch::channel(None);
        let rpc = module(source).unwrap();
        drop(published);
        let (reply, _) = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            rpc.raw_json_request(
                r#"{"jsonrpc":"2.0","id":1,"method":"shukuzo_status","params":[]}"#,
                1,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let reply: serde_json::Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["error"]["code"], -32000);
        assert_eq!(reply["error"]["message"], "status publisher ended");
    }
}
