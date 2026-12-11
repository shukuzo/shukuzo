use core::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::RpcModule;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use serde::{Deserialize, Serialize};
use sp_core::H256;
use tokio::sync::watch;

use crate::cli::logging::{counted, duration, grouped, size};
use crate::informant::{Moment, Status, WarpStep, millis, warping};
use crate::warp::Warping;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Phase {
    Warp,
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
    percent: Option<u32>,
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
    remaining: Option<u32>,
    rate: Option<f64>,
    eta_ms: Option<u64>,
    phase: Phase,
    warp: Option<Warp>,
    waiting: Option<u32>,
    reason: Option<String>,
    executing: Option<Executing>,
    drained: u32,
    applied: u32,
    validated: Option<u32>,
    history: Option<History>,
    refused: Option<u32>,
}

fn warp_progress(warp: &Warping) -> Option<Warp> {
    let (step, progress) = warping(Some(warp))?;
    Some(Warp {
        step,
        target: match warp {
            Warping::Receiving { number, hash: _, progress: _ }
            | Warping::Waiting { number, hash: _ }
            | Warping::Importing { number, hash: _ } => Some(*number),
            Warping::Proving(_) | Warping::Unproven => None,
        },
        percent: progress.map(|progress| progress.percent),
        bytes: progress.map(|progress| progress.bytes),
    })
}

impl Response {
    fn capture(status: &Status, at: Instant) -> Self {
        let info = &status.store.info;
        let target = status.target();
        let warp = status.warp.as_ref().and_then(warp_progress);
        Self {
            name: String::from(crate::cli::NAME),
            version: String::from(crate::cli::version()),
            uptime_ms: millis(at, status.started.instant),
            age_ms: millis(at, status.at.instant),
            best: info.best_number,
            best_hash: info.best_hash,
            finalized: info.finalized_number,
            finalized_hash: info.finalized_hash,
            genesis_hash: info.genesis_hash,
            peers: status.sync.num_peers,
            target,
            remaining: target.map(|target| target - info.best_number),
            rate: status.rate,
            eta_ms: status.eta_ms,
            phase: status.stage().phase(),
            warp,
            waiting: status.waiting,
            reason: status.reason(),
            executing: status
                .executing
                .map(|(block, since)| Executing { block, elapsed_ms: millis(at, since) }),
            drained: status.store.drained,
            applied: status.store.applied,
            validated: status.store.validated,
            history: status.store.history.map(|history| History {
                from: history.from,
                to: history.to,
                gap: history.gap,
            }),
            refused: status
                .execution
                .as_ref()
                .and_then(|status| status.slots.refused.iter().map(|refusal| refusal.block).min()),
        }
    }

    /// The history line and a refused execution's, each present only with its fact.
    fn history(&self) -> String {
        let mut lines = String::new();
        if let Some(History { from, to, gap }) = self.history {
            write!(lines, "History   states #{} to #{}, ", grouped(from), grouped(to))
                .expect("a String accepts every write");
            match gap {
                Some(gap) => writeln!(lines, "gap from #{}", grouped(gap)),
                None => writeln!(lines, "complete"),
            }
            .expect("a String accepts every write");
        }
        if let Some(block) = self.refused {
            writeln!(lines, "Refused   execution at #{}; a restart retries it", grouped(block))
                .expect("a String accepts every write");
        }
        lines
    }

    /// The active head execution line, present only while a head block executes.
    fn activity(&self) -> String {
        match self.executing {
            Some(Executing { block, elapsed_ms }) => {
                format!("Active    executing #{} ({})\n", grouped(block), duration(elapsed_ms))
            }
            None => String::new(),
        }
    }

    /// The sync line with any active warp, target, rate, ETA or wait reason.
    fn progress(&self) -> String {
        let phase = match self.phase {
            Phase::Warp => "warp",
            Phase::Sync => "sync",
            Phase::Waiting => "waiting",
            Phase::Live => "live",
        };
        let mut progress = format!("Sync      {phase}");
        if let Some(warp) = &self.warp {
            write!(progress, "  {}", warp.step.as_str()).expect("a String accepts every write");
            if let Some(target) = warp.target {
                write!(progress, "  state #{}", grouped(target))
                    .expect("a String accepts every write");
            }
            if let Some(percent) = warp.percent {
                write!(progress, "  {percent}%").expect("a String accepts every write");
            }
            if let Some(received) = warp.bytes {
                write!(progress, "  {}", size(received)).expect("a String accepts every write");
            }
        }
        if let Some(target) = self.target {
            write!(progress, "  target #{}", grouped(target))
                .expect("a String accepts every write");
        }
        if let Some(remaining) = self.remaining {
            write!(progress, "  {} remaining", counted(u64::from(remaining), "block"))
                .expect("a String accepts every write");
        }
        if let Some(rate) = self.rate {
            write!(progress, "  {rate:.2} blk/s").expect("a String accepts every write");
        }
        if let Some(eta_ms) = self.eta_ms {
            write!(progress, "  ETA {}", duration(eta_ms)).expect("a String accepts every write");
        }
        if let Some(reason) = &self.reason {
            write!(progress, "  {}", reason.escape_debug()).expect("a String accepts every write");
        }
        progress
    }

    pub(crate) fn render(&self, uri: &url::Url) -> String {
        let mut store = format!(
            "Store     drained #{}  applied #{}",
            grouped(self.drained),
            grouped(self.applied)
        );
        if let Some(validated) = self.validated {
            write!(store, "  validated #{}", grouped(validated))
                .expect("a String accepts every write");
        }
        format!(
            "{} {}  running {}  observed {} ago\n\n\
             Chain     best #{}  finalized #{}  {}\n\
             {}\n\
             {}\
             {}\n\
             {}\
             Serving   RPC {}\n",
            self.name.escape_debug(),
            self.version.escape_debug(),
            duration(self.uptime_ms),
            duration(self.age_ms),
            grouped(self.best),
            grouped(self.finalized),
            counted(u64::from(self.peers), "peer"),
            store,
            self.history(),
            self.progress(),
            self.activity(),
            uri,
        )
    }
}

pub(crate) fn module(
    status: watch::Receiver<Option<Arc<Status>>>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(status);
    let _ = module.register_async_method("shukuzo_status", async |params, source, _| {
        let _: Option<[(); 0]> = params.parse()?;
        let mut source = source.as_ref().clone();
        let Ok(published) = source.wait_for(Option::is_some).await else {
            return Err(ErrorObjectOwned::owned(-32000, "status publisher ended", None::<()>));
        };
        // reason: wait_for returned only after the publisher supplied Some.
        let current = published.as_ref().expect("the publisher supplied a status");
        Ok::<_, ErrorObjectOwned>(Response::capture(current, Moment::now().instant))
    })?;
    Ok(module.remove_context())
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use sc_network::service::traits::NetworkStatus;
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
            network: NetworkStatus {
                num_connected_peers: 1,
                total_bytes_inbound: 0,
                total_bytes_outbound: 0,
            },
            warp,
            waiting: None,
            counts: crate::backfill::Counts::default(),
            execution: None,
            executing: None,
            announced: None,
            disconnects: (0, None),
            rate: None,
            eta_ms: None,
        }
    }

    fn warp_response(warp: Warping) -> Response {
        let (_directory, store, _) = crate::tests::closing_store();
        let at = Moment::now();
        Response::capture(&sample_status(&store, &at, Some(warp)), at.instant)
    }

    #[test]
    fn rpc_status_names_the_unserved_warp_state_with_a_connected_peer() {
        let response =
            warp_response(Warping::Waiting { number: 8_867_448, hash: H256::repeat_byte(7) });
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["phase"], "warp");
        assert_eq!(value["peers"], 1);
        assert!(value["waiting"].is_null());
        assert_eq!(
            value["warp"],
            serde_json::json!({
                "step": "waiting", "target": 8_867_448, "percent": null, "bytes": null,
            })
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        assert!(response.render(&uri).lines().any(|line| {
            line == "Sync      warp  waiting for peers serving state  state #8,867,448"
        }));
    }

    #[test]
    fn rpc_status_names_unproven_finality_with_a_connected_peer() {
        let response = warp_response(Warping::Unproven);
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["phase"], "warp");
        assert_eq!(value["peers"], 1);
        assert!(value["waiting"].is_null());
        assert_eq!(
            value["warp"],
            serde_json::json!({
                "step": "unproven", "target": null, "percent": null, "bytes": null,
            })
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        assert!(
            response
                .render(&uri)
                .lines()
                .any(|line| { line == "Sync      warp  waiting for a peer that proves finality" })
        );
    }

    #[test]
    fn rpc_status_keeps_active_warp_steps() {
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        for (warp, step, target, line) in [
            (
                Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: 3 }),
                "awaiting_peers",
                None,
                "Sync      warp  waiting for peers",
            ),
            (
                Warping::Proving(WarpSyncPhase::DownloadingWarpProofs),
                "downloading_warp_proofs",
                None,
                "Sync      warp  downloading finality proofs",
            ),
            (
                Warping::Proving(WarpSyncPhase::DownloadingTargetBlock),
                "downloading_target_block",
                None,
                "Sync      warp  downloading the target block",
            ),
            (
                Warping::Importing { number: 8_867_448, hash: H256::repeat_byte(7) },
                "importing",
                Some(8_867_448),
                "Sync      warp  importing state  state #8,867,448",
            ),
        ] {
            let response = warp_response(warp);
            let value = serde_json::to_value(&response).unwrap();
            assert_eq!(value["phase"], "warp");
            assert_eq!(
                value["warp"],
                serde_json::json!({
                    "step": step, "target": target, "percent": null, "bytes": null,
                })
            );
            assert!(response.render(&uri).lines().any(|actual| actual == line));
        }
    }

    #[test]
    fn rpc_status_keeps_warp_state_progress() {
        let response = warp_response(Warping::Receiving {
            number: 8_867_448,
            hash: H256::repeat_byte(7),
            progress: crate::execution::state::Progress { percent: 61, bytes: 1 << 20 },
        });
        let value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["phase"], "warp");
        assert_eq!(
            value["warp"],
            serde_json::json!({
                "step": "receiving", "target": 8_867_448, "percent": 61, "bytes": 1 << 20,
            })
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        assert!(response.render(&uri).lines().any(|line| {
            line == "Sync      warp  downloading state  state #8,867,448  61%  1.0 MiB"
        }));
    }

    #[test]
    fn rpc_status_ends_warp_when_sdk_proof_stage_finishes() {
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
        let (chain, storage) = Request::new(
            &spec::small(&[spec::fork(1, (headers[3].hash(), 4))]),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(shukuzo_store::pruning::Pruning { states: None, blocks: None }),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: crate::tests::pools(),
                budgets: shukuzo_store::Budgets { cache_bytes: crate::service::CACHE_BYTES },
            },
            None,
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let observe = || {
            let at = Moment::now();
            let mut status = sample_status(&store, &at, None);
            status.sync.num_peers = 0;
            status.network.num_connected_peers = 0;
            Response::capture(&status, at.instant)
        };
        let empty = observe();
        let target = store.authority_set().advance(&headers[3..4], None).unwrap().unwrap();
        let _ = store
            .bootstrap(
                shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1).map(Ok),
                &target,
                None,
            )
            .unwrap();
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
        status.rate = Some(0.25);
        status.eta_ms = Some(400_000);
        status.store.validated = Some(42);
        status.executing = Some((1, started.instant + Duration::from_secs(8)));
        status.store.held =
            Some(shukuzo_store::ImportHold::Branch(shukuzo_store::BelowCommitted {
                block: 9,
                branch: 8,
                committed: 10,
            }));
        let request_at = started.instant + Duration::from_secs(13);
        let response = Response::capture(&status, request_at);
        let mut value = serde_json::to_value(&response).unwrap();
        assert_eq!(value["uptime_ms"], 13_000);
        assert_eq!(value["age_ms"], 3_000);
        assert_eq!(value["phase"], "sync");
        assert_eq!(value["rate"], 0.25);
        assert_eq!(value["eta_ms"], 400_000);
        assert_eq!(value["validated"], 42);
        assert_eq!(value["executing"], serde_json::json!({ "block": 1, "elapsed_ms": 5_000 }));
        assert!(
            value["reason"].as_str().unwrap().contains("#9 branches at #8 below committed #10")
        );
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        let rendered = response.render(&uri);
        assert!(
            rendered.lines().any(|line| line == "Store     drained #0  applied #0  validated #42"),
            "{rendered}"
        );
        assert!(
            rendered.lines().any(|line| line == "Active    executing #1 (5.0 s)"),
            "{rendered}"
        );
        assert!(
            rendered.lines().any(|line| {
                line.starts_with("Sync      sync")
                    && line.contains("0.25 blk/s")
                    && line.contains("ETA 6m40s")
                    && line.contains("  #9 branches at #8 below committed #10")
            }),
            "{rendered}"
        );

        let _ = value
            .as_object_mut()
            .unwrap()
            .insert(String::from("future_field"), serde_json::json!(123));
        let decoded: Response = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.uptime_ms, 13_000);
        assert_eq!(decoded.validated, Some(42));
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
            status.network.num_connected_peers = usize::try_from(peers).unwrap();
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
            let at = started + Duration::from_secs(10);
            let mut second = tick(at, 105, target, peers, warp, waiting, held);
            let written = crate::cli::logging::tests::capture(|| {
                informant.observed(&mut second, || (Vec::new(), Vec::new()));
            });
            let line = written.lines().find(|line| line.contains(": Status ")).unwrap();
            let rpc = serde_json::to_value(Response::capture(&second, at)).unwrap();
            let carries = |field: &str| line.split_ascii_whitespace().any(|token| token == field);
            assert!(carries(&format!("phase={expected:?}")), "{case}: {written}");
            assert_eq!(rpc["phase"], expected, "{case}: {rpc}");
            if expected == "sync" {
                assert_eq!(rpc["rate"], 0.5, "{case}: {rpc}");
                assert_eq!(rpc["eta_ms"], 190_000, "{case}: {rpc}");
                assert!(carries("rate=0.50") && carries("eta_ms=190000"), "{written}");
            } else {
                assert!(rpc["rate"].is_null() && rpc["eta_ms"].is_null(), "{case}: {rpc}");
            }
            if expected == "waiting" {
                let reason = rpc["reason"].as_str().unwrap();
                assert!(line.contains(&format!("reason={reason:?}")), "{case}: {written}");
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
