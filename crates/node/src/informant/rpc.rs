use core::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::RpcModule;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::ErrorObjectOwned;
use sc_cli::SubstrateCli as _;
use serde::{Deserialize, Serialize};
use shukuzo_store::execution::Trust;
use sp_core::H256;
use tokio::sync::watch;

use crate::cli::Cli;
use crate::cli::logging::{counted, duration, grouped, size};
use crate::informant::{Status, WarpStep, warping};
use crate::warp::Warping;

// The fixed fields at their numeric maxima (879), plus the name "Shukuzo" (7) and the version "0.1.0" (5).
pub(crate) const RESULT_BYTES: usize = 891;
pub(crate) const REPLY_BYTES: usize = RESULT_BYTES + 64;

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Warp,
    Sync,
    Waiting,
    Live,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Finality {
    Warp,
    Checked,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Execution {
    finality: Finality,
    through: Option<u32>,
    receiving: u64,
    running: u64,
    waiting: u64,
    paused: bool,
    refused: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Warp {
    step: WarpStep,
    target: Option<u32>,
    percent: Option<u32>,
    bytes: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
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
    phase: Phase,
    warp: Option<Warp>,
    waiting: Option<u32>,
    first_kept: Option<u32>,
    drained: u32,
    applied: u32,
    validated: Option<u32>,
    execution: Option<Execution>,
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
        let syncing = status.sync.state.is_major_syncing() || target.is_some();
        let warp = status.warp.as_ref().and_then(warp_progress);
        Self {
            name: Cli::impl_name(),
            version: Cli::impl_version(),
            uptime_ms: u64::try_from(
                status.at.instant.saturating_duration_since(status.started.instant).as_millis(),
            )
            .expect("an uptime in milliseconds fits in 64 bits"),
            age_ms: u64::try_from(at.saturating_duration_since(status.at.instant).as_millis())
                .expect("an age in milliseconds fits in 64 bits"),
            best: info.best_number,
            best_hash: info.best_hash,
            finalized: info.finalized_number,
            finalized_hash: info.finalized_hash,
            genesis_hash: info.genesis_hash,
            peers: status.sync.num_peers,
            target,
            remaining: target.map(|target| target - info.best_number),
            phase: if warp.is_some() {
                Phase::Warp
            } else if syncing {
                Phase::Sync
            } else if status.sync.num_peers == 0 || status.waiting.is_some() {
                Phase::Waiting
            } else {
                Phase::Live
            },
            warp,
            waiting: status.waiting,
            first_kept: status.store.first_state,
            drained: status.store.drained,
            applied: status.store.applied,
            validated: status.store.validated,
            execution: status.execution.as_ref().map(|status| Execution {
                finality: match status.trust {
                    Trust::Warp => Finality::Warp,
                    Trust::Fold { through: _ } => Finality::Checked,
                },
                through: match status.trust {
                    Trust::Warp => None,
                    Trust::Fold { through } => Some(through),
                },
                receiving: u64::try_from(status.slots.receiving)
                    .expect("a slot count fits in 64 bits"),
                running: u64::try_from(status.slots.running).expect("a slot count fits in 64 bits"),
                waiting: u64::try_from(status.slots.waiting).expect("a slot count fits in 64 bits"),
                paused: status.paused,
                refused: u64::try_from(status.slots.refused.len())
                    .expect("a slot count fits in 64 bits"),
            }),
        }
    }

    pub(crate) fn render(&self, uri: &url::Url) -> String {
        let kept = match self.first_kept {
            Some(first) => format!("Kept      first state #{}\n", grouped(first)),
            None => String::new(),
        };
        let validated = match self.validated {
            Some(height) => format!("#{}", grouped(height)),
            None => String::from("unavailable"),
        };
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
        if let Some(block) = self.waiting {
            write!(progress, "  waiting for a peer serving block #{}", grouped(block))
                .expect("a String accepts every write");
        } else if self.peers == 0 {
            progress.push_str("  no connected sync peers");
        }
        format!(
            "{} {}  running {}  observed {} ago\n\n\
             Chain     best #{}  finalized #{}  {}\n\
             Store     drained #{}  applied #{}  validated {}\n\
             {}\
             {}\n\
             Serving   RPC {}\n",
            self.name.escape_debug(),
            self.version.escape_debug(),
            duration(self.uptime_ms),
            duration(self.age_ms),
            grouped(self.best),
            grouped(self.finalized),
            counted(u64::from(self.peers), "peer"),
            grouped(self.drained),
            grouped(self.applied),
            validated,
            kept,
            progress,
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
        Ok::<_, ErrorObjectOwned>(Response::capture(current, crate::informant::now().instant))
    })?;
    Ok(module.remove_context())
}

#[cfg(test)]
mod tests {
    use sc_cli::SubstrateCli as _;
    use sc_network::service::traits::NetworkStatus;
    use sc_network_sync::{SyncState, SyncStatus, WarpSyncPhase};
    use shukuzo_store::chain::Request;
    use shukuzo_store::{Store, metrics};
    use shukuzo_test_support::{history, spec};
    use sp_core::H256;

    use crate::cli::Cli;
    use crate::informant::rpc::{Execution, Finality, Phase, RESULT_BYTES, Response, Warp, module};
    use crate::informant::{Status, WarpStep};
    use crate::warp::Warping;

    fn warp_response(warp: Warping) -> Response {
        let (_directory, store, _) = crate::tests::closing_store();
        let at = crate::informant::now();
        Response::capture(
            &Status {
                at,
                started: at,
                store: metrics::Status::capture(&store),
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
                warp: Some(warp),
                waiting: None,
                counts: crate::backfill::Counts::default(),
                execution: None,
                announced: None,
                disconnects: (0, None),
            },
            at.instant,
        )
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
    fn status_names_the_first_served_state_after_warp() {
        let initial = crate::tests::chain(&[spec::small_genesis()]);
        let headers =
            history::chain(1, initial.genesis().hash(), [initial.genesis().state_root; 4]);
        let (chain, storage) = Request::new(
            &spec::small(&[spec::fork(1, (headers[3].hash(), 4))]),
            &crate::tests::executor(),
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
                budgets: shukuzo_store::Budgets {
                    cache_bytes: crate::service::CACHE_BYTES,
                    open_files: crate::service::OPEN_FILES,
                },
            },
            None,
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let observe = || {
            let at = crate::informant::now();
            Response::capture(
                &Status {
                    at,
                    started: at,
                    store: metrics::Status::capture(&store),
                    ready_transactions: 0,
                    sync: SyncStatus {
                        state: SyncState::Idle,
                        best_seen_block: None,
                        num_peers: 0,
                        queued_blocks: 0,
                        state_sync: None,
                        warp_sync: None,
                    },
                    network: NetworkStatus {
                        num_connected_peers: 0,
                        total_bytes_inbound: 0,
                        total_bytes_outbound: 0,
                    },
                    warp: None,
                    waiting: None,
                    counts: crate::backfill::Counts::default(),
                    execution: None,
                    announced: None,
                    disconnects: (0, None),
                },
                at.instant,
            )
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
        assert_eq!(serde_json::to_value(&warped).unwrap()["first_kept"], 4);
        let uri = url::Url::parse("http://127.0.0.1:9944").unwrap();
        assert!(warped.render(&uri).lines().any(|line| line == "Kept      first state #4"));
        assert!(serde_json::to_value(&empty).unwrap()["first_kept"].is_null());
        assert!(!empty.render(&uri).contains("first state"));
    }

    #[test]
    fn largest_status_result_is_891_bytes() {
        let response = Response {
            name: Cli::impl_name(),
            version: Cli::impl_version(),
            uptime_ms: u64::MAX,
            age_ms: u64::MAX,
            best: u32::MAX,
            best_hash: H256::repeat_byte(255),
            finalized: u32::MAX,
            finalized_hash: H256::repeat_byte(255),
            genesis_hash: H256::repeat_byte(255),
            peers: u32::MAX,
            target: Some(u32::MAX),
            remaining: Some(u32::MAX),
            phase: Phase::Waiting,
            warp: Some(Warp {
                step: WarpStep::DownloadingTargetBlock,
                target: Some(u32::MAX),
                percent: Some(u32::MAX),
                bytes: Some(u64::MAX),
            }),
            waiting: Some(u32::MAX),
            first_kept: Some(u32::MAX),
            drained: u32::MAX,
            applied: u32::MAX,
            validated: Some(u32::MAX),
            execution: Some(Execution {
                finality: Finality::Checked,
                through: Some(u32::MAX),
                receiving: u64::MAX,
                running: u64::MAX,
                waiting: u64::MAX,
                paused: false,
                refused: u64::MAX,
            }),
        };
        let encoded = serde_json::to_vec(&response).unwrap();
        assert_eq!(encoded.len(), RESULT_BYTES);
        assert_eq!(RESULT_BYTES, 891);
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
