//! History an empty node receives over loopback from an archive from genesis that provides it: as
//! an archive, as a window, across a restart, and a window refused below the chain's checkpoint.
//!
//! The chain declares a checkpoint, as Finney does, and only file range 1 writes state: its
//! blocks commit only from the archive's file, as the generated runtime's execution writes none,
//! and the blocks past file range 2, which no archive closes, commit only by execution.

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus::ImportQueue as _;
use sc_consensus::import_queue::ImportQueueService;
use sc_network::service::traits::{NetworkService, RequestResponseConfig as _};
use sc_network::{
    DhtEvent, Event, IfDisconnected, KademliaKey, Litep2pNetworkBackend, NetworkDHTProvider as _,
    NetworkEventStream as _, NetworkStateInfo as _, PeerId,
};
use sc_service::{Configuration, RpcHandlers};
use serde_json::json;
use shukuzo_core::block::{Block, Header};
use shukuzo_node::execution::state::{Peers, Ran, Reception};
use shukuzo_node::service::{self, Client, Service};
use shukuzo_store::execution::{Pool, Requests};
use shukuzo_store::finality::WarpSyncFragment;
use shukuzo_store::{Materialized, Store};
use shukuzo_test_support::{capture, generated, history, justification};
use shukuzo_test_utils::wait;
use sp_blockchain::HeaderBackend as _;
use sp_consensus::BlockOrigin;
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::node::{self, Mortal as _, Running};
use crate::sync;

/// The chain's last block, in file range 3, which the archive does not close.
const TOP: u32 = 100;
/// The block whose scheduled change starts set 1.
const CHANGE: u32 = 10;
/// The declared checkpoint, which set 1 finalizes and whose scheduled change starts set 2.
const CHECKPOINT: u32 = 20;
/// The key file range 1's blocks write.
const KEY: &[u8] = b"key";
/// The value each block of file range 1 writes, so that its file takes two answers.
const VALUE_BYTES: usize = 80 * 1024;
/// The archive's options.
const ARCHIVE: &[&str] = &["--sync=full", "--state-pruning=archive-canonical"];

/// The value block `number` writes at [`KEY`]: new noise in file range 1, nothing elsewhere.
fn written(number: u32) -> Option<Vec<u8>> {
    (number / sync::BLOCKS_PER_FILE == 1).then(|| history::noise(number, VALUE_BYTES))
}

/// Blocks 0 to [`TOP`] over the generated chain, sealed under Aura at their number's slot, each
/// writing what [`written`] gives; blocks [`CHANGE`] and [`CHECKPOINT`] schedule the next set,
/// enacted at once.
fn chain() -> Vec<Header> {
    let mut headers = vec![generated::genesis()];
    for number in 1..=TOP {
        let parent = headers.last().unwrap();
        let root = match written(number) {
            Some(value) => BlakeTwo256::trie_root(
                vec![
                    (sp_storage::well_known_keys::CODE.to_vec(), generated::code()),
                    (KEY.to_vec(), value),
                ],
                StateVersion::V1,
            ),
            None => parent.state_root,
        };
        let logs = [CHANGE, CHECKPOINT]
            .contains(&number)
            .then(sync::scheduled_change)
            .into_iter()
            .collect();
        let slot = sp_consensus_babe::Slot::from(u64::from(number)).encode();
        headers.push(sync::child(parent, root, sp_consensus_aura::AURA_ENGINE_ID, slot, logs));
    }
    headers
}

/// The chain input over `headers`: genesis at set 0 and the checkpoint, which set 1 finalized.
fn input(headers: &[Header]) -> Vec<u8> {
    let mut input: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
    let voters =
        vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public(), 1_u64)];
    input["grandpaWarpSyncCheckpoint"] = json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(headers[CHECKPOINT as usize].encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((1_u64, voters).encode())),
    });
    serde_json::to_vec(&input).unwrap()
}

/// A started node and the handles a test reads it through.
struct Node {
    running: Running,
    network: Arc<dyn NetworkService>,
    rpc: RpcHandlers,
    client: Arc<Client>,
    store: Arc<Store>,
}

impl Node {
    fn start(config: Configuration, service: Service) -> Self {
        let client = Arc::clone(&service.parts.client);
        let store = Arc::clone(&service.parts.backend);
        let (running, network, rpc, _) = Running::start(config, service);
        Self { running, network, rpc, client, store }
    }

    /// Stops the node and waits until its store is released.
    async fn stop(self) {
        let Self { running, network, rpc, client, store } = self;
        // reason: the JSON-RPC handlers hold the transaction pool, whose background task serves
        // it until its last handle drops.
        drop((network, rpc, client));
        running.stop().await;
        sync::released(store).await;
    }
}

/// The archive from genesis the empty nodes receive from, with the queue it imports later blocks
/// through, the option naming it as a boot node and its peer identity.
struct Archive {
    node: Node,
    imports: Box<dyn ImportQueueService<Block>>,
    boot: String,
    peer: PeerId,
}

impl Archive {
    /// The archive at `path` over `input`, started once it holds `headers`: the blocks it lacks
    /// committed by the store's own import, each set change and the last justified, and their
    /// file ranges closed.
    async fn start(path: &Path, headers: &[Header], input: &[u8]) -> Self {
        let (config, service) = sync::open(path, input, ARCHIVE);
        let store = Arc::clone(&service.parts.backend);
        let last = headers.last().unwrap();
        let held = service.parts.client.info().finalized_number;
        for header in headers.iter().filter(|header| header.number > held) {
            let rows = written(header.number).map(|value| (KEY.to_vec(), Some(value)));
            let set = match header.number {
                CHANGE => Some(0),
                CHECKPOINT => Some(1),
                _ => (header == last).then_some(2),
            };
            let proof = set.map(|set| sync::justify(header, &generated::SEED, set));
            {
                let _import = store.import_lock().write();
                let state = store.state().unwrap();
                let block = Materialized::received(
                    &state,
                    header.clone(),
                    rows.into_iter().collect(),
                    Vec::new(),
                )
                .unwrap();
                store.commit(block, history::empty_body(), proof.as_deref()).unwrap();
            }
            if store.chain().is_file_range_end(header.number) {
                store.close_all().unwrap();
            }
        }
        drop(store);
        let imports = service.parts.import_queue.service();
        let node = Node::start(config, service);
        let boot = format!("--bootnodes={}", sync::address(&node.network));
        let peer = node.network.local_peer_id();
        Self { node, imports, boot, peer }
    }

    /// Stops the archive and waits until its store is released.
    async fn stop(self) {
        self.node.stop().await;
    }

    /// Imports a block on `parent` as its own and waits until `node` follows it.
    async fn lead(&mut self, node: &mut Node, parent: &Header) -> Header {
        let next = sync::aura(parent, u64::from(parent.number) + 1, Vec::new());
        self.imports.import_blocks(BlockOrigin::Own, sync::incoming(&[(next.clone(), None)]));
        let nodes: &mut [(&str, &mut dyn node::Mortal)] =
            &mut [("archive", &mut self.node.running), ("receiving", &mut node.running)];
        sync::until("the receiving node follows the archive", nodes, &node.client, |info| {
            info.best_hash == next.hash()
        })
        .await;
        next
    }
}

/// The names of the file ranges `store` closed, from its first.
fn files(store: &Store) -> Vec<String> {
    let ranges = store.history_files().unwrap();
    ranges.map(|range| store.history_file(range).unwrap().file().name()).collect()
}

/// The value at [`KEY`] in the state of block `header` that `store` holds.
fn stored(store: &Store, header: &Header) -> Option<Vec<u8>> {
    let state = store.state_at(header.hash(), sc_client_api::TrieCacheContext::Untrusted).unwrap();
    sp_state_machine::Backend::storage(&state, KEY).unwrap()
}

/// The providers of history's record a lookup through `network` names, looked up again until
/// `ready` holds of them, while `nodes` live.
async fn providers(
    nodes: &mut [(&str, &mut dyn node::Mortal)],
    network: &Arc<dyn NetworkService>,
    ready: impl Fn(&BTreeSet<PeerId>) -> bool,
) -> BTreeSet<PeerId> {
    let protocol = format!("/{}/shukuzo/history/1", hex::encode(generated::genesis().hash()));
    let key = KademliaKey::new(&sp_core::hashing::blake2_256(protocol.as_bytes()));
    let mut events = network.event_stream("history-providers");
    node::alive("a lookup names the providers", nodes, async {
        loop {
            network.get_providers(key.clone());
            let mut found = BTreeSet::new();
            loop {
                match events.next().await.expect("the network's events outlive its lookups") {
                    Event::Dht(DhtEvent::ProvidersFound(of, named)) if of == key => {
                        found.extend(named);
                    }
                    Event::Dht(DhtEvent::NoMoreProviders(of) | DhtEvent::ProvidersNotFound(of))
                        if of == key =>
                    {
                        break;
                    }
                    _ => {}
                }
            }
            if ready(&found) {
                return found;
            }
            tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
        }
    })
    .await
}

/// The received file of `range` from `archive` under the history directory `history`.
fn received(history: &Path, range: u32, archive: &Archive) -> PathBuf {
    history.join("received").join(format!("{range}-{}", archive.peer))
}

/// Waits until `node` has received the archive's file of range 1 whole into `file`, with its
/// commits held, a file other than the one at inode `replaced` where one is given.
async fn range_one(archive: &mut Archive, node: &mut Running, file: &Path, replaced: Option<u64>) {
    let length = archive.node.store.history_file(1).unwrap().file().bytes();
    let nodes: &mut [(&str, &mut dyn node::Mortal)] =
        &mut [("archive", &mut archive.node.running), ("receiving", node)];
    node::holds("the receiving node holds range 1's file whole", nodes, async || {
        std::fs::metadata(file)
            .is_ok_and(|metadata| metadata.len() == length && Some(metadata.ino()) != replaced)
    })
    .await;
}

/// Waits until `node` has closed the last file range the archive closed.
async fn closed(archive: &mut Archive, node: &mut Node) {
    let last = archive.node.store.history_files().map(|ranges| *ranges.end());
    let store = &node.store;
    let nodes: &mut [(&str, &mut dyn node::Mortal)] =
        &mut [("archive", &mut archive.node.running), ("receiving", &mut node.running)];
    node::holds("the receiving node closes the archive's last file range", nodes, async || {
        store.history_files().map(|ranges| *ranges.end()) == last
    })
    .await;
}

/// Holds of an archive that received history from `archive` and followed it to its next block:
/// each file range is the one the archive closed, file range 1's state is the archive's file's,
/// and it provides history's record beside the archive.
async fn complete(archive: &mut Archive, node: &mut Node, headers: &[Header]) {
    closed(archive, node).await;
    assert_eq!(files(&node.store), files(&archive.node.store));
    let range_one = 2 * sync::BLOCKS_PER_FILE - 1;
    assert_eq!(stored(&node.store, &headers[range_one as usize]), written(range_one));
    let own = node.network.local_peer_id();
    let nodes: &mut [(&str, &mut dyn node::Mortal)] =
        &mut [("archive", &mut archive.node.running), ("receiving", &mut node.running)];
    let found = providers(nodes, &node.network, |found| found.contains(&own)).await;
    assert_eq!(found, BTreeSet::from([archive.peer, own]));
}

/// An empty archive warps to the archive's justified top across the checkpoint and receives
/// history from genesis below it: file range 1 from the archive's file and the blocks past file
/// range 2 by execution. An archive call at a block is refused before that block's history is in,
/// while the node's commits are held, and answered as the archive answers it after. The node
/// follows the archive past the hand-off and provides the record once history is complete.
#[test]
#[expect(
    clippy::await_holding_lock,
    reason = "the test holds the receiving node's commits back while it waits on both nodes"
)]
fn an_empty_archive_receives_history_from_genesis() {
    sync::run(async |[serving, receiving]| {
        let headers = chain();
        let input = input(&headers);
        let mut archive = Archive::start(serving.path(), &headers, &input).await;
        let args = ["--sync=warp", "--state-pruning=archive-canonical", &archive.boot];
        let (config, service) = sync::open(receiving.path(), &input, &args);
        let history = config.data_path.join("history");
        let store = Arc::clone(&service.parts.backend);
        let held = store.import_lock().read();
        let mut node = Node::start(config, service);
        let file = received(&history, 1, &archive);
        range_one(&mut archive, &mut node.running, &file, None).await;
        let block = headers[50].hash();
        let call = json!({
            "jsonrpc": "2.0", "id": 1, "method": "archive_v1_call",
            "params": [block, "Core_version", "0x"]
        })
        .to_string();
        let (refused, _) = node.rpc.rpc_query(&call).await.unwrap();
        assert_eq!(
            refused,
            format!(
                r#"{{"jsonrpc":"2.0","id":1,"result":{{"success":false,"error":"UnknownBlock: Expect block number from id: BlockId::Hash({block:?})"}}}}"#
            )
        );
        drop(held);
        let _ = archive.lead(&mut node, &headers[TOP as usize]).await;
        assert!(!history.exists());
        complete(&mut archive, &mut node, &headers).await;
        let (answered, _) = node.rpc.rpc_query(&call).await.unwrap();
        let (expected, _) = archive.node.rpc.rpc_query(&call).await.unwrap();
        assert!(expected.contains(r#""success":true"#), "{expected}");
        assert_eq!(answered, expected);
        drop(store);
        node.stop().await;
        archive.stop().await;
    });
}

/// The block and percent of each history status line stated on the threads of a runtime that
/// registers it.
#[derive(Clone, Default)]
struct Stated(Arc<parking_lot::Mutex<Vec<[u64; 2]>>>);

/// The block and percent of a status line, if it states history.
#[derive(Default)]
struct Line {
    history: bool,
    fields: [Option<u64>; 2],
}

impl tracing::field::Visit for Line {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "phase" {
            self.history = value == "history";
        }
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        if let Some(at) = ["block", "percent"].iter().position(|name| *name == field.name()) {
            self.fields[at] = Some(value);
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn core::fmt::Debug) {}
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Stated {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut line = Line::default();
        event.record(&mut line);
        if line.history {
            let [Some(block), Some(percent)] = line.fields else {
                panic!("a history status line states its block and percent")
            };
            self.0.lock().push([block, percent]);
        }
    }
}

/// An empty node keeping a window wider than a file range bootstraps at the window's first block,
/// block 30 in file range 0, with the archive's state there, keeps history from the block above it
/// and closes each file range from there as the archive did. The window starts in file range 0
/// because a window is handed to a commit with its file as complete as it is then. Its first
/// history status is at that block, at 0 percent, and a later one is past it.
#[test]
#[expect(
    clippy::await_holding_lock,
    reason = "the test holds the receiving node's commits back while it waits on both nodes"
)]
fn an_empty_window_bootstraps_at_its_first_block() {
    let stated = Stated::default();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new("shukuzo::status=info"))
            .with(stated.clone()),
    );
    let _capture = capture::register(&dispatch);
    // Bootstrap and block 31, the last in its file range, each have their own blocking job.
    // On this thread the warp task cannot start the next job between dropping the read guard
    // and taking it again.
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    sync::run_on(&mut runtime, async |[serving, receiving]| {
        let headers = chain();
        let input = input(&headers);
        let mut archive = Archive::start(serving.path(), &headers, &input).await;
        let start = sync::BLOCKS_PER_FILE - 2;
        let window = format!("--state-pruning={}", TOP - start + 1);
        let (config, service) =
            sync::open(receiving.path(), &input, &["--sync=warp", &window, &archive.boot]);
        let file = received(&config.data_path.join("history"), 1, &archive);
        let store = Arc::clone(&service.parts.backend);
        let mut held = store.import_lock().read();
        let mut node = Node::start(config, service);
        // reason: file range 1's blocks do not execute to their roots, so its file must be whole
        // when their window is handed to a commit, which is once file range 0's last block has
        // committed; that commit is held behind the bootstrap, which waits for the held commits
        // first.
        while store.first_complete_block().is_none() {
            let nodes: &mut [(&str, &mut dyn node::Mortal)] =
                &mut [("archive", &mut archive.node.running), ("receiving", &mut node.running)];
            node::holds("a writer waits for the held commits", nodes, async || {
                store.import_lock().try_read().is_none()
            })
            .await;
            drop(held);
            held = store.import_lock().read();
        }
        // The climb states its committed head, which stays at the window's first block while
        // the commits are held.
        let nodes: &mut [(&str, &mut dyn node::Mortal)] =
            &mut [("archive", &mut archive.node.running), ("receiving", &mut node.running)];
        node::holds("the receiving node states history", nodes, async || {
            !stated.0.lock().is_empty()
        })
        .await;
        assert_eq!(stated.0.lock()[0], [u64::from(start), 0]);
        range_one(&mut archive, &mut node.running, &file, None).await;
        // reason: a status line is stated every five seconds, and the rest of the climb can take
        // less; commits pass one at a time until the committed head is past the window's first
        // block, and the next are held until a line states it.
        while store.head().is_none_or(|(head, _)| head <= start) {
            let nodes: &mut [(&str, &mut dyn node::Mortal)] =
                &mut [("archive", &mut archive.node.running), ("receiving", &mut node.running)];
            node::holds("a writer waits for the held commits", nodes, async || {
                store.import_lock().try_read().is_none()
            })
            .await;
            drop(held);
            held = store.import_lock().read();
        }
        let nodes: &mut [(&str, &mut dyn node::Mortal)] =
            &mut [("archive", &mut archive.node.running), ("receiving", &mut node.running)];
        node::holds(
            "the receiving node states a block past the window's first",
            nodes,
            async || stated.0.lock().iter().any(|[block, _]| *block > u64::from(start)),
        )
        .await;
        drop(held);
        let _ = archive.lead(&mut node, &headers[TOP as usize]).await;
        assert_eq!(node.store.first_history_point().unwrap(), start + 1);
        let range_one = 2 * sync::BLOCKS_PER_FILE - 1;
        assert_eq!(stored(&node.store, &headers[range_one as usize]), written(range_one));
        closed(&mut archive, &mut node).await;
        assert_eq!(files(&node.store), files(&archive.node.store));
        drop(store);
        node.stop().await;
        archive.stop().await;
    });
}

/// An archive stopped while receiving starts again from its hash file: the files it received are
/// deleted at the start, the hash file stays as written, and the warp to the top the archive
/// holds since records only the blocks above it in a second. It then ends as an archive that
/// received in one run does.
#[test]
#[expect(
    clippy::await_holding_lock,
    reason = "the test holds the receiving node's commits back while it waits on both nodes"
)]
fn a_restarted_archive_resumes_from_its_hash_file() {
    sync::run(async |[serving, receiving]| {
        let headers = chain();
        let input = input(&headers);
        let mut archive = Archive::start(serving.path(), &headers, &input).await;
        let args = ["--sync=warp", "--state-pruning=archive-canonical", &archive.boot];
        let (config, service) = sync::open(receiving.path(), &input, &args);
        let history = config.data_path.join("history");
        let file = received(&history, 1, &archive);
        let store = Arc::clone(&service.parts.backend);
        let held = store.import_lock().read();
        let mut node = Node::start(config, service);
        range_one(&mut archive, &mut node.running, &file, None).await;
        let written_hashes = std::fs::read(history.join(format!("hashes-{TOP}"))).unwrap();
        let kept = receiving.path().join("kept");
        std::fs::hard_link(&file, &kept).unwrap();
        let Node { running, network, rpc, client, store: own } = node;
        drop((network, rpc, client, own));
        running.stop().await;
        drop(held);
        sync::released(store).await;

        archive.stop().await;
        let mut later = headers.clone();
        for slot in u64::from(TOP) + 1..=u64::from(TOP) + 5 {
            later.push(sync::aura(later.last().unwrap(), slot, Vec::new()));
        }
        let top = later.last().unwrap().clone();
        let mut archive = Archive::start(serving.path(), &later, &input).await;

        let args = ["--sync=warp", "--state-pruning=archive-canonical", &archive.boot];
        let (config, service) = sync::open(receiving.path(), &input, &args);
        let file = received(&history, 1, &archive);
        let store = Arc::clone(&service.parts.backend);
        let held = store.import_lock().read();
        let mut node = Node::start(config, service);
        let replaced = std::fs::metadata(&kept).unwrap().ino();
        range_one(&mut archive, &mut node.running, &file, Some(replaced)).await;
        assert_eq!(std::fs::metadata(&kept).unwrap().nlink(), 1);
        assert_eq!(std::fs::read(history.join(format!("hashes-{TOP}"))).unwrap(), written_hashes);
        let topped = std::fs::read(history.join(format!("hashes-{}", top.number))).unwrap();
        assert_eq!(topped.len(), 5 * 32 + 8);
        drop(held);
        let _ = archive.lead(&mut node, &top).await;
        complete(&mut archive, &mut node, &headers).await;
        drop(store);
        node.stop().await;
        archive.stop().await;
    });
}

/// A window whose first block lies below the declared checkpoint is refused once the warp proves
/// its top, with the words naming the windows that fit, and records no history: a short window
/// started on the same path after it warps and follows the archive.
#[test]
fn a_window_below_the_checkpoint_is_refused() {
    sync::run(async |[serving, receiving]| {
        let headers = chain();
        let input = input(&headers);
        let mut archive = Archive::start(serving.path(), &headers, &input).await;
        let args = ["--sync=warp", "--state-pruning=90", &archive.boot];
        let (config, service) = sync::open(receiving.path(), &input, &args);
        let history = config.data_path.join("history");
        let mut node = Node::start(config, service);
        let died = node::alive(
            "the window is refused",
            &mut [("archive", &mut archive.node.running)],
            node.running.died(),
        )
        .await;
        assert_eq!(
            died,
            "a task failed: a window of 90 blocks starts at block 11, below block 20 where this \
             chain's finality proofs begin; keep at most 81 blocks, or start with an empty \
             --base-path and --state-pruning archive-canonical"
        );
        node.stop().await;
        assert!(!history.exists());

        let args = ["--sync=warp", "--state-pruning=1", &archive.boot];
        let (config, service) = sync::open(receiving.path(), &input, &args);
        let mut node = Node::start(config, service);
        let _ = archive.lead(&mut node, &headers[TOP as usize]).await;
        assert!(!history.exists());
        node.stop().await;
        archive.stop().await;
    });
}

/// Only a complete archive provides history's record: neither a node keeping a window of states
/// from genesis nor one keeping every state from a block after genesis does, each started in full
/// beside the archive, whose record their lookups name alone.
#[test]
fn only_a_complete_archive_provides_history() {
    sync::run(async |[serving, window, late]| {
        let headers = chain();
        let input = input(&headers);
        let mut archive = Archive::start(serving.path(), &headers, &input).await;
        let args = ["--sync=full", "--state-pruning=200", "--reserved-only", &archive.boot];
        let (config, service) = sync::open(window.path(), &input, &args);
        let mut pruned = Node::start(config, service);
        assert_eq!(pruned.store.first_history_point().unwrap(), 0);
        let nodes: &mut [(&str, &mut dyn node::Mortal)] =
            &mut [("archive", &mut archive.node.running), ("window", &mut pruned.running)];
        let found = providers(nodes, &pruned.network, |found| !found.is_empty()).await;
        assert_eq!(found, BTreeSet::from([archive.peer]));
        pruned.stop().await;

        let plain = generated::document(&[(generated::genesis().hash(), 0)]);
        let args =
            ["--sync=full", "--state-pruning=archive-canonical", "--reserved-only", &archive.boot];
        let (config, command) =
            node::configuration(&plain, late.path(), &args, sync::BLOCKS_PER_FILE);
        let (store, storage) = node::store(&config, &command, &plain).unwrap();
        let warped = &headers[5];
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        let justification = justification::justification(warped, &[key], 1, 0);
        store.warp(&[WarpSyncFragment { header: warped.clone(), justification }]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage.pairs().clone(), StateVersion::V1).unwrap();
        operation
            .set_block_data(warped.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let service = service::new_partial(&config, store, storage).unwrap();
        let mut late = Node::start(config, service);
        assert_eq!(late.store.first_history_point().unwrap(), warped.number + 1);
        let nodes: &mut [(&str, &mut dyn node::Mortal)] =
            &mut [("archive", &mut archive.node.running), ("late", &mut late.running)];
        let found = providers(nodes, &late.network, |found| !found.is_empty()).await;
        assert_eq!(found, BTreeSet::from([archive.peer]));
        late.stop().await;
        archive.stop().await;
    });
}

/// A requesting reception restarts while the SDK server and its duplicate-request record stay alive.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test connects its protocol peer before checking restart admission"
)]
fn restart_never_sends_a_third_identical_state_request() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        let (store, service) = crate::client::start(directory.path(), &document);
        let id = sc_network::config::ProtocolId::from("execution-restart-test");
        let genesis = store.chain().genesis_hash();
        let (state_requests, configuration) =
            sc_network_sync::state_request_handler::StateRequestHandler::<Block, _>::new::<
                Litep2pNetworkBackend,
            >(&id, None, Arc::clone(&service.parts.client), 8);
        let protocol = configuration.protocol_name().clone();
        let server = shukuzo_test_support::network::request_peer(&genesis, &[], configuration);
        let (incoming, _requests) = async_channel::bounded(1);
        let configuration = sc_network_sync::state_request_handler::generate_protocol_config::<
            _,
            Block,
            Litep2pNetworkBackend,
        >(&id, genesis, None, incoming);
        let timeout = configuration.request_timeout;
        let receiver =
            shukuzo_test_support::network::request_peer(&genesis, &[&server], configuration);
        let mut serving = tokio::spawn(state_requests.run());
        let failed = async {
            tokio::select! {
                biased;
                error = shukuzo_test_support::network::died(&receiver, [&server]) => error,
                result = &mut serving => format!("the state request handler ended: {result:?}"),
            }
        }
        .boxed_local()
        .shared();
        // An empty target is rejected before the SDK records a duplicate key, and establishes the connection.
        let _connected = wait::value(
            "the SDK state server answers the connection request",
            shukuzo_test_utils::process::PROGRESS,
            || "the initial state request has no response".to_owned(),
            failed.clone(),
            receiver.network().request(
                server.network().local_peer_id(),
                protocol.clone(),
                Vec::new(),
                None,
                IfDisconnected::TryConnect,
            ),
        )
        .await;
        let connected =
            parking_lot::Mutex::new(BTreeMap::from([(server.network().local_peer_id(), None)]));
        let mut served = BTreeSet::new();
        for attempt in 0..3 {
            let (_stop, mut stopped) = tokio::sync::watch::channel(false);
            let pool = Pool::try_new(&store, store.chain().genesis().clone(), 1 << 20).unwrap();
            let mut reception = Reception::new(pool);
            let requests = Arc::new(
                Requests::open(Arc::clone(&store), service::STATE_REQUEST_CACHE_BYTES).unwrap(),
            );
            let mut peers = Peers {
                network: receiver.network(),
                protocol: (protocol.clone(), timeout),
                connected: &connected,
                served: &mut served,
                parallel: 1,
            };
            let result = wait::value(
                "the SDK peer answers or the cursor exhausts its request budget",
                shukuzo_test_utils::process::PROGRESS,
                || format!("attempt {attempt}; {} connected state peers", connected.lock().len()),
                failed.clone(),
                reception.run(&requests, &mut peers, &mut stopped),
            )
            .await
            .unwrap();
            if attempt == 2 {
                assert_eq!(result, Ran::Exhausted);
                assert_eq!(
                    requests
                        .count(
                            &server.network().local_peer_id().to_bytes(),
                            genesis.as_bytes(),
                            &[]
                        )
                        .unwrap(),
                    2
                );
            } else {
                assert_eq!(result, Ran::Complete);
                let state = reception.complete().unwrap();
                assert_eq!(state.header(), store.chain().genesis());
                assert_eq!(
                    sp_state_machine::Backend::storage_root(
                        &state,
                        core::iter::empty(),
                        StateVersion::V1
                    )
                    .0,
                    state.header().state_root
                );
            }
            assert_eq!(
                server.network().peer_reputation(&receiver.network().local_peer_id()),
                0,
                "the native SDK server must never receive a third identical request"
            );
        }
        drop(failed);
        serving.abort();
        assert!(
            wait::completed("the state request handler stops", serving)
                .await
                .unwrap_err()
                .is_cancelled()
        );
    });
}
