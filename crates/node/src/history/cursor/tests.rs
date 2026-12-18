//! A commit's received files, over the generated chain, whose runtime executes a block without
//! changing its state. Blocks 1 to 8 and 17 to 31 of file range 0 write a value, which only a
//! received file's rows give; the other blocks write nothing and execute. Each file is fetched
//! from a peer serving an archive's, and handed to each job as the climb hands it.

use core::num::NonZeroU32;
use core::time::Duration;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::{fs, io};

use parity_scale_codec::{Compact, Encode as _};
use sc_network::{PeerId, ProtocolName};
use sc_network_common::sync::message::Direction;
use shukuzo_core::block::Header;
use shukuzo_store::{Materialized, Store};
use shukuzo_test_support::network::Peer;
use shukuzo_test_support::{generated, history};
use sp_core::{H256, Pair as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, well_known_keys};

use crate::backfill::{Handlers, Reporting};
use crate::fetch::{Delivery, Fetch, Latencies, Window};
use crate::history::cursor::{Blocks, Committing, Done, End, Fetched, Job};
use crate::history::files::Files;

/// The genesis the history protocol of the tests' peers names.
const GENESIS: H256 = H256::zero();
/// The blocks of a file range.
const PER_FILE: u32 = 32;
/// The warp target, above every window the tests hand.
const TOP: u32 = 100;
/// The key the chain's blocks write.
const KEY: &[u8] = b"key";

/// The value block `number` writes at [`KEY`] on the chain the tests commit.
fn agreeing(number: u32) -> Option<Vec<u8>> {
    ((1..=8).contains(&number) || (17..PER_FILE).contains(&number))
        .then(|| history::noise(number, 64))
}

/// The value block `number` writes at [`KEY`] on a chain that agrees with [`agreeing`] to block
/// 8 and writes other values in each block after it.
fn diverging(number: u32) -> Option<Vec<u8>> {
    match number {
        ..9 => agreeing(number),
        9.. => Some(history::noise(number + 1000, 64)),
    }
}

/// Blocks 0 to 63 over the generated genesis, each writing what `value` gives.
fn chain(value: fn(u32) -> Option<Vec<u8>>) -> Vec<Header> {
    let mut headers = vec![generated::genesis()];
    for number in 1..2 * PER_FILE {
        let parent = headers.last().unwrap();
        let root = match value(number) {
            Some(value) => BlakeTwo256::trie_root(
                vec![(well_known_keys::CODE.to_vec(), generated::code()), (KEY.to_vec(), value)],
                StateVersion::V1,
            ),
            None => parent.state_root,
        };
        headers.push(history::child(parent, root));
    }
    headers
}

/// An archive at `directory` that committed blocks 1 to `last` of the chain writing what `value`
/// gives, its files closed.
fn archive(directory: &Path, value: fn(u32) -> Option<Vec<u8>>, last: u32) -> Arc<Store> {
    fs::create_dir(directory).unwrap();
    let (store, _) = receiving(directory);
    for header in &chain(value)[1..=last as usize] {
        let rows = value(header.number).map(|value| (KEY.to_vec(), Some(value)));
        let _import = store.import_lock().write();
        let state = store.state().unwrap();
        let block =
            Materialized::received(&state, header.clone(), rows.into_iter().collect(), Vec::new())
                .unwrap();
        store.commit(block, history::empty_body(), None).unwrap();
        if store.chain().is_file_range_end(header.number) {
            store.close_all().unwrap();
        }
    }
    store
}

fn protocol() -> ProtocolName {
    crate::history::protocol(&GENESIS, None)
}

/// A peer serving `store`'s files.
fn serving(store: &Arc<Store>) -> Peer {
    let (config, requests) = crate::history::config(protocol(), 1);
    let peer = shukuzo_test_support::network::request_peer(&GENESIS, &[], config);
    peer.spawn("history", crate::history::serve(Arc::clone(store), requests));
    peer
}

fn id(peer: &Peer) -> PeerId {
    peer.network().local_peer_id()
}

/// An empty store under `directory` and the commits over it, at genesis.
fn receiving(directory: &Path) -> (Arc<Store>, Committing) {
    receiving_chain(directory, &generated::document(&[(generated::genesis().hash(), 0)]))
}

fn receiving_chain(directory: &Path, document: &[u8]) -> (Arc<Store>, Committing) {
    let path = directory.join("chain.json");
    fs::write(&path, document).unwrap();
    let base = directory.to_str().unwrap();
    let arguments = ["--chain", path.to_str().unwrap(), "--base-path", base, "--no-prometheus"];
    let (_, config) = crate::tests::configured(document, &arguments);
    let (chain, storage) = shukuzo_store::chain::Request::try_from_input(
        shukuzo_store::chain::input::Input::parse(document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(PER_FILE),
        None,
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        &directory.join("store"),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let partial = crate::service::new_partial(&config, Arc::clone(&store), storage).unwrap();
    let calls = partial.parts.consensus.calls();
    let committing = Committing {
        store: Arc::clone(&store),
        calls,
        head: 0,
        reader: None,
        received: 0,
        executed: 0,
    };
    (store, committing)
}

/// No fetch yet of received files into `directory`, by a peer that has `providers` as boot
/// nodes, and the peer.
async fn receiver(directory: &Path, providers: &[&Peer]) -> (Files, Peer) {
    let protocol = protocol();
    let config = crate::history::config(protocol.clone(), 1).0;
    let peer = shukuzo_test_support::network::polled_request_peer(&GENESIS, providers, config);
    let files = Files::open(Arc::clone(peer.network()), &protocol, directory.to_owned());
    (files.await.unwrap(), peer)
}

fn connected(peers: &[PeerId]) -> Latencies {
    peers.iter().map(|peer| (*peer, None)).collect()
}

/// Applies answers until `range`'s file is complete.
async fn complete(files: &mut Files, range: u32) {
    while files.complete(range).is_none() {
        files.step().await.unwrap().unwrap();
    }
}

/// Starts `provider`'s fetch of file range 1 and refuses it there, as an answer of the wrong size
/// does.
fn refuse(files: &mut Files, provider: PeerId) {
    files.follow(0, 1, &connected(&[provider])).unwrap();
    let reason = io::Error::other("an answer of 7 bytes where 104 were due");
    files.refuse(1, &provider, &reason).unwrap();
}

/// The blocks `numbers` of `headers` as a peer serves them, with empty bodies.
fn window(headers: &[Header], numbers: core::ops::RangeInclusive<u32>) -> Vec<Fetched> {
    let fetched = |number: u32| Fetched {
        header: headers[number as usize].clone(),
        body: Vec::new(),
        justification: None,
    };
    numbers.map(fetched).collect()
}

/// The job the climb hands `blocks` to over `work`, with the `file` handed over for their range.
fn job(work: Committing, file: Option<(PeerId, fs::File)>, blocks: Vec<Fetched>) -> Job {
    let mut next = work.head + 1;
    let mut fetch = Fetch::new(Direction::Ascending, 64, Duration::from_secs(60), Latencies::new());
    let count = u32::try_from(blocks.len()).unwrap();
    let state = Delivery::Held(Blocks { peer: PeerId::random(), blocks });
    let _ = fetch.windows.insert(next, Window { blocks: count, state, asked: BTreeSet::new() });
    crate::history::cursor::hand(&mut fetch, &mut next, work, file, TOP)
}

/// Hands `blocks` over `work` as the climb does, with the file `files` holds for their range, and
/// gives the commits back with how the window ended.
async fn commit(files: &Files, mut work: Committing, blocks: Vec<Fetched>) -> (Committing, Done) {
    let range = (work.head + 1) / PER_FILE;
    work.release(range, files.complete(range));
    let file = work.handed(files.complete(range)).unwrap();
    let (work, done) = job(work, file, blocks).await.unwrap();
    (work, done.unwrap())
}

fn counts(work: &Committing) -> (u32, u64, u64) {
    (work.head, work.received, work.executed)
}

fn reading(work: &Committing) -> Option<(u32, PeerId)> {
    work.reader.as_ref().map(|(range, provider, _)| (*range, *provider))
}

/// A received file whose region declares more than a received file's readers hold refuses its
/// provider, and the block is executed in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_past_the_reader_budget_refuses_its_provider() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, committing) = receiving(directory.path());
    let blocks = store.chain().changes_range(0).unwrap();
    let received = directory.path().join("received");
    fs::write(&received, shukuzo_store::testing::oversized(store.chain(), blocks)).unwrap();
    let provider = PeerId::random();
    let file = committing.handed(Some(&(received, provider))).unwrap();
    let genesis = generated::genesis();
    let header = history::child(&genesis, genesis.state_root);
    let fetched = Fetched { header, body: Vec::new(), justification: None };
    let (committing, done) = job(committing, file, vec![fetched]).await.unwrap();
    let Done { end: End::Committed, refused: Some((range, peer, reason)), replayed: None } =
        done.unwrap()
    else {
        panic!("the block commits by execution, the file refused")
    };
    assert_eq!((range, peer), (0, provider));
    assert_eq!(reason.to_string(), "memory budget refused the request");
    assert_eq!(counts(&committing), (1, 0, 1));
}

/// A complete file gone from disk at the hand-off is the node's own failure: the hand-off fails
/// with the file system's error, before any reader opens, provider is refused or block executes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_missing_at_the_hand_off_fails_the_climb() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, committing) = receiving(directory.path());
    let missing = directory.path().join("missing");
    let error = committing.handed(Some(&(missing, PeerId::random()))).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(committing.reader.is_none());
    assert_eq!(counts(&committing), (0, 0, 0));
}

/// A window is handed its range's file open, so the job reads it while it waits for the held
/// commits, though its provider is refused over its next range in the meantime and the file
/// deleted. The reader goes once the work is idle again, with no next window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "the test holds the commits back while the provider is refused"
)]
async fn a_handed_file_is_read_after_its_provider_is_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, committing) = receiving(directory.path());
    let peer = serving(&archive(&directory.path().join("archive"), agreeing, PER_FILE - 1));
    let (mut files, _receiver) = receiver(&directory.path().join("received"), &[&peer]).await;
    let provider = id(&peer);
    files.follow(0, 0, &connected(&[provider])).unwrap();
    complete(&mut files, 0).await;
    let path = files.complete(0).unwrap().0.clone();

    let held = store.import_lock().read();
    let file = committing.handed(files.complete(0)).unwrap();
    let pending = tokio::spawn(job(committing, file, window(&chain(agreeing), 1..=8)));
    while store.import_lock().try_read().is_some() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    refuse(&mut files, provider);
    assert_eq!(files.complete(0), None);
    assert!(!path.exists());
    drop(held);

    let (mut committing, done) = pending.await.unwrap().unwrap();
    let Done { end: End::Committed, refused: None, replayed: None } = done.unwrap() else {
        panic!("the window commits from the handed file")
    };
    assert_eq!(counts(&committing), (8, 8, 0));
    assert_eq!(reading(&committing), Some((0, provider)));
    committing.release(0, files.complete(0));
    assert!(committing.reader.is_none());
    assert_eq!(counts(&committing), (8, 8, 0));
}

/// A file refused while its reader is open is replaced by another provider's: the next window
/// releases the first reader and reads the replacement from its own first block, and nothing is
/// charged to the replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_is_read_from_the_window_it_is_handed_to() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, committing) = receiving(directory.path());
    let first = serving(&archive(&directory.path().join("diverging"), diverging, PER_FILE - 1));
    let second = serving(&archive(&directory.path().join("agreeing"), agreeing, PER_FILE - 1));
    let received = directory.path().join("received");
    let (mut files, _receiver) = receiver(&received, &[&first, &second]).await;
    let headers = chain(agreeing);
    let (refused, replacement) = (id(&first), id(&second));
    files.follow(0, 0, &connected(&[refused])).unwrap();
    complete(&mut files, 0).await;
    let (mut committing, done) = commit(&files, committing, window(&headers, 1..=8)).await;
    let Done { end: End::Committed, refused: None, replayed: None } = done else {
        panic!("the window commits from the first file")
    };
    assert_eq!(reading(&committing), Some((0, refused)));

    refuse(&mut files, refused);
    files.follow(0, 1, &connected(&[refused, replacement])).unwrap();
    complete(&mut files, 0).await;
    committing.release(0, files.complete(0));
    assert!(committing.reader.is_none());
    let file = committing.handed(files.complete(0)).unwrap();
    assert_eq!(file.as_ref().map(|(provider, _)| *provider), Some(replacement));
    let (committing, done) = job(committing, file, window(&headers, 9..=16)).await.unwrap();
    let Done { end: End::Committed, refused: None, replayed: None } = done.unwrap() else {
        panic!("the window commits from the replacement")
    };
    assert_eq!(counts(&committing), (16, 16, 0));
    assert_eq!(reading(&committing), Some((0, replacement)));
}

/// A window handed after its range's file is refused executes and releases the file's reader, and
/// a replacement completing after it is read from the next window's first block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_after_an_executed_window_is_read_from_its_window() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, committing) = receiving(directory.path());
    let store = archive(&directory.path().join("archive"), agreeing, PER_FILE - 1);
    let (first, second) = (serving(&store), serving(&store));
    let received = directory.path().join("received");
    let (mut files, _receiver) = receiver(&received, &[&first, &second]).await;
    let headers = chain(agreeing);
    let (refused, replacement) = (id(&first), id(&second));
    files.follow(0, 0, &connected(&[refused])).unwrap();
    complete(&mut files, 0).await;
    let (committing, _) = commit(&files, committing, window(&headers, 1..=8)).await;

    refuse(&mut files, refused);
    let (committing, done) = commit(&files, committing, window(&headers, 9..=16)).await;
    let Done { end: End::Committed, refused: None, replayed: None } = done else {
        panic!("the window commits by execution")
    };
    assert_eq!(counts(&committing), (16, 8, 8));
    assert!(committing.reader.is_none());

    files.follow(0, 1, &connected(&[refused, replacement])).unwrap();
    complete(&mut files, 0).await;
    let (committing, done) = commit(&files, committing, window(&headers, 17..=24)).await;
    let Done { end: End::Committed, refused: None, replayed: None } = done else {
        panic!("the window commits from the replacement")
    };
    assert_eq!(counts(&committing), (24, 16, 8));
    assert_eq!(reading(&committing), Some((0, replacement)));
}

/// Standing comes only from a file whose rows commit its range's last block: such a provider is
/// asked for the next range though no peer is connected, and its reader is released, while one
/// whose file completes after its range's last window is handed is not asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standing_comes_from_rows_that_commit_a_range_end() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, committing) = receiving(directory.path());
    let first = serving(&archive(&directory.path().join("agreeing"), agreeing, PER_FILE - 1));
    let second =
        serving(&archive(&directory.path().join("diverging"), diverging, 2 * PER_FILE - 1));
    let (replayed, late) = (id(&first), id(&second));
    let headers = chain(agreeing);
    let report = |_: PeerId, _: sc_network::ReputationChange| {};
    let disconnect = |_: PeerId| {};
    let handlers: Reporting<'_> = Handlers { report: &report, disconnect: &disconnect };
    let mut fetch = Fetch::new(Direction::Ascending, 64, Duration::from_secs(60), Latencies::new());

    let (mut files, _receiver) = receiver(&directory.path().join("received"), &[&first]).await;
    files.follow(0, 0, &connected(&[replayed])).unwrap();
    complete(&mut files, 0).await;
    let (committing, done) = commit(&files, committing, window(&headers, 1..=PER_FILE - 1)).await;
    assert_eq!(done.replayed, Some((0, replayed)));
    assert!(committing.reader.is_none());
    let mut next = committing.head + 1;
    let ended =
        crate::history::cursor::ended(done, &mut fetch, &mut files, &handlers, &mut next, PER_FILE);
    assert!(ended.unwrap().is_none());
    files.follow(1, 1, &Latencies::new()).unwrap();
    assert_eq!(files.sending(), 1);
    store.close_all().unwrap();

    let (mut files, _later) = receiver(&directory.path().join("later"), &[&second]).await;
    files.follow(1, 1, &connected(&[late])).unwrap();
    let file = committing.handed(files.complete(1)).unwrap();
    assert!(file.is_none());
    let pending =
        tokio::spawn(job(committing, file, window(&headers, PER_FILE..=2 * PER_FILE - 1)));
    complete(&mut files, 1).await;
    let (committing, done) = pending.await.unwrap().unwrap();
    let done = done.unwrap();
    assert_eq!(done.replayed, None);
    let blocks = u64::from(PER_FILE);
    assert_eq!(counts(&committing), (2 * PER_FILE - 1, blocks - 1, blocks));
    let mut next = committing.head + 1;
    let ended =
        crate::history::cursor::ended(done, &mut fetch, &mut files, &handlers, &mut next, PER_FILE);
    assert!(ended.unwrap().is_none());
    files.follow(2, 2, &Latencies::new()).unwrap();
    assert_eq!(files.sending(), 0);
}

#[tokio::test]
async fn cursor_executes_the_pre_seal_header() {
    sealed_header(false).await;
}

#[tokio::test]
async fn a_missing_method_fails_execution_without_a_peer_refusal() {
    sealed_header(true).await;
}

async fn sealed_header(missing_method: bool) {
    let version =
        shukuzo_test_support::runtime::version("pre-seal", 1, 1, &[("Core", 5), ("Metadata", 1)])
            .encode();
    let metadata = shukuzo_test_support::runtime::empty_metadata().encode().encode();
    let bytes = |bytes: &[u8]| bytes.iter().map(|byte| format!("\\{byte:02x}")).collect::<String>();
    let digest = (H256::zero(), Compact(1_u32), H256::zero(), H256::zero()).encoded_size();
    let code = wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{version_bytes}")
        (data (i32.const {metadata_at}) "{metadata_bytes}")
        (func (export "Core_version") (param i32 i32) (result i64) i64.const {version_result})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {metadata_result})
        (func (export "{execute_method}") (param $input i32) (param i32) (result i64)
            (if (i32.ne (i32.load8_u offset={digest} (local.get $input)) (i32.const 4))
                (then unreachable))
            i64.const 0))"#,
        execute_method = if missing_method { "unused" } else { "Core_execute_block" },
        version_bytes = bytes(&version),
        metadata_at = version.len(),
        metadata_bytes = bytes(&metadata),
        version_result = (version.len() as u64) << 32,
        metadata_result = ((metadata.len() as u64) << 32) | version.len() as u64,
    ))
    .unwrap();
    let root = BlakeTwo256::trie_root(
        vec![(well_known_keys::CODE.to_vec(), code.clone())],
        StateVersion::V1,
    );
    let genesis = history::header(0, H256::zero(), root);
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "pre-seal",
        [(well_known_keys::CODE.to_vec(), code)],
        &[shukuzo_test_support::spec::fork(0, (genesis.hash(), 0))],
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, work) = receiving_chain(directory.path(), &document);
    let signer = sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED);
    let mut header = history::child(&genesis, root);
    header.digest.push(sp_runtime::DigestItem::Seal(
        sp_consensus_aura::AURA_ENGINE_ID,
        signer.sign(header.hash().as_bytes()).encode(),
    ));
    let head = store.head();
    let hash = header.hash();
    let fetched = Fetched { header, body: Vec::new(), justification: None };
    let (committing, result) = job(work, None, vec![fetched]).await.unwrap();
    if missing_method {
        let Err(error @ crate::warp::WarpError::Execution { number: 1, source: _ }) = result else {
            panic!("a missing runtime method must fail the climb");
        };
        assert!(shukuzo_core::error::report(&error).contains("Core_execute_block"), "{error:?}");
        assert_eq!(store.head(), head);
        assert_eq!(counts(&committing), (0, 0, 0));
    } else {
        assert!(matches!(
            result.unwrap(),
            Done { end: End::Committed, refused: None, replayed: None }
        ));
        assert_eq!(store.head(), Some((1, hash)));
        assert_eq!(counts(&committing), (1, 0, 1));
    }
}

#[tokio::test]
async fn head_preparation_reports_the_unavailable_parent_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, work) = receiving(directory.path());
    let head = store.head();
    let parent = H256::repeat_byte(3);
    let mut header = history::child(store.chain().genesis(), H256::zero());
    header.parent_hash = parent;
    let result = work.calls.materialize(header, &[], &store.state().unwrap());
    let Err(failure) = result else { panic!("prepared without a parent state") };
    let error = crate::prepared::api_error(failure);
    assert!(
        matches!(&error,sp_api::ApiError::UnknownBlock(text) if text.contains(&format!("{parent:?}"))),
        "{error:?}"
    );
    assert_eq!(store.head(), head);
    assert_eq!(counts(&work), (0, 0, 0));
}
