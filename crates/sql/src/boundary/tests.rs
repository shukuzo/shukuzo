use std::io::Write as _;

use shukuzo_test_support::runtime;

use super::*;

pub(crate) const FIRST: u32 = 4094;
pub(crate) const LAST: u32 = 4095;

macro_rules! sample {
    ($run:ident, $node:ident) => { drop($run($node)); };
    ($run:ident, $node:ident, $($binding:ident),+) => { $(let $binding = $run($node).unwrap();)+ };
    ($run:ident, $node:ident => numbers) => { assert_eq!($run($node).unwrap(), [Some(tests::LAST), None]); };
    ($run:ident, $node:ident => present) => { assert!($run($node).unwrap().iter().any(Option::is_some)); };
    ($run:ident, $node:ident => times) => { assert!(matches!($run($node).unwrap().as_slice(), [None, Some(_)])); };
    ($run:ident, $node:ident => resolved) => { assert_eq!($run($node).unwrap(), [tests::FIRST]); };
    ($run:ident, $node:ident => definition) => {
        assert!($run($node).unwrap().0.iter().any(|run| run.member == "Item" && run.value.is_ok()));
    };
    ($run:ident, $node:ident => metadata) => { assert!($run($node).unwrap().iter().any(|(_, bytes)| bytes.is_some())); };
    ($run:ident, $node:ident => kept) => { assert!(!$run($node).unwrap().0.is_empty()); };
    ($run:ident, $node:ident => rows) => { assert!(!$run($node).unwrap().0.0.is_empty()); };
    ($run:ident, $node:ident => count) => { assert!($run($node).unwrap().0.is_some_and(|count| count > 0)); };
    ($run:ident, $node:ident => bodies) => {
        assert_eq!($run($node).unwrap().0[0].as_deref(), Some(&[tests::extrinsic()][..]));
    };
    ($run:ident, $node:ident => pins) => { assert_eq!($run($node).unwrap().len(), 2); };
    ($run:ident, $node:ident => runtime) => { assert_eq!($run($node).unwrap(), [tests::large()]); };
}

pub(crate) use sample;

pub(crate) fn known(open: &Open) -> Vec<H256> {
    vec![open.latest.1, H256::zero()]
}

pub(crate) fn hash(open: &Open) -> Vec<[u8; 32]> {
    vec![open.code.as_ref().unwrap().as_ref().unwrap().hash]
}

pub(crate) fn timed() -> Vec<u32> {
    vec![0, FIRST]
}

pub(crate) fn entry() -> Entry {
    Entry::Main(shukuzo_core::merkle::Key::Prefix([7; 32]))
}

pub(crate) fn name() -> declared::StorageName {
    declared::StorageName {
        pallet: String::from("Test"),
        name: String::from("Item"),
        prefix: frame_decode::storage::encode_storage_key_prefix("Test", "Item"),
    }
}

pub(crate) fn layout() -> Vec<LayoutRequest> {
    vec![LayoutRequest {
        needed: declared::References::default(),
        states: FIRST..=LAST,
        usage: declared::ValueUse::Always,
    }]
}

pub(crate) fn key() -> Vec<u8> {
    [[7; 32].as_slice(), &0_u32.encode()].concat()
}

pub(crate) fn pairs() -> Vec<(Option<Vec<u8>>, u32)> {
    vec![(Some(key()), 4094), (Some(key()), 4095), (None, 4095)]
}

pub(crate) fn history() -> Vec<Requested> {
    vec![Requested { entries: BTreeSet::from([entry(), Entry::Extrinsics]), blocks: FIRST..=LAST }]
}

pub(crate) fn method() -> Method {
    Method::Api { name: String::from("Test.large"), export: String::from("Test_large") }
}

pub(crate) fn pair(view: ReadView) -> (UnixStream, std::thread::JoinHandle<Result<(), Failure>>) {
    socket_pair(Publication::capture(view, None, None).unwrap().unwrap())
}

fn socket_pair(
    publication: Publication,
) -> (UnixStream, std::thread::JoinHandle<Result<(), Failure>>) {
    let (client, server) = UnixStream::pair().unwrap();
    (
        client,
        std::thread::spawn(move || serve(Arc::new(server), |socket| socket, Some(publication))),
    )
}

pub(crate) fn extrinsic() -> Vec<u8> {
    vec![4_u8, 1, 2, 3].encode()
}

pub(crate) fn large() -> Vec<u8> {
    vec![42; FRAME_BYTES + 1]
}

fn populated() -> (shukuzo_test_utils::directory::Scratch, Publication) {
    let metadata = runtime::storage_metadata(
        ("Test", 1),
        "Test",
        "Item",
        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let version =
        runtime::version("generated", 1, 1, &[("Core", 4), ("Metadata", 1), ("AuraApi", 1)]);
    let code = runtime::module(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata", metadata.encode().encode()),
        ("AuraApi_slot_duration", 1000_u64.encode()),
        ("Test_large", large()),
    ]);
    let states = (0..3_u32)
        .map(|block| {
            BTreeMap::from([
                (Vec::from(sp_storage::well_known_keys::CODE), code.clone()),
                (key(), block.encode()),
                (name().prefix.to_vec(), block.encode()),
            ])
        })
        .collect();
    let body = sp_runtime::OpaqueExtrinsic::from_bytes(&extrinsic()).unwrap();
    let (directory, store, _, _) =
        crate::history::tests::closed(states, [Vec::new(), vec![body], Vec::new()], Some(42), &[]);
    let wasm = runtime::executor().for_state_machine();
    let executor = Arc::new(
        sc_service::LocalCallExecutor::new(
            Arc::clone(&store),
            wasm.clone(),
            sc_service::ClientConfig::default(),
            sc_client_api::execution_extensions::ExecutionExtensions::new(None, Arc::new(wasm)),
        )
        .unwrap(),
    );
    (directory, Publication::capture(store.read_view(), None, Some(executor)).unwrap().unwrap())
}

#[test]
fn every_request_matches_the_captured_publication() {
    // A shared cache would let the direct read pay for the socket read.
    let (_directory, store) = populated();
    let (_other, publication) = populated();
    let (socket, server) = socket_pair(store);
    let client = Client::connect(socket).unwrap().unwrap();
    assert_eq!(client.open.encode(), publication.open.encode());
    let mut direct = Node::try_new(
        publication,
        Budget::try_new(CALL_BYTES).unwrap(),
        Arc::new(Mutex::new(Vec::new())),
    )
    .unwrap();
    compare(&client, &mut direct);
    let error = client
        .runtime_calls(method(), vec![(LAST, Vec::new()), (LAST + 1, Vec::new())])
        .unwrap_err();
    assert!(matches!(error, Failure::Status { .. }));
    assert_eq!(client.runtime_calls(method(), inputs()).unwrap(), [large()]);
    drop(client);
    server.join().unwrap().unwrap();
}

#[test]
fn malformed_requests_release_all_captures() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let baseline = Arc::strong_count(&store);
    for (invalid, expected) in [
        ((0_u8, vec![0_u8; MAX_REQUEST_BYTES]), Failure::Oversized),
        ((255, Vec::new()), Failure::Malformed),
        ((0, vec![255]), Failure::Malformed),
    ] {
        let (socket, server) = pair(store.read_view());
        let client = Client::connect(socket).unwrap().unwrap();
        let _ = client.history(history()).unwrap();
        let _ = client.pin(vec![4095]).unwrap();
        assert!(Arc::strong_count(&store) > baseline);
        let _ = client.wire.lock().call::<(), _>(&invalid).unwrap_err();
        assert_eq!(server.join().unwrap(), Err(expected));
        assert_eq!(Arc::strong_count(&store), baseline);
    }
}

#[test]
fn a_short_prefix_and_a_broken_pipe_both_end_the_call() {
    let (mut worker, server) = UnixStream::pair().unwrap();
    worker.write_all(&[0]).unwrap();
    drop(worker);
    assert_eq!(wire::request::<u8>(&server, &mut Charge::default()), Err(Failure::Closed));
    let mut frames = Frames::new(Arc::new(server), |socket| socket);
    assert_eq!(frames.reply(&Ok(())), Err(Failure::Closed));
}

#[test]
fn the_decoded_request_fits_the_same_account_as_its_frame() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let baseline = Arc::strong_count(&store);
    let (socket, server) = pair(store.read_view());
    let client = Client::connect(socket).unwrap().unwrap();
    let _ = client.history(history()).unwrap();
    let request = Request::Pairs(Pairs {
        entry: entry(),
        pairs: vec![(None, FIRST); 800_000],
        provenance: Provenance::Applied,
    });
    // The trailing byte would be malformed if the decoder ever reached it.
    let request = (request, 0_u8);
    assert!(request.encoded_size() < MAX_REQUEST_BYTES);
    assert_eq!(client.wire.lock().call::<(), _>(&request), Err(Failure::Limit));
    assert_eq!(server.join().unwrap(), Err(Failure::Limit));
    assert_eq!(Arc::strong_count(&store), baseline);
}

#[test]
fn a_scan_takes_one_round_trip_per_batch() {
    let (_directory, store, _, _) = crate::history::tests::store(64, None);
    let (socket, server) = pair(store.read_view());
    let requests = crate::probe::tests::Watch::requests(&socket);
    let client = Client::connect(socket).unwrap().unwrap();
    let id = client.history(history()).unwrap();
    let scan = client
        .scan(id, file::Storage::Changes(entry()), FIRST..=LAST, Direction::Forward, None)
        .unwrap();
    let mut batches = 0;
    let mut rows = 0;
    loop {
        let (versions, batch) = client.visit(scan, NonZeroU32::new(8).unwrap()).unwrap();
        if !batch.continued {
            break;
        }
        batches += 1;
        rows += versions.0.len();
    }
    assert_eq!(rows, 128);
    assert!(batches > 1);
    assert_eq!(requests.passes(), 3 + batches);
    drop(client);
    server.join().unwrap().unwrap();
}

pub(crate) fn points() -> Vec<u32> {
    vec![FIRST, LAST]
}

pub(crate) fn blocks() -> Blocks {
    FIRST..=LAST
}

pub(crate) fn instants() -> Vec<(i128, String)> {
    vec![(i128::from(FIRST) * 1_000_000_000, String::from("first"))]
}

pub(crate) fn states() -> Blocks {
    4092..=LAST
}

pub(crate) fn prefix() -> Vec<u8> {
    vec![7; 32]
}

pub(crate) fn entries() -> BTreeSet<Entry> {
    BTreeSet::from([entry()])
}

pub(crate) fn changes() -> file::Storage {
    file::Storage::Changes(entry())
}

pub(crate) fn ranges() -> Vec<Blocks> {
    vec![FIRST..=FIRST, LAST..=LAST]
}

pub(crate) fn digest() -> Vec<u8> {
    Occurrence::hash_prefix(&sp_core::hashing::blake2_256(&extrinsic())).as_slice().encode()
}

pub(crate) fn inputs() -> Calls {
    vec![(4095, Vec::new())]
}

#[test]
fn ten_thousand_scans_exhaust_only_their_own_call() {
    let (_directory, store, _, _) = crate::history::tests::store(8, None);
    let (other_socket, other_server) = pair(store.read_view());
    let other = Client::connect(other_socket).unwrap().unwrap();
    let baseline = Arc::strong_count(&store);
    let (socket, server) = pair(store.read_view());
    let client = Client::connect(socket).unwrap().unwrap();
    let id = client.history(history()).unwrap();
    let error = (0..10_000)
        .try_for_each(|_| {
            let scan = client.scan(
                id,
                file::Storage::Changes(entry()),
                blocks(),
                Direction::Forward,
                None,
            )?;
            client.visit(scan, NonZeroU32::MIN).map(|_| ())
        })
        .unwrap_err();
    assert_eq!(error, Failure::Limit);
    let status = Status::from(crate::wording(&error.into_error()));
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert!(status.message().contains("CALL_BYTES"));
    assert_eq!(server.join().unwrap(), Err(Failure::Limit));
    assert_eq!(Arc::strong_count(&store), baseline);
    let _ = other.history(history()).unwrap();
    drop(other);
    other_server.join().unwrap().unwrap();
}

#[test]
fn a_body_larger_than_a_frame_arrives_whole() {
    let code = runtime::metadata_code(1, 1, runtime::empty_metadata());
    let state = BTreeMap::from([(Vec::from(sp_storage::well_known_keys::CODE), code)]);
    let bytes = vec![4_u8; 10 << 20].encode();
    let body = sp_runtime::OpaqueExtrinsic::from_bytes(&bytes).unwrap();
    let (_directory, store, _, _) = crate::history::tests::imported(
        vec![state; 3],
        [Vec::new(), vec![body], Vec::new()],
        None,
        &[],
        false,
    );
    let (socket, server) = pair(store.read_view());
    let client = Client::connect(socket).unwrap().unwrap();
    let id = client.history(history()).unwrap();
    // A later failure discards even the frames already sent for the first block.
    let error = client.bodies(id, vec![FIRST, LAST + 1]).unwrap_err();
    assert!(matches!(error, Failure::MissingHistory(_) | Failure::Status { .. }));
    let (bodies, _) = client.bodies(id, vec![FIRST]).unwrap();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0].as_deref(), Some(&[bytes][..]));
    drop(client);
    server.join().unwrap().unwrap();
}
