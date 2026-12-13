//! The state calls Finney's archive node answered at blocks 8,867,448 and 8,867,449
//! (`runtime-calls/calls.json`) through both executors, each over the storage proof it reads
//! (`state-calls`) and the runtime the blocks execute (`shapes/finney/runtime.code`).

use std::borrow::Cow;

use parity_scale_codec::{Decode as _, DecodeAll};
use sp_core::traits::{
    CallContext, CodeExecutor, ReadRuntimeVersionExt, RuntimeCode, WrappedRuntimeCode,
};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, OverlayedChanges, StateMachine};
use sp_trie::StorageProof;

use crate::Header;

/// One recorded call: its block, method, parameters and the trie nodes it reads.
type Recorded = (u32, String, Vec<u8>, StorageProof);

fn decode<T: DecodeAll>(path: &str) -> T {
    T::decode_all(&mut shukuzo_test_utils::vectors::protected(path).as_slice()).expect(path)
}

fn bytes(hex: &str) -> Vec<u8> {
    hex::decode(hex.strip_prefix("0x").expect("0x hex")).expect("hex")
}

/// `method` with `params` at `header`'s state, read only through `proof`, which must hold every
/// node the call reads under the header's state root, and the code whose hash the state holds.
fn call<E: CodeExecutor + sp_core::traits::ReadRuntimeVersion + Clone + 'static>(
    executor: &E,
    header: &Header,
    code: &[u8],
    recorded: &Recorded,
) -> Vec<u8> {
    let (number, method, params, proof) = recorded;
    let backend = sp_state_machine::create_proof_check_backend::<BlakeTwo256>(
        header.state_root,
        proof.clone(),
    )
    .expect("a proof under the header's state root");
    assert_eq!(
        backend.storage_hash(sp_core::storage::well_known_keys::CODE).expect("the :code leaf"),
        Some(BlakeTwo256::hash(code)),
        "block {number}: the state holds the runtime's code"
    );
    let heap_pages = backend
        .storage(sp_core::storage::well_known_keys::HEAP_PAGES)
        .expect(":heappages")
        .map(|pages| u64::decode(&mut pages.as_slice()).expect("heap pages"));
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(code));
    let runtime = RuntimeCode {
        code_fetcher: &fetcher,
        hash: BlakeTwo256::hash(code).as_bytes().to_vec(),
        heap_pages,
    };
    let mut extensions = sp_externalities::Extensions::default();
    extensions.register(ReadRuntimeVersionExt::new(executor.clone()));
    match StateMachine::new(
        &backend,
        &mut OverlayedChanges::default(),
        executor,
        method,
        params,
        &mut extensions,
        &runtime,
        // reason: `state_call` runs a call in the offchain context (`sc-rpc` `state/mod.rs`).
        CallContext::Offchain,
    )
    .execute()
    {
        Ok(answer) => answer,
        Err(error) => panic!("block {number}: {method}: {error}"),
    }
}

/// Each answer both executors give equals the archive node's: its bytes, or for the metadata
/// calls the length and SHA-256 the recording kept. Every call runs at once on its own thread, so
/// the test takes as long as its slowest call: a wrong answer from either executor still fails
/// it, naming the block and method.
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the threads its independent calls run on"
)]
#[test]
fn state_calls_answer_as_subtensor() {
    let code = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
    let headers: Vec<Header> = decode("state-calls/headers.scale");
    assert_eq!(headers[1].parent_hash, headers[0].hash());
    let recorded: Vec<Recorded> = decode("state-calls/calls.scale");
    let answers: serde_json::Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("runtime-calls/calls.json"))
            .expect("calls JSON");
    let answers: Vec<_> = answers["calls"]
        .as_array()
        .expect("calls")
        .iter()
        .filter(|answer| headers.iter().any(|header| answer["block_number"] == header.number))
        .collect();
    assert_eq!(recorded.len(), answers.len());
    let (sdk, ours) = (crate::sdk(), crate::ours());
    let header = |number: &u32| {
        headers.iter().find(|header| header.number == *number).expect("the call's block")
    };
    let results: Vec<(Vec<u8>, Vec<u8>)> = std::thread::scope(|scope| {
        let calls: Vec<_> = recorded
            .iter()
            .map(|recorded| {
                let header = header(&recorded.0);
                (
                    scope.spawn(|| call(&sdk, header, &code, recorded)),
                    scope.spawn(|| call(&ours, header, &code, recorded)),
                )
            })
            .collect();
        calls.into_iter().map(|(sdk, ours)| (sdk.join().unwrap(), ours.join().unwrap())).collect()
    });
    for (recorded, (result, ours)) in recorded.iter().zip(results) {
        let (number, method, params, _) = recorded;
        let header = header(number);
        let answer = answers
            .iter()
            .find(|answer| {
                answer["block_number"] == *number
                    && answer["method"] == method.as_str()
                    && bytes(answer["params_hex"].as_str().expect("params")) == *params
            })
            .expect("each recorded call answers one recorded state_call");
        assert_eq!(
            format!("{:?}", header.hash()),
            answer["block_hash"].as_str().expect("block hash"),
            "block {number}: the recorded header"
        );
        assert_eq!(ours, result, "block {number}: {method}");
        match answer["response_hex"].as_str() {
            Some(response) => assert_eq!(result, bytes(response), "block {number}: {method}"),
            None => {
                assert_eq!(answer["response_bytes"], result.len(), "block {number}: {method}");
                assert_eq!(
                    answer["response_sha256"],
                    hex::encode(sp_core::hashing::sha2_256(&result)),
                    "block {number}: {method}"
                );
            }
        }
    }
}
