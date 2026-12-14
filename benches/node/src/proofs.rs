use std::collections::HashMap;

use jsonrpsee::rpc_params;
use sc_client_api::ProofProvider as _;
use sc_rpc_api::state::{ReadProof, StateApiServer as _};
use serde_json::json;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_trie::StorageProof;

use crate::{calls, cases, network};

pub(crate) fn run() {
    calls::run(|calls| {
        let executor = calls::executor();
        let (sdk, _) = calls::state(&calls.built.client, executor.clone());
        let (memory, _) = calls::state(&calls.built.memory, executor);
        let mut inputs = vec![("1 absent key".to_owned(), vec![network::KEYS])];
        for count in [1, 16, 256] {
            inputs.extend(cases::indices(count, "present"));
        }
        for (place, number) in
            network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
        {
            let header = &calls.built.headers[number as usize];
            let hash = header.hash();
            let state = calls.built.client.state_at(hash).unwrap();
            let memory_state = calls.built.memory.state_at(hash).unwrap();
            for (shape, indices) in &inputs {
                let keys: Vec<_> =
                    indices.iter().map(|index| StorageKey(network::key(*index))).collect();
                let expected: HashMap<_, _> = indices
                    .iter()
                    .map(|index| {
                        let value = if *index >= network::KEYS {
                            None
                        } else {
                            let mut value = vec![
                                9;
                                match index {
                                    0 => 1,
                                    1 => 16,
                                    2 => 256,
                                    _ => 64,
                                }
                            ];
                            if *index == network::KEYS - 1 {
                                value[..4].copy_from_slice(&number.to_le_bytes());
                            }
                            Some(value)
                        };
                        (network::key(*index), value)
                    })
                    .collect();
                let answer = sdk.read_proof(keys.clone(), Some(hash)).unwrap();
                assert_eq!(answer.at, hash);
                assert_eq!(memory.read_proof(keys.clone(), Some(hash)).unwrap(), answer);
                let proof = StorageProof::new(answer.proof.iter().map(|node| node.0.clone()));
                assert_eq!(
                    calls
                        .built
                        .client
                        .read_proof(hash, &mut keys.iter().map(|key| key.0.as_slice()))
                        .unwrap(),
                    proof
                );
                assert_eq!(
                    sp_state_machine::prove_read_on_trie_backend(
                        state.as_trie_backend(),
                        keys.iter().map(|key| &key.0)
                    )
                    .unwrap(),
                    proof
                );
                assert_eq!(
                    sp_state_machine::prove_read_on_trie_backend(
                        memory_state.as_trie_backend(),
                        keys.iter().map(|key| &key.0)
                    )
                    .unwrap(),
                    proof
                );
                assert_eq!(
                    sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                        header.state_root,
                        proof.clone(),
                        keys.iter().map(|key| &key.0)
                    )
                    .unwrap(),
                    expected
                );
                let mut wrong_root = header.state_root;
                wrong_root.0[0] ^= 1;
                let _ = sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                    wrong_root,
                    proof.clone(),
                    keys.iter().map(|key| &key.0),
                )
                .unwrap_err();
                let _ = sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                    header.state_root,
                    StorageProof::empty(),
                    keys.iter().map(|key| &key.0),
                )
                .unwrap_err();
                let request = serde_json::to_string(&json!({
                    "jsonrpc": "2.0", "id": 1, "method": "state_getReadProof", "params": [&keys, hash],
                })).unwrap();
                let wire: ReadProof<H256> = serde_json::from_value(
                    calls.call("state_getReadProof", rpc_params![&keys, hash]),
                )
                .unwrap();
                assert_eq!(wire, answer);
                let response: serde_json::Value =
                    serde_json::from_str(&calls.local(&request)).unwrap();
                let local: ReadProof<H256> =
                    serde_json::from_value(response["result"].clone()).unwrap();
                assert_eq!(local, answer);
                shukuzo_test_utils::bench::bench(
                    &format!("state_getReadProof of {shape} {place}"),
                    100,
                    || calls.call("state_getReadProof", rpc_params![&keys, hash]),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("transportless read proof of {shape} {place}"),
                    100,
                    || calls.local(&request),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("SDK read proof of {shape} {place}"),
                    100,
                    || sdk.read_proof(keys.clone(), Some(hash)).unwrap(),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("client read proof of {shape} {place}"),
                    100,
                    || {
                        calls
                            .built
                            .client
                            .read_proof(hash, &mut keys.iter().map(|key| key.0.as_slice()))
                            .unwrap()
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("captured read proof of {shape} {place}"),
                    100,
                    || {
                        sp_state_machine::prove_read_on_trie_backend(
                            state.as_trie_backend(),
                            keys.iter().map(|key| &key.0),
                        )
                        .unwrap()
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("SDK memory captured read proof of {shape} {place}"),
                    100,
                    || {
                        sp_state_machine::prove_read_on_trie_backend(
                            memory_state.as_trie_backend(),
                            keys.iter().map(|key| &key.0),
                        )
                        .unwrap()
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("check read proof of {shape} {place}"),
                    100,
                    || {
                        sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                            header.state_root,
                            proof.clone(),
                            keys.iter().map(|key| &key.0),
                        )
                        .unwrap()
                    },
                );
                shukuzo_test_utils::bench::bench(
                    &format!("encode read proof of {shape} as JSON {place}"),
                    100,
                    || serde_json::to_vec(&answer).unwrap(),
                );
            }
        }
    });
}
