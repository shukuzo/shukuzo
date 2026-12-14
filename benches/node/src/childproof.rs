use std::collections::HashMap;

use jsonrpsee::rpc_params;
use sc_client_api::ProofProvider as _;
use sc_rpc_api::child_state::ChildStateApiServer as _;
use sc_rpc_api::state::ReadProof;
use serde_json::json;
use sp_core::H256;
use sp_core::storage::StorageKey;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_storage::ChildInfo;
use sp_trie::StorageProof;

use crate::{calls, cases, enumeration, network};

pub(crate) fn run() {
    let child = ChildInfo::new_default(b"served");
    let missing = ChildInfo::new_default(b"missing");
    calls::run_child(&child, enumeration::key, |calls| {
        let executor = calls::executor();
        let (_, sdk) = calls::state(&calls.built.client, executor.clone());
        let (_, memory) = calls::state(&calls.built.memory, executor);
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
            for (child_name, selected) in
                [("a present child", &child), ("an absent child", &missing)]
            {
                let storage_key = selected.prefixed_storage_key();
                for (shape, indices) in &inputs {
                    let keys: Vec<_> = indices
                        .iter()
                        .map(|index| StorageKey(enumeration::key(*index, number)))
                        .collect();
                    let expected: HashMap<_, _> = indices
                        .iter()
                        .map(|index| {
                            let value = if selected == &missing || *index >= network::KEYS {
                                None
                            } else {
                                let mut value = vec![
                                    8;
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
                            (enumeration::key(*index, number), value)
                        })
                        .collect();
                    let answer = memory
                        .read_child_proof(storage_key.clone(), keys.clone(), Some(hash))
                        .unwrap();
                    assert_eq!(answer.at, hash);
                    assert_eq!(
                        sdk.read_child_proof(storage_key.clone(), keys.clone(), Some(hash))
                            .unwrap(),
                        answer
                    );
                    let proof = StorageProof::new(answer.proof.iter().map(|node| node.0.clone()));
                    let client = || {
                        calls
                            .built
                            .client
                            .read_child_proof(
                                hash,
                                selected,
                                &mut keys.iter().map(|key| key.0.as_slice()),
                            )
                            .unwrap()
                    };
                    let captured = || {
                        sp_state_machine::prove_child_read_on_trie_backend(
                            state.as_trie_backend(),
                            selected,
                            keys.iter().map(|key| &key.0),
                        )
                        .unwrap()
                    };
                    let memory_captured = || {
                        sp_state_machine::prove_child_read_on_trie_backend(
                            memory_state.as_trie_backend(),
                            selected,
                            keys.iter().map(|key| &key.0),
                        )
                        .unwrap()
                    };
                    let verify = || {
                        sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                            header.state_root,
                            proof.clone(),
                            selected,
                            keys.iter().map(|key| &key.0),
                        )
                        .unwrap()
                    };
                    assert_eq!(client(), proof);
                    assert_eq!(captured(), proof);
                    assert_eq!(memory_captured(), proof);
                    assert_eq!(verify(), expected);
                    let mut wrong_root = header.state_root;
                    wrong_root.0[0] ^= 1;
                    let _ = sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                        wrong_root,
                        proof.clone(),
                        selected,
                        keys.iter().map(|key| &key.0),
                    )
                    .unwrap_err();
                    let _ = sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                        header.state_root,
                        StorageProof::empty(),
                        selected,
                        keys.iter().map(|key| &key.0),
                    )
                    .unwrap_err();
                    let request = serde_json::to_string(&json!({
                        "jsonrpc": "2.0", "id": 1, "method": "state_getChildReadProof", "params": [&storage_key, &keys, hash],
                    })).unwrap();
                    let wire: ReadProof<H256> =
                        serde_json::from_value(calls.call(
                            "state_getChildReadProof",
                            rpc_params![&storage_key, &keys, hash],
                        ))
                        .unwrap();
                    assert_eq!(wire, answer);
                    let response: serde_json::Value =
                        serde_json::from_str(&calls.local(&request)).unwrap();
                    let local: ReadProof<H256> =
                        serde_json::from_value(response["result"].clone()).unwrap();
                    assert_eq!(local, answer);
                    let shape = format!("{shape} in {child_name} {place}");
                    let iterations = (128 / keys.len() as u32).clamp(2, 100);
                    shukuzo_test_utils::bench::bench(
                        &format!("state_getChildReadProof of {shape}"),
                        iterations,
                        || {
                            calls.call(
                                "state_getChildReadProof",
                                rpc_params![&storage_key, &keys, hash],
                            )
                        },
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("transportless child read proof of {shape}"),
                        iterations,
                        || calls.local(&request),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("SDK child read proof of {shape}"),
                        iterations,
                        || {
                            sdk.read_child_proof(storage_key.clone(), keys.clone(), Some(hash))
                                .unwrap()
                        },
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("client child read proof of {shape}"),
                        iterations,
                        client,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("captured child read proof of {shape}"),
                        iterations,
                        captured,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("SDK memory captured child read proof of {shape}"),
                        iterations,
                        memory_captured,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("check child read proof of {shape}"),
                        iterations,
                        verify,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("encode child read proof of {shape} as JSON"),
                        iterations,
                        || serde_json::to_vec(&answer).unwrap(),
                    );
                }
            }
        }
    });
}
