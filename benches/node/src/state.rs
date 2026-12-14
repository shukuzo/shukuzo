//! State pages answered by the SDK's handler, beside its collection calls, the same handler
//! over the SDK's in-memory backend, and protobuf encoding of the same response.
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::{BlockBackend, CompactProof, ProofProvider};
use sc_network::config::ProtocolId;
use sc_network::request_responses::IncomingRequest;
use sc_network::{Litep2pNetworkBackend, PeerId};
use sc_network_sync::state_request_handler::StateRequestHandler;
use sc_network_sync::{StateRequest, StateResponse};
use shukuzo_core::block::Block;
use shukuzo_test_utils::bench;
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

use crate::network;

// reason: the SDK state handler's response limit is private; collection uses the same limit.
const RESPONSE_BYTES: usize = 2 << 20;

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let built = network::prepare();
    let (native, native_task) = serve(&runtime, Arc::clone(&built.client));
    let (memory, memory_task) = serve(&runtime, Arc::clone(&built.memory));
    // reason: each handler must see all three peers before one repeats; proof and raw requests
    // share its two-entry history because the SDK's request key omits no_proof.
    let peers = [PeerId::random(), PeerId::random(), PeerId::random()];
    let mut native_peers = peers.iter().cycle();
    let mut memory_peers = peers.iter().cycle();
    let mut answer = |payload: &[u8]| {
        network::request(&runtime, &native, payload, *native_peers.next().unwrap())
    };
    let mut memory_answer = |payload: &[u8]| {
        network::request(&runtime, &memory, payload, *memory_peers.next().unwrap())
    };
    for (place, number) in
        network::places().into_iter().filter(|(_, number)| *number >= network::FIRST)
    {
        let header = &built.headers[number as usize];
        let hash = header.hash();
        for count in [1, 16, network::KEYS, network::KEYS + 1] {
            let cursor = if count == network::KEYS + 1 {
                Vec::new()
            } else if count == network::KEYS {
                vec![sp_storage::well_known_keys::CODE.to_vec()]
            } else {
                vec![network::key(network::KEYS - count - 1)]
            };
            let expected = built.memory.storage_collection(hash, &cursor, RESPONSE_BYTES).unwrap();
            assert_eq!(expected.len(), 1);
            assert!(expected[0].1);
            assert_eq!(expected[0].0.key_values.len(), count as usize);
            let mut value = vec![9; 64];
            value[..4].copy_from_slice(&number.to_le_bytes());
            assert_eq!(
                expected[0].0.key_values.last().unwrap(),
                &(network::key(network::KEYS - 1), value),
            );
            if number != network::LAST {
                let head = built
                    .memory
                    .storage_collection(
                        built.headers[network::LAST as usize].hash(),
                        &cursor,
                        RESPONSE_BYTES,
                    )
                    .unwrap();
                assert!(expected != head);
            }
            for (proof, no_proof) in [("with proof", false), ("without proof", true)] {
                let payload = prost_sdk::Message::encode_to_vec(&StateRequest {
                    block: hash.encode(),
                    start: cursor.clone(),
                    no_proof,
                });
                let bytes = answer(&payload);
                assert_eq!(bytes, memory_answer(&payload));
                let response =
                    <StateResponse as prost_sdk::Message>::decode(bytes.as_slice()).unwrap();
                if no_proof {
                    assert_eq!(response.proof, Vec::<u8>::new());
                    assert_eq!(response.entries.len(), 1);
                    assert_eq!(response.entries[0].state_root, Vec::<u8>::new());
                    assert!(response.entries[0].complete);
                    assert_eq!(
                        response.entries[0]
                            .entries
                            .iter()
                            .map(|entry| (entry.key.clone(), entry.value.clone()))
                            .collect::<Vec<_>>(),
                        expected[0].0.key_values,
                    );
                    let direct =
                        built.client.storage_collection(hash, &cursor, RESPONSE_BYTES).unwrap();
                    assert!(direct == expected);
                } else {
                    assert_eq!(response.entries, []);
                    let decoded = CompactProof::decode_all(&mut response.proof.as_slice()).unwrap();
                    let (values, incomplete) = built
                        .memory
                        .verify_range_proof(header.state_root, decoded, &cursor)
                        .unwrap();
                    assert_eq!(incomplete, 0);
                    assert_eq!(values.0.len(), 1);
                    assert_eq!(values.0[0].key_values, expected[0].0.key_values);
                    let (direct, collected) =
                        built.client.read_proof_collection(hash, &cursor, RESPONSE_BYTES).unwrap();
                    assert_eq!(collected, count);
                    assert_eq!(direct.encode(), response.proof);
                }
                let name = format!("state request of {count} keys {proof} {place}");
                bench::bench(&name, 100, || answer(&payload));
                bench::bench(&format!("SDK memory {name}"), 100, || memory_answer(&payload));
                if no_proof {
                    bench::bench(
                        &format!("collect {count} state keys without proof {place}"),
                        100,
                        || built.client.storage_collection(hash, &cursor, RESPONSE_BYTES).unwrap(),
                    );
                    bench::bench(
                        &format!("SDK memory collect {count} state keys without proof {place}"),
                        100,
                        || built.memory.storage_collection(hash, &cursor, RESPONSE_BYTES).unwrap(),
                    );
                } else {
                    bench::bench(
                        &format!("collect {count} state keys with proof {place}"),
                        100,
                        || {
                            built
                                .client
                                .read_proof_collection(hash, &cursor, RESPONSE_BYTES)
                                .unwrap()
                        },
                    );
                    bench::bench(
                        &format!("SDK memory collect {count} state keys with proof {place}"),
                        100,
                        || {
                            built
                                .memory
                                .read_proof_collection(hash, &cursor, RESPONSE_BYTES)
                                .unwrap()
                        },
                    );
                }
                bench::bench(&format!("protobuf {name}"), 100, || {
                    prost_sdk::Message::encode_to_vec(&response)
                });
            }
        }
    }
    drop((native, memory));
    runtime.block_on(async {
        native_task.await.unwrap();
        memory_task.await.unwrap();
    });
}

fn serve<C: BlockBackend<Block> + ProofProvider<Block> + Send + Sync + 'static>(
    runtime: &Runtime,
    client: Arc<C>,
) -> (async_channel::Sender<IncomingRequest>, JoinHandle<()>) {
    let (handler, config) = StateRequestHandler::<Block, _>::new::<Litep2pNetworkBackend>(
        &ProtocolId::from("bench"),
        None,
        client,
        1,
    );
    let inbound = config.inbound_queue.unwrap();
    let task = runtime.spawn(handler.run());
    (inbound, task)
}
