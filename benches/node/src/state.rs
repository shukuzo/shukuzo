use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::ProofProvider as _;
use sc_network::config::ProtocolId;
use sc_network::{Litep2pNetworkBackend, PeerId};
use sc_network_sync::state_request_handler::StateRequestHandler;
use sc_network_sync::{StateRequest, StateResponse};
use shukuzo_core::block::Block;
use shukuzo_test_utils::bench;

use crate::network;

// reason: the SDK state handler's response limit is private; collection uses the same limit.
const RESPONSE_BYTES: usize = 2 << 20;

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let built = network::prepare(network::Fixture { sizes: &[], ..Default::default() });
    let client = network::client(&built);
    let (handler, config) = StateRequestHandler::<Block, _>::new::<Litep2pNetworkBackend>(
        &ProtocolId::from("bench"),
        None,
        Arc::clone(&client),
        1,
    );
    let inbound = config.inbound_queue.unwrap();
    let task = runtime.spawn(handler.run());
    // reason: each handler must see all three peers before one repeats; proof and raw requests
    // share its two-entry history because the SDK's request key omits no_proof.
    let peers = [PeerId::random(), PeerId::random(), PeerId::random()];
    let mut peers = peers.iter().cycle();
    let mut answer =
        |payload: &[u8]| network::request(&runtime, &inbound, payload, *peers.next().unwrap());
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
            for (proof, no_proof) in [("with proof", false), ("without proof", true)] {
                let payload = prost_sdk::Message::encode_to_vec(&StateRequest {
                    block: hash.encode(),
                    start: cursor.clone(),
                    no_proof,
                });
                let bytes = answer(&payload);
                let response =
                    <StateResponse as prost_sdk::Message>::decode(bytes.as_slice()).unwrap();
                assert_eq!(response.proof.is_empty(), no_proof);
                let name = format!("state request of {count} keys {proof} {place}");
                bench::bench(&name, 100, || answer(&payload));
                if no_proof {
                    bench::bench(
                        &format!("collect {count} state keys without proof {place}"),
                        100,
                        || client.storage_collection(hash, &cursor, RESPONSE_BYTES).unwrap(),
                    );
                } else {
                    bench::bench(
                        &format!("collect {count} state keys with proof {place}"),
                        100,
                        || client.read_proof_collection(hash, &cursor, RESPONSE_BYTES).unwrap(),
                    );
                }
            }
        }
    }
    drop(inbound);
    runtime.block_on(task).unwrap();
}
