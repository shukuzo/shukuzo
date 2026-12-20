use parity_scale_codec::Encode as _;
use sc_network::config::ProtocolId;
use sc_network::{Litep2pNetworkBackend, PeerId};
use sc_network_common::sync::message::BlockAttributes;
use sc_network_sync::block_request::FromBlock;
use sc_network_sync::block_request_handler::BlockRequestHandler;
use sc_network_sync::service::network::NetworkServiceProvider;
use sc_network_sync::{BlockRequest, BlockResponse, Direction};
use shukuzo_core::block::Block;
use shukuzo_test_utils::bench;

use crate::network;

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let built = network::prepare(network::Fixture { sizes: &[], ..Default::default() });
    let handler = BlockRequestHandler::<Block, _>::new::<Litep2pNetworkBackend>(
        NetworkServiceProvider::new().handle(),
        &ProtocolId::from("bench"),
        None,
        network::client(&built),
        1,
    );
    let inbound = handler.request_response_config.inbound_queue.unwrap();
    let mut server = handler.server;
    let task = runtime.spawn(async move { server.run().await });
    // reason: the handler remembers two requests; three peers evict a request before it repeats.
    let peers = [PeerId::random(), PeerId::random(), PeerId::random()];
    let mut peers = peers.iter().cycle();
    let mut answer =
        |payload: &[u8]| network::request(&runtime, &inbound, payload, *peers.next().unwrap());
    for (place, number) in network::places() {
        for (shape, fields) in [
            ("headers", BlockAttributes::HEADER),
            ("bodies", BlockAttributes::BODY),
            ("justifications", BlockAttributes::JUSTIFICATION),
            (
                "headers bodies and justifications",
                BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION,
            ),
        ] {
            for (direction, order) in
                [(Direction::Ascending, "ascending"), (Direction::Descending, "descending")]
            {
                for count in [1, 16, 128] {
                    let available = match direction {
                        Direction::Ascending => network::LAST - number + 1,
                        Direction::Descending => number + 1,
                    };
                    if count > available {
                        continue;
                    }
                    let returned = if fields.contains(BlockAttributes::BODY) {
                        if number < network::FIRST {
                            0
                        } else {
                            match direction {
                                Direction::Ascending => count,
                                Direction::Descending => count.min(number - network::FIRST + 1),
                            }
                        }
                    } else {
                        count
                    };
                    let payload = prost_sdk::Message::encode_to_vec(&BlockRequest {
                        fields: fields.to_be_u32(),
                        from_block: Some(FromBlock::Number(number.encode())),
                        direction: direction as i32,
                        max_blocks: count,
                        support_multiple_justifications: false,
                    });
                    let bytes = answer(&payload);
                    let decoded =
                        <BlockResponse as prost_sdk::Message>::decode(bytes.as_slice()).unwrap();
                    assert_eq!(decoded.blocks.len(), returned as usize);
                    let name =
                        format!("{order} request of {count} {shape} {place} returning {returned}");
                    bench::bench(&name, 100, || answer(&payload));
                }
            }
        }
    }
    drop(inbound);
    runtime.block_on(task).unwrap();
}
