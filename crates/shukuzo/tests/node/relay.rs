//! In-process sc-network peers of the SDK's block relay without sync: each registers the
//! SDK's block request protocol and supplied request protocols, announces genesis as its best
//! block, as an empty node's block-announces handshake does, so no sync requests anything of it,
//! and accepts every block-announces substream.

use std::sync::Arc;

use sc_client_api::BlockBackend;
use sc_network::config::{
    FullNetworkConfiguration, MultiaddrWithPeerId, NetworkConfiguration, NodeKeyConfig,
    NotificationHandshake, Params, PeerStore as _, ProtocolId, Role, SetConfig, TransportConfig,
};
use sc_network::multiaddr::Protocol;
use sc_network::service::traits::{NetworkService, NotificationEvent, ValidationResult};
use sc_network::{Litep2pNetworkBackend, NetworkBackend, NetworkStateInfo as _, PeerId};
use sc_network_common::role::Roles;
use sc_network_common::sync::message::BlockAnnouncesHandshake;
use sc_network_sync::block_request_handler::BlockRequestHandler;
use sc_network_sync::service::network::NetworkServiceProvider;
use shukuzo_core::block::Block;
use sp_blockchain::HeaderBackend;
use sp_core::H256;
use tokio::task::JoinSet;

/// A serving peer's dial address and tasks, which dropping the peer cancels.
pub(crate) struct Peer {
    pub address: MultiaddrWithPeerId,
    pub network: Arc<dyn NetworkService>,
    pub connected: tokio::sync::watch::Receiver<Option<PeerId>>,
    tasks: JoinSet<&'static str>,
    chain: crate::node::Chain,
    #[expect(dead_code, reason = "the executor keeps network tasks alive until the peer drops")]
    executor: sc_service::TaskManager,
}

impl Peer {
    /// Cancels the peer's tasks and waits for them to end, so the client its block request
    /// handler serves is released.
    pub(crate) async fn stop(mut self) {
        shukuzo_test_utils::wait::completed("the relay peer tasks stop", self.tasks.shutdown())
            .await;
    }
}

impl crate::node::Mortal for Peer {
    fn died(&mut self) -> core::pin::Pin<Box<dyn Future<Output = String> + Send + '_>> {
        // reason: each of the peer's tasks runs for as long as the peer does, so the first to end
        // ends the peer.
        Box::pin(async move {
            match self.tasks.join_next().await {
                Some(ended) => format!("its task ended ({ended:?})"),
                None => "the relay has no running tasks".to_owned(),
            }
        })
    }

    fn standing(&self) -> crate::node::Standing {
        crate::node::standing(&self.chain)
    }
}

/// A peer serving `client`'s blocks through the SDK's block request handler, whose boot nodes are
/// `known`, also registering `protocols`.
pub(crate) fn peer<C: HeaderBackend<Block> + BlockBackend<Block> + Send + Sync + 'static>(
    client: Arc<C>,
    known: &[&MultiaddrWithPeerId],
    fork_id: Option<&str>,
    protocols: Vec<
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
    >,
) -> Peer {
    let genesis = client.info().genesis_hash;
    let chain: crate::node::Chain = client.clone();
    let mut network =
        NetworkConfiguration::new("relay", "shukuzo-test", NodeKeyConfig::default(), None);
    // reason: the transport binds the port it is given, so the bound address is read back from
    // the network instead of reserving a port that another process could take in between.
    network.listen_addresses = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    network.transport = TransportConfig::Normal { enable_mdns: false, allow_private_ip: true };
    network.allow_non_globals_in_dht = true;
    network.boot_nodes = known.iter().copied().cloned().collect();
    let mut config =
        FullNetworkConfiguration::<Block, H256, Litep2pNetworkBackend>::new(&network, None);
    // reason: only the block downloader, which a relay drops, sends through the network handle, so
    // no provider serves it.
    let relay = BlockRequestHandler::new::<Litep2pNetworkBackend>(
        NetworkServiceProvider::new().handle(),
        &ProtocolId::from("shukuzo-test"),
        fork_id,
        client,
        network.default_peers_set.in_peers as usize + network.default_peers_set.out_peers as usize,
    );
    config.add_request_response_protocol(relay.request_response_config);
    for protocol in protocols {
        config.add_request_response_protocol(protocol);
    }
    let metrics =
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::register_notification_metrics(None);
    let block_announce_protocol = match fork_id {
        Some(fork) => format!("/{}/{fork}/block-announces/1", hex::encode(genesis)),
        None => format!("/{}/block-announces/1", hex::encode(genesis)),
    };
    let (block_announce_config, mut announces) =
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::notification_config(
            block_announce_protocol.into(),
            Vec::new(),
            1 << 20,
            Some(NotificationHandshake::new(BlockAnnouncesHandshake::<Block>::build(
                Roles::FULL,
                0,
                genesis,
                genesis,
            ))),
            SetConfig::default(),
            metrics.clone(),
            config.peer_store_handle(),
        );
    let mut tasks = JoinSet::new();
    let store = config.take_peer_store();
    let _ = tasks.spawn(async move {
        store.run().await;
        "peer store"
    });
    let executor = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let spawn = executor.spawn_handle();
    let backend = Litep2pNetworkBackend::new(Params::<Block, H256, Litep2pNetworkBackend> {
        role: Role::Full,
        executor: Box::new(move |future| {
            spawn.spawn("network", None, future);
        }),
        network_config: config,
        protocol_id: ProtocolId::from("shukuzo-test"),
        genesis_hash: genesis,
        fork_id: fork_id.map(str::to_owned),
        metrics_registry: None,
        block_announce_config,
        bitswap_config: None,
        notification_metrics: metrics,
    })
    .unwrap();
    let network = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::network_service(&backend);
    let _ = tasks.spawn(async move {
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::run(backend).await;
        "network"
    });
    let mut server = relay.server;
    let _ = tasks.spawn(async move {
        server.run().await;
        "block request handler"
    });
    let (connected, opened) = tokio::sync::watch::channel(None);
    let _ = tasks.spawn(async move {
        while let Some(event) = announces.next_event().await {
            match event {
                NotificationEvent::ValidateInboundSubstream {
                    result_tx,
                    peer: _,
                    handshake: _,
                } => {
                    #[expect(
                        clippy::let_underscore_must_use,
                        reason = "a substream whose validation was abandoned needs no result"
                    )]
                    let _: Result<(), ValidationResult> = result_tx.send(ValidationResult::Accept);
                }
                NotificationEvent::NotificationStreamOpened {
                    peer,
                    direction: _,
                    handshake: _,
                    negotiated_fallback: _,
                } => {
                    let _previous = connected.send_replace(Some(peer));
                }
                NotificationEvent::NotificationStreamClosed { peer: _ }
                | NotificationEvent::NotificationReceived { peer: _, notification: _ } => {}
            }
        }
        "block announces"
    });
    let peer_id = network.local_peer_id();
    // reason: the network binds only the one listen address above, and litep2p names each bound
    // address with the local peer id appended.
    let mut multiaddr = network.listen_addresses().remove(0);
    assert!(matches!(multiaddr.pop(), Some(Protocol::P2p(_))), "{multiaddr}");
    Peer {
        address: MultiaddrWithPeerId { multiaddr, peer_id },
        network,
        connected: opened,
        tasks,
        chain,
        executor,
    }
}
