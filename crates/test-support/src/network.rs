//! An in-process sc-network peer for SDK reputation checks.

use std::sync::Arc;

use futures::FutureExt as _;
use sc_network::config::{
    FullNetworkConfiguration, NetworkConfiguration, NodeKeyConfig, Params, PeerStore as _,
    ProtocolId, Role, SetConfig, TransportConfig,
};
use sc_network::service::traits::NetworkService;
use sc_network::{Litep2pNetworkBackend, NetworkBackend, ProtocolName};
use sp_core::H256;

use crate::spec::Block;

/// The network; a task owns its block-announce service.
pub struct Peer {
    network: Arc<dyn NetworkService>,
    spawner: sc_service::SpawnEssentialTaskHandle,
    ended: futures::future::Shared<futures::future::BoxFuture<'static, String>>,
}

impl Peer {
    pub const fn network(&self) -> &Arc<dyn NetworkService> {
        &self.network
    }

    pub fn spawn<F: Future<Output = ()> + Send + 'static>(&self, name: &'static str, future: F) {
        self.spawner.spawn(name, None, future);
    }

    pub async fn died(&self) -> String {
        self.ended.clone().await
    }
}

pub async fn died<'peer, I: IntoIterator<Item = &'peer Peer>>(
    receiver: &'peer Peer,
    peers: I,
) -> String {
    let ended = core::iter::once(receiver).chain(peers).map(|peer| Box::pin(peer.died()));
    let (error, ..) = futures::future::select_all(ended).await;
    error
}

/// A chain peer listening on a local TCP port.
pub fn peer(genesis: &H256) -> Peer {
    configured(genesis, &[], None)
}

/// A chain peer whose block-announce service is polled, so its peer set answers queries such as
/// the reserved peers, as a node's sync engine has it; it validates no inbound substream.
pub fn polled_peer(genesis: &H256) -> Peer {
    let loopback = vec!["/ip4/127.0.0.1/tcp/0".parse().expect("the loopback address parses")];
    listening(genesis, &[], None, loopback, Announces::Polled)
}

/// A peer with no listening addresses.
pub fn unbound_peer(genesis: &H256) -> Peer {
    listening(genesis, &[], None, Vec::new(), Announces::Held)
}

/// What a peer's task does with its block-announce service.
#[derive(Clone, Copy)]
enum Announces {
    /// Holds it, so the network keeps the protocol.
    Held,
    /// Polls it, so its peer set answers queries.
    Polled,
}

/// A [`polled_peer`] that also speaks the request-response protocol `config` describes, with
/// `peers` as its boot nodes.
pub fn polled_request_peer(
    genesis: &H256,
    peers: &[&Peer],
    config: <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
) -> Peer {
    let loopback = vec!["/ip4/127.0.0.1/tcp/0".parse().expect("the loopback address parses")];
    listening(genesis, peers, Some(config), loopback, Announces::Polled)
}

pub fn request_peer(
    genesis: &H256,
    peers: &[&Peer],
    config: <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
) -> Peer {
    configured(genesis, peers, Some(config))
}

fn configured(
    genesis: &H256,
    peers: &[&Peer],
    request: Option<
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
    >,
) -> Peer {
    listening(
        genesis,
        peers,
        request,
        vec!["/ip4/127.0.0.1/tcp/0".parse().expect("the loopback address parses")],
        Announces::Held,
    )
}

fn listening(
    genesis: &H256,
    peers: &[&Peer],
    request: Option<
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
    >,
    listen_addresses: Vec<sc_network::Multiaddr>,
    handling: Announces,
) -> Peer {
    let mut settings =
        NetworkConfiguration::new("peer", "shukuzo-test", NodeKeyConfig::default(), None);
    settings.listen_addresses = listen_addresses;
    settings.transport = TransportConfig::Normal { enable_mdns: false, allow_private_ip: true };
    settings.allow_non_globals_in_dht = true;
    settings.boot_nodes = peers
        .iter()
        .flat_map(|peer| {
            let peer_id = peer.network().local_peer_id();
            peer.network().listen_addresses().into_iter().map(move |multiaddr| {
                sc_network::config::MultiaddrWithPeerId { multiaddr, peer_id }
            })
        })
        .collect();
    let mut config =
        FullNetworkConfiguration::<Block, H256, Litep2pNetworkBackend>::new(&settings, None);
    if let Some(request) = request {
        config.add_request_response_protocol(request);
    }
    let metrics =
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::register_notification_metrics(None);
    let (block_announce_config, mut announces) =
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::notification_config(
            ProtocolName::from(format!("/{}/block-announces/1", hex::encode(genesis))),
            Vec::new(),
            1 << 20,
            None,
            SetConfig::default(),
            metrics.clone(),
            config.peer_store_handle(),
        );
    let mut tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None)
        .expect("the task manager starts");
    tasks.spawn_essential_handle().spawn("peer-store", None, config.take_peer_store().run());
    let spawn = tasks.spawn_handle();
    let backend = Litep2pNetworkBackend::new(Params::<Block, H256, Litep2pNetworkBackend> {
        role: Role::Full,
        executor: Box::new(move |future| {
            spawn.spawn("network", None, future);
        }),
        network_config: config,
        protocol_id: ProtocolId::from("shukuzo-test"),
        genesis_hash: *genesis,
        fork_id: None,
        metrics_registry: None,
        block_announce_config,
        bitswap_config: None,
        notification_metrics: metrics,
    })
    .expect("the network backend starts");
    let network = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::network_service(&backend);
    tasks.spawn_essential_handle().spawn(
        "network-worker",
        None,
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::run(backend),
    );
    tasks.spawn_essential_handle().spawn("announces", None, async move {
        match handling {
            Announces::Held => {
                let _held = announces;
                core::future::pending::<()>().await;
            }
            Announces::Polled => while announces.next_event().await.is_some() {},
        }
    });
    let peer = network.local_peer_id();
    Peer {
        network,
        spawner: tasks.spawn_essential_handle(),
        ended: async move { format!("peer {peer} task ended: {:?}", tasks.future().await) }
            .boxed()
            .shared(),
    }
}
