use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::HashSet;
use std::sync::Arc;

use jsonrpsee::core::async_trait;
use sc_network::config::MultiaddrWithPeerId;
use sc_network::{Multiaddr, NetworkPeers, ObservedRole, PeerId, ProtocolName, ReputationChange};

pub(crate) struct Peers {
    network: Arc<dyn NetworkPeers + Send + Sync>,
    connected: AtomicUsize,
}

impl Peers {
    pub(crate) fn new(network: Arc<dyn NetworkPeers + Send + Sync>) -> Self {
        Self { network, connected: AtomicUsize::new(0) }
    }

    pub(crate) fn store(&self, connected: usize) {
        self.connected.store(connected, Ordering::Relaxed);
    }
}

#[async_trait]
impl NetworkPeers for Peers {
    // plainstyle-allow(accessor-prefix): the method name is fixed by the NetworkPeers trait
    fn set_authorized_peers(&self, peers: HashSet<PeerId>) {
        self.network.set_authorized_peers(peers);
    }

    // plainstyle-allow(accessor-prefix): the method name is fixed by the NetworkPeers trait
    fn set_authorized_only(&self, reserved_only: bool) {
        self.network.set_authorized_only(reserved_only);
    }

    fn add_known_address(&self, peer_id: PeerId, addr: Multiaddr) {
        self.network.add_known_address(peer_id, addr);
    }

    fn report_peer(&self, peer_id: PeerId, cost_benefit: ReputationChange) {
        self.network.report_peer(peer_id, cost_benefit);
    }

    fn peer_reputation(&self, peer_id: &PeerId) -> i32 {
        self.network.peer_reputation(peer_id)
    }

    fn disconnect_peer(&self, peer_id: PeerId, protocol: ProtocolName) {
        self.network.disconnect_peer(peer_id, protocol);
    }

    fn accept_unreserved_peers(&self) {
        self.network.accept_unreserved_peers();
    }

    fn deny_unreserved_peers(&self) {
        self.network.deny_unreserved_peers();
    }

    fn add_reserved_peer(&self, peer: MultiaddrWithPeerId) -> Result<(), String> {
        self.network.add_reserved_peer(peer)
    }

    fn remove_reserved_peer(&self, peer_id: PeerId) {
        self.network.remove_reserved_peer(peer_id);
    }

    // plainstyle-allow(accessor-prefix): the method name is fixed by the NetworkPeers trait
    fn set_reserved_peers(
        &self,
        protocol: ProtocolName,
        peers: HashSet<Multiaddr>,
    ) -> Result<(), String> {
        self.network.set_reserved_peers(protocol, peers)
    }

    fn add_peers_to_reserved_set(
        &self,
        protocol: ProtocolName,
        peers: HashSet<Multiaddr>,
    ) -> Result<(), String> {
        self.network.add_peers_to_reserved_set(protocol, peers)
    }

    fn remove_peers_from_reserved_set(
        &self,
        protocol: ProtocolName,
        peers: Vec<PeerId>,
    ) -> Result<(), String> {
        self.network.remove_peers_from_reserved_set(protocol, peers)
    }

    fn sync_num_connected(&self) -> usize {
        self.connected.load(Ordering::Relaxed)
    }

    fn peer_role(&self, peer_id: PeerId, handshake: Vec<u8>) -> Option<ObservedRole> {
        self.network.peer_role(peer_id, handshake)
    }

    async fn reserved_peers(&self) -> Result<Vec<PeerId>, ()> {
        self.network.reserved_peers().await
    }
}
