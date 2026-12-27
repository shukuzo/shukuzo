// Copyright 2023 litep2p developers
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! [`/ipfs/kad/1.0.0`](https://github.com/libp2p/specs/blob/master/kad-dht/README.md) implementation.

use crate::{
    error::{Error, ImmediateDialError, SubstreamError},
    protocol::{
        libp2p::kademlia::{
            bucket::KBucketEntry,
            executor::{QueryContext, QueryExecutor, QueryResult},
            message::KademliaMessage,
            query::{QueryAction, QueryEngine},
            routing_table::RoutingTable,
            store::{MemoryStore, MemoryStoreConfig},
            types::{ConnectionType, KademliaPeer, Key},
        },
        Direction, TransportEvent, TransportService,
    },
    substream::Substream,
    transport::Endpoint,
    types::SubstreamId,
    PeerId,
};

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use multiaddr::Multiaddr;
use tokio::sync::{
    mpsc::{Receiver, Sender},
    watch,
};

use std::{
    collections::{hash_map::Entry, HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

pub use config::{Config, ConfigBuilder};
pub use handle::{
    IncomingRecordValidationMode, KademliaCommand, KademliaEvent, KademliaHandle, Quorum,
    RoutingTableUpdateMode,
};
pub use query::QueryId;
pub use record::{ContentProvider, Key as RecordKey, PeerRecord, Record};

/// Logging target for the file.
const LOG_TARGET: &str = "litep2p::ipfs::kademlia";

/// Parallelism factor, `α`.
const PARALLELISM_FACTOR: usize = 3;

/// Time after which a provider is announced again when no peer answered.
const ANNOUNCEMENT_RETRY: Duration = Duration::from_secs(60);

mod bucket;
mod config;
mod executor;
mod handle;
mod message;
mod query;
mod record;
mod routing_table;
mod store;
mod types;

mod schema {
    pub(super) mod kademlia {
        include!(concat!(env!("OUT_DIR"), "/kademlia.rs"));
    }
}

/// Peer action.
#[derive(Debug, Clone)]
#[allow(clippy::enum_variant_names)]
enum PeerAction {
    /// Send `FIND_NODE` message to peer.
    SendFindNode(QueryId),

    /// Send `PUT_VALUE` message to peer.
    SendPutValue(Bytes),

    /// Send `ADD_PROVIDER` message to peer.
    SendAddProvider(Bytes),
}

/// Peer context.
#[derive(Default)]
struct PeerContext {
    /// Pending action, if any.
    pending_actions: HashMap<SubstreamId, PeerAction>,
}

impl PeerContext {
    /// Create new [`PeerContext`].
    pub fn new() -> Self {
        Self {
            pending_actions: HashMap::new(),
        }
    }

    /// Add pending action for peer.
    pub fn add_pending_action(&mut self, substream_id: SubstreamId, action: PeerAction) {
        self.pending_actions.insert(substream_id, action);
    }
}

/// Main Kademlia object.
pub(crate) struct Kademlia {
    /// Transport service.
    service: TransportService,

    /// Local Kademlia key.
    local_key: Key<PeerId>,

    /// Connected peers,
    peers: HashMap<PeerId, PeerContext>,

    /// TX channel for sending events to `KademliaHandle`.
    event_tx: Sender<KademliaEvent>,

    /// Events on their way to `event_tx`.
    events: VecDeque<KademliaEvent>,

    /// RX channel for receiving commands from `KademliaHandle`.
    cmd_rx: Receiver<KademliaCommand>,

    /// Next query ID.
    next_query_id: Arc<AtomicUsize>,

    /// Routing table.
    routing_table: RoutingTable,

    /// Replication factor.
    replication_factor: usize,

    /// Record store.
    store: MemoryStore,

    /// Keys the local node provides.
    provided: HashSet<RecordKey>,

    /// Addresses under which the local node provides them.
    public_addresses: watch::Receiver<HashSet<Multiaddr>>,

    /// When to announce the local node as their provider next.
    next_announcement: tokio::time::Instant,

    /// Time after which providers are announced again.
    provider_refresh_interval: Duration,

    /// Pending outbound substreams.
    pending_substreams: HashMap<SubstreamId, PeerId>,

    /// Pending dials.
    pending_dials: HashMap<PeerId, Vec<PeerAction>>,

    /// Routing table update mode.
    update_mode: RoutingTableUpdateMode,

    /// Incoming records validation mode.
    validation_mode: IncomingRecordValidationMode,

    /// Default record TTL.
    record_ttl: Duration,

    /// Query engine.
    engine: QueryEngine,

    /// Query executor.
    executor: QueryExecutor,
}

impl Kademlia {
    /// Create new [`Kademlia`].
    pub(crate) fn new(mut service: TransportService, config: Config) -> Self {
        let local_peer_id = service.local_peer_id();
        let local_key = Key::from(service.local_peer_id());
        let mut routing_table = RoutingTable::new(local_key.clone());

        for (peer, addresses) in config.known_peers {
            tracing::trace!(target: LOG_TARGET, ?peer, ?addresses, "add bootstrap peer");

            routing_table.add_known_peer(peer, addresses.clone(), ConnectionType::NotConnected);
            service.add_known_address(&peer, addresses.into_iter());
        }

        let store = MemoryStore::with_config(MemoryStoreConfig {
            provider_ttl: config.provider_ttl,
            ..Default::default()
        });

        Self {
            public_addresses: service.public_addresses().inner.subscribe(),
            provided: HashSet::new(),
            next_announcement: tokio::time::Instant::now(),
            provider_refresh_interval: config.provider_refresh_interval,
            service,
            routing_table,
            peers: HashMap::new(),
            cmd_rx: config.cmd_rx,
            next_query_id: config.next_query_id,
            store,
            event_tx: config.event_tx,
            events: VecDeque::new(),
            local_key,
            pending_dials: HashMap::new(),
            executor: QueryExecutor::new(),
            pending_substreams: HashMap::new(),
            update_mode: config.update_mode,
            validation_mode: config.validation_mode,
            record_ttl: config.record_ttl,
            replication_factor: config.replication_factor,
            engine: QueryEngine::new(local_peer_id, config.replication_factor, PARALLELISM_FACTOR),
        }
    }

    /// Connection established to remote peer.
    fn on_connection_established(&mut self, peer: PeerId, endpoint: Endpoint) -> crate::Result<()> {
        tracing::trace!(target: LOG_TARGET, ?peer, "connection established");

        match self.peers.entry(peer) {
            Entry::Vacant(entry) => {
                // Set the conenction type to connected and potentially save the address in the
                // table.
                //
                // Note: this happens regardless of the state of the kademlia managed peers, because
                // an already occupied entry in the `self.peers` map does not mean that we are
                // no longer interested in the address / connection type of the peer.
                self.routing_table.on_connection_established(Key::from(peer), endpoint);

                let Some(actions) = self.pending_dials.remove(&peer) else {
                    entry.insert(PeerContext::new());
                    return Ok(());
                };

                // go over all pending actions, open substreams and save the state to `PeerContext`
                // from which it will be later queried when the substream opens
                let mut context = PeerContext::new();

                for action in actions {
                    match self.service.open_substream(peer) {
                        Ok(substream_id) => {
                            self.pending_substreams.insert(substream_id, peer);
                            context.add_pending_action(substream_id, action);
                        }
                        Err(error) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?peer,
                                ?action,
                                ?error,
                                "connection established to peer but failed to open substream",
                            );

                            if let PeerAction::SendFindNode(query_id) = action {
                                self.engine.register_response_failure(query_id, peer);
                            }
                        }
                    }
                }

                entry.insert(context);
                Ok(())
            }
            Entry::Occupied(_) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    ?peer,
                    ?endpoint,
                    "connection already exists, discarding opening substreams, this is unexpected"
                );

                // Update the connection in the routing table, similar as above. The function call
                // happens in two places to avoid unnecessary cloning of the endpoint for logging
                // purposes.
                self.routing_table.on_connection_established(Key::from(peer), endpoint);

                Err(Error::PeerAlreadyExists(peer))
            }
        }
    }

    /// Disconnect peer from `Kademlia`.
    ///
    /// Peer is disconnected either because the substream was detected closed
    /// or because the connection was closed.
    ///
    /// The peer is kept in the routing table but its connection state is set
    /// as `NotConnected`, meaning it can be evicted from a k-bucket if another
    /// peer that shares the bucket connects.
    async fn disconnect_peer(&mut self, peer: PeerId, query: Option<QueryId>) {
        tracing::trace!(target: LOG_TARGET, ?peer, ?query, "disconnect peer");

        if let Some(query) = query {
            self.engine.register_response_failure(query, peer);
        }

        if let Some(PeerContext { pending_actions }) = self.peers.remove(&peer) {
            pending_actions.into_iter().for_each(|(substream_id, action)| {
                self.pending_substreams.remove(&substream_id);
                if let PeerAction::SendFindNode(query_id) = action {
                    self.engine.register_response_failure(query_id, peer);
                }
            });
        }

        if let KBucketEntry::Occupied(entry) = self.routing_table.entry(Key::from(peer)) {
            entry.connection = ConnectionType::NotConnected;
        }
    }

    /// Local node opened a substream to remote node.
    async fn on_outbound_substream(
        &mut self,
        peer: PeerId,
        substream_id: SubstreamId,
        substream: Substream,
    ) -> crate::Result<()> {
        tracing::trace!(
            target: LOG_TARGET,
            ?peer,
            ?substream_id,
            "outbound substream opened",
        );
        let _ = self.pending_substreams.remove(&substream_id);

        let pending_action = &mut self
            .peers
            .get_mut(&peer)
            .ok_or(Error::PeerDoesntExist(peer))?
            .pending_actions
            .remove(&substream_id);

        match pending_action.take() {
            None => {
                tracing::trace!(
                    target: LOG_TARGET,
                    ?peer,
                    ?substream_id,
                    "pending action doesn't exist for peer, closing substream",
                );

                let _ = substream.close().await;
                return Ok(());
            }
            Some(PeerAction::SendFindNode(query)) => {
                match self.engine.next_peer_action(&query, &peer) {
                    Some(QueryAction::SendMessage {
                        query,
                        peer,
                        message,
                    }) => {
                        tracing::trace!(target: LOG_TARGET, ?peer, ?query, "start sending message to peer");

                        self.executor.send_request_read_response(
                            peer,
                            Some(query),
                            message,
                            substream,
                        );
                    }
                    // query finished while the substream was being opened
                    None => {
                        let _ = substream.close().await;
                    }
                    action => {
                        tracing::warn!(target: LOG_TARGET, ?query, ?peer, ?action, "unexpected action for `FIND_NODE`");
                        let _ = substream.close().await;
                        debug_assert!(false);
                    }
                }
            }
            Some(PeerAction::SendPutValue(message)) => {
                tracing::trace!(target: LOG_TARGET, ?peer, "send `PUT_VALUE` message");

                self.executor.send_message(peer, message, substream);
            }
            Some(PeerAction::SendAddProvider(message)) => {
                tracing::trace!(target: LOG_TARGET, ?peer, "send `ADD_PROVIDER` message");

                self.executor.send_message(peer, message, substream);
            }
        }

        Ok(())
    }

    /// Remote opened a substream to local node.
    async fn on_inbound_substream(&mut self, peer: PeerId, substream: Substream) {
        tracing::trace!(target: LOG_TARGET, ?peer, "inbound substream opened");

        self.executor.read_message(peer, None, substream);
    }

    /// Update routing table if the routing table update mode was set to automatic.
    ///
    /// Inform user about the potential routing table, allowing them to update it manually if
    /// the mode was set to manual.
    fn update_routing_table(&mut self, peers: &[KademliaPeer]) {
        let peers: Vec<_> =
            peers.iter().filter(|peer| peer.peer != self.service.local_peer_id()).collect();

        // inform user about the routing table update, regardless of what the routing table update
        // mode is
        self.events.push_back(KademliaEvent::RoutingTableUpdate {
            peers: peers.iter().map(|peer| peer.peer).collect::<Vec<PeerId>>(),
        });

        for info in peers {
            let addresses = info.addresses();
            self.service.add_known_address(&info.peer, addresses.clone().into_iter());

            if std::matches!(self.update_mode, RoutingTableUpdateMode::Automatic) {
                self.routing_table.add_known_peer(
                    info.peer,
                    addresses,
                    self.peers
                        .get(&info.peer)
                        .map_or(ConnectionType::NotConnected, |_| ConnectionType::Connected),
                );
            }
        }
    }

    /// Handle received message.
    fn on_message_received(
        &mut self,
        peer: PeerId,
        query_id: Option<QueryId>,
        message: BytesMut,
        substream: Substream,
    ) -> crate::Result<()> {
        tracing::trace!(target: LOG_TARGET, ?peer, query = ?query_id, "handle message from peer");

        let Some(message) = KademliaMessage::from_bytes(message, self.replication_factor) else {
            if let Some(query_id) = query_id {
                self.engine.register_response_failure(query_id, peer);
            }
            return Err(Error::InvalidData);
        };

        match message {
            KademliaMessage::FindNode { target, peers } => {
                match query_id {
                    Some(query_id) => {
                        tracing::trace!(
                            target: LOG_TARGET,
                            ?peer,
                            ?target,
                            query = ?query_id,
                            "handle `FIND_NODE` response",
                        );

                        let message = KademliaMessage::FindNode { target, peers };
                        if let Some(peers) = self.engine.response_peers(query_id, &message) {
                            self.update_routing_table(peers);
                        }
                        self.engine.register_response(query_id, peer, message);
                    }
                    None => {
                        tracing::trace!(
                            target: LOG_TARGET,
                            ?peer,
                            ?target,
                            "handle `FIND_NODE` request",
                        );

                        let message = KademliaMessage::find_node_response(
                            &target,
                            self.routing_table
                                .closest(&Key::new(target.as_ref()), self.replication_factor),
                        );
                        self.executor.send_message(peer, message.into(), substream);
                    }
                }
            }
            KademliaMessage::PutValue { record } => {
                if let Some(query_id) = query_id {
                    self.engine.register_response_failure(query_id, peer);
                    return Ok(());
                }

                tracing::trace!(
                    target: LOG_TARGET,
                    ?peer,
                    record_key = ?record.key,
                    "handle `PUT_VALUE` message",
                );

                if let IncomingRecordValidationMode::Automatic = self.validation_mode {
                    self.store.put(record);
                }
            }
            KademliaMessage::GetRecord { key, record, peers } => {
                match (query_id, key) {
                    (Some(query_id), key) => {
                        tracing::trace!(
                            target: LOG_TARGET,
                            ?peer,
                            query = ?query_id,
                            ?peers,
                            ?record,
                            "handle `GET_VALUE` response",
                        );

                        let message = KademliaMessage::GetRecord { key, record, peers };
                        if let Some(peers) = self.engine.response_peers(query_id, &message) {
                            self.update_routing_table(peers);
                        }
                        self.engine.register_response(query_id, peer, message);
                    }
                    (None, Some(key)) => {
                        tracing::trace!(
                            target: LOG_TARGET,
                            ?peer,
                            ?key,
                            "handle `GET_VALUE` request",
                        );

                        let value = self.store.get(&key).cloned();
                        let closest_peers = self
                            .routing_table
                            .closest(&Key::new(key.as_ref()), self.replication_factor);

                        let message =
                            KademliaMessage::get_value_response(key, closest_peers, value);
                        self.executor.send_message(peer, message.into(), substream);
                    }
                    (None, None) => tracing::debug!(
                        target: LOG_TARGET,
                        ?peer,
                        ?record,
                        ?peers,
                        "unable to handle `GET_RECORD` request with empty key",
                    ),
                }
            }
            KademliaMessage::AddProvider { key, mut providers } => {
                if let Some(query_id) = query_id {
                    self.engine.register_response_failure(query_id, peer);
                    return Ok(());
                }

                tracing::trace!(
                    target: LOG_TARGET,
                    ?peer,
                    ?key,
                    ?providers,
                    "handle `ADD_PROVIDER` message",
                );

                match (providers.len(), providers.pop()) {
                    (1, Some(provider)) => {
                        if provider.peer == peer {
                            self.store.put_provider(
                                key,
                                ContentProvider {
                                    peer,
                                    addresses: provider.addresses(),
                                },
                            );
                        } else {
                            tracing::trace!(
                                target: LOG_TARGET,
                                publisher = ?peer,
                                provider = ?provider.peer,
                                "ignoring `ADD_PROVIDER` message with `publisher` != `provider`"
                            )
                        }
                    }
                    (n, _) => {
                        tracing::trace!(
                            target: LOG_TARGET,
                            publisher = ?peer,
                            ?n,
                            "ignoring `ADD_PROVIDER` message with `n` != 1 providers"
                        )
                    }
                }
            }
            KademliaMessage::GetProviders {
                key,
                peers,
                providers,
            } => {
                match (query_id, key) {
                    (Some(query_id), key) => {
                        // Note: key is not required, but can be non-empty. We just ignore it here.
                        tracing::trace!(
                            target: LOG_TARGET,
                            ?peer,
                            query = ?query_id,
                            ?key,
                            ?peers,
                            ?providers,
                            "handle `GET_PROVIDERS` response",
                        );

                        let message = KademliaMessage::GetProviders {
                            key,
                            peers,
                            providers,
                        };
                        if let Some(peers) = self.engine.response_peers(query_id, &message) {
                            self.update_routing_table(peers);
                        }
                        self.engine.register_response(query_id, peer, message);
                    }
                    (None, Some(key)) => {
                        tracing::trace!(
                            target: LOG_TARGET,
                            ?peer,
                            ?key,
                            "handle `GET_PROVIDERS` request",
                        );

                        let providers = self.providers(&key);
                        let closer_peers = self
                            .routing_table
                            .closest(&Key::new(key.as_ref()), self.replication_factor);

                        let message =
                            KademliaMessage::get_providers_response(providers, &closer_peers);
                        self.executor.send_message(peer, message.into(), substream);
                    }
                    (None, None) => tracing::debug!(
                        target: LOG_TARGET,
                        ?peer,
                        ?peers,
                        ?providers,
                        "unable to handle `GET_PROVIDERS` request with empty key",
                    ),
                }
            }
        }

        Ok(())
    }

    /// Failed to open substream to remote peer.
    async fn on_substream_open_failure(
        &mut self,
        substream_id: SubstreamId,
        error: SubstreamError,
    ) {
        tracing::trace!(
            target: LOG_TARGET,
            ?substream_id,
            ?error,
            "failed to open substream"
        );

        let Some(peer) = self.pending_substreams.remove(&substream_id) else {
            tracing::debug!(
                target: LOG_TARGET,
                ?substream_id,
                "outbound substream failed for non-existent peer"
            );
            return;
        };

        if let Some(context) = self.peers.get_mut(&peer) {
            let query = match context.pending_actions.remove(&substream_id) {
                Some(PeerAction::SendFindNode(query)) => Some(query),
                _ => None,
            };

            self.disconnect_peer(peer, query).await;
        }
    }

    /// Handle dial failure.
    fn on_dial_failure(&mut self, peer: PeerId, addresses: Vec<Multiaddr>) {
        tracing::trace!(target: LOG_TARGET, ?peer, ?addresses, "failed to dial peer");

        self.routing_table.on_dial_failure(Key::from(peer), &addresses);

        let Some(actions) = self.pending_dials.remove(&peer) else {
            return;
        };

        for action in actions {
            if let PeerAction::SendFindNode(query_id) = action {
                tracing::trace!(
                    target: LOG_TARGET,
                    ?peer,
                    query = ?query_id,
                    ?addresses,
                    "report failure for pending query",
                );

                self.engine.register_response_failure(query_id, peer);
            }
        }
    }

    /// Open a substream with a peer or dial the peer.
    fn open_substream_or_dial(
        &mut self,
        peer: PeerId,
        action: PeerAction,
        query: Option<QueryId>,
    ) -> Result<(), Error> {
        match self.service.open_substream(peer) {
            Ok(substream_id) => {
                self.pending_substreams.insert(substream_id, peer);
                self.peers.entry(peer).or_default().pending_actions.insert(substream_id, action);

                Ok(())
            }
            Err(err) => {
                tracing::trace!(target: LOG_TARGET, ?query, ?peer, ?err, "Failed to open substream. Dialing peer");

                match self.service.dial(&peer) {
                    Ok(()) => {
                        self.pending_dials.entry(peer).or_default().push(action);
                        Ok(())
                    }

                    // Already connected is a recoverable error.
                    Err(ImmediateDialError::AlreadyConnected) => {
                        // Dial returned `Error::AlreadyConnected`, retry opening the substream.
                        match self.service.open_substream(peer) {
                            Ok(substream_id) => {
                                self.pending_substreams.insert(substream_id, peer);
                                self.peers
                                    .entry(peer)
                                    .or_default()
                                    .pending_actions
                                    .insert(substream_id, action);
                                Ok(())
                            }
                            Err(err) => {
                                tracing::trace!(target: LOG_TARGET, ?query, ?peer, ?err, "Failed to open substream a second time");
                                Err(err.into())
                            }
                        }
                    }

                    Err(error) => {
                        tracing::trace!(target: LOG_TARGET, ?query, ?peer, ?error, "Failed to dial peer");
                        Err(error.into())
                    }
                }
            }
        }
    }

    /// The local node as provider of its keys.
    fn local_provider(&self) -> ContentProvider {
        ContentProvider {
            peer: self.service.local_peer_id(),
            addresses: self.service.public_addresses().get_addresses(),
        }
    }

    /// Known providers of `key`. The local node is one without a public address too, because a peer
    /// that asks it is connected to it.
    fn providers(&mut self, key: &RecordKey) -> Vec<ContentProvider> {
        let mut providers = self.store.get_providers(key);
        if self.provided.contains(key) {
            // Peers read only the first `replication_factor` providers.
            providers.insert(0, self.local_provider());
        }
        providers
    }

    /// Announce the local node as provider of its keys to the peers closest to them. Without a
    /// public address nobody could reach it, and the next one starts the announcement.
    fn announce_providers(&mut self) {
        self.next_announcement = tokio::time::Instant::now() + self.provider_refresh_interval;

        if self.public_addresses.borrow_and_update().is_empty() {
            return;
        }

        for key in &self.provided {
            let query_id = QueryId(self.next_query_id.fetch_add(1, Ordering::Relaxed));
            self.engine.start_add_provider(
                query_id,
                key.clone(),
                self.routing_table
                    .closest(&Key::new(key.clone()), self.replication_factor)
                    .into(),
            );
        }
    }

    /// Handle next query action.
    fn on_query_action(&mut self, action: QueryAction) -> Result<(), (QueryId, PeerId)> {
        match action {
            QueryAction::SendMessage { query, peer, .. } => {
                if self
                    .open_substream_or_dial(peer, PeerAction::SendFindNode(query), Some(query))
                    .is_err()
                {
                    // Announce the error to the query engine.
                    self.engine.register_response_failure(query, peer);
                }
                Ok(())
            }
            QueryAction::FindNodeQuerySucceeded {
                target,
                peers,
                query,
            } => {
                tracing::debug!(
                    target: LOG_TARGET,
                    ?query,
                    peer = ?target,
                    num_peers = ?peers.len(),
                    "`FIND_NODE` succeeded",
                );

                self.events.push_back(KademliaEvent::FindNodeSuccess {
                    target,
                    query_id: query,
                    peers: peers.into_iter().map(|info| (info.peer, info.addresses())).collect(),
                });
                Ok(())
            }
            QueryAction::PutRecordToFoundNodes { record, peers } => {
                tracing::trace!(
                    target: LOG_TARGET,
                    record_key = ?record.key,
                    num_peers = ?peers.len(),
                    "store record to found peers",
                );
                let key = record.key.clone();
                let message = KademliaMessage::put_value(record);

                for peer in peers {
                    if let Err(error) = self.open_substream_or_dial(
                        peer.peer,
                        PeerAction::SendPutValue(message.clone()),
                        None,
                    ) {
                        tracing::debug!(
                            target: LOG_TARGET,
                            ?peer,
                            ?key,
                            ?error,
                            "failed to put record to peer",
                        );
                    }
                }

                Ok(())
            }
            QueryAction::AddProviderToFoundNodes {
                provided_key,
                peers,
            } => {
                tracing::trace!(
                    target: LOG_TARGET,
                    ?provided_key,
                    num_peers = ?peers.len(),
                    "add provider record to found peers",
                );

                // Either may have ended during the lookup.
                let provider = self.local_provider();
                if provider.addresses.is_empty() || !self.provided.contains(&provided_key) {
                    return Ok(());
                }
                let message = KademliaMessage::add_provider(provided_key.clone(), provider);

                for peer in peers {
                    if let Err(error) = self.open_substream_or_dial(
                        peer.peer,
                        PeerAction::SendAddProvider(message.clone()),
                        None,
                    ) {
                        tracing::debug!(
                            target: LOG_TARGET,
                            ?peer,
                            ?provided_key,
                            ?error,
                            "failed to add provider record to peer",
                        )
                    }
                }

                Ok(())
            }
            QueryAction::AddProviderFailed { query } => {
                tracing::debug!(target: LOG_TARGET, ?query, "no peer to announce a provider to");

                self.next_announcement = tokio::time::Instant::now() + ANNOUNCEMENT_RETRY;
                Ok(())
            }
            QueryAction::GetRecordQueryDone { query_id } => {
                self.events.push_back(KademliaEvent::GetRecordSuccess { query_id });
                Ok(())
            }
            QueryAction::GetProvidersQueryDone {
                query_id,
                provided_key,
                mut providers,
            } => {
                // The user can only add addresses as its own, so those of the providers are added
                // here, where they count as reported by other nodes.
                for provider in &mut providers {
                    let addresses = std::mem::take(&mut provider.addresses);
                    self.service.add_known_address(&provider.peer, addresses.into_iter());
                }

                self.events.push_back(KademliaEvent::GetProvidersSuccess {
                    query_id,
                    provided_key,
                    providers,
                });
                Ok(())
            }
            QueryAction::QueryFailed { query } => {
                tracing::debug!(target: LOG_TARGET, ?query, "query failed");

                self.events.push_back(KademliaEvent::QueryFailed { query_id: query });
                Ok(())
            }
            QueryAction::GetRecordPartialResult { query_id, record } => {
                self.events.push_back(KademliaEvent::GetRecordPartialResult { query_id, record });
                Ok(())
            }
            QueryAction::QuerySucceeded { .. } => Ok(()),
        }
    }

    /// [`Kademlia`] event loop.
    pub async fn run(mut self) -> crate::Result<()> {
        tracing::debug!(target: LOG_TARGET, "starting kademlia event loop");

        let event_tx = self.event_tx.clone();
        loop {
            // poll `QueryEngine` for next actions.
            while self.events.is_empty() {
                let Some(action) = self.engine.next_action() else { break };
                if let Err((query, peer)) = self.on_query_action(action) {
                    self.disconnect_peer(peer, Some(query)).await;
                }
            }

            // Nothing that makes a new event is done while one waits for its reader, except for the
            // reader's own commands, which it may be waiting to send.
            tokio::select! {
                permit = event_tx.reserve(), if !self.events.is_empty() => match permit {
                    Ok(permit) => permit.send(self.events.pop_front().expect("not empty; qed")),
                    Err(_) => return Err(Error::EssentialTaskClosed),
                },
                event = self.service.next(), if self.events.is_empty() => match event {
                    Some(TransportEvent::ConnectionEstablished { peer, endpoint }) => {
                        if let Err(error) = self.on_connection_established(peer, endpoint) {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?error,
                                "failed to handle established connection",
                            );
                        }
                    }
                    Some(TransportEvent::ConnectionClosed { peer }) => {
                        self.disconnect_peer(peer, None).await;
                    }
                    Some(TransportEvent::SubstreamOpened { peer, direction, substream, .. }) => {
                        match direction {
                            Direction::Inbound => self.on_inbound_substream(peer, substream).await,
                            Direction::Outbound(substream_id) => {
                                if let Err(error) = self
                                    .on_outbound_substream(peer, substream_id, substream)
                                    .await
                                {
                                    tracing::debug!(
                                        target: LOG_TARGET,
                                        ?peer,
                                        ?substream_id,
                                        ?error,
                                        "failed to handle outbound substream",
                                    );
                                }
                            }
                        }
                    },
                    Some(TransportEvent::SubstreamOpenFailure { substream, error }) => {
                        self.on_substream_open_failure(substream, error).await;
                    }
                    Some(TransportEvent::DialFailure { peer, addresses }) =>
                        self.on_dial_failure(peer, addresses),
                    None => return Err(Error::EssentialTaskClosed),
                },
                context = self.executor.next(), if self.events.is_empty() => {
                    let QueryContext { peer, query_id, result } = context.unwrap();

                    match result {
                        QueryResult::SendSuccess { substream } => {
                            tracing::trace!(
                                target: LOG_TARGET,
                                ?peer,
                                query = ?query_id,
                                "message sent to peer",
                            );
                            let _ = substream.close().await;
                        }
                        QueryResult::ReadSuccess { substream, message } => {
                            tracing::trace!(target: LOG_TARGET,
                                ?peer,
                                query = ?query_id,
                                "message read from peer",
                            );

                            if let Err(error) = self.on_message_received(
                                peer,
                                query_id,
                                message,
                                substream
                            ) {
                                tracing::debug!(target: LOG_TARGET,
                                    ?peer,
                                    ?error,
                                    "failed to process message",
                                );
                            }
                        }
                        QueryResult::SubstreamClosed | QueryResult::Timeout => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?peer,
                                query = ?query_id,
                                ?result,
                                "failed to read message from substream",
                            );

                            self.disconnect_peer(peer, query_id).await;
                        }
                    }
                },
                command = self.cmd_rx.recv() => {
                    match command {
                        Some(KademliaCommand::FindNode { peer, query_id }) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?peer,
                                query = ?query_id,
                                "starting `FIND_NODE` query",
                            );

                            self.engine.start_find_node(
                                query_id,
                                peer,
                                self.routing_table
                                    .closest(&Key::from(peer), self.replication_factor)
                                    .into()
                            );
                        }
                        Some(KademliaCommand::PutRecord { mut record, query_id }) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                query = ?query_id,
                                key = ?record.key,
                                "store record to DHT",
                            );

                            // For `PUT_VALUE` requests originating locally we are always the
                            // publisher.
                            record.publisher = Some(self.local_key.clone().into_preimage());

                            // Make sure TTL is set.
                            record.expires = record
                                .expires
                                .or_else(|| Some(Instant::now() + self.record_ttl));

                            let key = Key::new(record.key.clone());

                            self.store.put(record.clone());

                            self.engine.start_put_record(
                                query_id,
                                record,
                                self.routing_table.closest(&key, self.replication_factor).into(),
                            );
                        }
                        Some(KademliaCommand::PutRecordToPeers {
                            mut record,
                            query_id,
                            peers,
                            update_local_store,
                        }) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                query = ?query_id,
                                key = ?record.key,
                                "store record to DHT to specified peers",
                            );

                            // Make sure TTL is set.
                            record.expires = record
                                .expires
                                .or_else(|| Some(Instant::now() + self.record_ttl));

                            if update_local_store {
                                self.store.put(record.clone());
                            }

                            // Put the record to the specified peers.
                            let peers = peers.into_iter().filter_map(|peer| {
                                if peer == self.service.local_peer_id() {
                                    return None;
                                }

                                match self.routing_table.entry(Key::from(peer)) {
                                    KBucketEntry::Occupied(entry) => Some(entry.clone()),
                                    KBucketEntry::Vacant(entry) if !entry.address_store.is_empty() =>
                                        Some(entry.clone()),
                                    _ => None,
                                }
                            }).collect();

                            self.engine.start_put_record_to_peers(
                                query_id,
                                record,
                                peers,
                            );
                        }
                        Some(KademliaCommand::StartProviding { key }) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?key,
                                "register as a content provider",
                            );

                            self.provided.insert(key);
                            self.next_announcement = tokio::time::Instant::now();
                        }
                        Some(KademliaCommand::StopProviding {
                            key,
                        }) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?key,
                                "stop providing",
                            );

                            self.provided.remove(&key);
                        }
                        Some(KademliaCommand::GetRecord { key, quorum, query_id }) => {
                            tracing::debug!(target: LOG_TARGET, ?key, "get record from DHT");

                            match (self.store.get(&key), quorum) {
                                (Some(record), Quorum::One) => {
                                    self.events.push_back(KademliaEvent::GetRecordPartialResult { query_id, record: PeerRecord {
                                        peer: self.service.local_peer_id(),
                                        record: record.clone(),
                                    } });
                                    self.events.push_back(KademliaEvent::GetRecordSuccess { query_id });
                                }
                                (record, _) => {
                                    let local_record = record.is_some();
                                    if let Some(record) = record {
                                        self.events.push_back(KademliaEvent::GetRecordPartialResult { query_id, record: PeerRecord {
                                            peer: self.service.local_peer_id(),
                                            record: record.clone(),
                                        } });
                                    }

                                    self.engine.start_get_record(
                                        query_id,
                                        key.clone(),
                                        self.routing_table
                                            .closest(&Key::new(key), self.replication_factor)
                                            .into(),
                                        quorum,
                                        local_record,
                                    );
                                }
                            }

                        }
                        Some(KademliaCommand::GetProviders { key, query_id }) => {
                            tracing::debug!(target: LOG_TARGET, ?key, "get providers from DHT");

                            let known_providers = self.providers(&key);

                            self.engine.start_get_providers(
                                query_id,
                                key.clone(),
                                self.routing_table
                                    .closest(&Key::new(key), self.replication_factor)
                                    .into(),
                                known_providers,
                            );
                        }
                        Some(KademliaCommand::AddKnownPeer { peer, addresses }) => {
                            tracing::trace!(
                                target: LOG_TARGET,
                                ?peer,
                                ?addresses,
                                "add known peer",
                            );

                            self.routing_table.add_known_peer(
                                peer,
                                addresses.clone(),
                                self.peers
                                    .get(&peer)
                                    .map_or(
                                        ConnectionType::NotConnected,
                                        |_| ConnectionType::Connected,
                                    ),
                            );
                            self.service.add_known_address(&peer, addresses.into_iter());

                        }
                        Some(KademliaCommand::StoreRecord { mut record }) => {
                            tracing::debug!(
                                target: LOG_TARGET,
                                key = ?record.key,
                                "store record in local store",
                            );

                            // Make sure TTL is set.
                            record.expires =
                                record.expires.or_else(|| Some(Instant::now() + self.record_ttl));

                            self.store.put(record);
                        }
                        None => return Err(Error::EssentialTaskClosed),
                    }
                },
                _ = self.public_addresses.changed() =>
                    self.next_announcement = tokio::time::Instant::now(),
                _ = tokio::time::sleep_until(self.next_announcement),
                    if !self.provided.is_empty() => self.announce_providers(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codec::ProtocolCodec,
        crypto::ed25519::Keypair,
        protocol::{connection::ConnectionHandle, InnerTransportEvent, ProtocolCommand},
        transport::{
            manager::{limits::ConnectionLimitsConfig, SupportedTransport, TransportManager},
            KEEP_ALIVE_TIMEOUT,
        },
        types::protocol::ProtocolName,
        BandwidthSink, ConnectionId,
    };
    use multiaddr::Protocol;
    use multihash::Multihash;
    use std::str::FromStr;
    use tokio::sync::mpsc::channel;

    #[allow(unused)]
    struct Context {
        cmd_tx: Sender<KademliaCommand>,
        event_rx: Receiver<KademliaEvent>,
        service_tx: Sender<InnerTransportEvent>,
    }

    fn make_kademlia() -> (Kademlia, Context, TransportManager) {
        let (manager, handle) = TransportManager::new(
            Keypair::generate(),
            HashSet::from_iter([SupportedTransport::Tcp]),
            BandwidthSink::new(),
            8usize,
            ConnectionLimitsConfig::default(),
        );

        let peer = PeerId::random();
        let (transport_service, service_tx) = TransportService::new(
            peer,
            ProtocolName::from("/kad/1"),
            Vec::new(),
            Default::default(),
            handle,
            KEEP_ALIVE_TIMEOUT,
        );
        let (event_tx, event_rx) = channel(64);
        let (cmd_tx, cmd_rx) = channel(64);
        let next_query_id = Arc::new(AtomicUsize::new(0usize));

        let config = Config {
            protocol_names: vec![ProtocolName::from("/kad/1")],
            known_peers: HashMap::new(),
            codec: ProtocolCodec::UnsignedVarint(Some(70 * 1024)),
            replication_factor: 20usize,
            update_mode: RoutingTableUpdateMode::Automatic,
            validation_mode: IncomingRecordValidationMode::Automatic,
            record_ttl: Duration::from_secs(36 * 60 * 60),
            provider_ttl: Duration::from_secs(48 * 60 * 60),
            provider_refresh_interval: Duration::from_secs(60 * 60),
            event_tx,
            cmd_rx,
            next_query_id,
        };

        (
            Kademlia::new(transport_service, config),
            Context {
                cmd_tx,
                event_rx,
                service_tx,
            },
            manager,
        )
    }

    #[tokio::test]
    async fn addresses_of_providers_count_as_reported() {
        let (mut kademlia, _context, _manager) = make_kademlia();
        let peer = PeerId::random();
        let address = Multiaddr::from_str("/ip4/10.0.0.1/tcp/30333").unwrap();
        let provider = ContentProvider {
            peer,
            addresses: vec![address],
        };

        let action = QueryAction::GetProvidersQueryDone {
            query_id: QueryId(0),
            provided_key: RecordKey::from(vec![1]),
            providers: vec![provider],
        };
        kademlia.on_query_action(action).unwrap();

        let Some(KademliaEvent::GetProvidersSuccess { providers, .. }) =
            kademlia.events.pop_front()
        else {
            panic!("invalid event");
        };
        assert!(providers[0].addresses.is_empty());
        assert!(kademlia.service.dial(&peer).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn commands_are_taken_before_events_are_read() {
        let (kademlia, mut context, _manager) = make_kademlia();
        let record = Record::new(vec![1], vec![2]);
        let key = record.key.clone();
        let queries = 2 * context.event_rx.max_capacity();
        tokio::spawn(kademlia.run());

        tokio::time::timeout(Duration::from_secs(1), async {
            context.cmd_tx.send(KademliaCommand::StoreRecord { record }).await.unwrap();
            for query_id in (0..queries).map(QueryId) {
                let (key, quorum) = (key.clone(), Quorum::One);
                let command = KademliaCommand::GetRecord { key, quorum, query_id };
                context.cmd_tx.send(command).await.unwrap();
            }
        })
        .await
        .expect("commands do not wait for the events");

        for query in (0..queries).map(QueryId) {
            assert!(std::matches!(
                context.event_rx.recv().await,
                Some(KademliaEvent::GetRecordPartialResult { query_id, .. }) if query_id == query
            ));
            assert!(std::matches!(
                context.event_rx.recv().await,
                Some(KademliaEvent::GetRecordSuccess { query_id }) if query_id == query
            ));
        }
    }

    #[tokio::test]
    async fn query_ends_when_a_dialed_peer_refuses_the_substream() {
        let (mut kademlia, context, _manager) = make_kademlia();
        let peer = PeerId::random();
        let address = Multiaddr::from_str("/ip4/127.0.0.1/tcp/30333").unwrap();
        kademlia.service.add_known_address(&peer, std::iter::once(address.clone()));

        let queries = HashSet::from([QueryId(0), QueryId(1)]);
        let candidate = KademliaPeer::new(peer, vec![address], ConnectionType::NotConnected);
        for query_id in &queries {
            kademlia.engine.start_find_node(
                *query_id,
                PeerId::random(),
                [candidate.clone()].into(),
            );
        }
        while let Some(action) = kademlia.engine.next_action() {
            kademlia.on_query_action(action).unwrap();
        }
        assert_eq!(kademlia.pending_dials[&peer].len(), 2);

        let connection = ConnectionId::from(0usize);
        let (command_tx, mut command_rx) = channel(2);
        context
            .service_tx
            .send(InnerTransportEvent::ConnectionEstablished {
                peer,
                connection,
                endpoint: Endpoint::dialer(Multiaddr::empty(), connection),
                sender: ConnectionHandle::new(connection, command_tx),
            })
            .await
            .unwrap();
        let Some(TransportEvent::ConnectionEstablished { peer, endpoint }) =
            kademlia.service.next().await
        else {
            panic!("the connection is reported");
        };
        kademlia.on_connection_established(peer, endpoint).unwrap();

        let Ok(ProtocolCommand::OpenSubstream { substream_id, .. }) = command_rx.try_recv() else {
            panic!("a substream is opened for the query");
        };
        kademlia
            .on_substream_open_failure(substream_id, SubstreamError::ConnectionClosed)
            .await;
        let failed: HashSet<_> = std::iter::from_fn(|| kademlia.engine.next_action())
            .map(|action| match action {
                QueryAction::QueryFailed { query } => query,
                action => panic!("unexpected action: {action:?}"),
            })
            .collect();
        assert_eq!(failed, queries);
        assert!(kademlia.pending_substreams.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn provider_announced_under_its_current_addresses() {
        let (kademlia, context, _manager) = make_kademlia();
        let addresses = kademlia.service.public_addresses();
        let peer = PeerId::random();
        let connection = ConnectionId::from(0usize);
        let (command_tx, mut command_rx) = channel(8);
        context
            .cmd_tx
            .send(KademliaCommand::AddKnownPeer {
                peer,
                addresses: vec![Multiaddr::from_str("/ip4/127.0.0.1/tcp/30333").unwrap()],
            })
            .await
            .unwrap();
        context
            .service_tx
            .send(InnerTransportEvent::ConnectionEstablished {
                peer,
                connection,
                endpoint: Endpoint::dialer(Multiaddr::empty(), connection),
                sender: ConnectionHandle::new(connection, command_tx.clone()),
            })
            .await
            .unwrap();
        tokio::spawn(kademlia.run());

        // The substreams on which the peer is asked for the nodes closest to the key.
        let mut asked = async |wait: Duration| {
            tokio::time::sleep(wait).await;
            std::iter::from_fn(|| command_rx.try_recv().ok())
                .map(|command| match command {
                    ProtocolCommand::OpenSubstream { substream_id, .. } => substream_id,
                    ProtocolCommand::ForceClose => panic!("the connection is kept"),
                })
                .collect::<Vec<_>>()
        };
        let second = Duration::from_secs(1);
        let hour = Duration::from_secs(60 * 60);
        let key = RecordKey::from(vec![1, 2, 3]);

        let provide = KademliaCommand::StartProviding { key: key.clone() };
        context.cmd_tx.send(provide).await.unwrap();
        assert!(asked(hour * 3 / 2).await.is_empty());

        for port in [30333, 30334] {
            addresses
                .add_address(format!("/ip4/1.2.3.4/tcp/{port}").parse().unwrap())
                .unwrap();
            assert_eq!(asked(second).await.len(), 1);
        }
        assert!(asked(hour - second * 5).await.is_empty());
        let refresh = asked(second * 5).await;
        assert_eq!(refresh.len(), 1);

        // The announcement nobody answers is made again.
        context
            .service_tx
            .send(InnerTransportEvent::SubstreamOpenFailure {
                substream: refresh[0],
                error: SubstreamError::ConnectionClosed,
            })
            .await
            .unwrap();
        assert_eq!(asked(ANNOUNCEMENT_RETRY + second).await.len(), 1);

        let stop = KademliaCommand::StopProviding { key: key.clone() };
        context.cmd_tx.send(stop).await.unwrap();
        assert!(asked(hour * 2).await.is_empty());

        // A new address and a new key at once are one announcement.
        addresses.add_address("/ip4/1.2.3.4/tcp/30335".parse().unwrap()).unwrap();
        context.cmd_tx.send(KademliaCommand::StartProviding { key }).await.unwrap();
        assert_eq!(asked(second).await.len(), 1);
    }

    #[tokio::test]
    async fn lookup_that_outlives_the_provider_announces_nothing() {
        let (mut kademlia, _context, _manager) = make_kademlia();
        let peer = PeerId::random();
        let address = Multiaddr::from_str("/ip4/127.0.0.1/tcp/30333").unwrap();
        kademlia.service.add_known_address(&peer, std::iter::once(address.clone()));
        let key = RecordKey::from(vec![1, 2, 3]);

        for (provided, reachable) in [(true, false), (false, true), (true, true)] {
            kademlia.provided.clear();
            if provided {
                kademlia.provided.insert(key.clone());
            }
            if reachable {
                let _ = kademlia
                    .service
                    .public_addresses()
                    .add_address("/ip4/1.2.3.4/tcp/30333".parse().unwrap());
            }
            let action = QueryAction::AddProviderToFoundNodes {
                provided_key: key.clone(),
                peers: vec![KademliaPeer::new(
                    peer,
                    vec![],
                    ConnectionType::NotConnected,
                )],
            };
            kademlia.on_query_action(action).unwrap();
            assert_eq!(
                kademlia.pending_dials.contains_key(&peer),
                provided && reachable
            );
        }
    }

    #[tokio::test]
    async fn local_provider_named_among_closer_ones() {
        let (mut kademlia, _context, _manager) = make_kademlia();
        let key = RecordKey::from(vec![1, 2, 3]);
        for _ in 0..kademlia.replication_factor {
            let provider = ContentProvider {
                peer: PeerId::random(),
                addresses: vec![],
            };
            kademlia.store.put_provider(key.clone(), provider);
        }
        kademlia.provided.insert(key.clone());

        assert_eq!(
            kademlia.providers(&key)[0].peer,
            kademlia.service.local_peer_id()
        );
    }

    #[tokio::test]
    async fn check_get_records_update() {
        let (mut kademlia, _context, _manager) = make_kademlia();

        let key = RecordKey::from(vec![1, 2, 3]);
        let records = vec![
            // 2 peers backing the same record.
            PeerRecord {
                peer: PeerId::random(),
                record: Record::new(key.clone(), vec![0x1]),
            },
            PeerRecord {
                peer: PeerId::random(),
                record: Record::new(key.clone(), vec![0x1]),
            },
            // only 1 peer backing the record.
            PeerRecord {
                peer: PeerId::random(),
                record: Record::new(key.clone(), vec![0x2]),
            },
        ];

        for record in records {
            let action = QueryAction::GetRecordPartialResult {
                query_id: QueryId(1),
                record,
            };
            assert!(kademlia.on_query_action(action).is_ok());
        }

        let query_id = QueryId(1);
        let action = QueryAction::GetRecordQueryDone { query_id };
        assert!(kademlia.on_query_action(action).is_ok());

        // Check the local storage should not get updated.
        assert!(kademlia.store.get(&key).is_none());
    }

    #[tokio::test]
    async fn check_get_records_update_with_expired_records() {
        let (mut kademlia, _context, _manager) = make_kademlia();

        let key = RecordKey::from(vec![1, 2, 3]);
        let expired = std::time::Instant::now() - std::time::Duration::from_secs(10);
        let records = vec![
            // 2 peers backing the same record, one record is expired.
            PeerRecord {
                peer: PeerId::random(),
                record: Record {
                    key: key.clone(),
                    value: vec![0x1],
                    publisher: None,
                    expires: Some(expired),
                },
            },
            PeerRecord {
                peer: PeerId::random(),
                record: Record::new(key.clone(), vec![0x1]),
            },
            // 2 peer backing the record.
            PeerRecord {
                peer: PeerId::random(),
                record: Record::new(key.clone(), vec![0x2]),
            },
            PeerRecord {
                peer: PeerId::random(),
                record: Record::new(key.clone(), vec![0x2]),
            },
        ];

        for record in records {
            let action = QueryAction::GetRecordPartialResult {
                query_id: QueryId(1),
                record,
            };
            assert!(kademlia.on_query_action(action).is_ok());
        }

        kademlia
            .on_query_action(QueryAction::GetRecordQueryDone {
                query_id: QueryId(1),
            })
            .unwrap();

        // Check the local storage should not get updated.
        assert!(kademlia.store.get(&key).is_none());
    }

    #[tokio::test]
    async fn check_address_store_routing_table_updates() {
        let (mut kademlia, _context, _manager) = make_kademlia();

        let peer = PeerId::random();
        let address_a = Multiaddr::from_str("/dns/domain1.com/tcp/30333").unwrap().with(
            Protocol::P2p(Multihash::from_bytes(&peer.to_bytes()).unwrap()),
        );
        let address_b = Multiaddr::from_str("/dns/domain1.com/tcp/30334").unwrap().with(
            Protocol::P2p(Multihash::from_bytes(&peer.to_bytes()).unwrap()),
        );
        let address_c = Multiaddr::from_str("/dns/domain1.com/tcp/30339").unwrap().with(
            Protocol::P2p(Multihash::from_bytes(&peer.to_bytes()).unwrap()),
        );

        // Added only with address a.
        kademlia.routing_table.add_known_peer(
            peer,
            vec![address_a.clone()],
            ConnectionType::NotConnected,
        );

        // Check peer addresses.
        match kademlia.routing_table.entry(Key::from(peer)) {
            KBucketEntry::Occupied(entry) => {
                assert_eq!(entry.addresses(), vec![address_a.clone()]);
            }
            _ => panic!("Peer not found in routing table"),
        };

        // Report successful connection with address b via dialer endpoint.
        let _ = kademlia.on_connection_established(
            peer,
            Endpoint::dialer(address_b.clone(), ConnectionId::from(0)),
        );

        // Address B has a higher priority, as it was detected via the dialing mechanism of the
        // transport manager, while address A is not dialed yet.
        match kademlia.routing_table.entry(Key::from(peer)) {
            KBucketEntry::Occupied(entry) => {
                assert_eq!(
                    entry.addresses(),
                    vec![address_b.clone(), address_a.clone()]
                );
            }
            _ => panic!("Peer not found in routing table"),
        };

        // Report successful connection with a random address via listener endpoint.
        let _ = kademlia.on_connection_established(
            peer,
            Endpoint::listener(address_c.clone(), ConnectionId::from(0)),
        );
        // Address C was not added, as the peer has dialed us possibly on an ephemeral port.
        match kademlia.routing_table.entry(Key::from(peer)) {
            KBucketEntry::Occupied(entry) => {
                assert_eq!(
                    entry.addresses(),
                    vec![address_b.clone(), address_a.clone()]
                );
            }
            _ => panic!("Peer not found in routing table"),
        };

        // Address B fails two times (which gives it a lower score than A) and
        // makes it subject to removal.
        kademlia.on_dial_failure(peer, vec![address_b.clone(), address_b.clone()]);

        match kademlia.routing_table.entry(Key::from(peer)) {
            KBucketEntry::Occupied(entry) => {
                assert_eq!(
                    entry.addresses(),
                    vec![address_a.clone(), address_b.clone()]
                );
            }
            _ => panic!("Peer not found in routing table"),
        };
    }

    #[tokio::test]
    async fn stored_entries_are_not_reported() {
        use crate::mock::substream::MockSubstream;

        let (mut kademlia, _context, _manager) = make_kademlia();
        let peer = PeerId::random();
        let key = RecordKey::from(vec![1, 2, 3]);
        let record = Record::new(key.clone(), vec![4]);
        let provider = ContentProvider {
            peer,
            addresses: vec![],
        };

        for message in [
            KademliaMessage::put_value(record.clone()),
            KademliaMessage::add_provider(key.clone(), provider.clone()),
        ] {
            let substream =
                Substream::new_mock(peer, SubstreamId::from(0usize), Box::new(MockSubstream::new()));
            kademlia
                .on_message_received(peer, None, BytesMut::from(message.as_ref()), substream)
                .unwrap();
        }

        assert_eq!(kademlia.store.get(&key), Some(&record));
        assert_eq!(kademlia.store.get_providers(&key), vec![provider]);
        assert!(kademlia.events.is_empty());
    }

    #[tokio::test]
    async fn unexpected_or_invalid_query_replies_fail_peer_without_side_effects() {
        use crate::mock::substream::MockSubstream;

        let (mut kademlia, _context, _manager) = make_kademlia();
        let peer = PeerId::random();
        let peer_info = || KademliaPeer::new(peer, vec![], ConnectionType::NotConnected);
        let mock_substream =
            || Substream::new_mock(peer, SubstreamId::from(0usize), Box::new(MockSubstream::new()));
        let key = RecordKey::from(vec![7, 8, 9]);

        // 1. PutValue reply to FindNode fails the query and does not store the record.
        let q1 = QueryId(1);
        kademlia.engine.start_find_node(q1, PeerId::random(), vec![peer_info()].into());
        assert!(matches!(kademlia.engine.next_action(), Some(QueryAction::SendMessage { .. })));
        let put = KademliaMessage::put_value(Record::new(key.clone(), vec![1]));
        kademlia
            .on_message_received(peer, Some(q1), BytesMut::from(put.as_ref()), mock_substream())
            .unwrap();
        assert!(matches!(
            kademlia.engine.next_action(),
            Some(QueryAction::QueryFailed { query }) if query == q1
        ));
        assert!(kademlia.store.get(&key).is_none());

        // 2. AddProvider reply to GetProviders fails the query and does not store the provider.
        let q2 = QueryId(2);
        kademlia.engine.start_get_providers(q2, key.clone(), vec![peer_info()].into(), vec![]);
        assert!(matches!(kademlia.engine.next_action(), Some(QueryAction::SendMessage { .. })));
        let add_provider = KademliaMessage::add_provider(
            key.clone(),
            ContentProvider {
                peer,
                addresses: vec![],
            },
        );
        kademlia
            .on_message_received(
                peer,
                Some(q2),
                BytesMut::from(add_provider.as_ref()),
                mock_substream(),
            )
            .unwrap();
        assert!(matches!(
            kademlia.engine.next_action(),
            Some(QueryAction::QueryFailed { query }) if query == q2
        ));
        assert!(kademlia.store.get_providers(&key).is_empty());

        // 3. Malformed bytes reply to FindNode fails the query.
        let q3 = QueryId(3);
        kademlia.engine.start_find_node(q3, PeerId::random(), vec![peer_info()].into());
        assert!(matches!(kademlia.engine.next_action(), Some(QueryAction::SendMessage { .. })));
        assert!(kademlia
            .on_message_received(peer, Some(q3), BytesMut::from(&[0xffu8, 0xff][..]), mock_substream())
            .is_err());
        assert!(matches!(
            kademlia.engine.next_action(),
            Some(QueryAction::QueryFailed { query }) if query == q3
        ));

        // 4. Mismatched FindNode reply to GetRecord fails the query without polluting routing table.
        let q4 = QueryId(4);
        kademlia.engine.start_get_record(q4, key.clone(), vec![peer_info()].into(), Quorum::One, false);
        assert!(matches!(kademlia.engine.next_action(), Some(QueryAction::SendMessage { .. })));
        let spoofed = PeerId::random();
        let spoofed_addr = Multiaddr::from_str("/ip4/1.2.3.4/tcp/30333").unwrap();
        let find_node = KademliaMessage::find_node_response(
            key.as_ref(),
            vec![KademliaPeer::new(spoofed, vec![spoofed_addr], ConnectionType::NotConnected)],
        );
        kademlia
            .on_message_received(
                peer,
                Some(q4),
                BytesMut::from(find_node.as_slice()),
                mock_substream(),
            )
            .unwrap();
        assert!(matches!(
            kademlia.engine.next_action(),
            Some(QueryAction::QueryFailed { query }) if query == q4
        ));
        assert!(matches!(kademlia.routing_table.entry(Key::from(spoofed)), KBucketEntry::Vacant(_)));
    }
}
