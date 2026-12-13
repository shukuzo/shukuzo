//! SDK light requests sent to the running node and checked against an independent SDK database.

use crate::node::Running;
use crate::{node, queue, relay, sync};
use core::assert_matches;
use parity_scale_codec::{DecodeAll as _, Encode};
use prost::encoding::{DecodeContext, bytes, decode_key};
use prost_sdk::Message as _;
use sc_client_api::{
    BlockBackend as _, CallExecutor as _, ExecutorProvider as _, HeaderBackend as _,
    ProofProvider as _,
};
use sc_consensus::ImportQueue as _;
use sc_executor::{HeapAllocStrategy, WasmExecutor};
use sc_network::config::MultiaddrWithPeerId;
use sc_network::{
    IfDisconnected, Litep2pNetworkBackend, NetworkBackend, NetworkPeers as _, NetworkRequest as _,
    NetworkStateInfo as _, ProtocolName, RequestFailure,
};
use sc_network_common::sync::message::BlockAttributes;
use sc_network_sync::block_request::FromBlock;
use sc_network_sync::{BlockData, BlockRequest, BlockResponse, Direction};
use sc_service::config::Role;
use shukuzo_core::block::{Block, Header};
use shukuzo_executor::HostFunctions;
use shukuzo_node::service::{Client, HEAP_PAGES};
use shukuzo_test_support::{generated, history};
use shukuzo_test_utils::wait;
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_core::traits::{CallContext, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::StorageProof;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

// reason: the SDK's light protobuf module is private; prost encodes its length-delimited fields.
fn encode(fields: &[(u32, Vec<u8>)]) -> Vec<u8> {
    let mut encoded = Vec::new();
    for (tag, value) in fields {
        bytes::encode(*tag, value, &mut encoded);
    }
    encoded
}

fn decode(mut encoded: &[u8], tag: u32) -> Vec<u8> {
    let (actual, wire) = decode_key(&mut encoded).unwrap();
    assert_eq!(actual, tag);
    let mut value = Vec::new();
    bytes::merge(wire, &mut value, &mut encoded, DecodeContext::default()).unwrap();
    assert_eq!(encoded, [0_u8; 0]);
    value
}

struct Pair {
    client: Arc<Client>,
    store: Arc<shukuzo_store::Store>,
    running: Running,
    /// The serving node's network, whose peer store holds the reputation of each peer.
    network: Arc<dyn sc_network::service::traits::NetworkService>,
    sdk: sync::SdkNode,
    address: MultiaddrWithPeerId,
    rpc_address: sc_service::config::Multiaddr,
    header: Header,
    protocol: ProtocolName,
    legacy: ProtocolName,
    fork_id: Option<String>,
}

/// Dropping the requester's last external command handle must not leave its SDK engine polling
/// `select_next_some` on a terminated channel during teardown.
#[test]
fn requester_engine_keeps_its_commands_until_it_stops() {
    sync::run(async |[directory]| {
        let input = generated::document(&[(generated::genesis().hash(), 0)]);
        let (config, partial) = sync::open(directory.path(), &input, &["--sync=full"]);
        let mut net_config = sc_network::config::FullNetworkConfiguration::<
            _,
            _,
            Litep2pNetworkBackend,
        >::new(&config.network, None);
        let (mut engine, commands, announces, provider) = sync::sdk_syncing::<
            Litep2pNetworkBackend,
            _,
        >(
            &config,
            Arc::clone(&partial.parts.client),
            &partial.task_manager,
            &mut net_config,
            partial.parts.import_queue.service(),
            None,
            <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::register_notification_metrics(
                None,
            ),
        );
        drop(commands);
        // reason: a closed channel first wakes the engine, then its next poll observes termination.
        assert!(futures::poll!(engine.as_mut()).is_pending());
        assert!(futures::poll!(engine.as_mut()).is_pending());
        drop((engine, announces, provider, net_config));
        // reason: the pool's background task ends with its last pool handle, not the manager.
        drop(partial.parts.transaction_pool);
        shukuzo_test_support::service::shutdown(partial.task_manager).await;
    });
}

impl Pair {
    async fn start(serving: &Path, requesting: &Path, input: &[u8], header: &Header) -> Self {
        Self::start_with_flags(serving, requesting, input, header, &["--sync=full"]).await
    }

    async fn start_with_flags(
        serving: &Path,
        requesting: &Path,
        input: &[u8],
        header: &Header,
        flags: &[&str],
    ) -> Self {
        let header = header.clone();
        let blocks = [(header.clone(), Some(sync::justify(&header, &generated::SEED, 0)))];
        let (config, mut partial) = sync::open(serving, input, flags);
        let imported = queue::import(
            &mut partial.task_manager,
            &mut partial.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            sync::incoming(&blocks),
        )
        .await;
        assert!(imported.iter().all(|(result, _)| result.is_ok()), "{imported:?}");
        assert_eq!(partial.parts.client.info().finalized_hash, header.hash());
        Self::connect(config, partial, requesting, input, flags, Some(&header)).await
    }

    async fn connect(
        config: sc_service::Configuration,
        partial: shukuzo_node::service::Service,
        requesting: &Path,
        input: &[u8],
        flags: &[&str],
        sdk_header: Option<&Header>,
    ) -> Self {
        let header = partial
            .parts
            .client
            .header(partial.parts.client.info().finalized_hash)
            .unwrap()
            .unwrap();
        let legacy = format!("/{}/light/2", config.protocol_id().as_ref()).into();
        let fork_id = config.chain_spec.fork_id().map(str::to_owned);
        let genesis = partial.parts.client.info().genesis_hash;
        let protocol = match fork_id.as_deref() {
            Some(fork) => format!("/{}/{fork}/light/2", hex::encode(genesis)),
            None => format!("/{}/light/2", hex::encode(genesis)),
        }
        .into();
        let client = Arc::clone(&partial.parts.client);
        let store = Arc::clone(&partial.parts.backend);
        let (mut running, network, rpc, _) = Running::start(config, partial);
        let rpc_address = rpc.listen_addresses()[0].clone();
        let address = MultiaddrWithPeerId {
            multiaddr: network.listen_addresses()[0].clone(),
            peer_id: network.local_peer_id(),
        };
        let requesting_flags = [flags, &["--reserved-only"]].concat();
        let mut sdk = sync::sdk_node::<Litep2pNetworkBackend>(
            input,
            requesting,
            &requesting_flags,
            Role::Full,
            true,
        );
        let expected = match sdk_header {
            Some(header) => {
                sdk.imports.import_blocks(
                    BlockOrigin::Own,
                    sync::incoming(&[(
                        header.clone(),
                        Some(sync::justify(header, &generated::SEED, 0)),
                    )]),
                );
                header.clone()
            }
            None => sdk.client.header(genesis).unwrap().unwrap(),
        };
        node::holds(
            "the SDK database finalizes the requested block",
            &mut [("SDK", &mut sdk.tasks), ("Shukuzo", &mut running)],
            async || sdk.client.info().finalized_hash == expected.hash(),
        )
        .await;
        assert_eq!(sdk.client.header(expected.hash()).unwrap(), Some(expected));
        sdk.network.add_reserved_peer(address.clone()).unwrap();
        sync::connected(
            &sdk.sync,
            &[&address],
            &mut [("SDK", &mut sdk.tasks), ("Shukuzo", &mut running)],
        )
        .await;

        Self {
            client,
            store,
            running,
            network,
            sdk,
            address,
            rpc_address,
            header,
            protocol,
            legacy,
            fork_id,
        }
    }

    async fn request(&mut self, request: Vec<u8>) -> Result<Vec<u8>, RequestFailure> {
        let (response, negotiated) = node::alive(
            "the SDK requester receives its response",
            &mut [("SDK", &mut self.sdk.tasks), ("Shukuzo", &mut self.running)],
            self.sdk.network.request(
                self.address.peer_id,
                self.protocol.clone(),
                request,
                None,
                IfDisconnected::ImmediateError,
            ),
        )
        .await?;
        assert_eq!(negotiated, self.protocol);
        Ok(response)
    }

    async fn stop(self) {
        self.sdk.stop().await;
        drop(self.client);
        drop(self.store);
        drop(self.network);
        self.running.stop().await;
    }

    async fn request_from(
        &mut self,
        requester: &mut relay::Peer,
        protocol: ProtocolName,
        request: Vec<u8>,
    ) -> Result<Vec<u8>, RequestFailure> {
        let network = Arc::clone(&requester.network);
        let mut connected = requester.connected.clone();
        let peer = self.address.peer_id;
        let nodes: &mut [(&str, &mut dyn node::Mortal)] = &mut [
            ("SDK", &mut self.sdk.tasks),
            ("Shukuzo", &mut self.running),
            ("requester", requester),
        ];
        node::alive("the SDK requester completes its block-announce handshake", nodes, async {
            let _connected =
                connected.wait_for(|connected| *connected == Some(peer)).await.unwrap();
        })
        .await;
        let (response, _) = node::alive(
            "the SDK requester receives its response",
            nodes,
            network.request(peer, protocol, request, None, IfDisconnected::ImmediateError),
        )
        .await?;
        Ok(response)
    }
}

fn requester(
    pair: &Pair,
    protocol: &ProtocolName,
    fallback_names: Vec<ProtocolName>,
) -> relay::Peer {
    let config = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::request_response_config(
        protocol.clone(),
        fallback_names,
        1 << 20,
        sc_network::MAX_RESPONSE_SIZE,
        wait::ANSWER,
        None,
    );
    relay::peer(
        Arc::clone(&pair.sdk.client),
        &[&pair.address],
        pair.fork_id.as_deref(),
        vec![config],
    )
}

#[test]
fn finalized_main_read_matches_sdk_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let protocol = pair.protocol.clone();
        let mut requester = requester(&pair, &protocol, Vec::new());
        let response = pair
            .request_from(
                &mut requester,
                protocol,
                encode(&[(2, encode(&[(2, header.hash().encode()), (3, CODE.to_vec())]))]),
            )
            .await
            .unwrap();
        let expected = pair.sdk.client.read_proof(header.hash(), &mut [CODE].into_iter()).unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_proof_check::<BlakeTwo256, _>(header.state_root, proof, [CODE])
                .unwrap(),
            HashMap::from([(CODE.to_vec(), Some(generated::code()))]),
        );
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        requester.stop().await;
        pair.stop().await;
    });
}

#[test]
fn finalized_call_matches_sdk_proof() {
    sync::run(async |[serving, requesting]| {
        let method = "Test_read";
        let code = generated::reading(1, method, &[]);
        let rows = [(b"first".as_slice(), vec![1; 80]), (b"second".as_slice(), vec![2; 96])];
        let (genesis, input) = sync::aura_input(vec![
            (CODE.to_vec(), code.clone()),
            (rows[0].0.to_vec(), rows[0].1.clone()),
            (rows[1].0.to_vec(), rows[1].1.clone()),
        ]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        for (data, value) in rows {
            let (result, expected, _) = pair.execution_proof(&header, method, data, &code).await;
            assert_eq!(result, Some(value).encode());
            let (zeroed, zeroed_proof) = pair
                .sdk
                .client
                .execution_proof(header.hash(), method, &vec![0; data.len()])
                .unwrap();
            assert_ne!(zeroed, result);
            assert_ne!(zeroed_proof, expected);
        }
        pair.stop().await;
    });
}

#[test]
fn finalized_header_request_matches_sdk_header() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        pair.protocol = format!("/{}/sync/2", hex::encode(genesis.hash())).into();
        let hash = pair.header.hash();
        let request = BlockRequest {
            fields: BlockAttributes::HEADER.to_be_u32(),
            from_block: Some(FromBlock::Hash(hash.encode())),
            direction: Direction::Descending as i32,
            max_blocks: 1,
            support_multiple_justifications: true,
        };
        let response = pair.request(request.encode_to_vec()).await.unwrap();
        let header = pair.sdk.client.header(hash).unwrap().unwrap();
        let expected = BlockResponse {
            blocks: vec![BlockData {
                hash: header.hash().encode(),
                header: header.encode(),
                ..Default::default()
            }],
        };
        assert_eq!(response, expected.encode_to_vec());
        let response = BlockResponse::decode(response.as_slice()).unwrap();
        assert_eq!(response.blocks.len(), 1);
        assert_eq!(Header::decode_all(&mut response.blocks[0].header.as_slice()).unwrap(), header,);
        pair.stop().await;
    });
}

#[test]
fn unknown_block_read_returns_no_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let unknown = sync::aura(&pair.header, 2, Vec::new()).hash();
        assert!(pair.client.header(unknown).unwrap().is_none());
        assert!(pair.sdk.client.header(unknown).unwrap().is_none());
        assert!(matches!(
            pair.client.read_proof(unknown, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        assert!(matches!(
            pair.sdk.client.read_proof(unknown, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        let response = pair
            .request(encode(&[(2, encode(&[(2, unknown.encode()), (3, CODE.to_vec())]))]))
            .await
            .unwrap();
        assert_eq!(response, encode(&[(2, Vec::new())]));
        assert_eq!(decode(&response, 2), Vec::<u8>::new());
        assert_eq!(pair.client.info().finalized_hash, pair.header.hash());
        pair.stop().await;
    });
}

#[test]
fn imported_child_read_matches_sdk_proof() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let value = b"value".to_vec();
        let changes = vec![(Some(child.clone()), vec![(key.clone(), Some(value.clone()))])];
        let code = generated::writing(1, &changes);
        let (genesis, input) = sync::aura_input(vec![(CODE.to_vec(), code.clone())]);
        let mut state = sp_state_machine::new_in_mem::<BlakeTwo256>();
        state.insert(vec![(None, vec![(CODE.to_vec(), Some(code))])], StateVersion::V1);
        assert_eq!(*state.root(), genesis.state_root);
        state.insert(changes, StateVersion::V1);
        let header = sync::child(
            &genesis,
            *state.root(),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            Vec::new(),
        );
        assert_ne!(header.state_root, genesis.state_root);
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let response = pair
            .request(encode(&[(
                4,
                encode(&[
                    (2, header.hash().encode()),
                    (3, child.prefixed_storage_key().to_vec()),
                    (6, key.clone()),
                ]),
            )]))
            .await
            .unwrap();
        let expected = pair
            .sdk
            .client
            .read_child_proof(header.hash(), &child, &mut [key.as_slice()].into_iter())
            .unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                header.state_root,
                proof,
                &child,
                [&key],
            )
            .unwrap(),
            HashMap::from([(key, Some(value))]),
        );
        pair.stop().await;
    });
}

#[test]
fn malformed_light_requests_are_refused() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let child = ChildInfo::new_default(b"light").prefixed_storage_key();
        for (name, request) in [
            ("empty_main_keys", encode(&[(2, encode(&[(2, header.hash().encode())]))])),
            (
                "empty_child_keys",
                encode(&[(4, encode(&[(2, header.hash().encode()), (3, child.to_vec())]))]),
            ),
            ("truncated_protobuf", vec![0x12, 1]),
            ("empty_hash", encode(&[(2, encode(&[(2, Vec::new()), (3, CODE.to_vec())]))])),
            ("short_main_hash", encode(&[(2, encode(&[(2, vec![1; 31]), (3, CODE.to_vec())]))])),
            (
                "short_child_hash",
                encode(&[(
                    4,
                    encode(&[(2, vec![1; 31]), (3, child.to_vec()), (6, CODE.to_vec())]),
                )]),
            ),
            (
                "short_call_hash",
                encode(&[(
                    1,
                    encode(&[(2, vec![1; 31]), (3, b"Core_version".to_vec()), (4, Vec::new())]),
                )]),
            ),
            ("empty_envelope", Vec::new()),
            ("obsolete_tag_3", encode(&[(3, Vec::new())])),
            ("obsolete_tag_5", encode(&[(5, Vec::new())])),
        ] {
            let response = pair.request(request).await;
            assert!(matches!(response, Err(RequestFailure::Refused)), "{name}: {response:?}");
        }
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn invalid_child_prefix_returns_no_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let response = pair
            .request(encode(&[(
                4,
                encode(&[(2, header.hash().encode()), (3, b"light".to_vec()), (6, CODE.to_vec())]),
            )]))
            .await
            .unwrap();
        assert_eq!(response, encode(&[(2, Vec::new())]));
        assert_eq!(decode(&response, 2), Vec::<u8>::new());
        pair.stop().await;
    });
}

#[test]
fn trailing_hash_bytes_preserve_sdk_read_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let mut hash = header.hash().encode();
        hash.extend_from_slice(&[7, 8, 9]);
        let response =
            pair.request(encode(&[(2, encode(&[(2, hash), (3, CODE.to_vec())]))])).await.unwrap();
        let expected = pair.sdk.client.read_proof(header.hash(), &mut [CODE].into_iter()).unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_proof_check::<BlakeTwo256, _>(header.state_root, proof, [CODE])
                .unwrap(),
            HashMap::from([(CODE.to_vec(), Some(generated::code()))]),
        );
        pair.stop().await;
    });
}

#[test]
fn unrelated_light_protocol_without_aliases_is_refused() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let protocol: ProtocolName =
            format!("/{}/unrelated/light/2", hex::encode(genesis.hash())).into();
        let mut requester = requester(&pair, &protocol, Vec::new());
        let response = pair
            .request_from(
                &mut requester,
                protocol,
                encode(&[(2, encode(&[(2, header.hash().encode()), (3, CODE.to_vec())]))]),
            )
            .await;
        assert!(matches!(response, Err(RequestFailure::Refused)), "{response:?}");
        requester.stop().await;
        pair.stop().await;
    });
}

#[test]
fn legacy_light_fallback_matches_sdk_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let protocol: ProtocolName =
            format!("/{}/unrelated/light/2", hex::encode(genesis.hash())).into();
        let mut requester = requester(&pair, &protocol, vec![pair.legacy.clone()]);
        let response = pair
            .request_from(
                &mut requester,
                protocol,
                encode(&[(2, encode(&[(2, header.hash().encode()), (3, CODE.to_vec())]))]),
            )
            .await
            .unwrap();
        let expected = pair.sdk.client.read_proof(header.hash(), &mut [CODE].into_iter()).unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_proof_check::<BlakeTwo256, _>(header.state_root, proof, [CODE])
                .unwrap(),
            HashMap::from([(CODE.to_vec(), Some(generated::code()))]),
        );
        requester.stop().await;
        pair.stop().await;
    });
}

#[test]
fn finalized_child_read_matches_sdk_proof() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let value = b"value".to_vec();
        let (genesis, input) = child_genesis(
            &child,
            vec![(key.clone(), value.clone())],
            vec![(CODE.to_vec(), generated::code())],
        );
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let response = pair
            .request(encode(&[(
                4,
                encode(&[
                    (2, header.hash().encode()),
                    (3, child.prefixed_storage_key().to_vec()),
                    (6, key.clone()),
                ]),
            )]))
            .await
            .unwrap();
        let expected = pair
            .sdk
            .client
            .read_child_proof(header.hash(), &child, &mut [key.as_slice()].into_iter())
            .unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                header.state_root,
                proof,
                &child,
                [&key],
            )
            .unwrap(),
            HashMap::from([(key, Some(value))]),
        );
        pair.stop().await;
    });
}

#[test]
fn fork_qualified_light_primary_matches_sdk_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let mut input: serde_json::Value =
            serde_json::from_slice(&generated::document(&[(genesis.hash(), 0)])).unwrap();
        input["forkId"] = serde_json::json!("fork");
        let input = serde_json::to_vec(&input).unwrap();
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let protocol: ProtocolName =
            format!("/{}/fork/light/2", hex::encode(genesis.hash())).into();
        assert_eq!(pair.protocol, protocol);
        let mut requester = requester(&pair, &protocol, Vec::new());
        let response = pair
            .request_from(
                &mut requester,
                protocol,
                encode(&[(2, encode(&[(2, header.hash().encode()), (3, CODE.to_vec())]))]),
            )
            .await
            .unwrap();
        let expected = pair.sdk.client.read_proof(header.hash(), &mut [CODE].into_iter()).unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_proof_check::<BlakeTwo256, _>(header.state_root, proof, [CODE])
                .unwrap(),
            HashMap::from([(CODE.to_vec(), Some(generated::code()))]),
        );
        requester.stop().await;
        pair.stop().await;
    });
}

#[test]
fn main_read_shapes_match_sdk_proofs() {
    sync::run(async |[serving, requesting]| {
        let rows = vec![
            (CODE.to_vec(), generated::code()),
            (Vec::new(), b"empty".to_vec()),
            (b"first".to_vec(), b"one".to_vec()),
            (b"second".to_vec(), b"two".to_vec()),
        ];
        let values: HashMap<_, _> = rows.iter().cloned().collect();
        let (genesis, input) = sync::aura_input(rows);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let cases: [(&str, Vec<&[u8]>); 5] = [
            ("absent", vec![b"missing"]),
            ("mixed", vec![b"first", b"missing"]),
            ("duplicate", vec![b"first", b"first"]),
            ("reordered", vec![b"second", b"first"]),
            ("empty_key", vec![b""]),
        ];
        for (name, keys) in cases {
            let fields = core::iter::once((2, header.hash().encode()))
                .chain(keys.iter().map(|key| (3, key.to_vec())))
                .collect::<Vec<_>>();
            let response = pair.request(encode(&[(2, encode(&fields))])).await.unwrap();
            let expected =
                pair.sdk.client.read_proof(header.hash(), &mut keys.iter().copied()).unwrap();
            assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]), "{name}",);
            let proof = decode(&decode(&response, 2), 2);
            let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
            let expected: HashMap<_, _> =
                keys.iter().map(|key| (key.to_vec(), values.get(*key).cloned())).collect();
            assert_eq!(
                sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                    header.state_root,
                    proof,
                    keys,
                )
                .unwrap(),
                expected,
                "{name}",
            );
        }
        pair.stop().await;
    });
}

fn child_genesis(
    child: &ChildInfo,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
    main: Vec<(Vec<u8>, Vec<u8>)>,
) -> (Header, Vec<u8>) {
    let state = sp_state_machine::InMemoryBackend::<BlakeTwo256>::from((
        generated::storage(main.clone(), [(child.clone(), rows.clone())]),
        StateVersion::V1,
    ));
    let genesis = history::header(0, H256::zero(), *state.root());
    let mut input: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(genesis.hash(), 0)])).unwrap();
    let encoded = |rows: Vec<(Vec<u8>, Vec<u8>)>| {
        rows.into_iter()
            .map(|(key, value)| {
                (format!("0x{}", hex::encode(key)), format!("0x{}", hex::encode(value)))
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    input["genesis"]["raw"]["top"] = serde_json::json!(encoded(main));
    input["genesis"]["raw"]["childrenDefault"] = serde_json::json!({
        (format!("0x{}", hex::encode(child.storage_key()))): encoded(rows)
    });
    (genesis, serde_json::to_vec(&input).unwrap())
}

#[test]
fn child_read_shapes_match_sdk_proofs() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let rows = vec![
            (Vec::new(), b"empty".to_vec()),
            (b"first".to_vec(), b"one".to_vec()),
            (b"second".to_vec(), b"two".to_vec()),
            (b"large".to_vec(), vec![9; 80]),
        ];
        let values: HashMap<_, _> = rows.iter().cloned().collect();
        let (genesis, input) =
            child_genesis(&child, rows, vec![(CODE.to_vec(), generated::code())]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let cases: [(&str, Vec<&[u8]>); 6] = [
            ("absent", vec![b"missing"]),
            ("mixed", vec![b"first", b"missing"]),
            ("duplicate", vec![b"first", b"first"]),
            ("reordered", vec![b"second", b"first"]),
            ("empty_key", vec![b""]),
            ("hashed_value", vec![b"large"]),
        ];
        for (name, keys) in cases {
            let fields = [(2, header.hash().encode()), (3, child.prefixed_storage_key().to_vec())]
                .into_iter()
                .chain(keys.iter().map(|key| (6, key.to_vec())))
                .collect::<Vec<_>>();
            let response = pair.request(encode(&[(4, encode(&fields))])).await.unwrap();
            let expected = pair
                .sdk
                .client
                .read_child_proof(header.hash(), &child, &mut keys.iter().copied())
                .unwrap();
            assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]), "{name}",);
            let proof = decode(&decode(&response, 2), 2);
            let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
            let expected: HashMap<_, _> =
                keys.iter().map(|key| (key.to_vec(), values.get(*key).cloned())).collect();
            assert_eq!(
                sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                    header.state_root,
                    proof,
                    &child,
                    keys,
                )
                .unwrap(),
                expected,
                "{name}",
            );
        }
        pair.stop().await;
    });
}

#[test]
fn unknown_block_child_read_and_call_return_no_proof() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let unknown = sync::aura(&header, 2, Vec::new()).hash();
        let child = ChildInfo::new_default(b"light");
        assert!(matches!(
            pair.client.read_child_proof(unknown, &child, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        assert!(matches!(
            pair.client.execution_proof(unknown, "Core_version", &[]),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        assert!(matches!(
            pair.sdk.client.read_child_proof(unknown, &child, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        assert!(matches!(
            pair.sdk.client.execution_proof(unknown, "Core_version", &[]),
            Err(sp_blockchain::Error::UnknownBlock(_)),
        ));
        for (name, request, tag) in [
            (
                "child_read",
                encode(&[(
                    4,
                    encode(&[
                        (2, unknown.encode()),
                        (3, child.prefixed_storage_key().to_vec()),
                        (6, CODE.to_vec()),
                    ]),
                )]),
                2,
            ),
            (
                "call",
                encode(&[(
                    1,
                    encode(&[
                        (2, unknown.encode()),
                        (3, b"Core_version".to_vec()),
                        (4, Vec::new()),
                    ]),
                )]),
                1,
            ),
        ] {
            let response = pair.request(request).await.unwrap();
            assert_eq!(response, encode(&[(tag, Vec::new())]), "{name}");
            assert!(decode(&response, tag).is_empty(), "{name}");
        }
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

impl Pair {
    async fn read(
        &mut self,
        header: &Header,
        child: Option<&ChildInfo>,
        keys: &[&[u8]],
    ) -> HashMap<Vec<u8>, Option<Vec<u8>>> {
        let (tag, key_tag, mut fields, expected) = match child {
            None => (
                2,
                3,
                vec![(2, header.hash().encode())],
                self.sdk.client.read_proof(header.hash(), &mut keys.iter().copied()).unwrap(),
            ),
            Some(child) => (
                4,
                6,
                vec![(2, header.hash().encode()), (3, child.prefixed_storage_key().to_vec())],
                self.sdk
                    .client
                    .read_child_proof(header.hash(), child, &mut keys.iter().copied())
                    .unwrap(),
            ),
        };
        fields.extend(keys.iter().map(|key| (key_tag, key.to_vec())));
        let response = self.request(encode(&[(tag, encode(&fields))])).await.unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let proof = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        match child {
            None => {
                sp_state_machine::read_proof_check::<BlakeTwo256, _>(header.state_root, proof, keys)
            }
            Some(child) => sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                header.state_root,
                proof,
                child,
                keys,
            ),
        }
        .unwrap()
    }

    async fn execution_proof(
        &mut self,
        header: &Header,
        method: &str,
        data: &[u8],
        code: &[u8],
    ) -> (Vec<u8>, StorageProof, sp_state_machine::OverlayedChanges<BlakeTwo256>) {
        let response = self
            .request(encode(&[(
                1,
                encode(&[
                    (2, header.hash().encode()),
                    (3, method.as_bytes().to_vec()),
                    (4, data.to_vec()),
                ]),
            )]))
            .await
            .unwrap();
        let (result, expected) =
            self.sdk.client.execution_proof(header.hash(), method, data).unwrap();
        assert_eq!(response, encode(&[(1, encode(&[(2, expected.encode())]))]));
        let direct = self
            .sdk
            .client
            .executor()
            .call(header.hash(), method, data, CallContext::Offchain)
            .unwrap();
        assert_eq!(result, direct);
        let proof = decode(&decode(&response, 1), 2);
        let proof = StorageProof::decode_all(&mut proof.as_slice()).unwrap();
        assert!(!proof.is_empty());
        let fetcher = WrappedRuntimeCode(code.into());
        let runtime = RuntimeCode {
            code_fetcher: &fetcher,
            hash: BlakeTwo256::hash(code).as_bytes().to_vec(),
            heap_pages: None,
        };
        let executor = WasmExecutor::<HostFunctions>::builder()
            .with_offchain_heap_alloc_strategy(HeapAllocStrategy::Static {
                extra_pages: HEAP_PAGES,
            })
            .build();
        let mut overlay = Default::default();
        let replayed = sp_state_machine::execution_proof_check::<BlakeTwo256, _>(
            header.state_root,
            proof,
            &mut overlay,
            &executor,
            method,
            data,
            &runtime,
        )
        .unwrap();
        assert_eq!(replayed, direct);
        (replayed, expected, overlay)
    }
}

#[test]
fn historical_light_proofs_match_sdk_state() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let changes = vec![
            (None, vec![(key.clone(), Some(vec![3; 64]))]),
            (Some(child.clone()), vec![(key.clone(), Some(vec![4; 64]))]),
        ];
        let method = "Test_read";
        let code = generated::reading(1, method, &changes);
        let main = vec![(CODE.to_vec(), code.clone()), (key.clone(), vec![1; 64])];
        let children = vec![(key.clone(), vec![2; 64])];
        let (genesis, input) = child_genesis(&child, children.clone(), main.clone());
        let mut state = sp_state_machine::InMemoryBackend::<BlakeTwo256>::from((
            generated::storage(main, [(child.clone(), children)]),
            StateVersion::V1,
        ));
        state.insert(changes, StateVersion::V1);
        let header = sync::child(
            &genesis,
            *state.root(),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            Vec::new(),
        );
        assert_ne!(genesis.state_root, header.state_root);
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        for (at, main, child_value) in
            [(&genesis, vec![1; 64], vec![2; 64]), (&header, vec![3; 64], vec![4; 64])]
        {
            assert_eq!(
                pair.read(at, None, &[&key]).await,
                HashMap::from([(key.clone(), Some(main.clone()))]),
            );
            assert_eq!(
                pair.read(at, Some(&child), &[&key]).await,
                HashMap::from([(key.clone(), Some(child_value))]),
            );
            assert_eq!(pair.execution_proof(at, method, &key, &code).await.0, Some(main).encode(),);
        }
        pair.stop().await;
    });
}

#[test]
fn held_fork_light_proofs_match_sdk_state() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let changes = vec![
            (None, vec![(key.clone(), Some(vec![3; 64]))]),
            (Some(child.clone()), vec![(key.clone(), Some(vec![4; 64]))]),
        ];
        let method = "Test_read";
        let code = generated::reading(1, method, &changes);
        let first = generated::versioned(1, &[(CODE, code.as_slice())]);
        let main = vec![(CODE.to_vec(), first), (key.clone(), vec![1; 64])];
        let children = vec![(key.clone(), vec![2; 64])];
        let (genesis, input) = child_genesis(&child, children.clone(), main.clone());
        let mut state = sp_state_machine::InMemoryBackend::<BlakeTwo256>::from((
            generated::storage(main, [(child.clone(), children)]),
            StateVersion::V1,
        ));
        state.insert(vec![(None, vec![(CODE.to_vec(), Some(code.clone()))])], StateVersion::V1);
        let header = sync::child(
            &genesis,
            *state.root(),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            Vec::new(),
        );
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        state.insert(changes, StateVersion::V1);
        let fork = sync::child(
            &header,
            *state.root(),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(2).encode(),
            Vec::new(),
        );
        assert_ne!(fork.state_root, header.state_root);
        pair.import(&fork, sc_consensus::ForkChoiceStrategy::Custom(false)).await;
        assert_eq!(pair.client.info().best_hash, header.hash());
        assert_eq!(pair.sdk.client.info().best_hash, header.hash());
        assert_eq!(
            pair.read(&fork, None, &[&key]).await,
            HashMap::from([(key.clone(), Some(vec![3; 64]))]),
        );
        assert_eq!(
            pair.read(&fork, Some(&child), &[&key]).await,
            HashMap::from([(key.clone(), Some(vec![4; 64]))]),
        );
        assert_eq!(
            pair.execution_proof(&fork, method, &key, &code).await.0,
            Some(vec![3_u8; 64]).encode(),
        );
        assert_eq!(pair.client.info().best_hash, header.hash());
        assert_eq!(pair.sdk.client.info().best_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn missing_call_export_returns_no_proof() {
    sync::run(async |[serving, requesting]| {
        let method = "Test_read";
        let missing = "Test_missing";
        let key = b"key";
        let value = vec![1; 64];
        let code = generated::reading(1, method, &[]);
        let (genesis, input) =
            sync::aura_input(vec![(CODE.to_vec(), code.clone()), (key.to_vec(), value.clone())]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let native_error = pair.client.execution_proof(header.hash(), missing, key).unwrap_err();
        let sdk_error = pair.sdk.client.execution_proof(header.hash(), missing, key).unwrap_err();
        assert!(native_error.to_string().contains(missing));
        assert!(sdk_error.to_string().contains(missing));
        let response = pair
            .request(encode(&[(
                1,
                encode(&[
                    (2, header.hash().encode()),
                    (3, missing.as_bytes().to_vec()),
                    (4, key.to_vec()),
                ]),
            )]))
            .await
            .unwrap();
        assert_eq!(response, encode(&[(1, Vec::new())]));
        assert_eq!(decode(&response, 1), Vec::<u8>::new());
        assert_eq!(pair.execution_proof(&header, method, key, &code).await.0, Some(value).encode(),);
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

/// Repeated startup exercises the network task race seen after the SDK imports its first
/// finalized header but before its block-announce handshake completes.
#[test]
fn repeated_light_requester_startup_keeps_handshakes_live() {
    // reason: a nonessential task can panic without making the handshake or shutdown fail.
    // Only this isolated child changes the hook; count through runtime shutdown as well.
    shukuzo_test_utils::process::alone(|| {
        let panics = Arc::new(core::sync::atomic::AtomicUsize::new(0));
        let observed = Arc::clone(&panics);
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic| {
            let _ = observed.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            previous(panic);
        }));
        sync::run(async |[root]| {
            let code = generated::reading(1, "Test_read", &[]);
            let (genesis, input) =
                sync::aura_input(vec![(CODE.to_vec(), code), (b"key".to_vec(), vec![1; 64])]);
            let header = sync::aura(&genesis, 1, Vec::new());
            for attempt in 0..64 {
                eprintln!("light requester startup {}/64", attempt + 1);
                let pair = Pair::start(
                    &root.path().join(format!("serving-{attempt}")),
                    &root.path().join(format!("requesting-{attempt}")),
                    &input,
                    &header,
                )
                .await;
                pair.stop().await;
            }
        });
        assert_eq!(
            panics.load(core::sync::atomic::Ordering::Relaxed),
            0,
            "a background task panicked during requester startup or shutdown",
        );
    });
}

#[test]
fn trapping_call_returns_no_proof() {
    sync::run(async |[serving, requesting]| {
        let method = "Test_trap";
        let data = [1];
        let code = generated::trapping_call(method);
        let (genesis, input) = sync::aura_input(vec![(CODE.to_vec(), code.clone())]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let native_error = pair.client.execution_proof(header.hash(), method, &data).unwrap_err();
        let sdk_error = pair.sdk.client.execution_proof(header.hash(), method, &data).unwrap_err();
        assert!(matches!(native_error, sp_blockchain::Error::Execution(_)));
        assert!(matches!(sdk_error, sp_blockchain::Error::Execution(_)));
        assert!(native_error.to_string().contains("unreachable"));
        assert!(sdk_error.to_string().contains("unreachable"));
        let response = pair
            .request(encode(&[(
                1,
                encode(&[
                    (2, header.hash().encode()),
                    (3, method.as_bytes().to_vec()),
                    (4, data.to_vec()),
                ]),
            )]))
            .await
            .unwrap();
        assert_eq!(response, encode(&[(1, Vec::new())]));
        assert_eq!(decode(&response, 1), Vec::<u8>::new());
        assert_eq!(
            pair.read(&header, None, &[CODE]).await,
            HashMap::from([(CODE.to_vec(), Some(code))]),
        );
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn invalid_call_arguments_return_no_proof() {
    sync::run(async |[serving, requesting]| {
        let method = "TransactionPaymentApi_query_length_to_fee";
        let data = Encode::encode(&12_u32);
        let answer = Encode::encode(&1000_u64);
        let code = generated::runtime_calls(
            &[("TransactionPaymentApi", 4)],
            &[(method, data.clone(), answer.clone())],
        );
        let (genesis, input) = sync::aura_input(vec![(CODE.to_vec(), code)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let request = |data: Vec<u8>| {
            encode(&[(
                1,
                encode(&[(2, header.hash().encode()), (3, method.as_bytes().to_vec()), (4, data)]),
            )])
        };
        for invalid in [data[..3].to_vec(), [data.as_slice(), &[0]].concat()] {
            assert!(matches!(
                pair.client.execution_proof(header.hash(), method, &invalid),
                Err(sp_blockchain::Error::Execution(_)),
            ));
            assert!(matches!(
                pair.sdk.client.execution_proof(header.hash(), method, &invalid),
                Err(sp_blockchain::Error::Execution(_)),
            ));
            let response = pair.request(request(invalid)).await.unwrap();
            assert_eq!(response, encode(&[(1, Vec::new())]));
            assert_eq!(decode(&response, 1), Vec::<u8>::new());
        }
        let (result, proof) =
            pair.sdk.client.execution_proof(header.hash(), method, &data).unwrap();
        assert_eq!(result, answer);
        assert_eq!(
            pair.client.execution_proof(header.hash(), method, &data).unwrap(),
            (answer, proof.clone()),
        );
        let response = pair.request(request(data)).await.unwrap();
        assert_eq!(response, encode(&[(1, encode(&[(2, proof.encode())]))]));
        let encoded = decode(&decode(&response, 1), 2);
        assert_eq!(StorageProof::decode_all(&mut encoded.as_slice()).unwrap(), proof);
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn call_proofs_select_code_across_an_upgrade() {
    sync::run(async |[serving, requesting]| {
        let before = "Test_before";
        let after = "Test_after";
        let key = b"key";
        let value = vec![1; 64];
        let next = generated::reading(2, after, &[]);
        let old =
            generated::reading(1, before, &[(None, vec![(CODE.to_vec(), Some(next.clone()))])]);
        let (genesis, input) =
            sync::aura_input(vec![(CODE.to_vec(), old.clone()), (key.to_vec(), value.clone())]);
        let root = BlakeTwo256::trie_root(
            vec![(CODE.to_vec(), next.clone()), (key.to_vec(), value.clone())],
            StateVersion::V1,
        );
        let header = sync::child(
            &genesis,
            root,
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            vec![sp_runtime::DigestItem::RuntimeEnvironmentUpdated],
        );
        assert_ne!(genesis.state_root, header.state_root);
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        for (at, method, code, missing) in
            [(&genesis, before, &old, after), (&header, after, &next, before)]
        {
            assert_eq!(
                pair.read(at, None, &[CODE]).await,
                HashMap::from([(CODE.to_vec(), Some(code.clone()))]),
            );
            assert_eq!(
                pair.execution_proof(at, method, key, code).await.0,
                Some(value.clone()).encode(),
            );
            assert_matches!(
                pair.sdk.client.execution_proof(at.hash(), missing, key),
                Err(sp_blockchain::Error::Execution(_))
            );
            assert_matches!(
                pair.client.execution_proof(at.hash(), missing, key),
                Err(sp_blockchain::Error::Execution(_))
            );
            let response = pair
                .request(encode(&[(
                    1,
                    encode(&[
                        (2, at.hash().encode()),
                        (3, missing.as_bytes().to_vec()),
                        (4, key.to_vec()),
                    ]),
                )]))
                .await
                .unwrap();
            assert_eq!(response, encode(&[(1, Vec::new())]));
        }
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn call_proofs_select_the_configured_substitute() {
    sync::run(async |[serving, requesting]| {
        let original = "Test_original";
        let substituted = "Test_substitute";
        let key = b"key";
        let value = vec![1; 64];
        let code = generated::reading(1, original, &[]);
        let replacement = generated::reading(1, substituted, &[]);
        let (genesis, input) =
            sync::aura_input(vec![(CODE.to_vec(), code.clone()), (key.to_vec(), value.clone())]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut input: serde_json::Value = serde_json::from_slice(&input).unwrap();
        input["codeSubstitutes"] =
            serde_json::json!({"1": format!("0x{}", hex::encode(&replacement))});
        let input = serde_json::to_vec(&input).unwrap();
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        for (at, method, selected, missing) in [
            (&genesis, original, &code, substituted),
            (&header, substituted, &replacement, original),
        ] {
            assert_eq!(
                pair.read(at, None, &[CODE]).await,
                HashMap::from([(CODE.to_vec(), Some(code.clone()))]),
            );
            assert_eq!(
                pair.execution_proof(at, method, key, selected).await.0,
                Some(value.clone()).encode(),
            );
            assert_matches!(
                pair.sdk.client.execution_proof(at.hash(), missing, key),
                Err(sp_blockchain::Error::Execution(_))
            );
            assert_matches!(
                pair.client.execution_proof(at.hash(), missing, key),
                Err(sp_blockchain::Error::Execution(_))
            );
            let response = pair
                .request(encode(&[(
                    1,
                    encode(&[
                        (2, at.hash().encode()),
                        (3, missing.as_bytes().to_vec()),
                        (4, key.to_vec()),
                    ]),
                )]))
                .await
                .unwrap();
            assert_eq!(response, encode(&[(1, Vec::new())]));
        }
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn header_ranges_match_sdk_headers_and_limits() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let first = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &first).await;
        let mut headers = vec![genesis.clone(), first];
        for slot in 2..=129 {
            let header = sync::aura(headers.last().unwrap(), slot, Vec::new());
            pair.import(&header, sc_consensus::ForkChoiceStrategy::LongestChain).await;
            headers.push(header);
        }
        let last = headers.last().unwrap().hash();
        assert_eq!(pair.client.info().best_hash, last);
        assert_eq!(pair.sdk.client.info().best_hash, last);
        pair.protocol = format!("/{}/sync/2", hex::encode(genesis.hash())).into();
        for direction in [Direction::Ascending, Direction::Descending] {
            let start = match direction {
                Direction::Ascending => 1,
                Direction::Descending => 129,
            };
            for by_number in [false, true] {
                for (maximum, count) in [(1, 1), (0, 128), (129, 128)] {
                    if direction == Direction::Descending && !by_number && maximum == 1 {
                        continue;
                    }
                    let from = if by_number {
                        FromBlock::Number(Encode::encode(&(start as u32)))
                    } else {
                        FromBlock::Hash(headers[start].hash().encode())
                    };
                    let request = BlockRequest {
                        fields: BlockAttributes::HEADER.to_be_u32(),
                        from_block: Some(from),
                        direction: direction as i32,
                        max_blocks: maximum,
                        support_multiple_justifications: true,
                    };
                    let selected: Vec<_> = match direction {
                        Direction::Ascending => headers[start..start + count].iter().collect(),
                        Direction::Descending => {
                            headers[start + 1 - count..=start].iter().rev().collect()
                        }
                    };
                    let expected = BlockResponse {
                        blocks: selected
                            .iter()
                            .map(|header| {
                                assert_eq!(
                                    pair.sdk.client.header(header.hash()).unwrap().as_ref(),
                                    Some(*header)
                                );
                                BlockData {
                                    hash: header.hash().encode(),
                                    header: header.encode(),
                                    ..Default::default()
                                }
                            })
                            .collect(),
                    };
                    let response = pair.request(request.encode_to_vec()).await.unwrap();
                    assert_eq!(
                        response,
                        expected.encode_to_vec(),
                        "{direction:?}, number={by_number}, max={maximum}"
                    );
                    let response = BlockResponse::decode(response.as_slice()).unwrap();
                    assert_eq!(response.blocks.len(), count);
                    for (block, header) in response.blocks.iter().zip(selected) {
                        assert_eq!(
                            Header::decode_all(&mut block.header.as_slice()).unwrap(),
                            *header
                        );
                    }
                }
            }
        }
        pair.stop().await;
    });
}

#[test]
fn unknown_header_starts_return_empty_responses() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let unknown = sync::aura(&header, 2, Vec::new());
        assert_eq!(pair.client.header(unknown.hash()).unwrap(), None);
        assert_eq!(pair.sdk.client.header(unknown.hash()).unwrap(), None);
        assert_eq!(pair.client.hash(unknown.number).unwrap(), None);
        assert_eq!(pair.sdk.client.hash(unknown.number).unwrap(), None);
        pair.protocol = format!("/{}/sync/2", hex::encode(genesis.hash())).into();
        for from in [
            FromBlock::Hash(unknown.hash().encode()),
            FromBlock::Number(Encode::encode(&unknown.number)),
        ] {
            let request = BlockRequest {
                fields: BlockAttributes::HEADER.to_be_u32(),
                from_block: Some(from),
                direction: Direction::Ascending as i32,
                max_blocks: 1,
                support_multiple_justifications: true,
            };
            let response = pair.request(request.encode_to_vec()).await.unwrap();
            assert_eq!(response, BlockResponse { blocks: Vec::new() }.encode_to_vec());
            assert_eq!(BlockResponse::decode(response.as_slice()).unwrap().blocks, []);
        }
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

impl Pair {
    async fn import(&mut self, header: &Header, fork_choice: sc_consensus::ForkChoiceStrategy) {
        let params = || {
            let mut block = sc_consensus::BlockImportParams::new(BlockOrigin::File, header.clone());
            block.body = Some(Vec::new());
            block.fork_choice = Some(fork_choice);
            block
        };
        let client = &*self.client;
        let imported = sc_consensus::BlockImport::import_block(&client, params()).await.unwrap();
        assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)), "{imported:?}");
        let client = &*self.sdk.client;
        let imported = sc_consensus::BlockImport::import_block(&client, params()).await.unwrap();
        assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)), "{imported:?}");
    }
}

#[test]
fn fork_header_ranges_follow_sdk_traversal() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let first = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &first).await;
        let canonical_second = sync::aura(&first, 2, Vec::new());
        let canonical_third = sync::aura(&canonical_second, 3, Vec::new());
        let fork_second = sync::aura(&first, 20, Vec::new());
        let fork_third = sync::aura(&fork_second, 21, Vec::new());
        for header in [&canonical_second, &canonical_third] {
            pair.import(header, sc_consensus::ForkChoiceStrategy::Custom(true)).await;
        }
        for header in [&fork_second, &fork_third] {
            pair.import(header, sc_consensus::ForkChoiceStrategy::Custom(false)).await;
        }
        for (number, header) in [(2, &canonical_second), (3, &canonical_third)] {
            assert_eq!(pair.client.hash(number).unwrap(), Some(header.hash()));
            assert_eq!(pair.sdk.client.hash(number).unwrap(), Some(header.hash()));
        }
        pair.protocol = format!("/{}/sync/2", hex::encode(genesis.hash())).into();
        for (direction, selected) in [
            (Direction::Descending, vec![&fork_third, &fork_second, &first, &genesis]),
            (Direction::Ascending, vec![&fork_second, &canonical_third]),
        ] {
            let request = BlockRequest {
                fields: BlockAttributes::HEADER.to_be_u32(),
                from_block: Some(FromBlock::Hash(selected[0].hash().encode())),
                direction: direction as i32,
                max_blocks: 4,
                support_multiple_justifications: true,
            };
            let expected = BlockResponse {
                blocks: selected
                    .iter()
                    .map(|header| {
                        assert_eq!(
                            pair.sdk.client.header(header.hash()).unwrap().as_ref(),
                            Some(*header)
                        );
                        BlockData {
                            hash: header.hash().encode(),
                            header: header.encode(),
                            ..Default::default()
                        }
                    })
                    .collect(),
            };
            let response = pair.request(request.encode_to_vec()).await.unwrap();
            assert_eq!(response, expected.encode_to_vec(), "{direction:?}");
            let response = BlockResponse::decode(response.as_slice()).unwrap();
            assert_eq!(response.blocks.len(), selected.len());
            for (block, header) in response.blocks.iter().zip(selected) {
                assert_eq!(Header::decode_all(&mut block.header.as_slice()).unwrap(), *header);
            }
        }
        assert_eq!(pair.client.info().best_hash, canonical_third.hash());
        assert_eq!(pair.sdk.client.info().best_hash, canonical_third.hash());
        pair.stop().await;
    });
}

#[test]
fn missing_body_stops_header_and_body_responses() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let first = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &first).await;
        let missing = sync::aura(&first, 2, Vec::new());
        let tip = sync::aura(&missing, 3, Vec::new());
        for (header, body) in [(&missing, None), (&tip, Some(Vec::new()))] {
            let params = || {
                let mut block =
                    sc_consensus::BlockImportParams::new(BlockOrigin::File, header.clone());
                block.body = body.clone();
                block.state_action = sc_consensus::StateAction::Skip;
                block.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(false));
                block
            };
            let client = &*pair.client;
            let imported =
                sc_consensus::BlockImport::import_block(&client, params()).await.unwrap();
            assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)), "{imported:?}");
            let client = &*pair.sdk.client;
            let imported =
                sc_consensus::BlockImport::import_block(&client, params()).await.unwrap();
            assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)), "{imported:?}");
        }
        assert_eq!(pair.client.header(missing.hash()).unwrap(), Some(missing.clone()));
        assert_eq!(pair.sdk.client.header(missing.hash()).unwrap(), Some(missing.clone()));
        assert_eq!(pair.client.block_body(missing.hash()).unwrap(), None);
        assert_eq!(pair.sdk.client.block_body(missing.hash()).unwrap(), None);
        assert_eq!(pair.client.block_body(tip.hash()).unwrap(), Some(Vec::new()));
        assert_eq!(pair.sdk.client.block_body(tip.hash()).unwrap(), Some(Vec::new()));
        pair.protocol = format!("/{}/sync/2", hex::encode(genesis.hash())).into();
        for (start, fields, selected) in [
            (&tip, BlockAttributes::HEADER, vec![&tip, &missing, &first]),
            (&tip, BlockAttributes::HEADER | BlockAttributes::BODY, vec![&tip]),
            (&missing, BlockAttributes::HEADER | BlockAttributes::BODY, Vec::new()),
        ] {
            let request = BlockRequest {
                fields: fields.to_be_u32(),
                from_block: Some(FromBlock::Hash(start.hash().encode())),
                direction: Direction::Descending as i32,
                max_blocks: 3,
                support_multiple_justifications: true,
            };
            let expected = BlockResponse {
                blocks: selected
                    .into_iter()
                    .map(|header| {
                        assert_eq!(
                            pair.sdk.client.header(header.hash()).unwrap(),
                            Some(header.clone())
                        );
                        BlockData {
                            hash: header.hash().encode(),
                            header: header.encode(),
                            ..Default::default()
                        }
                    })
                    .collect(),
            };
            let response = pair.request(request.encode_to_vec()).await.unwrap();
            assert_eq!(response, expected.encode_to_vec(), "{fields:?}");
            assert_eq!(BlockResponse::decode(response.as_slice()).unwrap(), expected);
        }
        pair.stop().await;
    });
}

impl Pair {
    async fn assert_no_proofs(&mut self, hash: H256) {
        let child = ChildInfo::new_default(b"light");
        assert_matches!(
            self.client.read_proof(hash, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        assert_matches!(
            self.sdk.client.read_proof(hash, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        assert_matches!(
            self.client.read_child_proof(hash, &child, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        assert_matches!(
            self.sdk.client.read_child_proof(hash, &child, &mut [CODE].into_iter()),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        assert_matches!(
            self.client.execution_proof(hash, "Core_version", &[]),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        assert_matches!(
            self.sdk.client.execution_proof(hash, "Core_version", &[]),
            Err(sp_blockchain::Error::UnknownBlock(_))
        );
        for (request, tag) in [
            (encode(&[(2, encode(&[(2, hash.encode()), (3, CODE.to_vec())]))]), 2),
            (
                encode(&[(
                    4,
                    encode(&[
                        (2, hash.encode()),
                        (3, child.prefixed_storage_key().to_vec()),
                        (6, CODE.to_vec()),
                    ]),
                )]),
                2,
            ),
            (
                encode(&[(
                    1,
                    encode(&[(2, hash.encode()), (3, b"Core_version".to_vec()), (4, Vec::new())]),
                )]),
                1,
            ),
        ] {
            let response = self.request(request).await.unwrap();
            assert_eq!(response, encode(&[(tag, Vec::new())]));
            assert_eq!(decode(&response, tag), Vec::<u8>::new());
        }
    }
}

#[test]
fn unexecuted_block_returns_no_light_proofs() {
    sync::run(async |[serving, requesting]| {
        let key = b"marker";
        let value = b"value";
        let [old, next] = generated::upgrading(key, value);
        let (genesis, input) = sync::aura_input(vec![(CODE.to_vec(), old)]);
        let first = sync::child(
            &genesis,
            BlakeTwo256::trie_root(vec![(CODE.to_vec(), next.clone())], StateVersion::V1),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            vec![sp_runtime::DigestItem::RuntimeEnvironmentUpdated],
        );
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &first).await;
        let unexecuted = sync::child(
            &first,
            BlakeTwo256::trie_root(
                vec![(CODE.to_vec(), next.clone()), (key.to_vec(), value.to_vec())],
                StateVersion::V1,
            ),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(2).encode(),
            Vec::new(),
        );
        assert_ne!(unexecuted.state_root, first.state_root);
        let params = || {
            let mut block =
                sc_consensus::BlockImportParams::new(BlockOrigin::File, unexecuted.clone());
            block.body = Some(Vec::new());
            block.state_action = sc_consensus::StateAction::Skip;
            block.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(false));
            block
        };
        let client = &*pair.client;
        let imported = sc_consensus::BlockImport::import_block(&client, params()).await.unwrap();
        assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)), "{imported:?}");
        let client = &*pair.sdk.client;
        let imported = sc_consensus::BlockImport::import_block(&client, params()).await.unwrap();
        assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)), "{imported:?}");
        let hash = unexecuted.hash();
        assert_eq!(pair.client.header(hash).unwrap(), Some(unexecuted.clone()));
        assert_eq!(pair.sdk.client.header(hash).unwrap(), Some(unexecuted));
        assert_eq!(pair.client.block_body(hash).unwrap(), Some(Vec::new()));
        assert_eq!(pair.sdk.client.block_body(hash).unwrap(), Some(Vec::new()));
        assert_eq!(
            pair.client.block_status(hash).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        assert_eq!(
            pair.sdk.client.block_status(hash).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        pair.assert_no_proofs(hash).await;
        assert_eq!(
            pair.read(&first, None, &[CODE]).await,
            HashMap::from([(CODE.to_vec(), Some(next))]),
        );
        assert_eq!(pair.client.info().finalized_hash, first.hash());
        pair.stop().await;
    });
}

#[test]
fn pruned_blocks_return_no_light_proofs() {
    sync::run(async |[serving, requesting]| {
        let genesis = generated::genesis();
        let input = generated::document(&[(genesis.hash(), 0)]);
        let first = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start_with_flags(
            serving.path(),
            requesting.path(),
            &input,
            &first,
            &["--sync=full", "--state-pruning=4"],
        )
        .await;
        let mut parent = first.clone();
        for slot in 2..=70 {
            let header = sync::aura(&parent, slot, Vec::new());
            pair.import(&header, sc_consensus::ForkChoiceStrategy::LongestChain).await;
            pair.finalize(&header);
            parent = header;
        }
        pair.store.close_all().unwrap();
        let _pruned = pair.store.prune().unwrap();
        assert_eq!(pair.client.info().finalized_hash, parent.hash());
        assert_eq!(pair.sdk.client.info().finalized_hash, parent.hash());
        assert_eq!(pair.client.header(first.hash()).unwrap(), Some(first.clone()));
        assert_eq!(pair.sdk.client.header(first.hash()).unwrap(), Some(first.clone()));
        assert_eq!(
            pair.client.block_status(first.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        assert_eq!(
            pair.sdk.client.block_status(first.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        pair.assert_no_proofs(first.hash()).await;
        assert_eq!(
            pair.read(&parent, None, &[CODE]).await,
            HashMap::from([(CODE.to_vec(), Some(generated::code()))]),
        );
        pair.stop().await;
    });
}

#[test]
fn rpc_read_proofs_match_sdk_state_and_selected_headers() {
    use jsonrpsee::core::client::ClientT as _;
    use sc_rpc_api::state::StateApiServer as _;

    sync::run(async |[serving, requesting]| {
        let key = b"key";
        let absent = b"absent";
        let initial = vec![1; 64];
        let changed = vec![2; 64];
        let code = generated::versioned(1, &[(key, &changed)]);
        let (genesis, input) =
            sync::aura_input(vec![(CODE.to_vec(), code.clone()), (key.to_vec(), initial.clone())]);
        let header = sync::child(
            &genesis,
            BlakeTwo256::trie_root(
                vec![(CODE.to_vec(), code), (key.to_vec(), changed.clone())],
                StateVersion::V1,
            ),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            Vec::new(),
        );
        let pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let address = pair.rpc_address.to_string();
        let parts: Vec<_> = address.split('/').collect();
        assert_eq!((parts[1], parts[3]), ("ip4", "tcp"));
        let (sender, receiver) =
            jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
                .connection_timeout(wait::ANSWER)
                .build(format!("ws://{}:{}", parts[2], parts[4]).parse().unwrap())
                .await
                .unwrap();
        let connection = jsonrpsee::core::client::ClientBuilder::default()
            .request_timeout(wait::ANSWER)
            .build_with_tokio(sender, receiver);
        let (sdk, _) = sc_rpc::state::new_full::<sc_service::TFullBackend<Block>, Block, _>(
            Arc::clone(&pair.sdk.client),
            Arc::new(pair.sdk.tasks.tasks.spawn_handle()),
        );
        let sdk = sdk.into_rpc();
        let keys = vec![
            sp_storage::StorageKey(key.to_vec()),
            sp_storage::StorageKey(absent.to_vec()),
            sp_storage::StorageKey(key.to_vec()),
        ];
        for (at, selected, value) in [
            (None, &header, &changed),
            (Some(genesis.hash()), &genesis, &initial),
            (Some(header.hash()), &header, &changed),
        ] {
            let response: serde_json::Value = connection
                .request("state_getReadProof", jsonrpsee::rpc_params![keys.clone(), at])
                .await
                .unwrap();
            let expected: serde_json::Value = wait::completed(
                "the SDK answers state_getReadProof",
                sdk.call("state_getReadProof", jsonrpsee::rpc_params![keys.clone(), at]),
            )
            .await
            .unwrap();
            assert_eq!(response, expected);
            assert_eq!(response.as_object().unwrap().len(), 2);
            let proof: sc_rpc_api::state::ReadProof<H256> =
                serde_json::from_value(response).unwrap();
            assert_eq!(proof.at, selected.hash());
            let proof = StorageProof::new(proof.proof.into_iter().map(|bytes| bytes.0));
            assert!(!proof.is_empty());
            assert_eq!(
                sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                    selected.state_root,
                    proof,
                    [key.as_slice(), absent.as_slice()],
                )
                .unwrap(),
                HashMap::from([(key.to_vec(), Some(value.clone())), (absent.to_vec(), None)]),
            );
        }
        drop((connection, sdk));
        pair.stop().await;
    });
}

#[test]
fn light_refusals_preserve_exact_reputation_changes() {
    shukuzo_test_utils::process::alone(|| {
        sync::run(async |[serving, requesting]| {
            let genesis = generated::genesis();
            let input = generated::document(&[(genesis.hash(), 0)]);
            let header = sync::aura(&genesis, 1, Vec::new());
            let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
            let child = ChildInfo::new_default(b"light").prefixed_storage_key();
            let protocol = pair.protocol.clone();
            let mut requester = requester(&pair, &protocol, Vec::new());
            let peer = requester.address.peer_id;
            let network = Arc::clone(&pair.network);
            // The peer store moves every reputation towards zero once a second. A banned peer that
            // never connects changes only by that decay, so a request during which its reputation
            // stays the same saw no decay of the requester's either.
            let witness = sc_network::PeerId::random();
            network.report_peer(witness, sc_network::ReputationChange::new_fatal("decay witness"));
            for (name, request, penalized) in [
                ("empty_main_keys", encode(&[(2, encode(&[(2, header.hash().encode())]))]), true),
                (
                    "empty_child_keys",
                    encode(&[(4, encode(&[(2, header.hash().encode()), (3, child.to_vec())]))]),
                    true,
                ),
                ("empty_envelope", Vec::new(), true),
                ("obsolete_tag_3", encode(&[(3, Vec::new())]), true),
                ("obsolete_tag_5", encode(&[(5, Vec::new())]), true),
                ("truncated_protobuf", vec![0x12, 1], false),
                (
                    "short_main_hash",
                    encode(&[(2, encode(&[(2, vec![1; 31]), (3, CODE.to_vec())]))]),
                    false,
                ),
                (
                    "short_child_hash",
                    encode(&[(
                        4,
                        encode(&[(2, vec![1; 31]), (3, child.to_vec()), (6, CODE.to_vec())]),
                    )]),
                    false,
                ),
                (
                    "short_call_hash",
                    encode(&[(
                        1,
                        encode(&[(2, vec![1; 31]), (3, b"Core_version".to_vec()), (4, Vec::new())]),
                    )]),
                    false,
                ),
            ] {
                let mut changes = Vec::new();
                let change = loop {
                    let witnessed = network.peer_reputation(&witness);
                    let before = network.peer_reputation(&peer);
                    assert!(
                        matches!(
                            pair.request_from(&mut requester, protocol.clone(), request.clone())
                                .await,
                            Err(RequestFailure::Refused)
                        ),
                        "{name}"
                    );
                    let after = network.peer_reputation(&peer);
                    if network.peer_reputation(&witness) == witnessed {
                        break after - before;
                    }
                    changes.push(after - before);
                    assert!(
                        changes.len() < 8,
                        "{name}: the decay fell in every request: {changes:?}"
                    );
                };
                // reason: the light handler refuses a bad request with `-(1 << 12)`
                // (`sc-network-light` `handler.rs:120`).
                assert_eq!(change, if penalized { -4096 } else { 0 }, "{name}");
            }
            requester.stop().await;
            pair.stop().await;
        });
    });
}

#[test]
fn call_proof_writes_stay_in_the_execution_overlay() {
    sync::run(async |[serving, requesting]| {
        let input_key = b"input";
        let output_key = b"output";
        let value = vec![9, 8, 7, 6];
        let code = generated::copying(input_key, output_key);
        let (genesis, input) = sync::aura_input(vec![
            (CODE.to_vec(), code.clone()),
            (input_key.to_vec(), value.clone()),
        ]);
        let header = sync::child(
            &genesis,
            BlakeTwo256::trie_root(
                vec![
                    (CODE.to_vec(), code.clone()),
                    (input_key.to_vec(), value.clone()),
                    (output_key.to_vec(), value.clone()),
                ],
                StateVersion::V1,
            ),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            Vec::new(),
        );
        let data = Block { header: header.clone(), extrinsics: Vec::new() }.encode();
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        let (result, _, mut overlay) =
            pair.execution_proof(&genesis, "Core_execute_block", &data, &code).await;
        assert_eq!(result, Vec::<u8>::new());
        assert_eq!(overlay.storage(output_key), Some(Some(value.as_slice())));
        assert_eq!(
            pair.read(&genesis, None, &[input_key.as_slice(), output_key.as_slice()]).await,
            HashMap::from(
                [(input_key.to_vec(), Some(value.clone())), (output_key.to_vec(), None),]
            ),
        );
        assert_eq!(
            pair.read(&header, None, &[output_key.as_slice()]).await,
            HashMap::from([(output_key.to_vec(), Some(value))]),
        );
        pair.stop().await;
    });
}

#[test]
fn call_read_shapes_match_sdk_execution_proofs() {
    sync::run(async |[serving, requesting]| {
        let method = "Test_read";
        let code = generated::reading(1, method, &[]);
        let rows = [
            (b"inline".as_slice(), vec![7]),
            (b"empty_value".as_slice(), Vec::new()),
            (b"".as_slice(), vec![8]),
        ];
        let (genesis, input) = sync::aura_input(
            core::iter::once((CODE.to_vec(), code.clone()))
                .chain(rows.iter().map(|(key, value)| (key.to_vec(), value.clone())))
                .collect(),
        );
        let header = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &header).await;
        for (data, value) in [
            (rows[0].0, Some(rows[0].1.clone())),
            (rows[1].0, Some(rows[1].1.clone())),
            (b"absent".as_slice(), None),
            (rows[2].0, Some(rows[2].1.clone())),
        ] {
            let (result, _, mut overlay) = pair.execution_proof(&header, method, data, &code).await;
            assert_eq!(result, value.encode());
            assert_eq!(overlay.storage(data), None);
        }
        assert_eq!(pair.client.info().finalized_hash, header.hash());
        pair.stop().await;
    });
}

#[test]
fn main_and_child_light_proofs_survive_closing() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let changes = vec![
            (None, vec![(key.clone(), Some(vec![3; 64]))]),
            (Some(child.clone()), vec![(key.clone(), Some(vec![4; 64]))]),
        ];
        let next = generated::writing(2, &changes);
        let old = generated::versioned(1, &[(CODE, &next)]);
        let main = vec![(CODE.to_vec(), old), (key.clone(), vec![1; 64])];
        let children = vec![(key.clone(), vec![2; 64])];
        let (genesis, input) = child_genesis(&child, children.clone(), main.clone());
        let mut state = sp_state_machine::InMemoryBackend::<BlakeTwo256>::from((
            generated::storage(main, [(child.clone(), children)]),
            StateVersion::V1,
        ));
        state.insert(vec![(None, vec![(CODE.to_vec(), Some(next))])], StateVersion::V1);
        let first = sync::child(
            &genesis,
            *state.root(),
            sp_consensus_aura::AURA_ENGINE_ID,
            sp_consensus_babe::Slot::from(1).encode(),
            vec![sp_runtime::DigestItem::RuntimeEnvironmentUpdated],
        );
        let mut pair = Pair::start(serving.path(), requesting.path(), &input, &first).await;
        for (trie, value) in [(None, 1), (Some(&child), 2)] {
            assert_eq!(
                pair.read(&first, trie, &[&key]).await,
                HashMap::from([(key.clone(), Some(vec![value; 64]))]),
            );
        }
        let before = [
            pair.sdk.client.read_proof(first.hash(), &mut [key.as_slice()].into_iter()).unwrap(),
            pair.sdk
                .client
                .read_child_proof(first.hash(), &child, &mut [key.as_slice()].into_iter())
                .unwrap(),
        ];
        state.insert(changes, StateVersion::V1);
        assert_ne!(first.state_root, *state.root());
        let mut parent = first.clone();
        for slot in 2..=32 {
            let header = sync::child(
                &parent,
                *state.root(),
                sp_consensus_aura::AURA_ENGINE_ID,
                sp_consensus_babe::Slot::from(slot).encode(),
                Vec::new(),
            );
            pair.import(&header, sc_consensus::ForkChoiceStrategy::LongestChain).await;
            pair.finalize(&header);
            parent = header;
        }
        pair.store.close_all().unwrap();
        let availability = pair
            .store
            .availability(first.number..=first.number, pair.store.head().unwrap().0)
            .unwrap();
        let [row] = availability.as_slice() else { panic!("one historical state") };
        let main =
            shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&key).into_owned());
        let child_entry = shukuzo_core::merkle::Entry::Child(Box::from(child.storage_key()));
        assert!(row.available.contains(&main));
        assert!(row.available.contains(&child_entry));
        assert_eq!(
            pair.client.block_status(first.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        let after = [
            pair.sdk.client.read_proof(first.hash(), &mut [key.as_slice()].into_iter()).unwrap(),
            pair.sdk
                .client
                .read_child_proof(first.hash(), &child, &mut [key.as_slice()].into_iter())
                .unwrap(),
        ];
        assert_eq!(after, before);
        for (at, main, child_value) in [(&first, 1, 2), (&parent, 3, 4)] {
            for (trie, value) in [(None, main), (Some(&child), child_value)] {
                assert_eq!(
                    pair.read(at, trie, &[&key]).await,
                    HashMap::from([(key.clone(), Some(vec![value; 64]))]),
                );
            }
        }
        pair.stop().await;
    });
}

impl Pair {
    fn finalize(&self, header: &Header) {
        let justification = Some((
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            sync::justify(header, &generated::SEED, 0),
        ));
        sc_client_api::Finalizer::finalize_block(
            &*self.client,
            header.hash(),
            justification.clone(),
            true,
        )
        .unwrap();
        sc_client_api::Finalizer::finalize_block(
            &*self.sdk.client,
            header.hash(),
            justification,
            true,
        )
        .unwrap();
    }
}

#[test]
fn main_and_child_light_proofs_survive_pruning_at_the_kept_boundary() {
    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let (genesis, input) = child_genesis(
            &child,
            vec![(key.clone(), vec![2; 64])],
            vec![(CODE.to_vec(), generated::code()), (key.clone(), vec![1; 64])],
        );
        let first = sync::aura(&genesis, 1, Vec::new());
        let mut pair = Pair::start_with_flags(
            serving.path(),
            requesting.path(),
            &input,
            &first,
            &["--sync=full", "--state-pruning=4"],
        )
        .await;
        let mut boundary = first.clone();
        for slot in 2..=67 {
            let header = sync::aura(&boundary, slot, Vec::new());
            pair.import(&header, sc_consensus::ForkChoiceStrategy::LongestChain).await;
            pair.finalize(&header);
            boundary = header;
        }
        for (trie, value) in [(None, 1), (Some(&child), 2)] {
            assert_eq!(
                pair.read(&boundary, trie, &[&key]).await,
                HashMap::from([(key.clone(), Some(vec![value; 64]))]),
            );
        }
        let before = [
            pair.sdk.client.read_proof(boundary.hash(), &mut [key.as_slice()].into_iter()).unwrap(),
            pair.sdk
                .client
                .read_child_proof(boundary.hash(), &child, &mut [key.as_slice()].into_iter())
                .unwrap(),
        ];
        let mut parent = boundary.clone();
        for slot in 68..=70 {
            let header = sync::aura(&parent, slot, Vec::new());
            pair.import(&header, sc_consensus::ForkChoiceStrategy::LongestChain).await;
            pair.finalize(&header);
            parent = header;
        }
        pair.store.close_all().unwrap();
        let _pruned = pair.store.prune().unwrap();
        assert_eq!(
            pair.client.block_status(first.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        assert_eq!(
            pair.client.block_status(boundary.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        assert_eq!(
            pair.sdk.client.block_status(boundary.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        let after = [
            pair.sdk.client.read_proof(boundary.hash(), &mut [key.as_slice()].into_iter()).unwrap(),
            pair.sdk
                .client
                .read_child_proof(boundary.hash(), &child, &mut [key.as_slice()].into_iter())
                .unwrap(),
        ];
        assert_eq!(after, before);
        for (trie, value) in [(None, 1), (Some(&child), 2)] {
            assert_eq!(
                pair.read(&boundary, trie, &[&key]).await,
                HashMap::from([(key.clone(), Some(vec![value; 64]))]),
            );
        }
        pair.stop().await;
    });
}

#[test]
fn incomplete_imported_history_returns_no_light_proofs() {
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};

    sync::run(async |[serving, requesting]| {
        let child = ChildInfo::new_default(b"light");
        let key = b"key".to_vec();
        let main = vec![(CODE.to_vec(), generated::code()), (key.clone(), vec![1; 64])];
        let children = vec![(key.clone(), vec![2; 64])];
        let storage = generated::storage(main.clone(), [(child.clone(), children.clone())]);
        let (genesis, input) = child_genesis(&child, children, main);
        let flags = ["--sync=full"];
        let (config, command) = node::configuration(&input, serving.path(), &flags, 32);
        let (store, genesis_storage) = node::store(&config, &command, &input).unwrap();
        let mut ancestor = genesis.clone();
        for slot in 1..=31 {
            ancestor = sync::aura(&ancestor, slot, Vec::new());
        }
        let checkpoint = sync::aura(&ancestor, 32, Vec::new());
        let encoded = sync::justify(&checkpoint, &generated::SEED, 0);
        let justification = sp_consensus_grandpa::GrandpaJustification::<Header>::decode_all(
            &mut encoded.as_slice(),
        )
        .unwrap();
        store
            .warp(&[shukuzo_store::finality::WarpSyncFragment {
                header: checkpoint.clone(),
                justification,
            }])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(checkpoint.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ =
            shukuzo_store::testing::record_ancestry(&store, vec![(ancestor.clone(), Vec::new())])
                .unwrap();
        let partial = shukuzo_node::service::new_partial(&config, store, genesis_storage).unwrap();
        assert_eq!(partial.parts.client.info().finalized_hash, checkpoint.hash());
        let mut pair =
            Pair::connect(config, partial, requesting.path(), &input, &flags, None).await;
        assert_eq!(pair.client.header(ancestor.hash()).unwrap(), Some(ancestor.clone()));
        assert_eq!(pair.client.block_body(ancestor.hash()).unwrap(), Some(Vec::new()));
        assert_eq!(pair.client.header(ancestor.parent_hash).unwrap(), None);
        assert_eq!(
            pair.client.block_status(ancestor.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        assert_eq!(
            pair.client.block_status(checkpoint.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        let availability = pair
            .store
            .availability(ancestor.number..=ancestor.number, pair.store.head().unwrap().0)
            .unwrap();
        assert!(availability.as_slice().iter().any(
            |shukuzo_store::availability::Row { available, at: _, absent: _ }| {
                available.contains(&shukuzo_core::merkle::Entry::Extrinsics)
            }
        ));
        pair.assert_no_proofs(ancestor.hash()).await;
        assert_eq!(checkpoint.state_root, genesis.state_root);
        let expected =
            pair.sdk.client.read_proof(genesis.hash(), &mut [key.as_slice()].into_iter()).unwrap();
        let response = pair
            .request(encode(&[(2, encode(&[(2, checkpoint.hash().encode()), (3, key.clone())]))]))
            .await
            .unwrap();
        assert_eq!(response, encode(&[(2, encode(&[(2, expected.encode())]))]));
        let encoded = decode(&decode(&response, 2), 2);
        let proof = StorageProof::decode_all(&mut encoded.as_slice()).unwrap();
        assert_eq!(
            sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                checkpoint.state_root,
                proof,
                [&key]
            )
            .unwrap(),
            HashMap::from([(key, Some(vec![1; 64]))]),
        );
        pair.stop().await;
    });
}
