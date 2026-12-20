//! History an archive from genesis serves a peer over loopback, and the provider record that
//! names it.

use std::sync::Arc;

use futures::StreamExt as _;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_client_api::ProofProvider as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_network::service::traits::RequestResponseConfig as _;
use sc_network::{
    DhtEvent, Event, IfDisconnected, KademliaKey, Litep2pNetworkBackend, NetworkDHTProvider as _,
    NetworkEventStream as _, NetworkRequest as _, NetworkStateInfo as _, ProtocolName,
};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::Store;
use shukuzo_test_support::{generated, history};
use sp_storage::StateVersion;

use crate::node::Running;

/// The archive's last block, the end of file range 2.
const HEAD: u32 = 95;
/// The value each block writes, so that range 1's file takes two answers.
const VALUE_BYTES: usize = 80 * 1024;

/// Commits blocks 1 to [`HEAD`] to `store` final, each writing [`VALUE_BYTES`] new bytes at one
/// key, closes their files and returns the headers from genesis on.
fn extend(store: &Store) -> Vec<Header> {
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=HEAD {
        let parent = headers.last().unwrap();
        let changes = vec![(b"key".to_vec(), Some(history::noise(number, VALUE_BYTES)))];
        let state =
            store.state_at(parent.hash(), sc_client_api::TrieCacheContext::Untrusted).unwrap();
        let (root, transaction) = sp_state_machine::Backend::storage_root(
            &state,
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        );
        drop(state);
        let header = history::child(parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(changes, Vec::new()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        if store.chain().is_file_range_end(header.number) {
            store.close_all().unwrap();
        }
        headers.push(header);
    }
    headers
}

/// An archive from genesis serves a peer its whole ranges' files in answers that join to the
/// file, length 0 for a range past its head and a `/state/2` proof of a closed block, and the
/// peer's provider lookup names it alone: the peer is an archive that warp-syncs, which publishes
/// no record.
#[test]
fn an_archive_from_genesis_serves_history_and_is_its_provider() {
    crate::sync::run(async |[serving, asking]| {
        let input = generated::document(&[(generated::genesis().hash(), 0)]);
        let (config, service) = crate::setup::service(
            serving.path(),
            &input,
            &["--sync=full", "--state-pruning=archive-canonical"],
        );
        let store = Arc::clone(&service.parts.backend);
        let headers = extend(&store);
        let state = sc_network_sync::state_request_handler::generate_protocol_config::<
            _,
            Block,
            Litep2pNetworkBackend,
        >(
            &config.protocol_id(),
            generated::genesis().hash(),
            config.chain_spec.fork_id(),
            async_channel::bounded(1).0,
        )
        .protocol_name()
        .clone();
        let (mut archive, archive_network, archive_rpc, _) = Running::start(config, service);
        let archive_peer = archive_network.local_peer_id();

        let (config, service) = crate::setup::service(
            asking.path(),
            &input,
            &[
                "--sync=warp",
                "--state-pruning=archive-canonical",
                "--reserved-only",
                &format!("--bootnodes={}", crate::sync::address(&archive_network)),
            ],
        );
        let client = Arc::clone(&service.parts.client);
        let (mut peer, network, rpc, _) = Running::start(config, service);
        let protocol: ProtocolName =
            format!("/{}/shukuzo/history/1", hex::encode(generated::genesis().hash())).into();
        let mut ask = async |what: &str, protocol: &ProtocolName, request: Vec<u8>| {
            let (answer, _) = crate::node::alive(
                what,
                &mut [("archive", archive.watch()), ("peer", peer.watch())],
                network.request(
                    archive_peer,
                    protocol.clone(),
                    request,
                    None,
                    IfDisconnected::TryConnect,
                ),
            )
            .await
            .unwrap();
            answer
        };

        let file = store.history_file(1).unwrap();
        let length = u32::try_from(file.file().bytes()).unwrap();
        let first = ask("range 1 from its start", &protocol, (1_u32, 0_u32).encode()).await;
        assert_eq!(first[..4], length.to_le_bytes());
        assert_eq!(first.len(), 4 + 2 * 1024 * 1024);
        let rest = u32::try_from(first.len() - 4).unwrap();
        let second = ask("range 1 after the first answer", &protocol, (1, rest).encode()).await;
        assert_eq!(second[..4], length.to_le_bytes());
        let joined = [&first[4..], &second[4..]].concat();
        assert_eq!(sp_core::H256(sp_core::hashing::blake2_256(&joined)), file.file().hash());
        let past = ask("range 3, past the head", &protocol, (3_u32, 0_u32).encode()).await;
        assert_eq!(past, [0_u8; 4]);

        let closed = &headers[63];
        let request = prost_sdk::Message::encode_to_vec(&sc_network_sync::StateRequest {
            block: closed.hash().encode(),
            start: Vec::new(),
            no_proof: false,
        });
        let bytes = ask("block 63's state", &state, request).await;
        let response =
            <sc_network_sync::StateResponse as prost_sdk::Message>::decode(&*bytes).unwrap();
        let proof = sp_trie::CompactProof::decode_all(&mut response.proof.as_slice()).unwrap();
        let (states, depth) = client.verify_range_proof(closed.state_root, proof, &[]).unwrap();
        assert_eq!(depth, 0);
        assert!(
            states.0[0].key_values.contains(&(b"key".to_vec(), history::noise(63, VALUE_BYTES)))
        );

        let key = KademliaKey::new(&sp_core::hashing::blake2_256(protocol.as_bytes()));
        let mut events = network.event_stream("history-providers");
        network.get_providers(key.clone());
        let providers = crate::node::alive(
            "the peer's provider lookup ends",
            &mut [("archive", archive.watch()), ("peer", peer.watch())],
            async {
                let mut found = Vec::new();
                while let Some(event) = events.next().await {
                    match event {
                        Event::Dht(DhtEvent::ProvidersFound(of, providers)) if of == key => {
                            found.extend(providers);
                        }
                        Event::Dht(
                            DhtEvent::NoMoreProviders(of) | DhtEvent::ProvidersNotFound(of),
                        ) if of == key => return found,
                        _ => {}
                    }
                }
                panic!("the peer's network events ended before its lookup did");
            },
        )
        .await;
        assert_eq!(providers, [archive_peer]);

        // reason: the JSON-RPC handlers hold the transaction pool, whose background task serves
        // it until its last handle drops.
        drop((events, network, rpc, archive_network, archive_rpc));
        peer.stop().await;
        archive.stop().await;
    });
}
