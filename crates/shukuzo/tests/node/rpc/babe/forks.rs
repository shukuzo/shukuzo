use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::HeaderBackend as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus_epochs::ViableEpoch;
use sc_rpc_api::DenyUnsafe;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_node::service;
use shukuzo_test_support::generated;
use sp_consensus_babe::AllowedSlots;
use sp_consensus_babe::digests::NextEpochDescriptor;
use sp_core::Pair as _;
use sp_core::crypto::{ByteArray as _, key_types};
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::InMemoryBackend;
use sp_storage::{StateVersion, well_known_keys};

use crate::rpc::babe::{Sdk, Started};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_authorship_matches_sdk_across_an_epoch_boundary_and_best_fork() {
    let directory = shukuzo_test_utils::directory::scratch();
    let started = Started::start(
        directory.path(),
        AllowedSlots::PrimaryAndSecondaryPlainSlots,
        "--rpc-methods=unsafe",
    );
    let _ = started.select().await;
    let expected = KeystoreContainer::new(&KeystoreConfig::Path {
        path: directory.path().join("sdk-keys"),
        password: None,
    })
    .unwrap();
    for seed in [generated::SEED, [3; 32], [4; 32]] {
        let public = sp_consensus_babe::AuthorityPair::from_seed(&seed).public().to_raw_vec();
        let uri = format!("0x{}", hex::encode(seed));
        expected.keystore().insert(key_types::BABE, &uri, &public).unwrap();
        let answer = started
            .call("author_insertKey", json!(["babe", uri, format!("0x{}", hex::encode(public))]))
            .await;
        assert!(answer.get("error").is_none(), "{answer}");
    }
    let original = crate::rpc::babe::code(&started.configuration, 3);
    let mut state = InMemoryBackend::<BlakeTwo256>::from((
        BTreeMap::from([(well_known_keys::CODE.to_vec(), original)]),
        StateVersion::V1,
    ));
    let mut state_a = state.clone();
    let digest = |slot: u64| sp_runtime::Digest {
        logs: vec![sp_runtime::DigestItem::PreRuntime(
            sp_consensus_babe::BABE_ENGINE_ID,
            sp_consensus_babe::digests::PreDigest::SecondaryPlain(
                sp_consensus_babe::digests::SecondaryPlainPreDigest {
                    authority_index: 0,
                    slot: slot.into(),
                },
            )
            .encode(),
        )],
    };
    let first = started.node.import_block(
        &started.genesis,
        &mut state_a,
        crate::rpc::writes(None, &[(b"branch", Some(b"a"))]),
        NewBlockState::Normal,
        Vec::new(),
        digest(3),
    );
    let second = started.node.import_block(
        &started.genesis,
        &mut state,
        crate::rpc::writes(None, &[(b"branch", Some(b"b"))]),
        NewBlockState::Normal,
        Vec::new(),
        digest(3),
    );
    let publication = started.node.consensus.state();
    let selected = Arc::clone(&*publication.borrow());
    let service::consensus::ConsensusMode::Babe(link) = selected.as_ref() else {
        panic!("the imported BABE head selects BABE");
    };
    for (header, seed) in [(&first, [3; 32]), (&second, [4; 32])] {
        let epoch = sc_consensus_babe::Epoch::genesis(&started.configuration, 3.into());
        let next = ViableEpoch::<sc_consensus_babe::Epoch>::UnimportedGenesis(epoch).increment((
            NextEpochDescriptor {
                authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&seed).public(), 1)],
                randomness: seed,
            },
            sp_consensus_babe::BabeEpochConfiguration {
                c: (0, 1),
                allowed_slots: AllowedSlots::PrimaryAndSecondaryPlainSlots,
            },
        ));
        link.epoch_changes()
            .shared_data()
            .import(
                sc_consensus_epochs::descendent_query(&*started.node.client),
                header.hash(),
                header.number,
                started.genesis.hash(),
                next,
            )
            .unwrap();
    }
    let sdk = Sdk::start(&started, expected.keystore(), DenyUnsafe::No);
    assert_authorship(&started, &sdk, &first, generated::SEED, 3).await;
    let next = crate::rpc::babe::code(&started.configuration, 13);
    let a_next = started.node.import_block(
        &first,
        &mut state_a,
        crate::rpc::writes(None, &[(well_known_keys::CODE, Some(&next))]),
        NewBlockState::Normal,
        Vec::new(),
        digest(13),
    );
    let b_next = started.node.import_block(
        &second,
        &mut state,
        crate::rpc::writes(None, &[(well_known_keys::CODE, Some(&next))]),
        NewBlockState::Normal,
        Vec::new(),
        digest(13),
    );
    for (head, seed, first) in
        [(&a_next, [3; 32], 13_u64), (&b_next, [4; 32], 13), (&a_next, [3; 32], 13)]
    {
        assert_authorship(&started, &sdk, head, seed, first).await;
    }
    sdk.shutdown().await;
    started.shutdown().await;
}

async fn assert_authorship(
    started: &Started,
    sdk: &Sdk,
    head: &Header,
    seed: [u8; 32],
    first: u64,
) {
    let mut operation = started.node.store.begin_operation().unwrap();
    operation.mark_head(head.hash()).unwrap();
    started.node.store.commit_operation(operation).unwrap();
    assert_eq!(started.node.client.info().best_hash, head.hash());
    let reference = sdk.answer(json!([])).await;
    let actual = started.call("babe_epochAuthorship", json!([])).await;
    assert_eq!(actual, reference);
    assert!(actual.get("error").is_none(), "{actual}");
    let public =
        serde_json::to_value(sp_consensus_babe::AuthorityPair::from_seed(&seed).public()).unwrap();
    let claims = &actual["result"][public.as_str().unwrap()];
    assert_eq!(claims["secondary"], json!((first..first + 10).collect::<Vec<_>>()));
    assert_eq!(actual["result"].as_object().unwrap().len(), 1);
}
