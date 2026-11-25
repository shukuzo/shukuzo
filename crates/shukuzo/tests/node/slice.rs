use shukuzo_store::Store;
use sp_blockchain::HeaderBackend as _;
use std::sync::Arc;

fn parent_code_hashes(
    store: &Arc<Store>,
    client: &shukuzo_node::service::Client,
    first: u32,
    last: &shukuzo_core::block::Header,
    finalized: &shukuzo_store::finality::Finalized,
) -> std::collections::BTreeSet<[u8; 32]> {
    let codes = store
        .code_history(
            finalized,
            first..=finalized.header().number,
            sp_core::traits::CallContext::Offchain,
            None,
        )
        .unwrap();
    let mut hashes = codes
        .sources()
        .map(|(_, source)| {
            source
                .unwrap()
                .prepare(sp_core::traits::CallContext::Offchain)
                .unwrap()
                .unwrap()
                .code()
                .hash()
        })
        .collect::<std::collections::BTreeSet<_>>();
    for number in finalized.header().number + 1..last.number {
        let hash = client.hash(number).unwrap().unwrap();
        let _ = hashes.insert(
            client
                .state_at(hash)
                .unwrap()
                .code(sp_core::traits::CallContext::Offchain)
                .unwrap()
                .code()
                .hash(),
        );
    }
    hashes
}

#[test]
fn parent_code_hashes_include_finalized_and_held_upgrades() {
    crate::node::run(async {
        use sc_client_api::Finalizer as _;
        use sc_consensus::{
            BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
        };
        use shukuzo_test_support::{generated, history, spec};
        use sp_runtime::traits::{BlakeTwo256, Hash as _};
        use sp_storage::{StateVersion, well_known_keys::CODE};

        let unused = generated::aura_counting(4, 6000, "oracle_unused", None);
        let held = generated::aura_counting(3, 6000, "oracle_held", Some((CODE, &unused)));
        let boundary = generated::aura_counting(2, 6000, "oracle_boundary", Some((CODE, &held)));
        let initial = generated::aura_counting(1, 6000, "oracle_initial", Some((CODE, &boundary)));
        let hashes =
            [&initial, &boundary, &held, &unused].map(|code| sp_crypto_hashing::blake2_256(code));
        eprintln!(
            "oracle input hashes (initial,boundary,held,unused)={:?}",
            hashes.map(hex::encode)
        );
        let root = |code: &Vec<u8>| {
            BlakeTwo256::trie_root(vec![(CODE.to_vec(), code.clone())], StateVersion::V1)
        };
        let genesis = history::header(0, Default::default(), root(&initial));
        let headers = history::chain(1, genesis.hash(), [&boundary, &held, &unused].map(root));
        let forks =
            [&genesis, &headers[0]].map(|header| spec::fork(0, (header.hash(), header.number)));
        let document = spec::document("code-oracle", [(CODE.to_vec(), initial)], &forks);
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, mut service) =
            crate::client::start(directory.path(), &serde_json::to_vec(&document).unwrap());
        for header in &headers {
            let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::File, header.clone());
            block.state_action = StateAction::Execute;
            block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
            block.body = Some(Vec::new());
            let imported = crate::node::alive(
                "the code-upgrade block import returns",
                &mut [("importing", &mut service.task_manager)],
                service.parts.consensus.import_block(block),
            )
            .await
            .unwrap();
            assert!(
                matches!(imported, ImportResult::Imported(_)),
                "block {} expected Imported, observed {imported:?}",
                header.number
            );
        }
        service.parts.client.finalize_block(headers[0].hash(), None, true).unwrap();
        while store.close().unwrap().is_some() {}
        let finalized = store.finalized(None).unwrap().unwrap();
        let expected: std::collections::BTreeSet<[u8; 32]> = [
            "1ca423be2291e27ecb487110cba36271836b11251d06b3599dbabbfcfad95270",
            "feb68853d0e441a28230f653b247179a985ed2c0d29e57c3a01a996741ab108d",
            "bb86ac0b53322431cfab69a7016f1652f943c24e920264b78553438adff2d1e6",
        ]
        .map(|hash| <[u8; 32]>::try_from(hex::decode(hash).unwrap()).unwrap())
        .into();
        let actual = parent_code_hashes(
            &store,
            &service.parts.client,
            genesis.number,
            &headers[2],
            &finalized,
        );
        eprintln!(
            "parent-code oracle finalized={} last={} expected_hex={:?} observed_hex={:?} excluded_post_state={}",
            finalized.header().number,
            headers[2].number,
            expected.iter().map(hex::encode).collect::<Vec<_>>(),
            actual.iter().map(hex::encode).collect::<Vec<_>>(),
            hex::encode(hashes[3])
        );
        assert_eq!(
            actual,
            expected,
            "parent-code hashes through finalized={} and held parents before last={}; unused post-state hash={:?}",
            finalized.header().number,
            headers[2].number,
            hashes[3]
        );
        // The partial service's verifiers hold the transaction pool, whose task ends with its last
        // handle.
        drop((
            service.parts.import_queue,
            service.parts.transaction_pool,
            (
                service.parts.link,
                service.parts.serving,
                service.parts.consensus,
                service.parts.voter,
            ),
        ));
        shukuzo_test_support::service::shutdown(service.task_manager).await;
    });
}
