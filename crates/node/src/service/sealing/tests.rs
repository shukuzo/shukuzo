//! A single validator advertises the same key it decrypts with and finalizes by command.

use core::num::NonZeroU64;
use std::sync::Arc;

use futures::StreamExt as _;
use sc_client_api::{BlockchainEvents as _, HeaderBackend as _};
use sc_consensus_manual_seal::rpc::{ManualSeal, ManualSealApiServer as _};
use shukuzo_store::sync::testing;
use shukuzo_test_utils::wait;
use sp_inherents::InherentDataProvider as _;
use sp_timestamp::Timestamp;

use crate::cli::Sealing;
use crate::service::authoring::Authoring;
use crate::service::{self, sealing};

#[tokio::test]
async fn the_advertised_key_stays_paired_with_the_decryption_key() {
    let shield = sealing::dev_shield().unwrap();
    let provider = stc_shield::InherentDataProvider::new(Arc::clone(&shield));
    let data = provider.create_inherent_data().await.unwrap();
    let public = data
        .get_data::<stp_shield::InherentType>(&stp_shield::INHERENT_IDENTIFIER)
        .unwrap()
        .unwrap()
        .unwrap();
    let secret = shield.current_dec_key().unwrap();
    // The ML-KEM decapsulation key contains the encapsulation key.
    assert!(secret.windows(public.len()).any(|window| window == public.as_slice()));
    shield.roll_for_next_slot().unwrap();
    assert_eq!(shield.next_enc_key().unwrap(), public.as_slice());
    assert!(shield.current_dec_key().unwrap() == secret);
}

#[tokio::test]
async fn sealing_imports_once_and_finalizes_by_command() {
    let directory = shukuzo_test_utils::directory::scratch();
    let args = [
        "shukuzo",
        "--chain",
        "local",
        "--sealing",
        "manual",
        "--base-path",
        directory.path().to_str().unwrap(),
        "--no-prometheus",
    ]
    .map(std::ffi::OsString::from);
    let crate::cli::Command::Run(run) = crate::cli::options::parse(&args).unwrap().command else {
        panic!("run")
    };
    let (config, document) = run.load(tokio::runtime::Handle::current(), None).unwrap();
    assert!(config.role.is_authority());
    let (chain, storage) = service::chain(&config, document, None, None, None).unwrap();
    let store = shukuzo_store::testing::open(
        &directory.path().join("store"),
        chain,
        None,
        testing::observed,
    );
    let service::Service { parts, task_manager } =
        service::new_partial(&config, store, storage).unwrap();
    let author = Authoring {
        config: &config,
        client: &parts.client,
        store: &parts.backend,
        pool: &parts.transaction_pool,
        consensus: &parts.consensus,
        spawn: task_manager.spawn_handle(),
    };
    let start = Timestamp::new(1_790_000_000_000);
    let (manual, commands) = sealing::commands();
    let trigger = sealing::seal(&author, run.sealing.unwrap().0, commands, start).unwrap();
    let rpc = ManualSeal::new(manual).into_rpc();
    let worker = tokio::spawn(trigger.run);
    let mut parent = parts.client.info().genesis_hash;
    // The v507 wire reply, with the hash of the block built from this process's key.
    for finalize in [false, true] {
        let request = format!(
            r#"{{"jsonrpc":"2.0","method":"engine_createBlock","params":[true,{finalize},"{parent:#x}"],"id":1}}"#
        );
        let before = testing::counts(&parts.backend).root_updates;
        let (reply, _) =
            wait::completed("manual seal", rpc.raw_json_request(&request, 1)).await.unwrap();
        let info = parts.client.info();
        let hash = info.best_hash;
        assert_ne!(parent, hash, "{reply}");
        assert_eq!(
            reply,
            format!(
                r#"{{"jsonrpc":"2.0","id":1,"result":{{"hash":"{hash:#x}","aux":{{"header_only":false,"clear_justification_requests":false,"needs_justification":false,"bad_justification":false,"is_new_best":true}},"proof_size":0}}}}"#
            )
        );
        // Ethereum requests an intermediate root before FRAME's final root. Import adds neither.
        assert_eq!(testing::counts(&parts.backend).root_updates - before, 2);
        assert!(trigger.handoff.try_lock().unwrap().is_none());
        if !finalize {
            assert_eq!(info.finalized_hash, parent);
            assert!(rpc.call::<_, bool>("engine_finalizeBlock", [hash]).await.unwrap());
        }
        assert_eq!(parts.client.info().finalized_hash, hash);
        parent = hash;
    }
    drop(rpc);
    worker.await.unwrap();
    automatic(&author, start).await;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
}

async fn automatic(author: &Authoring<'_>, start: Timestamp) {
    let parent = author.client.info().best_hash;
    let (manual, instant) = sealing::commands();
    let mut trigger = sealing::seal(author, Sealing::Instant, instant, start).unwrap();
    assert!(futures::poll!(&mut trigger.run).is_pending());
    let rpc = ManualSeal::new(manual).into_rpc();
    tokio::select! {
        () = &mut trigger.run => panic!("instant sealing stopped"),
        result = wait::completed("instant create", rpc.call::<_, serde_json::Value>("engine_createBlock", [true, false])) => assert!(result.unwrap()["hash"].is_string()),
    };
    let hash = author.client.info().best_hash;
    assert_ne!(hash, parent);
    tokio::select! {
        () = trigger.run => panic!("instant sealing stopped"),
        result = wait::completed("instant finalize", rpc.call::<_, bool>("engine_finalizeBlock", [hash])) => assert!(result.unwrap()),
    }
    assert_eq!(author.client.info().finalized_hash, hash);
    let mut finalized = author.client.finality_notification_stream();
    let (_, timed) = sealing::commands();
    let interval =
        sealing::seal(author, Sealing::Interval(NonZeroU64::new(1000).unwrap()), timed, start)
            .unwrap();
    let next = tokio::select! {
        () = interval.run => panic!("interval sealing stopped"),
        next = wait::completed("interval finality", finalized.next()) => next.unwrap(),
    };
    assert_eq!(next.header.parent_hash, hash);
}
