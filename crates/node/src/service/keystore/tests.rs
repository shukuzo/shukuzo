use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_consensus_aura::{AuraConsensusPair as _, AuraScheme, PqAuraPair};
use sc_rpc_api::DenyUnsafe;
use sc_service::KeystoreContainer;
use sc_service::config::KeystoreConfig;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_test_support::generated;
use sp_consensus_grandpa::{Message, Precommit};
use sp_core::crypto::{AccountId32, KeyTypeId, SecretString, Ss58Codec as _, key_types};
use sp_core::{Pair as _, sr25519};
use sp_keystore::{Keystore as _, KeystorePtr};
use subtensor_pq_consensus::PqAuthorityId;

use crate::service::keystore::{self, Keys, Role};

impl Keys {
    pub(crate) fn in_memory() -> Arc<Self> {
        Arc::new(Self(KeystoreContainer::new(&KeystoreConfig::InMemory).unwrap()))
    }
}

fn container(path: &Path, password: Option<SecretString>) -> KeystoreContainer {
    KeystoreContainer::new(&KeystoreConfig::Path { path: path.to_path_buf(), password }).unwrap()
}

/// Every Aura key BABE lacks is copied with its phrase; a BABE key already held under the same
/// public key keeps its own phrase, and a second copy changes nothing.
#[test]
fn aura_keys_missing_under_babe_are_copied_without_overwriting() {
    let directory = shukuzo_test_utils::directory::scratch();
    let keys = container(directory.path(), None);
    for (key_type, phrase, public) in
        [(key_types::AURA, "copied", [7; 32]), (key_types::AURA, "source", [8; 32])]
    {
        keys.keystore().insert(key_type, phrase, &public).unwrap();
    }
    keys.keystore().insert(key_types::BABE, "existing", &[8; 32]).unwrap();
    for _ in 0..2 {
        keystore::copy_aura(&keys).unwrap();
        let local = keys.local_keystore();
        for (public, phrase) in [([7; 32], "copied"), ([8; 32], "existing")] {
            assert_eq!(
                local.key_phrase_by_type(&public, KeyTypeId(*b"babe")).unwrap().as_deref(),
                Some(phrase)
            );
        }
        assert_eq!(local.raw_public_keys(key_types::BABE).unwrap().len(), 2);
    }
}

async fn request(keys: &Arc<Keys>, policy: DenyUnsafe, params: Value) -> Value {
    let (fast_n, fast_c) = std::os::unix::net::UnixStream::pair().unwrap();
    let (ctrl_n, ctrl_c) = std::os::unix::net::UnixStream::pair().unwrap();
    let mut node_module = jsonrpsee::RpcModule::new(());
    crate::rpc::pq_author::register(&mut node_module, Arc::clone(keys)).unwrap();
    let methods = jsonrpsee::Methods::from(node_module);
    let runtime = tokio::runtime::Handle::current();
    let unsafe_gate = match policy {
        DenyUnsafe::Yes => crate::boundary::UnsafeGate::Deny,
        DenyUnsafe::No => crate::boundary::UnsafeGate::Allow,
    };
    let server = std::thread::spawn(move || {
        let ctrl = Arc::new(ctrl_n);
        let mut frames = shukuzo_store::frame::Frames::new(Arc::clone(&ctrl), |sock| sock);
        let budget =
            Arc::new(shukuzo_core::memory::Budget::try_new(crate::boundary::CALL_BYTES).unwrap());
        let mut charge = budget.charge(0).unwrap();
        if let Ok(Some(request)) = crate::boundary::read_request(&ctrl, &mut charge) {
            let crate::boundary::wire::Request::ServiceCall(op) = request else {
                panic!("expected ServiceCall request, got {request:?}");
            };
            let reply = crate::boundary::server::invoke_service_call(
                &op,
                &methods,
                unsafe_gate,
                &runtime,
                &mut charge,
            );
            let _ = crate::boundary::reply_op(&op, &mut frames, reply.as_ref());
        }
        drop(fast_n);
    });
    let on_fatal: crate::boundary::OnFatal = Arc::new(|_| {});
    let pool = Arc::new(
        crate::boundary::BoundaryPool::try_new(vec![fast_c], vec![ctrl_c], Vec::new(), on_fatal)
            .unwrap(),
    );
    let boundary = crate::boundary::BoundaryClient::new(pool);
    let mut module = jsonrpsee::RpcModule::new(());
    let control_permits = Arc::new(tokio::sync::Semaphore::new(2));
    crate::rpc::register_service_forwarders(
        &mut module,
        &["author_generatePqConsensusKeys"],
        &boundary,
        &control_permits,
    )
    .unwrap();
    let _ = module.extensions_mut().insert(policy);
    let call = json!({
        "jsonrpc": "2.0", "id": 1, "method": "author_generatePqConsensusKeys", "params": params,
    });
    let (answer, _) = module.raw_json_request(&call.to_string(), 1).await.unwrap();
    drop(module);
    server.join().unwrap();
    serde_json::from_str(&answer).unwrap()
}

#[tokio::test]
async fn generated_keys_prove_the_account_and_sign_only_for_their_role_after_reopen() {
    let account = [0x12_u8; 32];
    let address = AccountId32::new(account).to_ss58check();
    // SHA-256 of the complete SCALE answers from node-subtensor v507.
    for (params, expected) in [
        (
            json!(["//One/soft", "ml-dsa-65", format!("0x{}", hex::encode(account))]),
            Some("43abdbd8f3a184ea58b7f7bcf3cf3575c16cce6d648f4049c041916c71b2e752"),
        ),
        (
            json!({"suri":"//One///pwd","scheme":"ml-dsa-87","account":address}),
            Some("bde427df641a9a0ec1f7814f9b64e51e394ebf6e38f845b11f0e9ea1d726a55a"),
        ),
        (json!({"account":address}), None),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let keys = Arc::new(Keys(container(directory.path(), None)));
        let answer = request(&keys, DenyUnsafe::No, params).await;
        drop(keys);
        let bytes =
            hex::decode(answer["result"].as_str().unwrap().strip_prefix("0x").unwrap()).unwrap();
        if let Some(hash) = expected {
            assert_eq!(hex::encode(sp_crypto_hashing::sha2_256(&bytes)), hash);
        }
        verify_generated(directory.path(), &account, &bytes);
    }
}

#[track_caller]
fn verify_generated(path: &Path, account: &[u8], mut bytes: &[u8]) {
    let (aura, grandpa, author_proof, voter_proof) =
        <(PqAuthorityId, PqAuthorityId, Vec<u8>, Vec<u8>)>::decode_all(&mut bytes).unwrap();
    assert_ne!(aura, grandpa);
    let keys = Keys(container(path, None));
    for (id, role, other, proof, context) in [
        (
            aura,
            key_types::AURA,
            key_types::GRANDPA,
            author_proof,
            subtensor_pq_consensus::AURA_CONTEXT,
        ),
        (
            grandpa,
            key_types::GRANDPA,
            key_types::AURA,
            voter_proof,
            subtensor_pq_consensus::GRANDPA_CONTEXT,
        ),
    ] {
        let public = id.raw_public_bytes();
        let scheme = id.scheme().unwrap();
        assert!(scheme.verify(
            public,
            &subtensor_pq_consensus::pop_message(account, public),
            subtensor_pq_consensus::POP_ACCOUNT_CONTEXT,
            &proof
        ));
        assert!(keys.has_keys(&[(id.encode(), role), (public.to_vec(), role)]));
        assert_eq!(keys.keys(role).unwrap(), [public]);
        assert_eq!(
            keys.sign_with(other, subtensor_pq_consensus::PQ_CRYPTO_ID, &id.encode(), b"block")
                .unwrap(),
            None
        );
        let signature = keys
            .sign_with(role, subtensor_pq_consensus::PQ_CRYPTO_ID, &id.encode(), b"block")
            .unwrap()
            .unwrap();
        assert!(scheme.verify(public, b"block", context, &signature));
    }
}

#[tokio::test]
async fn unsafe_and_password_refusals_leave_the_keystore_empty() {
    let directory = shukuzo_test_utils::directory::scratch();
    let keys =
        Arc::new(Keys(container(directory.path(), Some(SecretString::new("password".to_owned())))));
    let account = format!("0x{}", hex::encode([12; 32]));
    let denied = request(&keys, DenyUnsafe::Yes, json!({"suri":"//One","account":account})).await;
    assert_eq!(denied["error"]["code"], -32601);
    let raw = format!("0x{}", hex::encode([1; 32]));
    for (suri, message) in [
        ("", "secret URI cannot be empty; omit suri to generate random keys"),
        (
            &raw,
            "generate Aura key: Validation error: raw hex seed URIs cannot be imported when a keystore password is configured; use a BIP-39 mnemonic phrase or omit the seed to generate password-protected keys",
        ),
    ] {
        let answer = request(&keys, DenyUnsafe::No, json!({"suri":suri,"account":account})).await;
        assert_eq!(answer["error"], json!({"code":-32000,"message":message}));
    }
    let keys = Arc::new(Keys(container(directory.path(), None)));
    for prefix in ["0x", "0X"] {
        let suri = format!("{prefix}{}///pass", hex::encode([1; 32]));
        let answer = request(&keys, DenyUnsafe::No, json!({"suri":suri,"account":account})).await;
        assert_eq!(
            answer["error"],
            json!({"code":-32000,"message":"generate Aura key: Validation error: raw hex seed URIs do not support ///password suffixes"})
        );
    }
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn legacy_keys_match_the_development_and_local_rosters() {
    // node-subtensor v507 local, with the first authority alone on dev.
    let authors = [
        "00ac859f8a216eeb1b320b4c76d118da3d7407fa523484d0a980126d3b4d0d220a",
        "001254f7017f0b8347ce7ab14f96d818802e7e9e0c0d1b7c9acb3c726b080e7a03",
        "009026941b7aa2328a8c5ea4e25bb747a2bf92a066fae0cc3722faf58cf44d3502",
        "004017e17f10cc5a98731de9f020dbb37986f6e575789152d7fadae2b32eea6c13",
    ];
    let voters = [
        "0016f97016bbea8f7b45ae6757b49efc1080accc175d8f018f9ba719b60b0815e4",
        "005079bcd20fd97d7d2f752c4607012600b401950260a91821f73e692071c82bf5",
        "00ecccf9cddf1b329b7c6554e78b0a34ba760de390e351b0ee450a42955fb18470",
        "0098bf054a827193b21d7127e4ee53ba9a4992aa09c0acced93cf5ca5da1ff7468",
    ];
    let keys = Keys(KeystoreContainer::new(&KeystoreConfig::InMemory).unwrap());
    for (index, seed) in
        ["//One", "//Two", "//Three", "//Four", "//Alice", "//Bob"].into_iter().enumerate()
    {
        let author = keys.sr25519_generate_new(key_types::AURA, Some(seed)).unwrap();
        let voter = keys.ed25519_generate_new(key_types::GRANDPA, Some(seed)).unwrap();
        for (role, public, roster) in
            [(key_types::AURA, author.0, authors), (key_types::GRANDPA, voter.0, voters)]
        {
            let tagged = PqAuthorityId::Legacy(public).encode();
            assert!(keys.has_keys(&[(tagged.clone(), role)]));
            let encoded = hex::encode(tagged);
            assert_eq!(
                roster.iter().position(|key| *key == encoded),
                (index < roster.len()).then_some(index)
            );
        }
    }
}

#[test]
fn drnd_signs_with_the_local_sr25519_key() {
    let keys = Keys(KeystoreContainer::new(&KeystoreConfig::InMemory).unwrap());
    let drnd = KeyTypeId(*b"drnd");
    let public = keys.sr25519_generate_new(drnd, Some("//One")).unwrap();
    let signature = keys.sign_with(drnd, sr25519::CRYPTO_ID, &public.0, b"pulse").unwrap().unwrap();
    assert!(sr25519::Pair::verify(&signature.as_slice().try_into().unwrap(), b"pulse", &public));
}

#[test]
fn tagged_slh_keys_import_under_both_consensus_roles() {
    let keys = Keys(KeystoreContainer::new(&KeystoreConfig::InMemory).unwrap());
    for (kind, role, public) in [
        (
            keystore::ML_AURA,
            "aura",
            "0101801d13020e8fac5e03c7520583253eb0b77c52d6fad993ad5993dd95aecf7866c0",
        ),
        (
            keystore::ML_GRANDPA,
            "grandpa",
            "01018057148b43857c276435a5f0b6ce681eecd8f33541101fe6583bb0675ea464fac2",
        ),
    ] {
        let suri = format!("0x{}//slh-dsa-shake-128s//{role}", hex::encode([0x24; 32]));
        let public = hex::decode(public).unwrap();
        keys.insert(kind, &suri, &public).unwrap();
        assert!(keys.has_keys(&[(public, kind)]));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn development_roles_install_only_announced_keys_even_with_a_password() {
    // SHA-256 of the tagged ml-local keys from node-subtensor v507.
    let authority = |role, expected| {
        let path = format!("//One//ml-dsa-44//{role}");
        let (_, seed) = sr25519::Pair::from_string_with_seed(&path, None).unwrap();
        let scheme = subtensor_pq_consensus::ConsensusSchemeId::MlDsa44;
        let id =
            PqAuthorityId::new(scheme, scheme.public_from_seed(&seed.unwrap()).unwrap()).unwrap();
        assert_eq!(hex::encode(sp_crypto_hashing::sha2_256(&id.encode())), expected);
        id
    };
    let author =
        authority("aura", "5e3bc298bd40cd7a9f7644b05b4eabafca444b574bf530a236f480802b26f9ef");
    let voter =
        authority("grandpa", "7aeb783e8d04091afc21487c816eb14cdbb8f58d87861a79777417acb449c2cd");
    let code = generated::runtime_calls(
        &[("SessionKeys", 1), ("PqConsensusApi", 3), ("PqGrandpaConsensusApi", 3)],
        &[
            (
                "SessionKeys_generate_session_keys",
                Some("//One").encode(),
                Vec::<u8>::new().encode(),
            ),
            ("PqConsensusApi_aura_authorities", vec![], vec![author.encode()].encode()),
            (
                "PqGrandpaConsensusApi_pq_grandpa_authorities",
                vec![],
                vec![(&voter, 1_u64)].encode(),
            ),
        ],
    );
    let genesis = generated::genesis_holding(&code);
    let mut document: Value =
        serde_json::from_slice(&generated::document_holding(&code, &[(genesis.hash(), 0)]))
            .unwrap();
    document["chainType"] = json!("Local");
    let document = serde_json::to_vec(&document).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, mut config) = crate::tests::configured(
        &document,
        &["--base-path", directory.path().to_str().unwrap(), "--sync=full", "--no-prometheus"],
    );
    let (chain, storage) = crate::service::chain(
        &config,
        shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
        None,
        None,
        None,
    )
    .unwrap();
    assert_eq!(chain.genesis_hash(), genesis.hash());
    assert_eq!(storage.root(), genesis.state_root);
    let store = shukuzo_store::testing::open(
        &directory.path().join("store"),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let service = crate::service::new_partial(&config, store, storage).unwrap();
    config.role = sc_service::Role::Authority;
    let path = directory.path().join("keys");
    let open = || container(&path, Some(SecretString::new("password".to_owned())));
    for name in ["Two", "Alice", "Bob"] {
        config.network.node_name = name.to_owned();
        drop(keystore::authorities(&config, &service.parts.client, open()).unwrap());
    }
    Keys(open()).provision("One", Role::Grandpa, core::slice::from_ref(&author)).unwrap();
    assert_eq!(std::fs::read_dir(&path).unwrap().count(), 0);
    config.dev_key_seed = Some("//One".to_owned());
    let keys: KeystorePtr = keystore::authorities(&config, &service.parts.client, open()).unwrap();
    assert!(keys.insert(keystore::ML_AURA, "//Two", &author.encode()).is_err());
    assert!(
        keys.has_keys(&[
            (author.encode(), keystore::ML_AURA),
            (voter.encode(), keystore::ML_GRANDPA)
        ])
    );
    let digest = [4; 32];
    let scheme = AuraScheme::Pq(author.scheme().unwrap());
    let seal = PqAuraPair::seal(&digest, scheme, &author, &keys).unwrap();
    assert!(PqAuraPair::verify_scheme(&seal, scheme, &digest, &author));
    let vote = Message::<Header>::Precommit(Precommit::<Header> {
        target_hash: sp_core::H256::from(digest),
        target_number: 1,
    });
    let signed =
        sp_consensus_grandpa::sign_message_with_activation(keys, vote, voter, 1, 0, Some(0))
            .unwrap();
    assert!(sp_consensus_grandpa::check_message_signature_with_activation(
        &signed.message,
        &signed.id,
        &signed.signature,
        1,
        0,
        Some(0)
    ));
    drop(service.parts);
    shukuzo_test_support::service::shutdown(service.task_manager).await;
}
