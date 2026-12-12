use core::assert_matches;
use core::num::NonZeroU32;
use core::ops::ControlFlow;
use either::Either;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use scale_info::meta_type;
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use shukuzo_store::chain::{Request, Spec};
use shukuzo_store::finality::Finalized;
use shukuzo_store::proof::Proof;
use shukuzo_store::proof::kind::Kind;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Store, StoreError, Unfinalized, proof};
use shukuzo_test_support::justification;
use shukuzo_test_support::runtime::{executor, metadata_code, storage_metadata};
use sp_consensus_grandpa::AuthorityPair;
use sp_core::{H256, Pair as _};
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Arc;

fn decode(
    proof: &Proof,
    chain: &Spec<impl Sized>,
) -> Either<shukuzo_store::verify::Read, shukuzo_store::verify::Proven> {
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let encoded = proof.encode();
    let proof = Proof::from_bytes(&encoded).unwrap();
    assert_eq!(proof.encode(), encoded);
    proof.verify(chain, &budget).unwrap()
}

/// A finalized history whose main entry is removed at 4092 and child entry at 4091, closed
/// through 4095, with the proofs it served at its head.
struct Closed {
    directory: shukuzo_test_utils::directory::Scratch,
    store: Arc<Store>,
    document: serde_json::Value,
    chain_bytes: Vec<u8>,
    kept: Vec<Proof>,
}

const KEPT: [u32; 8] = [4087, 4088, 4089, 4090, 4091, 4092, 4094, 4095];

fn prefix() -> Vec<u8> {
    encode_storage_key_prefix("Proof", "Value").to_vec()
}

fn keys() -> BTreeSet<Vec<u8>> {
    BTreeSet::from([prefix(), b"short".to_vec(), b"empty".to_vec(), b"missing".to_vec()])
}

fn child_keys() -> BTreeSet<Vec<u8>> {
    BTreeSet::from([b"key".to_vec(), b"missing".to_vec(), vec![]])
}

fn child() -> ChildInfo {
    ChildInfo::new_default(b"child")
}

fn narrow(store: &Store) -> Result<Proof, StoreError> {
    proof::produce::interval(
        store,
        4089..=4089,
        &BTreeSet::from([
            Entry::Main(Entry::of(&prefix()).into_owned()),
            Entry::Child(child().storage_key().into()),
            Entry::Extrinsics,
        ]),
        Some("narrow range".into()),
    )
}

fn closed() -> Closed {
    let metadata = storage_metadata(
        ("Proof", 0),
        "Proof",
        "Value",
        v14::StorageEntryType::Plain(meta_type::<u32>()),
    );
    let prefix = prefix();
    let child = child();
    let top = [
        (CODE.to_vec(), metadata_code(1, 1, metadata)),
        (prefix.clone(), 10_u32.encode()),
        (b"short".to_vec(), vec![9; 80]),
        (b"empty".to_vec(), vec![]),
    ]
    .into_iter()
    .map(|(key, value)| (format!("0x{}", hex::encode(key)), format!("0x{}", hex::encode(value))))
    .collect::<BTreeMap<_, _>>();
    let first_key = AuthorityPair::from_seed(&[7; 32]);
    let second_key = AuthorityPair::from_seed(&[8; 32]);
    let mut document = json!({
        "name": "generated", "id": "generated", "bootNodes": [],
        "genesis": {"raw": {"top": top, "childrenDefault": {"0x6368696c64": {"0x": "0x", "0x6b6579": format!("0x{}", hex::encode([3;80]))}}}},
        "shukuzo": {
            "hardForks": [{"setId": 9, "block": [H256::zero(),1], "authorities": [[first_key.public(),1]], "lastFinalized": null}],
            "timestamp": null, "indexAliases": []
        }
    });
    let executor = executor();
    let (provisional, storage) =
        Request::new(&serde_json::to_vec(&document).unwrap(), &executor, NonZeroU32::new(32), None)
            .unwrap();
    let mut sdk: sp_state_machine::InMemoryBackend<BlakeTwo256> =
        (storage, StateVersion::V1).into();
    let mut root = provisional.genesis().clone();
    root.number = 4087;
    let mut headers = vec![root];
    let mut changes = Vec::new();
    let mut expected = BTreeMap::new();
    let _ = expected.insert(4087, (Some(10_u32.encode()), Some(vec![3; 80])));
    for number in 4088..=4095 {
        let value = if number != 4092 { Some((number * 3).encode()) } else { None };
        let child_value = if number != 4091 { Some(vec![number as u8; 80]) } else { None };
        let delta = vec![(prefix.clone(), value.clone())];
        let child_delta = vec![(b"key".to_vec(), child_value.clone())];
        sdk.insert(
            vec![(None, delta.clone()), (Some(child.clone()), child_delta.clone())],
            StateVersion::V1,
        );
        let parent = headers.last().unwrap();
        let header = Header {
            number,
            parent_hash: parent.hash(),
            state_root: *sdk.root(),
            extrinsics_root: parent.extrinsics_root,
            digest: Default::default(),
        };
        headers.push(header);
        changes.push((delta, child_delta));
        let _ = expected.insert(number, (value, child_value));
    }
    document["shukuzo"]["hardForks"] = json!([
        {"setId": 9, "block": [headers[0].hash(),4087], "authorities": [[first_key.public(),1]], "lastFinalized": null},
        {"setId": 17, "block": [headers[2].hash(),4089], "authorities": [[second_key.public(),1]], "lastFinalized": null}
    ]);
    let chain_bytes = serde_json::to_vec(&document).unwrap();
    let (chain, storage) =
        Request::new(&chain_bytes, &executor, NonZeroU32::new(32), None).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let rows = shukuzo_store::genesis::rows(storage, chain.code().version().state_version())
        .collect::<Vec<_>>();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let mut finalized = BTreeMap::<u32, Finalized>::new();
    let _ = finalized.insert(4087, authorities.advance(&headers[..1], None).unwrap().unwrap());
    let checkpoint = authorities.advance(&headers[1..3], None).unwrap().unwrap();
    let _ = finalized.insert(4088, checkpoint.parent(headers[1].clone()).unwrap());
    let _ = finalized.insert(4089, checkpoint);
    let proof = justification::justification(
        headers.last().unwrap(),
        core::slice::from_ref(&second_key),
        1,
        17,
    );
    let mut current = authorities
        .advance(&headers[3..], Some(&parity_scale_codec::Encode::encode(&proof)[..]))
        .unwrap()
        .unwrap();
    let _ = finalized.insert(4095, current.clone());
    for header in headers[3..headers.len() - 1].iter().rev() {
        current = current.parent(header.clone()).unwrap();
        let _ = finalized.insert(header.number, current.clone());
    }
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows.into_iter().map(Ok), &finalized[&4087], None).unwrap();
    }
    let initial =
        proof::produce::point(&store, 4087, None, &BTreeSet::from([b"empty".to_vec()]), None)
            .unwrap();
    let _ = decode(&initial, store.chain());
    // reason: the bootstrap state is the open head's flat state, not yet in a closed file.
    proves_as_the_sdk(&store, 4087, None, &keys());
    proves_as_the_sdk(&store, 4087, Some(child.clone()), &child_keys());
    let absent_child = proof::produce::point(
        &store,
        4087,
        Some(ChildInfo::new_default(b"absent")),
        &BTreeSet::from([b"key".to_vec()]),
        None,
    )
    .unwrap();
    let Either::Left(read) = decode(&absent_child, store.chain()) else { unreachable!() };
    assert_eq!(read.values()[b"key".as_slice()], None);
    assert!(
        matches!(proof::produce::point(&store, 4087, None, &BTreeSet::new(), None), Err(error) if error.kind() == ErrorKind::Request && matches!(error, StoreError::InvalidRange))
    );
    assert!(
        matches!(proof::produce::point(&store, 4088, None, &BTreeSet::from([b"key".to_vec()]), None), Err(error) if error.kind() == ErrorKind::Unavailable && matches!(error, StoreError::MissingHistory { block: 4088 }))
    );
    assert!(
        matches!(proof::produce::interval(&store, 4087..=4087, &BTreeSet::new(), None), Err(error) if error.kind() == ErrorKind::Request && matches!(error, StoreError::InvalidRange))
    );
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4087..=4087)))
    }
    .unwrap();
    let keys = keys();
    let child_keys = child_keys();
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let mut kept = Vec::new();
    for (index, (delta, child_delta)) in changes.into_iter().enumerate() {
        let header = &headers[index + 1];
        let block = header.number;
        store.close_all().unwrap();
        {
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            delta,
                            vec![(child.storage_key().to_vec(), child_delta)],
                            StateVersion::V1,
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized[&block],
                )
                .unwrap();
        }
        if block != 4095 {
            if [4088, 4090, 4094].contains(&block) {
                assert!(matches!(
                    proof::produce::point(&store, block, None, &keys, None),
                    Err(error) if error.kind() == ErrorKind::Unavailable
                ));
            }
            if block == 4088 {
                // History begins at 4088: its snapshot is closed before 4089 is committed.
                let _closing = store.import_lock().upgradable_read();
                assert_eq!(store.close().unwrap(), Some(4088..=4088));
            }
            continue;
        }
        assert!(matches!(
            proof::produce::interval(&store, block..=block, &BTreeSet::from([entry.clone()]), None),
            Err(error) if error.kind() == ErrorKind::Unavailable
        ));
        // reason: the head is committed and not yet closed.
        proves_as_the_sdk(&store, block, None, &keys);
        proves_as_the_sdk(&store, block, Some(child.clone()), &child_keys);
        let from = 4089;
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(from..=block)))
        }
        .unwrap();
        // reason: the bootstrap state is kept data, served from the flat tables and then from
        // its snapshots once the first range closing folds past it.
        for at in KEPT {
            for identity in [None, Some(child.clone())] {
                let selected = if identity.is_some() { &child_keys } else { &keys };
                let proof = proof::produce::point(
                    &store,
                    at,
                    identity.clone(),
                    selected,
                    Some("raw proof".into()),
                )
                .map_err(|error| {
                    format!("point at {at}, child {identity:?}, head {block}: {error:?}")
                })
                .unwrap();
                // reason: the verifier adopts the hard fork at 4089 by its configured hash, so a
                // path to it or above leaves out the blocks between the first hard fork and it.
                let path: Vec<u32> =
                    proof.finality.iter().map(|(header, _)| header.number).collect();
                assert_eq!(path.contains(&4088), at == 4088, "point at {at}: {path:?}");
                let Either::Left(read) = decode(&proof, store.chain()) else { panic!("point") };
                assert_eq!(read.finalized().header(), &headers[(at - 4087) as usize]);
                assert_eq!(read.values()[b"missing".as_slice()], None);
                if identity.is_some() {
                    assert_eq!(read.values()[b"key".as_slice()], expected[&at].1);
                    assert_eq!(read.values()[b"".as_slice()], Some(vec![]));
                } else {
                    assert_eq!(read.values()[&prefix], expected[&at].0);
                    assert_eq!(read.values()[b"short".as_slice()], Some(vec![9; 80]));
                    assert_eq!(read.values()[b"empty".as_slice()], Some(vec![]));
                }
                kept.push(proof);
            }
        }
        let proof = narrow(&store).unwrap();
        let Kind::Interval { merkle, files, blocks: _, entries: _ } = &proof.kind else {
            panic!("interval")
        };
        assert_matches!(files.as_slice(), [_, ..]);
        // reason: the interval commits to the block it names, whatever span its files hold.
        assert_eq!(merkle.blocks(), Some(4089..=4089));
        let Either::Right(proven) = decode(&proof, store.chain()) else { panic!("interval") };
        assert_eq!(proven.blocks().len(), 1);
        for (_, finalized) in proven.blocks() {
            let (merkle, _charge) = proven.merkle(finalized.header().number).unwrap();
            assert_eq!(
                merkle.root(),
                headers[(finalized.header().number - 4087) as usize].state_root
            );
        }
        for identity in files {
            let bytes = fs::read(directory.path().join(identity.name())).unwrap();
            assert_eq!(shukuzo_store::File::import(&mut bytes.as_slice()).unwrap(), *identity);
        }
        kept.push(proof);
    }
    Closed { directory, store, document, chain_bytes, kept }
}

/// Asserts that the point proof of `selected` at `at` is the SDK's read proof of the same keys
/// over the block's state: the same trie nodes, so the verifier reads the same values from either.
fn proves_as_the_sdk(
    store: &Store,
    at: u32,
    identity: Option<ChildInfo>,
    selected: &BTreeSet<Vec<u8>>,
) {
    use sc_client_api::backend::Backend as _;
    use sp_state_machine::backend::AsTrieBackend as _;
    let produced = proof::produce::point(store, at, identity.clone(), selected, None).unwrap();
    let Kind::Point { proof, block: _, child: _, rows: _ } = &produced.kind else {
        panic!("point")
    };
    let header = &produced.finality.iter().find(|(header, _)| header.number == at).unwrap().0;
    let state =
        store.state_at(header.hash(), sc_client_api::backend::TrieCacheContext::Untrusted).unwrap();
    let sdk = match &identity {
        Some(child) => sp_state_machine::prove_child_read_on_trie_backend(
            state.as_trie_backend(),
            child,
            selected,
        ),
        None => sp_state_machine::prove_read_on_trie_backend(state.as_trie_backend(), selected),
    }
    .unwrap();
    let context = format!("block {at}, child {identity:?}");
    assert_eq!(sdk.encode(), proof.encode(), "{context}");
    let Either::Left(ours) = decode(&produced, store.chain()) else { panic!("point") };
    let mut swapped = produced.clone();
    let Kind::Point { proof, block: _, child: _, rows: _ } = &mut swapped.kind else {
        panic!("point")
    };
    *proof = sdk;
    let Either::Left(theirs) = decode(&swapped, store.chain()) else { panic!("point") };
    assert_eq!(ours.values(), theirs.values(), "{context}");
}

/// Point proofs at every kept block of a closed history are the SDK's read proofs.
#[test]
fn point_proofs_are_the_sdks_read_proofs() {
    let Closed { store, directory: _, document: _, chain_bytes: _, kept: _ } = closed();
    for at in KEPT {
        proves_as_the_sdk(&store, at, None, &keys());
        proves_as_the_sdk(&store, at, Some(child()), &child_keys());
    }
}

#[test]
fn proofs_offline_verified() {
    let Closed { directory, store, document, chain_bytes, kept } = closed();
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let executor = executor();
    let first_key = AuthorityPair::from_seed(&[7; 32]);
    let local = Request::new(&chain_bytes, &executor, NonZeroU32::new(32), None).unwrap().0;
    let mut no_fork = document.clone();
    let _ = no_fork["shukuzo"]["hardForks"].as_array_mut().unwrap().pop();
    let no_fork =
        Request::new(&serde_json::to_vec(&no_fork).unwrap(), &executor, NonZeroU32::new(32), None)
            .unwrap()
            .0;
    let mut wrong_authority = document;
    wrong_authority["shukuzo"]["hardForks"][1]["authorities"] = json!([[first_key.public(), 1]]);
    let wrong_authority = Request::new(
        &serde_json::to_vec(&wrong_authority).unwrap(),
        &executor,
        NonZeroU32::new(4096),
        None,
    )
    .unwrap()
    .0;
    let last = kept.last().unwrap();
    assert!(matches!(
        last.verify(&no_fork, &budget),
        Err(error) if error.kind() == ErrorKind::Source
    ));
    // reason: 4095 is final on a justification the set of the hard fork at 4089 signed, which the
    // interval at 4089 alone does not need.
    let justified = kept
        .iter()
        .rev()
        .find(|proof| matches!(proof.kind, Kind::Point { block: 4095, .. }))
        .unwrap();
    assert!(matches!(
        justified.verify(&wrong_authority, &budget),
        Err(error) if error.kind() == ErrorKind::Source
    ));
    let mut tampered = last.clone();
    let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &mut tampered.kind else {
        unreachable!()
    };
    let empty = shukuzo_core::merkle::MerkleValues::new(vec![]).unwrap();
    let actual = empty.root();
    let block = merkle.first;
    merkle.values = empty.encode();
    let expected =
        tampered.finality.iter().find(|(header, _)| header.number == block).unwrap().0.state_root;
    let Err(error) = tampered.verify(&local, &budget) else {
        panic!("tampered commitment did not return a root mismatch")
    };
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, StoreError::StateRootMismatch { block: at, found } if at == block && found == actual),
        "{error:?}"
    );
    assert_ne!(actual, expected);
    drop(store);
    drop(directory);
    for proof in kept {
        let _ = decode(&proof, &local);
    }
}

type Changes = ControlFlow<u32, Option<Vec<(u32, Option<Vec<u8>>)>>>;
type Answers = (shukuzo_store::availability::Rows, bool, [Changes; 2], Vec<Vec<u8>>, Vec<Vec<u8>>);

/// Every history answer of `store`: availability, archive completeness, the main and child
/// entries' value changes, the transition candidates since 4088 and the served proofs.
fn answers(store: &Arc<Store>) -> Answers {
    let state = store.state().unwrap();
    let child = child();
    let prefix = prefix();
    let changes = |identity: Option<&ChildInfo>, key: &[u8]| -> Changes {
        match state.storage_changes(identity, key, 4088..=4095, || false).unwrap() {
            ControlFlow::Break(block) => ControlFlow::Break(block),
            ControlFlow::Continue(values) => {
                ControlFlow::Continue(values.map(|values| values.map(Result::unwrap).collect()))
            }
        }
    };
    let ControlFlow::Continue(Some(transitions)) =
        state.transition_keys(&state, 4088, &|| false).unwrap()
    else {
        panic!("transitions since 4088 are complete")
    };
    let mut candidates = Vec::new();
    for identity in [None, Some(&child)] {
        let mut after = None;
        while let ControlFlow::Continue(Some(key)) =
            transitions.next(identity, b"", after.as_deref(), &|| false).unwrap()
        {
            candidates.push(key.clone());
            after = Some(key);
        }
    }
    let mut proofs = Vec::new();
    for at in KEPT {
        for (identity, selected) in [(None, keys()), (Some(child.clone()), child_keys())] {
            proofs.push(
                proof::produce::point(store, at, identity, &selected, Some("raw proof".into()))
                    .unwrap()
                    .encode(),
            );
        }
    }
    proofs.push(narrow(store).unwrap().encode());
    (
        store.availability(4087..=4095).unwrap(),
        shukuzo_store::testing::archive_history_complete(store).unwrap(),
        [changes(None, &prefix), changes(Some(&child), b"key")],
        candidates,
        proofs,
    )
}

#[test]
fn full_row_history_answers_without_commitment_table() {
    let Closed { directory, store, chain_bytes, kept, document: _ } = closed();
    let before = answers(&store);
    assert_eq!(
        before.4,
        kept.iter().map(parity_scale_codec::Encode::encode).collect::<Vec<_>>(),
        "the history serves the proofs it served at its head"
    );
    drop(store);
    let tables = || {
        use redb::{ReadableDatabase as _, TableHandle as _};
        let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let read = db.begin_read().unwrap();
        read.list_tables()
            .unwrap()
            .map(|table| table.name().to_owned())
            .filter(|name| name.starts_with("commitments/"))
            .collect::<Vec<_>>()
    };
    assert_eq!(tables(), Vec::<String>::new(), "closing records no commitments table");
    let (chain, _) = Request::new(&chain_bytes, &executor(), NonZeroU32::new(32), None).unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(answers(&store), before);
    drop(store);
    assert_eq!(tables(), Vec::<String>::new(), "reopening recreates no commitments table");
}

/// A point proof and an interval proof at a block below the first one a removal kept refuse;
/// from it, each is the proof made before the removal, after a reopen too.
#[test]
fn proofs_below_the_kept_history_refuse() {
    let Closed { directory, store, chain_bytes, document: _, kept: _ } = closed();
    let keys = keys();
    let entries = BTreeSet::from([Entry::Main(Entry::of(&prefix()).into_owned())]);
    let proofs = |store: &Store, block: u32| {
        [
            proof::produce::point(store, block, None, &keys, None),
            proof::produce::interval(store, block..=block, &entries, None),
        ]
        .map(|proof| proof.map(|proof| proof.encode()))
    };
    let refused = |store: &Store, block: u32| {
        for proof in proofs(store, block) {
            let error = proof.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Unavailable);
            assert!(
                matches!(error, StoreError::MissingHistory { block: at } if at == block),
                "{error:?}"
            );
        }
    };
    let before = proofs(&store, 4092).map(Result::unwrap);
    store.record_first_kept_test(4092).unwrap();
    assert_eq!(proofs(&store, 4092).map(Result::unwrap), before);
    refused(&store, 4091);
    drop(store);
    let (chain, _) = Request::new(&chain_bytes, &executor(), NonZeroU32::new(32), None).unwrap();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(proofs(&store, 4092).map(Result::unwrap), before);
    refused(&store, 4091);
}
