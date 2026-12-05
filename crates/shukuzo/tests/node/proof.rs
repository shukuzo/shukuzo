use crate::support::chain;
#[path = "../../../store/tests/store/support/proof.rs"]
mod vectors;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
use shukuzo_node::cli::proof::{ProofError, VERIFY_BYTES, Verify};
use shukuzo_node::cli::{Cli, Subcommand};
use shukuzo_store::proof::Proof;
use shukuzo_store::proof::kind::{Kind, Merkle};
use shukuzo_store::{ErrorKind, Store, Unfinalized};
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::wait;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::{ChildInfo, ChildType, PrefixedStorageKey, StateVersion, Storage, StorageChild};
use sp_trie::{StorageProof, TrieConfiguration as _};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// The `verify` command of the proof at `proof` against the chain spec at `chain`.
fn verify(chain: &std::path::Path, proof: &std::path::Path) -> Verify {
    let Subcommand::Verify(verify) = Cli::try_from_iter([
        "shukuzo".as_ref(),
        "verify".as_ref(),
        "--chain".as_ref(),
        chain.as_os_str(),
        proof.as_os_str(),
    ])
    .unwrap()
    .command
    else {
        panic!("verify");
    };
    verify
}

/// The store error `error` carries.
fn store_error(error: &ProofError) -> &shukuzo_store::StoreError {
    let ProofError::Store(error) = error else { panic!("a store error: {error:?}") };
    error
}

/// `result` failed with the store error of `kind` that `expected` accepts.
fn refused(
    result: Result<(), ProofError>,
    kind: ErrorKind,
    expected: impl FnOnce(&shukuzo_store::StoreError) -> bool,
) {
    let ProofError::Store(error) = result.unwrap_err() else { panic!("a store error") };
    assert_eq!(error.kind(), kind, "{error:?}");
    assert!(expected(&error), "{error:?}");
}

fn input(root: H256) -> (shukuzo_store::chain::Request, Header) {
    let header = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: root,
        extrinsics_root: H256::zero(),
        digest: Default::default(),
    };
    let chain = chain::chain(&[spec::fork(0, (header.hash(), 1))]);
    (chain, header)
}

#[test]
fn documented_proof_commands_parse() {
    let document = include_str!("../../../../docs/QUERYING.md");
    let section = document.split("\n## Proofs\n").nth(1).unwrap();
    let commands = section
        .split("```sh\n")
        .nth(1)
        .unwrap()
        .split("\n```")
        .next()
        .unwrap()
        .replace("\\\n", " ")
        .replace("BLOCK", "1");
    assert_eq!(commands.lines().count(), 4);
    for command in commands.lines() {
        let _ = Cli::try_from_iter(command.split_whitespace()).unwrap();
    }
}

struct Broken(bool);

impl std::io::Write for Broken {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.0 { Ok(buf.len()) } else { Err(std::io::ErrorKind::BrokenPipe.into()) }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }
}

#[test]
fn proof_commands_verify_raw_scope_without_a_store() {
    let manifest: serde_json::Value = serde_json::from_slice(vectors::MANIFEST).unwrap();
    for (name, bytes) in vectors::FILES {
        assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(bytes)), manifest["files"][name]);
        let vector = vectors::read(bytes);
        let (chain, header) = input(vector.root);
        let child = vector.trie.map(|trie| {
            let trie = PrefixedStorageKey::new(trie);
            let (ChildType::ParentKeyId, key) = ChildType::from_prefixed_key(&trie).unwrap();
            ChildInfo::new_default(key)
        });
        let mut proof = Proof {
            version: 2,
            chain: chain.genesis().hash(),
            specification: chain.hash(),
            extension: chain.extension().hash(),
            query: Some("untrusted SQL context".into()),
            finality: vec![(header.clone(), None)],
            kind: Kind::Point {
                block: 1,
                child,
                rows: vector.expected.into_iter().collect(),
                proof: StorageProof::new(vector.nodes),
            },
        };
        let directory = shukuzo_test_utils::directory::scratch();
        let verify =
            verify(&directory.path().join("chain.json"), &directory.path().join("proof.scale"));
        std::fs::write(&verify.proof, proof.encode()).unwrap();
        let mut output = Vec::new();
        verify.run(&chain, VERIFY_BYTES, &mut output).unwrap();
        let result: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(result["genesis_hash"], serde_json::to_value(chain.genesis().hash()).unwrap());
        assert_eq!(result["block"]["hash"], serde_json::to_value(header.hash()).unwrap());
        assert_eq!(result["block"]["number"], 1);
        assert_eq!(result["chain_specification_hash"], serde_json::to_value(chain.hash()).unwrap());
        assert!(result.get("query").is_none());
        let rows = result["rows"].as_array().unwrap();
        assert_eq!(rows.len(), vector.keys.len());
        let raw: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        for expected in raw["expected"].as_array().unwrap() {
            let row = rows.iter().find(|row| row["key"] == expected[0]).unwrap();
            assert_eq!(row["value"], expected[1]);
        }
        assert_eq!(output.last(), Some(&b'\n'));
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        let Kind::Point { rows, block: _, child: _, proof: _ } = &mut proof.kind else {
            panic!("point");
        };
        rows[0].1 = Some(vec![99]);
        std::fs::write(&verify.proof, proof.encode()).unwrap();
        output.clear();
        refused(verify.run(&chain, VERIFY_BYTES, &mut output), ErrorKind::Source, |error| {
            matches!(error, shukuzo_store::StoreError::InvalidProof)
        });
        assert_eq!(output, Vec::<u8>::new());
    }
    let merkle = MerkleValues::new(Vec::new()).unwrap();
    let (chain, header) = input(merkle.root());
    let proof = Proof {
        version: 2,
        chain: chain.genesis().hash(),
        specification: chain.hash(),
        extension: chain.extension().hash(),
        query: Some("untrusted SQL".into()),
        finality: vec![(header, None)],
        kind: Kind::Interval {
            blocks: 1..=1,
            entries: BTreeSet::from([Entry::Main(Entry::of(b"missing").into_owned())]),
            merkle: Merkle { first: 1, values: merkle.encode(), changes: Vec::new() },
            files: Vec::new(),
        },
    };
    let directory = shukuzo_test_utils::directory::scratch();
    let verify =
        verify(&directory.path().join("chain.json"), &directory.path().join("interval.scale"));
    std::fs::write(&verify.proof, proof.encode()).unwrap();
    let mut output = Vec::new();
    verify.run(&chain, VERIFY_BYTES, &mut output).unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(
        report,
        serde_json::json!({
            "genesis_hash": chain.genesis().hash(),
            "blocks": [1],
            "chain_specification_hash": chain.hash(),
        })
    );
    let mut encoded = proof.encode();
    encoded.push(0);
    std::fs::write(&verify.proof, encoded).unwrap();
    output.clear();
    refused(verify.run(&chain, VERIFY_BYTES, &mut output), ErrorKind::Source, |error| {
        matches!(error, shukuzo_store::StoreError::InvalidScale(_))
    });
    assert_eq!(output, Vec::<u8>::new());
    std::fs::write(&verify.proof, proof.encode()).unwrap();
    for flush in [false, true] {
        assert!(
            verify
                .run(&chain, VERIFY_BYTES, &mut Broken(flush))
                .unwrap_err()
                .to_string()
                .contains("broken pipe")
        );
    }
}

#[tokio::test]
async fn proof_export_selects_kept_files() {
    use shukuzo_store::pruning::Pruning;

    let key = b"unit".to_vec();
    let value = vec![7];
    let root = sp_trie::LayoutV1::<BlakeTwo256>::trie_root([(key.clone(), value.clone())]);
    let (chain, header) = input(root);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        &directory.path().join("store"),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::support::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: 8 << 20,
                open_files: shukuzo_node::service::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let finalized = store.authority_set().advance(&[header], None).unwrap().unwrap();
    {
        let _lock = store.import_lock().write();
        let _ = store
            .bootstrap(
                core::iter::once(Ok(shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes::inline(value.clone()),
                })),
                &finalized,
                None,
            )
            .unwrap();
    }
    let path = directory.path().join("point.scale");
    let chain_path = directory.path().join("chain.json");
    let parse = |block: &str, keys: &[&[u8]]| {
        let mut args = vec![
            "shukuzo".to_owned(),
            "prove".into(),
            "--chain".into(),
            chain_path.to_str().unwrap().into(),
            "--at".into(),
            block.into(),
            "--output".into(),
            path.to_str().unwrap().into(),
        ];
        for key in keys {
            args.extend(["--key".into(), format!("0x{}", hex::encode(key))]);
        }
        let Subcommand::Prove(prove) = Cli::try_from_iter(args).unwrap().command else {
            panic!("prove");
        };
        prove
    };
    let prove = parse("1", &[&key, b"missing"]);
    wait::completed("the proof command returns", prove.run(Arc::clone(&store), VERIFY_BYTES))
        .await
        .unwrap();
    let proof = Proof::from_bytes(&std::fs::read(&path).unwrap()).unwrap();
    let either::Either::Left(read) = proof
        .verify(store.chain(), &Arc::new(shukuzo_core::memory::Budget::new(256 << 20).unwrap()))
        .unwrap()
    else {
        panic!("point");
    };
    assert_eq!(read.values()[&key], Some(value));
    assert_eq!(read.values()[b"missing".as_slice()], None);
    assert_eq!(read.finalized(), &finalized);
    std::fs::write(&path, b"previous").unwrap();
    // reason: a proof `verify` cannot verify within its memory is not written, whatever its scope.
    let refusal = wait::completed(
        "the proof command returns",
        parse("1", &[&key]).run(Arc::clone(&store), 1),
    )
    .await
    .unwrap_err();
    let reported = shukuzo_core::error::report(&refusal);
    assert!(
        reported.starts_with(
            "write only a proof that verify verifies within a 1 B verification budget: "
        ),
        "{reported}"
    );
    let first: &(dyn core::error::Error + 'static) = &refusal;
    assert!(
        core::iter::successors(Some(first), |cause| cause.source()).any(|cause| matches!(
            cause.downcast_ref::<shukuzo_store::StoreError>(),
            Some(shukuzo_store::StoreError::InsufficientMemory)
        )),
        "{reported}"
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"previous");
    let prove = parse("2", &[&key]);
    refused(
        wait::completed("the proof command returns", prove.run(Arc::clone(&store), VERIFY_BYTES))
            .await,
        ErrorKind::Unavailable,
        |error| matches!(error, shukuzo_store::StoreError::MissingHistory { block: 2 }),
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"previous");
    // reason: a hash names the same finalized block as its number, so the proofs are equal.
    wait::completed(
        "the proof command returns",
        parse("1", &[&key]).run(Arc::clone(&store), VERIFY_BYTES),
    )
    .await
    .unwrap();
    let numbered = std::fs::read(&path).unwrap();
    wait::completed(
        "the proof command returns",
        parse(&format!("{:#x}", finalized.hash()), &[&key]).run(Arc::clone(&store), VERIFY_BYTES),
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), numbered);
    // reason: the store holds block 2 but has not finalized it, so its hash names no finalized
    // block, as a hash the store never held does.
    let unfinalized = history::child(finalized.header(), root);
    let mut operation = store.begin_operation().unwrap();
    operation
        .set_block_data(unfinalized.clone(), Some(Vec::new()), None, None, NewBlockState::Normal)
        .unwrap();
    store.commit_operation(operation).unwrap();
    std::fs::write(&path, b"previous").unwrap();
    for hash in [unfinalized.hash(), H256::repeat_byte(0xAB)] {
        refused(
            wait::completed(
                "the proof command returns",
                parse(&format!("{hash:#x}"), &[&key]).run(Arc::clone(&store), VERIFY_BYTES),
            )
            .await,
            ErrorKind::Unavailable,
            |error| matches!(error, shukuzo_store::StoreError::UnknownBlock { hash: _ }),
        );
    }
    assert_eq!(std::fs::read(&path).unwrap(), b"previous");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
}

#[tokio::test]
async fn proof_export_covers_child_state_and_closed_intervals() {
    use frame_decode::storage::encode_storage_key_prefix;
    use shukuzo_store::chain::Request;
    use sp_state_machine::InMemoryBackend;
    use sp_storage::well_known_keys::CODE;

    let key = encode_storage_key_prefix("Proof", "Value").to_vec();
    let child = ChildInfo::new_default(b"child");
    let storage = Storage {
        top: BTreeMap::from([
            (CODE.to_vec(), runtime::metadata_code(1, 1, runtime::empty_metadata())),
            (key.clone(), vec![7]),
        ]),
        children_default: HashMap::from([(
            child.storage_key().to_vec(),
            StorageChild {
                data: BTreeMap::from([(key.clone(), vec![9])]),
                child_info: child.clone(),
            },
        )]),
    };
    let mut sdk: InMemoryBackend<BlakeTwo256> = (storage.clone(), StateVersion::V1).into();
    let mut headers = vec![history::header(29, H256::zero(), *sdk.root())];
    let writes = [
        (Vec::new(), vec![(child.storage_key().to_vec(), vec![(key.clone(), Some(vec![10]))])]),
        (vec![(key.clone(), Some(vec![8]))], Vec::new()),
    ];
    for (main, children) in &writes {
        sdk.insert(
            core::iter::once((None, main.clone()))
                .chain(children.iter().map(|(_, changes)| (Some(child.clone()), changes.clone()))),
            StateVersion::V1,
        );
        headers.push(history::child(headers.last().unwrap(), *sdk.root()));
    }
    let forks = headers
        .iter()
        .enumerate()
        .map(|(set, header)| spec::fork(set as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let mut document = spec::document("proof", storage.top.clone(), &forks);
    document["genesis"]["raw"]["childrenDefault"] = serde_json::json!({
        format!("0x{}", hex::encode(child.storage_key())): {
            format!("0x{}", hex::encode(&key)): "0x09"
        }
    });
    let (chain, storage) = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &crate::support::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        &directory.path().join("store"),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::support::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: 8 << 20,
                open_files: shukuzo_node::service::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let finalized = headers
        .iter()
        .map(|header| authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap())
        .collect::<Vec<_>>();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                shukuzo_store::genesis::rows(storage, StateVersion::V1).map(Ok),
                &finalized[0],
                None,
            )
            .unwrap();
    }
    store.close_all().unwrap();
    for (index, (main, children)) in writes.into_iter().enumerate() {
        {
            let _import = store.import_lock().write();
            let _ = store
                .commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            headers[index + 1].clone(),
                            main,
                            children,
                            StateVersion::V1,
                            shukuzo_store::Parents::seeded(
                                shukuzo_store::SeedableRandomState::fixed(),
                            ),
                        ),
                        body: history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized[index + 1],
                )
                .unwrap();
        }
        if index == 0 {
            store.close_all().unwrap();
        }
    }
    let path = directory.path().join("proof.scale");
    let chain_path = directory.path().join("chain.json");
    let parse = |scope: &[&str]| {
        let mut args = vec![
            "shukuzo".to_owned(),
            "prove".into(),
            "--chain".into(),
            chain_path.to_str().unwrap().into(),
            "--output".into(),
            path.to_str().unwrap().into(),
        ];
        args.extend(scope.iter().map(|arg| (*arg).to_owned()));
        let Subcommand::Prove(prove) = Cli::try_from_iter(args).unwrap().command else {
            panic!("prove");
        };
        prove
    };
    let child_name = format!("0x{}", hex::encode(child.storage_key()));
    let key_name = format!("0x{}", hex::encode(&key));
    let interval = ["--from", "30", "--to", "31", "--entry", "Proof.Value", "--entry", &child_name];
    std::fs::write(&path, b"previous").unwrap();
    let error = parse(&interval).run(Arc::clone(&store), VERIFY_BYTES).await.unwrap_err();
    assert_eq!(store_error(&error).kind(), ErrorKind::Unavailable);
    assert_eq!(std::fs::read(&path).unwrap(), b"previous");
    store.close_all().unwrap();

    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    for (trie, expected) in [(None, vec![8]), (Some(child.clone()), vec![10])] {
        let mut scope = vec!["--at", "31", "--key", &key_name];
        if trie.is_some() {
            scope.extend(["--trie", &child_name]);
        }
        parse(&scope).run(Arc::clone(&store), VERIFY_BYTES).await.unwrap();
        let proof = Proof::from_bytes(&std::fs::read(&path).unwrap()).unwrap();
        let either::Either::Left(read) = proof.verify(store.chain(), &budget).unwrap() else {
            panic!("point");
        };
        assert_eq!(read.child(), trie.as_ref());
        assert_eq!(read.values()[&key], Some(expected));
        assert_eq!(read.finalized(), &finalized[2]);
    }
    parse(&interval).run(Arc::clone(&store), VERIFY_BYTES).await.unwrap();
    let proof = Proof::from_bytes(&std::fs::read(&path).unwrap()).unwrap();
    let Kind::Interval { blocks, entries, files, merkle: _ } = &proof.kind else {
        panic!("interval");
    };
    assert_eq!(blocks, &(30..=31));
    assert_eq!(
        entries,
        &BTreeSet::from([
            Entry::Main(Entry::of(&key).into_owned()),
            Entry::Child(child.storage_key().into()),
        ])
    );
    assert_ne!(*files, []);
    let either::Either::Right(proven) = proof.verify(store.chain(), &budget).unwrap() else {
        panic!("interval");
    };
    assert!(proven.covering(30..=31).unwrap().iter().map(|(_, header)| header).eq(&finalized[1..]));

    std::fs::write(&path, b"previous").unwrap();
    let error = parse(&["--from", "30", "--to", "31", "--entry", "unknown::Type"])
        .run(Arc::clone(&store), VERIFY_BYTES)
        .await
        .unwrap_err();
    assert_eq!(store_error(&error).kind(), ErrorKind::Unavailable);
    assert_eq!(std::fs::read(&path).unwrap(), b"previous");
    let error = parse(&interval).run(Arc::clone(&store), 1).await.unwrap_err();
    let error = shukuzo_core::error::report(&error);
    assert!(
        error.starts_with(
            "write only a proof that verify verifies within a 1 B verification budget:"
        ),
        "{error}"
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"previous");
}
