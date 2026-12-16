mod produce;

use std::collections::BTreeSet;
use std::io::Cursor;
use std::sync::Arc;

use either::Either;
use parity_scale_codec::{Decode as _, Encode as _};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, MerkleValues};
use shukuzo_store::finality::Finalized;
use shukuzo_store::proof::Proof;
use shukuzo_store::proof::kind::{Kind, Merkle};
use shukuzo_store::{ErrorKind, File, StoreError, verify};
use shukuzo_test_support::spec;
use sp_core::H256;
use sp_runtime::Digest;
use sp_storage::{ChildInfo, ChildType, PrefixedStorageKey};
use sp_trie::StorageProof;

use crate::support::{chain, proof};

fn finalized(root: H256) -> (shukuzo_store::chain::Request, Finalized) {
    let header = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: root,
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    };
    let forks = [spec::fork(0, (header.hash(), 1))];
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::Store::open(
        directory.path(),
        chain::chain(&forks),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes: 8 << 20 },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let header = store.authority_set().advance(&[header], None).unwrap().unwrap();
    (chain::chain(&forks), header)
}

#[test]
fn proof_point_preserves_sdk_proof_vectors() {
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let manifest: serde_json::Value = serde_json::from_slice(proof::MANIFEST).unwrap();
    for (name, bytes) in proof::FILES {
        assert_eq!(
            hex::encode(sp_crypto_hashing::blake2_256(bytes)),
            manifest["files"][name].as_str().unwrap()
        );
        let vector = proof::read(bytes);
        let (chain, header) = finalized(vector.root);
        let child = vector.trie.map(|trie| {
            let key = PrefixedStorageKey::new(trie);
            let (ChildType::ParentKeyId, key) = ChildType::from_prefixed_key(&key).unwrap();
            ChildInfo::new_default(key)
        });
        let keys = vector.keys.into_iter().collect::<BTreeSet<_>>();
        let proof = StorageProof::new(vector.nodes);
        let read = verify::read::read(&header, child.as_ref(), &proof, &keys, &budget).unwrap();
        assert_eq!(read.values(), &vector.expected);
        assert_eq!(read.finalized(), &header);
        assert_eq!(read.child(), child.as_ref());
        let point = Proof {
            version: 1,
            chain: chain.genesis().hash(),
            specification: chain.hash(),
            extension: chain.extension().hash(),
            query: Some("untrusted SQL context".into()),
            finality: vec![(header.header().clone(), None)],
            kind: Kind::Point {
                block: 1,
                child,
                rows: vector.expected.clone().into_iter().collect(),
                proof,
            },
        };
        let Kind::Point { child, rows, proof, block: _ } = &point.kind else { unreachable!() };
        let node = proof.iter_nodes().next().unwrap();
        let repeated = (
            point.version,
            point.chain,
            point.specification,
            point.extension,
            &point.query,
            &point.finality,
            0_u8,
            1_u32,
            child,
            rows,
            vec![node.clone(), node.clone()],
        )
            .encode();
        let once = Proof {
            kind: Kind::Point {
                block: 1,
                child: child.clone(),
                rows: rows.clone(),
                proof: StorageProof::new([node.clone()]),
            },
            ..point.clone()
        };
        let collapsed = Proof::read(&repeated[..], &mut Charge::default()).unwrap();
        assert_eq!(collapsed.encode(), once.encode());
        let bytes = point.encode();
        let decoded = Proof::read(&bytes[..], &mut Charge::default()).unwrap();
        assert_eq!(decoded.encode(), bytes);
        let Either::Left(verified) = decoded.verify(&chain, &budget).unwrap() else {
            panic!("point proof")
        };
        assert_eq!(verified.values(), &vector.expected);

        let mut altered = point.clone();
        let Kind::Point { rows, block: _, child: _, proof: _ } = &mut altered.kind else {
            unreachable!()
        };
        rows[0].1 = Some(vec![99]);
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidProof))
        );
        let mut altered = point.clone();
        let Kind::Point { proof, block: _, child: _, rows: _ } = &mut altered.kind else {
            unreachable!()
        };
        *proof = StorageProof::empty();
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidProof))
        );
        assert!(
            matches!(verify::read::read(&header, None, &StorageProof::empty(), &BTreeSet::new(), &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidProof))
        );
        let mut altered = point.clone();
        altered.chain = H256::repeat_byte(8);
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::GenesisMismatch { found } if found == H256::repeat_byte(8)))
        );
        let mut altered = point.clone();
        altered.specification = H256::repeat_byte(8);
        altered.extension = H256::repeat_byte(9);
        altered.query = Some("SELECT 1 / 0".into());
        let _ = altered.verify(&chain, &budget).unwrap();
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(matches!(
            Proof::read(&trailing[..], &mut Charge::default()),
            Err(error) if error.kind() == ErrorKind::Source
        ));
        let mut altered = point.clone();
        altered.version = 2;
        let error = Proof::read(&altered.encode()[..], &mut Charge::default()).unwrap_err();
        assert_eq!(error.to_string(), "proof version 2 is unsupported, expected 1");
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(matches!(error, StoreError::UnsupportedProofVersion { version: 2 }));
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedProofVersion { version: 2 }))
        );
        let mut altered = point.clone();
        let Kind::Point { rows, block: _, child: _, proof: _ } = &mut altered.kind else {
            unreachable!()
        };
        rows.push(rows[0].clone());
        assert!(matches!(Proof::read(&altered.encode()[..], &mut Charge::default())
                .unwrap()
                .verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidProof)));
        let mut altered = point.clone();
        let Kind::Point { block, child: _, rows: _, proof: _ } = &mut altered.kind else {
            unreachable!()
        };
        *block = 2;
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::ProofRangeMismatch))
        );
    }
}

#[test]
fn proof_interval_refuses_inconsistent_claims() {
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let merkle = MerkleValues::try_new(vec![]).unwrap();
    let (chain, header) = finalized(merkle.root());
    let file = File::import(&mut Cursor::new([1, 2, 3])).unwrap();
    let proof = Proof {
        version: 1,
        chain: chain.genesis().hash(),
        specification: chain.hash(),
        extension: chain.extension().hash(),
        query: None,
        finality: vec![(header.header().clone(), None)],
        kind: Kind::Interval {
            blocks: 1..=1,
            entries: BTreeSet::from([Entry::Main(Entry::of(b"absent").into_owned())]),
            merkle: Merkle { first: 1, values: merkle.encode(), changes: Vec::new() },
            files: vec![file],
        },
    };
    // An identity remains a claim: these bytes have not been fetched or imported.
    let _ = proof.verify(&chain, &budget).unwrap();
    let mut altered = proof.clone();
    let Kind::Interval { entries, blocks: _, merkle: _, files: _ } = &mut altered.kind else {
        unreachable!()
    };
    entries.clear();
    assert!(
        matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidProof))
    );
    for (from, to) in [(2, 1), (0, 1), (1, 2)] {
        let mut altered = proof.clone();
        let Kind::Interval { blocks: range, entries: _, merkle: _, files: _ } = &mut altered.kind
        else {
            unreachable!()
        };
        *range = from..=to;
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::ProofRangeMismatch))
        );
    }
    for (first, changes) in [(2, Vec::new()), (0, Vec::new()), (u32::MAX, vec![Vec::new()])] {
        let mut altered = proof.clone();
        let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &mut altered.kind else {
            unreachable!()
        };
        merkle.first = first;
        merkle.changes = changes;
        assert!(
            matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::ProofRangeMismatch))
        );
    }
    let mut altered = proof.clone();
    let Kind::Interval { files, blocks: _, entries: _, merkle: _ } = &mut altered.kind else {
        unreachable!()
    };
    files.push(file);
    assert!(
        matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::InvalidProof))
    );
    for length in [(1_u64 << 30) + 1, (1_u64 << 32) + 17, u64::MAX] {
        let mut altered = proof.clone();
        let Kind::Interval { files, blocks: _, entries: _, merkle: _ } = &mut altered.kind else {
            unreachable!()
        };
        files[0] = File::decode(&mut (file.hash(), length).encode().as_slice()).unwrap();
        // A byte claim authenticates no file and allocates none of its claimed payload.
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
        let _ = Proof::read(&altered.encode()[..], &mut Charge::default())
            .unwrap()
            .verify(&chain, &budget)
            .unwrap();
    }
    let mut altered = proof;
    altered.finality.clear();
    assert!(
        matches!(altered.verify(&chain, &budget), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::ProofRangeMismatch))
    );
}
