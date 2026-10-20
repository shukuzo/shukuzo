use std::collections::BTreeMap;

use either::Either;
use parity_scale_codec::{Decode, DecodeWithMemTracking};

use crate::chain::Spec;
use crate::finality::Finalized;
use crate::proof::Proof;
use crate::proof::kind::Kind;
use crate::verify::{Proven, Read};
use crate::{StoreError, verify};
use shukuzo_core::merkle::{self, Key, MerkleValues, StorageBytes};

pub(crate) fn verify(
    proof: &Proof,
    chain: &Spec<impl Sized>,
    budget: &std::sync::Arc<shukuzo_core::memory::Budget>,
) -> Result<Either<Read, Proven>, StoreError> {
    let mut charge = budget.charge(0)?;
    let expected = chain.genesis().hash();
    if proof.chain != expected {
        return Err(StoreError::GenesisMismatch { found: proof.chain });
    }
    let mut authorities = chain.authority_set();
    let mut headers = BTreeMap::<u32, Finalized>::new();
    let mut path = Vec::new();
    for (header, justification) in &proof.finality {
        charge.grow(
            crate::finality::header_allocation(header)?
                + 3 * size_of::<shukuzo_core::block::Header>(),
        )?;
        path.push(header.clone());
        let advanced = authorities.advance(&path, justification.as_deref())?;
        if let Some(mut finalized) = advanced {
            charge.grow(2 * (11 * size_of::<(u32, Finalized)>() + 16 * size_of::<usize>()))?;
            let _ = headers.insert(finalized.header().number, finalized.clone());
            for ancestor in core::mem::take(&mut path).into_iter().rev().skip(1) {
                finalized = finalized.parent(ancestor)?;
                charge.grow(2 * (11 * size_of::<(u32, Finalized)>() + 16 * size_of::<usize>()))?;
                let _ = headers.insert(finalized.header().number, finalized.clone());
            }
        }
    }
    if let Some(header) = path.last() {
        return Err(StoreError::MissingJustification { block: header.number });
    }
    match &proof.kind {
        Kind::Point { block, child, rows, proof } => {
            let Some(finalized) = headers.get(block) else {
                return Err(StoreError::ProofRangeMismatch);
            };
            let keys = rows.iter().map(|(key, _)| key);
            let read = verify::read::read(finalized, child.as_ref(), proof, keys, budget)?;
            for (key, value) in rows {
                if read.values().get(key) != Some(value) {
                    return Err(StoreError::InvalidProof);
                }
            }
            Ok(Either::Left(read))
        }
        Kind::Interval { blocks: _, merkle, entries: _, files: _ } => {
            Ok(Either::Right(interval(merkle, &headers, charge)?))
        }
    }
}

fn interval(
    merkle: &[(u32, Vec<u8>)],
    headers: &BTreeMap<u32, Finalized>,
    mut charge: shukuzo_core::memory::Charge,
) -> Result<Proven, StoreError> {
    // reason: Proof::validate requires a nonempty consecutive merkle range, so the
    // finalized headers it names prove it.
    charge.grow(3 * merkle.len() * size_of::<(MerkleValues, Finalized)>())?;
    let mut rows = Vec::new();
    for (block, bytes) in merkle {
        let Some(finalized) = headers.get(block) else {
            return Err(StoreError::ProofRangeMismatch);
        };
        let decoded: Vec<Row> = shukuzo_core::scale::decode_all_with(
            bytes,
            |bytes| charge.grow(bytes).map_err(StoreError::from),
            crate::error::scale,
        )?;
        #[expect(
            clippy::disallowed_types,
            reason = "only its size is measured: trie_db's node cache slot is a OnceLock"
        )]
        let cost = decoded.len()
            * (3 * size_of::<merkle::Row>()
                + 3 * size_of::<merkle::Element>()
                + 3 * size_of::<(
                    usize,
                    std::sync::OnceLock<(bool, trie_db::ChildReference<sp_core::H256>)>,
                )>());
        charge.grow(cost)?;
        let values = charged_values(&mut charge, decoded, *block)?;
        rows.push((MerkleValues::new(values)?, finalized.clone()));
    }
    verify::charged_roots(rows, charge)
}

/// One encoded row of an interval's merkle values.
#[derive(Decode, DecodeWithMemTracking)]
struct Row {
    key: Key<Box<[u8]>>,
    block: u32,
    hashed: bool,
    value: Vec<u8>,
}

fn charged_values(
    charge: &mut shukuzo_core::memory::Charge,
    decoded: Vec<Row>,
    block: u32,
) -> Result<Vec<merkle::Row>, StoreError> {
    let mut values = Vec::with_capacity(decoded.len());
    for row in decoded {
        if row.block != block {
            return Err(StoreError::InvalidMerkle(merkle::MerkleError::BlockMismatch {
                found: row.block,
            }));
        }
        charge.grow(
            row.key.bytes().len()
                + row.value.len()
                + size_of::<trie_db::node::OwnedNode<Vec<u8>>>()
                + 2 * size_of::<usize>(),
        )?;
        values.push(merkle::Row {
            entry: row.key,
            value: StorageBytes { hashed: row.hashed, bytes: row.value },
        });
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use crate::StoreError;
    use crate::chain::tests::chain;
    use crate::proof::Proof;
    use crate::proof::kind::Kind;
    use either::Either;
    use parity_scale_codec::Encode as _;
    use shukuzo_core::block::Header;
    use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
    use shukuzo_test_support::spec;
    use sp_core::H256;
    use std::collections::BTreeSet;

    #[test]
    fn point_proof_counts_requested_key_copies() {
        const KEY_BYTES: usize = 97;
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: shukuzo_core::merkle::EMPTY_TRIE_ROOT,
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let chain = chain(&[spec::fork(0, (header.hash(), header.number))]);
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
        for count in [8, 32] {
            let proof = Proof {
                version: 1,
                chain: chain.genesis().hash(),
                specification: chain.hash(),
                extension: chain.extension().hash(),
                query: None,
                finality: vec![(header.clone(), None)],
                kind: Kind::Point {
                    block: 1,
                    child: None,
                    rows: (0..count).map(|key| (vec![key; KEY_BYTES], None)).collect(),
                    proof: sp_trie::StorageProof::empty(),
                },
            };
            let (verified, copies) =
                crate::tests::allocations_of(KEY_BYTES, || proof.verify(&chain, &budget).unwrap());
            let Either::Left(read) = verified else { panic!("point proof") };
            assert_eq!(copies, usize::from(count));
            assert_eq!(read.finalized().header(), &header);
            assert_eq!(read.values().len(), usize::from(count));
            let Kind::Point { rows, .. } = &proof.kind else { panic!("point proof") };
            assert!(read.values().keys().eq(rows.iter().map(|(key, _)| key)));
            assert!(read.values().values().all(Option::is_none));
            drop(read);
            assert_eq!(budget.remaining_shared(), budget.limit());
        }
    }

    #[test]
    fn interval_proofs_refuse_a_different_embedded_block() {
        let merkle = MerkleValues::new(vec![shukuzo_core::merkle::Row {
            entry: Entry::of(b"key").into_owned(),
            value: StorageBytes::inline(vec![7]),
        }])
        .unwrap();
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: merkle.root(),
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let chain = chain(&[spec::fork(0, (header.hash(), header.number))]);
        let mut proof = Proof {
            version: 1,
            chain: chain.genesis().hash(),
            specification: chain.hash(),
            extension: chain.extension().hash(),
            query: None,
            finality: vec![(header.clone(), None)],
            kind: Kind::Interval {
                blocks: 1..=1,
                entries: BTreeSet::from([Entry::Main(Entry::of(b"key").into_owned())]),
                merkle: vec![(1, merkle.encode(1))],
                files: Vec::new(),
            },
        };
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
        let Either::Right(proven) = proof.verify(&chain, &budget).unwrap() else {
            panic!("an interval yields proven merkle values")
        };
        assert_eq!(proven.blocks()[0].1.header(), &header);
        assert_eq!(proven.first().0.elements().len(), 1);
        assert_eq!(proven.first().0.root(), header.state_root);
        drop(proven);
        assert_eq!(budget.remaining_shared(), budget.limit());
        let Kind::Interval { merkle: rows, .. } = &mut proof.kind else {
            panic!("the proof is an interval")
        };
        rows[0].1 = merkle.encode(99);
        let decoded = Proof::from_bytes(&proof.encode()).unwrap();
        let error = decoded.verify(&chain, &budget).unwrap_err();
        assert!(
            matches!(
                error,
                StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::BlockMismatch {
                    found: 99
                })
            ),
            "{error:?}"
        );
        assert_eq!(budget.remaining_shared(), budget.limit());
    }
}
