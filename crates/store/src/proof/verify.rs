use std::collections::BTreeMap;

use either::Either;
use parity_scale_codec::{Decode, DecodeWithMemTracking};
use shukuzo_core::merkle::{self, Key, MerkleValues, StorageBytes};

use crate::StoreError;
use crate::chain::Spec;
use crate::finality::Finalized;
use crate::proof::Proof;
use crate::proof::kind::{Kind, Merkle};
use crate::verify::{self, Proven, Read};

const HEADER_ENTRY_BYTES: usize =
    2 * (11 * size_of::<(u32, Finalized)>() + 16 * size_of::<usize>());

pub(crate) fn verify<N>(
    proof: &Proof,
    chain: &Spec<N>,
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
        charge.grow(header_allocation(header)? + 3 * size_of::<shukuzo_core::block::Header>())?;
        path.push(header.clone());
        let advanced = authorities.advance(&path, justification.as_deref())?;
        if let Some(mut finalized) = advanced {
            charge.grow(HEADER_ENTRY_BYTES)?;
            let _ = headers.insert(finalized.header().number, finalized.clone());
            for ancestor in core::mem::take(&mut path).into_iter().rev().skip(1) {
                finalized = finalized.parent(ancestor)?;
                charge.grow(HEADER_ENTRY_BYTES)?;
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
    merkle: &Merkle,
    headers: &BTreeMap<u32, Finalized>,
    charge: shukuzo_core::memory::Charge,
) -> Result<Proven, StoreError> {
    // reason: the merkle range matches the proven blocks (Proof::validate), so the finalized
    // headers it names prove it.
    let count = merkle.changes.len() + 1;
    let mut base = crate::import::charge(charge.budget(), 0)?;
    let rows: Vec<merkle::Row> = shukuzo_core::scale::decode_all_with(
        &merkle.values,
        |bytes| base.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )?;
    base.grow(3 * rows.len() * (size_of::<merkle::Row>() + MerkleValues::ELEMENT_BYTES))?;
    for row in &rows {
        base.grow(
            row.entry.bytes().len()
                + row.value.bytes.len()
                + size_of::<trie_db::node::OwnedNode<Vec<u8>>>()
                + 2 * size_of::<usize>(),
        )?;
    }
    let values = MerkleValues::try_new(rows)?;
    let mut block = merkle.first;
    let mut proven = Proven::try_new(values, finalized(headers, block)?, base, count, charge)?;
    for change in &merkle.changes {
        let mut step = crate::import::charge(proven.budget(), 0)?;
        let stored: Vec<Change> = shukuzo_core::scale::decode_all_with(
            change,
            |bytes| step.grow(bytes).map_err(StoreError::from),
            crate::error::scale,
        )?;
        let changes = stored
            .into_iter()
            .map(|Change { key, value }| {
                (key, value.map(|(hashed, bytes)| StorageBytes { hashed, bytes }))
            })
            .collect();
        let next = verify::apply(proven.values(), changes, &mut step)?;
        block += 1;
        proven.push(next, finalized(headers, block)?, step)?;
    }
    Ok(proven)
}

/// The finalized header the proof names at `block`.
fn finalized(headers: &BTreeMap<u32, Finalized>, block: u32) -> Result<Finalized, StoreError> {
    headers.get(&block).cloned().ok_or(StoreError::ProofRangeMismatch)
}

fn header_allocation(header: &shukuzo_core::block::Header) -> Result<usize, StoreError> {
    let logs = &header.digest.logs;
    let Some(mut total) = logs.capacity().checked_mul(size_of::<sp_runtime::DigestItem>()) else {
        return Err(StoreError::SizeOverflow);
    };
    for item in logs {
        let bytes = match item {
            sp_runtime::DigestItem::Other(bytes)
            | sp_runtime::DigestItem::Consensus(_, bytes)
            | sp_runtime::DigestItem::Seal(_, bytes)
            | sp_runtime::DigestItem::PreRuntime(_, bytes) => bytes.capacity(),
            sp_runtime::DigestItem::RuntimeEnvironmentUpdated => 0,
        };
        let Some(sum) = total.checked_add(bytes) else { return Err(StoreError::SizeOverflow) };
        total = sum;
    }
    Ok(total)
}

/// One encoded change of a later block: the key and its value, `None` where the block removed it.
#[derive(Decode, DecodeWithMemTracking)]
struct Change {
    key: Key<Box<[u8]>>,
    value: Option<(bool, Vec<u8>)>,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use either::Either;
    use parity_scale_codec::Encode as _;
    use shukuzo_core::block::Header;
    use shukuzo_core::memory::Charge;
    use shukuzo_core::merkle::{Entry, Key, MerkleValues, StorageBytes};
    use shukuzo_test_support::spec;
    use sp_core::H256;
    use trie_db::NodeCodec as _;

    use crate::StoreError;
    use crate::chain::tests::chain;
    use crate::proof::Proof;
    use crate::proof::kind::{Kind, Merkle};

    type Stored = Vec<(Key<Box<[u8]>>, Option<(bool, Vec<u8>)>)>;
    type Rows = Vec<(Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>)>;

    const KEY_BYTES: usize = 97;
    #[test]
    fn point_proof_counts_requested_key_copies() {
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: shukuzo_core::merkle::EMPTY_TRIE_ROOT,
            extrinsics_root: H256::zero(),
            digest: Default::default(),
        };
        let chain = chain(&[spec::fork(0, (header.hash(), header.number))]);
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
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
            let Kind::Point { rows, block: _, child: _, proof: _ } = &proof.kind else {
                panic!("point proof")
            };
            assert!(read.values().keys().eq(rows.iter().map(|(key, _)| key)));
            assert!(read.values().values().all(Option::is_none));
            drop(read);
            assert_eq!(budget.remaining(), budget.limit());
        }
    }

    /// Values whose root a header names: a prefix entry, a short key and, where `child` names a
    /// value, the child roots, each leaf built at its key's own depth and positioned by `apply`.
    fn values(short: &[u8], child: Option<&[u8]>) -> MerkleValues {
        let leaf = |value: &[u8]| {
            sp_trie::NodeCodec::<sp_core::Blake2Hasher>::leaf_node(
                core::iter::empty(),
                0,
                trie_db::node::Value::Inline(value),
            )
        };
        let mut rows = Vec::new();
        if let Some(child) = child {
            rows.push((
                Entry::of(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                    .into_owned(),
                Some(StorageBytes::inline(leaf(child))),
            ));
        }
        rows.push((Entry::of(&[0x40; 32]).into_owned(), Some(StorageBytes::inline(leaf(&[1; 8])))));
        rows.push((Entry::of(b"key").into_owned(), Some(StorageBytes::inline(short.to_vec()))));
        MerkleValues::try_new(Vec::new()).unwrap().apply(rows, |key, _| key.len() * 2).unwrap()
    }

    /// A proof of blocks 1 to `states.len()` whose headers name each state's root, every block
    /// adopted by a hard fork so it needs no justification.
    fn proof_over(states: &[MerkleValues]) -> (crate::chain::Request, Proof) {
        let mut headers: Vec<Header> = Vec::new();
        for (number, state) in (1..).zip(states) {
            headers.push(Header {
                number,
                parent_hash: headers.last().map_or_else(H256::zero, Header::hash),
                state_root: state.root(),
                extrinsics_root: H256::zero(),
                digest: Default::default(),
            });
        }
        let forks: Vec<_> = (0..)
            .zip(&headers)
            .map(|(set, header)| spec::fork(set, (header.hash(), header.number)))
            .collect();
        let chain = chain(&forks);
        let proof = Proof {
            version: 1,
            chain: chain.genesis().hash(),
            specification: chain.hash(),
            extension: chain.extension().hash(),
            query: None,
            finality: headers.iter().map(|header| (header.clone(), None)).collect(),
            kind: Kind::Interval {
                blocks: 1..=u32::try_from(states.len()).unwrap(),
                entries: BTreeSet::from([Entry::Main(Entry::of(b"key").into_owned())]),
                merkle: Merkle {
                    first: 1,
                    values: states[0].encode(),
                    changes: states
                        .array_windows()
                        .map(|[before, after]| before.changes(after).unwrap().encode())
                        .collect(),
                },
                files: Vec::new(),
            },
        };
        (chain, proof)
    }

    fn changes_of(proof: &mut Proof) -> &mut Vec<Vec<u8>> {
        let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &mut proof.kind else {
            panic!("interval")
        };
        &mut merkle.changes
    }

    /// Each later block's values derive from its changes and fold to its header's root: value
    /// changes, a short key's deletion and return, and the child roots appearing and changing.
    #[test]
    fn interval_proofs_derive_each_block_from_its_changes() {
        let states = [
            values(&[7], None),
            values(&[8], Some(&[1; 4])),
            values(&[8], Some(&[2; 5])),
            values(&[9], None),
        ];
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
        for last in 0..states.len() {
            let (chain, proof) = proof_over(&states[..=last]);
            let decoded = Proof::read(&proof.encode()[..], &mut Charge::default()).unwrap();
            let Either::Right(proven) = decoded.verify(&chain, &budget).unwrap() else {
                panic!("an interval yields proven merkle values")
            };
            assert_eq!(proven.blocks().len(), last + 1);
            assert_eq!(proven.values(), &states[last]);
            assert_eq!(proven.values().root(), proven.blocks()[last].header().state_root);
            drop(proven);
            assert_eq!(budget.remaining(), budget.limit());
        }
    }

    /// Sixty-four blocks of sixty-four rows, each block changing one value.
    fn sixty_four_blocks() -> Vec<MerkleValues> {
        (0..64_u8)
            .map(|block| {
                let rows = (0..64_u8)
                    .map(|key| {
                        let value = vec![if key == 0 { block } else { key }; 16];
                        (Entry::of(&[0x10, key]).into_owned(), Some(StorageBytes::inline(value)))
                    })
                    .collect();
                MerkleValues::try_new(Vec::new())
                    .unwrap()
                    .apply(rows, |key, _| key.len() * 2)
                    .unwrap()
            })
            .collect()
    }

    /// Reading a proof charges what its decoding allocates, so a budget below that refuses the
    /// proof before it is read whole and leaves the budget whole.
    #[test]
    fn reading_a_proof_charges_what_it_holds() {
        let (_, proof) = proof_over(&sixty_four_blocks());
        let bytes = proof.encode();
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(1 << 24).unwrap());
        let mut held = budget.charge(0).unwrap();
        let (read, peak) = crate::tests::allocated(|| Proof::read(&bytes[..], &mut held).unwrap());
        assert!(held.bytes() >= peak * 9 / 10, "charged {} of a {peak}-byte peak", held.bytes());
        assert_eq!(read.encode(), bytes);
        drop((read, held));
        assert_eq!(budget.remaining(), budget.limit());
        let tight =
            std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(peak * 9 / 10).unwrap());
        let mut rest = &bytes[..];
        let error = Proof::read(&mut rest, &mut tight.charge(0).unwrap()).unwrap_err();
        assert!(matches!(error, StoreError::InsufficientMemory));
        assert_ne!(rest, <&[u8]>::default());
        assert_eq!(tight.remaining(), tight.limit());
    }

    /// Verifying an interval holds one block's values beside its headers, whatever its length,
    /// and charges at least what it holds at its peak.
    #[test]
    fn interval_verification_holds_one_block() {
        let states = sixty_four_blocks();
        let held = 2 * size_of::<Header>()
            + size_of::<crate::finality::Finalized>()
            + size_of::<(u32, Option<H256>)>();
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(1 << 24).unwrap());
        let mut measured = Vec::new();
        for count in [8, 64] {
            let (chain, proof) = proof_over(&states[..count]);
            let decoded = Proof::read(&proof.encode()[..], &mut Charge::default()).unwrap();
            let (verified, peak) =
                crate::tests::allocated(|| decoded.verify(&chain, &budget).unwrap());
            let Either::Right(proven) = verified else { panic!("interval") };
            assert_eq!(proven.values(), &states[count - 1]);
            drop(proven);
            measured.push((chain, decoded, peak, peak - count * held));
        }
        let [(_, _, _, eight), (chain, decoded, peak, sixty_four)] = measured.as_slice() else {
            unreachable!("two lengths are measured")
        };
        assert!(
            *sixty_four <= 2 * *eight,
            "eight and sixty-four blocks hold one block's values: {eight} {sixty_four}"
        );
        let tight =
            std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(peak * 9 / 10).unwrap());
        assert!(matches!(decoded.verify(chain, &tight), Err(StoreError::InsufficientMemory)));
        assert_eq!(tight.remaining(), tight.limit());
    }

    /// Invalid initial values, forged changes, missing or surplus blocks and trailing bytes
    /// are refused without spending the budget.
    #[test]
    fn interval_proofs_refuse_forged_changes() {
        let states = [values(&[7], None), values(&[8], Some(&[1; 4])), values(&[9], None)];
        let (chain, proof) = proof_over(&states);
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
        let refused = |altered: &Proof| {
            let error = Proof::read(&altered.encode()[..], &mut Charge::default())
                .and_then(|decoded| decoded.verify(&chain, &budget).map(drop))
                .unwrap_err();
            assert_eq!(budget.remaining(), budget.limit());
            error
        };
        let first = |bytes| {
            let mut altered = proof.clone();
            let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &mut altered.kind
            else {
                panic!("interval")
            };
            merkle.values = bytes;
            refused(&altered)
        };
        let invalid = vec![(Key::Short(vec![0_u8; 32]), false, vec![7_u8])].encode();
        assert!(matches!(
            first(invalid),
            StoreError::Decode(source) if source.to_string() == "noncanonical main-trie entry"
        ));
        let malformed = vec![(Entry::of(b"key"), 2_u8, vec![7_u8])].encode();
        assert!(matches!(first(malformed), StoreError::Decode(_)));
        let mut trailing = states[0].encode();
        trailing.push(0);
        assert!(matches!(
            first(trailing),
            StoreError::Decode(source) if source.to_string() == "trailing SCALE bytes"
        ));
        let row = (Entry::of(b"key"), false, vec![7_u8]);
        assert!(matches!(
            first(vec![row; 2].encode()),
            StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::DuplicateKey)
        ));
        assert!(matches!(
            first(values(&[99], None).encode()),
            StoreError::StateRootMismatch { block: 1, found: _ }
        ));

        let rows = |proof: &Proof, at: usize| -> Rows {
            let Kind::Interval { merkle, blocks: _, entries: _, files: _ } = &proof.kind else {
                panic!("interval")
            };
            let decoded: Stored =
                parity_scale_codec::DecodeAll::decode_all(&mut merkle.changes[at].as_slice())
                    .unwrap();
            decoded
                .into_iter()
                .map(|(key, value)| {
                    (key, value.map(|(hashed, bytes)| StorageBytes { hashed, bytes }))
                })
                .collect()
        };
        let second = rows(&proof, 0);
        assert!(second.iter().any(|(key, _)| matches!(key, Key::ChildRoots)));
        let third = rows(&proof, 1);
        assert!(third.iter().any(|(key, value)| matches!(key, Key::ChildRoots) && value.is_none()));

        let mut forged = proof.clone();
        let mut altered = second.clone();
        let (_, Some(value)) =
            altered.iter_mut().find(|(key, _)| matches!(key, Key::Short(_))).unwrap()
        else {
            panic!("the short key changes")
        };
        value.bytes = vec![99];
        changes_of(&mut forged)[0] = altered.encode();
        assert!(matches!(refused(&forged), StoreError::StateRootMismatch { block: 2, found: _ }));

        let mut kept = proof.clone();
        let mut altered = third.clone();
        altered.retain(|(_, value)| value.is_some());
        changes_of(&mut kept)[1] = altered.encode();
        assert!(matches!(refused(&kept), StoreError::StateRootMismatch { block: 3, found: _ }));

        let mut dropped = proof.clone();
        changes_of(&mut dropped)[0] = Rows::new().encode();
        assert!(matches!(refused(&dropped), StoreError::StateRootMismatch { block: 2, found: _ }));

        let mut unordered = proof.clone();
        let mut altered = second.clone();
        assert!(altered.len() > 1);
        altered.reverse();
        changes_of(&mut unordered)[0] = altered.encode();
        assert!(matches!(
            refused(&unordered),
            StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::InvalidOrder { index: _ })
        ));

        let mut hashed = proof.clone();
        let mut altered = second.clone();
        let (_, Some(value)) =
            altered.iter_mut().find(|(key, _)| matches!(key, Key::ChildRoots)).unwrap()
        else {
            panic!("the child roots appear")
        };
        *value = StorageBytes::hashed(vec![0; 32]);
        changes_of(&mut hashed)[0] = altered.encode();
        assert!(matches!(
            refused(&hashed),
            StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::MissingNode)
        ));

        let mut noncanonical = proof.clone();
        let mut altered = second.clone();
        let (_, Some(value)) =
            altered.iter_mut().find(|(key, _)| matches!(key, Key::ChildRoots)).unwrap()
        else {
            panic!("the child roots appear")
        };
        value.bytes.push(0);
        changes_of(&mut noncanonical)[0] = altered.encode();
        assert!(matches!(refused(&noncanonical), StoreError::InvalidMerkle(_)));

        let mut missing = proof.clone();
        let _ = changes_of(&mut missing).pop();
        assert!(matches!(refused(&missing), StoreError::ProofRangeMismatch));

        let mut surplus = proof.clone();
        changes_of(&mut surplus).push(Rows::new().encode());
        assert!(matches!(refused(&surplus), StoreError::ProofRangeMismatch));

        let mut trailing = proof.clone();
        changes_of(&mut trailing)[1].push(0);
        assert!(matches!(refused(&trailing), StoreError::Decode(_)));

        let mut old = proof;
        old.version = 2;
        assert!(matches!(refused(&old), StoreError::UnsupportedProofVersion { version: 2 }));
    }
}
