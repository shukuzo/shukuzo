//! Verifying a proof as its file is read.

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, Read as _};
use std::sync::Arc;

use either::Either;
use parity_scale_codec::{Compact, Decode, DecodeWithMemTracking, Input, IoReader};
use shukuzo_core::block::Header;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{self, Entry, Key, MerkleValues, StorageBytes};
use shukuzo_core::scale::{self, ScaleError};
use sp_core::H256;
use sp_storage::ChildInfo;
use sp_trie::StorageProof;

use crate::chain::Spec;
use crate::finality::Finalized;
use crate::verify::{self, Proven, Read};
use crate::{File, StoreError};

const HEADER_ENTRY_BYTES: usize =
    2 * (11 * size_of::<(u32, Finalized)>() + 16 * size_of::<usize>());

/// Verifies the proof `input` holds against the recipient's accepted `chain`.
///
/// Its parts are read in the order they stand. `budget` holds the finalized headers and either a
/// point's rows or one block of an interval, never the file. Verification authenticates no SQL
/// computation.
pub fn verify<N, Source: BufRead>(
    mut input: Source,
    chain: &Spec<N>,
    budget: &Arc<Budget>,
) -> Result<Either<Read, Proven>, StoreError> {
    let mut version = Vec::with_capacity(size_of::<u32>());
    let _ = input
        .by_ref()
        .take(crate::cast::widen_usize_to_u64(size_of::<u32>()))
        .read_to_end(&mut version)
        .map_err(StoreError::Read)?;
    let version = scale::decode_prefix(&mut version.as_slice())?;
    if version != crate::proof::VERSION {
        return Err(StoreError::UnsupportedProofVersion { version });
    }
    let codec = &mut IoReader(&mut input);
    let genesis: H256 = next(codec, &mut budget.charge(0)?)?;
    if genesis != chain.genesis().hash() {
        return Err(StoreError::GenesisMismatch { found: genesis });
    }
    let (_specification, _extension, _query): (H256, H256, Option<String>) =
        next(codec, &mut budget.charge(0)?)?;
    let mut charge = budget.charge(0)?;
    let headers = finality(codec, chain, &mut charge)?;
    let kind: u8 = next(codec, &mut charge)?;
    let verified = match kind {
        0 => Either::Left(point(codec, &headers, budget)?),
        1 => Either::Right(interval(codec, &headers, charge)?),
        _ => {
            let unknown = parity_scale_codec::Error::from("unknown kind of proof");
            return Err(StoreError::InvalidScale(ScaleError::Decode(unknown)));
        }
    };
    let rest = input.fill_buf().map_err(StoreError::Read)?.len();
    if rest != 0 {
        return Err(StoreError::InvalidScale(ScaleError::UnexpectedBytes { count: rest }));
    }
    Ok(verified)
}

/// The next part of a proof, each allocation of it charged to `charge` before it is made.
fn next<T: Decode, Source: Input>(
    input: &mut Source,
    charge: &mut Charge,
) -> Result<T, StoreError> {
    scale::decode_prefix_with(
        input,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        StoreError::InvalidScale,
    )
}

/// The headers the proof finalizes, by number.
fn finality<N, Source: Input>(
    input: &mut Source,
    chain: &Spec<N>,
    charge: &mut Charge,
) -> Result<BTreeMap<u32, Finalized>, StoreError> {
    let mut authorities = chain.authority_set();
    let mut headers = BTreeMap::<u32, Finalized>::new();
    let mut path = Vec::new();
    let Compact(count) = next::<Compact<u32>, _>(input, charge)?;
    for _ in 0..count {
        let (header, justification): (Header, Option<Vec<u8>>) = next(input, charge)?;
        charge.grow(3 * size_of::<Header>())?;
        path.push(header);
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
    Ok(headers)
}

/// The storage rows a proof carries, each key with its value, `None` where absent.
type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;

fn point<Source: Input>(
    input: &mut Source,
    headers: &BTreeMap<u32, Finalized>,
    budget: &Arc<Budget>,
) -> Result<Read, StoreError> {
    let mut charge = budget.charge(0)?;
    let (block, child): (u32, Option<ChildInfo>) = next(input, &mut charge)?;
    let (rows, proof): (Rows, StorageProof) = next(input, &mut charge)?;
    if rows.is_empty() || rows.array_windows().any(|[left, right]| left.0 >= right.0) {
        return Err(StoreError::InvalidProof);
    }
    let finalized = finalized(headers, block)?;
    let keys = rows.iter().map(|(key, _)| key);
    let read = verify::read::read(&finalized, child.as_ref(), &proof, keys, budget)?;
    if rows.iter().any(|(key, value)| read.values().get(key) != Some(value)) {
        return Err(StoreError::InvalidProof);
    }
    Ok(read)
}

fn interval<Source: Input>(
    input: &mut Source,
    headers: &BTreeMap<u32, Finalized>,
    mut charge: Charge,
) -> Result<Proven, StoreError> {
    let (blocks, entries, first): (RangeInclusive<u32>, BTreeSet<Entry>, u32) =
        next(input, &mut charge)?;
    if blocks.is_empty() || first != *blocks.start() {
        return Err(StoreError::ProofRangeMismatch);
    }
    if entries.is_empty() {
        return Err(StoreError::InvalidProof);
    }
    let later = *blocks.end() - first;
    #[expect(clippy::disallowed_methods, reason = "an empty range is refused above")]
    let count = headers.range(blocks).count();
    if count != crate::cast::widen_u32_to_usize(later) + 1 {
        return Err(StoreError::ProofRangeMismatch);
    }
    let mut base = crate::import::charge(charge.budget(), 0)?;
    let encoded: Vec<u8> = next(input, &mut base)?;
    // reason: an interval commits to exactly the blocks it proves.
    if next::<Compact<u32>, _>(input, &mut charge)? != Compact(later) {
        return Err(StoreError::ProofRangeMismatch);
    }
    let rows: Vec<merkle::Row> = scale::decode_all_with(
        &encoded,
        |bytes| base.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )?;
    drop(encoded);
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
    let mut block = first;
    let mut proven = Proven::try_new(values, finalized(headers, block)?, base, count, charge)?;
    for _ in 0..later {
        let mut step = crate::import::charge(proven.budget(), 0)?;
        let change: Vec<u8> = next(input, &mut step)?;
        let stored: Vec<Change> = scale::decode_all_with(
            &change,
            |bytes| step.grow(bytes).map_err(StoreError::from),
            crate::error::scale,
        )?;
        drop(change);
        let changes = stored
            .into_iter()
            .map(|Change { key, value }| {
                (key, value.map(|(hashed, bytes)| StorageBytes { hashed, bytes }))
            })
            .collect();
        let applied = verify::apply(proven.values(), changes, &mut step)?;
        block += 1;
        proven.push(applied, finalized(headers, block)?, step)?;
    }
    let files: Vec<File> = next(input, &mut crate::import::charge(proven.budget(), 0)?)?;
    if files.array_windows().any(|[left, right]| left.hash() >= right.hash()) {
        return Err(StoreError::InvalidProof);
    }
    Ok(proven)
}

/// The finalized header the proof names at `block`.
fn finalized(headers: &BTreeMap<u32, Finalized>, block: u32) -> Result<Finalized, StoreError> {
    headers.get(&block).cloned().ok_or(StoreError::ProofRangeMismatch)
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
    use shukuzo_core::merkle::{Entry, Key, MerkleValues, StorageBytes};
    use shukuzo_test_support::spec;
    use sp_core::H256;
    use trie_db::NodeCodec as _;

    use crate::StoreError;
    use crate::chain::tests::chain;
    use crate::proof::kind::{Kind, Merkle};
    use crate::proof::{Proof, verify};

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
            assert_eq!(copies, 2 * usize::from(count), "the proof's key and the read's");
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
            let bytes = proof.encode();
            let chunks = std::io::BufReader::with_capacity(last + 1, &bytes[..]);
            let Either::Right(proven) = verify::verify(chunks, &chain, &budget).unwrap() else {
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
            let bytes = proof.encode();
            let (verified, peak) =
                crate::tests::allocated(|| verify::verify(&bytes[..], &chain, &budget).unwrap());
            let Either::Right(proven) = verified else { panic!("interval") };
            assert_eq!(proven.values(), &states[count - 1]);
            drop(proven);
            measured.push((chain, bytes, peak, peak - count * held));
        }
        let [(_, _, _, eight), (chain, bytes, peak, sixty_four)] = measured.as_slice() else {
            unreachable!("two lengths are measured")
        };
        assert!(
            *sixty_four <= 2 * *eight,
            "eight and sixty-four blocks hold one block's values: {eight} {sixty_four}"
        );
        let tight =
            std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(peak * 9 / 10).unwrap());
        let mut rest = &bytes[..];
        assert!(matches!(
            verify::verify(&mut rest, chain, &tight),
            Err(StoreError::InsufficientMemory)
        ));
        assert_ne!(rest, <&[u8]>::default(), "a refused proof is not read whole");
        assert_eq!(tight.remaining(), tight.limit());
    }

    /// The budget bounds what verifying holds at once, not the length of the proof.
    #[test]
    fn an_interval_longer_than_the_budget_verifies() {
        let states: Vec<_> = (0..64_u8).map(|block| values(&[block; 8 << 10], None)).collect();
        let (chain, proof) = proof_over(&states);
        let bytes = proof.encode();
        let budget =
            std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(bytes.len() / 2).unwrap());
        assert!(verify::verify(&bytes[..], &chain, &budget).unwrap().is_right());
        assert_eq!(budget.remaining(), budget.limit());
    }

    /// Invalid initial values, forged changes, missing or surplus blocks and trailing bytes
    /// are refused without spending the budget.
    #[test]
    fn interval_proofs_refuse_forged_changes() {
        let states = [values(&[7], None), values(&[8], Some(&[1; 4])), values(&[9], None)];
        let (chain, proof) = proof_over(&states);
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
        let refused = |altered: &Proof| {
            let error = altered.verify(&chain, &budget).unwrap_err();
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

        let mut claimed = proof.clone();
        let Kind::Interval { blocks, merkle, entries: _, files: _ } = &mut claimed.kind else {
            panic!("interval")
        };
        *blocks = *blocks.start()..=u32::MAX;
        merkle.values = vec![0; 2 * budget.limit()];
        let refusal = refused(&claimed);
        assert!(matches!(refusal, StoreError::ProofRangeMismatch), "refused before its values");

        let mut trailing = proof.clone();
        changes_of(&mut trailing)[1].push(0);
        assert!(matches!(refused(&trailing), StoreError::Decode(_)));

        let mut old = proof;
        old.version = 2;
        assert!(matches!(refused(&old), StoreError::UnsupportedProofVersion { version: 2 }));
    }
}
