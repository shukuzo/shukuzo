use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Element, Entry, MerkleValues, Row, StorageBytes};
use shukuzo_test_support::spec;
use sp_core::H256;
use sp_runtime::Digest;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::InMemoryBackend;
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{StorageProof, TrieConfiguration as _};
use trie_db::node::Value;
use trie_db::{NibbleSlice, NodeCodec as _};

use crate::finality::Finalized;
use crate::{ErrorKind, StoreError, verify};

pub(crate) fn materialize(
    values: &BTreeMap<Vec<u8>, StorageBytes<Vec<u8>>>,
    admit: &mut Charge,
) -> Result<MerkleValues, StoreError> {
    let mut rows = Vec::new();
    crate::finality::admission(admit, values.len() * size_of::<Row>())?;
    rows.try_reserve_exact(values.len()).map_err(|_| StoreError::OutOfMemory)?;
    for (key, StorageBytes { hashed, bytes: value }) in values {
        crate::finality::admission(admit, key.len() + value.len())?;
        rows.push(Row {
            entry: Entry::of(key).into_owned(),
            value: StorageBytes { hashed: *hashed, bytes: value.clone() },
        });
    }
    verify::canonical(rows, admit)
}

fn merkle(value: u8) -> MerkleValues {
    MerkleValues::try_new(vec![Row {
        entry: Entry::of(b"key").into_owned(),
        value: StorageBytes::inline(vec![value]),
    }])
    .unwrap()
}

#[test]
fn proven_merkle_values_requires_every_root() {
    let mut headers = Vec::new();
    let mut parent_hash = H256::zero();
    for number in 1..4 {
        let header = Header {
            number,
            parent_hash,
            state_root: merkle(number as u8).root(),
            extrinsics_root: H256::zero(),
            digest: Digest::default(),
        };
        parent_hash = header.hash();
        headers.push(header);
    }
    let last = &headers[2];
    let mut state =
        crate::finality::tests::authority_set(&[spec::fork(0, (last.hash(), last.number))])
            .unwrap();

    let finalized = state.advance(core::slice::from_ref(last), None).unwrap().unwrap();
    let rows = || {
        headers
            .iter()
            .map(|header| (header.clone(), merkle(header.number as u8)))
            .collect::<Vec<_>>()
    };
    let proven = verify::merkle_values(rows(), &finalized, charge()).unwrap();
    assert_eq!(proven.blocks().len(), 3);
    for (finalized, header) in proven.blocks().iter().zip(&headers) {
        assert_eq!(finalized.header(), header);
    }
    assert_eq!(proven.values().root(), headers[2].state_root);
    let covered = |range: core::ops::RangeInclusive<u32>| {
        proven
            .covering(range)
            .map(|blocks| blocks.iter().map(|block| block.header().number).collect::<Vec<_>>())
    };
    assert_eq!(covered(2..=3).unwrap(), [2, 3]);
    for range in [0..=1, 3..=4] {
        assert!(matches!(covered(range), Err(ref error) if error.kind() == ErrorKind::Unavailable));
    }
    for index in 0..3 {
        let mut altered = rows();
        altered[index].1 = merkle(99);
        assert!(
            matches!(verify::merkle_values(altered, &finalized, charge()).unwrap_err(), StoreError::StateRootMismatch { block, found } if block == headers[index].number && found == merkle(99).root())
        );
    }
    assert!(matches!(
        verify::merkle_values(vec![], &finalized, charge()).unwrap_err(),
        StoreError::ProofRangeMismatch
    ));
    let mut truncated = rows();
    let _ = truncated.pop();
    assert!(matches!(
        verify::merkle_values(truncated, &finalized, charge()).unwrap_err(),
        StoreError::ProofRangeMismatch
    ));
    let mut gap = rows();
    let _ = gap.remove(1);
    assert!(matches!(
        verify::merkle_values(gap, &finalized, charge()),
        Err(ref error) if error.kind() == ErrorKind::Source
    ));
    let mut different = rows();
    different[1].0.extrinsics_root = H256::repeat_byte(9);
    assert!(matches!(
        verify::merkle_values(different, &finalized, charge()),
        Err(ref error) if error.kind() == ErrorKind::Source
    ));
}

fn charge() -> Charge {
    Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap()).charge(0).unwrap()
}

#[test]
fn point_proof_reads_match_sdk_for_native_and_damaged_nodes() {
    let budget = crate::store::tests::budget();
    let child = ChildInfo::new_default(b"child");
    let absent = ChildInfo::new_default(b"absent");
    let keys = BTreeSet::from([b"inline".to_vec(), b"hashed".to_vec(), b"missing".to_vec()]);
    let entries =
        BTreeMap::from([(b"inline".to_vec(), vec![1]), (b"hashed".to_vec(), vec![9; 128])]);
    for empty in [false, true] {
        let backend = InMemoryBackend::<BlakeTwo256>::from((
            vec![
                (
                    None,
                    if empty {
                        Vec::new()
                    } else {
                        entries.clone().into_iter().map(|(key, value)| (key, Some(value))).collect()
                    },
                ),
                (
                    Some(child.clone()),
                    if empty {
                        Vec::new()
                    } else {
                        entries.clone().into_iter().map(|(key, value)| (key, Some(value))).collect()
                    },
                ),
            ],
            StateVersion::V1,
        ));
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: *backend.root(),
            extrinsics_root: H256::zero(),
            digest: Digest::default(),
        };
        let finalized = crate::finality::tests::authority_set(&[spec::fork(0, (header.hash(), 1))])
            .unwrap()
            .advance(core::slice::from_ref(&header), None)
            .unwrap()
            .unwrap();
        for selected in [None, Some(&child), Some(&absent)] {
            let proof = match selected {
                Some(child) => {
                    sp_state_machine::prove_child_read_on_trie_backend(&backend, child, &keys)
                }
                None => sp_state_machine::prove_read_on_trie_backend(&backend, &keys),
            }
            .unwrap();
            let nodes: Vec<_> = proof.iter_nodes().cloned().collect();
            let mut damaged = nodes.clone();
            if let Some(node) = damaged.first_mut() {
                node[0] ^= 0xFF;
            }
            let root_only = StorageProof::new(
                nodes.iter().filter(|node| BlakeTwo256::hash(node) == header.state_root).cloned(),
            );
            for (name, proof) in [
                ("complete", proof),
                ("missing first", StorageProof::new(nodes.into_iter().skip(1))),
                ("damaged", StorageProof::new(damaged)),
                ("root only", root_only),
            ] {
                let sdk = match selected {
                    Some(child) => sp_state_machine::read_child_proof_check::<BlakeTwo256, _>(
                        header.state_root,
                        proof.clone(),
                        child,
                        &keys,
                    ),
                    None => sp_state_machine::read_proof_check::<BlakeTwo256, _>(
                        header.state_root,
                        proof.clone(),
                        &keys,
                    ),
                };
                if !empty && selected.is_none() && name == "root only" {
                    assert_eq!(proof.iter_nodes().count(), 1);
                    assert!(sdk.is_err(), "the root alone omits the referenced value");
                }
                let before = budget.remaining();
                let actual = verify::read::read(&finalized, selected, &proof, &keys, &budget);
                assert_eq!(
                    actual.is_ok(),
                    sdk.is_ok(),
                    "{name}, empty={empty}, child={selected:?}"
                );
                match actual {
                    Ok(actual) => {
                        assert_eq!(
                            actual.values(),
                            &sdk.unwrap().into_iter().collect::<BTreeMap<_, _>>()
                        );
                        assert!(budget.remaining() < before);
                        drop(actual);
                    }
                    Err(error) => {
                        assert!(matches!(error, StoreError::InvalidProof), "{name}: {error:?}");
                    }
                }
                assert_eq!(budget.remaining(), before);
            }
        }
    }
}

#[test]
fn native_merkle_deltas_reposition_unchanged_boundaries() {
    let first = [0x10; 32];
    let second = [0x20; 32];
    let first_key = [first.as_slice(), b"a"].concat();
    let second_key = [second.as_slice(), b"b"].concat();
    let leaf = |key: &[u8], value: &[u8]| {
        let partial = NibbleSlice::new(key);
        sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
            partial.right_iter(),
            partial.len(),
            Value::Inline(value),
        )
    };
    let parent = MerkleValues::try_new(vec![Row {
        entry: Entry::of(&first).into_owned(),
        value: StorageBytes::inline(leaf(&first_key, &[7])),
    }])
    .unwrap();
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
    let before = budget.remaining();
    {
        let mut charge = budget.charge(0).unwrap();
        let next = verify::apply(
            &parent,
            vec![(Entry::of(&second).into_owned(), Some(StorageBytes::inline(leaf(b"b", &[9]))))],
            &mut charge,
        )
        .unwrap();
        let expected = sp_trie::LayoutV1::<BlakeTwo256>::trie_root([
            (first_key.as_slice(), &[7][..]),
            (second_key.as_slice(), &[9][..]),
        ]);
        assert_eq!(next.root(), expected);
        assert_eq!(next.depth(0), 1);
        let back = verify::apply(&next, vec![(Entry::of(&second).into_owned(), None)], &mut charge)
            .unwrap();
        assert_eq!(back.root(), parent.root());
        assert_eq!(back.depth(0), 0);
        assert_eq!(back.elements()[0].value(), parent.elements()[0].value());
    }
    assert_eq!(budget.remaining(), before);
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(1).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let error = verify::apply(
        &parent,
        vec![(Entry::of(&second).into_owned(), Some(StorageBytes::inline(leaf(b"b", &[9]))))],
        &mut charge,
    )
    .unwrap_err();
    assert!(matches!(error.kind(), ErrorKind::Exhausted));
    assert_eq!(budget.remaining(), 1);
}

#[test]
fn native_merkle_deltas_share_large_unchanged_short_values() {
    let bytes = 1 << 20;
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(4 << 20).unwrap());
    let mut retained = budget.charge(2 * bytes + (64 << 10)).unwrap();
    let first = [0x10; 32];
    let second = [0x11; 32];
    let first_key = [first.as_slice(), b"a"].concat();
    let second_key = [second.as_slice(), b"b"].concat();
    let leaf = |key: &[u8], depth: usize, value: &[u8]| {
        let partial = NibbleSlice::new_offset(key, depth);
        sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
            partial.right_iter(),
            partial.len(),
            Value::Inline(value),
        )
    };
    let parent = MerkleValues::try_new(vec![
        Row {
            entry: Entry::of(&first).into_owned(),
            value: StorageBytes::inline(leaf(&first_key, 1, &[7])),
        },
        Row {
            entry: Entry::of(b":code").into_owned(),
            value: StorageBytes::inline(vec![42; bytes]),
        },
    ])
    .unwrap();
    let actual = verify::retained(parent.elements()).unwrap();
    retained.shrink(retained.bytes().checked_sub(actual).unwrap());
    let remaining = budget.remaining();
    {
        let mut charge = budget.charge(0).unwrap();
        let next = verify::apply(
            &parent,
            vec![(
                Entry::of(&second).into_owned(),
                Some(StorageBytes::inline(leaf(b"b", 0, &[9]))),
            )],
            &mut charge,
        )
        .expect("unchanged Short payload must not fund boundary repositioning");
        let old = parent.elements()[parent.position(b":code").unwrap()].value().bytes;
        let expected = sp_trie::LayoutV0::<BlakeTwo256>::trie_root([
            (first_key.as_slice(), &[7][..]),
            (second_key.as_slice(), &[9][..]),
            (b":code".as_slice(), old),
        ]);
        assert_eq!(next.root(), expected);
        assert_eq!(parent.depth(0), 1);
        assert_eq!(next.depth(0), 2);
        assert!(matches!(
            (
                &parent.elements()[parent.position(b":code").unwrap()],
                &next.elements()[next.position(b":code").unwrap()],
            ),
            (Element::Short { value: old, key: _, hashed: _ }, Element::Short { value: new, key: _, hashed: _ })
                if Arc::ptr_eq(old, new)
        ));
    }
    assert_eq!(budget.remaining(), remaining);
    drop(parent);
    drop(retained);
    assert_eq!(budget.remaining(), budget.limit());
}

/// Every block's header and code identity slots are charged before the first block is folded,
/// and the fold holds at most two blocks' values at once: computed roots need no workspace.
#[test]
fn proven_code_identities_are_charged_before_the_fold() {
    let code = |value: u8| {
        let merkle = MerkleValues::try_new(vec![Row {
            entry: Entry::of(sp_storage::well_known_keys::CODE).into_owned(),
            value: StorageBytes::inline(vec![value; 40]),
        }])
        .unwrap();
        let _ = merkle.root();
        merkle
    };
    for count in 1..=3_u32 {
        let mut headers = Vec::new();
        let mut parent_hash = H256::zero();
        for number in 1..=count {
            let header = Header {
                number,
                parent_hash,
                state_root: code(number as u8).root(),
                extrinsics_root: H256::zero(),
                digest: Digest::default(),
            };
            parent_hash = header.hash();
            headers.push(header);
        }
        let last = headers.last().unwrap();
        let finalized =
            crate::finality::tests::authority_set(&[spec::fork(0, (last.hash(), last.number))])
                .unwrap()
                .advance(core::slice::from_ref(last), None)
                .unwrap()
                .unwrap();
        let rows = || {
            headers
                .iter()
                .map(|header| (header.clone(), code(header.number as u8)))
                .collect::<Vec<_>>()
        };
        let slots = count as usize * (size_of::<Finalized>() + size_of::<(u32, Option<H256>)>());
        let retained = verify::retained(code(1).elements()).unwrap();
        let peak = slots + retained * count.min(2) as usize;
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(peak).unwrap());
        let proven = verify::merkle_values(rows(), &finalized, budget.charge(0).unwrap()).unwrap();
        assert_eq!(proven.code.len(), count as usize);
        assert_eq!(proven.code.capacity(), count as usize);
        assert_eq!(proven.blocks.capacity(), count as usize);
        assert_eq!(proven.charge.bytes(), slots);
        assert_eq!(proven.held.bytes(), retained);
        drop(proven);
        let tight = Arc::new(shukuzo_core::memory::Budget::try_new(peak - 1).unwrap());
        assert_eq!(
            verify::merkle_values(rows(), &finalized, tight.charge(0).unwrap()).unwrap_err().kind(),
            ErrorKind::Exhausted
        );
        let calls = Arc::new(AtomicUsize::new(usize::MAX));
        let observed = Arc::clone(&calls);
        let admitted = Arc::new(
            shukuzo_core::memory::Budget::with_reservation(usize::MAX, move |bytes| {
                if bytes < slots {
                    return Ok(());
                }
                observed.store(crate::tests::calls(), Ordering::Relaxed);
                Err(shukuzo_core::memory::MemoryError::Exhausted)
            })
            .unwrap(),
        );
        let (values, first) = verify::linked(rows(), &finalized).unwrap().swap_remove(0);
        let (step, charge) = (admitted.charge(0).unwrap(), admitted.charge(0).unwrap());
        let (result, _) = crate::tests::allocated(|| {
            verify::Proven::try_new(values, first, step, count as usize, charge)
        });
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Exhausted);
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "slots must not allocate before their refused admission"
        );
        assert_eq!(admitted.remaining(), admitted.limit());
        assert_eq!(tight.remaining(), tight.limit());
    }
}

#[derive(Default)]
struct Reservations {
    used: usize,
    refused: bool,
    earlier_value: bool,
}

#[test]
fn point_proof_admission_refusals_preserve_their_cause_and_release_charges() {
    let child = ChildInfo::new_default(b"child");
    let entries =
        BTreeMap::from([(b"a".to_vec(), Some(vec![1; 17])), (b"b".to_vec(), Some(vec![2; 65]))]);
    let keys = entries.keys().cloned().collect::<BTreeSet<_>>();
    let backend = InMemoryBackend::<BlakeTwo256>::from((
        vec![
            (None, entries.clone().into_iter().collect()),
            (Some(child.clone()), entries.clone().into_iter().collect()),
        ],
        StateVersion::V1,
    ));
    let header = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: *backend.root(),
        extrinsics_root: H256::zero(),
        digest: Digest::default(),
    };
    let finalized = crate::finality::tests::authority_set(&[spec::fork(0, (header.hash(), 1))])
        .unwrap()
        .advance(core::slice::from_ref(&header), None)
        .unwrap()
        .unwrap();
    for selected in [None, Some(&child)] {
        let proof = match selected {
            None => sp_state_machine::prove_read_on_trie_backend(&backend, &keys),
            Some(child) => {
                sp_state_machine::prove_child_read_on_trie_backend(&backend, child, &keys)
            }
        }
        .unwrap();
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
        let proven = verify::read::read(&finalized, selected, &proof, &keys, &budget).unwrap();
        assert_eq!(proven.values(), &entries);
        drop(proven);
        assert_eq!(budget.remaining(), budget.limit());
        let root =
            proof.iter_nodes().find(|node| BlakeTwo256::hash(node) == header.state_root).unwrap();
        let index_bytes = 2 * (11 * size_of::<(H256, &[u8])>() + 16 * size_of::<usize>());
        let node_bytes =
            2 * root.len() + size_of::<sp_trie::TrieError<sp_trie::LayoutV1<BlakeTwo256>>>();
        for (name, refused_bytes) in
            [("node index", index_bytes), ("node copy", node_bytes), ("second value", 65)]
        {
            let reservations = Arc::new(parking_lot::Mutex::new(Reservations::default()));
            let observed = Arc::clone(&reservations);
            let admitted = Arc::new(
                shukuzo_core::memory::Budget::with_reservation(1 << 20, move |bytes| {
                    let mut observed = observed.lock();
                    let growth = bytes.checked_sub(observed.used);
                    if growth == Some(refused_bytes) && !observed.refused {
                        observed.refused = true;
                        return Err(shukuzo_core::memory::MemoryError::Exhausted);
                    }
                    observed.earlier_value |= growth == Some(17);
                    observed.used = bytes;
                    Ok(())
                })
                .unwrap(),
            );
            let error =
                verify::read::read(&finalized, selected, &proof, &keys, &admitted).unwrap_err();
            assert!(matches!(error, StoreError::InsufficientMemory), "{name}: {error:?}");
            let observed = reservations.lock();
            assert!(observed.refused, "{name}");
            assert_eq!(observed.used, 0, "{name}");
            if name == "second value" {
                assert!(observed.earlier_value);
            }
            assert_eq!(admitted.remaining(), admitted.limit(), "{name}");
        }
    }
}
