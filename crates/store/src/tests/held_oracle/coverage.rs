//! Extended oracle coverage for multi-level held maps, closed-file layers,
//! `storage_changes`, `transition_keys`, paused iterators across drain/close/unpin,
//! cursor-position reads, `closest_merkle_value`, delta root computation, and
//! concurrent readers on a shared `BlockTrie`.

use core::ops::Bound;
use std::collections::BTreeSet;
use std::sync::Arc;

use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_test_utils::random::SplitMix64;
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs, StorageIterator as _};
use sp_storage::{ChildInfo, StateVersion};

use crate::store::backend::tests::Signed;
use crate::tests::held_oracle::model::{BlockEntries, BlockOp};
use crate::{BlockTrie, Store};

type StorageBatch = Vec<(Option<ChildInfo>, Vec<(Vec<u8>, Option<Vec<u8>>)>)>;
type KeyValuePairs = Vec<(Vec<u8>, Vec<u8>)>;
type ChildKeyValueList = Vec<(Vec<u8>, KeyValuePairs)>;

struct BlockNode {
    parent: Option<usize>,
    header: Header,
    hash: H256,
    model: BlockEntries,
    sdk: Option<InMemoryBackend<BlakeTwo256>>,
}

struct ChainFixture {
    directory: shukuzo_test_utils::directory::Scratch,
    signed: Signed,
    store: Option<Arc<Store>>,
    nodes: Vec<BlockNode>,
    finalized: usize,
    with_sdk: bool,
}

impl ChainFixture {
    fn open(
        blocks_per_file: u32,
        initial_main: KeyValuePairs,
        initial_children: ChildKeyValueList,
        with_sdk: bool,
    ) -> Self {
        let mut writes: StorageBatch = Vec::new();
        if !initial_main.is_empty() {
            writes.push((
                None,
                initial_main
                    .iter()
                    .map(|(key, value)| (key.clone(), Some(value.clone())))
                    .collect(),
            ));
        }
        for (child, entries) in &initial_children {
            writes.push((
                Some(ChildInfo::new_default(child)),
                entries.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect(),
            ));
        }
        let mut signed = Signed::bootstrapped(writes);
        signed.blocks_per_file = blocks_per_file;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);

        let header = signed.headers[0].clone();
        let hash = header.hash();
        let code = signed.storage().top[sp_storage::well_known_keys::CODE].clone();
        let mut genesis_main = initial_main;
        genesis_main.push((sp_storage::well_known_keys::CODE.to_vec(), code));
        let model = BlockEntries::from_initial(&genesis_main, &initial_children, StateVersion::V1);
        assert_eq!(model.root(StateVersion::V1), header.state_root);

        let sdk = if with_sdk {
            let mut backend = sp_state_machine::new_in_mem::<BlakeTwo256>();
            let mut batch: StorageBatch = vec![(
                None,
                genesis_main
                    .iter()
                    .map(|(key, value)| (key.clone(), Some(value.clone())))
                    .collect(),
            )];
            for (child, entries) in &initial_children {
                batch.push((
                    Some(ChildInfo::new_default(child)),
                    entries.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect(),
                ));
            }
            backend.insert(batch, StateVersion::V1);
            Some(backend)
        } else {
            None
        };

        Self {
            directory,
            signed,
            store: Some(store),
            nodes: vec![BlockNode { parent: None, header, hash, model, sdk }],
            finalized: 0,
            with_sdk,
        }
    }

    fn store(&self) -> &Arc<Store> {
        self.store.as_ref().expect("store is open")
    }

    fn import(
        &mut self,
        parent: usize,
        ops: &[BlockOp],
        version: StateVersion,
        is_best: bool,
    ) -> usize {
        let id = self.nodes.len();
        let parent_hash = self.nodes[parent].hash;
        let parent_number = self.nodes[parent].header.number;
        let (next_model, model_removals) = self.nodes[parent].model.apply_block(ops, version);

        let parent_state = self.store().state_at(parent_hash, TrieCacheContext::Untrusted).unwrap();
        let (store_changes, store_removals) =
            crate::tests::held_oracle::model::execute_on_backend(&parent_state, ops, version);
        drop(parent_state);
        assert_eq!(store_removals, model_removals);

        let next_sdk = if self.with_sdk {
            let parent_sdk = self.nodes[parent].sdk.as_ref().unwrap();
            let (sdk_changes, sdk_removals) =
                crate::tests::held_oracle::model::execute_on_backend(parent_sdk, ops, version);
            assert_eq!(sdk_removals, model_removals);
            assert_eq!(store_changes.main_storage_changes, sdk_changes.main_storage_changes);
            assert_eq!(store_changes.child_storage_changes, sdk_changes.child_storage_changes);
            let mut updated = parent_sdk.clone();
            let mut batch: StorageBatch = vec![(None, sdk_changes.main_storage_changes)];
            for (child_key, child_writes) in sdk_changes.child_storage_changes {
                batch.push((Some(ChildInfo::new_default(&child_key)), child_writes));
            }
            updated.insert(batch, version);
            assert_eq!(*updated.root(), next_model.root(version));
            Some(updated)
        } else {
            None
        };

        let expected_root = next_model.root(version);
        assert_eq!(store_changes.transaction_storage_root, expected_root);

        let mut header =
            shukuzo_test_support::history::header(parent_number + 1, parent_hash, expected_root);
        header.digest.push(sp_runtime::DigestItem::Other(id.to_le_bytes().to_vec()));
        let hash = header.hash();
        let leaf = if is_best { NewBlockState::Best } else { NewBlockState::Normal };

        let mut operation = self.store().begin_operation().unwrap();
        self.store().begin_state_operation(&mut operation, parent_hash).unwrap();
        crate::store::backend::tests::update_storage(
            &mut operation,
            store_changes.main_storage_changes,
            store_changes.child_storage_changes,
            version,
        )
        .unwrap();
        operation.set_block_data(header.clone(), Some(Vec::new()), None, None, leaf).unwrap();
        self.store().commit_operation(operation).unwrap();

        self.nodes.push(BlockNode {
            parent: Some(parent),
            header,
            hash,
            model: next_model,
            sdk: next_sdk,
        });
        id
    }

    fn drain_all(&self) {
        loop {
            let status = crate::metrics::Status::capture(self.store());
            if status.info.finalized_number <= status.drained {
                break;
            }
            crate::store::tests::drain(self.store());
        }
    }

    fn close_all(&self) {
        while self.store().close().unwrap().is_some() {}
    }

    fn finalize(&mut self, target: usize) {
        let mut route = Vec::new();
        let mut cursor = target;
        while cursor != self.finalized {
            route.push(cursor);
            cursor = self.nodes[cursor].parent.expect("target descends from finalized");
        }
        route.reverse();
        if route.is_empty() {
            return;
        }
        loop {
            let status = crate::metrics::Status::capture(self.store());
            let undrained = status.info.finalized_number.saturating_sub(status.drained);
            if undrained <= crate::limits::SEGMENT_BLOCKS {
                break;
            }
            crate::store::tests::drain(self.store());
        }
        if self.store().unclosed().unwrap().is_some()
            && route
                .iter()
                .any(|&node| self.store().chain().is_file_range_end(self.nodes[node].header.number))
        {
            self.close_all();
        }
        let headers: Vec<&Header> = route.iter().map(|&node| &self.nodes[node].header).collect();
        let last_header = *headers.last().unwrap();
        let justification = self.signed.justify(last_header);
        let current_best = self.store().info().best_hash;
        let best_survives = self
            .nodes
            .iter()
            .enumerate()
            .find(|(_, entry)| entry.hash == current_best)
            .is_some_and(|(best_id, _)| self.is_ancestor(target, best_id));

        let mut operation = self.store().begin_operation().unwrap();
        let (last, prefix) = headers.split_last().unwrap();
        for header in prefix {
            operation.mark_finalized(header.hash(), None).unwrap();
        }
        operation
            .mark_finalized(
                last.hash(),
                Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, justification)),
            )
            .unwrap();
        if !best_survives {
            operation.mark_head(last.hash()).unwrap();
        }
        self.store().commit_operation(operation).unwrap();
        self.finalized = target;
    }

    fn reopen(&mut self) {
        drop(self.store.take());
        let path = self.directory.path().to_path_buf();
        let reopened = self
            .signed
            .reopen_pruned(&path, crate::pruning::Pruning { states: None, blocks: None });
        self.store = Some(reopened);
    }

    fn state(&self, id: usize) -> BlockTrie {
        self.store().state_at(self.nodes[id].hash, TrieCacheContext::Untrusted).unwrap()
    }

    fn is_ancestor(&self, ancestor: usize, mut descendant: usize) -> bool {
        loop {
            if descendant == ancestor {
                return true;
            }
            match self.nodes[descendant].parent {
                Some(parent) => descendant = parent,
                None => return false,
            }
        }
    }

    fn lineage(&self, tip: usize) -> Vec<usize> {
        let mut chain = Vec::new();
        let mut cursor = Some(tip);
        while let Some(node) = cursor {
            chain.push(node);
            cursor = self.nodes[node].parent;
        }
        chain.reverse();
        chain
    }
}

fn make_sized_value(rng: &mut SplitMix64, tag: u8, kind: usize) -> Vec<u8> {
    let len = match kind % 4 {
        0 => 0,
        1 => 1 + rng.range(32),
        2 => 33 + rng.range(96),
        _ => 1100,
    };
    let salt = (rng.draw() & 0xFF) as u8;
    (0..len).map(|index| tag.wrapping_add(salt).wrapping_add((index & 0xFF) as u8)).collect()
}

fn main_key(prefix_id: u8, slot: u8) -> Vec<u8> {
    let mut key = vec![0x20 + prefix_id; 32];
    key.push(slot);
    key.push(prefix_id ^ slot);
    key
}

fn child_key(group: u8, slot: u8) -> Vec<u8> {
    vec![0x10 + group, slot, group.wrapping_add(slot)]
}

fn assert_state_matches_model_full(
    state: &BlockTrie,
    model: &BlockEntries,
    children: &[&[u8]],
    extra_probes: &[Vec<u8>],
) {
    let mut tries: Vec<Option<ChildInfo>> = vec![None];
    for &name in children {
        tries.push(Some(ChildInfo::new_default(name)));
    }

    for child_info in &tries {
        let child_bytes = child_info.as_ref().map(ChildInfo::storage_key);
        let expected_pairs = model.all_pairs(child_bytes);
        let expected_keys = model.all_keys(child_bytes);

        let mut args = IterArgs::default();
        args.child_info = child_info.clone();
        let actual_pairs: KeyValuePairs =
            state.pairs(args).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(actual_pairs, expected_pairs, "pairs mismatch for trie {child_bytes:?}");

        let mut key_args = IterArgs::default();
        key_args.child_info = child_info.clone();
        let actual_keys: Vec<Vec<u8>> =
            state.keys(key_args).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(actual_keys, expected_keys, "keys mismatch for trie {child_bytes:?}");

        // Sequential next_key + immediate value/exists/hash check on EVERY returned key.
        let mut cursor = Vec::new();
        let mut walked = Vec::new();
        loop {
            let next = match child_info {
                None => state.next_storage_key(&cursor).unwrap(),
                Some(child) => state.next_child_storage_key(child, &cursor).unwrap(),
            };
            let expected_next = model.next_key(child_bytes, &cursor).map(Vec::from);
            assert_eq!(next, expected_next, "next_key({cursor:?}) mismatch");
            let Some(found) = next else { break };
            let actual_value = match child_info {
                None => state.storage(&found).unwrap(),
                Some(child) => state.child_storage(child, &found).unwrap(),
            };
            assert_eq!(actual_value.as_deref(), model.value(child_bytes, &found));
            let exists = match child_info {
                None => state.exists_storage(&found).unwrap(),
                Some(child) => state.exists_child_storage(child, &found).unwrap(),
            };
            assert!(exists);
            let hash = match child_info {
                None => state.storage_hash(&found).unwrap(),
                Some(child) => state.child_storage_hash(child, &found).unwrap(),
            };
            assert_eq!(hash, model.hash(child_bytes, &found));
            walked.push(found.clone());
            cursor = found;
        }
        let expected_after_empty: Vec<Vec<u8>> =
            expected_keys.iter().filter(|key| !key.is_empty()).cloned().collect();
        assert_eq!(walked, expected_after_empty);

        if child_info.is_none() {
            for probe in extra_probes {
                assert_eq!(state.storage(probe).unwrap().as_deref(), model.value(None, probe));
                assert_eq!(state.exists_storage(probe).unwrap(), model.exists(None, probe));
                assert_eq!(
                    state.next_storage_key(probe).unwrap().as_deref(),
                    model.next_key(None, probe)
                );
            }
        }
    }
}

/// Exercises over 1,024 distinct held main keys (3-level B-tree under width 32) and
/// over 64 distinct held child keys (2-level child B-tree) across forks, overwrites,
/// deletions, prefix removals, partial subtree sweeps at drain, and reopen.
pub(crate) fn deep_btree_levels_and_subtree_sweeps_match_model() {
    let mut rng = SplitMix64(0xB7EE_0003);
    let mut initial_main = Vec::new();
    for prefix_id in 0_u8..4 {
        for slot in 0_u8..8 {
            initial_main.push((
                main_key(prefix_id, slot),
                make_sized_value(&mut rng, prefix_id, usize::from(slot)),
            ));
        }
    }
    let mut fixture = ChainFixture::open(64, initial_main, Vec::new(), false);

    // Phase 1: blocks 1..=24 insert 768 main keys (prefixes 0..=23, 32 keys each) + 40 alpha child keys.
    let mut tip = 0_usize;
    for step in 0_u8..24 {
        let mut ops = Vec::new();
        for slot in 0_u8..32 {
            ops.push(BlockOp::SetMain {
                key: main_key(step, slot),
                value: make_sized_value(&mut rng, step, usize::from(slot)),
            });
        }
        if step < 20 {
            for index in 0_u8..2 {
                ops.push(BlockOp::SetChild {
                    child: b"alpha".to_vec(),
                    key: child_key(step, index),
                    value: make_sized_value(
                        &mut rng,
                        step.wrapping_add(index),
                        usize::from(index) + 1,
                    ),
                });
            }
        }
        tip = fixture.import(tip, &ops, StateVersion::V1, true);
    }
    let block_24 = tip;

    // Phase 2: blocks 25..=36 insert 384 more main keys (prefixes 24..=35 -> 1,152 total held keys,
    // forcing a 3-level B-tree) + 40 more alpha child keys (80 total -> 2-level child B-tree)
    // + 40 beta child keys + overwrites/deletes into early prefixes.
    for step in 24_u8..36 {
        let mut ops = Vec::new();
        for slot in 0_u8..32 {
            ops.push(BlockOp::SetMain {
                key: main_key(step, slot),
                value: make_sized_value(&mut rng, step, usize::from(slot) + 2),
            });
        }
        ops.push(BlockOp::DeleteMain { key: main_key(step - 24, 0) });
        ops.push(BlockOp::DeleteMain { key: main_key(step - 24, 15) });
        ops.push(BlockOp::SetMain {
            key: main_key(step - 24, 31),
            value: make_sized_value(&mut rng, step, 3),
        });
        for index in 0_u8..4 {
            ops.push(BlockOp::SetChild {
                child: b"alpha".to_vec(),
                key: child_key(20 + (step - 24), index),
                value: make_sized_value(&mut rng, step, usize::from(index)),
            });
            ops.push(BlockOp::SetChild {
                child: b"beta".to_vec(),
                key: child_key(step - 24, index),
                value: make_sized_value(&mut rng, step, usize::from(index) + 1),
            });
        }
        tip = fixture.import(tip, &ops, StateVersion::V1, true);
    }

    // Competing fork from block 24 clearing an entire prefix and rewriting deep keys.
    let mut fork_tip = block_24;
    for step in 0_u8..4 {
        let ops = vec![
            BlockOp::ClearMainPrefix { prefix: vec![0x20 + step; 32], limit: None },
            BlockOp::ClearChildPrefix {
                child: b"alpha".to_vec(),
                prefix: vec![0x10 + step],
                limit: Some(2),
            },
            BlockOp::SetMain {
                key: main_key(40 + step, 0),
                value: make_sized_value(&mut rng, 90 + step, 2),
            },
        ];
        fork_tip = fixture.import(fork_tip, &ops, StateVersion::V1, false);
    }

    let probes = vec![
        Vec::new(),
        vec![0x1F],
        main_key(0, 0),
        main_key(12, 15),
        main_key(23, 31),
        main_key(35, 31),
        vec![0xFF; 34],
    ];
    let children = [b"alpha".as_slice(), b"beta".as_slice()];

    // Check 3-level main & 2-level child B-trees on both tips before finality.
    assert_state_matches_model_full(
        &fixture.state(tip),
        &fixture.nodes[tip].model,
        &children,
        &probes,
    );
    assert_state_matches_model_full(
        &fixture.state(fork_tip),
        &fixture.nodes[fork_tip].model,
        &children,
        &probes,
    );

    // Pin fork_tip, finalize block 24 (keeping blocks 25..=36 unfinalized), then drain block 24.
    // This sweeps away all writes <= 24 (entire inner subtrees for prefixes 0..=23) while keeping
    // writes 25..=36 in the persistent map!
    fixture.store().pin_block(fixture.nodes[fork_tip].hash).unwrap();
    fixture.finalize(block_24);
    assert_state_matches_model_full(
        &fixture.state(tip),
        &fixture.nodes[tip].model,
        &children,
        &probes,
    );
    fixture.drain_all();
    assert_state_matches_model_full(
        &fixture.state(tip),
        &fixture.nodes[tip].model,
        &children,
        &probes,
    );
    assert_state_matches_model_full(
        &fixture.state(fork_tip),
        &fixture.nodes[fork_tip].model,
        &children,
        &probes,
    );

    // Finalize tip, drain, unpin displaced fork, and reopen.
    fixture.finalize(tip);
    fixture.drain_all();
    fixture.store().unpin_block(fixture.nodes[fork_tip].hash);
    assert_state_matches_model_full(
        &fixture.state(tip),
        &fixture.nodes[tip].model,
        &children,
        &probes,
    );
    fixture.reopen();
    assert_state_matches_model_full(
        &fixture.state(tip),
        &fixture.nodes[tip].model,
        &children,
        &probes,
    );
}

fn assert_storage_changes_match(
    fixture: &ChainFixture,
    tip: usize,
    child: Option<&ChildInfo>,
    keys: &[Vec<u8>],
    from_block: u32,
) {
    let lineage = fixture.lineage(tip);
    let tip_state = fixture.state(tip);
    let tip_number = fixture.nodes[tip].header.number;
    let child_bytes = child.map(ChildInfo::storage_key);

    for key in keys {
        let initial_idx = lineage
            .iter()
            .copied()
            .find(|&node| fixture.nodes[node].header.number + 1 == from_block)
            .expect("from_block - 1 is on lineage");
        let initial = fixture.nodes[initial_idx].model.value(child_bytes, key).map(Vec::from);

        let mut expected = Vec::new();
        let mut previous = initial.clone();
        for &node in &lineage {
            let number = fixture.nodes[node].header.number;
            if number < from_block || number > tip_number {
                continue;
            }
            let current = fixture.nodes[node].model.value(child_bytes, key).map(Vec::from);
            if current != previous {
                expected.push((number, current.clone()));
                previous = current;
            }
        }

        let Some(versions) =
            tip_state.storage_changes(child, key, from_block..=tip_number).unwrap()
        else {
            panic!("expected complete storage_changes for tip {tip}, key {key:?}");
        };
        let mut actual = Vec::new();
        let mut prev_actual = initial;
        for entry in versions {
            let (number, current) = entry.unwrap();
            let node = lineage
                .iter()
                .copied()
                .find(|&node| fixture.nodes[node].header.number == number)
                .expect("yielded block number is on lineage");
            let model_at = fixture.nodes[node].model.value(child_bytes, key).map(Vec::from);
            assert_eq!(current, model_at, "storage_changes value mismatch at block {number}");
            if current != prev_actual {
                actual.push((number, current.clone()));
                prev_actual = current;
            }
        }
        assert_eq!(actual, expected, "storage_changes transition list mismatch for key {key:?}");
    }
}

fn assert_transition_keys_match(
    fixture: &ChainFixture,
    current_id: usize,
    previous_id: usize,
    ancestor_id: usize,
    children: &[Option<ChildInfo>],
    prefixes: &[&[u8]],
) {
    let current_state = fixture.state(current_id);
    let previous_state = fixture.state(previous_id);
    let ancestor_number = fixture.nodes[ancestor_id].header.number;
    let Some(candidates) = current_state.transition_keys(&previous_state, ancestor_number).unwrap()
    else {
        panic!(
            "expected complete transition_keys ({current_id} vs {previous_id}, anc {ancestor_id})"
        );
    };

    for child_info in children {
        let child_bytes = child_info.as_ref().map(ChildInfo::storage_key);
        for &prefix in prefixes {
            let mut after: Option<Vec<u8>> = None;
            let mut actual_diff = Vec::new();
            let (keys, more) = candidates
                .page(
                    child_info.as_ref(),
                    prefix,
                    None,
                    usize::MAX,
                    &mut shukuzo_core::memory::Charge::default(),
                )
                .unwrap();
            assert!(!more);
            for key in keys {
                assert!(after.as_ref().is_none_or(|prev| prev < &key));
                assert!(key.starts_with(prefix));
                let cur_val = match child_info {
                    None => current_state.storage(&key).unwrap(),
                    Some(child) => current_state.child_storage(child, &key).unwrap(),
                };
                let prev_val = match child_info {
                    None => previous_state.storage(&key).unwrap(),
                    Some(child) => previous_state.child_storage(child, &key).unwrap(),
                };
                if cur_val != prev_val {
                    actual_diff.push((key.clone(), cur_val));
                }
                after = Some(key);
            }

            let cur_map = fixture.nodes[current_id].model.trie(child_bytes);
            let prev_map = fixture.nodes[previous_id].model.trie(child_bytes);
            let mut all_keys = BTreeSet::new();
            if let Some(map) = cur_map {
                for key in map.keys() {
                    if key.starts_with(prefix) {
                        let _ = all_keys.insert(key.clone());
                    }
                }
            }
            if let Some(map) = prev_map {
                for key in map.keys() {
                    if key.starts_with(prefix) {
                        let _ = all_keys.insert(key.clone());
                    }
                }
            }
            let expected_diff: Vec<(Vec<u8>, Option<Vec<u8>>)> = all_keys
                .into_iter()
                .filter_map(|key| {
                    let cur_val = cur_map.and_then(|map| map.get(&key)).cloned();
                    let prev_val = prev_map.and_then(|map| map.get(&key)).cloned();
                    if cur_val != prev_val { Some((key, cur_val)) } else { None }
                })
                .collect();
            assert_eq!(
                actual_diff, expected_diff,
                "transition_keys mismatch ({current_id} vs {previous_id}, child={child_bytes:?}, prefix={prefix:?})"
            );
        }
    }
}

/// Exercises closed files (`blocks_per_file = 32`) underneath drained,
/// finalized-undrained, unfinalized, and pinned-displaced held layers,
/// and verifies `storage_changes` and `transition_keys` across all layers
/// and forks.
pub(crate) fn closed_files_storage_changes_and_transition_keys_match_model() {
    let mut rng = SplitMix64(0xC105_ED16);
    let tracked_main: Vec<Vec<u8>> = vec![
        vec![0x05, 0x01],
        vec![0x05, 0x02],
        vec![0x30; 32],
        main_key(0, 1),
        main_key(0, 2),
        main_key(0, 3),
        main_key(1, 1),
        main_key(1, 2),
        main_key(2, 1),
    ];
    let tracked_child: Vec<Vec<u8>> = (0_u8..5).map(|slot| child_key(0, slot)).collect();

    let initial_main: KeyValuePairs = tracked_main
        .iter()
        .enumerate()
        .map(|(index, key)| (key.clone(), make_sized_value(&mut rng, 1, index)))
        .collect();
    let initial_children: ChildKeyValueList = vec![(
        b"alpha".to_vec(),
        tracked_child
            .iter()
            .enumerate()
            .map(|(index, key)| (key.clone(), make_sized_value(&mut rng, 2, index + 1)))
            .collect(),
    )];

    let mut fixture = ChainFixture::open(32, initial_main, initial_children, true);

    // Import 40 blocks crossing file range 0..=31 plus 32..=40.
    let mut tip = 0_usize;
    let mut block_10 = 0_usize;
    let mut block_24 = 0_usize;
    let mut block_34 = 0_usize;
    for step in 1_u32..=40 {
        let mut ops = Vec::new();
        let index = usize::try_from(step).unwrap() % tracked_main.len();
        if step.is_multiple_of(5) {
            ops.push(BlockOp::DeleteMain { key: tracked_main[index].clone() });
        } else {
            ops.push(BlockOp::SetMain {
                key: tracked_main[index].clone(),
                value: make_sized_value(
                    &mut rng,
                    (step & 0xFF) as u8,
                    usize::try_from(step).unwrap(),
                ),
            });
        }
        let hot = tracked_main[3].clone();
        if step.is_multiple_of(4) {
            ops.push(BlockOp::DeleteMain { key: hot });
        } else {
            ops.push(BlockOp::SetMain {
                key: hot,
                value: make_sized_value(&mut rng, (step & 0xFF) as u8, 3),
            });
        }
        let cidx = usize::try_from(step).unwrap() % tracked_child.len();
        if step.is_multiple_of(6) {
            ops.push(BlockOp::DeleteChild {
                child: b"alpha".to_vec(),
                key: tracked_child[cidx].clone(),
            });
        } else {
            ops.push(BlockOp::SetChild {
                child: b"alpha".to_vec(),
                key: tracked_child[cidx].clone(),
                value: make_sized_value(&mut rng, (step & 0xFF) as u8, cidx + 1),
            });
        }
        tip = fixture.import(tip, &ops, StateVersion::V1, true);
        if step == 10 {
            block_10 = tip;
        } else if step == 24 {
            block_24 = tip;
        } else if step == 34 {
            block_34 = tip;
        }
        if step == 32 {
            fixture.finalize(tip);
            fixture.drain_all();
            fixture.close_all();
        }
    }

    // Finalize 40 (leaves 33..=40 finalized-undrained on top of closed file 0..=31).
    let block_36 = tip;
    fixture.finalize(block_36);

    // Build two competing unfinalized forks above block 36:
    // main_tip (blocks 37..=42) and fork_tip (blocks 37'..=40', pinned).
    let mut main_tip = block_36;
    for step in 37_u32..=42 {
        let ops = vec![
            BlockOp::SetMain {
                key: tracked_main[usize::try_from(step).unwrap() % tracked_main.len()].clone(),
                value: make_sized_value(
                    &mut rng,
                    (step & 0xFF) as u8,
                    usize::try_from(step).unwrap(),
                ),
            },
            BlockOp::DeleteMain { key: tracked_main[4].clone() },
            BlockOp::SetChild {
                child: b"alpha".to_vec(),
                key: tracked_child[usize::try_from(step).unwrap() % tracked_child.len()].clone(),
                value: make_sized_value(&mut rng, 0xAA, 2),
            },
        ];
        main_tip = fixture.import(main_tip, &ops, StateVersion::V1, true);
    }

    let mut fork_tip = block_36;
    for step in 0_u8..4 {
        let ops = vec![
            BlockOp::SetMain {
                key: tracked_main[usize::from(step)].clone(),
                value: make_sized_value(&mut rng, 0xEE + step, 3),
            },
            BlockOp::DeleteChild {
                child: b"alpha".to_vec(),
                key: tracked_child[usize::from(step)].clone(),
            },
        ];
        fork_tip = fixture.import(fork_tip, &ops, StateVersion::V1, false);
    }
    fixture.store().pin_block(fixture.nodes[fork_tip].hash).unwrap();

    // Verify reads on closed, finalized-undrained, unfinalized, and fork blocks.
    let children = [b"alpha".as_slice()];
    for node in [block_10, block_24, block_34, block_36, main_tip, fork_tip] {
        assert_state_matches_model_full(
            &fixture.state(node),
            &fixture.nodes[node].model,
            &children,
            &tracked_main,
        );
    }

    // Verify `storage_changes` spanning closed files -> drained -> undrained -> unfinalized/fork!
    let first_change_block = fixture.nodes[0].header.number + 1;
    let alpha = ChildInfo::new_default(b"alpha");
    for tip_id in [block_24, block_36, main_tip, fork_tip] {
        assert_storage_changes_match(&fixture, tip_id, None, &tracked_main, first_change_block);
        assert_storage_changes_match(
            &fixture,
            tip_id,
            Some(&alpha),
            &tracked_child,
            first_change_block,
        );
    }

    // Verify `transition_keys` across closed->unfinalized, undrained->unfinalized, and competing forks!
    let diff_children = [None, Some(alpha.clone())];
    let diff_prefixes: [&[u8]; 3] = [b"", &[0x20; 32], &[0x99]];
    assert_transition_keys_match(
        &fixture,
        main_tip,
        block_10,
        block_10,
        &diff_children,
        &diff_prefixes,
    );
    assert_transition_keys_match(
        &fixture,
        main_tip,
        block_34,
        block_34,
        &diff_children,
        &diff_prefixes,
    );
    assert_transition_keys_match(
        &fixture,
        main_tip,
        fork_tip,
        block_36,
        &diff_children,
        &diff_prefixes,
    );

    // Finalize main_tip (displacing pinned fork_tip), drain, and re-verify storage_changes & transition_keys!
    fixture.finalize(main_tip);
    fixture.drain_all();
    assert_storage_changes_match(&fixture, main_tip, None, &tracked_main, first_change_block);
    assert_storage_changes_match(&fixture, fork_tip, None, &tracked_main, first_change_block);
    assert_transition_keys_match(
        &fixture,
        main_tip,
        fork_tip,
        block_36,
        &diff_children,
        &diff_prefixes,
    );
    fixture.store().unpin_block(fixture.nodes[fork_tip].hash);
}

/// Keeps `raw_iter` (pairs and keys) and `RowSource::rows` paused mid-iteration
/// across finality, conflicting writes, drain, file close, and unpin, then
/// resumes them to completion and checks exact equality with the captured model.
pub(crate) fn paused_iterators_and_row_sources_survive_finality_drain_close_and_unpin() {
    let mut rng = SplitMix64(0x9A05_ED01);
    let mut initial_main = Vec::new();
    for slot in 0_u8..12 {
        initial_main.push((main_key(0, slot), make_sized_value(&mut rng, 1, usize::from(slot))));
        initial_main.push((main_key(1, slot), make_sized_value(&mut rng, 2, usize::from(slot))));
    }
    let initial_children = vec![(
        b"alpha".to_vec(),
        (0_u8..10)
            .map(|slot| (child_key(0, slot), make_sized_value(&mut rng, 3, usize::from(slot))))
            .collect(),
    )];
    let mut fixture = ChainFixture::open(32, initial_main, initial_children, true);

    let mut tip = 0_usize;
    for step in 1_u8..=26 {
        let ops = vec![
            BlockOp::SetMain {
                key: main_key(0, step % 12),
                value: make_sized_value(&mut rng, step, 2),
            },
            BlockOp::SetMain {
                key: main_key(1, step % 12),
                value: make_sized_value(&mut rng, step, 3),
            },
            BlockOp::SetChild {
                child: b"alpha".to_vec(),
                key: child_key(0, step % 10),
                value: make_sized_value(&mut rng, step, 1),
            },
        ];
        tip = fixture.import(tip, &ops, StateVersion::V1, true);
    }
    let finalized_undrained = tip;
    fixture.finalize(finalized_undrained);

    // Surviving branch (blocks 27..=30) and pinned competing fork (blocks 27'..=29').
    let mut main_tip = finalized_undrained;
    for step in 27_u8..=30 {
        let ops = vec![
            BlockOp::SetMain {
                key: main_key(0, step % 12),
                value: make_sized_value(&mut rng, step, 3),
            },
            BlockOp::DeleteMain { key: main_key(1, step % 6) },
            BlockOp::SetChild {
                child: b"alpha".to_vec(),
                key: child_key(0, step % 10),
                value: make_sized_value(&mut rng, step, 2),
            },
        ];
        main_tip = fixture.import(main_tip, &ops, StateVersion::V1, true);
    }
    let mut fork_tip = finalized_undrained;
    for step in 0_u8..3 {
        let ops = vec![
            BlockOp::SetMain { key: main_key(0, step), value: make_sized_value(&mut rng, 0xCC, 2) },
            BlockOp::DeleteChild { child: b"alpha".to_vec(), key: child_key(0, step) },
        ];
        fork_tip = fixture.import(fork_tip, &ops, StateVersion::V1, false);
    }
    fixture.store().pin_block(fixture.nodes[fork_tip].hash).unwrap();

    // Open and half-consume iterators on finalized_undrained, main_tip, and fork_tip.
    let targets = [finalized_undrained, main_tip, fork_tip];
    let alpha = ChildInfo::new_default(b"alpha");
    let mut paused_raw = Vec::new();
    let mut paused_rows = Vec::new();

    for &node in &targets {
        let state = fixture.state(node);
        let mut pair_iter = state.raw_iter(IterArgs::default()).unwrap();
        let mut head_pairs = Vec::new();
        for _ in 0..8 {
            if let Some(pair) = pair_iter.next_pair(&state) {
                head_pairs.push(pair.unwrap());
            }
        }
        let mut child_args = IterArgs::default();
        child_args.child_info = Some(alpha.clone());
        let mut child_key_iter = state.raw_iter(child_args).unwrap();
        let mut head_child_keys = Vec::new();
        for _ in 0..4 {
            if let Some(key) = child_key_iter.next_key(&state) {
                head_child_keys.push(key.unwrap());
            }
        }
        paused_raw.push((node, state, pair_iter, head_pairs, child_key_iter, head_child_keys));

        let row_source = fixture.state(node).into_row_source();
        let bounds = (Bound::Included(main_key(0, 1)), Bound::Included(main_key(1, 8)));
        let mut rows = row_source
            .rows(
                None,
                &(bounds.0.as_ref().map(Vec::as_slice), bounds.1.as_ref().map(Vec::as_slice)),
            )
            .unwrap();
        let mut head_rows = Vec::new();
        for _ in 0..6 {
            if let Some(row) = rows.next() {
                let (key, StorageBytes { hashed: _, bytes }) = row.unwrap();
                head_rows.push((key, bytes));
            }
        }
        paused_rows.push((node, row_source, bounds, rows, head_rows));
    }

    // Now advance finality past blocks_per_file=32, overwrite everything, drain, close, and unpin!
    let mut newer = main_tip;
    for step in 31_u8..=35 {
        let ops = vec![
            BlockOp::ClearMainPrefix { prefix: vec![0x20; 32], limit: Some(4) },
            BlockOp::SetMain { key: main_key(1, step % 12), value: vec![0x99; 48] },
            BlockOp::KillChild { child: b"alpha".to_vec(), limit: Some(3) },
        ];
        newer = fixture.import(newer, &ops, StateVersion::V1, true);
    }
    fixture.finalize(newer);
    fixture.drain_all();
    fixture.close_all();
    fixture.store().unpin_block(fixture.nodes[fork_tip].hash);

    // Resume every paused iterator to completion and compare against the captured model!
    for (node, state, mut pair_iter, mut pairs, mut child_key_iter, mut child_keys) in paused_raw {
        while let Some(pair) = pair_iter.next_pair(&state) {
            pairs.push(pair.unwrap());
        }
        assert!(pair_iter.was_complete());
        assert_eq!(pairs, fixture.nodes[node].model.all_pairs(None));

        while let Some(key) = child_key_iter.next_key(&state) {
            child_keys.push(key.unwrap());
        }
        assert!(child_key_iter.was_complete());
        assert_eq!(child_keys, fixture.nodes[node].model.all_keys(Some(b"alpha")));
    }

    for (node, _row_source, bounds, mut rows, mut collected) in paused_rows {
        for row in &mut rows {
            let (key, StorageBytes { hashed: _, bytes }) = row.unwrap();
            collected.push((key, bytes));
        }
        let expected = fixture.nodes[node].model.range(
            None,
            bounds.0.as_ref().map(Vec::as_slice),
            bounds.1.as_ref().map(Vec::as_slice),
        );
        assert_eq!(collected, expected);
    }
}

fn assert_cursor_merkle_and_roots(
    state: &BlockTrie,
    model: &BlockEntries,
    sdk: &InMemoryBackend<BlakeTwo256>,
    alpha: &ChildInfo,
    prefix_crossing_start: &[u8],
    other_key: &[u8],
) {
    // 1. Sequential next_storage_key + repeated storage/exists/hash + interleaved unrelated read.
    let mut cursor = Vec::new();
    loop {
        let next = state.next_storage_key(&cursor).unwrap();
        assert_eq!(next, sdk.next_storage_key(&cursor).unwrap());
        let Some(found) = next else { break };
        let expected_val = model.value(None, &found).map(Vec::from);
        assert_eq!(state.storage(&found).unwrap(), expected_val);
        assert_eq!(state.storage(&found).unwrap(), expected_val);
        assert!(state.exists_storage(&found).unwrap());
        assert_eq!(state.storage_hash(&found).unwrap(), model.hash(None, &found));
        assert_eq!(state.storage(other_key).unwrap().as_deref(), model.value(None, other_key));
        cursor = found;
    }

    // 2. Prefix-boundary + held-tombstone crossing (deferred inventory leave-first-prefix path).
    let landed = state.next_storage_key(prefix_crossing_start).unwrap();
    assert_eq!(landed, sdk.next_storage_key(prefix_crossing_start).unwrap());
    if let Some(key) = landed {
        assert_eq!(state.storage(&key).unwrap(), sdk.storage(&key).unwrap());
    }

    // 3. closest_merkle_value & child_closest_merkle_value vs SDK.
    let mut probes: Vec<Vec<u8>> = vec![
        Vec::new(),
        vec![0x00],
        prefix_crossing_start.to_vec(),
        other_key.to_vec(),
        vec![0xFF; 40],
    ];
    for key in model.all_keys(None).into_iter().take(16) {
        probes.push(key);
    }
    for key in &probes {
        assert_eq!(
            state.closest_merkle_value(key).unwrap(),
            sdk.closest_merkle_value(key).unwrap(),
            "closest_merkle_value mismatch for key {key:?}"
        );
    }
    for slot in 0_u8..6 {
        let ckey = child_key(0, slot);
        assert_eq!(
            state.child_closest_merkle_value(alpha, &ckey).unwrap(),
            sdk.child_closest_merkle_value(alpha, &ckey).unwrap(),
            "child_closest_merkle_value mismatch for key {ckey:?}"
        );
    }

    // 4. storage_root, child_storage_root, and full_storage_root with deltas vs SDK (V0 & V1).
    let delta_main: Vec<(Vec<u8>, Option<Vec<u8>>)> = vec![
        (main_key(0, 1), Some(vec![0xAB; 12])),
        (main_key(0, 2), Some(vec![0xCD; 64])),
        (main_key(1, 0), None),
        (vec![0x09, 0x01], Some(Vec::new())),
    ];
    let delta_child: Vec<(Vec<u8>, Option<Vec<u8>>)> =
        vec![(child_key(0, 0), Some(vec![0x55; 40])), (child_key(0, 1), None)];
    for version in [StateVersion::V0, StateVersion::V1] {
        let (store_root, _) = state.storage_root(
            delta_main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            version,
        );
        let (sdk_root, _) = sdk.storage_root(
            delta_main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            version,
        );
        assert_eq!(store_root, sdk_root, "storage_root mismatch for {version:?}");

        let (store_child_root, store_empty, _) = state.child_storage_root(
            alpha,
            delta_child.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            version,
        );
        let (sdk_child_root, sdk_empty, _) = sdk.child_storage_root(
            alpha,
            delta_child.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            version,
        );
        assert_eq!((store_child_root, store_empty), (sdk_child_root, sdk_empty));

        let (store_full, _) = state.full_storage_root(
            delta_main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            core::iter::once((
                alpha,
                delta_child.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            )),
            version,
        );
        let (sdk_full, _) = sdk.full_storage_root(
            delta_main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            core::iter::once((
                alpha,
                delta_child.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            )),
            version,
        );
        assert_eq!(store_full, sdk_full, "full_storage_root mismatch for {version:?}");
    }
}

/// Exercises cursor-position value reads, deferred-inventory prefix crossings
/// over held tombstones, `closest_merkle_value`, delta `storage_root` /
/// `child_storage_root` / `full_storage_root`, and concurrent readers sharing
/// one `BlockTrie`.
pub(crate) fn cursor_reads_merkle_roots_and_concurrent_readers_match_model_and_sdk() {
    let mut rng = SplitMix64(0xC0C0_0001);
    let mut initial_main = Vec::new();
    for prefix_id in 0_u8..4 {
        for slot in 0_u8..6 {
            initial_main.push((
                main_key(prefix_id, slot),
                make_sized_value(&mut rng, prefix_id, usize::from(slot)),
            ));
        }
    }
    let initial_children = vec![(
        b"alpha".to_vec(),
        (0_u8..6)
            .map(|slot| (child_key(0, slot), make_sized_value(&mut rng, 9, usize::from(slot))))
            .collect(),
    )];
    let mut fixture = ChainFixture::open(32, initial_main, initial_children, true);

    let mut tip = 0_usize;
    let mut closed_block = 0_usize;
    for step in 1_u8..=36 {
        let ops = vec![
            BlockOp::SetMain {
                key: main_key(step % 4, step % 6),
                value: make_sized_value(&mut rng, step, usize::from(step)),
            },
            BlockOp::SetChild {
                child: b"alpha".to_vec(),
                key: child_key(0, step % 6),
                value: make_sized_value(&mut rng, step, usize::from(step) + 1),
            },
        ];
        tip = fixture.import(tip, &ops, StateVersion::V1, true);
        if step == 20 {
            closed_block = tip;
        }
        if step == 32 {
            fixture.finalize(tip);
            fixture.drain_all();
            fixture.close_all();
        }
    }
    let undrained_block = tip;
    fixture.finalize(undrained_block);

    // Held unfinalized blocks that tombstone the tail of prefix 0 and head of prefix 1,
    // so next_storage_key from main_key(0, 2) must cross tombstones AND leave prefix 0 into prefix 1.
    let tombstone_ops = vec![
        BlockOp::DeleteMain { key: main_key(0, 3) },
        BlockOp::DeleteMain { key: main_key(0, 4) },
        BlockOp::DeleteMain { key: main_key(0, 5) },
        BlockOp::DeleteMain { key: main_key(1, 0) },
        BlockOp::DeleteMain { key: main_key(1, 1) },
        BlockOp::SetMain { key: main_key(1, 2), value: make_sized_value(&mut rng, 0x77, 3) },
        BlockOp::SetMain { key: main_key(2, 0), value: Vec::new() },
        BlockOp::SetChild {
            child: b"alpha".to_vec(),
            key: child_key(0, 2),
            value: make_sized_value(&mut rng, 0x88, 2),
        },
    ];
    let head = fixture.import(undrained_block, &tombstone_ops, StateVersion::V1, true);

    let alpha = ChildInfo::new_default(b"alpha");
    let prefix_crossing_start = main_key(0, 2);
    let other_key = main_key(3, 4);

    for node in [closed_block, undrained_block, head] {
        let state = fixture.state(node);
        let sdk = fixture.nodes[node].sdk.as_ref().unwrap();
        assert_cursor_merkle_and_roots(
            &state,
            &fixture.nodes[node].model,
            sdk,
            &alpha,
            &prefix_crossing_start,
            &other_key,
        );
    }

    // Concurrent readers on one shared `BlockTrie`.
    let shared_state = fixture.state(head);
    let head_model = &fixture.nodes[head].model;
    let main_keys = head_model.all_keys(None);
    std::thread::scope(|scope| {
        let t1 = std::thread::Builder::new()
            .spawn_scoped(scope, || {
                for _ in 0..4 {
                    let mut cursor = Vec::new();
                    while let Some(found) = shared_state.next_storage_key(&cursor).unwrap() {
                        assert_eq!(
                            shared_state.storage(&found).unwrap().as_deref(),
                            head_model.value(None, &found)
                        );
                        cursor = found;
                    }
                }
            })
            .unwrap();
        let t2 = std::thread::Builder::new()
            .spawn_scoped(scope, || {
                for _ in 0..4 {
                    let mut cursor = Vec::new();
                    while let Some(found) =
                        shared_state.next_child_storage_key(&alpha, &cursor).unwrap()
                    {
                        assert_eq!(
                            shared_state.child_storage(&alpha, &found).unwrap().as_deref(),
                            head_model.value(Some(b"alpha"), &found)
                        );
                        cursor = found;
                    }
                }
            })
            .unwrap();
        let t3 = std::thread::Builder::new()
            .spawn_scoped(scope, || {
                for _ in 0..4 {
                    for key in main_keys.iter().rev() {
                        assert_eq!(
                            shared_state.next_storage_key(key).unwrap().as_deref(),
                            head_model.next_key(None, key)
                        );
                        assert_eq!(
                            shared_state.storage(key).unwrap().as_deref(),
                            head_model.value(None, key)
                        );
                    }
                }
            })
            .unwrap();
        t1.join().unwrap();
        t2.join().unwrap();
        t3.join().unwrap();
    });
}
