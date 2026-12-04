//! Execution of generated chain histories against the Store, the naive
//! reference model, and the SDK `InMemoryBackend`.

use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_core::error::report;
use shukuzo_core::merkle::StorageBytes;
use sp_blockchain::HeaderBackend as _;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs, StorageIterator as _};
use sp_storage::{ChildInfo, StateVersion};

use crate::store::backend::tests::{Signed, update_storage};
use crate::tests::held_oracle::generator::{
    ABSENT_CHILD, BlockId, CHILD_NAMES, History, KeyUniverse, Step, format_history, minimize,
};
use crate::tests::held_oracle::model::{BlockEntries, BlockOp, execute_on_backend};
use crate::{BlockTrie, FlatStorage, RowSource, Store};

type StorageBatch = Vec<(Option<ChildInfo>, Vec<(Vec<u8>, Option<Vec<u8>>)>)>;
type KeyRangeList = Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>)>;

/// Per-block record maintained during history replay.
struct BlockRecord {
    parent: Option<BlockId>,
    header: Header,
    hash: H256,
    model: BlockEntries,
    sdk: Option<InMemoryBackend<BlakeTwo256>>,
    version: StateVersion,
}

/// Shared context passed to [`compare_block`].
struct BlockCheck<'a> {
    step_index: usize,
    block_id: BlockId,
    record: &'a BlockRecord,
    state: &'a BlockTrie<FlatStorage>,
    row_source: Option<&'a RowSource>,
    store_for_value: Option<&'a Arc<Store>>,
    touched_main: &'a BTreeSet<Vec<u8>>,
    touched_children: &'a BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>,
    thorough: bool,
}

/// Runs `history` against the Store and asserts that every step matches the
/// reference model (and the SDK backend when `with_sdk` is true). On any
/// discrepancy, minimizes the history and panics with the seed and minimal trace.
pub(crate) fn assert_history_matches(history: &History, with_sdk: bool) {
    if let Err(first_error) = run_history(history, with_sdk) {
        let (minimal, minimal_error) =
            minimize(history, |candidate| run_history(candidate, with_sdk));
        panic!(
            "held-state oracle mismatch\n\
             original error: {first_error}\n\
             minimized error ({} -> {} steps): {minimal_error}\n\
             {}",
            history.steps.len(),
            minimal.steps.len(),
            format_history(&minimal),
        );
    }
}

/// Replays `history` and returns `Err(message)` on the first divergence.
pub(crate) fn run_history(history: &History, with_sdk: bool) -> Result<(), String> {
    let mut bootstrap_writes: StorageBatch = Vec::new();
    if !history.initial_main.is_empty() {
        bootstrap_writes.push((
            None,
            history
                .initial_main
                .iter()
                .map(|(key, value)| (key.clone(), Some(value.clone())))
                .collect(),
        ));
    }
    for (child_name, entries) in &history.initial_children {
        bootstrap_writes.push((
            Some(ChildInfo::new_default(child_name)),
            entries.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect(),
        ));
    }

    let mut signed = Signed::bootstrapped(bootstrap_writes);
    signed.blocks_per_file = history.blocks_per_file;
    let directory = shukuzo_test_utils::directory::scratch();
    let mut store = signed.open(directory.path(), None);

    let genesis_header = signed.headers[0].clone();
    let genesis_hash = genesis_header.hash();
    let code_blob = signed.storage().top[sp_storage::well_known_keys::CODE].clone();

    let mut genesis_main = history.initial_main.clone();
    genesis_main.push((sp_storage::well_known_keys::CODE.to_vec(), code_blob));
    let genesis_model =
        BlockEntries::from_initial(&genesis_main, &history.initial_children, StateVersion::V1);

    let genesis_sdk = if with_sdk {
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let mut batch: StorageBatch = vec![(
            None,
            genesis_main.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect(),
        )];
        for (child_name, entries) in &history.initial_children {
            batch.push((
                Some(ChildInfo::new_default(child_name)),
                entries.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect(),
            ));
        }
        sdk.insert(batch, StateVersion::V1);
        Some(sdk)
    } else {
        None
    };

    if genesis_model.root(StateVersion::V1) != genesis_header.state_root {
        return Err(format!(
            "bootstrap root mismatch: model {:?} != header {:?}",
            genesis_model.root(StateVersion::V1),
            genesis_header.state_root
        ));
    }

    let mut blocks: BTreeMap<BlockId, BlockRecord> = BTreeMap::from([(
        BlockId(0),
        BlockRecord {
            parent: None,
            header: genesis_header,
            hash: genesis_hash,
            model: genesis_model,
            sdk: genesis_sdk,
            version: StateVersion::V1,
        },
    )]);
    let mut finalized_head = BlockId(0);
    let mut canonical = BTreeSet::from([BlockId(0)]);
    let mut active_unfinalized: Vec<BlockId> = Vec::new();
    let mut pins: BTreeMap<BlockId, usize> = BTreeMap::new();
    let mut displaced: BTreeSet<BlockId> = BTreeSet::new();
    let mut held_states: Vec<(BlockId, BlockTrie<FlatStorage>)> = Vec::new();
    let mut touched_main: BTreeSet<Vec<u8>> =
        history.initial_main.iter().map(|(key, _)| key.clone()).collect();
    let mut touched_children: BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>> = BTreeMap::new();
    for (child_name, entries) in &history.initial_children {
        let set = touched_children.entry(child_name.clone()).or_default();
        for (key, _) in entries {
            let _ = set.insert(key.clone());
        }
    }

    for (step_index, step) in history.steps.iter().enumerate() {
        match step {
            Step::Import { id, parent, ops, version, is_best } => {
                record_touched(ops, &mut touched_main, &mut touched_children);
                let parent_record = blocks
                    .get(parent)
                    .ok_or_else(|| format!("step {step_index}: missing parent {parent:?}"))?;
                let (next_model, model_removals) = parent_record.model.apply_block(ops, *version);

                let store_parent = store
                    .state_at(parent_record.hash, TrieCacheContext::Untrusted)
                    .map_err(|error| {
                        format!("step {step_index}: open parent {parent:?} failed: {error}")
                    })?;
                let (store_changes, store_removals) =
                    execute_on_backend(&store_parent, ops, *version);
                drop(store_parent);

                if store_removals != model_removals {
                    return Err(format!(
                        "step {step_index} import {id:?}: removal report mismatch: store={store_removals:?} model={model_removals:?}"
                    ));
                }

                let expected_root = next_model.root(*version);
                if store_changes.transaction_storage_root != expected_root {
                    return Err(format!(
                        "step {step_index} import {id:?}: root mismatch: store={:?} model={expected_root:?}",
                        store_changes.transaction_storage_root
                    ));
                }

                let next_sdk = if let Some(parent_sdk) = &parent_record.sdk {
                    let (sdk_changes, sdk_removals) = execute_on_backend(parent_sdk, ops, *version);
                    if store_removals != sdk_removals {
                        return Err(format!(
                            "step {step_index} import {id:?}: removal report vs SDK: store={store_removals:?} sdk={sdk_removals:?}"
                        ));
                    }
                    if store_changes.main_storage_changes != sdk_changes.main_storage_changes
                        || store_changes.child_storage_changes != sdk_changes.child_storage_changes
                        || store_changes.transaction_storage_root
                            != sdk_changes.transaction_storage_root
                    {
                        return Err(format!(
                            "step {step_index} import {id:?}: drained changes differ from SDK backend"
                        ));
                    }
                    let mut post = parent_sdk.clone();
                    post.apply_transaction(
                        sdk_changes.transaction_storage_root,
                        sdk_changes.transaction,
                    );
                    Some(post)
                } else {
                    None
                };

                let header = Header {
                    number: parent_record.header.number + 1,
                    parent_hash: parent_record.hash,
                    state_root: store_changes.transaction_storage_root,
                    extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
                    digest: sp_runtime::generic::Digest {
                        logs: vec![sp_runtime::DigestItem::Other(
                            u64::try_from(id.0).unwrap().to_le_bytes().to_vec(),
                        )],
                    },
                };
                let hash = header.hash();
                let leaf = if *is_best { NewBlockState::Best } else { NewBlockState::Normal };

                let mut operation = store
                    .begin_operation()
                    .map_err(|error| format!("step {step_index}: begin_operation: {error}"))?;
                store.begin_state_operation(&mut operation, header.parent_hash).map_err(
                    |error| format!("step {step_index}: begin_state_operation: {error}"),
                )?;
                update_storage(
                    &mut operation,
                    store_changes.main_storage_changes,
                    store_changes.child_storage_changes,
                    *version,
                )
                .map_err(|error| format!("step {step_index}: update_storage: {error}"))?;
                operation
                    .set_block_data(header.clone(), Some(Vec::new()), None, None, leaf)
                    .map_err(|error| format!("step {step_index}: set_block_data: {error}"))?;
                store
                    .commit_operation(operation)
                    .map_err(|error| format!("step {step_index}: commit_operation: {error}"))?;

                let _ = blocks.insert(
                    *id,
                    BlockRecord {
                        parent: Some(*parent),
                        header,
                        hash,
                        model: next_model,
                        sdk: next_sdk,
                        version: *version,
                    },
                );
                active_unfinalized.push(*id);
            }
            Step::Finalize { target } => {
                let route = route_ids(&blocks, finalized_head, *target)?;
                if route.is_empty() {
                    continue;
                }
                // Finality admission waits until at most one frozen generation remains.
                // In a single-threaded test without a background closing thread, drain
                // excess frozen generations first so a second finality batch never blocks.
                loop {
                    let status = crate::metrics::Status::capture(&store);
                    let undrained = status.info.finalized_number.saturating_sub(status.drained);
                    if undrained <= crate::SEGMENT_BLOCKS {
                        break;
                    }
                    crate::store::tests::drain(&store);
                }
                // Close any pending unclosed file range before crossing another file-range end.
                if store
                    .unclosed()
                    .map_err(|error| format!("step {step_index}: unclosed: {error}"))?
                    .is_some()
                    && route
                        .iter()
                        .any(|block| store.chain().is_file_range_end(blocks[block].header.number))
                {
                    while store
                        .close()
                        .map_err(|error| {
                            format!("step {step_index}: close before finalize: {error}")
                        })?
                        .is_some()
                    {}
                }
                let headers: Vec<&Header> =
                    route.iter().map(|block| &blocks[block].header).collect();
                let last_header = *headers.last().unwrap();
                let justification = signed.justify(last_header);
                let current_best = store.info().best_hash;
                let best_survives = blocks
                    .iter()
                    .find(|(_, record)| record.hash == current_best)
                    .is_some_and(|(&best_id, _)| is_ancestor(&blocks, *target, best_id));
                let mut operation = store.begin_operation().map_err(|error| {
                    format!("step {step_index}: begin_operation finalize: {error}")
                })?;
                let (last, prefix) = headers.split_last().unwrap();
                for header in prefix {
                    operation
                        .mark_finalized(header.hash(), None)
                        .map_err(|error| format!("step {step_index}: mark_finalized: {error}"))?;
                }
                operation
                    .mark_finalized(last.hash(), Some((GRANDPA_ENGINE_ID, justification)))
                    .map_err(|error| format!("step {step_index}: mark_finalized last: {error}"))?;
                if !best_survives {
                    operation
                        .mark_head(last.hash())
                        .map_err(|error| format!("step {step_index}: mark_head: {error}"))?;
                }
                store.commit_operation(operation).map_err(|error| {
                    format!(
                        "step {step_index}: finalize {target:?}: {}",
                        report(&crate::StoreError::from(error))
                    )
                })?;

                for block in &route {
                    let _ = canonical.insert(*block);
                }
                finalized_head = *target;
                let previous = core::mem::take(&mut active_unfinalized);
                let mut displaced_candidates = Vec::new();
                for block in previous {
                    if canonical.contains(&block) {
                        continue;
                    }
                    if is_ancestor(&blocks, *target, block) {
                        active_unfinalized.push(block);
                    } else {
                        displaced_candidates.push(block);
                    }
                }
                displaced_candidates
                    .sort_by_key(|block| core::cmp::Reverse(blocks[block].header.number));
                for block in displaced_candidates {
                    let pinned = pins.get(&block).copied().unwrap_or(0) > 0;
                    let has_displaced_child =
                        displaced.iter().any(|child| blocks[child].parent == Some(block));
                    if pinned || has_displaced_child {
                        let _ = displaced.insert(block);
                    }
                }
            }
            Step::Drain { all } => loop {
                let status = crate::metrics::Status::capture(&store);
                if status.info.finalized_number <= status.drained {
                    break;
                }
                crate::store::tests::drain(&store);
                if !*all {
                    break;
                }
            },
            Step::Close => {
                let _ =
                    store.close().map_err(|error| format!("step {step_index}: close: {error}"))?;
            }
            Step::Pin { block } => {
                let hash = blocks[block].hash;
                store
                    .pin_block(hash)
                    .map_err(|error| format!("step {step_index}: pin {block:?}: {error}"))?;
                *pins.entry(*block).or_insert(0) += 1;
            }
            Step::Unpin { block } => {
                let hash = blocks[block].hash;
                store.unpin_block(hash);
                if let Some(count) = pins.get_mut(block) {
                    if *count <= 1 {
                        let _ = pins.remove(block);
                    } else {
                        *count -= 1;
                    }
                }
                let mut current = *block;
                while displaced.contains(&current) {
                    let pinned = pins.get(&current).copied().unwrap_or(0) > 0;
                    let has_displaced_child =
                        displaced.iter().any(|child| blocks[child].parent == Some(current));
                    if pinned || has_displaced_child {
                        break;
                    }
                    let _ = displaced.remove(&current);
                    match blocks[&current].parent {
                        Some(parent) => current = parent,
                        None => break,
                    }
                }
            }
            Step::HoldState { block } => {
                let hash = blocks[block].hash;
                let state = store
                    .state_at(hash, TrieCacheContext::Untrusted)
                    .map_err(|error| format!("step {step_index}: hold_state {block:?}: {error}"))?;
                held_states.push((*block, state));
            }
            Step::ReleaseHeldStates => {
                held_states.clear();
            }
            Step::Reopen => {
                held_states.clear();
                drop(store);
                store = signed.reopen_pruned(
                    directory.path(),
                    crate::pruning::Pruning { states: None, blocks: None },
                );
                pins.clear();
                displaced.clear();
            }
            Step::Check { full } => {
                let readable: BTreeSet<BlockId> = canonical
                    .iter()
                    .copied()
                    .chain(active_unfinalized.iter().copied())
                    .chain(displaced.iter().copied())
                    .collect();

                // Verify readability and refusal for every block ever imported.
                for (&block_id, record) in &blocks {
                    let expected_readable = readable.contains(&block_id);
                    let have = store.have_state_at(record.hash, record.header.number);
                    if have != expected_readable {
                        return Err(format!(
                            "step {step_index}: have_state_at({block_id:?}, #{}) = {have}, expected {expected_readable}",
                            record.header.number
                        ));
                    }
                    if !expected_readable {
                        if store.state_at(record.hash, TrieCacheContext::Untrusted).is_ok() {
                            return Err(format!(
                                "step {step_index}: discarded block {block_id:?} unexpectedly opened via state_at"
                            ));
                        }
                        if store.value(&record.hash, &[0x10, 0]).is_ok() {
                            return Err(format!(
                                "step {step_index}: discarded block {block_id:?} unexpectedly answered store.value"
                            ));
                        }
                    }
                }

                // Select which readable blocks to inspect in full detail.
                let to_check: Vec<BlockId> = if *full {
                    readable.iter().copied().collect()
                } else {
                    select_sampled_blocks(
                        &blocks,
                        &readable,
                        &canonical,
                        &active_unfinalized,
                        &displaced,
                        finalized_head,
                    )
                };

                for block_id in to_check {
                    let record = &blocks[&block_id];
                    let state = store
                        .state_at(record.hash, TrieCacheContext::Untrusted)
                        .map_err(|error| {
                            format!(
                                "step {step_index}: state_at readable block {block_id:?} (#{}) failed: {error}",
                                record.header.number
                            )
                        })?;
                    let row_source = store
                        .state_at(record.hash, TrieCacheContext::Untrusted)
                        .map_err(|error| {
                            format!(
                                "step {step_index}: row_source block {block_id:?} failed: {error}"
                            )
                        })?
                        .into_row_source();
                    compare_block(&BlockCheck {
                        step_index,
                        block_id,
                        record,
                        state: &state,
                        row_source: Some(&row_source),
                        store_for_value: Some(&store),
                        touched_main: &touched_main,
                        touched_children: &touched_children,
                        thorough: *full,
                    })?;
                }

                // Verify every long-lived held BlockTrie handle (even after finality, drain, or unpin).
                for (held_index, (block_id, state)) in held_states.iter().enumerate() {
                    let record = &blocks[block_id];
                    compare_block(&BlockCheck {
                        step_index,
                        block_id: *block_id,
                        record,
                        state,
                        row_source: None,
                        store_for_value: None,
                        touched_main: &touched_main,
                        touched_children: &touched_children,
                        thorough: *full,
                    })
                    .map_err(|error| format!("held handle #{held_index}: {error}"))?;
                }
            }
        }
    }
    Ok(())
}

fn select_sampled_blocks(
    blocks: &BTreeMap<BlockId, BlockRecord>,
    readable: &BTreeSet<BlockId>,
    canonical: &BTreeSet<BlockId>,
    active_unfinalized: &[BlockId],
    displaced: &BTreeSet<BlockId>,
    finalized_head: BlockId,
) -> Vec<BlockId> {
    let mut selected = BTreeSet::new();
    let _ = selected.insert(BlockId(0));
    let _ = selected.insert(finalized_head);
    for &block in displaced {
        let _ = selected.insert(block);
    }
    // Include every leaf (branch tip) among active unfinalized blocks.
    let mut parents = BTreeSet::new();
    for &block in active_unfinalized {
        if let Some(parent) = blocks[&block].parent {
            let _ = parents.insert(parent);
        }
    }
    for &block in active_unfinalized {
        if !parents.contains(&block) {
            let _ = selected.insert(block);
        }
    }
    // Key canonical and unfinalized checkpoints (1, 32, 128, 256, head).
    let canonical_vec: Vec<BlockId> = canonical.iter().copied().collect();
    for index in [0, 1, 32, 128, 160, canonical_vec.len().saturating_sub(1)] {
        if let Some(&block) = canonical_vec.get(index) {
            let _ = selected.insert(block);
        }
    }
    for index in [0, 31, 127, 255, active_unfinalized.len().saturating_sub(1)] {
        if let Some(&block) = active_unfinalized.get(index) {
            let _ = selected.insert(block);
        }
    }
    selected.into_iter().filter(|block| readable.contains(block)).collect()
}

fn compare_block(check: &BlockCheck<'_>) -> Result<(), String> {
    let BlockCheck {
        step_index,
        block_id,
        record,
        state,
        row_source,
        store_for_value,
        touched_main,
        touched_children,
        thorough,
    } = *check;
    let label = format!("step {step_index} block {block_id:?} (#{})", record.header.number);
    if *state.root() != record.header.state_root {
        return Err(format!(
            "{label}: state.root {:?} != header.state_root {:?}",
            state.root(),
            record.header.state_root
        ));
    }
    if *state.root() != record.model.root(record.version) {
        return Err(format!(
            "{label}: state.root {:?} != model.root {:?}",
            state.root(),
            record.model.root(record.version)
        ));
    }
    if let Some(sdk) = &record.sdk
        && state.root() != sdk.root()
    {
        return Err(format!("{label}: state.root {:?} != sdk.root {:?}", state.root(), sdk.root()));
    }

    let mut tries: Vec<Option<ChildInfo>> = vec![None];
    for &name in &CHILD_NAMES {
        tries.push(Some(ChildInfo::new_default(name)));
    }
    tries.push(Some(ChildInfo::new_default(ABSENT_CHILD)));

    for child_info in &tries {
        let child_bytes = child_info.as_ref().map(ChildInfo::storage_key);
        let touched: &BTreeSet<Vec<u8>> = match child_bytes {
            None => touched_main,
            Some(name) => touched_children.get(name).unwrap_or(empty_set()),
        };
        let probes = build_probes(&record.model, child_bytes, touched);

        // 1. Point value, existence, and hash (read twice on first 8 probes to test cache miss + hit).
        for (probe_index, key) in probes.iter().enumerate() {
            let expected_val = record.model.value(child_bytes, key).map(Vec::from);
            let expected_exists = record.model.exists(child_bytes, key);
            let expected_hash = record.model.hash(child_bytes, key);

            let passes = if probe_index < 8 { 2 } else { 1 };
            for pass in 0..passes {
                let actual_val = match child_info {
                    None => state.storage(key),
                    Some(child) => state.child_storage(child, key),
                }
                .map_err(|error| {
                    format!("{label} trie {child_bytes:?} storage({key:?}): {error}")
                })?;
                if actual_val != expected_val {
                    return Err(format!(
                        "{label} trie {child_bytes:?} storage({key:?}) pass {pass}: actual={actual_val:?} model={expected_val:?}"
                    ));
                }

                if child_info.is_none()
                    && let Some(store) = store_for_value
                {
                    let store_val = store
                        .value(&record.hash, key)
                        .map_err(|error| format!("{label} store.value({key:?}): {error}"))?;
                    if store_val != expected_val {
                        return Err(format!(
                            "{label} store.value({key:?}) pass {pass}: actual={store_val:?} model={expected_val:?}"
                        ));
                    }
                }

                let actual_exists = match child_info {
                    None => state.exists_storage(key),
                    Some(child) => state.exists_child_storage(child, key),
                }
                .map_err(|error| {
                    format!("{label} trie {child_bytes:?} exists({key:?}): {error}")
                })?;
                if actual_exists != expected_exists {
                    return Err(format!(
                        "{label} trie {child_bytes:?} exists({key:?}) pass {pass}: actual={actual_exists} model={expected_exists}"
                    ));
                }

                let actual_hash = match child_info {
                    None => state.storage_hash(key),
                    Some(child) => state.child_storage_hash(child, key),
                }
                .map_err(|error| format!("{label} trie {child_bytes:?} hash({key:?}): {error}"))?;
                if actual_hash != expected_hash {
                    return Err(format!(
                        "{label} trie {child_bytes:?} hash({key:?}) pass {pass}: actual={actual_hash:?} model={expected_hash:?}"
                    ));
                }

                if pass == 0
                    && let Some(sdk) = &record.sdk
                {
                    let sdk_val = match child_info {
                        None => sdk.storage(key).unwrap(),
                        Some(child) => sdk.child_storage(child, key).unwrap(),
                    };
                    let sdk_exists = match child_info {
                        None => sdk.exists_storage(key).unwrap(),
                        Some(child) => sdk.exists_child_storage(child, key).unwrap(),
                    };
                    if actual_val != sdk_val || actual_exists != sdk_exists {
                        return Err(format!(
                            "{label} trie {child_bytes:?} key {key:?}: store ({actual_val:?}, {actual_exists}) != sdk ({sdk_val:?}, {sdk_exists})"
                        ));
                    }
                }
            }
        }

        // 2. Next key from arbitrary positions in reverse order (fresh opens)
        //    and ascending order (resumed cursor + alternating stepped value reads).
        let reverse_stride = if thorough { 1 } else { (probes.len() / 16).max(1) };
        for (index, key) in probes.iter().rev().enumerate() {
            if index > 2 && index + 2 < probes.len() && index % reverse_stride != 0 {
                continue;
            }
            let expected_next = record.model.next_key(child_bytes, key).map(Vec::from);
            let actual_next = match child_info {
                None => state.next_storage_key(key),
                Some(child) => state.next_child_storage_key(child, key),
            }
            .map_err(|error| format!("{label} trie {child_bytes:?} next_key({key:?}): {error}"))?;
            if actual_next != expected_next {
                return Err(format!(
                    "{label} trie {child_bytes:?} next_key({key:?}) reverse: actual={actual_next:?} model={expected_next:?}"
                ));
            }
            if let Some(sdk) = &record.sdk {
                let sdk_next = match child_info {
                    None => sdk.next_storage_key(key).unwrap(),
                    Some(child) => sdk.next_child_storage_key(child, key).unwrap(),
                };
                if actual_next != sdk_next {
                    return Err(format!(
                        "{label} trie {child_bytes:?} next_key({key:?}) vs SDK: actual={actual_next:?} sdk={sdk_next:?}"
                    ));
                }
            }
        }

        // Full sequential next_key walk from empty key with alternating stepped value reads.
        let mut cursor_key = Vec::new();
        let mut walk_index = 0_usize;
        let mut walked_keys = Vec::new();
        loop {
            let actual_next = match child_info {
                None => state.next_storage_key(&cursor_key),
                Some(child) => state.next_child_storage_key(child, &cursor_key),
            }
            .map_err(|error| {
                format!("{label} trie {child_bytes:?} sequential next_key: {error}")
            })?;
            let expected_next = record.model.next_key(child_bytes, &cursor_key).map(Vec::from);
            if actual_next != expected_next {
                return Err(format!(
                    "{label} trie {child_bytes:?} sequential next_key({cursor_key:?}): actual={actual_next:?} model={expected_next:?}"
                ));
            }
            let Some(found) = actual_next else {
                break;
            };
            if walk_index.is_multiple_of(2) {
                let val = match child_info {
                    None => state.storage(&found),
                    Some(child) => state.child_storage(child, &found),
                }
                .map_err(|error| format!("{label} stepped storage({found:?}): {error}"))?;
                let expected_val = record.model.value(child_bytes, &found).map(Vec::from);
                if val != expected_val {
                    return Err(format!(
                        "{label} trie {child_bytes:?} stepped storage({found:?}): actual={val:?} model={expected_val:?}"
                    ));
                }
            }
            walked_keys.push(found.clone());
            cursor_key = found;
            walk_index += 1;
        }
        // Note: empty key `b""` itself is skipped by `next_key(b"")` because `Excluded(b"")`.
        let expected_after_empty: Vec<Vec<u8>> =
            record.model.all_keys(child_bytes).into_iter().filter(|key| !key.is_empty()).collect();
        if walked_keys != expected_after_empty {
            return Err(format!(
                "{label} trie {child_bytes:?} sequential walk keys mismatch: actual_len={} model_len={}",
                walked_keys.len(),
                expected_after_empty.len()
            ));
        }

        // 3. Full iteration via pairs() and keys().
        let mut full_args = IterArgs::default();
        full_args.child_info = child_info.clone();
        let actual_pairs: Vec<(Vec<u8>, Vec<u8>)> = state
            .pairs(full_args)
            .map_err(|error| format!("{label} trie {child_bytes:?} pairs(): {error}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("{label} trie {child_bytes:?} pairs item: {error}"))?;
        let expected_pairs = record.model.all_pairs(child_bytes);
        if actual_pairs != expected_pairs {
            return Err(format!(
                "{label} trie {child_bytes:?} full pairs mismatch: actual_len={} model_len={}",
                actual_pairs.len(),
                expected_pairs.len()
            ));
        }
        let mut key_args = IterArgs::default();
        key_args.child_info = child_info.clone();
        let actual_keys: Vec<Vec<u8>> = state
            .keys(key_args)
            .map_err(|error| format!("{label} trie {child_bytes:?} keys(): {error}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("{label} trie {child_bytes:?} keys item: {error}"))?;
        let expected_keys = record.model.all_keys(child_bytes);
        if actual_keys != expected_keys {
            return Err(format!(
                "{label} trie {child_bytes:?} full keys mismatch: actual_len={} model_len={}",
                actual_keys.len(),
                expected_keys.len()
            ));
        }
        if let Some(sdk) = &record.sdk {
            let mut sdk_args = IterArgs::default();
            sdk_args.child_info = child_info.clone();
            let sdk_pairs: Vec<(Vec<u8>, Vec<u8>)> =
                sdk.pairs(sdk_args).unwrap().map(Result::unwrap).collect();
            if actual_pairs != sdk_pairs {
                return Err(format!(
                    "{label} trie {child_bytes:?} full pairs differ from SDK backend"
                ));
            }
        }

        // 4. Bounded ranges via RowSource::rows (0-row, 1-row, tombstone-only,
        //    upper-bounded Included/Excluded, inverted, and unbounded).
        if let Some(source) = row_source {
            let bounds_list = build_range_bounds(&record.model, child_bytes, touched);
            for (from, to) in &bounds_list {
                let bounds = (from.as_ref().map(Vec::as_slice), to.as_ref().map(Vec::as_slice));
                let actual: Vec<(Vec<u8>, Vec<u8>)> = source
                    .rows(child_info.as_ref(), &bounds)
                    .map_err(|error| {
                        format!("{label} trie {child_bytes:?} rows({bounds:?}): {error}")
                    })?
                    .map(|row| row.map(|(key, StorageBytes { hashed: _, bytes })| (key, bytes)))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| {
                        format!("{label} trie {child_bytes:?} rows item({bounds:?}): {error}")
                    })?;
                let expected = record.model.range(child_bytes, bounds.0, bounds.1);
                if actual != expected {
                    return Err(format!(
                        "{label} trie {child_bytes:?} bounded range ({bounds:?}): actual_len={} model_len={} actual={actual:?} model={expected:?}",
                        actual.len(),
                        expected.len()
                    ));
                }
            }
        }

        // 5. Prefix + start_at + exclusive iteration via raw_iter (both next_pair and next_key).
        let prefixes = build_prefixes(child_bytes, &expected_keys, thorough);
        for prefix in &prefixes {
            let starts = build_starts(prefix.as_deref(), &expected_keys, thorough);
            for start in &starts {
                for exclusive in [false, true] {
                    let make_args = || {
                        let mut args = IterArgs::default();
                        args.child_info = child_info.clone();
                        args.prefix = prefix.as_deref();
                        args.start_at = start.as_deref();
                        args.start_at_exclusive = exclusive;
                        args
                    };
                    let expected = record.model.iter_args(
                        child_bytes,
                        prefix.as_deref(),
                        start.as_deref(),
                        exclusive,
                    );

                    let mut pair_iter = state.raw_iter(make_args()).map_err(|error| {
                        format!(
                            "{label} raw_iter pairs ({prefix:?}, {start:?}, {exclusive}): {error}"
                        )
                    })?;
                    let mut actual_iter_pairs = Vec::new();
                    while let Some(pair) = pair_iter.next_pair(state) {
                        actual_iter_pairs.push(
                            pair.map_err(|error| format!("{label} raw_iter next_pair: {error}"))?,
                        );
                    }
                    if !pair_iter.was_complete() {
                        return Err(format!("{label} raw_iter pairs was_complete() == false"));
                    }
                    if actual_iter_pairs != expected {
                        return Err(format!(
                            "{label} trie {child_bytes:?} raw_iter pairs (prefix={prefix:?} start={start:?} excl={exclusive}): actual={actual_iter_pairs:?} model={expected:?}"
                        ));
                    }

                    let mut key_iter = state
                        .raw_iter(make_args())
                        .map_err(|error| format!("{label} raw_iter keys: {error}"))?;
                    let mut actual_iter_keys = Vec::new();
                    while let Some(key) = key_iter.next_key(state) {
                        actual_iter_keys.push(
                            key.map_err(|error| format!("{label} raw_iter next_key: {error}"))?,
                        );
                    }
                    if !key_iter.was_complete() {
                        return Err(format!("{label} raw_iter keys was_complete() == false"));
                    }
                    let expected_iter_keys: Vec<Vec<u8>> =
                        expected.iter().map(|(key, _)| key.clone()).collect();
                    if actual_iter_keys != expected_iter_keys {
                        return Err(format!(
                            "{label} trie {child_bytes:?} raw_iter keys (prefix={prefix:?} start={start:?} excl={exclusive}): actual={actual_iter_keys:?} model={expected_iter_keys:?}"
                        ));
                    }

                    if let Some(sdk) = &record.sdk {
                        let sdk_pairs: Vec<(Vec<u8>, Vec<u8>)> =
                            sdk.pairs(make_args()).unwrap().map(Result::unwrap).collect();
                        if actual_iter_pairs != sdk_pairs {
                            return Err(format!(
                                "{label} trie {child_bytes:?} raw_iter vs SDK (prefix={prefix:?} start={start:?} excl={exclusive})"
                            ));
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

fn empty_set() -> &'static BTreeSet<Vec<u8>> {
    static EMPTY: BTreeSet<Vec<u8>> = BTreeSet::new();
    &EMPTY
}

fn build_probes(
    model: &BlockEntries,
    child: Option<&[u8]>,
    touched: &BTreeSet<Vec<u8>>,
) -> Vec<Vec<u8>> {
    let mut set = BTreeSet::new();
    // Before first, empty, and after last.
    let _ = set.insert(Vec::new());
    let _ = set.insert(vec![0x00]);
    let _ = set.insert(vec![0xFF; 40]);
    let _ = set.insert(vec![0xFF; 88]);

    // Every touched key (covers deleted keys and sibling-fork-only keys).
    for key in touched {
        let _ = set.insert(key.clone());
    }

    // Present keys plus immediate absent neighbors (key + [0x00] and predecessor).
    if let Some(map) = model.trie(child) {
        let keys: Vec<&Vec<u8>> = map.keys().collect();
        for (index, key) in keys.iter().enumerate() {
            let _ = set.insert((*key).clone());
            if index < 4 || index + 4 >= keys.len() || index % 5 == 0 {
                let mut after = (*key).clone();
                after.push(0x00);
                let _ = set.insert(after);
                if let Some(before) = decrement_last_byte(key) {
                    let _ = set.insert(before);
                }
            }
        }
    }
    set.into_iter().collect()
}

fn decrement_last_byte(key: &[u8]) -> Option<Vec<u8>> {
    let (&last, prefix) = key.split_last()?;
    if last == 0 {
        return None;
    }
    let mut out = prefix.to_vec();
    out.push(last - 1);
    Some(out)
}

fn build_range_bounds(
    model: &BlockEntries,
    child: Option<&[u8]>,
    touched: &BTreeSet<Vec<u8>>,
) -> KeyRangeList {
    let mut list = vec![
        // Unbounded full range.
        (Bound::Unbounded, Bound::Unbounded),
        // Zero-row opens: before first, after last, inverted.
        (Bound::Included(vec![0xFF; 88]), Bound::Unbounded),
        (Bound::Unbounded, Bound::Excluded(vec![0x00])),
        (Bound::Included(vec![0x80]), Bound::Included(vec![0x10])),
        (Bound::Excluded(vec![0x50; 32]), Bound::Included(vec![0x50; 32])),
        (Bound::Included(vec![0x50; 32]), Bound::Excluded(vec![0x50; 32])),
    ];

    // Tombstone-only singleton ranges (key was touched somewhere but absent here).
    let mut dead_added = 0_usize;
    for key in touched {
        if !model.exists(child, key) {
            list.push((Bound::Included(key.clone()), Bound::Included(key.clone())));
            dead_added += 1;
            if dead_added >= 3 {
                break;
            }
        }
    }

    let present = model.all_keys(child);
    if !present.is_empty() {
        let first = present[0].clone();
        let mid = present[present.len() / 2].clone();
        let last = present[present.len() - 1].clone();

        // One-row opens: exact singleton on first, mid, last.
        for key in [&first, &mid, &last] {
            list.push((Bound::Included(key.clone()), Bound::Included(key.clone())));
        }

        // Adjacent 0-row gap and 1-row half-open ranges.
        if present.len() >= 2 {
            let second = present[1].clone();
            list.push((Bound::Excluded(first.clone()), Bound::Excluded(second.clone())));
            list.push((Bound::Included(first.clone()), Bound::Excluded(second.clone())));
            list.push((Bound::Excluded(first.clone()), Bound::Included(second)));
        }

        // Upper-bounded ranges (Included and Excluded) across and inside entries.
        list.push((Bound::Included(first.clone()), Bound::Included(mid.clone())));
        list.push((Bound::Included(first.clone()), Bound::Excluded(mid.clone())));
        list.push((Bound::Excluded(mid.clone()), Bound::Included(last.clone())));
        list.push((Bound::Excluded(mid), Bound::Excluded(last)));
    }

    // Intra-entry upper-bounded range for main trie (`[0x50; 32]` prefix with keys past `to`).
    if child.is_none() {
        let universe = KeyUniverse::standard();
        list.push((
            Bound::Included(universe.main_prefix_a[0].clone()),
            Bound::Included(universe.main_prefix_a[3].clone()),
        ));
        list.push((
            Bound::Excluded(universe.main_prefix_a[0].clone()),
            Bound::Excluded(universe.main_prefix_a[4].clone()),
        ));
    }

    list
}

fn build_prefixes(
    child: Option<&[u8]>,
    present: &[Vec<u8>],
    thorough: bool,
) -> Vec<Option<Vec<u8>>> {
    if !thorough {
        let target = if child.is_none() { vec![0x50; 32] } else { vec![0x20] };
        return vec![None, Some(target), Some(vec![0x99])];
    }
    let mut prefixes = BTreeSet::from([None, Some(Vec::new()), Some(vec![0x99])]);
    if child.is_none() {
        let _ = prefixes.insert(Some(vec![0x50; 32]));
        let _ = prefixes.insert(Some(vec![0xFF; 32]));
    } else {
        let _ = prefixes.insert(Some(vec![0x20]));
    }
    for key in [present.first(), present.last()].into_iter().flatten() {
        if !key.is_empty() {
            let _ = prefixes.insert(Some(key[..1].to_vec()));
            let _ = prefixes.insert(Some(key.clone()));
        }
    }
    prefixes.into_iter().collect()
}

fn build_starts(
    prefix: Option<&[u8]>,
    present: &[Vec<u8>],
    thorough: bool,
) -> Vec<Option<Vec<u8>>> {
    if !thorough {
        let first = prefix.and_then(|prefix_bytes| {
            present.iter().find(|key| key.starts_with(prefix_bytes)).cloned()
        });
        let mut starts = vec![None, Some(vec![0xFF; 40])];
        if let Some(key) = first {
            starts.push(Some(key));
        }
        return starts;
    }
    let mut starts = BTreeSet::from([None, Some(vec![0x00]), Some(vec![0xFF; 40])]);
    if let Some(prefix_bytes) = prefix {
        let _ = starts.insert(Some(prefix_bytes.to_vec()));
        let matching: Vec<&Vec<u8>> =
            present.iter().filter(|key| key.starts_with(prefix_bytes)).collect();
        if let Some(&first) = matching.first() {
            let _ = starts.insert(Some(first.clone()));
        }
        if let Some(&last) = matching.last() {
            let _ = starts.insert(Some(last.clone()));
        }
    }
    starts.into_iter().collect()
}

fn record_touched(
    ops: &[BlockOp],
    touched_main: &mut BTreeSet<Vec<u8>>,
    touched_children: &mut BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>,
) {
    for op in ops {
        match op {
            BlockOp::SetMain { key, .. } | BlockOp::DeleteMain { key } => {
                let _ = touched_main.insert(key.clone());
            }
            BlockOp::SetChild { child, key, .. } | BlockOp::DeleteChild { child, key } => {
                let _ = touched_children.entry(child.clone()).or_default().insert(key.clone());
            }
            BlockOp::ClearMainPrefix { .. }
            | BlockOp::ClearChildPrefix { .. }
            | BlockOp::KillChild { .. } => {}
        }
    }
}

fn route_ids(
    blocks: &BTreeMap<BlockId, BlockRecord>,
    finalized_head: BlockId,
    target: BlockId,
) -> Result<Vec<BlockId>, String> {
    let mut route = Vec::new();
    let mut cursor = target;
    while cursor != finalized_head {
        route.push(cursor);
        cursor = blocks
            .get(&cursor)
            .and_then(|record| record.parent)
            .ok_or_else(|| format!("target {target:?} does not descend from {finalized_head:?}"))?;
    }
    route.reverse();
    Ok(route)
}

fn is_ancestor(
    blocks: &BTreeMap<BlockId, BlockRecord>,
    ancestor: BlockId,
    descendant: BlockId,
) -> bool {
    let mut cursor = descendant;
    loop {
        if cursor == ancestor {
            return true;
        }
        match blocks.get(&cursor).and_then(|record| record.parent) {
            Some(parent) => cursor = parent,
            None => return false,
        }
    }
}
