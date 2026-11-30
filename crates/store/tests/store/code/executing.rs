//! Post-state n is typed by the code that executed block n, read at its parent post-state; a store
//! bootstrapped above genesis at B keeps state B raw and begins its typed history at B + 1.

use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14::StorageHasher;
use parity_scale_codec::Encode as _;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::runtime::Code;
use shukuzo_store::{Store, StoreError, Unfinalized};
use sp_core::traits::CallContext;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::code::{advance_through, history};
use crate::support::executor;

/// The old runtime stores `Physical.Stable` as `u32`; the upgrade stores it as `u64`.
fn runtimes() -> ([Vec<u8>; 2], [[u8; 32]; 2], Vec<u8>) {
    let executor = executor();
    let codes = [
        crate::code::storage_runtime(
            1,
            scale_info::meta_type::<u32>(),
            scale_info::meta_type::<u32>(),
            vec![StorageHasher::Identity],
            scale_info::meta_type::<u32>(),
        ),
        crate::code::storage_runtime(
            2,
            scale_info::meta_type::<u32>(),
            scale_info::meta_type::<u32>(),
            vec![StorageHasher::Identity],
            scale_info::meta_type::<u64>(),
        ),
    ];
    let identities = codes
        .clone()
        .map(|code| Code::new(&code, &executor).unwrap().metadata().unwrap().identity());
    (codes, identities, encode_storage_key_prefix("Physical", "Stable").to_vec())
}

fn state(code: &[u8], stable: &[u8], value: Vec<u8>) -> BTreeMap<Vec<u8>, Vec<u8>> {
    BTreeMap::from([(CODE.to_vec(), code.to_vec()), (stable.to_vec(), value)])
}

fn identity(store: &Arc<Store>, kind: file::Storage, from: u32, block: u32) -> [u8; 32] {
    let changes = store.changes(&Kind::Storage(kind.clone()), from).unwrap();
    assert!(changes.range().contains(&block));
    let rows = crate::code::native_rows(&changes)
        .unwrap()
        .into_iter()
        .filter(|row| row.block == block)
        .collect();
    let entry = match &kind {
        file::Storage::Snapshot(entry) | file::Storage::Changes(entry) => entry,
    };
    let rows = crate::code::typed_rows(store, entry, rows).unwrap();
    assert!(rows.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>() > 0, "{block}");
    crate::code::declaration(store, block).unwrap().unwrap().identity()
}

#[test]
fn upgrade_block_storage_uses_executing_code() {
    let ([old, new], [before, after], stable) = runtimes();
    let entry = Entry::Main(Entry::of(&stable).into_owned());
    // reason: the bootstrap state's `:code` executes 4092; the upgrade writes `:code` at 4093;
    // its migration rewrites the value at 4094.
    let states = [
        state(&old, &stable, 0_u32.encode()),
        state(&old, &stable, 1_u32.encode()),
        state(&new, &stable, 2_u32.encode()),
        state(&new, &stable, 3_u64.encode()),
        state(&new, &stable, 4_u64.encode()),
    ];
    let (_directory, store, headers, mut authority, _document) = history(&states, 4091, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    assert_eq!(crate::code::close(&store).unwrap(), Some(4093..=4095));
    assert_eq!(identity(&store, file::Storage::Changes(entry.clone()), 4092, 4092), before);
    assert_eq!(identity(&store, file::Storage::Changes(entry), 4092, 4094), after);
}

#[test]
fn history_begins_after_the_bootstrap_block() {
    let ([old, new], [before, after], stable) = runtimes();
    let entry = Entry::Main(Entry::of(&stable).into_owned());
    let code = Entry::Main(Entry::of(CODE).into_owned());
    // reason: the bootstrap state's `:code` executes block 4094, which writes the upgrade; block
    // 4095 executes the upgrade and rewrites the value it types.
    let states = [
        state(&old, &stable, 1_u32.encode()),
        state(&new, &stable, 2_u32.encode()),
        state(&new, &stable, 3_u64.encode()),
    ];
    let (directory, store, headers, mut authority, document) = history(&states, 4093, json!({}));
    let close = |store: &Store| {
        let _closing = store.import_lock().upgradable_read();
        store.close().unwrap()
    };
    let commit = |index: usize, finalized: &Finalized| {
        let changes = states[index]
            .iter()
            .filter(|(key, value)| states[index - 1].get(*key) != Some(*value))
            .map(|(key, value)| (key.clone(), Some(value.clone())))
            .collect();
        let _import = store.import_lock().write();
        store.commit(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    headers[index].clone(),
                    changes,
                    Vec::new(),
                    StateVersion::V1,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V1,
            },
            finalized,
        )
    };
    let pinned = |kind: file::Storage, from: u32| store.pin(&Kind::Storage(kind), from).is_ok();
    let mut finalized = headers[1..]
        .iter()
        .map(|header| authority.advance(core::slice::from_ref(header), None).unwrap().unwrap())
        .collect::<Vec<_>>()
        .into_iter();
    let (point, last) = (finalized.next().unwrap(), finalized.next().unwrap());
    // The bootstrap closing keeps every entry of the bootstrap state, raw, because the code typing
    // it executed 4093, which the store does not hold; its `:code` types block 4094.
    assert_eq!(store.boundary().unwrap(), Some(4093..=4093));
    assert_eq!(close(&store), Some(4093..=4093));
    assert!(pinned(file::Storage::Snapshot(code.clone()), 4093));
    {
        let snapshot =
            store.changes(&Kind::Storage(file::Storage::Snapshot(entry.clone())), 4093).unwrap();
        assert!(crate::code::declaration(&store, 4093).unwrap().is_none());
        assert_eq!(
            written(crate::code::raw_batches(&snapshot).unwrap().into_iter().map(Ok)),
            [(4093, Some(1_u32.encode()))]
        );
    }
    assert_eq!(store.boundary().unwrap(), None);
    assert_eq!(close(&store), None);
    // History begins at 4094 with every entry's snapshot, typed by the bootstrap state's `:code`.
    let _ = commit(1, &point).unwrap();
    assert_eq!(store.boundary().unwrap(), Some(4094..=4094));
    assert_eq!(close(&store), Some(4094..=4094));
    assert!(pinned(file::Storage::Snapshot(code.clone()), 4094));
    assert_eq!(identity(&store, file::Storage::Snapshot(entry.clone()), 4094, 4094), before);
    assert!(!pinned(file::Storage::Changes(Entry::Extrinsics), 4094));
    // The first range keeps the merkle values, body and every entry's changes from 4094, so
    // state 4093 and each state after it replay from the bootstrap snapshots.
    let _ = commit(2, &last).unwrap();
    assert_eq!(close(&store), Some(4095..=4095));
    assert!(pinned(file::Storage::Changes(Entry::Extrinsics), 4094));
    let _ = store.pin(&Kind::Chain(file::Chain::Merkle), 4094).unwrap();
    assert_eq!(identity(&store, file::Storage::Changes(entry.clone()), 4094, 4094), before);
    assert_eq!(identity(&store, file::Storage::Changes(entry), 4094, 4095), after);
    drop(store);
    // reason: a reopened store holds no runtime, so the `:code` snapshot at 4093 types 4094.
    let store = crate::code::open(directory.path(), &document, None);
    let executing = store.code_at(&point, CallContext::Onchain).unwrap();
    assert_eq!(executing.at(), (4093, headers[0].hash()));
    assert_eq!(executing.code().metadata().unwrap().identity(), before);
}

/// The `(block, value)` rows of raw batches.
fn written(
    batches: impl Iterator<Item = Result<arrow::array::RecordBatch, StoreError>>,
) -> Vec<(u32, Option<Vec<u8>>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.unwrap();
        let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        let values = batch.column(3).as_binary::<i32>();
        for row in 0..batch.num_rows() {
            rows.push((
                blocks.value(row),
                if values.is_valid(row) { Some(values.value(row).to_vec()) } else { None },
            ));
        }
    }
    rows
}

#[test]
fn first_range_reads_the_first_history_point() {
    let ([old, new], _, stable) = runtimes();
    let entry = Entry::Main(Entry::of(&stable).into_owned());
    let code = Entry::Main(Entry::of(CODE).into_owned());
    // reason: block 4094, the first history point, writes the upgrade and the value; the flat
    // state holds the bootstrap block 4093 until the first range closes.
    let states = [
        state(&old, &stable, 1_u32.encode()),
        state(&new, &stable, 2_u32.encode()),
        state(&new, &stable, 3_u64.encode()),
    ];
    let (_directory, store, headers, mut authority, _document) = history(&states, 4093, json!({}));
    advance_through(&store, &mut authority, &headers, &states);
    let head = store.finalized(None).unwrap().unwrap();
    let extrinsics = std::collections::BTreeSet::from([Entry::Extrinsics]);
    let check = |closed: bool| {
        let history = store
            .history(
                &head,
                &[shukuzo_store::import::Requested { entries: None, blocks: 4094..=4095 }],
                None,
            )
            .unwrap();
        // The open rows answer the first history point's storage over the bootstrap state.
        if !closed {
            let mut requested = [(stable.clone().into_boxed_slice(), None)];
            let visited: ControlFlow<core::convert::Infallible> = history
                .values(
                    &entry,
                    4094,
                    &mut requested,
                    Option::is_none,
                    |row, value| {
                        *row = Some(value.map(Vec::from));
                        ControlFlow::Continue(())
                    },
                    &mut crate::admission(),
                )
                .unwrap();
            assert_eq!(visited, ControlFlow::Continue(()));
            assert_eq!(
                requested,
                [(stable.clone().into_boxed_slice(), Some(Some(2_u32.encode())))]
            );
        }
        // `:code` changes from the first history point, after its snapshot at the bootstrap block.
        let mut rows = history
            .scan(&Kind::Storage(file::Storage::Changes(code.clone())), 4094..=4095, 0)
            .unwrap();
        let mut admission = crate::admission();
        let output = parking_lot::Mutex::new(crate::admission());
        let mut replayed = Vec::new();
        while let Some(page) = rows
            .read_with(
                &mut admission,
                &|bytes| output.lock().resize(bytes).map_err(StoreError::from),
                None,
            )
            .unwrap()
        {
            replayed.extend(page);
        }
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].block, 4094);
        assert_eq!(file::storage(replayed[0].payload()).unwrap().unwrap().bytes, new);
        assert_eq!(rows.reads().next().is_some(), closed);
        // The first history point's body is available, open or closed.
        for shukuzo_store::availability::Row { available, at: _, absent: _ } in
            &history.rows(&extrinsics, 4094..=4094, None).unwrap()
        {
            assert!(available.contains(&Entry::Extrinsics), "{closed}");
        }
    };
    check(false);
    assert_eq!(crate::code::close(&store).unwrap(), Some(4095..=4095));
    check(true);
    let changes = store.changes(&Kind::Storage(file::Storage::Changes(code)), 4094).unwrap();
    assert_eq!(
        written(crate::code::raw_batches(&changes).unwrap().into_iter().map(Ok)),
        [(4094, Some(new.clone()))]
    );
    let executing = store.code_at(&head, CallContext::Onchain).unwrap();
    assert_eq!(executing.at().0, 4094);
}
