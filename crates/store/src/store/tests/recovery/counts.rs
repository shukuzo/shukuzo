use std::io::{self, Write as _};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_state_machine::Backend as _;

use crate::Store;
use crate::store::backend::tests::Signed;

fn key() -> Vec<u8> {
    [[0x42; 32].as_slice(), &[0]].concat()
}

fn held(blocks: u32) -> (tempfile::TempDir, Signed, Arc<Store>, Vec<Header>) {
    let mut chain = Signed::bootstrapped(vec![(None, vec![(key(), Some(vec![0; 64]))])]);
    chain.blocks_per_file = 4096;
    chain.headers[0].number = 31;
    let directory = tempfile::tempdir().unwrap();
    let store = chain.open(directory.path(), None);
    store.close_all().unwrap();
    let mut parent = chain.headers[0].clone();
    let headers = (1..=blocks)
        .map(|number| {
            let (header, changes) =
                chain.child(&store, &parent, (&key(), number.to_le_bytes().repeat(16)), &[]);
            crate::store::backend::tests::import(
                &store,
                &header,
                changes,
                Vec::new(),
                NewBlockState::Best,
            )
            .unwrap();
            parent = header.clone();
            header
        })
        .collect();
    (directory, chain, store, headers)
}

#[test]
fn changes_decode_borrows_the_buffered_row() {
    let main = vec![(key(), Some(vec![7; 64]))];
    let changes = crate::changes::Changes::new(
        32,
        sp_storage::StateVersion::V1,
        main.clone(),
        Vec::new(),
        Vec::new(),
    )
    .unwrap();
    let buffer = zstd::zstd_safe::DCtx::in_size();
    let mut samples = Vec::new();
    for outer in [sp_storage::StateVersion::V0, sp_storage::StateVersion::V1] {
        let frame = crate::changes::row(outer, &changes).unwrap();
        let expected = zstd::stream::decode_all(frame.as_slice()).unwrap();
        let known = zstd::bulk::compress(&expected, zstd::DEFAULT_COMPRESSION_LEVEL).unwrap();
        for (content_size, frame) in [(false, frame), (true, known)] {
            let ((version, decoded), peak, allocations) =
                crate::tests::allocated_sizes([buffer], || {
                    crate::changes::Changes::read(&frame).unwrap()
                });
            let bound = expected.len().next_power_of_two() + 4 * size_of::<u32>();
            writeln!(
                io::stdout().lock(),
                "changes_decode outer={outer:?} content_size={content_size} frame_bytes={} encoded_bytes={} buffer_bytes={buffer} buffer_allocations={allocations:?} call_peak={peak} bound={bound}",
                frame.len(), expected.len(),
            )
            .unwrap();
            assert_eq!(version, outer);
            assert_eq!(decoded.encoded(), &expected[outer.encoded_size()..]);
            assert_eq!(decoded.parts(), (main.clone(), Vec::new(), Vec::new()));
            samples.push((outer, content_size, peak, allocations, bound));
        }
    }
    for (outer, content_size, peak, allocations, bound) in samples {
        assert_eq!(allocations, [0], "{outer:?}, content_size={content_size}");
        assert!(peak <= bound, "{outer:?}, content_size={content_size}: {peak} > {bound}");
    }
}

#[test]
fn recovery_heap_stays_within_its_limit() {
    let pool = Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let mut samples = Vec::new();
    for finalized in [false, true] {
        let limits =
            if finalized { [563_523, 615_758, 1_062_490] } else { [584_742, 648_083, 1_200_656] };
        for (blocks, limit) in [16, 64, 256].into_iter().zip(limits) {
            let (directory, chain, store, headers) = held(blocks);
            if finalized {
                crate::store::backend::tests::finalize(
                    &store,
                    &headers.iter().collect::<Vec<_>>(),
                    chain.justify(headers.last().unwrap()),
                    Vec::new(),
                )
                .unwrap();
            } else {
                let _writing = store.core.writing.lock();
                store.core.flush().unwrap();
            }
            let info = store.info();
            let leaves = store.leaves().unwrap();
            drop(store);
            let request = chain.chain();
            let (store, peak) = pool.install(|| {
                crate::tests::allocated(|| {
                    Store::open_existing(
                        directory.path(),
                        request,
                        crate::Resources {
                            effects: crate::sync::testing::observed,
                            budgets: crate::Budgets { cache_bytes: 64 << 20 },
                            hasher: crate::SeedableRandomState::fixed(),
                        },
                    )
                    .unwrap()
                })
            });
            writeln!(
                io::stdout().lock(),
                "recovery finalized={finalized} blocks={blocks} call_peak={peak}",
            )
            .unwrap();
            assert_eq!(store.info().best_hash, info.best_hash);
            assert_eq!(store.info().finalized_hash, info.finalized_hash);
            assert_eq!(store.leaves().unwrap(), leaves);
            for (index, header) in headers.iter().enumerate() {
                let state = store.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
                assert_eq!(*state.root(), header.state_root);
                assert_eq!(
                    state.storage(&key()).unwrap(),
                    Some(((index + 1) as u32).to_le_bytes().repeat(16)),
                );
                assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
                assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()));
            }
            samples.push((finalized, blocks, peak, limit));
        }
    }
    for (finalized, blocks, peak, limit) in samples {
        assert!(peak <= limit, "finalized={finalized}, blocks={blocks}: {peak} > {limit}");
    }
}

#[test]
fn recovery_preserves_import_order_across_height_order() {
    let (directory, chain, store, _) = held(0);
    let parent = &chain.headers[0];
    let mut siblings = (1..=3)
        .map(|value| chain.child(&store, parent, (&key(), vec![value; 64]), &[]))
        .collect::<Vec<_>>();
    siblings.sort_unstable_by_key(|(header, _)| core::cmp::Reverse(header.hash()));
    let mut headers = Vec::new();
    for (index, (header, changes)) in siblings.into_iter().enumerate() {
        crate::store::backend::tests::import(
            &store,
            &header,
            changes,
            Vec::new(),
            NewBlockState::Best,
        )
        .unwrap();
        let mut parent = header.clone();
        headers.push(header);
        if index < 2 {
            for height in 0..2 {
                let (header, changes) = chain.child(
                    &store,
                    &parent,
                    (&key(), vec![10 + index as u8 * 2 + height; 64]),
                    &[],
                );
                crate::store::backend::tests::import(
                    &store,
                    &header,
                    changes,
                    Vec::new(),
                    NewBlockState::Best,
                )
                .unwrap();
                parent = header.clone();
                headers.push(header);
            }
        }
    }
    let info = store.info();
    let leaves = store.leaves().unwrap();
    let children = store.tree.read().children(&chain.headers[0].hash());
    let orders = headers
        .iter()
        .map(|header| store.tree.read().get(&header.hash()).unwrap().order)
        .collect::<Vec<_>>();
    assert!(headers.windows(2).any(|pair| pair[1].number < pair[0].number));
    assert_eq!(orders, (1..=headers.len() as u64).collect::<Vec<_>>());
    let values = headers
        .iter()
        .map(|header| {
            store
                .state_at(header.hash(), TrieCacheContext::Untrusted)
                .unwrap()
                .storage(&key())
                .unwrap()
        })
        .collect::<Vec<_>>();
    {
        let _writing = store.core.writing.lock();
        store.core.flush().unwrap();
    }
    drop(store);
    let store = chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default());
    assert_eq!(store.info().best_hash, info.best_hash);
    assert_eq!(store.leaves().unwrap(), leaves);
    assert_eq!(store.tree.read().children(&chain.headers[0].hash()), children);
    for ((header, order), value) in headers.iter().zip(&orders).zip(values) {
        assert_eq!(store.tree.read().get(&header.hash()).unwrap().order, *order);
        assert_eq!(
            store
                .state_at(header.hash(), TrieCacheContext::Untrusted)
                .unwrap()
                .storage(&key())
                .unwrap(),
            value
        );
    }
    let (next, changes) = chain.child(&store, parent, (&key(), vec![99; 64]), &[]);
    crate::store::backend::tests::import(&store, &next, changes, Vec::new(), NewBlockState::Best)
        .unwrap();
    assert_eq!(
        store.tree.read().get(&next.hash()).unwrap().order,
        orders.iter().max().unwrap() + 1
    );
    let mut expected = children;
    expected.push(next.hash());
    assert_eq!(store.tree.read().children(&parent.hash()), expected);
}
