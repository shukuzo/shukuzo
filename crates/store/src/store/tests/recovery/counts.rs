use std::io::{self, Write as _};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_state_machine::Backend as _;

use crate::Store;
use crate::store::backend::tests::{Signed, finalize, import};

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
            import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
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
    let closing = Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let mut samples = Vec::new();
    for finalized in [false, true] {
        let limits =
            if finalized { [563_523, 615_758, 1_062_490] } else { [584_742, 648_083, 1_180_504] };
        for (blocks, limit) in [16, 64, 256].into_iter().zip(limits) {
            let (directory, chain, store, headers) = held(blocks);
            if finalized {
                finalize(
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
                        Vec::new(),
                        crate::Resources {
                            pools: crate::Pools {
                                state: Arc::clone(&pool),
                                closing: Arc::clone(&closing),
                                sync: crate::sync::testing::observed,
                            },
                            budgets: crate::Budgets {
                                cache_bytes: 64 << 20,
                                open_files: crate::store::tests::OPEN_FILES,
                            },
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
fn finality_preserves_transition_owners() {
    for blocks in [16, 64, 256] {
        let (_directory, chain, store, headers) = held(blocks);
        let payloads = {
            let tree = store.tree.read();
            headers
                .iter()
                .map(|header| {
                    let block = tree.get(&header.hash()).unwrap();
                    Arc::downgrade(&block.state.as_ref().unwrap().0.changes)
                })
                .collect::<Vec<_>>()
        };
        let published = store.core.published.load_full();
        let updates = store.core.root_updates[0].load(core::sync::atomic::Ordering::Relaxed);
        let route = headers.iter().collect::<Vec<_>>();
        let proof = chain.justify(headers.last().unwrap());
        let flushes = store.core.writes.flushed.get();
        let reading = crate::tests::journals::Reading::new();
        let (_, peak) = crate::tests::allocated(|| {
            finalize(&store, &route, proof, Vec::new()).unwrap();
        });
        let journals = reading.counts();
        drop(reading);
        let committed = store.core.published.load_full();
        let generations = store.overlay.read().generations.len();
        let handles = store
            .overlay
            .read()
            .generations
            .iter()
            .flat_map(|crate::store::LiveGeneration { ordinal: _, blocks: _, generation }| {
                generation.handles()
            })
            .collect::<Vec<_>>();
        let inventory_replaced = published.published.merkle.elements().as_ptr()
            != committed.published.merkle.elements().as_ptr();
        writeln!(
            io::stdout().lock(),
            "finality blocks={blocks} payloads={} generations={generations} handles={} inventory_rows={} inventory_replaced={inventory_replaced} publications={} root_updates={} flushes={} reloads={} reload_bytes={} call_peak={peak}",
            payloads.len(), handles.len(), committed.published.merkle.elements().len(),
            committed.commit - published.commit,
            store.core.root_updates[0].load(core::sync::atomic::Ordering::Relaxed) - updates,
            store.core.writes.flushed.get() - flushes, journals.peak, journals.peak_bytes,
        )
        .unwrap();
        assert_eq!(committed.commit, published.commit + 1);
        assert_eq!(store.core.writes.flushed.get(), flushes + 1);
        assert_eq!(journals.peak, 0);
        assert_eq!(handles.len(), payloads.len());
        assert_eq!(store.tree.read().len(), 0);
        assert_eq!(store.core.root_updates[0].load(core::sync::atomic::Ordering::Relaxed), updates);
        for (handle, payload) in handles.iter().zip(&payloads) {
            assert!(Arc::ptr_eq(&handle.payload().unwrap(), &payload.upgrade().unwrap()));
        }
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
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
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
                import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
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
    import(&store, &next, changes, Vec::new(), NewBlockState::Best).unwrap();
    assert_eq!(
        store.tree.read().get(&next.hash()).unwrap().order,
        orders.iter().max().unwrap() + 1
    );
    let mut expected = children;
    expected.push(next.hash());
    assert_eq!(store.tree.read().children(&parent.hash()), expected);
}
