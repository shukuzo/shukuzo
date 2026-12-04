//! The close's application of its range to the state database: one flushed transaction writes each
//! key of the range's key index once, with its last version in the range, and each branch row the
//! range's node files changed once, so the drain writes only its segment.

use crate::file::{Kind, Storage};
use crate::store::counts::Presence;
use crate::store::view::{APPLIED, View};
use crate::{Store, StoreError};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_storage::ChildInfo;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The publication through which the close of the range ending at `end` reads: `published` with
/// the state database's snapshot after the range, which the close's record alone installs, so
/// every reader keeps the previous view and the range's key index until then. The range is
/// applied first unless the state database already holds it, as after an interrupted close or a
/// close that prepares again.
pub(crate) fn applied(
    store: &Store,
    published: &crate::store::Committed,
    end: u32,
    hash: &H256,
) -> Result<Arc<crate::store::Committed>, StoreError> {
    let mut view = View::new(&store.core().state)?;
    if view.applied < end {
        drop(view);
        apply(store, published, end, hash)?;
        view = View::new(&store.core().state)?;
    }
    store.core().viewing(&published.published, Arc::new(view))
}

/// Applies the range ending at `end` in one flushed transaction: each key its key index holds
/// takes its last version in the range, written at that version's block with the range among its
/// ranges, and the live counts follow the rows; the range's node files apply their branch
/// deltas; `applied` names `end`.
fn apply(
    store: &Store,
    published: &crate::store::Committed,
    end: u32,
    hash: &H256,
) -> Result<(), StoreError> {
    let write = store.core().state.begin_write()?;
    fill(store, published, &write, end)?;
    let _ = write.open_table(APPLIED)?.insert((), (end, hash.0))?;
    crate::sync::commit(write, &store.core().state_writes)
}

/// Writes the range ending at `end` into the tables of `write`.
fn fill(
    store: &Store,
    published: &crate::store::Committed,
    write: &redb::WriteTransaction,
    end: u32,
) -> Result<(), StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let first = end / blocks_per_file * blocks_per_file;
    let range = end / blocks_per_file;
    let chain = store.chain().genesis_hash();
    let mut state = write.open_table(crate::state::STATE)?;
    let mut children = write.open_table(crate::state::CHILDREN)?;
    let mut live = write.open_table(crate::store::counts::LIVE)?;
    if let Some(index) = published.published.indexes.get(&first) {
        for (entry, keys) in index.entries() {
            let child = match entry {
                Entry::Main(_) => None,
                Entry::Child(child) => Some(ChildInfo::new_default(child).prefixed_storage_key()),
                // reason: only main and child segments derive the keys an index holds
                // (`point::derive`).
                Entry::Extrinsics | Entry::Index(_) => {
                    unreachable!("a key index holds main and child entries")
                }
            };
            let kind = Kind::Storage(Storage::Changes(entry.clone()));
            let mut readers = BTreeMap::new();
            for (key, places) in keys.iter() {
                // reason: an index holds a key only with a place.
                let place = places.last().expect("an indexed key's place");
                let pages = reader(&mut readers, published, &chain, &kind, place.segment)?;
                let selected = match place.array {
                    Some(array) => pages.select_array(array, place.last)?,
                    None => pages.select_at(place.at, place.last)?,
                };
                let selected = selected.ok_or(StoreError::MissingVersion { block: place.first })?;
                let row: crate::file::Row =
                    pages.row(key, &selected, key.len() + selected.payload())?;
                let value = crate::file::storage(row.payload())?;
                let child = child.as_ref().map(|child| child.as_slice());
                let block = selected.block();
                let before =
                    write_key(&mut state, &mut children, child, key, value.as_ref(), block, range)?;
                crate::store::counts::changed(
                    &mut live,
                    entry,
                    Presence::from(before),
                    Presence::from(value.is_some()),
                )?;
            }
        }
    }
    if let Some(nodes) = published.published.nodes.get(&first) {
        let mut branches = write.open_table(crate::nodes::branches::BRANCHES)?;
        crate::nodes::file::apply(nodes, &mut branches)?;
    }
    Ok(())
}

/// Writes `value` of `key` into the main table, or into the table of `child` when it names one.
/// The version is `block`'s, written from file range `range`. Returns whether the key held a
/// value before.
fn write_key(
    state: &mut redb::Table<'_, &'static [u8], crate::state::flat::Row<'static>>,
    children: &mut redb::Table<
        '_,
        (&'static [u8], &'static [u8]),
        crate::state::flat::Row<'static>,
    >,
    child: Option<&[u8]>,
    key: &[u8],
    value: Option<&StorageBytes<&[u8]>>,
    block: u32,
    range: u32,
) -> Result<bool, StoreError> {
    match child {
        None => crate::state::flat::write(state, &key, value, block, range),
        Some(child) => crate::state::flat::write(children, &(child, key), value, block, range),
    }
}

/// The reader of the segment starting at block `segment` that `readers` holds, opened first when
/// it holds none.
fn reader<'readers, 'published>(
    readers: &'readers mut BTreeMap<u32, crate::file::raw::Pages<'published>>,
    published: &'published crate::store::Committed,
    chain: &H256,
    kind: &Kind,
    segment: u32,
) -> Result<&'readers mut crate::file::raw::Pages<'published>, StoreError> {
    match readers.entry(segment) {
        std::collections::btree_map::Entry::Occupied(held) => Ok(held.into_mut()),
        std::collections::btree_map::Entry::Vacant(vacant) => {
            Ok(vacant.insert(pages(published, chain, kind, segment)?))
        }
    }
}

/// A reader of the segment of `kind` starting at block `segment`, from the file the catalogue
/// holds.
fn pages<'published>(
    published: &'published crate::store::Committed,
    chain: &H256,
    kind: &Kind,
    segment: u32,
) -> Result<crate::file::raw::Pages<'published>, StoreError> {
    let file = (kind.clone(), segment);
    let Some(kept) = published.published.catalogue.get(&file) else {
        return Err(StoreError::MissingSegment { block: segment });
    };
    let pin = kept.held(chain, kind);
    let bytes = pin.read_bytes()?;
    pin.into_raw(bytes)
}

#[cfg(test)]
mod tests {
    use crate::store::Site;
    use crate::store::drain::tests::{History, drain_frozen};
    use crate::store::view::View;
    use core::time::Duration;
    use redb::ReadableDatabase as _;
    use sc_client_api::backend::TrieCacheContext;
    use sp_state_machine::backend::AsTrieBackend as _;
    use sp_state_machine::{Backend as _, IterArgs, StorageCollection};
    use sp_storage::ChildInfo;
    use std::sync::{Arc, mpsc};

    /// Blocks per file range: two generations each.
    const N: u32 = 64;

    /// Block `number`'s writes: `n` at every block, 32 keys at 66 of which 110 changes eight and
    /// deletes four, `k` at 70 and 100 and deleted at 120, the child key `x` at 80 and 115 and
    /// `late` at 128, so the closing range 64..=127 changes values, leaves and branches in both
    /// its generations and the next range changes more.
    fn writes(
        number: u32,
        child: &ChildInfo,
    ) -> (StorageCollection, Vec<(ChildInfo, StorageCollection)>) {
        let mut main = vec![(b"n".to_vec(), Some(number.to_le_bytes().repeat(10)))];
        match number {
            66 => main.extend((0u8..32).map(|index| (vec![0x77, index], Some(vec![index; 40])))),
            70 | 100 => main.push((b"k".to_vec(), Some(vec![number as u8; 40]))),
            110 => main.extend((0u8..12).map(|index| {
                (vec![0x77, index], if index >= 4 { Some(vec![!index; 40]) } else { None })
            })),
            120 => main.push((b"k".to_vec(), None)),
            128 => main.push((b"late".to_vec(), Some(vec![1; 40]))),
            _ => {}
        }
        main.sort();
        let children = match number {
            80 | 115 => {
                vec![(child.clone(), vec![(b"x".to_vec(), Some(number.to_le_bytes().repeat(10)))])]
            }
            _ => Vec::new(),
        };
        (main, children)
    }

    /// Reads every committed block's keys as the SDK state holds them, and the whole main and
    /// child tries of the drained and held states, every node from the store.
    fn check(history: &History, keys: &[Vec<u8>], child: &ChildInfo, step: &str) {
        history.verify(keys, &[(child.clone(), b"x".to_vec())]);
        for (header, expected) in &history.states {
            if header.number < 2 * N - 1 {
                continue;
            }
            let state = sc_client_api::backend::Backend::state_at(
                &*history.store,
                header.hash(),
                TrieCacheContext::Untrusted,
            )
            .unwrap()
            .uncached();
            for child_info in [None, Some(child.clone())] {
                let mut arguments = IterArgs::default();
                arguments.child_info = child_info.clone();
                let actual = state
                    .as_trie_backend()
                    .pairs(arguments)
                    .unwrap()
                    .map(Result::unwrap)
                    .collect::<Vec<_>>();
                let mut arguments = IterArgs::default();
                arguments.child_info = child_info;
                let sdk =
                    expected.pairs(arguments).unwrap().map(Result::unwrap).collect::<Vec<_>>();
                assert_eq!(actual, sdk, "{step}: block {}", header.number);
            }
        }
    }

    /// A read at every block, before the closing range, inside it and after it, is correct at
    /// every step of the range's close, and the drained and held states read their whole tries:
    /// as the close starts, once it has applied the range to the state database, once its files
    /// are written, once its record installs and once it returns. No publication holds the
    /// applied range before the record, and a block imported at each step commits while the
    /// close waits there.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the closing and importing threads and joins each before it returns"
    )]
    fn reads_are_correct_at_every_step_of_a_close() {
        let child = ChildInfo::new_default(b"applied");
        let mut history = History::new(
            N,
            vec![
                (None, vec![(b"early".to_vec(), Some(vec![0; 40]))]),
                (Some(child.clone()), vec![(b"x".to_vec(), Some(vec![9; 40]))]),
            ],
        );
        // reason: block 2N - 1 ends the range and freezes its second generation; a commit past it
        // would wait for the drain of the two frozen generations.
        for number in N..2 * N {
            let (main, children) = writes(number, &child);
            let _ = history.commit(main, children);
        }
        let blocks_per_file = history.store.chain().blocks_per_file();
        let boundary = |history: &History| {
            crate::close::boundary(&history.store.core().db.begin_read().unwrap(), blocks_per_file)
                .unwrap()
        };
        while let Some(crate::file::Range::Snapshot(_)) = boundary(&history) {
            let _ = history.store.close().unwrap();
        }
        drain_frozen(&history.store);
        assert_eq!(history.store.core().published.load().published.drained(), 2 * N - 1);
        // reason: the first range after the bootstrap starts after its history head.
        assert!(matches!(
            boundary(&history),
            Some(crate::file::Range::Changes(blocks)) if *blocks.end() == 2 * N - 1
        ));
        let keys = [b"n".as_slice(), b"k", b"late", b"early"]
            .into_iter()
            .map(<[u8]>::to_vec)
            .chain((0u8..32).map(|index| vec![0x77, index]))
            .collect::<Vec<_>>();
        let nodes = |history: &History| {
            [N, N + 32].map(|first| {
                crate::nodes::file::path(&history.store.core().directory, first).exists()
            })
        };
        assert_eq!(nodes(&history), [true; 2]);
        let steps = [Site::Close, Site::Applied, Site::Written, Site::Recorded];
        let (entered, reached) = mpsc::sync_channel(0);
        let (release, released) = mpsc::sync_channel::<()>(0);
        let released = Arc::new(parking_lot::Mutex::new(released));
        for site in steps {
            let (entered, released) = (entered.clone(), Arc::clone(&released));
            history.store.inject(site, move || {
                entered.send(site).unwrap();
                released.lock().recv().unwrap();
            });
        }
        drop(entered);
        let store = Arc::clone(&history.store);
        let closing = std::thread::spawn(move || store.close());
        for (number, step) in (2 * N..).zip(steps) {
            let site = reached
                .recv_timeout(Duration::from_secs(120))
                .expect("the close reaches each step");
            assert_eq!(site, step);
            let installed = history.store.core().published.load().published.view.applied;
            let applied = View::new(&history.store.core().state).unwrap().applied;
            let expected = match site {
                Site::Close => (N - 1, N - 1),
                Site::Applied | Site::Written => (N - 1, 2 * N - 1),
                Site::Recorded => (2 * N - 1, 2 * N - 1),
                // reason: the test arms only the close's steps.
                Site::Slot | Site::Unlink | Site::Read => {
                    unreachable!("only the close's steps are armed")
                }
            };
            assert_eq!(
                (installed, applied),
                expected,
                "{site:?}: the installed and the state database's applied range"
            );
            assert_eq!(nodes(&history), [true; 2], "{site:?}");
            check(&history, &keys, &child, &format!("{site:?}"));
            // reason: the import runs beside the waiting close; a wait holds it past the
            // deadline, which fails the test before the close is released.
            let (main, children) = writes(number, &child);
            let (done, committed) = mpsc::sync_channel(1);
            let importing = std::thread::spawn(move || {
                let _ = history.commit(main, children);
                done.send(()).unwrap();
                history
            });
            assert!(
                committed.recv_timeout(Duration::from_secs(60)).is_ok(),
                "the import at {site:?} waited for the close"
            );
            release.send(()).unwrap();
            history = importing.join().unwrap();
        }
        assert_eq!(
            closing.join().unwrap().unwrap().map(|blocks| *blocks.end()),
            Some(2 * N - 1),
            "the close closes the range"
        );
        assert_eq!(history.store.core().published.load().published.view.applied, 2 * N - 1);
        assert_eq!(nodes(&history), [false; 2], "the close deletes its node files");
        check(&history, &keys, &child, "closed");
    }

    /// A close whose apply commits and whose file write then fails leaves its range open, and a
    /// pruning pass after it in the same process, which commits the state database and installs
    /// its snapshot, publishes the applied range the last close recorded: the range keeps its
    /// key index and no publication names it applied until its close records it.
    #[test]
    fn a_failed_close_leaves_its_range_unapplied_to_a_later_pruning() {
        let mut history =
            History::kept(N, vec![(None, vec![(b"early".to_vec(), Some(vec![0; 40]))])], Some(N));
        let store = Arc::clone(&history.store);
        let blocks_per_file = store.chain().blocks_per_file();
        let keys = [b"n".as_slice(), b"early"].map(<[u8]>::to_vec);
        for range in 1..=3 {
            // reason: the range's last block freezes its second generation; a commit past it
            // would wait for the drain of the two frozen generations.
            for number in range * N..(range + 1) * N {
                let _ = history.commit(
                    vec![(b"n".to_vec(), Some(number.to_le_bytes().repeat(10)))],
                    Vec::new(),
                );
            }
            while let Some(crate::file::Range::Snapshot(_)) =
                crate::close::boundary(&store.core().db.begin_read().unwrap(), blocks_per_file)
                    .unwrap()
            {
                let _ = store.close().unwrap();
            }
            drain_frozen(&store);
            if range < 3 {
                assert_eq!(
                    store.close().unwrap().map(|blocks| *blocks.end()),
                    Some((range + 1) * N - 1)
                );
                let _ = store.prune().unwrap();
            }
        }
        let (open, recorded) = (3 * N, 3 * N - 1 + N);
        let applied = |store: &crate::Store| {
            (
                store.core().published.load().published.view.applied,
                View::new(&store.core().state).unwrap().applied,
            )
        };
        assert_eq!(applied(&store), (open - 1, open - 1));
        // reason: the close's files are written under `pending`, which a file in its place
        // refuses.
        let pending = store.core().directory.join("pending");
        let blocked = pending.clone();
        store.inject(Site::Applied, move || {
            if blocked.exists() {
                std::fs::remove_dir_all(&blocked).unwrap();
            }
            std::fs::write(&blocked, b"").unwrap();
        });
        assert!(store.close().is_err(), "the close's file write fails");
        std::fs::remove_file(&pending).unwrap();
        assert_eq!(
            applied(&store),
            (open - 1, recorded),
            "the failed close applied its range without recording it"
        );
        let pruned = |store: &crate::Store| {
            store
                .core()
                .published
                .load()
                .published
                .catalogue
                .iter()
                .filter(|((kind, _), _)| {
                    matches!(
                        kind,
                        crate::file::Kind::Storage(crate::file::Storage::Changes(
                            shukuzo_core::merkle::Entry::Main(_)
                        ))
                    )
                })
                .count()
        };
        let held = pruned(&store);
        let window = store.prune().unwrap().expect("the pruning window");
        assert!(pruned(&store) < held, "the pass prunes a changes file");
        history.states.retain(|(header, _)| header.number >= window);
        let published = store.core().published.load();
        assert_eq!(
            (published.published.view.applied, published.published.indexes.contains_key(&open)),
            (open - 1, true),
            "the pruning publishes the recorded applied range beside the open range's key index"
        );
        drop(published);
        history.verify(&keys, &[]);
        assert_eq!(store.close().unwrap().map(|blocks| *blocks.end()), Some(recorded));
        assert_eq!(applied(&store), (recorded, recorded));
        history.verify(&keys, &[]);
    }

    /// An open after a close that applied its range and stopped before recording it states the
    /// close it finishes, after recovery and before the store serves.
    #[test]
    fn an_open_states_the_close_it_finishes() {
        let mut history =
            History::kept(N, vec![(None, vec![(b"early".to_vec(), Some(vec![0; 40]))])], Some(N));
        let store = Arc::clone(&history.store);
        let blocks_per_file = store.chain().blocks_per_file();
        for number in N..2 * N {
            let _ = history
                .commit(vec![(b"n".to_vec(), Some(number.to_le_bytes().repeat(10)))], Vec::new());
        }
        while let Some(crate::file::Range::Snapshot(_)) =
            crate::close::boundary(&store.core().db.begin_read().unwrap(), blocks_per_file).unwrap()
        {
            let _ = store.close().unwrap();
        }
        drain_frozen(&store);
        // reason: the close's files are written under `pending`, which a file in its place
        // refuses.
        let pending = store.core().directory.join("pending");
        let blocked = pending.clone();
        store.inject(Site::Applied, move || {
            if blocked.exists() {
                std::fs::remove_dir_all(&blocked).unwrap();
            }
            std::fs::write(&blocked, b"").unwrap();
        });
        assert!(store.close().is_err(), "the close's file write fails");
        std::fs::remove_file(&pending).unwrap();
        assert_eq!(View::new(&store.core().state).unwrap().applied, 2 * N - 1);
        let path = store.core().directory.clone();
        let History { store: held, states: _, chain, sdk: _, authorities: _, _directory: _kept } =
            history;
        drop((store, held));
        let pruning = crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(N),
            blocks: core::num::NonZeroU32::new(N),
        };
        let (reopened, stated) =
            crate::store::tests::opened_stating(&path, chain.chain(), &pruning);
        assert!(
            matches!(
                stated.as_slice(),
                [crate::Settling::Recovering, crate::Settling::Closing(blocks)]
                    if *blocks.end() == 2 * N - 1
            ),
            "{stated:?}"
        );
        assert_eq!(reopened.core().published.load().published.view.applied, 2 * N - 1);
    }

    /// The writes of three file ranges whose blocks each rewrite 16 of 4096 keys with hashed
    /// values, a quarter of the keys per range, counted per range: a drain writes no page of the
    /// state database and one node file per generation, synchronized once; the close commits the
    /// state database once, flushed, as one two-phase commit, whose syncs are redb's two plus one
    /// per file growth. The state database's allocated pages stay within twice its tables' pages;
    /// its file length, which redb doubles below one full region, is printed beside them. The
    /// bytes per block of each file kind, and of the node files by node kind, are printed against
    /// a bound of 0.9 MB per block.
    #[test]
    fn ranges_write_the_state_database_once() {
        use std::collections::BTreeMap;
        const KEYS: u32 = 4096;
        // reason: a range rewriting every key keeps the pages of its previous copy until the next
        // commit frees them, twice the tables by itself.
        const WRITTEN: u32 = 16;
        const RANGES: u32 = 3;
        let key = |index: u32| [[0x55; 32].as_slice(), &index.to_be_bytes()].concat();
        let value =
            |index: u32, block: u32| [index.to_le_bytes(), block.to_le_bytes()].concat().repeat(5);
        let mut history = History::new(
            N,
            vec![(None, (0..KEYS).map(|index| (key(index), Some(value(index, 0)))).collect())],
        );
        let store = Arc::clone(&history.store);
        let blocks_per_file = store.chain().blocks_per_file();
        let (writes, state) = (&store.core().writes, &store.core().state_writes);
        // State database bytes, flushed and unflushed commits and syncs; node file bytes and
        // syncs; chain database bytes; history file bytes.
        let counted = || {
            [
                state.database_bytes.get(),
                state.flushed.get(),
                state.unflushed.get(),
                state.database_syncs.get(),
                writes.node_bytes.get(),
                writes.node_syncs.get(),
                writes.database_bytes.get(),
                writes.history_bytes.get(),
            ]
        };
        let mut kinds = BTreeMap::<&str, u64>::new();
        let mut totals = [0_u64; 8];
        let mut syncs = Vec::new();
        let mut number = N;
        for range in 1..=RANGES {
            let first = range * N;
            let started = counted();
            // reason: the range's last block freezes its second generation; a commit past it
            // would wait for the drain of the two frozen generations.
            while number < first + N {
                let main = (0..WRITTEN)
                    .map(|offset| {
                        let index = (number * WRITTEN + offset) % KEYS;
                        (key(index), Some(value(index, number)))
                    })
                    .collect();
                let _ = history.commit(main, Vec::new());
                let held = history.states.len() - 1;
                let _ = history.states.drain(..held);
                number += 1;
            }
            while let Some(crate::file::Range::Snapshot(_)) =
                crate::close::boundary(&store.core().db.begin_read().unwrap(), blocks_per_file)
                    .unwrap()
            {
                let _ = store.close().unwrap();
            }
            let before = counted();
            drain_frozen(&store);
            assert_eq!(store.core().published.load().published.drained(), first + N - 1);
            let drained = counted();
            assert_eq!(
                drained[..4],
                before[..4],
                "range {range}: a drain writes no page of the state database"
            );
            assert_eq!(
                drained[5] - before[5],
                2,
                "range {range}: one synchronized node file per generation"
            );
            for generation in [first, first + 32] {
                let bytes =
                    std::fs::read(crate::nodes::file::path(&store.core().directory, generation))
                        .unwrap();
                for (kind, size) in crate::nodes::file::tests::kinds(&bytes) {
                    *kinds.entry(kind).or_default() += size;
                }
            }
            // reason: the first range after the bootstrap starts after its history head.
            assert_eq!(store.close().unwrap().map(|blocks| *blocks.end()), Some(first + N - 1));
            let closed = counted();
            assert_eq!(
                [closed[1] - drained[1], closed[2] - drained[2]],
                [1, 0],
                "range {range}: one flushed commit of the state database"
            );
            syncs.push(closed[3] - drained[3]);
            for (total, (closed, started)) in totals.iter_mut().zip(closed.iter().zip(&started)) {
                *total += closed - started;
            }
        }
        let length =
            std::fs::metadata(store.core().directory.join(crate::store::view::FILE)).unwrap().len();
        let write = store.core().state.begin_write().unwrap();
        let stats = write.stats().unwrap();
        write.abort().unwrap();
        let page = stats.page_size() as u64;
        let pages = (stats.leaf_pages() + stats.branch_pages()) * page;
        let allocated = stats.allocated_pages() * page;
        let blocks = u64::from(number - N);
        let per_block = |bytes: u64| bytes / blocks;
        println!(
            "per block over {blocks} blocks: state database syncs per close {syncs:?}, state database {} B, node files {} B, chain database {} B, history files {} B; node files by kind per block {:?}; state database file {length} B, allocated pages {allocated} B, tables' pages {pages} B",
            per_block(totals[0]),
            per_block(totals[4]),
            per_block(totals[6]),
            per_block(totals[7]),
            kinds
                .iter()
                .map(|(kind, bytes)| (*kind, per_block(*bytes)))
                .collect::<BTreeMap<_, _>>(),
        );
        assert!(
            allocated <= 2 * pages,
            "state database pages {allocated} B beyond twice its tables' {pages} B"
        );
        assert!(
            per_block(totals[0] + totals[4] + totals[6] + totals[7]) <= 900_000,
            "at most 0.9 MB per block"
        );
    }
}
