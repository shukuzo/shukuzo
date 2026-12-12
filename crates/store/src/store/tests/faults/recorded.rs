//! Power loss recorded as an image at each synchronization of one fault-free run, before it
//! takes effect, and recovered from a copy while the run waits.

use core::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_blockchain::{Backend as _, HeaderBackend as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::Store;
use crate::file::{self, Kind};
use crate::store::backend::tests::{Signed, finalize, import};
use crate::store::tests::faults::{
    Disk, GAP_SEEDS, Image, PowerLoss, Reference, SEEDS, SplitMix64, closed, gap, intact, open,
    record, restore, rows, settle, step,
};
use crate::store::tests::finalization::snapshot;
use crate::store::tests::recovery::Recovery;
use crate::sync::testing::Observer;

type Sites = BTreeSet<(&'static str, u32, u32)>;
const SITE_SEED: u64 = 1 << 32;

#[derive(Clone, Copy)]
struct Cut {
    seed: u64,
    image_seed: u64,
    random: SplitMix64,
}

fn image(disk: &Arc<Mutex<Disk>>, seed: u64) -> Image {
    let mut disk = disk.lock();
    disk.random = SplitMix64(seed);
    disk.image()
}

/// Adds one explicit image at each reached static site without replacing any original seed.
fn selected(
    cuts: &BTreeMap<u64, Vec<Cut>>,
    seen: &mut Sites,
    call: u64,
    site: &'static core::panic::Location<'static>,
    namespace: u64,
) -> Vec<Cut> {
    let mut selected = match cuts.get(&call) {
        Some(cuts) => cuts.clone(),
        None => Vec::new(),
    };
    if seen.insert((site.file(), site.line(), site.column())) {
        assert!((seen.len() as u64) < SITE_SEED);
        let seed = namespace * SITE_SEED + seen.len() as u64;
        let mut random = SplitMix64(seed);
        let image_seed = random.next();
        selected.push(Cut { seed, image_seed, random });
    }
    selected
}

fn reference(recovery: &Recovery) -> Reference {
    let first = recovery.headers[0].number;

    let reference = shukuzo_test_utils::directory::scratch();
    let power = PowerLoss::new(reference.path());
    let store = open(recovery, &reference.path().join("store")).unwrap();
    recovery.bootstrap(&store).unwrap();
    settle(&store).unwrap();
    let mut expected = BTreeMap::from([(first, snapshot(&store))]);
    let mut written = None;
    for index in 0..recovery.changes.len() {
        step(recovery, &store, index).unwrap();
        let _ = expected.insert(store.head().unwrap().0, snapshot(&store));
        if written.is_none() && store.boundary().unwrap().is_none() && index > 0 {
            written = Some(closed(&store, &store.core.directory));
        }
    }
    let calls = power.calls();
    let written = written.unwrap();
    drop(power);
    let receiving = shukuzo_test_utils::directory::scratch();
    let power = PowerLoss::new(receiving.path());
    let receiver = open(recovery, &receiving.path().join("store")).unwrap();
    let mut accepted = vec![snapshot(&receiver)];
    for index in 0..written.len() {
        record(&receiver, &written, index).unwrap();
        accepted.push(snapshot(&receiver));
    }
    let recordings = power.calls();
    drop(receiver);
    drop(power);
    Reference { calls, recordings, expected, written, accepted }
}

/// For each seed, loses power at a seeded synchronization of creation, import, closing and
/// pruning, and at one of range publication, plus once at the first synchronization of each site. The
/// reopened store references only intact files, equals the fault-free store at its recovered head,
/// and reaches the fault-free end. Then one flipped bit in an open stream refuses opening, and one
/// in a written footer is refused by the kept reader, which range publication repairs.
#[test]
fn store_images_survive_power_loss() {
    let recovery = Arc::new(Recovery::new());
    let reference = Arc::new(reference(&recovery));
    let mut cuts = BTreeMap::<_, Vec<_>>::new();
    for seed in 0..SEEDS {
        let mut random = SplitMix64(seed);
        let image_seed = random.next();
        let call = random.within(1..=reference.calls);
        cuts.entry(call).or_default().push(Cut { seed, image_seed, random });
    }
    let source = shukuzo_test_utils::directory::scratch();
    let mut power = PowerLoss::new(source.path());
    let reached = Arc::new(AtomicU32::new(recovery.headers[0].number));
    let durable = Arc::new(AtomicU32::new(recovery.headers[0].number));
    let outcomes = Arc::new(Mutex::new(BTreeMap::new()));
    let seen = Arc::new(Mutex::new(Sites::new()));
    let capture: Observer = {
        let (disk, durable, reached, seen, outcomes, recovery, reference) = (
            Arc::clone(&power.disk),
            Arc::clone(&durable),
            Arc::clone(&reached),
            Arc::clone(&seen),
            Arc::clone(&outcomes),
            Arc::clone(&recovery),
            Arc::clone(&reference),
        );
        Arc::new(move |file, path, site| {
            if std::thread::panicking() {
                return;
            }
            let captured = {
                let mut disk = disk.lock();
                let call = disk.calls + 1;
                let cuts = selected(&cuts, &mut seen.lock(), call, site, 1);
                let captured = cuts
                    .into_iter()
                    .map(|cut| {
                        disk.random = SplitMix64(cut.image_seed);
                        (cut, disk.image())
                    })
                    .collect::<Vec<_>>();
                disk.observe(file, path, site);
                captured
            };
            for (cut, image) in captured {
                let restored = shukuzo_test_utils::directory::scratch();
                restore(restored.path(), &image);
                let result = reference.recover_import(
                    &recovery,
                    &restored.path().join("store"),
                    cut.seed,
                    cut.random,
                    durable.load(Ordering::SeqCst),
                    reached.load(Ordering::SeqCst),
                );
                assert!(outcomes.lock().insert(cut.seed, result).is_none());
            }
        })
    };
    power.record(capture);
    let mut store = None;
    let driven = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        store = Some(open(&recovery, &source.path().join("store")).unwrap());
        let store = store.as_ref().unwrap();
        recovery.bootstrap(store).unwrap();
        settle(store).unwrap();
        for index in 0..recovery.changes.len() {
            reached.store(recovery.headers[index + 1].number, Ordering::SeqCst);
            step(&recovery, store, index).unwrap();
            if !store.core.unflushed.load(Ordering::SeqCst) {
                durable.store(recovery.headers[index + 1].number, Ordering::SeqCst);
            }
        }
        assert_eq!(power.calls(), reference.calls, "recording changed the import sync schedule");
    }));
    drop(power);
    drop(store);
    if let Err(panic) = driven {
        std::panic::resume_unwind(panic);
    }
    eprintln!("recorded import sites: {:?}", seen.lock());
    let imported = outcomes.lock().clone();
    assert_eq!(
        imported.range(..SEEDS).count() as u64,
        SEEDS,
        "import recovered seeds: {imported:?}"
    );
    assert!(
        imported.range(..SEEDS).any(|(_, (_, lost))| *lost),
        "no power loss lost an unsynchronized commit"
    );

    let mut cuts = BTreeMap::<_, Vec<_>>::new();
    for (&seed, &(mut random, _)) in &imported {
        // These draws follow the original stream selection and corruption, not a fresh seed.
        let image_seed = random.next();
        let call = random.within(1..=reference.recordings);
        cuts.entry(call).or_default().push(Cut { seed, image_seed, random });
    }
    let source = shukuzo_test_utils::directory::scratch();
    let mut power = PowerLoss::new(source.path());
    let reached = Arc::new(AtomicUsize::new(0));
    let checked = Arc::new(Mutex::new(BTreeSet::new()));
    let seen = Arc::new(Mutex::new(Sites::new()));
    let capture: Observer = {
        let (disk, reached, seen, checked, recovery, reference) = (
            Arc::clone(&power.disk),
            Arc::clone(&reached),
            Arc::clone(&seen),
            Arc::clone(&checked),
            Arc::clone(&recovery),
            Arc::clone(&reference),
        );
        Arc::new(move |file, path, site| {
            if std::thread::panicking() {
                return;
            }
            let captured = {
                let mut disk = disk.lock();
                let call = disk.calls + 1;
                let cuts = selected(&cuts, &mut seen.lock(), call, site, 2);
                let captured = cuts
                    .into_iter()
                    .map(|cut| {
                        disk.random = SplitMix64(cut.image_seed);
                        (cut, disk.image())
                    })
                    .collect::<Vec<_>>();
                disk.observe(file, path, site);
                captured
            };
            for (cut, image) in captured {
                let restored = shukuzo_test_utils::directory::scratch();
                restore(restored.path(), &image);
                reference.recover_record(
                    &recovery,
                    &restored.path().join("store"),
                    cut.seed,
                    cut.random,
                    reached.load(Ordering::SeqCst),
                );
                assert!(checked.lock().insert(cut.seed), "duplicate recovered seed {}", cut.seed);
            }
        })
    };
    power.record(capture);
    let mut receiver = None;
    let driven = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        receiver = Some(open(&recovery, &source.path().join("store")).unwrap());
        let receiver = receiver.as_ref().unwrap();
        for index in 0..reference.written.len() {
            reached.store(index + 1, Ordering::SeqCst);
            record(receiver, &reference.written, index).unwrap();
        }
        assert_eq!(
            power.calls(),
            reference.recordings,
            "recording changed the range publication sync schedule"
        );
    }));
    drop(power);
    drop(receiver);
    if let Err(panic) = driven {
        std::panic::resume_unwind(panic);
    }
    assert_eq!(checked.lock().range(..SEEDS).count() as u64, SEEDS);
    for seed in imported.keys() {
        assert!(checked.lock().contains(seed));
    }
    eprintln!("recorded range publication sites: {:?}", seen.lock());
}

/// Reopens only the synchronized names and bytes, then checks both databases independently on
/// the same image, before an ordinary open can finish a close or discard unreferenced files.
#[track_caller]
fn check_import_image(recovery: &Recovery, image: &Image, published: u32, cut: u64) {
    let restored = shukuzo_test_utils::directory::scratch();
    restore(restored.path(), image);
    let store = open(recovery, restored.path()).unwrap();
    let head = store.finalized(None).unwrap().unwrap();
    let number = head.header().number;
    assert!((published..=recovery.headers[2].number).contains(&number), "cut {cut}");
    let entry = Entry::Main(Entry::of(b"short").into_owned());
    for (index, header) in recovery.headers[1..=2].iter().enumerate() {
        let hash = header.hash();
        let held = header.number <= number;
        if header.number == number {
            assert_eq!(head.hash(), hash, "finalized hash at cut {cut}");
        }
        assert_eq!(store.hash(header.number).unwrap(), held.then_some(hash), "cut {cut}");
        assert_eq!(store.body(hash).unwrap(), held.then(Vec::new), "body at cut {cut}");
        assert_eq!(store.have_state_at(hash, header.number), held, "SDK availability at cut {cut}");
        let point = store.require_point(&head, &entry, header.number);
        if held {
            let (top, children, _) = &recovery.changes[index];
            let state = store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
            assert_eq!(state.storage(b"short").unwrap(), top[0].1, "main row at cut {cut}");
            assert_eq!(
                state.child_storage(&recovery.child, b"key").unwrap(),
                children[0].1,
                "child row at cut {cut}"
            );
            let _ = point.unwrap();
        } else {
            assert!(matches!(point, Err(crate::StoreError::MissingHistory { .. })), "cut {cut}");
        }
    }
    drop(store);
    restore(restored.path(), image);
    assert!(
        matches!(
            Store::check(restored.path(), 8 << 20, crate::sync::issue).unwrap(),
            crate::Checked { intact: true, damaged } if damaged.is_empty()
        ),
        "check-store at cut {cut}"
    );
}

/// The second import completes the first file range. Its finalized prefix and historical reads
/// survive every sync of the commit, drain, range close and retirement, and the completed close.
#[test]
fn import_and_close_recover_at_every_sync() {
    let recovery = Arc::new(Recovery::new());
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(&recovery, directory.path()).unwrap();
    recovery.bootstrap(&store).unwrap();
    recovery.step(&store, 0).unwrap();
    let parent = recovery.headers[1].number;
    let end = recovery.headers[2].number;
    assert_eq!(end + 1, store.chain().blocks_per_file());
    assert_eq!(store.head(), Some((parent, recovery.headers[1].hash())));

    let mut power = PowerLoss::new(directory.path());
    let paths = Arc::new(Mutex::new(BTreeMap::new()));
    let capture: Observer = {
        let disk = Arc::clone(&power.disk);
        let recovery = Arc::clone(&recovery);
        let store = Arc::clone(&store);
        let paths = Arc::clone(&paths);
        Arc::new(move |file, path, _| {
            let disk = disk.lock();
            let relative = path.strip_prefix(&disk.root).unwrap();
            let category =
                if file.metadata().unwrap().is_dir() || relative.components().count() == 1 {
                    relative
                } else {
                    relative.parent().unwrap()
                };
            *paths
                .lock()
                .entry((category.to_owned(), file.metadata().unwrap().is_dir()))
                .or_insert(0_u64) += 1;
            let cut = disk.calls + 1;
            let image = disk.stable();
            drop(disk);
            check_import_image(&recovery, &image, store.head().unwrap().0, cut);
        })
    };
    let capturing = power.before(capture);
    recovery.step(&store, 1).unwrap();
    drop(capturing);
    let calls = power.calls();
    let paths = paths.lock();
    assert_eq!(paths.values().sum::<u64>(), calls);
    for (path, directory) in
        [("store.redb", false), (crate::store::view::FILE, false), ("pending", false), ("", true)]
    {
        assert!(paths.contains_key(&(Path::new(path).to_owned(), directory)), "syncs: {paths:?}");
    }
    assert_eq!(store.boundary().unwrap(), None);
    check_import_image(&recovery, &power.disk.lock().stable(), end, calls + 1);
    eprintln!("{calls} sync cuts across import and close: {paths:?}");
}

fn open_gap(chain: impl Into<crate::chain::Request>, path: &Path) -> Arc<Store> {
    Store::open(
        path,
        chain,
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap()
}

fn gap_prefix(store: &Store, headers: &[Header], seed: u64) -> Option<usize> {
    // reason: backfill keeps blocks newest first, so a recovered image holds a suffix of them
    // ending at the warp target, from its lowest kept block, the checkpoint's header beside it;
    // nothing below that block is answered.
    let target = headers.len() - 1;
    assert_eq!(store.info().block_gap, None, "seed {seed}");
    store.lowest_block().unwrap().map(|lowest| {
        assert!(
            (headers[0].number..=headers[target].number).contains(&lowest.number),
            "seed {seed}: lowest block {}",
            lowest.number
        );
        let held = (lowest.number - headers[0].number) as usize;
        for (index, header) in headers.iter().enumerate().take(target) {
            assert_eq!(
                store.header(header.hash()).unwrap().is_some(),
                index >= held || index == 0,
                "seed {seed}: block {index}"
            );
        }
        held
    })
}

fn recover_gap(
    input: &Arc<crate::chain::Request>,
    chain: &Signed,
    path: &Path,
    headers: &[Header],
    seed: u64,
) -> Option<usize> {
    let store = open_gap(Arc::clone(input), path);
    intact(&store, seed);
    let restarted = gap_prefix(&store, headers, seed);
    crate::availability::tests::assert_intervals(&store);
    gap(chain, &store, headers, crate::store::SEGMENT_BLOCKS.try_into().unwrap()).unwrap();
    // reason: the test store's history stops at its checkpoint, so backfill completes there, its
    // lowest block, with every supplied block kept and no SDK gap reported.
    assert_eq!(store.info().block_gap, None, "seed {seed}");
    assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&headers[0]), "seed {seed}");
    for header in headers {
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header), "seed {seed}");
    }
    restarted
}

/// For each seed, and at every synchronization, loses power during a warp sync's state import and
/// its backfill. The reopened store holds the blocks below the warp target from its lowest kept
/// block up, beside the checkpoint's header, and none below it; backfill then resumes there and
/// completes at the checkpoint, where the test store's history stops. Each response commits whole or
/// not at all.
#[test]
fn gap_images_survive_power_loss() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    chain.headers[0].number = chain.blocks_per_file - 3;
    let chain = Arc::new(chain);
    let input = Arc::new(chain.chain());
    // reason: the warp target lies three blocks past the file boundary the checkpoint lies three
    // blocks before, so backfill's single-block responses keep blocks on both sides of it.
    let headers = Arc::new(range_headers(&chain, chain.headers[0].number + 6));

    let directory = shukuzo_test_utils::directory::scratch();
    let power = PowerLoss::new(directory.path());
    let store = open_gap(Arc::clone(&input), &directory.path().join("store"));
    gap(&chain, &store, &headers, 1).unwrap();
    assert_eq!(store.info().block_gap, None);
    let calls = power.calls();
    drop(store);
    drop(power);
    let mut cuts = BTreeMap::<_, Vec<_>>::new();
    for seed in 0..GAP_SEEDS {
        let mut random = SplitMix64(seed);
        let image_seed = random.next();
        let call = random.within(1..=calls);
        cuts.entry(call).or_default().push(Cut { seed, image_seed, random });
    }
    for call in 1..=calls {
        let seed = GAP_SEEDS + call - 1;
        let mut random = SplitMix64(seed);
        let image_seed = random.next();
        cuts.entry(call).or_default().push(Cut { seed, image_seed, random });
    }
    let source = shukuzo_test_utils::directory::scratch();
    let mut power = PowerLoss::new(source.path());
    let seen = Arc::new(Mutex::new(Sites::new()));
    let checked = Arc::new(Mutex::new(BTreeSet::new()));
    let restarted = Arc::new(Mutex::new(BTreeSet::new()));
    let original = Arc::new(Mutex::new(BTreeSet::new()));
    let capture: Observer = {
        let (disk, seen, checked, restarted, original, chain, headers, input) = (
            Arc::clone(&power.disk),
            Arc::clone(&seen),
            Arc::clone(&checked),
            Arc::clone(&restarted),
            Arc::clone(&original),
            Arc::clone(&chain),
            Arc::clone(&headers),
            Arc::clone(&input),
        );
        Arc::new(move |file, path, site| {
            if std::thread::panicking() {
                return;
            }
            let captured = {
                let mut disk = disk.lock();
                let call = disk.calls + 1;
                let cuts = selected(&cuts, &mut seen.lock(), call, site, 3);
                let captured = cuts
                    .into_iter()
                    .map(|cut| {
                        disk.random = SplitMix64(cut.image_seed);
                        (cut, disk.image())
                    })
                    .collect::<Vec<_>>();
                disk.observe(file, path, site);
                captured
            };
            for (cut, image) in captured {
                let restored = shukuzo_test_utils::directory::scratch();
                restore(restored.path(), &image);
                let held =
                    recover_gap(&input, &chain, &restored.path().join("store"), &headers, cut.seed);
                if let Some(held) = held {
                    if cut.seed < GAP_SEEDS {
                        let _ = original.lock().insert(held);
                    }
                    if cut.seed < GAP_SEEDS + calls {
                        let _ = restarted.lock().insert(held);
                    }
                }
                assert!(checked.lock().insert(cut.seed), "duplicate recovered seed {}", cut.seed);
            }
        })
    };
    power.record(capture);
    let mut store = None;
    let driven = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        store = Some(open_gap(Arc::clone(&input), &source.path().join("store")));
        gap(&chain, store.as_ref().unwrap(), &headers, 1).unwrap();
        assert_eq!(power.calls(), calls, "recording changed the gap sync schedule");
    }));
    drop(power);
    drop(store);
    if let Err(panic) = driven {
        std::panic::resume_unwind(panic);
    }
    assert_eq!(checked.lock().range(..GAP_SEEDS).count() as u64, GAP_SEEDS);
    assert_eq!(checked.lock().range(GAP_SEEDS..GAP_SEEDS + calls).count() as u64, calls);
    eprintln!("recorded gap recovery: original {GAP_SEEDS} seeds {:?}", original.lock());
    let restarted = restarted.lock();
    eprintln!("recorded gap recovery: original seeds plus {calls} explicit cuts {restarted:?}");
    assert!(restarted.len() > 1, "{restarted:?}");
    eprintln!("recorded gap sites: {:?}", seen.lock());
}

fn indexed_chain() -> Signed {
    use frame_metadata::v14;
    let mut metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Generated", 0),
        "Generated",
        "Accounts",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: scale_info::meta_type::<sp_core::crypto::AccountId32>(),
            value: scale_info::meta_type::<u32>(),
        },
    );
    // reason: storage_metadata constructs the portable V14 declaration.
    let frame_metadata::RuntimeMetadata::V14(runtime) = &mut metadata.1 else {
        unreachable!("storage metadata is V14");
    };
    let storage = runtime.pallets[0].storage.as_mut().unwrap();
    let mut other = storage.entries[0].clone();
    other.name = "OtherAccounts".into();
    storage.entries.push(other);
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let other_key = [
        frame_decode::storage::encode_storage_key_prefix("Generated", "OtherAccounts").as_slice(),
        &[3; 32],
    ]
    .concat();
    let key = [
        frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
        &[3; 32],
    ]
    .concat();
    Signed::bootstrapped(vec![(
        None,
        vec![
            (sp_storage::well_known_keys::CODE.to_vec(), Some(code)),
            (key, Some(7_u32.encode())),
            (other_key, Some(11_u32.encode())),
        ],
    )])
}

/// Repeating an accepted backfill advances only the reader invalidation generation. Every other
/// byte of the current-store snapshot except the store's own seed must match the fault-free
/// history.
fn history_snapshot(store: &Store) -> Vec<Vec<u8>> {
    let read = store.core.db.begin_read().unwrap();
    let metadata = read
        .open_table(crate::store::METADATA)
        .unwrap()
        .iter()
        .unwrap()
        .map(Result::unwrap)
        .filter(|(key, _)| key.value() != crate::store::GENERATION)
        .map(|(key, value)| (key.value().encode(), value.value().encode()))
        .collect::<Vec<_>>()
        .encode();
    let mut result = snapshot(store);
    // The private finalization::snapshot layout places METADATA at index 10, after RESUME.
    result[10] = metadata;
    result
}

/// Checks the state `store` recovered at `head`: the bootstrap state with the Accounts value the
/// head holds, 7 where its root is the bootstrap's and 8, the one other value written, otherwise.
fn history_state(chain: &Signed, store: &Store, head: &Header) {
    let accounts = [
        frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
        &[3; 32],
    ]
    .concat();
    let mut expected = chain.storage().top;
    let value = if head.state_root == chain.headers[0].state_root { 7_u32 } else { 8 };
    let _ = expected.insert(accounts, value.encode());
    let state = store.state().unwrap();
    let pairs = state
        .flat()
        .owned_rows(None, &(core::ops::Bound::Unbounded, core::ops::Bound::Unbounded))
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key, value.bytes)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(pairs, expected, "recovered logical state before replay");
    assert_eq!(
        BlakeTwo256::trie_root(pairs.into_iter().collect(), StateVersion::V1),
        head.state_root
    );
    assert_eq!(state.merkle().unwrap().root(), head.state_root);
}

fn history_prefix(chain: &Signed, headers: &[Header], store: &Store, maximum: u32, receiver: bool) {
    intact(store, 4 * SITE_SEED);
    let read = store.core.db.begin_read().unwrap();
    let published = store.core.published.load();
    assert_eq!(
        read.open_table(crate::store::CATALOGUE_REVISION)
            .unwrap()
            .get(())
            .unwrap()
            .unwrap()
            .value(),
        published.published.revision,
        "recovered catalogue revision",
    );
    let files = read.open_table(crate::store::FILES).unwrap();
    // A published record names its row's file and holds the row's writes; one an open shares
    // across the rows of its kind naming its file holds theirs too, and nothing else.
    let role = |kind: &Kind, record: &file::Record| {
        (kind.encode().first().copied(), record.file.hash(), record.range.encode(), record.crc)
    };
    let mut shared = BTreeMap::<_, BTreeSet<(Entry, u64)>>::new();
    for row in files.iter().unwrap() {
        let (key, record) = row.unwrap();
        let record = record.value();
        shared
            .entry(role(&key.value().0, &record))
            .or_default()
            .extend(record.writes.iter().cloned());
    }
    for row in files.iter().unwrap() {
        let (key, record) = row.unwrap();
        let record = record.value();
        let published = published.published.catalogue.get(&key.value()).unwrap().record();
        assert_eq!(
            (published.file, &published.range, published.crc),
            (record.file, &record.range, record.crc)
        );
        let held = published.writes.iter().cloned().collect::<BTreeSet<_>>();
        assert!(record.writes.iter().all(|write| held.contains(write)));
        assert!(held.is_subset(shared.get(&role(&key.value().0, &record)).unwrap()));
    }
    assert_eq!(files.len().unwrap() as usize, published.published.catalogue.size());
    assert!(
        store
            .core
            .state
            .begin_read()
            .unwrap()
            .open_table(crate::state::flat::CHILDREN.head)
            .unwrap()
            .is_empty()
            .unwrap()
    );
    drop(files);
    drop(published);
    drop(read);

    let Some((number, hash)) = store.head() else {
        assert!(store.authority_set().head().is_none());
        let read = store.core.db.begin_read().unwrap();
        assert!(
            store
                .core
                .state
                .begin_read()
                .unwrap()
                .open_table(crate::state::flat::MAIN.head)
                .unwrap()
                .is_empty()
                .unwrap()
        );
        assert!(read.open_table(crate::store::RESUME).unwrap().is_empty().unwrap());
        return;
    };
    assert!(number <= maximum, "recovered a block whose operation never began");
    let head = headers.iter().find(|header| header.number == number).unwrap();
    assert_eq!(hash, head.hash());
    assert_eq!(store.authority_set().head().unwrap().header(), head);
    history_state(chain, store, head);
    let lowest = if receiver {
        assert_eq!(number, headers.last().unwrap().number);
        let _ = gap_prefix(store, headers, 4 * SITE_SEED);
        store.lowest_block().unwrap().unwrap().number
    } else {
        headers[0].number
    };
    for header in headers {
        let held = header.number <= number
            && (header.number >= lowest || header.number == headers[0].number);
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), held.then_some(header));
        if let Some(body) = store.body(header.hash()).unwrap() {
            assert!(held && body.is_empty(), "recovered body before replay");
        } else if held && header.number > headers[0].number {
            panic!("recovered header lost its body before replay");
        }
        let index = (header.number - headers[0].number) as usize;
        let justified =
            if receiver { index == 0 || index == headers.len() - 1 } else { index != 0 };
        assert_eq!(
            store.justifications(header.hash()).unwrap(),
            (held && justified).then(|| sp_runtime::Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                chain.justify(header),
            ))),
            "recovered justification before replay: receiver={receiver}, block={}, head={number}, lowest={lowest}",
            header.number,
        );
    }
}

/// Resumes one native history import, gap backfill and a query's index preparation after any
/// image.
/// Only two small stores and the one currently checked image are owned at once.
fn history(
    chain: &Signed,
    headers: &[Header],
    root: &Path,
    reached: &[AtomicU32; 2],
    maximum: [u32; 2],
) -> [Vec<Vec<u8>>; 2] {
    let first = headers[0].number;
    let blocks_per_file = chain.chain().requested_blocks_per_file().unwrap().get();
    let end = ((first / blocks_per_file) + 1) * blocks_per_file - 1;
    let single = end + 1..=end + 8;
    // Small frozen generations give the open range several segments without thousands of
    // empty blocks. Reapplying the boundary on reopen preserves a committed head whose drain was
    // interrupted.
    let freeze = |store: &Store| {
        if store.head().is_some_and(|(head, _)| single.contains(&head)) {
            store.overlay.write().active = None;
        }
    };
    let source = open_gap(chain.chain(), &root.join("source"));
    history_prefix(chain, headers, &source, maximum[0], false);
    if source.head().is_none() {
        let first = source.authority_set().advance(&headers[..1], None).unwrap().unwrap();
        reached[0].store(headers[0].number, Ordering::SeqCst);
        let _import = source.import_lock().write();
        let _ = source
            .bootstrap(
                crate::genesis::rows(chain.storage(), StateVersion::V1).map(Ok),
                &first,
                None,
            )
            .unwrap();
    }
    freeze(&source);
    source.close_all().unwrap();
    let held = source.head().unwrap().0;
    let key = [
        frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
        &[3; 32],
    ]
    .concat();
    for header in headers.iter().filter(|header| header.number > held) {
        reached[0].store(header.number, Ordering::SeqCst);
        let finalized = source
            .authority_set()
            .advance(core::slice::from_ref(header), Some(&chain.justify(header)))
            .unwrap()
            .unwrap();
        {
            let _import = source.import_lock().write();
            source
                .commit(
                    crate::Materialized::received(
                        &source.state().unwrap(),
                        header.clone(),
                        vec![(key.clone(), Some(alternating(chain, header.number).encode()))],
                        Vec::new(),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    &finalized,
                )
                .unwrap();
        }
        freeze(&source);
        source.close_all().unwrap();
    }
    // The completed finality batch includes the active tail before closing drains it.
    if held < headers.last().unwrap().number {
        assert!(source.overlay.read().active.is_some(), "finality has an active tail");
    }
    // reason: the last block lies inside a segment, so its commit stays unflushed.
    assert_eq!(source.core.unflushed.load(Ordering::SeqCst), held < headers.last().unwrap().number);
    let _ = source.prune().unwrap();
    let opened: Vec<_> = rows(&source)
        .into_iter()
        .filter(|((kind, from), _)| {
            *kind == Kind::Chain(file::Chain::Merkle)
                && crate::close::tests::segment(&source, kind, *from)
        })
        .collect();
    assert_eq!(
        opened[..8].iter().map(|(_, record)| record.range.blocks()).collect::<Vec<_>>(),
        single.clone().map(|block| block..=block).collect::<Vec<_>>(),
        "eight frozen one-block generations stay eight segments"
    );
    // Later count generations stay distinct segments ending at count boundaries.
    let mut next = single.end() + 1;
    for (_, record) in &opened[8..] {
        let blocks = record.range.blocks();
        assert_eq!(*blocks.start(), next);
        assert_eq!(blocks.end() % crate::store::SEGMENT_BLOCKS, crate::store::SEGMENT_BLOCKS - 1);
        next = blocks.end() + 1;
    }
    let receiver_path = root.join("receiver");
    let receiver = open_gap(chain.chain(), &receiver_path);
    history_prefix(chain, headers, &receiver, maximum[1], true);
    reached[1].store(headers.last().unwrap().number, Ordering::SeqCst);
    gap(chain, &receiver, headers, 1).unwrap();
    assert_eq!(receiver.info().block_gap, None);
    assert!(crate::testing::close_gap_blocks(&receiver, first..=end).unwrap());
    let mut files: Vec<_> = rows(&source)
        .into_iter()
        .filter_map(|((kind, from), file::Record { file, .. })| match &kind {
            Kind::Storage(
                file::Storage::Snapshot(Entry::Index(_)) | file::Storage::Changes(Entry::Index(_)),
            )
            | Kind::Chain(file::Chain::Block) => None,
            _ if crate::close::tests::segment(&source, &kind, from) => None,
            Kind::Storage(_) | Kind::Chain(file::Chain::Merkle) if from <= end => {
                Some((kind, from, fs::read(source.core.directory.join(file.name())).unwrap()))
            }
            Kind::Storage(_) | Kind::Chain(file::Chain::Merkle) => None,
        })
        .collect();
    assert!(
        files.iter().any(|(kind, _, _)| *kind == Kind::Chain(file::Chain::Merkle)),
        "the workload must transfer retained merkle commitments"
    );
    assert!(
        files.iter().any(|(kind, _, _)| matches!(
            kind,
            Kind::Storage(file::Storage::Changes(Entry::Main(_)))
        )),
        "the workload must transfer storage changes"
    );
    let code = Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned());
    files.sort_by_key(|(kind, from, _)| {
        let (phase, code) = match kind {
            Kind::Chain(file::Chain::Merkle) => (0, 0),
            Kind::Storage(file::Storage::Snapshot(entry)) => (1, u8::from(*entry != code)),
            Kind::Storage(file::Storage::Changes(entry)) => (2, u8::from(*entry != code)),
            Kind::Chain(file::Chain::Block) => unreachable!(),
        };
        (phase, code, *from)
    });
    for index in 0..files.len() {
        let (kind, from, bytes) = &files[index];
        let file = crate::File::import(&mut bytes.as_slice()).unwrap();
        if rows(&receiver)
            .iter()
            .any(|((held, point), record)| held == kind && point == from && record.file == file)
        {
            continue;
        }
        record(&receiver, &files, index).unwrap();
    }

    crate::availability::tests::assert_intervals(&receiver);
    let visible = receiver.availability(first..=end).unwrap();
    let required = BTreeSet::from([code.clone()]);
    assert_eq!(
        crate::availability::require(&visible, &required).unwrap_err().kind(),
        crate::ErrorKind::Unavailable
    );
    // Supplied state stays hidden until execution validates it;
    // history_above_validated_is_unavailable is the twin for the receiver's read boundary.
    let indexed = |store: &Store| {
        rows(store).iter().any(|((kind, from), _)| {
            *from <= end
                && matches!(
                    kind,
                    Kind::Storage(
                        file::Storage::Snapshot(Entry::Index(_))
                            | file::Storage::Changes(Entry::Index(_))
                    )
                )
        })
    };
    assert!(indexed(&source), "the workload must derive real account indices");
    // A query prepares the account index over the open range's kept segments, as SQL and RPC
    // lookups do, and writes no file.
    let index = Entry::Index(scale_info::Path {
        segments: vec!["sp_core".into(), "crypto".into(), "AccountId32".into()],
    });
    let open = end + 1..=headers.last().unwrap().number;
    let catalogue = rows(&source);
    let prepared = prepared_index(&source, &index, &open);
    assert!(rows(&source) == catalogue, "the preparation wrote files");
    drop(source);
    let source = open_gap(chain.chain(), &root.join("source"));
    drop(receiver);
    let receiver = open_gap(chain.chain(), &receiver_path);
    intact(&source, 4 * SITE_SEED);
    intact(&receiver, 4 * SITE_SEED);
    let catalogue = rows(&source);
    assert_eq!(prepared_index(&source, &index, &open), prepared);
    assert!(rows(&source) == catalogue, "the restarted preparation wrote files");
    [history_snapshot(&source), history_snapshot(&receiver)]
}

/// The rows a query's preparation of the Index `index` over the open `blocks` holds in memory,
/// after checking it spans exactly `blocks` and serves no file.
fn prepared_index(
    store: &Arc<Store>,
    index: &Entry,
    blocks: &core::ops::RangeInclusive<u32>,
) -> Vec<file::Row> {
    let head = store.finalized(None).unwrap().unwrap();
    let captured = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: Some(BTreeSet::from([index.clone()])),
                blocks: blocks.clone(),
            }],
            None,
        )
        .unwrap();
    let budget = Arc::new(shukuzo_core::memory::Budget::new(1 << 26).unwrap());
    let prepared = store
        .prepare_lookup(
            Arc::new(captured),
            index.clone(),
            crate::import::Occurrence::Keys,
            blocks.clone(),
            &[&[]],
            &budget,
            &|| true,
        )
        .unwrap();
    assert_eq!(prepared.blocks(), *blocks);
    assert_eq!(prepared.files().count(), 0);
    let mut charge = budget.charge(0).unwrap();
    prepared.rows(&[], usize::MAX, &mut charge, &|| true).unwrap().map(Result::unwrap).collect()
}

#[test]
fn history_sites_survive_power_loss() {
    let chain = Arc::new(indexed_chain());
    // reason: the last block lies at an even distance from the bootstrap block, so it holds the
    // bootstrap state the receiver's warp imports.
    let headers = Arc::new(alternating_headers(&chain, first_range_end(&chain) + 12));

    let directory = shukuzo_test_utils::directory::scratch();
    let reached = Arc::new([AtomicU32::new(0), AtomicU32::new(0)]);
    let expected = Arc::new(history(&chain, &headers, directory.path(), &reached, [u32::MAX; 2]));
    for value in reached.iter() {
        value.store(0, Ordering::SeqCst);
    }
    let source = shukuzo_test_utils::directory::scratch();
    let mut power = PowerLoss::new(source.path());
    let seen = Arc::new(Mutex::new(Sites::new()));
    let checked = Arc::new(AtomicU64::new(0));
    let capture: Observer = {
        let (disk, seen, checked, chain, headers, expected, reached) = (
            Arc::clone(&power.disk),
            Arc::clone(&seen),
            Arc::clone(&checked),
            Arc::clone(&chain),
            Arc::clone(&headers),
            Arc::clone(&expected),
            Arc::clone(&reached),
        );
        Arc::new(move |_, _, site| {
            let call = disk.lock().calls + 1;
            let cuts = selected(&BTreeMap::new(), &mut seen.lock(), call, site, 4);
            for cut in cuts {
                let image = image(&disk, cut.image_seed);
                let restored = shukuzo_test_utils::directory::scratch();
                restore(restored.path(), &image);
                assert_eq!(
                    history(
                        &chain,
                        &headers,
                        restored.path(),
                        &[AtomicU32::new(0), AtomicU32::new(0)],
                        [reached[0].load(Ordering::SeqCst), reached[1].load(Ordering::SeqCst)]
                    ),
                    *expected,
                    "site {site}, seed {}",
                    cut.seed
                );
                let _ = checked.fetch_add(1, Ordering::SeqCst);
            }
        })
    };
    let capturing = power.before(capture);
    assert_eq!(history(&chain, &headers, source.path(), &reached, [u32::MAX; 2]), *expected);
    drop(capturing);
    drop(power);
    let seen = seen.lock();
    assert_eq!(checked.load(Ordering::SeqCst) as usize, seen.len());
    eprintln!("recorded history sites: {seen:?}");
    let mut sites = BTreeMap::new();
    for (path, _, _) in seen.iter() {
        *sites.entry(*path).or_insert(0) += 1;
    }
    assert_eq!(
        sites,
        // reason: every closing and an open's removal of unreferenced files sync their
        // directory through `close::synced`, one site; both databases sync through one backend,
        // the state database's creation through its own. Closing's fill of index files it lacks
        // syncs in `import::index::publish`, which this workload never needs;
        // `process_stop_between_index_file_sync_and_catalogue_commit` cuts there.
        BTreeMap::from([
            ("crates/store/src/close.rs", 2),
            ("crates/store/src/store.rs", 4),
            ("crates/store/src/store/admission.rs", 1),
            ("crates/store/src/store/view.rs", 1),
        ]),
        "the native history workload must reach every current production synchronization site",
    );
}

/// A store's history rows, its catalogue revision and the key indexes its publication holds,
/// which an open rebuilds from the catalogue's kept segments.
fn indexed_history(store: &Store) -> (Vec<Vec<u8>>, crate::state::index::Indexes) {
    let mut result = history_snapshot(store);
    let read = store.core.db.begin_read().unwrap();
    result.push(
        read.open_table(crate::store::CATALOGUE_REVISION)
            .unwrap()
            .get(())
            .unwrap()
            .unwrap()
            .value()
            .encode(),
    );
    (result, store.core.published.load().published.indexes.clone())
}

/// The last block of the indexed chain's first file range.
fn first_range_end(chain: &Signed) -> u32 {
    let blocks_per_file = chain.chain().requested_blocks_per_file().unwrap().get();
    (chain.headers[0].number / blocks_per_file + 1) * blocks_per_file - 1
}

/// The indexed chain's headers through block `last`, each keeping its parent's state.
fn range_headers(chain: &Signed, last: u32) -> Vec<Header> {
    let mut headers = chain.headers.clone();
    while headers.last().unwrap().number < last {
        let parent = headers.last().unwrap();
        headers.push(Header {
            number: parent.number + 1,
            parent_hash: parent.hash(),
            state_root: parent.state_root,
            extrinsics_root: parent.extrinsics_root,
            digest: Default::default(),
        });
    }
    headers
}

/// The Accounts value [`open_range`] and [`history`] write at block `number`: 8 at an odd distance
/// from the bootstrap block and the bootstrap's 7 at an even one, so each block changes the state.
fn alternating(chain: &Signed, number: u32) -> u32 {
    if (number - chain.headers[0].number) % 2 == 1 { 8 } else { 7 }
}

/// [`range_headers`] with the state roots of the blocks writing [`alternating`].
fn alternating_headers(chain: &Signed, last: u32) -> Vec<Header> {
    let key = [
        frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
        &[3; 32],
    ]
    .concat();
    let mut state = chain.storage().top;
    let _ = state.insert(key, 8_u32.encode());
    let changed = BlakeTwo256::trie_root(state.into_iter().collect(), StateVersion::V1);
    let mut headers = range_headers(chain, last);
    for index in 1..headers.len() {
        let parent = headers[index - 1].hash();
        let header = &mut headers[index];
        header.parent_hash = parent;
        if alternating(chain, header.number) == 8 {
            header.state_root = changed;
        }
    }
    headers
}

/// A store at `path` holding [`alternating_headers`] `headers`, each block finalized and closed
/// up to the first file range's end, and the blocks after it frozen and not yet drained: each
/// block its own generation when `apart`, all of them one generation otherwise.
fn open_range(chain: &Signed, headers: &[Header], path: &Path, apart: bool) -> Arc<Store> {
    let end = first_range_end(chain);
    let store = open_gap(chain.chain(), path);
    let first = store.authority_set().advance(&headers[..1], None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                crate::genesis::rows(chain.storage(), StateVersion::V1).map(Ok),
                &first,
                None,
            )
            .unwrap();
    }
    store.close_all().unwrap();
    let key = [
        frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
        &[3; 32],
    ]
    .concat();
    for header in &headers[1..] {
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(header), Some(&chain.justify(header)))
            .unwrap()
            .unwrap();
        {
            let _import = store.import_lock().write();
            store
                .commit(
                    crate::Materialized::received(
                        &store.state().unwrap(),
                        header.clone(),
                        vec![(key.clone(), Some(alternating(chain, header.number).encode()))],
                        Vec::new(),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    &finalized,
                )
                .unwrap();
        }
        if header.number <= end {
            store.close_all().unwrap();
        } else if apart {
            store.overlay.write().active = None;
        }
    }
    store.overlay.write().active = None;
    assert_eq!(
        rows(&store)
            .into_iter()
            .filter(|((kind, from), _)| crate::close::tests::segment(&store, kind, *from))
            .count(),
        0
    );
    // reason: the last blocks lie inside a segment; the store holds them durably.
    {
        let _writing = store.core.writing.lock();
        store.core.flush().unwrap();
    }
    store
}

/// Each segment records atomically: a cut within its recording recovers the preceding or
/// following prefix, and a cut between segments keeps exactly the recorded prefix drained.
/// The remaining finalized blocks keep their derived journals and every state stays answerable.
#[test]
fn drain_publications_are_atomic() {
    const GENERATIONS: u32 = 2;
    let chain = Arc::new(indexed_chain());
    let headers = Arc::new(alternating_headers(&chain, first_range_end(&chain) + GENERATIONS));
    let prepare = |path: &Path| open_range(&chain, &headers, path, true);
    let project = indexed_history;
    let reference = shukuzo_test_utils::directory::scratch();
    let store = prepare(reference.path());
    assert_eq!(store.overlay.read().frozen_generations().count(), GENERATIONS as usize);
    let mut prefixes = vec![(store.core.published.load().published.drained(), project(&store))];
    for remaining in (0..GENERATIONS).rev() {
        let crate::store::LiveGeneration { ordinal: _, blocks, generation: _ } =
            store.overlay.read().frozen().unwrap();
        let commit = store.core.published.load().commit;
        {
            let closing = store.closing.lock();
            assert!(store.drain(&closing, None).unwrap());
        }
        assert_eq!(store.core.published.load().commit, commit + 1);
        assert_eq!(store.core.published.load().published.drained(), *blocks.end());
        assert_eq!(store.overlay.read().undrained().0, remaining as usize);
        prefixes.push((*blocks.end(), project(&store)));
    }
    assert_eq!(prefixes.last().unwrap().0, headers.last().unwrap().number);
    assert!(
        prefixes[0].1.1.is_empty() && !prefixes[1].1.1.is_empty(),
        "the first segment gives the open range its key index"
    );
    history_prefix(&chain, &headers, &store, headers.last().unwrap().number, false);
    drop(store);
    let prefixes = Arc::new(prefixes);

    let source = shukuzo_test_utils::directory::scratch();
    let store = prepare(source.path());
    assert_eq!(project(&store), prefixes[0].1);
    let mut power = PowerLoss::new(source.path());
    let checked = Arc::new(AtomicU64::new(0));
    let segment = Arc::new(AtomicUsize::new(0));
    let sites = Arc::new(Mutex::new(BTreeMap::<_, u64>::new()));
    let capture: Observer = {
        let (disk, checked, chain, headers, prefixes, segment, sites) = (
            Arc::clone(&power.disk),
            Arc::clone(&checked),
            Arc::clone(&chain),
            Arc::clone(&headers),
            Arc::clone(&prefixes),
            Arc::clone(&segment),
            Arc::clone(&sites),
        );
        Arc::new(move |_, _, site| {
            *sites.lock().entry((site.file(), site.line(), site.column())).or_insert(0) += 1;
            let call = disk.lock().calls + 1;
            let image = image(&disk, 5 * SITE_SEED + call);
            let restored = shukuzo_test_utils::directory::scratch();
            restore(restored.path(), &image);
            let recovered = open_gap(chain.chain(), restored.path());
            history_prefix(&chain, &headers, &recovered, headers.last().unwrap().number, false);
            let at = segment.load(Ordering::SeqCst);
            let drained = recovered.core.published.load().published.drained();
            let actual = (drained, project(&recovered));
            assert!(
                actual == prefixes[at] || actual == prefixes[at + 1],
                "segment {at} sync cut {call} recovered a partial recording"
            );
            assert_eq!(
                recovered.overlay.read().undrained().0,
                (headers.last().unwrap().number - drained) as usize,
                "the unrecorded prefix remains held"
            );
            let _ = checked.fetch_add(1, Ordering::SeqCst);
        })
    };
    let capturing = power.before(capture);
    for at in 0..GENERATIONS as usize {
        segment.store(at, Ordering::SeqCst);
        {
            let closing = store.closing.lock();
            assert!(store.drain(&closing, None).unwrap());
        }
        assert_eq!(project(&store), prefixes[at + 1].1);
        let completed = image(&power.disk, 6 * SITE_SEED + at as u64);
        let restored = shukuzo_test_utils::directory::scratch();
        restore(restored.path(), &completed);
        let recovered = open_gap(chain.chain(), restored.path());
        history_prefix(&chain, &headers, &recovered, headers.last().unwrap().number, false);
        let drained = recovered.core.published.load().published.drained();
        assert_eq!(
            (drained, project(&recovered)),
            prefixes[at + 1],
            "a kill after segment {at} keeps exactly its recorded prefix"
        );
        assert_eq!(
            recovered.overlay.read().undrained().0,
            GENERATIONS as usize - at - 1,
            "a kill between segments keeps the rest held"
        );
    }
    drop(capturing);
    let calls = power.calls();
    let sites = sites.lock();
    eprintln!("drain synchronization sites: {sites:?}");
    let paths = sites.iter().fold(BTreeMap::<_, u64>::new(), |mut paths, ((path, _, _), calls)| {
        *paths.entry(*path).or_insert(0) += calls;
        paths
    });
    assert_eq!(paths.len(), 2, "drain synchronization census: {sites:?}");
    // reason: each segment synchronizes both files and their directory before recording.
    assert_eq!(paths.get("crates/store/src/close.rs"), Some(&(3 * u64::from(GENERATIONS))));
    let database_calls =
        paths.get("crates/store/src/store.rs").copied().expect("drain database synchronization");
    assert!(
        database_calls >= 2 * u64::from(GENERATIONS),
        "two-phase database synchronization per segment: {sites:?}"
    );
    assert_eq!(checked.load(Ordering::SeqCst), calls);
    assert_eq!(project(&store), prefixes.last().unwrap().1);
    println!(
        "{GENERATIONS} segment records: {calls} explicit pre-sync cuts, including {database_calls} database synchronization calls; each completed prefix durable"
    );
}

#[test]
fn finality_and_revision_publications_are_atomic() {
    for append in [false, true] {
        let chain = Arc::new(indexed_chain());
        let headers = Arc::new(range_headers(&chain, chain.headers[0].number + 2));

        let batch = |store: &Store| {
            let _import = store.import_lock().write();
            finalize(
                store,
                &[&headers[1], &headers[2]],
                chain.justify(&headers[2]),
                vec![(b"batch".to_vec(), Some(vec![1]))],
            )
            .unwrap();
        };
        let prepare = |path: &Path| {
            let store = chain.open(path, None);
            let key = [
                frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts")
                    .as_slice(),
                &[3; 32],
            ]
            .concat();
            {
                let _import = store.import_lock().write();
                for header in &headers[1..] {
                    import(
                        &store,
                        header,
                        vec![(key.clone(), Some(7_u32.encode()))],
                        Vec::new(),
                        NewBlockState::Best,
                    )
                    .unwrap();
                }
            }
            let closed = store.closed();
            drop(store);
            assert!(closed.wait(core::time::Duration::ZERO));
            let _ = closed.head().unwrap().unwrap();
            let store = open_gap(chain.chain(), path);
            assert_eq!(store.head(), Some((headers[0].number, headers[0].hash())));
            if append {
                batch(&store);
            }
            store
        };
        let finish = |store: &Store| {
            if append {
                let _import = store.import_lock().write();
                store
                    .append_justification(
                        headers[1].hash(),
                        (sp_consensus_grandpa::GRANDPA_ENGINE_ID, chain.justify(&headers[1])),
                    )
                    .unwrap();
            } else {
                batch(store);
            }
            assert_eq!(store.head(), Some((headers[2].number, headers[2].hash())));
            assert_eq!(sc_client_api::AuxStore::get_aux(store, b"batch").unwrap(), Some(vec![1]));
            assert_eq!(
                sp_blockchain::Backend::justifications(store, headers[1].hash()).unwrap(),
                append.then(|| sp_runtime::Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    chain.justify(&headers[1])
                )))
            );
        };
        let project = |store: &Store| {
            let mut result = history_snapshot(store);
            let read = store.core.db.begin_read().unwrap();
            result.push(
                read.open_table(crate::store::blockchain::AUX)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (key, value) = row.unwrap();
                        (key.value(), value.value()).encode()
                    })
                    .collect::<Vec<_>>()
                    .encode(),
            );
            macro_rules! held {
                ($table:expr) => {
                    result.push(
                        read.open_table($table)
                            .unwrap()
                            .iter()
                            .unwrap()
                            .map(|row| {
                                let (key, value) = row.unwrap();
                                (key.value().encode(), value.value().encode())
                            })
                            .collect::<Vec<_>>()
                            .encode(),
                    );
                };
            }
            held!(crate::unfinalized::BEST);
            held!(crate::unfinalized::LEAVES);
            held!(crate::unfinalized::DISPLACED);
            result.push(
                read.open_table(crate::store::CATALOGUE_REVISION)
                    .unwrap()
                    .get(())
                    .unwrap()
                    .unwrap()
                    .value()
                    .encode(),
            );
            result
        };
        let reference = shukuzo_test_utils::directory::scratch();
        let store = prepare(reference.path());
        let before = Arc::new(project(&store));
        finish(&store);
        let after = Arc::new(project(&store));
        assert_ne!(*before, *after);
        drop(store);

        let source = shukuzo_test_utils::directory::scratch();
        let store = prepare(source.path());
        assert_eq!(project(&store), *before);
        let mut power = PowerLoss::new(source.path());
        let checked = Arc::new(AtomicU64::new(0));
        let sites = Arc::new(Mutex::new(BTreeMap::<_, u64>::new()));
        let capture: Observer = {
            let (disk, checked, chain, headers, before, after, sites) = (
                Arc::clone(&power.disk),
                Arc::clone(&checked),
                Arc::clone(&chain),
                Arc::clone(&headers),
                Arc::clone(&before),
                Arc::clone(&after),
                Arc::clone(&sites),
            );
            Arc::new(move |_, _, site| {
                *sites.lock().entry((site.file(), site.line(), site.column())).or_insert(0) += 1;
                let call = disk.lock().calls + 1;
                let image = image(&disk, 7 * SITE_SEED + call);
                let restored = shukuzo_test_utils::directory::scratch();
                restore(restored.path(), &image);
                let recovered = open_gap(chain.chain(), restored.path());
                let actual = project(&recovered);
                assert!(
                    actual == *before || actual == *after,
                    "finality publication append={append} sync cut {call} recovered a partial publication"
                );
                let (number, hash) = recovered.head().unwrap();
                let header = headers.iter().find(|header| header.number == number).unwrap();
                assert_eq!(hash, header.hash());
                history_state(&chain, &recovered, header);
                let _ = checked.fetch_add(1, Ordering::SeqCst);
            })
        };
        let capturing = power.before(capture);
        finish(&store);
        drop(capturing);
        let calls = power.calls();
        let sites = sites.lock();
        assert_eq!(sites.len(), 1, "finality batch synchronization sites: {sites:?}");
        assert!(sites.keys().all(|(path, _, _)| *path == "crates/store/src/store.rs"));
        assert!(calls >= 2, "two-phase finality batch synchronization: {sites:?}");
        assert_eq!(checked.load(Ordering::SeqCst), calls);
        assert_eq!(project(&store), *after);
        let completed = image(&power.disk, 8 * SITE_SEED);
        let restored = shukuzo_test_utils::directory::scratch();
        restore(restored.path(), &completed);
        let recovered = open_gap(chain.chain(), restored.path());
        assert_eq!(project(&recovered), *after, "completed finality batch must be durable");
        history_state(&chain, &recovered, &headers[2]);
        println!(
            "finality publication append={append}: {calls} explicit pre-sync cuts {sites:?}; completed image durable"
        );
    }
}

/// A store's history rows and catalogue revision, and its publication's key indexes.
type Indexed = (Vec<Vec<u8>>, crate::state::index::Indexes);

/// Cuts a closing's publication at each database synchronization of a store `prepare` writes:
/// every image recovers the store as it was before the closing or after it, holding the chain's
/// state, and the completed image recovers it after. The state database's two-phase commit of
/// the applied range comes before the chain database's record: an image with the range applied
/// in part recovers before it, and one applied and unrecorded completes the close as it opens.
/// Image seeds start at `namespace`. Returns the store before and after the closing.
fn closing_cuts(
    chain: &Arc<Signed>,
    headers: &Arc<Vec<Header>>,
    prepare: &dyn Fn(&Path) -> Arc<Store>,
    close: &dyn Fn(&Store),
    namespace: u64,
) -> (Arc<Indexed>, Arc<Indexed>) {
    let project = indexed_history;
    let reference = shukuzo_test_utils::directory::scratch();
    let store = prepare(reference.path());
    let before = Arc::new(project(&store));
    close(&store);
    let after = Arc::new(project(&store));
    assert_ne!(*before, *after);
    drop(store);

    let source = shukuzo_test_utils::directory::scratch();
    let store = prepare(source.path());
    assert_eq!(project(&store), *before);
    let mut power = PowerLoss::new(source.path());
    let checked = Arc::new(AtomicU64::new(0));
    let databases = Arc::new(Mutex::new(Vec::new()));
    let capture: Observer = {
        let (disk, checked, chain, headers, before, after, databases) = (
            Arc::clone(&power.disk),
            Arc::clone(&checked),
            Arc::clone(chain),
            Arc::clone(headers),
            Arc::clone(&before),
            Arc::clone(&after),
            Arc::clone(&databases),
        );
        Arc::new(move |_, path, site| {
            if site.file() != "crates/store/src/store.rs" {
                return;
            }
            databases.lock().push(path.file_name().unwrap().to_str().unwrap().to_owned());
            let call = checked.load(Ordering::SeqCst) + 1;
            let image = image(&disk, namespace * SITE_SEED + call);
            let restored = shukuzo_test_utils::directory::scratch();
            restore(restored.path(), &image);
            let recovered = open_gap(chain.chain(), restored.path());
            intact(&recovered, namespace * SITE_SEED + call);
            let actual = project(&recovered);
            assert!(
                actual == *before || actual == *after,
                "closing database sync cut {call} recovered a partial publication"
            );
            history_state(&chain, &recovered, headers.last().unwrap());
            let _ = checked.fetch_add(1, Ordering::SeqCst);
        })
    };
    let capturing = power.before(capture);
    close(&store);
    drop(capturing);
    let calls = checked.load(Ordering::SeqCst);
    assert_eq!(
        *databases.lock(),
        [crate::store::view::FILE, crate::store::view::FILE, "store.redb", "store.redb"],
        "the range applied in one two-phase commit, then one two-phase closing publication"
    );
    let sites = power.disk.lock().sites.clone();
    assert!(sites.iter().any(|(path, _, _)| *path == "crates/store/src/close.rs"));
    assert!(sites.iter().any(|(path, _, _)| *path == "crates/store/src/store.rs"));
    assert_eq!(project(&store), *after);
    let completed = image(&power.disk, (namespace + 1) * SITE_SEED);
    let restored = shukuzo_test_utils::directory::scratch();
    restore(restored.path(), &completed);
    let recovered = open_gap(chain.chain(), restored.path());
    intact(&recovered, (namespace + 1) * SITE_SEED);
    history_state(chain, &recovered, headers.last().unwrap());
    assert_eq!(project(&recovered), *after, "completed closing must be durable");
    println!(
        "closing publication: {calls} explicit database cuts {sites:?}; completed image durable"
    );
    (before, after)
}

#[test]
fn closing_publication_is_atomic() {
    let chain = Arc::new(indexed_chain());
    let headers = Arc::new(range_headers(&chain, chain.headers[0].number + 2));
    let prepare = |path: &Path| {
        let store = chain.open(path, None);
        let key = [
            frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
            &[3; 32],
        ]
        .concat();
        {
            let _import = store.import_lock().write();
            for header in &headers[1..] {
                import(
                    &store,
                    header,
                    vec![(key.clone(), Some(7_u32.encode()))],
                    Vec::new(),
                    NewBlockState::Best,
                )
                .unwrap();
            }
            finalize(&store, &[&headers[1], &headers[2]], chain.justify(&headers[2]), Vec::new())
                .unwrap();
        }
        assert_eq!(store.close().unwrap(), Some(headers[1].number..=headers[1].number));
        crate::store::tests::drain(&store);
        store
    };
    let close = |store: &Store| {
        let _closing = store.closing.lock();
        assert_eq!(
            crate::close::close(store).unwrap(),
            Some(file::Range::Changes(headers[2].number..=headers[2].number))
        );
    };
    let (before, after) = closing_cuts(&chain, &headers, &prepare, &close, 9);
    // The drained block rewrites the closed block's value, so it keeps no storage segment and
    // no key index.
    assert!(before.1.is_empty() && after.1.is_empty());
}

/// A closing that records its range's file drops the range's key index atomically: a store
/// whose drained segment gave the complete second file range a key index recovers, at every
/// cut, with that index or with the range file and none.
#[test]
fn closing_drops_the_key_index_atomically() {
    let chain = Arc::new(indexed_chain());
    let first = first_range_end(&chain) + 1;
    let blocks_per_file = chain.chain().requested_blocks_per_file().unwrap().get();
    let headers = Arc::new(alternating_headers(&chain, first + blocks_per_file - 1));
    let prepare = |path: &Path| {
        let store = open_range(&chain, &headers, path, false);
        // The range's blocks form one generation, so one drain keeps all of them.
        crate::store::tests::drain(&store);
        assert!(store.overlay.read().frozen().is_none());
        store
    };
    let close = |store: &Store| {
        // The closing slot names the finalized block its closing reaches, as `Store::close` sets
        // it once the drain is done.
        let mut closing = store.closing.lock();
        *closing = store.core.published.load().published.committed;
        let last = headers.last().unwrap().number;
        assert_eq!(crate::close::close(store).unwrap(), Some(file::Range::Changes(first..=last)));
    };
    let (before, after) = closing_cuts(&chain, &headers, &prepare, &close, 11);
    assert!(
        !before.1.is_empty() && after.1.is_empty(),
        "the closing drops the open range's key index"
    );
}

/// The flat rows of `state` and the files `db` catalogues.
fn pruned(state: &redb::ReadTransaction, db: &redb::ReadTransaction) -> (Vec<String>, Vec<String>) {
    let rows = crate::state::flat::tests::facts(state, crate::state::flat::MAIN)
        .0
        .iter()
        .map(|(key, fact)| format!("{key:?} {fact:?}"))
        .collect();
    let files = db
        .open_table(crate::store::FILES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| format!("{:?}", row.unwrap().0.value()))
        .collect();
    (rows, files)
}

type MarkerRows = BTreeMap<(Kind, u32), [u8; crate::block::HASH_LEN]>;

fn file_identities(store: &Store) -> MarkerRows {
    store
        .core()
        .facts()
        .catalogue
        .iter()
        .map(|(key, row)| (key.clone(), row.record().file.hash().0))
        .collect()
}

/// The expected logical retirements in the early-bound and final catalogue images.
fn pruning_markers(before: &MarkerRows, after: &Store) -> (MarkerRows, MarkerRows) {
    let marked = crate::prune::tests::retirements(after);
    let kept = file_identities(after);
    let mut early = marked.clone();
    early.extend(
        before
            .iter()
            .filter(|(key, hash)| kept.get(*key) != Some(*hash))
            .map(|(key, hash)| (key.clone(), *hash)),
    );
    (early, marked)
}

/// A pruning pass cut at each synchronization: the first-kept bound commits before forgotten
/// flat-row ranges, which commit before catalogue removal. Every recovered image excludes
/// discarded history before routing ranges are forgotten, names only files on disk, and reaches
/// the fault-free store on its next pass.
#[test]
fn pruning_forgets_before_it_drops_files() {
    let project = |store: &Store| {
        pruned(&store.core.state.begin_read().unwrap(), &store.core.db.begin_read().unwrap())
    };
    let reference = shukuzo_test_utils::directory::scratch();
    let store = crate::prune::tests::forgetting(reference.path());
    let before = project(&store);
    let files_before = file_identities(&store);
    assert_eq!(crate::prune::tests::retirements(&store), MarkerRows::new());
    let _ = store.prune().unwrap();
    let marks = Arc::new(pruning_markers(&files_before, &store));
    let after = Arc::new(project(&store));
    assert!(before.0 != after.0 && before.1 != after.1);
    drop(store);
    let before = Arc::new(before);

    let source = shukuzo_test_utils::directory::scratch();
    let store = crate::prune::tests::forgetting(source.path());
    assert_eq!(project(&store), *before);
    let mut power = PowerLoss::new(source.path());
    let databases = Arc::new(Mutex::new(Vec::new()));
    let images = Arc::new(Mutex::new(BTreeMap::<&str, u64>::new()));
    let capture: Observer = {
        let (disk, before, after, databases, images, marks) = (
            Arc::clone(&power.disk),
            Arc::clone(&before),
            Arc::clone(&after),
            Arc::clone(&databases),
            Arc::clone(&images),
            Arc::clone(&marks),
        );
        Arc::new(move |_, path, _| {
            let name = path.file_name().unwrap().to_str().unwrap().to_owned();
            if name.ends_with(".redb") {
                databases.lock().push(name);
            }
            let call = disk.lock().calls + 1;
            let image = image(&disk, 13 * SITE_SEED + call);
            let restored = shukuzo_test_utils::directory::scratch();
            restore(restored.path(), &image);
            let (held, first) = {
                let state =
                    redb::Database::open(restored.path().join(crate::store::view::FILE)).unwrap();
                let db = redb::Database::open(restored.path().join("store.redb")).unwrap();
                let read = db.begin_read().unwrap();
                let first = read
                    .open_table(crate::store::METADATA)
                    .unwrap()
                    .get(crate::store::FIRST_KEPT)
                    .unwrap()
                    .unwrap()
                    .value();
                (pruned(&state.begin_read().unwrap(), &read), first)
            };
            assert!(matches!(first, 0 | 8096), "pruning sync cut {call}");
            if held != *before {
                assert_eq!(
                    first, 8096,
                    "pruning sync cut {call}: the bound precedes forgotten routing ranges"
                );
            }
            let stage = if held == *before {
                if first == 0 { "before" } else { "bounded" }
            } else if held == *after {
                "after"
            } else {
                assert_eq!(
                    (&held.0, &held.1),
                    (&after.0, &before.1),
                    "pruning sync cut {call}: rows and catalogue from no order of the two commits"
                );
                "forgotten"
            };
            *images.lock().entry(stage).or_insert(0) += 1;
            let recovered = crate::prune::tests::reopened(restored.path());
            let expected = match stage {
                "before" => MarkerRows::new(),
                "bounded" | "forgotten" => marks.0.clone(),
                "after" => marks.1.clone(),
                _ => unreachable!("the cut has one of the recorded stages"),
            };
            assert_eq!(
                crate::prune::tests::retirements(&recovered),
                expected,
                "pruning sync cut {call} ({stage})"
            );
            let published = recovered.core.published.load_full();
            assert_eq!(
                published.published.first_kept, first,
                "pruning sync cut {call}: opening preserves the durable bound"
            );
            for ((kind, from), record) in published.published.catalogue.iter() {
                assert!(
                    restored.path().join(record.record().file.name()).exists(),
                    "pruning sync cut {call}: {kind:?} {from} is on disk"
                );
            }
            drop(published);
            let _ = recovered.prune().unwrap();
            assert_eq!(
                project(&recovered),
                *after,
                "pruning sync cut {call}: the next pass completes the pruning"
            );
            assert_eq!(
                crate::prune::tests::retirements(&recovered),
                marks.1,
                "pruning sync cut {call} after retry"
            );
        })
    };
    let capturing = power.before(capture);
    let _ = store.prune().unwrap();
    drop(capturing);
    assert_eq!(project(&store), *after);
    let databases = databases.lock();
    assert!(
        databases.len() >= 6
            && databases[..2] == ["store.redb"; 2]
            && databases[2..4] == [crate::store::view::FILE; 2]
            && databases[4..].iter().all(|name| *name == "store.redb"),
        "the bound commits before forgetting, then the catalogue commits: {databases:?}"
    );
    let images = images.lock();
    assert!(
        images.contains_key("bounded"),
        "a cut after the bound and before forgetting: {images:?}"
    );
    assert!(images.contains_key("forgotten"), "a cut between the two commits: {images:?}");
    println!("pruning cuts by recovered stage: {images:?}");
}

/// Every admitted read after interrupted pruning equals the SDK's value before another pass
/// runs, including a key whose routing ranges were forgotten while its old snapshot remains.
#[test]
fn pruning_reads_match_the_sdk_before_retry() {
    fn reads(store: &Arc<Store>, headers: &[Header], key: &[u8], cut: u64) {
        let head = store.finalized(None).unwrap().unwrap();
        let states = store.core.published.load().published.states(head.header().number);
        let entry = Entry::Main(Entry::of(key).into_owned());
        for (number, value) in [(80, b"A".as_slice()), (128, b"B".as_slice())] {
            let admitted = states.iter().any(|blocks| blocks.contains(&number));
            if number == 128 {
                assert!(admitted, "cut {cut}: retained state is admitted");
            }
            let point = store.require_point(&head, &entry, number);
            let state =
                store.state_at(headers[(number - 31) as usize].hash(), TrieCacheContext::Untrusted);
            if admitted {
                let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
                sdk.insert([(None, vec![(key.to_vec(), Some(value.to_vec()))])], StateVersion::V1);
                let expected = sdk.storage(key).unwrap();
                let (row, _) = point.unwrap().row(
                    key,
                    crate::availability::Provenance::Reported,
                    &mut shukuzo_core::memory::Charge::default(),
                );
                let actual = row
                    .unwrap()
                    .map(|row| file::storage(row.payload()).unwrap().unwrap().bytes.to_vec());
                assert_eq!(actual, expected, "cut {cut}: point at {number}");
                assert_eq!(
                    state.unwrap().storage(key).unwrap(),
                    expected,
                    "cut {cut}: SDK state at {number}"
                );
            } else {
                assert!(matches!(
                    point,
                    Err(ref error) if error.kind() == crate::ErrorKind::Unavailable
                ));
                assert!(matches!(state, Err(sp_blockchain::Error::UnknownBlock(_))));
            }
        }
    }

    let key = [b"historical-key-prefix-32-bytes!!!!".as_slice(), b"key"].concat();
    assert!(key.len() > 32);
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let mut chain = Signed::bootstrapped(vec![(None, vec![(key.clone(), Some(b"C".to_vec()))])]);
    chain.headers[0].number = 31;
    let source = shukuzo_test_utils::directory::scratch();
    let store = chain.open(source.path(), Some(32));
    let held = store.core.lease(31);
    for number in 32..=159 {
        let parent = chain.headers.last().unwrap();
        let (header, changes) = match number {
            50 => chain.child(&store, parent, (&key, b"A".to_vec()), &[]),
            100 => chain.child(&store, parent, (&key, b"B".to_vec()), &[]),
            _ => (shukuzo_test_support::history::child(parent, parent.state_root), Vec::new()),
        };
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        chain.headers.push(header);
        store.close_all().unwrap();
    }
    let snapshot = Kind::Storage(file::Storage::Snapshot(entry));
    let mut next = store.core.facts();
    let remove: Vec<_> = next
        .catalogue
        .keys()
        .filter(|(kind, point)| *kind == snapshot && 31 < *point && *point < 127)
        .cloned()
        .collect();
    let write = store.core.db.begin_write().unwrap();
    {
        let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
        for key in remove {
            next.remove(&key);
            let _ = files.remove(key).unwrap();
        }
    }
    store.commit_flushed(write, next).unwrap();
    crate::close::tests::snapshot(
        &store,
        snapshot,
        file::Range::Snapshot(127),
        vec![
            file::raw::storage(&key, 127, Some(StorageBytes::inline(b"B")), file::READ_BYTES)
                .unwrap(),
        ],
    );
    drop(held);
    reads(&store, &chain.headers, &key, 0);
    let chain = Arc::new(chain);
    let mut power = PowerLoss::new(source.path());
    let checked = Arc::new(AtomicU64::new(0));
    let retries = Arc::new(AtomicU64::new(0));
    let capture: Observer = {
        let (disk, chain, checked, retries) = (
            Arc::clone(&power.disk),
            Arc::clone(&chain),
            Arc::clone(&checked),
            Arc::clone(&retries),
        );
        Arc::new(move |_, _, _| {
            let call = disk.lock().calls + 1;
            let image = image(&disk, 19 * SITE_SEED + call);
            let restored = shukuzo_test_utils::directory::scratch();
            restore(restored.path(), &image);
            let recovered = chain.reopen_pruned(
                restored.path(),
                crate::pruning::Pruning {
                    states: core::num::NonZeroU32::new(32),
                    blocks: core::num::NonZeroU32::new(32),
                },
            );
            reads(&recovered, &chain.headers, &key, call);
            let recorded = {
                let published = recovered.core.published.load();
                let changes = Kind::Storage(file::Storage::Changes(Entry::Main(
                    Entry::of(&key).into_owned(),
                )));
                published.published.first_kept == 128
                    && published.published.catalogue.contains_key(&(changes, 32))
            };
            let before =
                (recovered.core.writes.flushed.get(), recovered.core.state_writes.flushed.get());
            let _ = recovered.prune().unwrap();
            if recorded {
                assert_eq!(
                    (
                        recovered.core.writes.flushed.get() - before.0,
                        recovered.core.state_writes.flushed.get() - before.1,
                    ),
                    (1, 1),
                    "cut {call}: a recorded bound needs no extra commit"
                );
                let _ = retries.fetch_add(1, Ordering::SeqCst);
            }
            reads(&recovered, &chain.headers, &key, call);
            let _ = checked.fetch_add(1, Ordering::SeqCst);
        })
    };
    let before = (store.core.writes.flushed.get(), store.core.state_writes.flushed.get());
    let capturing = power.before(capture);
    assert_eq!(store.prune().unwrap(), Some(128));
    drop(capturing);
    assert_eq!(checked.load(Ordering::SeqCst), power.calls());
    assert!(retries.load(Ordering::SeqCst) > 0);
    assert_eq!(
        (
            store.core.writes.flushed.get() - before.0,
            store.core.state_writes.flushed.get() - before.1,
        ),
        (2, 1),
        "the bound and catalogue commit separately around one state commit"
    );
}

/// A state import cut at each synchronization through its settling: the state database commits
/// the imported rows, branch rows and live counts before the chain database commits the state.
/// An image whose state database holds the rows but whose chain database holds no state opens
/// without state and imports again, replacing them; every image reaches the fault-free store.
#[test]
fn state_import_writes_the_state_database_first() {
    let recovery = Recovery::new();
    let source = shukuzo_test_utils::directory::scratch();
    let path = source.path().join("store");
    let store = open(&recovery, &path).unwrap();
    let mut power = PowerLoss::new(&path);
    let images = Arc::new(Mutex::new(Vec::new()));
    let capture: Observer = {
        let (disk, images) = (Arc::clone(&power.disk), Arc::clone(&images));
        Arc::new(move |_, path, _| {
            let call = disk.lock().calls + 1;
            let name = path.file_name().unwrap().to_str().unwrap().to_owned();
            images.lock().push((call, name, image(&disk, 15 * SITE_SEED + call)));
        })
    };
    let capturing = power.before(capture);
    recovery.bootstrap(&store).unwrap();
    settle(&store).unwrap();
    drop(capturing);
    let expected = history_snapshot(&store);
    drop(store);
    drop(power);
    let images = core::mem::take(&mut *images.lock());
    let databases: Vec<_> = images
        .iter()
        .map(|(_, name, _)| name.as_str())
        .filter(|name| name.ends_with(".redb"))
        .take(4)
        .collect();
    assert_eq!(
        databases,
        [crate::store::view::FILE, crate::store::view::FILE, "store.redb", "store.redb"],
        "the state database commits the imported state first"
    );
    let mut stages = BTreeMap::<&str, u64>::new();
    for (call, _, image) in &images {
        let restored = shukuzo_test_utils::directory::scratch();
        restore(restored.path(), image);
        let rows = redb::Database::open(restored.path().join(crate::store::view::FILE))
            .unwrap()
            .begin_read()
            .unwrap()
            .open_table(crate::state::flat::MAIN.head)
            .unwrap()
            .len()
            .unwrap();
        let recovered = open(&recovery, restored.path()).unwrap();
        let stage = match (recovered.head(), rows) {
            (None, 0) => "none",
            (None, _) => "rows without state",
            (Some(_), _) => "imported",
        };
        *stages.entry(stage).or_insert(0) += 1;
        if recovered.head().is_none() {
            recovery.bootstrap(&recovered).unwrap();
        }
        settle(&recovered).unwrap();
        assert_eq!(history_snapshot(&recovered), expected, "state import cut {call}");
    }
    assert!(stages.contains_key("rows without state"), "a cut between the two commits: {stages:?}");
    println!("state import cuts by recovered stage: {stages:?}");
}

/// An execution's record cut at each synchronization: executed history at or below the history
/// head joins its keys' flat rows in the state database's commit before the chain database
/// records its changes file. Every image holds the rows and the catalogue as before the record,
/// as after it, or the rows joined beside the file not yet recorded, never the file recorded
/// beside rows without its range. An image with the rows joined serves no block of the
/// unrecorded range and reads the key at the warp target as before; from every image the
/// re-executed record reaches the fault-free store.
#[test]
fn join_writes_the_state_database_first() {
    use crate::execution::tests::{
        warped_execution, warped_store, warped_window_with, written_changes,
    };
    let key: &[u8] = b"joined";
    let value = [5_u8; 40];
    // reason: the execution's starting snapshots record before its range; only the changes
    // files and the rows tell the join's two commits apart.
    let project = |store: &Store| {
        let (rows, files) =
            pruned(&store.core.state.begin_read().unwrap(), &store.core.db.begin_read().unwrap());
        let changes =
            files.into_iter().filter(|file| file.starts_with("(Changes(")).collect::<Vec<_>>();
        (rows, changes)
    };
    let execute =
        |store: &Arc<Store>, execution: Arc<crate::execution::Backend>, headers: &[Header]| {
            let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
            run.apply_raw(
                headers[3].hash(),
                written_changes(&execution, &headers[2], key, &value),
                StateVersion::V1,
            )
            .unwrap();
            run.record().unwrap();
            assert_eq!(store.validated().unwrap(), Some(3));
        };
    let (directory, store, execution, headers, storage) =
        warped_window_with(None, Some((key, &value)));
    let before = Arc::new(project(&store));
    let root = fs::canonicalize(directory.path()).unwrap();
    let mut power = PowerLoss::new(&root);
    let images = Arc::new(Mutex::new(Vec::new()));
    let capture: Observer = {
        let (disk, images, root) = (Arc::clone(&power.disk), Arc::clone(&images), root.clone());
        Arc::new(move |_, path, _| {
            let call = disk.lock().calls + 1;
            let database = [crate::store::view::FILE, "store.redb"]
                .into_iter()
                .find(|name| path == root.join(name));
            images.lock().push((call, database, image(&disk, 17 * SITE_SEED + call)));
        })
    };
    let capturing = power.before(capture);
    execute(&store, execution, &headers);
    drop(capturing);
    let after = project(&store);
    assert!(before.0 != after.0 && before.1 != after.1);
    drop(store);
    drop(power);
    let images = core::mem::take(&mut *images.lock());
    let databases: Vec<_> = images.iter().filter_map(|(_, database, _)| *database).collect();
    let joining = databases
        .iter()
        .position(|database| *database == crate::store::view::FILE)
        .expect("the join commits the state database");
    assert_eq!(
        databases[joining..joining + 4],
        [crate::store::view::FILE, crate::store::view::FILE, "store.redb", "store.redb"],
        "the join commits before the record: {databases:?}"
    );
    let mut stages = BTreeMap::<&str, u64>::new();
    for (call, _, image) in &images {
        let restored = shukuzo_test_utils::directory::scratch();
        restore(restored.path(), image);
        // reason: an execution scratch a power loss cut is refused until removed, and the
        // execution reseeds from its start, so every image re-executes from genesis; a cut
        // before the directory's synchronization holds none.
        let executions = restored.path().join("executions");
        if executions.exists() {
            fs::remove_dir_all(executions).unwrap();
        }
        let (recovered, _) = warped_store(restored.path());
        let held = project(&recovered);
        let stage = if held == *before {
            "before"
        } else if held == after {
            "after"
        } else {
            assert_eq!(
                (&held.0, &held.1),
                (&after.0, &before.1),
                "join sync cut {call}: rows and catalogue from no order of the two commits"
            );
            assert_eq!(recovered.validated().unwrap(), Some(2), "join sync cut {call}");
            assert!(
                recovered.state_at(headers[3].hash(), TrieCacheContext::Trusted).is_err(),
                "join sync cut {call}: the unrecorded block is refused"
            );
            assert_eq!(
                recovered
                    .state_at(headers[4].hash(), TrieCacheContext::Trusted)
                    .unwrap()
                    .storage(key)
                    .unwrap(),
                Some(value.to_vec()),
                "join sync cut {call}: the warp target reads its value"
            );
            "joined"
        };
        *stages.entry(stage).or_insert(0) += 1;
        let execution = warped_execution(&recovered, &storage, &headers);
        execute(&recovered, execution, &headers);
        assert_eq!(
            project(&recovered),
            after,
            "join sync cut {call}: the re-executed record completes the join"
        );
    }
    assert!(stages.contains_key("joined"), "a cut between the two commits: {stages:?}");
    println!("join cuts by recovered stage: {stages:?}");
}

mod replay;
