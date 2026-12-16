use core::assert_matches;

use frame_metadata::v14::{
    PalletMetadata, PalletStorageMetadata, StorageEntryMetadata, StorageEntryModifier,
    StorageEntryType, StorageHasher,
};
use shukuzo_core::memory::Budget;
use shukuzo_store::file::Row;
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::AccountId32;
use sp_core::storage::ChildInfo;
use sp_core::{Blake2Hasher, H256};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use super::*;

/// The fixture's file range length: four segments, more than a commit leaves undrained, as a
/// range of the chain spans many.
const BLOCKS_PER_FILE: u32 = 4 * shukuzo_store::limits::SEGMENT_BLOCKS;
/// The fixture's last block, which ends its fourth range, so the first falls out of the window.
const LAST: u32 = 4 * BLOCKS_PER_FILE - 1;
/// The keys of the genesis state.
const KEYS: u32 = 4096;
/// The block that also deletes a key.
const DELETING: u32 = 50;
/// The block writing the most rows.
const LONGEST: u32 = 70;
/// The block whose received rows a damaged file rewrites, in a range of these keys alone.
const DAMAGED: u32 = 400;
/// The block writing the most key and value bytes.
const HEAVIEST: u32 = 100;
/// The block that also writes a child trie.
const CHILD: u32 = 150;
/// The block that upgrades the runtime.
const UPGRADE: u32 = 200;
/// The blocks that also write the account the runtime's metadata indexes.
const INDEXED: [u32; 3] = [40, 140, 300];
/// The bytes a row of a damaged file may take.
const ALLOWANCE: usize = 1 << 20;
/// The blocks a stopped replay commits into the range after its last closed one: past its first
/// segment.
const STOPPED: usize = 40;

/// The rows one block changes: main, and per child trie.
type Changes = (Rows, Vec<(Vec<u8>, Rows)>);

/// A source store of `LAST` blocks from genesis, its chain spec, and what it held as made.
struct Fixture {
    directory: Scratch,
    document: Vec<u8>,
    blocks: Vec<Changes>,
    names: BTreeSet<String>,
    kept: BTreeMap<String, u64>,
}

/// Key `index` of the genesis state.
fn key(index: u32) -> Vec<u8> {
    [[7; 32].as_slice(), &index.to_be_bytes()].concat()
}

/// The key of the account the runtime's metadata indexes.
fn indexed() -> Vec<u8> {
    let prefix = [sp_crypto_hashing::twox_128(b"Kept"), sp_crypto_hashing::twox_128(b"Written")];
    [prefix.concat().as_slice(), &[1; 32]].concat()
}

/// A runtime of `spec_version` whose `Kept` maps `Written` and `Other` share their account key,
/// which makes the account an index.
fn code(spec_version: u32) -> Vec<u8> {
    let entry = |name| StorageEntryMetadata {
        name,
        modifier: StorageEntryModifier::Optional,
        ty: StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity],
            key: scale_info::meta_type::<AccountId32>(),
            value: scale_info::meta_type::<u32>(),
        },
        default: Vec::new(),
        docs: Vec::new(),
    };
    let storage =
        PalletStorageMetadata { prefix: "Kept", entries: vec![entry("Written"), entry("Other")] };
    let pallet = PalletMetadata {
        name: "Kept",
        storage: Some(storage),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    };
    runtime::metadata_code(spec_version, 1, runtime::pallets_metadata(vec![pallet]))
}

/// The main rows block `number` writes, each to a value naming the block, so each changes its
/// key: one to three short rows, forty at `LONGEST`, two long ones at `HEAVIEST`.
fn written(number: u32) -> Rows {
    let (count, repeat) = match number {
        LONGEST => (40, 1),
        HEAVIEST => (2, 500),
        _ => (1 + number % 3, 1 + usize::try_from(number % 4).unwrap()),
    };
    let first = number * 64;
    let mut rows: Rows = (0..count)
        .map(|write| (key((first + write) % KEYS), Some(number.to_le_bytes().repeat(repeat))))
        .collect();
    if number == DELETING {
        rows.push((key((first + 63) % KEYS), None));
    }
    rows
}

/// Every block's rows after genesis, and the state root after each block from genesis.
fn chain(mut state: BTreeMap<Vec<u8>, Vec<u8>>) -> (Vec<Changes>, Vec<H256>) {
    let child = ChildInfo::new_default(b"replay");
    let mut roots = vec![LayoutV1::<Blake2Hasher>::trie_root(&state)];
    let mut blocks = Vec::new();
    for number in 1..=LAST {
        let mut main = written(number);
        let mut children = Vec::new();
        if INDEXED.contains(&number) {
            main.push((indexed(), Some(number.encode())));
        }
        if number == UPGRADE {
            main.push((sp_storage::well_known_keys::CODE.to_vec(), Some(code(2))));
        }
        if number == CHILD {
            let rows: Rows =
                [b"a", b"b", b"c"].map(|key| (key.to_vec(), Some(number.encode()))).into();
            let pairs = rows.iter().map(|(key, value)| (key, value.as_ref().unwrap()));
            let root = LayoutV1::<Blake2Hasher>::trie_root(pairs);
            main.push((child.prefixed_storage_key().into_inner(), Some(root.encode())));
            children.push((child.storage_key().to_vec(), rows));
        }
        main.sort_unstable();
        for (key, value) in &main {
            let _ = match value {
                Some(value) => state.insert(key.clone(), value.clone()),
                None => state.remove(key),
            };
        }
        roots.push(LayoutV1::<Blake2Hasher>::trie_root(&state));
        blocks.push((main, children));
    }
    (blocks, roots)
}

/// The fixture's chain spec and source store under a new directory, each block committed as a
/// node commits it and each range closed as it ends.
fn fixture() -> Fixture {
    let mut top: BTreeMap<Vec<u8>, Vec<u8>> =
        (0..KEYS).map(|index| (key(index), 0_u32.encode())).collect();
    let _ = top.insert(sp_storage::well_known_keys::CODE.to_vec(), code(1));
    let (blocks, roots) = chain(top.clone());
    let headers = history::chain(0, H256::zero(), roots);
    let forks: Vec<_> = (0..)
        .zip(&headers)
        .map(|(set, header)| spec::fork(set, (header.hash(), header.number)))
        .collect();
    let document = serde_json::to_vec(&spec::document("replay", top, &forks)).unwrap();
    let document = spec::declaring_blocks_per_file(&document, BLOCKS_PER_FILE);
    let directory = shukuzo_test_utils::directory::scratch();
    fs::write(directory.path().join("spec.json"), &document).unwrap();
    let path = directory.path().join("source");
    let (request, storage) = Request::try_new(&document, &runtime::executor(), None, None).unwrap();
    let randomness = &shukuzo_store::testing::OTHER_RANDOMNESS;
    let store = Store::open(&path, request, None, resources(), None, randomness).unwrap();
    genesis(&store, storage).unwrap();
    assert_eq!(store.chain().genesis(), &headers[0]);
    let mut authorities = store.authority_set();
    for (header, (main, children)) in headers.iter().skip(1).zip(blocks.clone()) {
        let finalized = authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        store.close_all().unwrap();
        let body = history::empty_body();
        let (header, store) = (header.clone(), &store);
        shukuzo_store::testing::commit(store, header, main, children, body, &finalized).unwrap();
    }
    store.close_all().unwrap();
    let catalogue = store.capture().unwrap();
    let names = catalogue
        .records()
        .filter_map(|entry| {
            let kind = entry.kind;
            if matches!(
                kind,
                Kind::Storage(
                    file::Storage::Changes(Entry::Index(_))
                        | file::Storage::Snapshot(Entry::Index(_))
                )
            ) {
                return None;
            }
            let (from, range, name) = (entry.from, &entry.record.range, entry.record.file.name());
            Some(format!("{kind:?} from {from}: {range:?} {name}"))
        })
        .collect();
    drop(catalogue);
    let closed = store.closed();
    drop(store);
    assert!(closed.wait(Duration::from_secs(60)));
    Fixture { kept: kept(&path), directory, document, blocks, names }
}

impl Fixture {
    fn source(&self) -> PathBuf {
        self.directory.path().join("source")
    }

    fn target(&self) -> PathBuf {
        self.directory.path().join("target")
    }

    /// The fixture's chain spec and stores as the command line names them.
    fn arguments(&self) -> [OsString; 3] {
        arguments(self.directory.path())
    }

    /// Replays the first two ranges into the target, then commits the first `count` blocks of the
    /// third, closing after each but the last, as a replay stopped after that commit leaves it;
    /// returns the third range.
    fn stop(&self, count: usize) -> RangeInclusive<u32> {
        let (mut replay, storage) =
            Replay::open(&self.document, &self.source(), &self.target()).unwrap();
        assert_eq!(replay.start(storage, &mut io::sink()).unwrap(), 0);
        let ranges = replay.ranges();
        for (blocks, file) in &ranges[..2] {
            let input = fs::File::open(self.source().join(file.name())).unwrap();
            replay.range(input, file, blocks.clone(), &mut io::sink()).unwrap();
        }
        let (blocks, file) = &ranges[2];
        let input = fs::File::open(self.source().join(file.name())).unwrap();
        let mut received =
            Received::open(input, file, blocks.clone(), replay.source.chain()).unwrap();
        for number in blocks.clone().take(count) {
            let (finalized, body) = block(&replay.source, number).unwrap();
            let (main, children) = received.rows(number).unwrap();
            let header = finalized.header().clone();
            let target = &replay.target;
            let _ = target.close().unwrap();
            shukuzo_store::testing::commit(target, header, main, children, body, &finalized)
                .unwrap();
        }
        let closed = [replay.source.closed(), replay.target.closed()];
        drop(replay);
        assert!(closed.iter().all(|closed| closed.wait(Duration::from_secs(60))));
        blocks.clone()
    }

    /// Requires `replay` to have replayed every block into a target that keeps some of the
    /// source's files and no other, and to have left the source as it was made.
    fn replayed(&self, replay: &Replay) {
        assert_eq!(replay.target.head().map(|(number, _)| number), Some(LAST));
        let target = names(&replay.target.capture().unwrap(), &(0..=u32::MAX));
        assert!(target.is_subset(&self.names) && target.len() < self.names.len(), "{target:#?}");
        assert_eq!(names(&replay.catalogue, &(0..=u32::MAX)), self.names);
        assert_eq!(kept(&self.source()), self.kept);
    }
}

/// The chain spec and stores under `directory` as the command line names them.
fn arguments(directory: &Path) -> [OsString; 3] {
    ["spec.json", "source", "target"].map(|name| directory.join(name).into_os_string())
}

/// The content-named files in the store directory `path`, with their lengths.
fn kept(path: &Path) -> BTreeMap<String, u64> {
    let mut kept = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            let _ = kept.insert(name, entry.metadata().unwrap().len());
        }
    }
    kept
}

/// The clock `main` passes.
#[expect(clippy::disallowed_methods, reason = "the tests run the replay on the binary's clock")]
fn clock() -> Instant {
    Instant::now()
}

#[test]
fn a_replay_closes_every_range_to_the_source_files_and_prunes() {
    let fixture = fixture();
    let mut output = Vec::new();
    let mut replay = run(&fixture.arguments(), clock, &mut output).unwrap();
    fixture.replayed(&replay);
    let indexes = replay.catalogue.records().filter(|entry| {
        matches!(entry.kind, Kind::Storage(file::Storage::Changes(Entry::Index(_))))
    });
    assert_ne!(indexes.count(), 0, "{:#?}", fixture.names);
    let mut expected = Figures::default();
    for (number, (main, children)) in (1..).zip(&fixture.blocks) {
        expected.block(number, main, children);
    }
    let figures = &replay.figures;
    assert_eq!(
        (figures.rows, figures.longest, figures.heaviest, figures.preparations),
        (expected.rows, expected.longest, expected.heaviest, 2),
    );
    let output = String::from_utf8(output).unwrap();
    let lines = output.lines().filter(|line| line.starts_with("blocks ")).count();
    assert_eq!(lines, replay.ranges().len(), "{output}");
    let mut pruned = Vec::new();
    for (blocks, _) in replay.ranges() {
        replay.names(blocks, &mut pruned).unwrap();
    }
    let pruned = String::from_utf8(pruned).unwrap();
    let differing = pruned.lines().filter(|line| line.contains(" differ: the source's "));
    assert_eq!(differing.count(), replay.differing, "{pruned}");
    assert_ne!(replay.differing, 0, "{pruned}");
}

#[test]
fn a_stopped_replay_resumes_from_the_target_head() {
    let fixture = fixture();
    let blocks = fixture.stop(STOPPED);
    let mut output = Vec::new();
    let replay = run(&fixture.arguments(), clock, &mut output).unwrap();
    fixture.replayed(&replay);
    let output = String::from_utf8(output).unwrap();
    let first = output.lines().find(|line| line.starts_with("blocks "));
    assert!(first.is_some_and(|line| line.starts_with(&format!("blocks {blocks:?}:"))), "{output}");
}

#[test]
fn a_replay_stopped_after_a_range_ends_compares_the_range_when_it_resumes() {
    let fixture = fixture();
    let blocks = fixture.stop(usize::MAX);
    let (mut replay, storage) =
        Replay::open(&fixture.document, &fixture.source(), &fixture.target()).unwrap();
    // Only the completed range lacks its final file in this pre-close catalogue.
    replay.catalogue = replay.target.capture().unwrap();
    let before = names(&replay.catalogue, &blocks);
    let mut output = Vec::new();
    assert_eq!(replay.start(storage, &mut output).unwrap(), *blocks.end());
    let after = names(&replay.target.capture().unwrap(), &blocks);
    let added = after.difference(&before).next().unwrap();
    let output = String::from_utf8(output).unwrap();
    let resumed = format!("resumed after block {}: blocks {blocks:?} compared", blocks.end());
    let (compared, _) = output.split_once(&resumed).unwrap();
    assert!(compared.contains(&format!("the target's {added};")), "{output}");
    assert_eq!(replay.differing, 1);
    let closed = [replay.source.closed(), replay.target.closed()];
    drop(replay);
    assert!(closed.iter().all(|closed| closed.wait(Duration::from_secs(60))));
    let replay = run(&fixture.arguments(), clock, &mut io::sink()).unwrap();
    fixture.replayed(&replay);
}

fn close_replay(replay: Replay) {
    let closed = [replay.source.closed(), replay.target.closed()];
    drop(replay);
    assert!(closed.iter().all(|closed| closed.wait(Duration::from_secs(60))));
}

fn has_file(catalogue: &Snapshot, kind: &Kind, range: &Range) -> bool {
    catalogue.records().any(|entry| entry.kind == kind && entry.record.range == *range)
}

fn record_empty_derived(store: &Arc<Store>, entries: &[(Kind, Range)], budget: &Arc<Budget>) {
    for (kind, range) in entries {
        assert!(!has_file(&store.capture().unwrap(), kind, range));
        let _ =
            shukuzo_store::close::testing::record_rows(store, kind, range, &[], budget).unwrap();
        assert!(has_file(&store.capture().unwrap(), kind, range));
    }
}

fn assert_kept_mismatch(
    fixture: &Fixture,
    replay: Replay,
    blocks: &RangeInclusive<u32>,
    file: &File,
    budget: &Arc<Budget>,
) {
    let from = *blocks.start();
    let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&key(0)).into_owned())));
    let mut input = fs::File::open(fixture.source().join(file.name())).unwrap();
    let mut rows =
        file::read_selected_test(&mut input, replay.source.chain(), budget, (&kind, from))
            .unwrap()
            .rows;
    rows.sort_by(|one, other| (one.key(), one.block).cmp(&(other.key(), other.block)));
    let _ = rows.pop().unwrap();
    let range = Range::Changes(blocks.clone());
    let _ =
        shukuzo_store::close::testing::record_rows(&replay.target, &kind, &range, &rows, budget)
            .unwrap();
    let changed = replay
        .target
        .capture()
        .unwrap()
        .records()
        .find(|entry| entry.kind == &kind && entry.from == from && entry.record.range == range)
        .unwrap()
        .record
        .file;
    assert_ne!(*file, changed);
    close_replay(replay);
    let mut output = Vec::new();
    let failure = run(&fixture.arguments(), clock, &mut output).err().unwrap();
    assert_matches!(failure, RunError::Differing { ranges: 1 });
    let output = String::from_utf8(output).unwrap();
    assert!(
        output.contains(&format!("the source's {kind:?} from {from}: {range:?} {};", file.name())),
        "{output}"
    );
    assert!(
        output
            .contains(&format!("the target's {kind:?} from {from}: {range:?} {};", changed.name())),
        "{output}"
    );
    let mut diagnostics = Vec::new();
    assert_eq!(report(&failure, &mut diagnostics), ExitCode::FAILURE);
    assert!(String::from_utf8(diagnostics).unwrap().contains("files of 1 closed ranges differ"));
}

#[test]
fn a_resumed_replay_ignores_only_index_files() {
    let fixture = fixture();
    let replay = run(&fixture.arguments(), clock, &mut io::sink()).unwrap();
    let index = replay
        .catalogue
        .records()
        .find_map(|entry| match entry.kind {
            Kind::Storage(file::Storage::Changes(index @ Entry::Index(_))) => Some(index.clone()),
            _ => None,
        })
        .unwrap();
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let (blocks, file) = replay.ranges().pop().unwrap();
    assert_eq!(*blocks.end(), LAST);

    let target_only = [
        (
            Kind::Storage(file::Storage::Changes(Entry::Index(scale_info::Path {
                segments: vec!["keys".into(), "TargetOnly".into()],
            }))),
            Range::Changes(blocks.clone()),
        ),
        (Kind::Storage(file::Storage::Snapshot(index.clone())), Range::Snapshot(LAST - 1)),
    ];
    for (kind, range) in &target_only {
        assert!(!has_file(&replay.catalogue, kind, range));
    }
    record_empty_derived(&replay.target, &target_only, &budget);
    close_replay(replay);
    let replay = run(&fixture.arguments(), clock, &mut io::sink()).unwrap();
    fixture.replayed(&replay);
    assert_eq!(replay.differing, 0);

    close_replay(replay);
    let source_only = [
        (
            Kind::Storage(file::Storage::Changes(Entry::Index(scale_info::Path {
                segments: vec!["keys".into(), "SourceOnly".into()],
            }))),
            Range::Changes(blocks.clone()),
        ),
        (Kind::Storage(file::Storage::Snapshot(index)), Range::Snapshot(LAST)),
    ];
    {
        let (request, _) =
            Request::try_new(&fixture.document, &runtime::executor(), None, None).unwrap();
        let source = Store::open(
            &fixture.source(),
            request,
            None,
            resources(),
            None,
            &shukuzo_store::testing::OTHER_RANDOMNESS,
        )
        .unwrap();
        record_empty_derived(&source, &source_only, &budget);
        let closed = source.closed();
        drop(source);
        assert!(closed.wait(Duration::from_secs(60)));
    }
    let replay = run(&fixture.arguments(), clock, &mut io::sink()).unwrap();
    for (kind, range) in &source_only {
        assert!(has_file(&replay.catalogue, kind, range));
        assert!(!has_file(&replay.target.capture().unwrap(), kind, range));
    }
    assert_eq!(names(&replay.catalogue, &(0..=u32::MAX)), fixture.names);
    assert_eq!(replay.differing, 0);

    assert_kept_mismatch(&fixture, replay, &blocks, &file, &budget);
}

#[test]
fn a_failure_that_ends_the_store_s_progress_is_reported_with_its_cause() {
    let failure = RunError::Store(StoreError::ProgressClosed(Arc::new(StoreError::OutOfMemory)));
    let mut diagnostics = Vec::new();
    assert_eq!(report(&failure, &mut diagnostics), ExitCode::FAILURE);
    let cause = StoreError::OutOfMemory;
    assert_eq!(
        String::from_utf8(diagnostics).unwrap(),
        format!("shukuzo-replay: the store's progress ended by its own failure: {cause}\n"),
    );
}

#[test]
fn a_received_row_that_changes_nothing_is_refused_before_its_block_commits() {
    let fixture = fixture();
    let (mut replay, storage) =
        Replay::open(&fixture.document, &fixture.source(), &fixture.target()).unwrap();
    let _ = replay.start(storage, &mut io::sink()).unwrap();
    let ranges = replay.ranges();
    let (blocks, file) = ranges.iter().find(|(blocks, _)| blocks.contains(&DAMAGED)).unwrap();
    for (earlier, file) in ranges.iter().take_while(|(earlier, _)| earlier.end() < blocks.start()) {
        let input = fs::File::open(fixture.source().join(file.name())).unwrap();
        replay.range(input, file, earlier.clone(), &mut io::sink()).unwrap();
    }
    let chain = replay.source.chain();
    let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&key(0)).into_owned())));
    let mut input = fs::File::open(fixture.source().join(file.name())).unwrap();
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let read =
        file::read_selected_test(&mut input, chain, &budget, (&kind, *blocks.start())).unwrap();
    let mut rows = read.rows;
    let previous = rows.iter().find(|row| row.block == DAMAGED - 1).unwrap();
    let unchanged = Row::try_new(previous.key(), DAMAGED, previous.payload(), ALLOWANCE).unwrap();
    rows.push(unchanged);
    rows.sort_by(|one, other| (one.key(), one.block).cmp(&(other.key(), other.block)));
    let path = fixture.directory.path().join("damaged");
    let mut damaged = fs::File::create_new(&path).unwrap();
    let range = Range::Changes(blocks.clone());
    let pending = fixture.directory.path();
    let file =
        file::write_test(&mut damaged, pending, chain, &kind, &range, &rows, ALLOWANCE).unwrap();
    let input = fs::File::open(&path).unwrap();
    let failure = replay.range(input, &file, blocks.clone(), &mut io::sink()).unwrap_err();
    assert_matches!(failure, RunError::Store(StoreError::InexactBlock { block: DAMAGED }));
    assert_eq!(replay.target.head().map(|(number, _)| number), Some(DAMAGED - 1));
}

#[test]
fn parse_status_rejects_a_missing_or_malformed_first_match() {
    let expected =
        format!("shukuzo-replay: cannot read /proc/self/status: {}\n", io::ErrorKind::InvalidData);
    for status in ["VmHWM: 42 kB\n", "VmRSS: bad kB\nVmRSS: 42 kB\n"] {
        let result = parse_status(status.as_bytes(), RESIDENT);
        assert_matches!(result, Err(RunError::MalformedStatus), "{status:?}");
        let mut diagnostics = Vec::new();
        let code = report(&result.unwrap_err(), &mut diagnostics);
        assert_eq!(code, ExitCode::FAILURE, "{status:?}");
        assert_eq!(diagnostics, expected.as_bytes(), "{status:?}");
    }
}

#[test]
fn run_takes_a_chain_spec_and_two_stores() {
    let failure = run(&[OsString::from("spec.json")], clock, &mut Vec::new()).err();
    assert_matches!(failure, Some(RunError::Usage { count: 1 }));
}

#[test]
fn run_refuses_a_chain_spec_it_cannot_read() {
    let directory = shukuzo_test_utils::directory::scratch();
    let failure = run(&arguments(directory.path()), clock, &mut Vec::new()).err();
    assert_matches!(failure, Some(RunError::Read { path: _, source: _ }));
}
