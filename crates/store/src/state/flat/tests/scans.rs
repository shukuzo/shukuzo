//! What a key-order scan costs at the head, in the open range below it, in a closed range and in
//! the oldest range: its first key, its step, a walk reopened per page as `state_getKeysPaged`
//! reopens it, the rows its merge examines and the pages it reads.

use crate::state::flat::tests::reads::{N, Writes, commit, value};
use crate::state::{BlockTrie, FlatStorage};
use crate::store::drain::tests::History;
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;

/// The large map's keys.
const MAP: u16 = 1_500;
/// The keys a `state_getKeysPaged` page returns.
const PAGE: usize = 1_000;
/// The steps a walk takes between two rounds of closing ranges.
const STEPS: u16 = 200;

fn map_key(index: u16) -> Vec<u8> {
    [[0x52; 32].as_slice(), &index.to_be_bytes()].concat()
}

fn small_key(index: u8) -> Vec<u8> {
    [[0x51; 32].as_slice(), &[index]].concat()
}

fn state(history: &History, block: u32) -> BlockTrie<FlatStorage> {
    let (header, _) = history.states.iter().find(|(header, _)| header.number == block).unwrap();
    sc_client_api::backend::Backend::state_at(
        &*history.store,
        header.hash(),
        sc_client_api::TrieCacheContext::Untrusted,
    )
    .unwrap()
}

/// The keys of `prefix` after `from`, at most `keys`, through `next_storage_key`.
fn walk(state: &BlockTrie<FlatStorage>, prefix: &[u8], from: &[u8], keys: usize) -> Vec<Vec<u8>> {
    let mut found = Vec::with_capacity(keys);
    let mut at = Vec::from(from);
    while found.len() < keys {
        match state.next_storage_key(&at).unwrap() {
            Some(key) if key.starts_with(prefix) => {
                at.clone_from(&key);
                found.push(key);
            }
            _ => break,
        }
    }
    found
}

/// One entry's scan at one block.
#[derive(Debug)]
struct Scan {
    /// Rows the merge examined and values it read, per key returned.
    examined: f64,
    valued: f64,
}

fn scan(history: &History, prefix: &[u8], block: u32, expected: &[Vec<u8>]) -> Scan {
    let keys = expected.len();
    let continuous = state(history, block);
    assert_eq!(
        continuous.next_storage_key(prefix).unwrap().as_ref(),
        expected.first(),
        "first key at {block}"
    );
    crate::probe::tests::clear(crate::probe::Site::MergeRowExamined);
    crate::probe::tests::clear(crate::probe::Site::MergeValueRead);
    let head = walk(&continuous, prefix, prefix, 1);
    let rest = walk(&continuous, prefix, &head[0], keys);
    assert_eq!([head, rest].concat(), expected, "walk at {block}");
    let (examined, valued) = (
        crate::probe::tests::counted(crate::probe::Site::MergeRowExamined),
        crate::probe::tests::counted(crate::probe::Site::MergeValueRead),
    );
    let mut from = Vec::from(prefix);
    let mut found = Vec::new();
    loop {
        let page = walk(&state(history, block), prefix, &from, PAGE);
        let Some(last) = page.last() else { break };
        from.clone_from(last);
        let full = page.len() == PAGE;
        found.extend(page);
        if !full {
            break;
        }
    }
    assert_eq!(found, expected, "paged walk at {block}");
    Scan { examined: per_key(examined, keys), valued: per_key(valued, keys) }
}

/// `count` per each of `keys`.
fn per_key(count: usize, keys: usize) -> f64 {
    let count = u32::try_from(count).expect("a count of rows in a test fits u32");
    let keys = u32::try_from(keys).expect("a count of keys in a test fits u32");
    f64::from(count) / f64::from(keys)
}

/// The index of a map key a block's number selects, within the map.
fn below_map(number: u32) -> u16 {
    u16::try_from(number % u32::from(MAP)).expect("a remainder below the map's size fits u16")
}

/// A block's writes in the scan test: two map keys and a small key.
fn scan_writes(block: u32) -> Writes {
    let small = u8::try_from(block % 3).expect("a remainder below three fits u8");
    Writes {
        main: vec![
            (map_key(below_map(block * 7)), Some(value(block))),
            (map_key(below_map(block * 13 + 1)), Some(value(block))),
            (small_key(small), Some(value(block))),
        ],
        children: Vec::new(),
    }
}

/// A small entry rewritten every block, so its snapshot follows each range, and a large map of
/// which each block rewrites two keys, so its snapshot stays at import, scanned at the head, in the
/// open range below it, in a closed range and in the oldest range, continuously and reopened per
/// page: the merge reads a value only for the key it returns, and the rows it examines per key
/// returned stay within the snapshot rule. An entry with no keys at the block answers no key.
#[test]
fn examine_bounded_rows_at_every_block() {
    let child = ChildInfo::new_default(b"child");
    let mut history = History::new(
        N,
        vec![(
            None,
            (0..MAP)
                .map(|index| (map_key(index), Some(vec![7; 40])))
                .chain((0..3).map(|index| (small_key(index), Some(vec![8; 40]))))
                .collect(),
        )],
    );
    commit(&mut history, N..=4 * N - 1, scan_writes, &child);
    history.store.close_all().unwrap();
    // The head range stays open: its first segment drains, its next blocks stay in their
    // generation.
    commit(&mut history, 4 * N..=4 * N + 40, scan_writes, &child);
    let places =
        [("head", 4 * N + 39), ("open", 4 * N + 10), ("closed", 3 * N + 30), ("oldest", N + 30)];
    let mut scans = Vec::new();
    for (name, prefix) in [("small", [0x51; 32]), ("map", [0x52; 32])] {
        for (place, block) in places {
            let (_, sdk) =
                history.states.iter().find(|(header, _)| header.number == block).unwrap();
            let mut args = sp_state_machine::IterArgs::default();
            args.prefix = Some(&prefix);
            let expected = sdk.keys(args).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
            scans.push((name, place, scan(&history, &prefix, block, &expected)));
        }
    }
    // The range files' entry directory: an entry with no keys at the block answers a scan.
    let empty = [0xFE; 32];
    for (_, block) in places.into_iter().filter(|(place, _)| *place != "open") {
        let key = state(&history, block).next_storage_key(&empty).unwrap();
        assert!(key.is_none_or(|key| !key.starts_with(&empty)), "the entry has no keys at {block}");
    }
    let examined_bound = 1.0_f64
        + f64::from(u32::try_from(crate::close::SNAPSHOT_MULTIPLE).expect("the multiple is small"));
    let mut failures = Vec::new();
    for name in ["small", "map"] {
        for (place, _) in places {
            let scan = at(&scans, name, place);
            if scan.valued > valued_bound(name) {
                failures.push(format!(
                    "{name} at {place} reads {} values per key returned",
                    scan.valued
                ));
            }
            if scan.examined > examined_bound {
                failures.push(format!(
                    "{name} at {place} examines {} rows per key returned",
                    scan.examined
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The scan measured for `name` at `place`.
fn at<'scans>(scans: &'scans [(&str, &str, Scan)], name: &str, place: &str) -> &'scans Scan {
    &scans.iter().find(|(held, at, _)| *held == name && *at == place).unwrap().2
}

// reason: a value is read only for a returned key (target 1.0); a walk's last step hands out
// the first key past its prefix with its value, which for the small entry's three keys is a
// third of a value per key.
fn valued_bound(name: &str) -> f64 {
    match name {
        "small" => 1.34_f64,
        _ => 1.0_f64,
    }
}

/// A State's walk reads each key's value when it hands the key out, through the sources its
/// batch merged: ranges closing between steps, which replace the open range's sources and move
/// the publication, leave every handed value the block's.
#[test]
fn handed_values_are_the_blocks_while_ranges_close() {
    let child = ChildInfo::new_default(b"child");
    let mut history = History::new(
        N,
        vec![(None, (0..MAP).map(|index| (map_key(index), Some(vec![7; 40]))).collect())],
    );
    commit(&mut history, N..=4 * N - 1, rewrite_writes, &child);
    history.store.close_all().unwrap();
    commit(&mut history, 4 * N..=4 * N + 40, rewrite_writes, &child);
    let prefix = [0x52; 32];
    // The head range's generation, its drained segment, and a closed range.
    let blocks = [4 * N + 39, 4 * N + 10, 3 * N + 30];
    let states = blocks.map(|block| state(&history, block));
    let expected = blocks.map(|block| handed(&history, &prefix, block));
    let mut ats = [Vec::from(prefix), Vec::from(prefix), Vec::from(prefix)];
    let mut found = [0, 0, 0];
    for round in 0..3 {
        for (index, block) in blocks.into_iter().enumerate() {
            for _ in 0..STEPS {
                let key = states[index].next_storage_key(&ats[index]).unwrap().unwrap();
                let value = states[index].storage(&key).unwrap();
                let (want, wanted) = &expected[index][found[index]];
                assert_eq!(&key, want, "key {} at {block}", found[index]);
                assert_eq!(&value, wanted, "the value of {key:?} at {block}");
                found[index] += 1;
                ats[index] = key;
            }
        }
        // The open range closes and later blocks join: the next steps resume after the
        // publication moved.
        let next = 4 * N + 41 + round * N;
        commit(&mut history, next..=next + N - 1, rewrite_writes, &child);
        history.store.close_all().unwrap();
    }
    assert_eq!(found, [600, 600, 600]);
}

/// A block's writes in the closing-ranges test: one map key rewritten and another deleted.
fn rewrite_writes(block: u32) -> Writes {
    Writes {
        main: vec![
            (map_key(below_map(block * 7)), Some(value(block))),
            (map_key(below_map(block * 13 + 1)), None),
        ],
        children: Vec::new(),
    }
}

/// The keys of `prefix` at `block` with the values the SDK state holds for them.
fn handed(history: &History, prefix: &[u8], block: u32) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let (_, sdk) = history.states.iter().find(|(header, _)| header.number == block).unwrap();
    let mut args = sp_state_machine::IterArgs::default();
    args.prefix = Some(prefix);
    let mut pairs = Vec::new();
    for key in sdk.keys(args).unwrap() {
        let key = key.unwrap();
        let value = sdk.storage(&key).unwrap();
        pairs.push((key, value));
    }
    pairs
}
