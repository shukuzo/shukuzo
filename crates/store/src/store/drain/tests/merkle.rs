use std::collections::BTreeMap;
use std::sync::Arc;

use redb::ReadableTable as _;
use shukuzo_core::merkle::{MerkleValues, StorageBytes};
use sp_state_machine::StorageCollection;
use sp_storage::ChildInfo;

use crate::changes::Changes;
use crate::store::MERKLE;
use crate::store::drain::tests::History;
use crate::{Store, file};

pub(crate) type Values = BTreeMap<Vec<u8>, StorageBytes<Vec<u8>>>;

pub(crate) fn inventory(store: &Store) -> Values {
    let published = store.core.published.load();
    let table = published.read.open_table(MERKLE).unwrap();
    let mut rows = Values::new();
    for row in table.iter().unwrap() {
        let (key, value) = row.unwrap();
        let _ = rows.insert(Vec::from(key.value()), value.value().into_owned());
    }
    rows
}

fn values(merkle: &MerkleValues) -> Values {
    let mut rows = Values::new();
    for element in merkle.elements().iter() {
        let _ = rows.insert(Vec::from(element.key()), element.value().into_owned());
    }
    rows
}

pub(crate) fn successor(parent: &Values, blocks: &[Arc<Changes>]) -> Values {
    let mut merkle =
        crate::verify::tests::materialize(parent, &mut shukuzo_core::memory::Charge::default())
            .unwrap();
    for block in blocks {
        merkle = merkle.apply(block.merkle_delta(), |key, _| key.len() * 2).unwrap();
    }
    values(&merkle)
}

#[test]
fn drain_repositions_equal_bytes_from_different_depths() {
    let prefix = [0x30; 32];
    let old = [prefix.as_slice(), &[0x55]].concat();
    let new = [prefix.as_slice(), &prefix[1..], &[0x55]].concat();
    let value = vec![7; 64];
    let mut history = History::new(32, vec![(None, vec![(old.clone(), Some(value.clone()))])]);
    let parent = inventory(&history.store);
    let _ = history.commit(vec![(old.clone(), None), (new.clone(), Some(value))], Vec::new());
    for _ in 33_i32..64_i32 {
        let _ = history.commit(Vec::new(), Vec::new());
    }
    let blocks = {
        let crate::store::LiveGeneration { ordinal: _, blocks: _, generation } =
            history.store.overlay.read().frozen().unwrap();
        generation.payloads().unwrap()
    };
    let before = &parent[prefix.as_slice()];
    let changed = blocks[0]
        .merkle_rows()
        .find(|crate::changes::MerkleRow { key, value: _ }| *key == prefix.as_slice())
        .unwrap()
        .value;
    assert_eq!(
        changed,
        Some(StorageBytes { hashed: before.hashed, bytes: before.bytes.as_slice() })
    );
    let expected = successor(&parent, &blocks);
    assert_ne!(expected.get(prefix.as_slice()), Some(before));
    let native =
        crate::verify::tests::materialize(&expected, &mut shukuzo_core::memory::Charge::default())
            .unwrap();
    assert_eq!(native.root(), history.states.last().unwrap().0.state_root);
    {
        let closing = history.store.closing.lock();
        assert!(history.store.drain(&closing, None).unwrap());
    }
    assert_eq!(history.store.core.published.load().published.drained(), 63);
    assert_eq!(inventory(&history.store), expected);
    history.verify(&[old.clone(), new.clone()], &[]);
    drop(blocks);
    let history = history.reopened();
    assert_eq!(inventory(&history.store), expected);
    history.verify(&[old, new], &[]);
}

#[derive(Debug, Clone, Copy)]
enum Case {
    Lone,
    Short,
    InsertNeighbor,
    DeleteNeighbor,
}

struct Keys {
    first: Vec<u8>,
    neighbor: Vec<u8>,
    last: Vec<u8>,
}

type Writes = Vec<(Option<ChildInfo>, StorageCollection)>;

type FileRows = Vec<(Vec<u8>, u32, Option<StorageBytes<Vec<u8>>>)>;

fn initial_writes(case: Case, child: &ChildInfo, keys: &Keys) -> Writes {
    match case {
        Case::Lone => Vec::new(),
        Case::Short => vec![(None, vec![(Vec::from(b"short"), Some(vec![3; 64]))])],
        Case::InsertNeighbor | Case::DeleteNeighbor => {
            let mut main = vec![
                (keys.first.clone(), Some(vec![1; 200])),
                (keys.last.clone(), Some(vec![2; 200])),
            ];
            let mut initial = Vec::new();
            if matches!(case, Case::DeleteNeighbor) {
                main.push((keys.neighbor.clone(), Some(vec![5; 200])));
                initial.push((Some(child.clone()), vec![(Vec::from(b"key"), Some(vec![4; 200]))]));
            }
            initial.push((None, main));
            initial
        }
    }
}

fn commit_blocks(history: &mut History, case: Case, child: &ChildInfo, neighbor: &[u8]) {
    for number in 32..64_u32 {
        let byte = u8::try_from(number).unwrap();
        let short = if number % 2 == 0 { Some(vec![byte; 64]) } else { None };
        let main = match case {
            Case::Lone => Vec::new(),
            Case::Short => vec![(Vec::from(b"short"), short)],
            Case::InsertNeighbor | Case::DeleteNeighbor => vec![
                (
                    Vec::from(neighbor),
                    if (number % 2 == 0) == matches!(case, Case::DeleteNeighbor) {
                        Some(vec![byte; 200])
                    } else {
                        None
                    },
                ),
                (Vec::from(b"short"), short),
            ],
        };
        let children = if matches!(case, Case::InsertNeighbor | Case::DeleteNeighbor) {
            vec![(
                child.clone(),
                vec![(
                    Vec::from(b"key"),
                    if (number % 4 < 2) == matches!(case, Case::InsertNeighbor) {
                        None
                    } else {
                        Some(vec![byte; 200])
                    },
                )],
            )]
        } else {
            Vec::new()
        };
        let _ = history.commit(main, children);
    }
}

fn stored_rows(history: &History) -> FileRows {
    let published = history.store.core.published.load();
    let kind = file::Kind::Chain(file::Chain::Merkle);
    let kept = published.published.catalogue.get(&(kind.clone(), 32)).unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test reads back a file the store wrote in its own scratch directory"
    )]
    let bytes =
        std::fs::read(history.store.core.directory.join(kept.record().file.name())).unwrap();
    let (_, _, rows) = crate::close::tests::selected_native(&bytes, Some((&kind, 32)));
    let mut actual = Vec::new();
    for row in rows {
        let value = file::storage(row.payload()).unwrap().map(StorageBytes::into_owned);
        actual.push((Vec::from(row.key()), row.block, value));
    }
    actual
}

fn expected_file_rows(parent_rows: Values, blocks: &[Arc<Changes>]) -> FileRows {
    let mut rows: FileRows = parent_rows
        .into_iter()
        .map(|(key, value)| (key, 31, Some(value)))
        .chain(blocks.iter().flat_map(|changes| {
            changes.merkle_rows().map(|crate::changes::MerkleRow { key, value }| {
                (Vec::from(key), changes.number(), value.map(StorageBytes::into_owned))
            })
        }))
        .collect();
    rows.sort_unstable_by(|left, right| (&left.0, left.1).cmp(&(&right.0, right.1)));
    rows
}

#[test]
fn drain_merkle_rows_and_files_match_native_successors() {
    let child = ChildInfo::new_default(b"merkle");
    let mut prefix = [0x10; 32];
    prefix[31] = 0x11;
    let keys = Keys {
        first: [&[0x10; 32][..], &[0x55; 80]].concat(),
        neighbor: [&prefix[..], &[0x33; 80]].concat(),
        last: [&[0x30; 32][..], &[0x77; 80]].concat(),
    };
    for case in [Case::Lone, Case::Short, Case::InsertNeighbor, Case::DeleteNeighbor] {
        let mut history = History::new(32, initial_writes(case, &child, &keys));
        let parent_rows = inventory(&history.store);
        let parent = crate::verify::tests::materialize(
            &parent_rows,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap();
        if matches!(case, Case::Lone) {
            assert_eq!(parent.elements().len(), 1);
        }
        assert_eq!(parent.root(), history.states[0].0.state_root);
        commit_blocks(&mut history, case, &child, &keys.neighbor);
        let crate::store::LiveGeneration { ordinal: _, blocks: _, generation } =
            history.store.overlay.read().frozen().unwrap();
        let blocks = generation.payloads().unwrap();
        let mut expected = parent.clone();
        // reason: each payload is one block committed after the genesis state, so the headers
        // after the first pair with the payloads one to one.
        for (block, (header, _)) in blocks.iter().zip(&history.states[1..]) {
            expected = expected.apply(block.merkle_delta(), |key, _| key.len() * 2).unwrap();
            assert_eq!(expected.root(), header.state_root);
        }
        let reference = shukuzo_test_utils::directory::scratch();
        let written = crate::close::segment::write(
            &history.store,
            reference.path(),
            crate::close::Flush::Unflushed,
            &blocks,
            || Ok(parent.elements().iter().cloned().map(Ok)),
        )
        .unwrap();
        {
            let closing = history.store.closing.lock();
            assert!(history.store.drain(&closing, None).unwrap());
            assert!(!history.store.drain(&closing, None).unwrap());
        }
        assert_eq!(inventory(&history.store), values(&expected));
        let published = history.store.core.published.load();
        for file in &written {
            let actual = published.published.catalogue.get(&(file.kind().clone(), 32)).unwrap();
            assert_eq!(
                actual.record().file,
                file.record().file,
                "case {case:?}: {:?}",
                file.kind()
            );
        }
        assert_eq!(
            stored_rows(&history),
            expected_file_rows(parent_rows, &blocks),
            "case {case:?}"
        );
    }
}
