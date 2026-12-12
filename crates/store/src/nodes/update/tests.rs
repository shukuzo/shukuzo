use crate::nodes::head::Payload;
use crate::nodes::head::tests::Table;
use crate::nodes::update::{Key, PriorRows, TrieUpdate, normalized, transition};
use core::assert_matches;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, backend::AsTrieBackend as _};
use sp_storage::{ChildInfo, StateVersion};

impl TrieUpdate {
    /// The update's merkle delta over the state `parent`: from its tries where it computed them
    /// in memory, else from the nodes `parent` reads.
    pub(crate) fn delta(
        &self,
        version: StateVersion,
        parent: &crate::state::FlatStorage,
    ) -> Result<crate::unfinalized::MerkleDelta, crate::StoreError> {
        match self.head {
            Some(_) => self.merkle_over(version, parent),
            None => self.merkle(version, &|hash, prefix| parent.node(None, hash, &prefix)),
        }
    }
}

#[test]
fn root_result_key_binds_parent_version_main_and_children() {
    let parent = H256::repeat_byte(1);
    let main = vec![(b"key".to_vec(), Some(vec![2]))];
    let children = vec![(b"child".to_vec(), main.clone())];
    let key = Key::new(&parent, StateVersion::V1);
    assert!(key != Key::new(&H256::repeat_byte(3), StateVersion::V1));
    assert!(key != Key::new(&parent, StateVersion::V0));
    let mut update = TrieUpdate::unchanged(&parent, None);
    update.main = vec![
        (ChildInfo::new_default(b"child").prefixed_storage_key().into_inner(), Some(vec![7; 32])),
        main[0].clone(),
    ];
    update.children = children.clone();
    assert!(!update.requested(&[(b"key".to_vec(), Some(vec![4]))], &children));
    assert!(!update.requested(&main, &Vec::new()));
    let (main, children) = normalized(
        vec![(b"key".to_vec(), None), main[0].clone()],
        vec![(b"child".to_vec(), Vec::new()), children[0].clone()],
    );
    assert!(key == Key::new(&parent, StateVersion::V1));
    assert!(update.requested(&main, &children));
}

#[test]
fn updates_preserve_sdk_records_and_old_value_forms() {
    let child = ChildInfo::new_default(b"child");
    let mut parent = sp_state_machine::new_in_mem::<BlakeTwo256>();
    parent.insert(
        vec![
            (None, vec![(b"inline".to_vec(), Some(vec![3; 64]))]),
            (Some(child.clone()), vec![(b"old".to_vec(), Some(vec![4; 64]))]),
        ],
        StateVersion::V0,
    );
    parent.insert(vec![(None, vec![(b"hashed".to_vec(), Some(vec![5; 64]))])], StateVersion::V1);
    for version in [StateVersion::V0, StateVersion::V1] {
        let main = vec![
            (b"inline".to_vec(), Some(vec![3; 64])),
            (b"hashed".to_vec(), Some(vec![5; 64])),
            (b"absent".to_vec(), None),
            (b"new".to_vec(), Some(vec![6; 64])),
        ];
        let children = vec![(
            child.storage_key().to_vec(),
            vec![(b"old".to_vec(), Some(vec![4; 64])), (b"new".to_vec(), Some(vec![7; 64]))],
        )];
        let (main, children) = normalized(main, children);
        let (expected, mut records) = parent.full_storage_root(
            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            children.iter().map(|(_, delta)| {
                (&child, delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
            }),
            version,
        );
        let read = |hash: &H256, prefix: hash_db::Prefix<'_>| {
            Ok(hash_db::HashDB::get(parent.as_trie_backend().backend_storage(), hash, prefix))
        };
        let mut result = TrieUpdate::compute(parent.root(), None, main, children, version, &read)
            .unwrap()
            .canonicalized(version, &read)
            .unwrap();
        assert_eq!(result.root, expected);
        assert_eq!(result.transaction.drain(), records.drain());
        assert!(!result.main.iter().any(|(key, _)| key == b"absent"));
        assert_eq!(
            result.main.iter().any(|(key, _)| key == b"inline"),
            version == StateVersion::V1,
        );
        assert_eq!(
            result.main.iter().any(|(key, _)| key == b"hashed"),
            version == StateVersion::V0,
        );
    }
}

#[test]
fn unchanged_writes_leave_no_rows_and_the_sdk_records() {
    let mut parent = sp_state_machine::new_in_mem::<BlakeTwo256>();
    parent.insert(vec![(None, vec![(b"key".to_vec(), Some(vec![3; 64]))])], StateVersion::V1);
    let (main, children) = normalized(
        vec![(b"key".to_vec(), Some(vec![3; 64])), (b"absent".to_vec(), None)],
        Vec::new(),
    );
    let (root, mut transaction) = parent.full_storage_root(
        main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    let expected = transaction.drain();
    let read = |hash: &H256, prefix: hash_db::Prefix<'_>| {
        Ok(hash_db::HashDB::get(parent.as_trie_backend().backend_storage(), hash, prefix))
    };
    let mut computed =
        TrieUpdate::compute(parent.root(), None, main, children, StateVersion::V1, &read)
            .unwrap()
            .canonicalized(StateVersion::V1, &read)
            .unwrap();
    assert_eq!(computed.root, root);
    assert_eq!(computed.transaction.drain(), expected);
    assert_eq!(computed.main, []);
}

#[test]
fn missing_old_capture_is_not_authenticated_absence() {
    let mut rows = vec![(b"missing".to_vec(), None)];
    assert!(
        transition(
            &mut rows,
            PriorRows { old: Vec::new(), taken: Vec::new() },
            StateVersion::V1,
            &mut |_, _, _| {},
        )
        .is_err_and(|error| matches!(error, crate::StoreError::MissingRecord))
    );
    assert_eq!(rows.len(), 1);
    let rewritten = transition(
        &mut rows,
        PriorRows { old: vec![None], taken: Vec::new() },
        StateVersion::V1,
        &mut |_, _, _| {},
    )
    .unwrap();
    assert_eq!(rows, []);
    assert!(rewritten, "the dropped removal is a rewrite");
}

#[test]
fn transition_drops_rows_that_write_the_held_form_again() {
    use trie_db::triedbmut::Value;
    let rows = vec![
        (b"absent".to_vec(), None),
        (b"changed".to_vec(), Some(vec![2; 40])),
        (b"inline".to_vec(), Some(vec![3; 40])),
        (b"new".to_vec(), Some(vec![4; 40])),
        (b"same".to_vec(), Some(vec![1; 40])),
    ];
    let old = vec![
        None,
        Some(Value::Node(BlakeTwo256::hash(&[5; 40]))),
        Some(Value::Inline(vec![3; 40].into())),
        None,
        Some(Value::Node(BlakeTwo256::hash(&[1; 40]))),
    ];
    let mut kept = rows.clone();
    let mut changes = Vec::new();
    let rewritten = transition(
        &mut kept,
        PriorRows { old, taken: Vec::new() },
        StateVersion::V1,
        &mut |key, was, value| changes.push((key.to_vec(), was, value.map(<[u8]>::to_vec))),
    )
    .unwrap();
    assert!(rewritten, "the dropped rows are a rewrite");
    assert_eq!(kept, rows[1..4]);
    assert_eq!(
        changes,
        [
            (b"changed".to_vec(), true, Some(vec![2; 40])),
            (b"inline".to_vec(), true, Some(vec![3; 40])),
            (b"new".to_vec(), false, Some(vec![4; 40])),
        ]
    );
}

type Delta = (sp_state_machine::StorageCollection, sp_state_machine::ChildStorageCollection);

/// Each delta's update over `parent`, the first direct and every later one continuing the one
/// before it, equals the direct update of that delta (`compare`: root, rows, old values,
/// references, non-zero records and journal bytes), and each direct update equals the SDK's.
fn continued(
    parent: &sp_state_machine::InMemoryBackend<BlakeTwo256>,
    deltas: &[Delta],
    version: StateVersion,
) {
    let read = |hash: &H256, prefix: hash_db::Prefix<'_>| {
        Ok(hash_db::HashDB::get(parent.as_trie_backend().backend_storage(), hash, prefix))
    };
    let stored = Stored::of(parent);
    let head = stored.head();
    let mut previous: Option<TrieUpdate> = None;
    let mut previous_over: Option<TrieUpdate> = None;
    for (main, children) in deltas {
        let (main, children) = normalized(main.clone(), children.clone());
        let infos =
            children.iter().map(|(child, _)| ChildInfo::new_default(child)).collect::<Vec<_>>();
        let (expected, mut records) = parent.full_storage_root(
            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            infos.iter().zip(&children).map(|(info, (_, rows))| {
                (info, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
            }),
            version,
        );
        let direct = TrieUpdate::compute(
            parent.root(),
            None,
            main.clone(),
            children.clone(),
            version,
            &read,
        )
        .unwrap();
        assert_eq!(direct.root, expected);
        assert_eq!(direct.transaction.clone().drain(), records.drain());
        let direct_over =
            TrieUpdate::over(&head, None, &stored, main.clone(), children.clone(), version)
                .unwrap();
        assert_eq!(direct_over.root, expected);
        assert!(direct_over.main == direct.main, "rows over the head");
        assert_eq!(direct_over.taken, direct.taken, "taken values over the head");
        assert_eq!(direct_over.lost, direct.lost, "lost children over the head");
        if let (Some(node), Some(over)) = (&previous, &previous_over) {
            let mut successors =
                crate::nodes::update::successors::Successors::new(parent.root(), &read);
            let by_nodes = node
                .continued_by(&main, &children, |key| {
                    Ok(successors
                        .first_from(key)?
                        .is_some_and(|found| found != key && found.starts_with(key)))
                })
                .unwrap();
            let by_rows = over
                .continued_by(&main, &children, |key| {
                    crate::nodes::head::Rows::extends_absent(&stored.main, key)
                })
                .unwrap();
            assert_eq!(by_nodes, by_rows, "continuation by nodes and by rows");
        }
        let over = TrieUpdate::over(
            &head,
            previous_over,
            &stored,
            main.clone(),
            children.clone(),
            version,
        )
        .unwrap();
        same_over(&over, &direct_over);
        previous_over = Some(over);
        let update =
            TrieUpdate::compute(parent.root(), previous, main, children, version, &read).unwrap();
        compare(&update, direct, version, &read).unwrap();
        previous = Some(update);
    }
}

/// Asserts that a continued update computed in memory equals the direct one: its root, rows, old
/// values, taken values, lost children and tries.
fn same_over(continued: &TrieUpdate, direct: &TrieUpdate) {
    let roots = |update: &TrieUpdate| {
        let head = update.head.as_ref().expect("an update over a head keeps its tries");
        let children = head.children.iter().map(|(child, trie)| (child.clone(), *trie.root()));
        (*head.main.root(), children.collect::<Vec<_>>())
    };
    assert_eq!(continued.root, direct.root, "continued root over the head");
    assert!(continued.main == direct.main, "continued rows over the head");
    assert!(continued.children == direct.children, "continued child rows over the head");
    assert!(continued.old == direct.old, "continued old values over the head");
    assert_eq!(continued.taken, direct.taken, "continued taken values over the head");
    assert_eq!(continued.lost, direct.lost, "continued lost children over the head");
    assert_eq!(roots(continued), roots(direct), "continued tries over the head");
}

/// A parent's rows with their stored forms: the main trie's and each child's by its unprefixed
/// storage key.
struct Stored {
    main: Table,
    children: std::collections::BTreeMap<Vec<u8>, Table>,
}

impl crate::nodes::head::Source for Stored {
    type Rows<'source> = Table;

    fn rows<'source>(&'source self, child: Option<&'source ChildInfo>) -> Table {
        match child {
            None => self.main.clone(),
            Some(info) => self.children.get(info.storage_key()).cloned().unwrap_or_default(),
        }
    }
}

impl Stored {
    fn of(parent: &sp_state_machine::InMemoryBackend<BlakeTwo256>) -> Self {
        let main = table(parent, parent.root(), None);
        let children = main
            .held()
            .iter()
            .filter_map(|(key, (bytes, _))| {
                let child = key
                    .strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)?;
                let info = ChildInfo::new_default(child);
                Some((Vec::from(child), table(parent, &H256::from_slice(bytes), Some(&info))))
            })
            .collect();
        Self { main, children }
    }

    fn head(&self) -> crate::nodes::head::Head {
        let trie = |table: &Table| {
            let rows =
                table.held().iter().map(|(key, (_, stored))| Ok((key.clone(), stored.clone())));
            crate::nodes::head::Trie::build(rows).unwrap()
        };
        let children = self.children.iter().map(|(child, rows)| (child.clone(), trie(rows)));
        crate::nodes::head::Head {
            main: trie(&self.main),
            children: std::sync::Arc::new(children.collect()),
        }
    }
}

/// The rows of the trie at `root`, the main trie or the child `child`, each with its bytes and its
/// stored form.
fn table(
    parent: &sp_state_machine::InMemoryBackend<BlakeTwo256>,
    root: &H256,
    child: Option<&ChildInfo>,
) -> Table {
    use trie_db::node::{Node, Value};
    let storage = parent.backend_storage();
    let spaced;
    let db: &dyn hash_db::HashDBRef<BlakeTwo256, Vec<u8>> = match child {
        None => storage,
        Some(info) => {
            spaced = sp_trie::KeySpacedDB::new(storage, info.keyspace());
            &spaced
        }
    };
    let trie = sp_trie::TrieDBBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(db, root).build();
    let mut rows = std::collections::BTreeMap::new();
    for item in trie_db::TrieDBNodeIterator::new(&trie).unwrap() {
        let (mut key, _, node) = item.unwrap();
        let (partial, value) = match node.node() {
            Node::Leaf(partial, value) => (partial, Some(value)),
            Node::NibbledBranch(partial, _, value) => (partial, value),
            Node::Empty | Node::Extension(..) | Node::Branch(..) => continue,
        };
        let Some(value) = value else { continue };
        key.append_partial(partial.right());
        let key = Vec::from(key.inner());
        let bytes = match child {
            None => parent.storage(&key),
            Some(info) => parent.child_storage(info, &key),
        };
        let stored = match value {
            Value::Inline(bytes) => Payload::Inline(Box::from(bytes)),
            Value::Node(hash) => Payload::Hashed(H256::from_slice(hash)),
        };
        let _ = rows.insert(key, (bytes.unwrap().expect("a trie's value is stored"), stored));
    }
    Table::new(rows)
}

/// Whether deleting `key` stays inside trie-db 0.30's domain on any trie of these tests: a key
/// the parent holds, or one of the longest keys, which no key extends. trie-db panics deleting an
/// absent key that ends at the slot of a branch with a value (`remove_inspector`,
/// triedbmut.rs:1372-1375), in the SDK's update as in Shukuzo's.
fn deletable(key: &[u8], held: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>) -> bool {
    key.len() == 3 || held.contains_key(key)
}

/// xorshift64 test values.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }

    /// A value across the inline node boundary (32 bytes) and the V1 value threshold (33).
    fn value(&mut self) -> Vec<u8> {
        let length = [0, 1, 31, 32, 33, 34, 70][self.below(7)];
        vec![1 + u8::try_from(self.below(2)).unwrap(); length]
    }

    /// Keys sharing nibbles, so updates split, collapse and re-split branches.
    fn key(&mut self) -> Vec<u8> {
        (0..self.below(4)).map(|_| [0x00, 0x01, 0x10, 0x11, 0xFF][self.below(5)]).collect()
    }

    /// A delta of up to `size` rows: values, deletions and identical rewrites of `held`.
    fn rows(
        &mut self,
        size: usize,
        held: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
    ) -> sp_state_machine::StorageCollection {
        (0..self.below(size + 1))
            .map(|_| {
                let key = match held.keys().nth(self.below(held.len() + 1)) {
                    Some(key) if self.below(2) == 0 => key.clone(),
                    _ => self.key(),
                };
                let value = match self.below(4) {
                    0 if deletable(&key, held) => None,
                    1 if held.contains_key(&key) => held.get(&key).cloned(),
                    _ => Some(self.value()),
                };
                (key, value)
            })
            .collect()
    }

    /// The next delta of a block: `previous` with some rows kept, rewritten or dropped, and new
    /// rows; or every key of the parent and of `previous` deleted.
    fn next_rows(
        &mut self,
        previous: &sp_state_machine::StorageCollection,
        held: &std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
        superset: bool,
    ) -> sp_state_machine::StorageCollection {
        if self.below(8) == 0 {
            return held
                .keys()
                .chain(previous.iter().map(|(key, _)| key))
                .filter(|key| deletable(key, held))
                .map(|key| (key.clone(), None))
                .collect();
        }
        let mut rows = Vec::new();
        for (key, value) in previous {
            if !superset && self.below(3) == 0 {
                continue;
            }
            let value = match self.below(4) {
                0 => Some(self.value()),
                1 if deletable(key, held) => None,
                _ => value.clone(),
            };
            rows.push((key.clone(), value));
        }
        rows.extend(self.rows(3, held));
        rows
    }
}

/// Random parents written under V0 and then partly under V1 (inline values of 33 bytes and more
/// beside hashed ones), with two child tries; random first deltas and later deltas that keep,
/// rewrite, drop or add keys and child deltas, or delete everything.
#[test]
fn continued_updates_equal_direct_updates() {
    let mut random = Random(0x5EED_5EED_5EED_5EED);
    let children = [b"a".to_vec(), b"b".to_vec()];
    for case in 0..600 {
        let mut held = std::collections::BTreeMap::new();
        let mut held_children =
            [std::collections::BTreeMap::new(), std::collections::BTreeMap::new()];
        let mut parent = sp_state_machine::new_in_mem::<BlakeTwo256>();
        for version in [StateVersion::V0, StateVersion::V1] {
            let (main, _) = normalized(random.rows(12, &held), Vec::new());
            let rows = [
                normalized(random.rows(4, &held_children[0]), Vec::new()).0,
                normalized(random.rows(4, &held_children[1]), Vec::new()).0,
            ];
            let mut changes = vec![(None, main.clone())];
            for ((child, rows), held) in children.iter().zip(rows).zip(&mut held_children) {
                for (key, value) in &rows {
                    let _ = match value {
                        Some(value) => held.insert(key.clone(), value.clone()),
                        None => held.remove(key),
                    };
                }
                changes.push((Some(ChildInfo::new_default(child)), rows));
            }
            for (key, value) in main {
                let _ = match value {
                    Some(value) => held.insert(key, value),
                    None => held.remove(&key),
                };
            }
            parent.insert(changes, version);
        }
        let superset = case % 2 == 0;
        let mut deltas: Vec<Delta> = Vec::new();
        for _ in 0..3 {
            let main = match deltas.last() {
                None => random.rows(8, &held),
                Some((main, _)) => random.next_rows(main, &held, superset),
            };
            let previous_children = deltas.last().map(|(_, children)| children.clone());
            let delta_children = match previous_children {
                Some(previous) if random.below(3) == 0 => previous,
                previous => {
                    let mut rows = Vec::new();
                    for (child, held) in children.iter().zip(&held_children) {
                        if random.below(2) == 0 {
                            continue;
                        }
                        let child_rows = match &previous {
                            None => random.rows(3, held),
                            Some(previous) => {
                                let before = match previous.iter().find(|(name, _)| name == child) {
                                    Some((_, rows)) => rows.clone(),
                                    None => Vec::new(),
                                };
                                random.next_rows(&before, held, superset)
                            }
                        };
                        rows.push((child.clone(), child_rows));
                    }
                    rows
                }
            };
            deltas.push((main, delta_children));
        }
        for version in [StateVersion::V0, StateVersion::V1] {
            continued(&parent, &deltas, version);
        }
    }
}

/// The first delta rewrites a hashed value alike, leaving count-0
/// records, and the second deletes its key; then the restorations of a dropped key whose
/// parent value form the update's layout would not write: a V0-inline value of 33 bytes under
/// V1, and a hashed value under V0.
#[test]
fn continued_updates_restore_value_forms_and_drop_count_zero_records() {
    let hashed = vec![7; 33];
    let mut parent = sp_state_machine::new_in_mem::<BlakeTwo256>();
    parent.insert(vec![(None, vec![(b"inline".to_vec(), Some(vec![8; 40]))])], StateVersion::V0);
    parent.insert(vec![(None, vec![(b"key".to_vec(), Some(hashed.clone()))])], StateVersion::V1);
    let rewritten: Vec<Delta> = vec![
        (vec![(b"key".to_vec(), Some(hashed))], Vec::new()),
        (vec![(b"key".to_vec(), None)], Vec::new()),
    ];
    continued(&parent, &rewritten, StateVersion::V1);
    for version in [StateVersion::V0, StateVersion::V1] {
        for key in [&b"inline"[..], b"key"] {
            let dropped: Vec<Delta> = vec![
                (vec![(key.to_vec(), Some(vec![9; 50]))], Vec::new()),
                (vec![(b"other".to_vec(), Some(vec![1]))], Vec::new()),
            ];
            continued(&parent, &dropped, version);
        }
    }
}

/// trie-db 0.30 panics deleting an absent key that ends at the slot of a branch with a value
/// (`remove_inspector`, triedbmut.rs:1372-1375). A continued update deletes no absent key the
/// direct update would not: neither the previous delta's absent deletion (random case 141: the
/// second delta then writes `[1, 16]` above child `a`'s `[1, 16, 1]`) nor a new absent deletion
/// over keys the previous delta wrote (`[1]` ends at the root's child slot of the branch at
/// `[1, 16]`, which `[2]` split off).
#[test]
fn continued_updates_delete_no_absent_key_above_a_written_branch() {
    let written: Vec<Delta> = vec![
        (
            vec![
                (vec![1, 16], Some(vec![3])),
                (vec![1, 16, 1], Some(vec![4])),
                (vec![2], Some(vec![5])),
            ],
            Vec::new(),
        ),
        (
            vec![
                (vec![1], None),
                (vec![1, 16], Some(vec![3])),
                (vec![1, 16, 1], Some(vec![4])),
                (vec![2], Some(vec![5])),
            ],
            Vec::new(),
        ),
    ];
    // The empty key ends at the root's slot; `[5, 1]` at the slot of the branch at
    // `[5, 1, 16]`, after a key of the previous delta outside its slot.
    let root: Vec<Delta> = vec![
        (vec![(vec![0x12], Some(vec![3])), (vec![0x12, 0x34], Some(vec![4]))], Vec::new()),
        (
            vec![(vec![], None), (vec![0x12], Some(vec![3])), (vec![0x12, 0x34], Some(vec![4]))],
            Vec::new(),
        ),
    ];
    let later: Vec<Delta> = vec![
        (
            vec![
                (vec![1], Some(vec![9])),
                (vec![5, 1, 16], Some(vec![3])),
                (vec![5, 1, 16, 1], Some(vec![4])),
                (vec![5, 2], Some(vec![5])),
            ],
            Vec::new(),
        ),
        (
            vec![
                (vec![1], Some(vec![9])),
                (vec![5, 1], None),
                (vec![5, 1, 16], Some(vec![3])),
                (vec![5, 1, 16, 1], Some(vec![4])),
                (vec![5, 2], Some(vec![5])),
            ],
            Vec::new(),
        ),
    ];
    for version in [StateVersion::V0, StateVersion::V1] {
        for deltas in [&written, &root, &later] {
            continued(&sp_state_machine::new_in_mem::<BlakeTwo256>(), deltas, version);
        }
    }
    let mut parent = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let first_child = ChildInfo::new_default(b"a");
    let second_child = ChildInfo::new_default(b"b");
    parent.insert(
        vec![
            (
                None,
                vec![
                    (vec![16, 17], Some(vec![1; 31])),
                    (vec![1], Some(vec![1; 34])),
                    (vec![1, 255], None),
                    (vec![17, 17], Some(vec![1; 34])),
                ],
            ),
            (Some(first_child.clone()), vec![(vec![1, 16, 1], Some(vec![]))]),
            (Some(second_child.clone()), vec![]),
        ],
        StateVersion::V0,
    );
    parent.insert(
        vec![
            (
                None,
                vec![
                    (vec![255], Some(vec![2; 33])),
                    (vec![17, 17], Some(vec![2; 32])),
                    (vec![17, 17], Some(vec![1; 33])),
                    (vec![1], Some(vec![2; 70])),
                    (vec![1], None),
                    (vec![16, 17], Some(vec![1; 31])),
                    (vec![17, 1, 1], Some(vec![2; 34])),
                    (vec![17, 0, 255], Some(vec![2])),
                ],
            ),
            (Some(first_child), vec![(vec![0, 0, 255], None)]),
            (
                Some(second_child),
                vec![(vec![0, 17], None), (vec![16], None), (vec![255, 1], Some(vec![1; 32]))],
            ),
        ],
        StateVersion::V1,
    );
    let deltas: Vec<Delta> = vec![
        (
            vec![
                (vec![0, 255], None),
                (vec![17, 1, 1], Some(vec![2])),
                (vec![0, 17], Some(vec![1])),
            ],
            vec![],
        ),
        (
            vec![(vec![0, 255], None), (vec![17, 1, 1], Some(vec![2]))],
            vec![(b"a".to_vec(), vec![(vec![], None)])],
        ),
        (
            vec![(vec![0, 255], Some(vec![2; 33]))],
            vec![(
                b"a".to_vec(),
                vec![
                    (vec![255, 16, 17], None),
                    (vec![1, 16], Some(vec![])),
                    (vec![0, 1, 255], None),
                ],
            )],
        ),
    ];
    continued(&parent, &deltas, StateVersion::V0);
}

/// trie-db 0.30 `remove_inspector` (triedbmut.rs:1372-1375) matches a key that ends at the slot
/// of a branch with a non-empty partial as the branch's own key: removing such an absent key
/// takes the branch's value (and reports it as the removed key's old value), then `fix` keeps
/// the branch without its value, or panics when one child is left (`key2.advance` past the key's
/// end, 1629). The SDK's `delta_trie_root` and its in-memory backend's `storage_root` issue the
/// removal unguarded, so this is the SDK's root for such a delta.
#[test]
fn trie_db_takes_a_branch_value_for_an_absent_key_at_its_slot() {
    use sp_trie::{LayoutV1, MemoryDB, TrieDBMutBuilder, TrieMut as _};
    let build = |keys: &[&[u8]]| {
        let mut db = MemoryDB::<BlakeTwo256>::default();
        let mut root = H256::default();
        {
            let mut trie =
                TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut db, &mut root).build();
            for key in keys {
                let _ = trie.insert(key, &[key.len() as u8; 4]).unwrap();
            }
        }
        (db, root)
    };
    // Two children below the branch at 0x1234: the value is lost.
    let (mut db, root) =
        build(&[&[0x12, 0x34], &[0x12, 0x34, 0x56], &[0x12, 0x34, 0x78], &[0x15, 0x00]]);
    let removed = {
        let (mut db, mut root) = (db.clone(), root);
        let mut trie =
            TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::from_existing(&mut db, &mut root).build();
        trie.remove(&[0x12]).unwrap().is_some()
    };
    assert!(removed, "old value of the absent key");
    let after = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, Vec<u8>>(
        &mut db,
        root,
        vec![(vec![0x12], None)],
        None,
        None,
    )
    .unwrap();
    assert!(after != root);
    assert_eq!(
        sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
            &db,
            &after,
            &[0x12, 0x34],
            None,
            None
        )
        .unwrap(),
        None
    );
    // One child: `fix` panics.
    let (mut db, root) = build(&[&[0x12, 0x34], &[0x12, 0x34, 0x56], &[0x15, 0x00]]);
    assert_matches!(
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, Vec<u8>>(
                &mut db,
                root,
                vec![(vec![0x12], None)],
                None,
                None,
            )
        })),
        Err(_)
    );
    // The SDK backend's own root path.
    let mut backend = sp_state_machine::new_in_mem::<BlakeTwo256>();
    backend.insert(
        vec![(
            None,
            [&[0x12u8, 0x34][..], &[0x12, 0x34, 0x56], &[0x15, 0x00]]
                .iter()
                .map(|key| (key.to_vec(), Some(vec![1; 4])))
                .collect(),
        )],
        StateVersion::V1,
    );
    assert!(
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            backend.storage_root([(&[0x12u8][..], None)].into_iter(), StateVersion::V1)
        }))
        .is_err()
    );
}

/// Keys of up to four bytes from a set that shares prefixes of every nibble length, so removing
/// an absent key often ends at the slot of a branch with a non-empty partial.
fn shared_key(random: &mut Random) -> Vec<u8> {
    let length = random.below(6);
    if length == 5 {
        // Prefixes of the children's root rows, which a runtime may remove, and `:code`, whose
        // branch with them ends a slot at `:ch`.
        return [&b":"[..], b":c", b":ch", b":code"][random.below(4)].to_vec();
    }
    (0..length).map(|_| [0x00, 0x01, 0x10, 0x11, 0x12, 0x34, 0x40][random.below(7)]).collect()
}

/// `rows` borrowed as the SDK's root methods take a delta.
fn borrowed(rows: &sp_state_machine::StorageCollection) -> Vec<(&[u8], Option<&[u8]>)> {
    rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())).collect()
}

/// A delta of writes, removals of held keys and removals of absent keys.
fn shared_rows(random: &mut Random, size: usize) -> sp_state_machine::StorageCollection {
    (0..random.below(size + 1))
        .map(|_| {
            let key = shared_key(random);
            let value = if random.below(2) == 0 { Some(random.value()) } else { None };
            (key, value)
        })
        .collect()
}

/// Chains of generated blocks over a main trie and children whose root rows share prefixes: after
/// each block, the parent's pairs with the rows the update reports applied equal the pairs of the
/// SDK's trie after the SDK's update of the same delta, main and every child's, and the roots
/// agree; so does the update of those rows over the parent, as a restart reloads a held block,
/// with the same record counts: each node and value the committed trie no longer reaches is
/// retired, under the key that held it. The rows are the state difference exactly: a key has a
/// row where its value changed, or where a write stores the held value in another form, as after
/// a state version change; a write of the held value and form, bare or after another write of the
/// key, and a removal of an absent key leave none. A chain's blocks keep one state version or
/// take either, so held values keep both forms. An
/// update walks a child only where a removal took that child's root, once, as it records the
/// change, and never to compute a root. A block also continues an update of a part of
/// its delta, which equals the direct update. A delta the SDK's update panics writing (trie-db's
/// `fix` of a taken branch value with one child left) is refused as the sender's fault.
#[test]
fn update_rows_follow_the_sdk_trie() {
    type Pairs = std::collections::BTreeMap<(Option<Vec<u8>>, Vec<u8>), Vec<u8>>;
    let mut random = Random(0x7A3E_11D0_5EED_0001);
    let names = [b"a".to_vec(), b"a0".to_vec(), b"ap".to_vec()];
    let infos: Vec<_> = names.iter().map(|name| ChildInfo::new_default(name)).collect();
    let (mut taken, mut refusals, mut vanished, mut noops, mut reformed) = (0, 0, 0, 0, 0);
    let (v0, v1) = (StateVersion::V0, StateVersion::V1);
    for versions in [[v0, v0], [v1, v1], [v0, v1]] {
        for _ in 0..150 {
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            let mut flat = Pairs::new();
            let mut hashed = std::collections::BTreeSet::new();
            for block in 0..8 {
                let version = versions[random.below(2)];
                let mut generated = Vec::new();
                for name in &names {
                    if block != 0 && random.below(3) != 0 {
                        continue;
                    }
                    let mut rows = shared_rows(&mut random, 3);
                    if block == 0 {
                        rows.push((shared_key(&mut random), Some(random.value())));
                    }
                    generated.push((name.clone(), rows));
                }
                let mut main = shared_rows(&mut random, 12);
                if block == 0 {
                    main.push((b":code".to_vec(), Some(random.value())));
                } else if random.below(3) == 0 {
                    main.push((b":ch".to_vec(), None));
                }
                for _ in 0..random.below(3) {
                    let Some(((name, key), value)) =
                        flat.iter().nth(random.below(flat.len().max(1)))
                    else {
                        continue;
                    };
                    if name.is_none() && key.starts_with(b":child_storage:") {
                        continue;
                    }
                    let mut rows = vec![(key.clone(), Some(value.clone()))];
                    if random.below(2) == 0 {
                        rows.insert(0, (key.clone(), Some([value.as_slice(), &[0]].concat())));
                    }
                    match name {
                        None => main.extend(rows),
                        Some(name) => match generated.iter_mut().find(|(other, _)| other == name) {
                            Some((_, delta)) => delta.extend(rows),
                            None => generated.push((name.clone(), rows)),
                        },
                    }
                }
                let (main, children) = normalized(main, generated);
                let expected = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                    sdk.full_storage_root(
                        borrowed(&main).into_iter(),
                        children.iter().map(|(name, delta)| {
                            let at = names.iter().position(|other| other == name).unwrap();
                            (&infos[at], borrowed(delta).into_iter())
                        }),
                        version,
                    )
                }));
                let read = |hash: &H256, prefix: hash_db::Prefix<'_>| {
                    Ok(hash_db::HashDB::get(sdk.as_trie_backend().backend_storage(), hash, prefix))
                };
                let parent = *sdk.root();
                let Ok((root, transaction)) = expected else {
                    let refused = TrieUpdate::compute(
                        &parent,
                        None,
                        main.clone(),
                        children.clone(),
                        version,
                        &read,
                    )
                    .err()
                    .expect("a delta the SDK's trie cannot write is refused");
                    assert_eq!(refused.kind(), crate::ErrorKind::Source, "{refused}");
                    refusals += 1;
                    continue;
                };
                crate::probe::tests::clear(crate::probe::Site::LostChild);
                let direct = TrieUpdate::compute(
                    &parent,
                    None,
                    main.clone(),
                    children.clone(),
                    version,
                    &read,
                )
                .unwrap();
                assert_eq!(
                    crate::probe::tests::counted(crate::probe::Site::LostChild),
                    0,
                    "a root walks no lost child"
                );
                let part = |rows: &sp_state_machine::StorageCollection, random: &mut Random| {
                    rows.iter().filter(|_| random.below(2) == 0).cloned().collect::<Vec<_>>()
                };
                let parts = children
                    .iter()
                    .map(|(name, rows)| (name.clone(), part(rows, &mut random)))
                    .collect();
                let (previous_main, previous_children) =
                    normalized(part(&main, &mut random), parts);
                let previous = TrieUpdate::compute(
                    &parent,
                    None,
                    previous_main,
                    previous_children,
                    version,
                    &read,
                )
                .unwrap();
                let continued = TrieUpdate::compute(
                    &parent,
                    Some(previous),
                    main.clone(),
                    children.clone(),
                    version,
                    &read,
                )
                .unwrap();
                compare(&continued, direct, version, &read).unwrap();
                crate::probe::tests::clear(crate::probe::Site::LostChild);
                let update = continued.canonicalized(version, &read).unwrap();
                assert_eq!(
                    crate::probe::tests::counted(crate::probe::Site::LostChild),
                    update.lost.len(),
                    "one walk per lost child"
                );
                assert_eq!(update.root, root);
                vanished += update.lost.len();
                let reloaded = TrieUpdate::compute(
                    &parent,
                    None,
                    update.main.clone(),
                    update.children.clone(),
                    version,
                    &read,
                )
                .unwrap()
                .canonicalized(version, &read)
                .unwrap();
                assert_eq!(reloaded.root, root, "reloaded root");
                assert!(reloaded.main == update.main, "reloaded rows");
                assert!(reloaded.children == update.children, "reloaded child rows");
                let records = |transaction: &sp_state_machine::BackendTransaction<BlakeTwo256>| {
                    transaction
                        .clone()
                        .drain()
                        .into_iter()
                        .filter(|(_, (_, count))| *count != 0)
                        .map(|(key, (_, count))| (key, count))
                        .collect::<std::collections::BTreeMap<_, _>>()
                };
                assert_eq!(
                    records(&reloaded.transaction),
                    records(&update.transaction),
                    "the records of the committed change"
                );
                let requested = |key: &[u8], rows: &sp_state_machine::StorageCollection| {
                    rows.iter().any(|(row, _)| row == key)
                };
                let mut changed = update
                    .main
                    .iter()
                    .map(|row| {
                        let child_root = row.0.starts_with(b":child_storage:");
                        (None, row, child_root || requested(&row.0, &main))
                    })
                    .collect::<Vec<_>>();
                for (name, rows) in &update.children {
                    let delta = match children.iter().find(|(other, _)| other == name) {
                        Some((_, rows)) => rows.as_slice(),
                        None => &[],
                    };
                    changed.extend(rows.iter().map(|row| {
                        let requested = delta.iter().any(|(key, _)| *key == row.0);
                        (Some(name.clone()), row, requested)
                    }));
                }
                let asked = keyed(&main, &children);
                let before = flat.clone();
                let mut expected: Rows = asked
                    .iter()
                    .filter_map(|(key, value)| {
                        let value = value.as_ref()?;
                        let form = crate::state::hashed(version, value.len());
                        (before.get(key) == Some(value) && hashed.contains(key) != form)
                            .then(|| (key.clone(), Some(value.clone())))
                    })
                    .collect();
                reformed += expected.len();
                for (name, (key, value), requested) in changed {
                    let key = (name, key.clone());
                    let _ = match value {
                        Some(value) => {
                            let _ = if crate::state::hashed(version, value.len()) {
                                hashed.insert(key.clone())
                            } else {
                                hashed.remove(&key)
                            };
                            flat.insert(key, value.clone())
                        }
                        None => {
                            taken += usize::from(!requested && flat.contains_key(&key));
                            let _ = hashed.remove(&key);
                            flat.remove(&key)
                        }
                    };
                }
                sdk.apply_transaction(root, transaction);
                let mut pairs = Pairs::new();
                let all = core::iter::once((None, None)).chain(
                    names
                        .iter()
                        .zip(&infos)
                        .map(|(name, info)| (Some(name.clone()), Some(info.clone()))),
                );
                for (name, info) in all {
                    let mut args = sp_state_machine::IterArgs::default();
                    args.child_info = info;
                    for pair in sdk.pairs(args).unwrap() {
                        let (key, value) = pair.unwrap();
                        let _ = pairs.insert((name.clone(), key), value);
                    }
                }
                assert_eq!(flat, pairs);
                let rows = keyed(&update.main, &update.children);
                for key in before.keys().chain(pairs.keys()) {
                    if before.get(key) != pairs.get(key) {
                        let _ = expected.insert(key.clone(), pairs.get(key).cloned());
                    }
                }
                assert_eq!(rows, expected, "the rows are the state difference");
                noops += asked
                    .iter()
                    .filter(|(key, value)| value.is_some() && !rows.contains_key(*key))
                    .count();
            }
        }
    }
    let counts = format!(
        "{taken} taken, {refusals} refused, {vanished} vanished, {noops} unchanged, \
         {reformed} reformed"
    );
    assert!(taken > 0, "no removal took another key's value: {counts}");
    assert!(refusals > 0, "no delta the SDK's trie cannot write: {counts}");
    assert!(vanished > 0, "no removal took a child's root: {counts}");
    assert!(noops > 0, "no write left a key's value and form unchanged: {counts}");
    assert!(reformed > 0, "no write changed only a value's form: {counts}");
}

/// Rows by child and key, each key once.
type Rows = std::collections::BTreeMap<(Option<Vec<u8>>, Vec<u8>), Option<Vec<u8>>>;

/// `main` and `children` as [`Rows`].
fn keyed(
    main: &sp_state_machine::StorageCollection,
    children: &sp_state_machine::ChildStorageCollection,
) -> Rows {
    let rows = main.iter().map(|(key, value)| ((None, key.clone()), value.clone())).chain(
        children.iter().flat_map(|(name, rows)| {
            rows.iter().map(|(key, value)| ((Some(name.clone()), key.clone()), value.clone()))
        }),
    );
    let count = main.len() + children.iter().map(|(_, rows)| rows.len()).sum::<usize>();
    let keyed: Rows = rows.collect();
    assert_eq!(keyed.len(), count, "one row per key");
    keyed
}

/// A panic that begins in the store's own reader, while the trie writes, unwinds through the
/// update: only a panic the trie raises in its own code refuses the delta.
#[test]
fn a_panicking_reader_unwinds_through_the_update() {
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> =
        (0u8..16).map(|byte| (vec![byte; 3], Some(vec![byte; 40]))).collect();
    let (root, transaction) = sdk.storage_root(
        rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
        StateVersion::V1,
    );
    sdk.apply_transaction(root, transaction);
    let read = |_: &H256, _: hash_db::Prefix<'_>| -> Result<Option<Vec<u8>>, crate::StoreError> {
        panic!("the store's reader failed")
    };
    let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        TrieUpdate::compute(
            &root,
            None,
            vec![(vec![3; 3], None)],
            Vec::new(),
            StateVersion::V1,
            &read,
        )
    }));
    let payload = unwound.err().expect("the reader's panic unwinds");
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"the store's reader failed"));
}

/// A delta that removes an absent key which only the previous update's own writes extend does
/// not continue that update: removing it from the previous trie could take one of those values,
/// or panic where trie-db's `fix` meets one child left, while the direct update removes nothing.
#[test]
fn a_removal_the_previous_writes_extend_is_updated_directly() {
    let key = |suffix: &[u8]| [&[0x42; 32][..], suffix].concat();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let (root, transaction) = sdk.storage_root(
        [(key(&[0x15, 0x00]).as_slice(), Some(&[4u8; 4][..]))].into_iter(),
        StateVersion::V1,
    );
    sdk.apply_transaction(root, transaction);
    let read = |hash: &H256, prefix: hash_db::Prefix<'_>| {
        Ok(hash_db::HashDB::get(sdk.as_trie_backend().backend_storage(), hash, prefix))
    };
    let previous = TrieUpdate::compute(
        &root,
        None,
        vec![(key(&[0x12, 0x34]), Some(vec![1; 40])), (key(&[0x12, 0x34, 0x56]), Some(vec![2; 4]))],
        Vec::new(),
        StateVersion::V1,
        &read,
    )
    .unwrap();
    let delta = vec![(key(&[0x12]), None)];
    let direct =
        TrieUpdate::compute(&root, None, delta.clone(), Vec::new(), StateVersion::V1, &read)
            .unwrap();
    let continued =
        TrieUpdate::compute(&root, Some(previous), delta, Vec::new(), StateVersion::V1, &read)
            .unwrap();
    assert_eq!(direct.root, root);
    compare(&continued, direct, StateVersion::V1, &read).unwrap();
}

/// Asserts that a continued update equals the direct update of its delta over the parent: its
/// root, rows, old values and references, and every record with a non-zero count, before and
/// after canonicalization.
fn compare<
    F: Fn(&H256, hash_db::Prefix<'_>) -> Result<Option<Vec<u8>>, crate::StoreError>
        + Send
        + Sync
        + ?Sized,
>(
    continued: &TrieUpdate,
    direct: TrieUpdate,
    version: StateVersion,
    read: &F,
) -> Result<(), crate::StoreError> {
    let continued = TrieUpdate {
        root: continued.root,
        transaction: continued.transaction.clone(),
        main: continued.main.clone(),
        children: continued.children.clone(),
        old: (copied(&continued.old.0), continued.old.1.iter().map(copied).collect()),
        taken: continued.taken.clone(),
        lost: continued.lost.clone(),
        head: None,
        rewritten: continued.rewritten,
    };
    assert_eq!(continued.root, direct.root, "continued root");
    assert!(continued.main == direct.main, "continued rows");
    assert!(continued.children == direct.children, "continued child rows");
    assert!(continued.old == direct.old, "continued old values");
    assert_eq!(continued.taken, direct.taken, "continued taken values");
    assert_eq!(continued.lost, direct.lost, "continued lost children");
    assert_eq!(continued.rewritten, direct.rewritten, "continued rewrite record");
    assert_eq!(records(&continued), records(&direct), "continued records");
    let (continued, direct) =
        (continued.canonicalized(version, read)?, direct.canonicalized(version, read)?);
    assert_eq!(records(&continued), records(&direct), "continued canonical records");
    Ok(())
}

/// The records of `update` with a non-zero count.
fn records(update: &TrieUpdate) -> std::collections::BTreeMap<Vec<u8>, (Vec<u8>, i32)> {
    update
        .transaction
        .clone()
        .drain()
        .into_iter()
        .filter(|(_, (_, count))| *count != 0_i32)
        .collect()
}

/// `trie_db`'s `Value` derives `Clone` only for a `Clone` layout.
fn copied(old: &crate::nodes::delta::Values) -> crate::nodes::delta::Values {
    old.iter()
        .map(|old| {
            old.as_ref().map(|old| match old {
                trie_db::triedbmut::Value::Inline(bytes) => {
                    trie_db::triedbmut::Value::Inline(bytes.clone())
                }
                trie_db::triedbmut::Value::Node(hash) => trie_db::triedbmut::Value::Node(*hash),
                trie_db::triedbmut::Value::NewNode(hash, bytes) => {
                    trie_db::triedbmut::Value::NewNode(*hash, bytes.clone())
                }
            })
        })
        .collect()
}
