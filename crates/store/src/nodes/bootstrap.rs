use core::num::NonZeroU64;

use hash_db::Prefix;
use redb::{ReadableTable as _, WriteTransaction};
use shukuzo_core::merkle::{Entry, Key, MerkleValues, Row, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
use trie_db::ChildReference;

use crate::StoreError;
use crate::nodes::branches;
use crate::nodes::stored::{self, Form, Position};

type Elements = Vec<Row>;

/// The caller's adoption transaction owns every flat row and positioned branch until root checking.
pub(crate) fn write(
    transaction: &WriteTransaction,
    state: &redb::Table<'_, &'static [u8], crate::state::flat::Row<'static>>,
    children: &redb::Table<'_, (&'static [u8], &'static [u8]), crate::state::flat::Row<'static>>,
) -> Result<MerkleValues, StoreError> {
    let mut table = transaction.open_table(branches::BRANCHES)?;
    let mut child_rows = children.iter()?.peekable();
    for main_row in state.range(DEFAULT_CHILD_STORAGE_KEY_PREFIX..)? {
        let (main_key, main_value) = main_row?;
        let child = main_key.value();
        let Some(namespace) = child.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX) else { break };
        if let Some(Ok((orphan_key, _))) = child_rows.peek()
            && orphan_key.value().0 < child
        {
            return Err(StoreError::MissingChildRoot);
        }
        let rows = core::iter::from_fn(|| {
            child_rows
                .next_if(|candidate| match candidate {
                    Ok((candidate_key, _)) => candidate_key.value().0 == child,
                    Err(_) => true,
                })
                .map(|candidate| {
                    candidate
                        .map(|(key, value)| row(key.value().1, &imported(&value.value())))
                        .map_err(StoreError::from)
                })
        });
        let actual = build(&mut table, namespace, rows, None)?;
        let expected = imported(&main_value.value()).bytes;
        if expected != actual.as_bytes() {
            return Err(StoreError::ChildRootMismatch);
        }
    }
    if let Some(orphan_row) = child_rows.next() {
        let _ = orphan_row?;
        return Err(StoreError::MissingChildRoot);
    }
    let rows = state.iter()?.map(|entry| {
        entry
            .map(|(key, value)| row(key.value(), &imported(&value.value())))
            .map_err(StoreError::from)
    });
    let mut elements = Vec::new();
    let _ = build(&mut table, &[], rows, Some(&mut elements))?;
    Ok(MerkleValues::new(elements)?)
}

/// An imported row's value: an import writes no deletion.
fn imported<'bytes>(row: &crate::state::flat::Row<'bytes>) -> StorageBytes<&'bytes [u8]> {
    // reason: the adoption transaction found the tables empty and wrote only values.
    row.value.expect("an imported flat row holds a value")
}

pub(crate) fn row(key: &[u8], stored_value: &StorageBytes<&[u8]>) -> (Vec<u8>, Vec<u8>) {
    (Vec::from(key), stored::tag(stored_value))
}

pub(crate) fn build<Tagged: AsRef<[u8]>>(
    table: &mut redb::Table<'_, &'static [u8], (i32, &'static [u8])>,
    namespace: &[u8],
    rows: impl Iterator<Item = Result<(Vec<u8>, Tagged), StoreError>>,
    elements: Option<&mut Elements>,
) -> Result<H256, StoreError> {
    let mut writer = Writer { table, namespace, elements };
    stored::visit(rows, |prefix, visited, position| writer.node(&prefix, &visited, position))
}

struct Writer<'borrow, 'table> {
    table: &'borrow mut redb::Table<'table, &'static [u8], (i32, &'static [u8])>,
    namespace: &'borrow [u8],
    elements: Option<&'borrow mut Elements>,
}

impl Writer<'_, '_> {
    fn node(
        &mut self,
        prefix: &Prefix<'_>,
        visited: &[u8],
        position: Position,
    ) -> Result<ChildReference<H256>, StoreError> {
        let Some(stored::Restored { partial, value, branch, encoded }) =
            stored::restore(visited, |_, value| BlakeTwo256::hash(value))?
        else {
            // The visitor emits the empty node only as the empty trie's root.
            return Ok(ChildReference::Hash(BlakeTwo256::hash(visited)));
        };
        let reference = match stored::inline(&encoded, position) {
            Some(inline) => inline,
            None => ChildReference::Hash(BlakeTwo256::hash(&encoded)),
        };
        if branch && let ChildReference::Hash(hash) = &reference {
            let mut absolute = Vec::from(self.namespace);
            absolute.extend_from_slice(prefix.0);
            let key = sp_trie::prefixed_key::<BlakeTwo256>(hash, (&absolute, prefix.1));
            branches::apply(
                self.table,
                &key,
                &branches::Delta::Positive { count: NonZeroU64::MIN, node: &encoded },
            )?;
        }
        if let Some(elements) = &mut self.elements {
            let full = stored::path(prefix, &partial);
            let depth = full.len() - partial.len();
            let entry = Entry::of(full.as_prefix().0).into_owned();
            match entry {
                Key::Short(_) => {
                    if let Some(value) = value {
                        let (hashed, bytes) = match value {
                            Form::Inline(raw) => (false, Vec::from(raw)),
                            Form::Hashed(hash) => (true, Vec::from(hash.as_bytes())),
                        };
                        elements.push(Row { entry, value: StorageBytes { hashed, bytes } });
                    }
                }
                Key::Prefix(_) | Key::ChildRoots if depth <= entry.bytes().len() * 2 => {
                    elements.push(Row { entry, value: StorageBytes::inline(encoded) })
                }
                Key::Prefix(_) | Key::ChildRoots => {}
            }
        }
        Ok(reference)
    }
}

#[cfg(test)]
mod tests {
    use crate::StoreError;
    use redb::{ReadableTable as _, WriteTransaction};
    use shukuzo_core::merkle::StorageBytes;
    use sp_runtime::traits::BlakeTwo256;
    use sp_storage::ChildInfo;

    use crate::nodes::{bootstrap, branches};
    use crate::state::{CHILDREN, STATE};

    fn rows(transaction: &WriteTransaction) -> Vec<(Vec<u8>, i32, Vec<u8>)> {
        transaction
            .open_table(branches::BRANCHES)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                let (count, node) = value.value();
                (key.value().to_vec(), count, node.to_vec())
            })
            .collect()
    }

    #[test]
    fn streamed_empty_state_has_the_sdk_empty_root() {
        let directory = shukuzo_test_utils::directory::scratch();
        let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let transaction = database.begin_write().unwrap();
        let state = transaction.open_table(STATE).unwrap();
        let children = transaction.open_table(CHILDREN).unwrap();
        let actual = bootstrap::write(&transaction, &state, &children).unwrap();
        assert_eq!(actual.root(), shukuzo_core::merkle::EMPTY_TRIE_ROOT);
        assert_eq!(actual.elements(), []);
        assert_eq!(rows(&transaction), []);
    }

    #[test]
    fn streamed_input_error_never_returns_a_partial_root() {
        let directory = shukuzo_test_utils::directory::scratch();
        let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let transaction = database.begin_write().unwrap();
        let mut table = transaction.open_table(branches::BRANCHES).unwrap();
        let input = [
            Ok(bootstrap::row(&[1; 32], &StorageBytes::inline(&[7; 64]))),
            Err(StoreError::MalformedRecord),
        ];
        let error = bootstrap::build(&mut table, &[], input.into_iter(), None).unwrap_err();
        assert!(matches!(error, StoreError::MalformedRecord), "{error:?}");
    }

    /// The old full database remains test-only as the mixed-layout and position/count twin.
    #[test]
    fn streamed_bootstrap_matches_memory_builder() {
        for layout in 0..3 {
            let directory = shukuzo_test_utils::directory::scratch();
            let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
            let transaction = database.begin_write().unwrap();
            let mut state = transaction.open_table(STATE).unwrap();
            let mut children = transaction.open_table(CHILDREN).unwrap();
            let data = [
                (Vec::new(), vec![1; 80]),
                (vec![0x10], vec![2; 96]),
                ([vec![0x10; 32], vec![0]].concat(), vec![3; 64]),
                ([vec![0x10; 32], vec![1]].concat(), vec![4; 65]),
                (vec![0x11], vec![5; 8]),
                (vec![0x11; 32], vec![6; 64]),
                ([vec![0x11; 32], vec![1]].concat(), vec![7; 31]),
                ([vec![0x11; 31], vec![0x12]].concat(), vec![8; 32]),
                (vec![0x12], Vec::new()),
            ];
            for (index, (key, value)) in data.iter().enumerate() {
                let hashed = value.len() >= 33
                    && match layout {
                        0 => false,
                        1 => true,
                        _ => index % 2 == 0,
                    };
                let _ = state
                    .insert(
                        key.as_slice(),
                        crate::state::flat::Row::at(
                            Some(StorageBytes { hashed, bytes: value.as_slice() }),
                            0,
                        ),
                    )
                    .unwrap();
            }
            let child_rows = (0..32u8)
                .map(|index| shukuzo_core::merkle::RawRow {
                    key: vec![index; 2],
                    value: StorageBytes { hashed: index % 2 == 0, bytes: vec![index; 64] },
                })
                .collect::<Vec<_>>();
            for child in [
                ChildInfo::new_default(b"a"),
                ChildInfo::new_default(b"a0"),
                ChildInfo::new_default(b"ab"),
            ] {
                let child_rows =
                    if child.storage_key() == b"a0" { &[][..] } else { child_rows.as_slice() };
                let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::default();
                let root = shukuzo_core::merkle::rebuild(&mut nodes, child_rows).unwrap();
                let key = child.prefixed_storage_key();
                let _ = state
                    .insert(
                        key.as_slice(),
                        crate::state::flat::Row::at(Some(StorageBytes::inline(root.as_bytes())), 0),
                    )
                    .unwrap();
                for shukuzo_core::merkle::RawRow {
                    key,
                    value: StorageBytes { hashed, bytes: value },
                } in child_rows
                {
                    let _ = children
                        .insert(
                            (child.prefixed_storage_key().as_slice(), key.as_slice()),
                            crate::state::flat::Row::at(
                                Some(StorageBytes { hashed: *hashed, bytes: value.as_slice() }),
                                0,
                            ),
                        )
                        .unwrap();
                }
                branches::tests::child(&transaction, child.keyspace(), root, &nodes).unwrap();
            }
            let (expected, nodes) = crate::state::tests::merkle(&state).unwrap();
            branches::tests::bootstrap(&transaction, &expected, &nodes).unwrap();
            let expected_rows = rows(&transaction);
            transaction.open_table(branches::BRANCHES).unwrap().retain(|_, _| false).unwrap();
            let actual = bootstrap::write(&transaction, &state, &children).unwrap();
            assert_eq!(actual.root(), expected.root(), "layout {layout}");
            assert_eq!(actual.encode(1), expected.encode(1), "layout {layout}");
            for index in 0..actual.elements().len() {
                assert_eq!(actual.depth(index), expected.depth(index));
            }
            assert_eq!(rows(&transaction), expected_rows, "layout {layout}");
            eprintln!(
                "bootstrap layout={layout} root={:?} entries={} branch_rows={}",
                actual.root(),
                actual.elements().len(),
                expected_rows.len(),
            );
        }
    }
}
