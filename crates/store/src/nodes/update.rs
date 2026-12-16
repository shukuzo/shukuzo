mod successors;

use hash_db::{HashDB as _, Prefix};
use shukuzo_core::merkle::{self, Entry, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{BackendTransaction, ChildStorageCollection, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV0, LayoutV1};
use trie_db::triedbmut::Value;
use trie_db::{Trie as _, node};

use crate::StoreError;
use crate::nodes::delta::Delta;
use crate::nodes::head::{Head, Rows as _, Source, Write};
use crate::nodes::stored::Form;

/// The parent and state version an update is computed over. An update continues another of the
/// same key; [`TrieUpdate::requested`] tells the rows it was computed for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Key {
    parent: H256,
    version: StateVersion,
}

impl Key {
    pub(crate) const fn new(parent: &H256, version: StateVersion) -> Self {
        Self { parent: *parent, version }
    }

    pub(crate) const fn version(&self) -> StateVersion {
        self.version
    }
}

/// Owns only the update's output; no backend, state or read guard survives the call.
pub(crate) struct TrieUpdate {
    pub root: H256,
    pub transaction: BackendTransaction<BlakeTwo256>,
    pub main: StorageCollection,
    pub children: ChildStorageCollection,
    pub old: (crate::nodes::delta::Values, Vec<crate::nodes::delta::Values>),
    /// The values the trie's removals took from keys other than the removed ones, of the main
    /// rows and of each child's.
    pub taken: (Taken, Vec<Taken>),
    /// The children, sorted, whose root row a main removal took, each with that root: the SDK
    /// reads a child through its root, so the committed state holds none of its rows, though the
    /// trie changed none of its nodes. `canonicalized_with` derives their removed rows and retired
    /// records.
    pub lost: Vec<(Vec<u8>, H256)>,
    /// The tries of the updated state, where the update was computed over its parent's in memory.
    pub head: Option<Head>,
    /// Whether the update's rows differ from the requested ones: a child's root row replaced or
    /// added, a row that changes nothing dropped, or a removal derived, of a key the trie took or
    /// of a lost child's rows.
    pub rewritten: bool,
    /// Ordinals among present main writes whose keys were absent.
    pub inserted: Vec<usize>,
}

/// Each removed absent key's row index with the key whose value its removal took: trie-db 0.30
/// matches a key that ends at the slot of a branch with a non-empty partial as the branch's own
/// key (`remove_inspector`, triedbmut.rs:1372-1375), so removing it takes the branch's value, and
/// the SDK's root commits the state without that value.
pub(crate) type Taken = Vec<(usize, Vec<u8>)>;

/// Whether `rows` are `others`, row for row.
fn same_rows<B: AsRef<[u8]>>(rows: &StorageCollection, others: &[(B, Option<B>)]) -> bool {
    // reason: the zip runs only when both sides hold as many rows.
    rows.len() == others.len() && rows.iter().zip(others).all(|(row, other)| same_row(row, other))
}

/// Whether `row` writes what `other` writes to the same key.
fn same_row<B: AsRef<[u8]>>(row: &(Vec<u8>, Option<Vec<u8>>), other: &(B, Option<B>)) -> bool {
    row.0.as_slice() == other.0.as_ref()
        && row.1.as_deref() == other.1.as_ref().map(AsRef::<[u8]>::as_ref)
}

pub(crate) fn normalized(
    mut main: StorageCollection,
    mut children: ChildStorageCollection,
) -> (StorageCollection, ChildStorageCollection) {
    crate::changes::normalize(&mut main, &mut children);
    (main, children)
}

impl TrieUpdate {
    /// The update of `parent` by `main` and `children`. A `previous` update, of the same parent
    /// under the same version, is continued: its trie and records take only the difference of the
    /// two deltas, as the runtime's second root request of a block extends its first.
    pub(crate) fn compute<
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
    >(
        parent: &H256,
        previous: Option<Self>,
        main: StorageCollection,
        children: ChildStorageCollection,
        version: StateVersion,
        read: &F,
    ) -> Result<Self, StoreError> {
        let mut successors = successors::Successors::new(parent, &read);
        let previous = match previous {
            Some(previous)
                if previous.continued_by(&main, &children, |key| {
                    Ok(successors
                        .first_from(key)?
                        .is_some_and(|found| found != key && found.starts_with(key)))
                })? =>
            {
                previous
            }
            Some(_) | None => Self::unchanged(parent, None),
        };
        previous.extend(main, children, version, read)
    }

    /// The update by `main` and `children`, normalized, of the state whose tries are `parent` and
    /// whose rows `source` reads, computed in memory: it keeps the updated tries and records no
    /// node. A `previous` update computed in memory, of the same parent under the same version, is
    /// continued as `compute` continues one. A child changes only through its own rows, so a main
    /// write of a child root other than the child's is refused, as `extend` refuses it.
    pub(crate) fn over<S: Source>(
        parent: &Head,
        previous: Option<Self>,
        source: &S,
        main: StorageCollection,
        children: ChildStorageCollection,
        version: StateVersion,
    ) -> Result<Self, StoreError> {
        let rows = source.rows(None);
        let previous = match previous {
            Some(previous)
                if previous.head.is_some()
                    && previous
                        .continued_by(&main, &children, |key| rows.extends_absent(key))? =>
            {
                previous
            }
            Some(_) | None => Self::unchanged(parent.main.root(), Some(parent.clone())),
        };
        previous.extend_over(source, main, children, version)
    }

    pub(crate) fn merkle<
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
    >(
        &self,
        version: StateVersion,
        read: &F,
    ) -> Result<crate::unfinalized::MerkleDelta, StoreError> {
        let mut rows = Vec::new();
        for group in self.main.chunk_by(|row, next| Entry::of(&row.0) == Entry::of(&next.0)) {
            let (Some(first), Some(last)) = (group.first(), group.last()) else {
                unreachable!("chunk_by yields only nonempty groups");
            };
            let entry = Entry::of(&first.0).into_owned();
            let value = if matches!(entry, merkle::Key::Short(_)) {
                last.1.as_deref().map(|value| short_value(version, value))
            } else {
                crate::state::FlatStorage::closest_merkle_value::<LayoutV1<BlakeTwo256>, F>(
                    &self.transaction,
                    read,
                    &self.root,
                    entry.bytes(),
                )?
                .map(StorageBytes::inline)
            };
            rows.push((entry, value));
        }
        Ok(rows)
    }

    /// The merkle delta of an update computed in memory, whose parent's rows `source` reads.
    pub(crate) fn merkle_over<S: Source>(
        &self,
        version: StateVersion,
        source: &S,
    ) -> Result<crate::unfinalized::MerkleDelta, StoreError> {
        let Some(head) = &self.head else { return Err(StoreError::MissingRecord) };
        let parent = source.rows(None);
        let rows = crate::nodes::head::Written { writes: &self.main, version, rows: &parent };
        let mut delta = Vec::new();
        for group in self.main.chunk_by(|row, next| Entry::of(&row.0) == Entry::of(&next.0)) {
            let (Some(first), Some(last)) = (group.first(), group.last()) else {
                unreachable!("chunk_by yields only nonempty groups");
            };
            let entry = Entry::of(&first.0).into_owned();
            let value = if matches!(entry, merkle::Key::Short(_)) {
                last.1.as_deref().map(|value| short_value(version, value))
            } else {
                let key = entry.bytes();
                match head.main.closest(key, &rows)? {
                    Some((encoded, start)) => {
                        let (value, _) =
                            merkle::closest_descendant(key, start, key.len() * 2, &encoded)?;
                        Some(StorageBytes::inline(value))
                    }
                    None => None,
                }
            };
            delta.push((entry, value));
        }
        Ok(delta)
    }

    /// Whether this update was computed for the normalized `main` and `children`: its child
    /// groups are theirs, and its main rows are theirs with the root row of each child group
    /// joined, which replaces a write of that row, as `extend` joins them.
    pub(crate) fn requested<B: AsRef<[u8]>>(
        &self,
        main: &[(B, Option<B>)],
        children: &[(B, crate::changes::Updates<B>)],
    ) -> bool {
        if self.children.len() != children.len() {
            return false;
        }
        // reason: both sides hold as many groups, checked above.
        for ((child, rows), other) in self.children.iter().zip(children) {
            if child.as_slice() != other.0.as_ref() || !same_rows(rows, &other.1) {
                return false;
            }
        }
        let mut asked = main.iter().peekable();
        for row in &self.main {
            let joined = row
                .0
                .strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                .is_some_and(|child| {
                    self.children.binary_search_by(|(other, _)| other.as_slice().cmp(child)).is_ok()
                });
            if joined {
                let _ = asked.next_if(|other| other.0.as_ref() == row.0.as_slice());
                continue;
            }
            let Some(other) = asked.next() else { return false };
            if !same_row(row, other) {
                return false;
            }
        }
        asked.next().is_none()
    }

    /// The update's effective change over the parent `read` serves: its rows are the parent's
    /// state difference. A write of the value and form the parent holds, and a removal of a key it
    /// lacks, change no state and leave no row.
    pub(crate) fn canonicalized<
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
    >(
        self,
        version: StateVersion,
        read: &F,
    ) -> Result<Self, StoreError> {
        let mut inserted = Vec::new();
        let mut ordinal = 0;
        let mut update = self.canonicalized_with(version, read, |child, _, was, value| {
            if child.is_none() && value.is_some() {
                if !was {
                    inserted.push(ordinal);
                }
                ordinal += 1;
            }
        })?;
        update.inserted = inserted;
        Ok(update)
    }

    /// [`Self::canonicalized`], reporting each changed row to `changed`; each lost child's rows are
    /// derived.
    pub(crate) fn canonicalized_with<
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
        C: FnMut(Option<&[u8]>, &[u8], bool, Option<&[u8]>),
    >(
        mut self,
        version: StateVersion,
        read: &F,
        mut changed: C,
    ) -> Result<Self, StoreError> {
        let (main, children) = core::mem::take(&mut self.old);
        let (taken, children_taken) = core::mem::take(&mut self.taken);
        assert!(
            children.len() == self.children.len() && children_taken.len() == self.children.len(),
            "the capture holds one old value set for every child it updates"
        );
        // reason: the assertion above holds both captures to one entry per child.
        for (((child, rows), old), child_taken) in
            self.children.iter_mut().zip(children).zip(children_taken)
        {
            self.rewritten |= transition(
                rows,
                PriorRows { old, taken: child_taken },
                version,
                &mut |key, was, value| changed(Some(child), key, was, value),
            )?;
        }
        self.children.retain(|(_, rows)| !rows.is_empty());
        self.rewritten |= !self.lost.is_empty();
        for (child, root) in &self.lost {
            let rows = lost(read, &ChildInfo::new_default(child), root, &mut self.transaction)?;
            let mut removed = Vec::with_capacity(rows.len());
            for key in rows {
                changed(Some(child), &key, true, None);
                removed.push((key, None));
            }
            self.children.push((child.clone(), removed));
        }
        self.children.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        self.rewritten |= transition(
            &mut self.main,
            PriorRows { old: main, taken },
            version,
            &mut |key, was, value| changed(None, key, was, value),
        )?;
        Ok(self)
    }

    /// The update of no key over `parent`, whose tries in memory are `head` where it has them.
    fn unchanged(parent: &H256, head: Option<Head>) -> Self {
        Self {
            root: *parent,
            transaction: BackendTransaction::default(),
            main: Vec::new(),
            children: Vec::new(),
            old: (Vec::new(), Vec::new()),
            taken: (Vec::new(), Vec::new()),
            lost: Vec::new(),
            head,
            rewritten: false,
            inserted: Vec::new(),
        }
    }

    /// Whether the delta `main` and `children` continues this update of `parent`. Only the direct
    /// update removes an absent key as the SDK's does (`Taken`): which value such a removal takes
    /// depends on every key written before it. So a delta continues one whose removals took no
    /// other key's value, and only when no removal of it can take one: each main key it removes
    /// the parent holds, or neither this update's delta nor the new one holds a key extending it,
    /// nor the parent while it lacks the key (`extends_absent`); each child it changes, and each
    /// key it removes there, the parent holds, as this update's old values show.
    fn continued_by<F: FnMut(&[u8]) -> Result<bool, StoreError>>(
        &self,
        main: &StorageCollection,
        children: &ChildStorageCollection,
        mut extends_absent: F,
    ) -> Result<bool, StoreError> {
        if !self.taken.0.is_empty() || !self.taken.1.iter().all(Vec::is_empty) {
            return Ok(false);
        }
        for (child, delta) in children {
            let root = ChildInfo::new_default(child).prefixed_storage_key();
            if !held(&self.main, &self.old.0, root.as_slice()) {
                return Ok(false);
            }
            let Ok(at) = self.children.binary_search_by(|(previous, _)| previous.cmp(child)) else {
                return Ok(false);
            };
            let (_, rows) = self.children.get(at).expect("a found child has its rows");
            let old = self.old.1.get(at).expect("a found child has old values");
            if !removes_held(delta, rows, old) {
                return Ok(false);
            }
        }
        for (key, value) in main {
            if value.is_some() || held(&self.main, &self.old.0, key) {
                continue;
            }
            if extended(main, key) || extended(&self.main, key) || extends_absent(key)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn extend<
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
    >(
        self,
        mut main: StorageCollection,
        children: ChildStorageCollection,
        version: StateVersion,
        read: &F,
    ) -> Result<Self, StoreError> {
        let Self {
            root: previous,
            mut transaction,
            main: previous_main,
            children: previous_children,
            old: (previous_old, previous_captured),
            taken: _,
            lost: _,
            head: _,
            rewritten: _,
            inserted: _,
        } = self;
        // reason: a count-0 record is no node of the previous trie, and memory-db keeps its
        // payload where a later removal would record none (a hashed value rewritten alike, then
        // deleted), so a read through the transaction would find a node in place of a reference.
        transaction.purge();
        let mut nodes = Delta::continuing(read, transaction);
        let mut captured = Vec::with_capacity(children.len());
        let mut captured_taken = Vec::with_capacity(children.len());
        let mut kept_children = Vec::with_capacity(children.len());
        let mut roots = Vec::with_capacity(children.len());
        // reason: every update holds one captured old-values entry per child it holds.
        let previous_children = previous_children
            .into_iter()
            .zip(previous_captured)
            .map(|((child, rows), old)| (child, (rows, old)));
        for joined in joined(previous_children, children) {
            let (child, (child_rows, child_old), rows) = match joined {
                Joined::Before { key, before } => (key, before, None),
                Joined::After { key, after } => (key, (Vec::new(), Vec::new()), Some(after)),
                Joined::Both { key, before, after } => (key, before, Some(after)),
            };
            let info = ChildInfo::new_default(&child);
            let root = stored_root(&mut nodes, &previous, &info)?;
            let (root, old, taken) = difference(
                &mut nodes,
                info.keyspace(),
                &root,
                &child_rows,
                child_old,
                rows.as_deref().unwrap_or(&[]),
                version,
            )?;
            if let Some(rows) = &rows {
                retire(&mut nodes, info.keyspace(), rows, &old, &taken);
            }
            // A child only the previous delta changed is restored to the parent's trie, whose
            // root the main trie's difference restores with its old value.
            if let Some(rows) = rows {
                captured.push(old);
                captured_taken.push(taken);
                kept_children.push((child, rows));
                let key = info.prefixed_storage_key().into_inner();
                let present = root != merkle::EMPTY_TRIE_ROOT;
                let value = if present { Some(Vec::from(root.as_bytes())) } else { None };
                roots.push((key, value));
            }
        }
        let rewritten = rooted(&mut main, roots);
        let (root, old, taken) =
            difference(&mut nodes, &[], &previous, &previous_main, previous_old, &main, version)?;
        check_child_roots(&main, &old, &kept_children)?;
        retire(&mut nodes, &[], &main, &old, &taken);
        let lost = lost_roots(&taken, &old, &kept_children)?;
        Ok(Self {
            root,
            transaction: nodes.into_table(),
            main,
            children: kept_children,
            old: (old, captured),
            taken: (taken, captured_taken),
            lost,
            head: None,
            rewritten,
            inserted: Vec::new(),
        })
    }

    /// This update, computed in memory, continued to `main` and `children` over the state whose
    /// rows `source` reads: each of its tries takes only the difference of the two deltas
    /// (`continued`).
    fn extend_over<S: Source>(
        self,
        source: &S,
        mut main: StorageCollection,
        children: ChildStorageCollection,
        version: StateVersion,
    ) -> Result<Self, StoreError> {
        let previous_main = self.main;
        let previous_children = self.children;
        let (previous_old, previous_captured) = self.old;
        let head = self.head;
        let Some(head) = head else { return Err(StoreError::MissingRecord) };
        let mut tries = (*head.children).clone();
        let mut captured = Vec::with_capacity(children.len());
        let mut captured_taken = Vec::with_capacity(children.len());
        let mut kept_children = Vec::with_capacity(children.len());
        let mut roots = Vec::with_capacity(children.len());
        // reason: every update holds one captured old-values entry per child it holds.
        let previous_children = previous_children
            .into_iter()
            .zip(previous_captured)
            .map(|((child, rows), old)| (child, (rows, old)));
        for joined in joined(previous_children, children) {
            let (child, (child_rows, child_old), rows) = match joined {
                Joined::Before { key, before } => (key, before, None),
                Joined::After { key, after } => (key, (Vec::new(), Vec::new()), Some(after)),
                Joined::Both { key, before, after } => (key, before, Some(after)),
            };
            let info = ChildInfo::new_default(&child);
            let (root, old, taken) = continued_child(
                &mut tries,
                &info,
                &child_rows,
                child_old,
                rows.as_deref().unwrap_or(&[]),
                version,
                source,
            )?;
            // A child only the previous delta changed is restored to the parent's trie, whose
            // root the main trie's difference restores with its old value.
            if let Some(rows) = rows {
                captured.push(old);
                captured_taken.push(taken);
                kept_children.push((child, rows));
                roots.push((info.prefixed_storage_key().into_inner(), root));
            }
        }
        let rewritten = rooted(&mut main, roots);
        let (next, old, taken) = continued(
            &head.main,
            &previous_main,
            previous_old,
            &main,
            version,
            &source.rows(None),
        )?;
        check_child_roots(&main, &old, &kept_children)?;
        let lost = lost_roots(&taken, &old, &kept_children)?;
        for (child, _) in &lost {
            let _ = tries.remove(child);
        }
        Ok(Self {
            root: *next.root(),
            transaction: BackendTransaction::default(),
            main,
            children: kept_children,
            old: (old, captured),
            taken: (taken, captured_taken),
            lost,
            head: Some(Head { main: next, children: std::sync::Arc::new(tries) }),
            rewritten,
            inserted: Vec::new(),
        })
    }
}

/// The root of the child `info` in the main trie at `parent`, the empty trie's where it has none.
fn stored_root<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    parent: &H256,
    info: &ChildInfo,
) -> Result<H256, StoreError> {
    let source: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &*nodes;
    let stored = sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
        &source,
        parent,
        info.prefixed_storage_key().as_slice(),
        None,
        None,
    );
    match nodes.result(stored)? {
        Some(bytes) => child_root(&bytes),
        None => Ok(merkle::EMPTY_TRIE_ROOT),
    }
}

/// Joins the child root rows `roots` to the normalized `main`: whether that replaces or adds a row.
fn rooted(main: &mut StorageCollection, roots: StorageCollection) -> bool {
    let rewritten = roots.iter().any(|(key, root)| {
        main.binary_search_by(|(row, _)| row.cmp(key))
            .ok()
            .and_then(|at| main.get(at))
            .is_none_or(|(_, value)| value != root)
    });
    main.extend(roots);
    crate::unfinalized::normalize(main, core::mem::swap);
    rewritten
}

/// Checks that each child root row of `main` names, as its old value, the root the row now holds.
fn check_child_roots(
    main: &StorageCollection,
    old: &crate::nodes::delta::Values,
    kept_children: &ChildStorageCollection,
) -> Result<(), StoreError> {
    // reason: `difference` returns one old value per row of `main`.
    for ((key, value), was) in main.iter().zip(old) {
        if unchanged(key, kept_children).is_none() {
            continue;
        }
        let named = old_root(was.as_ref())?;
        let expected = match value {
            Some(value) => value.as_slice(),
            None => merkle::EMPTY_TRIE_ROOT.as_bytes(),
        };
        if named.as_bytes() != expected {
            return Err(StoreError::ChildRootMismatch);
        }
    }
    Ok(())
}

/// The children, sorted, whose root row a removal in `taken` took, each with that root.
fn lost_roots(
    taken: &Taken,
    old: &crate::nodes::delta::Values,
    kept_children: &ChildStorageCollection,
) -> Result<Vec<(Vec<u8>, H256)>, StoreError> {
    let mut lost = Vec::new();
    for (row, key) in taken {
        if let Some(child) = unchanged(key, kept_children) {
            let held = old.get(*row).expect("a taken row has an old value");
            lost.push((Vec::from(child), old_root(held.as_ref())?));
        }
    }
    lost.sort_unstable();
    Ok(lost)
}

/// Whether `rows` holds the key `key` with an old value over the parent.
fn held(rows: &StorageCollection, old: &crate::nodes::delta::Values, key: &[u8]) -> bool {
    rows.binary_search_by(|(row, _)| row.as_slice().cmp(key))
        .is_ok_and(|at| old.get(at).expect("every row has an old value").is_some())
}

/// Whether each key `delta` removes is one `rows` holds with an old value over the parent.
fn removes_held(
    delta: &StorageCollection,
    rows: &StorageCollection,
    old: &crate::nodes::delta::Values,
) -> bool {
    delta.iter().filter(|(_, value)| value.is_none()).all(|(key, _)| held(rows, old, key))
}

/// Whether `rows` holds a key that extends `key`, after it.
fn extended(rows: &StorageCollection, key: &[u8]) -> bool {
    let after = rows.partition_point(|(row, _)| row.as_slice() <= key);
    rows.get(after).is_some_and(|(next, _)| next.starts_with(key))
}

/// The child a child root row `key` names, where the delta does not change it.
fn unchanged<'key>(key: &'key [u8], changed: &ChildStorageCollection) -> Option<&'key [u8]> {
    key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).filter(
        |child| changed.binary_search_by(|(changed, _)| changed.as_slice().cmp(child)).is_err(),
    )
}

/// Whether a short entry's `value` is stored hashed, with its bytes or its hash.
fn short_value(version: StateVersion, value: &[u8]) -> StorageBytes<Vec<u8>> {
    if crate::state::hashed(version, value.len()) {
        StorageBytes::hashed(Vec::from(BlakeTwo256::hash(value).as_bytes()))
    } else {
        StorageBytes::inline(Vec::from(value))
    }
}

/// The trie of the child `info` among `tries`, continued from `previous` (whose old values are
/// `previous_old`) to `rows` over the parent's rows `source` reads (`continued`), kept in `tries`
/// where it holds a key. Returns its root where it holds one, its old values and the values its
/// removals took.
fn continued_child<S: Source>(
    tries: &mut std::collections::BTreeMap<Vec<u8>, crate::nodes::head::Trie>,
    info: &ChildInfo,
    previous: &StorageCollection,
    previous_old: crate::nodes::delta::Values,
    rows: &[(Vec<u8>, Option<Vec<u8>>)],
    version: StateVersion,
    source: &S,
) -> Result<(Option<Vec<u8>>, crate::nodes::delta::Values, Taken), StoreError> {
    let child = info.storage_key();
    let trie = tries.remove(child).unwrap_or(crate::nodes::head::Trie::EMPTY);
    let (next, old, taken) =
        continued(&trie, previous, previous_old, rows, version, &source.rows(Some(info)))?;
    let root = *next.root();
    let stored = if root == merkle::EMPTY_TRIE_ROOT {
        None
    } else {
        let _ = tries.insert(Vec::from(child), next);
        Some(Vec::from(root.as_bytes()))
    };
    Ok((stored, old, taken))
}

/// The trie `trie`, which the `previous` rows with their old values over the parent left, after
/// the writes that take it to the trie of `rows`: each row the previous rows did not write alike,
/// and each key only the previous rows wrote, restored to its old value in its stored form.
/// `parent` reads the parent's rows. Returns the trie, the old values of `rows` over the parent
/// and the values its removals took from other keys.
fn continued<R: crate::nodes::head::Rows>(
    trie: &crate::nodes::head::Trie,
    previous: &StorageCollection,
    previous_old: crate::nodes::delta::Values,
    rows: &[(Vec<u8>, Option<Vec<u8>>)],
    version: StateVersion,
    parent: &R,
) -> Result<(crate::nodes::head::Trie, crate::nodes::delta::Values, Taken), StoreError> {
    let mut writes = Vec::with_capacity(rows.len());
    let mut old = Vec::with_capacity(rows.len());
    // reason: the previous rows' old values hold one entry per row.
    let previous_rows = previous
        .iter()
        .zip(previous_old)
        .map(|((key, value), captured)| (key.as_slice(), (value, captured)));
    for joined in joined(previous_rows, rows.iter().map(|(key, value)| (key.as_slice(), value))) {
        match joined {
            Joined::Both { key, before: (was, before_old), after: value } => {
                if was != value {
                    writes.push(Write {
                        key,
                        value: value
                            .as_deref()
                            .map(|value| crate::nodes::head::form(version, value)),
                    });
                }
                old.push(Old::Previous(before_old));
            }
            Joined::After { key, after: value } => {
                old.push(Old::Written(writes.len()));
                writes.push(Write {
                    key,
                    value: value.as_deref().map(|value| crate::nodes::head::form(version, value)),
                });
            }
            // An absent key the previous rows deleted is absent in both tries.
            Joined::Before { before: (None, None), key: _ } => {}
            Joined::Before { key, before: (_, before_old) } => {
                writes.push(Write { key, value: before_old.map(payload) });
            }
        }
    }
    let state = crate::nodes::head::Written { writes: previous, version, rows: parent };
    let (next, replaced) = trie.update(&writes, &state)?;
    let taken = replaced.taken.into_iter().map(|(index, key)| (row(&old, index), key)).collect();
    let mut replaced = old_values(replaced.old);
    let old = old
        .into_iter()
        .map(|old| match old {
            Old::Previous(old) => old,
            Old::Written(index) => {
                replaced.get_mut(index).expect("every write has a replaced value").take()
            }
        })
        .collect();
    Ok((next, old, taken))
}

/// The row of the delta whose write is `index` among `old`'s writes.
fn row(old: &[Old], index: usize) -> usize {
    // reason: only a removal of an absent key takes a value, and every key a restoring write
    // removes is one the previous rows wrote.
    old.iter()
        .position(|old| matches!(old, Old::Written(at) if *at == index))
        .expect("a removal that takes a value is a row of the delta")
}

/// An old value in the form the trie stores it.
fn payload(old: Value<LayoutV1<BlakeTwo256>>) -> crate::nodes::head::Payload {
    match old {
        Value::Inline(bytes) => crate::nodes::head::Payload::Inline(Box::from(&bytes[..])),
        Value::Node(hash) | Value::NewNode(Some(hash), _) => {
            crate::nodes::head::Payload::Hashed(hash)
        }
        Value::NewNode(None, bytes) => {
            crate::nodes::head::Payload::Hashed(BlakeTwo256::hash(&bytes))
        }
    }
}

/// Values an in-memory update replaced, as trie-db returns them.
fn old_values(old: Vec<Option<crate::nodes::head::Payload>>) -> crate::nodes::delta::Values {
    old.into_iter()
        .map(|old| {
            old.map(|old| match old {
                crate::nodes::head::Payload::Inline(bytes) => {
                    Value::Inline(trie_db::Bytes::from(&*bytes))
                }
                crate::nodes::head::Payload::Hashed(hash) => Value::Node(hash),
            })
        })
        .collect()
}

/// The root a child root row's value names.
fn child_root(value: &[u8]) -> Result<H256, StoreError> {
    let Ok(root) = <[u8; size_of::<H256>()]>::try_from(value) else {
        return Err(StoreError::InvalidChildRoot);
    };
    Ok(H256::from(root))
}

/// The root a child root row's old value names, the empty trie's where the row was absent: a
/// child root is never stored hashed.
fn old_root(old: Option<&Value<LayoutV1<BlakeTwo256>>>) -> Result<H256, StoreError> {
    match old {
        Some(Value::Inline(bytes)) => child_root(bytes),
        Some(Value::Node(_) | Value::NewNode(..)) => Err(StoreError::InvalidChildRoot),
        None => Ok(merkle::EMPTY_TRIE_ROOT),
    }
}

/// Where the old value of a row of a continued delta comes from.
enum Old {
    /// The previous delta held the row's key: its old value over the parent.
    Previous(Option<Value<LayoutV1<BlakeTwo256>>>),
    /// The difference writes the key first: the value it replaces, at this index of its writes.
    Written(usize),
}

/// Writes, to the trie at `parent` which the `previous` delta and its old values left over the
/// parent, the difference to `rows`' trie: each row the previous delta did not write alike, and
/// each key only the previous delta held, restored to its parent value's form under the layout
/// that writes that form (`TrieDBMut::insert` applies its layout's inline threshold to the bytes).
/// Returns the new root, the old values of `rows` over the parent and the values its removals
/// took from other keys.
fn difference<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    namespace: &[u8],
    parent: &H256,
    previous: &StorageCollection,
    previous_old: crate::nodes::delta::Values,
    rows: &[(Vec<u8>, Option<Vec<u8>>)],
    version: StateVersion,
) -> Result<(H256, crate::nodes::delta::Values, Taken), StoreError> {
    let mut first = Vec::new();
    let mut second = Vec::new();
    let mut removed = Vec::new();
    let mut old = Vec::with_capacity(rows.len());
    let continuing = !previous.is_empty();
    // reason: the previous delta's old values hold one entry per row it wrote.
    let previous = previous
        .iter()
        .zip(previous_old)
        .map(|((key, value), captured)| (key.as_slice(), (value, captured)));
    let rows = rows.iter().map(|(key, value)| (key.as_slice(), value));
    for joined in joined(previous, rows) {
        match joined {
            Joined::Both { key, before: (was, before_old), after: value } => {
                if was != value {
                    first.push((key, value.as_deref().map(std::borrow::Cow::Borrowed)));
                }
                old.push(Old::Previous(before_old));
            }
            // A continued delta removes no key whose removal could take a value
            // (`continued_by`), so a removal here removes its own key or nothing.
            Joined::After { key, after: value } => {
                if value.is_none() {
                    removed.push((old.len(), first.len()));
                }
                old.push(Old::Written(first.len()));
                first.push((key, value.as_deref().map(std::borrow::Cow::Borrowed)));
            }
            // An absent key the previous delta deleted is absent in both tries.
            Joined::Before { before: (None, None), key: _ } => {}
            Joined::Before { key, before: (_, before_old) } => {
                let (value, layout) = match before_old {
                    None => (None, version),
                    Some(Value::Inline(bytes)) => (Some(Vec::from(&bytes[..])), StateVersion::V0),
                    Some(Value::NewNode(_, bytes)) => {
                        (Some(Vec::from(&bytes[..])), StateVersion::V1)
                    }
                    Some(Value::Node(hash)) => {
                        (Some(stored_value(nodes, namespace, key, &hash)?), StateVersion::V1)
                    }
                };
                let pass = if layout == version { &mut first } else { &mut second };
                pass.push((key, value.map(std::borrow::Cow::Owned)));
            }
        }
    }
    let other = match version {
        StateVersion::V0 => StateVersion::V1,
        StateVersion::V1 => StateVersion::V0,
    };
    let first: Vec<_> = first.iter().map(|(key, value)| (*key, value.as_deref())).collect();
    let second: Vec<_> = second.iter().map(|(key, value)| (*key, value.as_deref())).collect();
    let (root, mut replaced) = apply(nodes, namespace, parent, &first, version)?;
    let (root, _) = apply(nodes, namespace, &root, &second, other)?;
    // reason: a continued delta's removals take no value (`continued_by`), and its trie at
    // `parent` is the previous delta's, whose nodes this one may have retired.
    let taken = if continuing {
        Vec::new()
    } else {
        taken_by(nodes, namespace, parent, &removed, &replaced, &first)?
    };
    let old = old
        .into_iter()
        .map(|old| match old {
            Old::Previous(old) => old,
            Old::Written(index) => {
                replaced.get_mut(index).expect("every write has a replaced value").take()
            }
        })
        .collect();
    Ok((root, old, taken))
}

/// The values the removals of absent keys in `removed`, each a row with its index in `first`,
/// took from the keys below them, over the trie at `parent`.
fn taken_by<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    namespace: &[u8],
    parent: &H256,
    removed: &[(usize, usize)],
    replaced: &crate::nodes::delta::Values,
    first: &[(&[u8], Option<&[u8]>)],
) -> Result<Taken, StoreError> {
    let mut taken = Vec::new();
    for &(row, index) in removed {
        let (Some(replacing), Some((key, _))) = (replaced.get(index), first.get(index)) else {
            unreachable!("a removal is one of the first writes");
        };
        if replacing.is_some()
            && let Some(found) = below(nodes, namespace, parent, key)?
        {
            taken.push((row, found));
        }
    }
    Ok(taken)
}

/// The bytes of the value node `hash` of `key`.
fn stored_value<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    namespace: &[u8],
    key: &[u8],
    hash: &H256,
) -> Result<Vec<u8>, StoreError> {
    let prefix = [namespace, key].concat();
    let value = match hash_db::HashDB::get(&*nodes, hash, (&prefix, None)) {
        Some(value) => Ok(value),
        None => Err(StoreError::MissingNode { hash: *hash }),
    };
    nodes.finish(value)
}

/// The key whose value removing `key` took over the trie at `root`, where it is not `key`'s own:
/// the first key after it, which extends it (`Taken`).
fn below<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    namespace: &[u8],
    root: &H256,
    key: &[u8],
) -> Result<Option<Vec<u8>>, StoreError> {
    let found = {
        let source: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &*nodes;
        seek(&sp_trie::KeySpacedDB::new(&source, namespace), root, key)
    };
    match nodes.result(found)? {
        Some(found) if found == key => Ok(None),
        Some(found) if found.starts_with(key) => Ok(Some(found)),
        Some(_) | None => Err(StoreError::RecordMismatch),
    }
}

/// The first key from `key` on of the trie at `root` in `db`.
fn seek(
    db: &dyn hash_db::HashDBRef<BlakeTwo256, Vec<u8>>,
    root: &H256,
    key: &[u8],
) -> Result<Option<Vec<u8>>, Box<sp_trie::TrieError<LayoutV1<BlakeTwo256>>>> {
    let trie = sp_trie::TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(db, root).build();
    let mut keys = trie.key_iter()?;
    keys.seek(key)?;
    keys.next().transpose()
}

/// Moves each taken hashed value's retirement to the key that held it. trie-db records the
/// removal of the value a removal took under the requested key (`remove_inspector`,
/// triedbmut.rs:1373, and `death_row`), where no record of it is, and leaves the record under the
/// key that held it, which no node of the committed trie reaches.
fn retire<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    namespace: &[u8],
    rows: &StorageCollection,
    old: &crate::nodes::delta::Values,
    taken: &Taken,
) {
    for (row, key) in taken {
        let (Some(held), Some((row_key, _))) = (old.get(*row), rows.get(*row)) else {
            unreachable!("a taken row has a row and an old value");
        };
        if let Some(Value::Node(hash)) = held {
            let mut db = sp_trie::KeySpacedDBMut::new(&mut *nodes, namespace);
            db.emplace(*hash, (row_key, None), Vec::new());
            db.remove(hash, (key, None));
        }
    }
}

/// A lost child's keys.
type Lost = Vec<Vec<u8>>;

/// The rows and records of a child the committed state no longer reaches, from one walk of its
/// trie at `root` over `read`: each of its keys with its value's hash where the value is a node,
/// and a retirement in `transaction` of each node and value node as the walk passes it. The keys
/// are the block's rows, which its changes hold whole; no value is kept.
fn lost<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized>(
    read: &F,
    child: &ChildInfo,
    root: &H256,
    transaction: &mut BackendTransaction<BlakeTwo256>,
) -> Result<Lost, StoreError> {
    let mut nodes = Delta::prefixed(|hash: &H256, prefix: Prefix<'_>| read(hash, prefix));
    let space = child.keyspace();
    let mut retired = sp_trie::KeySpacedDBMut::new(transaction, space);
    let mut rows = Vec::new();
    let walked = {
        let source: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &nodes;
        let db = sp_trie::KeySpacedDB::new(&source, space);
        walk(&db, root, &mut retired, &mut rows)
    };
    nodes.result(walked)?;
    Ok(rows)
}

/// Walks the trie at `root` in `db`, retiring each node and value node in `retired` and pushing
/// each key to `rows`.
fn walk<Retired: hash_db::HashDB<BlakeTwo256, Vec<u8>>>(
    db: &dyn hash_db::HashDBRef<BlakeTwo256, Vec<u8>>,
    root: &H256,
    retired: &mut Retired,
    rows: &mut Lost,
) -> Result<(), Box<sp_trie::TrieError<LayoutV1<BlakeTwo256>>>> {
    let trie = sp_trie::TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(db, root).build();
    for item in trie_db::TrieDBNodeIterator::new(&trie)? {
        let (mut path, hash, node) = item?;
        if let Some(hash) = hash
            && !matches!(node.node(), node::Node::Empty)
        {
            retired.remove(&hash, path.as_prefix());
        }
        let value = match node.node() {
            node::Node::Leaf(partial, value) => {
                path.append_partial(partial.right());
                Some(value)
            }
            node::Node::NibbledBranch(partial, _, value) => {
                path.append_partial(partial.right());
                value
            }
            node::Node::Branch(_, value) => value,
            node::Node::Empty | node::Node::Extension(..) => None,
        };
        let Some(value) = value else { continue };
        let key = Vec::from(path.as_prefix().0);
        if let node::Value::Node(bytes) = value {
            retired.remove(&H256::from_slice(bytes), (&key, None));
        }
        rows.push(key);
    }
    Ok(())
}

fn apply<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>(
    nodes: &mut Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>,
    namespace: &[u8],
    root: &H256,
    changes: &[(&[u8], Option<&[u8]>)],
    layout: StateVersion,
) -> Result<(H256, crate::nodes::delta::Values), StoreError> {
    match layout {
        StateVersion::V0 => nodes.apply_captured::<LayoutV0<BlakeTwo256>>(namespace, root, changes),
        StateVersion::V1 => nodes.apply_captured::<LayoutV1<BlakeTwo256>>(namespace, root, changes),
    }
}

/// A key of two key-ordered sequences with its entry in the first, the second or both.
enum Joined<K, X, Y> {
    Before { key: K, before: X },
    After { key: K, after: Y },
    Both { key: K, before: X, after: Y },
}

fn joined<K: Ord, X, Y, B: IntoIterator<Item = (K, X)>, A: IntoIterator<Item = (K, Y)>>(
    before: B,
    after: A,
) -> impl Iterator<Item = Joined<K, X, Y>> {
    let (mut before, mut after) = (before.into_iter().peekable(), after.into_iter().peekable());
    core::iter::from_fn(move || {
        let order = match (before.peek(), after.peek()) {
            (None, None) => return None,
            (Some(_), None) => core::cmp::Ordering::Less,
            (None, Some(_)) => core::cmp::Ordering::Greater,
            (Some(earlier), Some(later)) => earlier.0.cmp(&later.0),
        };
        match order {
            core::cmp::Ordering::Less => {
                before.next().map(|(key, entry)| Joined::Before { key, before: entry })
            }
            core::cmp::Ordering::Greater => {
                after.next().map(|(key, entry)| Joined::After { key, after: entry })
            }
            core::cmp::Ordering::Equal => {
                // reason: the order is `Equal` only when both sides peeked a key, so both yield.
                let (Some((key, before)), Some((_, after))) = (before.next(), after.next()) else {
                    return None;
                };
                Some(Joined::Both { key, before, after })
            }
        }
    })
}

pub(crate) fn main_root<
    F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
>(
    parent: &H256,
    changes: &[(&[u8], Option<&[u8]>)],
    version: StateVersion,
    read: &F,
) -> Result<(H256, BackendTransaction<BlakeTwo256>, crate::nodes::delta::Values), StoreError> {
    let mut nodes = Delta::prefixed(read);
    let (root, old) = apply(&mut nodes, &[], parent, changes, version)?;
    Ok((root, nodes.into_table(), old))
}

fn form(old: Option<&Value<LayoutV1<BlakeTwo256>>>) -> Option<Form<'_>> {
    match old {
        Some(Value::Inline(bytes)) => Some(Form::Inline(bytes)),
        Some(Value::Node(hash) | Value::NewNode(Some(hash), _)) => Some(Form::Hashed(*hash)),
        Some(Value::NewNode(None, bytes)) => Some(Form::Hashed(BlakeTwo256::hash(bytes))),
        None => None,
    }
}

/// Whether `value` writes the form `was` the trie holds again under `version`; the value is
/// hashed only where both forms are hashed.
fn same(was: Option<&Form<'_>>, value: Option<&[u8]>, version: StateVersion) -> bool {
    match (was, value) {
        (None, None) => true,
        (Some(&Form::Inline(old)), Some(new)) => {
            !crate::state::hashed(version, new.len()) && old == new
        }
        (Some(&Form::Hashed(old)), Some(new)) => {
            crate::state::hashed(version, new.len()) && old == BlakeTwo256::hash(new)
        }
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// What a trie's difference captured of the rows it was asked to write.
struct PriorRows {
    /// The old values the trie returned for the rows.
    old: crate::nodes::delta::Values,
    /// The values the trie's removals took from other keys.
    taken: Taken,
}

/// The rows the trie changed, from the requested `rows` and what the trie `captured` of them.
/// The rows follow the state the trie committed: a taken value's key is a removed row, and the
/// removed absent key is unchanged.
/// A captured absence is an element; a missing capture refuses before any changes are written.
/// Returns whether a requested row was dropped or a removal derived.
fn transition<F: FnMut(&[u8], bool, Option<&[u8]>)>(
    rows: &mut StorageCollection,
    captured: PriorRows,
    version: StateVersion,
    changed: &mut F,
) -> Result<bool, StoreError> {
    let PriorRows { old, taken } = captured;
    if old.len() != rows.len() {
        return Err(StoreError::MissingRecord);
    }
    let mut held: Vec<_> = old.iter().map(|old| form(old.as_ref())).collect();
    let mut below = Vec::with_capacity(taken.len());
    for (row, key) in taken {
        let value = held.get_mut(row).expect("a taken row has a held value").take();
        match rows.binary_search_by(|(other, _)| other.as_slice().cmp(&key)) {
            Ok(at) => *held.get_mut(at).expect("a found row has a held value") = value,
            Err(_) => below.push((key, value)),
        }
    }
    let mut kept = Vec::with_capacity(rows.len() + below.len());
    let mut rewritten = !below.is_empty();
    // reason: `held` has one form per old value, and the check above made those as many as the rows.
    for ((key, value), was) in core::mem::take(rows).into_iter().zip(held) {
        if same(was.as_ref(), value.as_deref(), version) {
            rewritten = true;
            continue;
        }
        changed(&key, was.is_some(), value.as_deref());
        kept.push((key, value));
    }
    if !below.is_empty() {
        for (key, was) in below {
            changed(&key, was.is_some(), None);
            kept.push((key, None));
        }
        kept.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    }
    *rows = kept;
    Ok(rewritten)
}

#[cfg(test)]
mod tests;
