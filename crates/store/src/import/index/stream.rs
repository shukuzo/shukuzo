use core::ops::RangeInclusive;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;

use crate::close::merge::{Merge, Parent, Role};
use crate::file::raw::Presence;
use crate::file::{self, Kind};
use crate::import::cursor;
use crate::import::index::Wanted;
use crate::import::index::fold::{Batch, Emit, Fold};
use crate::{StoreError, schema};
use shukuzo_core::memory::{Budget, Charge};

#[clippy::has_significant_drop]
pub(crate) struct Input {
    cursor: cursor::Rows,
    page: std::vec::IntoIter<file::Row>,
    next: Option<file::Row>,
    ended: bool,
    charge: Mutex<Charge>,
    fixed: usize,
    role: Role,
}

impl Input {
    /// Reads `kind` over `blocks` through `published`, the one publication its reader captured
    /// with the lease that keeps its files.
    pub(crate) fn new(
        core: &Arc<crate::store::Core>,
        chain: &H256,
        kind: file::Storage,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<Budget>>,
        published: Arc<crate::store::Committed>,
    ) -> Result<Self, StoreError> {
        let role =
            if matches!(kind, file::Storage::Snapshot(_)) { Role::Base } else { Role::Change };
        let fixed = kind.encoded_size() + size_of::<cursor::Rows>();
        let charge = crate::import::charge(budget, fixed)?;
        let hold = crate::store::Hold::Captured(published.published.first_kept);
        let mut cursor =
            cursor::Rows::new(Arc::clone(core), chain, Kind::Storage(kind), blocks, hold)?;
        cursor.capture_through(published);
        Ok(Self {
            cursor,
            page: Vec::new().into_iter(),
            next: None,
            ended: false,
            charge: Mutex::new(charge),
            fixed,
            role,
        })
    }
    fn peek(
        &mut self,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<&file::Row>, StoreError> {
        crate::import::require_active(active)?;
        while self.next.is_none() && !self.ended {
            if let Some(row) = self.page.next() {
                self.next = Some(row);
                break;
            }
            self.page = Vec::new().into_iter();
            let mut scratch = crate::import::charge(self.charge.get_mut().budget(), 0)?;
            let read = self.cursor.read_with(
                &mut scratch,
                &|bytes: usize| {
                    let bytes = bytes.checked_add(self.fixed).ok_or(StoreError::SizeOverflow)?;
                    self.charge.lock().resize(bytes).map_err(StoreError::from)
                },
                active,
            )?;
            match read {
                Some(rows) => self.page = rows.into_iter(),
                None => self.ended = true,
            }
        }
        Ok(self.next.as_ref())
    }
    pub(crate) fn take(
        &mut self,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<file::Row>, StoreError> {
        self.take_if(active, |_| true)
    }

    pub(crate) fn take_if(
        &mut self,
        active: Option<&dyn Fn() -> bool>,
        predicate: impl FnOnce(&mut file::Row) -> bool,
    ) -> Result<Option<file::Row>, StoreError> {
        let _ = self.peek(active)?;
        let next = self.next.take_if(predicate);
        if next.is_some() {
            crate::probe::count(crate::probe::Site::RowTaken(self.role), 1);
        }
        Ok(next)
    }
}

impl Drop for Input {
    fn drop(&mut self) {
        crate::probe::reach(crate::probe::Site::CursorFinished(crate::probe::Seen(&self.cursor)));
    }
}

/// Derives the Index changes ranges `wanted` from their sources in one pass through the shared
/// membership fold, emitting each batch with the position of its range. Each member source entry
/// is one key-ordered merge of its parent state at the earliest range's parent and its changes;
/// event values and bodies arrive per row. Derived Index files are never read.
#[expect(
    clippy::too_many_arguments,
    reason = "index streaming receives the wanted regions, the body declarations, the history boundary, and explicit resource and output owners"
)]
pub(crate) fn rows(
    core: &Arc<crate::store::Core>,
    captured: Option<&Arc<crate::store::Committed>>,
    chain: &crate::chain::Chain,
    wanted: &[Wanted<'_>],
    declarations: &[(RangeInclusive<u32>, Option<schema::FileSchema>)],
    history: u32,
    budget: Option<&Arc<Budget>>,
    batch_rows: usize,
    active: Option<&dyn Fn() -> bool>,
    emit: &mut Emit<'_>,
) -> Result<(), StoreError> {
    let (Some(start), Some(end)) = (
        wanted.iter().map(|one| *one.blocks().start()).min(),
        wanted.iter().map(|one| *one.blocks().end()).max(),
    ) else {
        return Ok(());
    };
    let point = start.saturating_sub(1).max(history);
    let read = Read { core, genesis: chain.genesis_hash(), point, budget };
    derive(
        &read,
        captured,
        Fold::new(wanted, declarations, history, crate::import::charge(budget, 0)?, batch_rows)?,
        start..=end,
        active,
        emit,
    )
}

/// The sink of one wanted range: its batches go to `emit`, and its refusal fails the derivation.
pub(crate) fn rows_sink(
    emit: &mut dyn FnMut(Vec<file::Row>, Charge) -> Result<bool, StoreError>,
) -> impl FnMut(usize, Batch) -> Result<bool, StoreError> {
    move |_, batch| match batch {
        Batch::Rows { rows, charge } => emit(rows, charge),
        Batch::Refused(error) => Err(error),
    }
}

/// Derives the Index rows of `blocks` through `fold`, every read going through `read`.
fn derive(
    read: &Read<'_>,
    captured: Option<&Arc<crate::store::Committed>>,
    mut fold: Fold<'_>,
    blocks: RangeInclusive<u32>,
    active: Option<&dyn Fn() -> bool>,
    emit: &mut Emit<'_>,
) -> Result<(), StoreError> {
    let Read { core, genesis, point, budget } = *read;
    let end = *blocks.end();
    // Every read goes through this one publication, loaded under the lease, so the parent
    // state's merkle values, base keys and carried event values, the changes and the bodies
    // answer one publication's view, whose files the lease keeps.
    let (_lease_guard, published) = match captured {
        Some(captured) => (None, Arc::clone(captured)),
        None => {
            let lease = core.lease(point);
            let _files_guard = core.files.read();
            (Some(lease), core.published.load_full())
        }
    };
    if !fold.entries().is_empty() {
        let (publication, merkle) = parent_view(core, &published, point, budget, &genesis)?;
        while let Some(entry) = fold.entries().first().cloned() {
            let Some(begun) = fold.begin(&entry)? else { continue };
            // reason: the fold yields only main storage index sources.
            let Entry::Main(key) = &entry else { unreachable!("an index source is main storage") };
            if begun.event() {
                let carried = carried_value(&publication, read, &merkle.0, key.bytes())?;
                fold.carry(carried);
            }
            let state =
                Origin { published: &published, publication: &publication, merkle: &merkle.0 };
            let range = point.saturating_add(1)..=end;
            let source =
                Source { entry: &entry, key, event: begun.event(), complete: begun.complete() };
            let more = replay_entry(read, range, &state, &source, &mut fold, emit, active)?;
            if !more || !fold.end(emit)? {
                return Ok(());
            }
        }
    }
    if fold.needs_bodies() {
        let _ = fold.begin(&Entry::Extrinsics)?;
        let body_blocks = (*blocks.start()).max(1)..=*blocks.end();
        if !body_blocks.is_empty()
            && !replay_bodies(read, body_blocks, published, &mut fold, emit, active)?
        {
            return Ok(());
        }
    }
    let _ = fold.finish(emit)?;
    Ok(())
}

/// What every read of one replay goes through.
#[derive(Clone, Copy)]
struct Read<'read> {
    /// The store's core.
    core: &'read Arc<crate::store::Core>,
    /// The chain's genesis hash.
    genesis: H256,
    /// The parent point the replay starts from.
    point: u32,
    /// Charges the reads' memory.
    budget: Option<&'read Arc<Budget>>,
}

/// The publication the replay reads and the parent state it starts from.
struct Origin<'state> {
    /// The publication every read answers.
    published: &'state Arc<crate::store::Committed>,
    /// The kept history of `published`.
    publication: &'state Arc<crate::state::kept::Publication>,
    /// The merkle values of the parent state.
    merkle: &'state shukuzo_core::merkle::MerkleValues,
}

/// One source entry the replay feeds the fold.
#[derive(Clone, Copy)]
struct Source<'source> {
    /// The source entry.
    entry: &'source Entry,
    /// The entry's main storage key.
    key: &'source shukuzo_core::merkle::Key<Box<[u8]>>,
    /// Whether the fold carries the entry's values as event values.
    event: bool,
    /// Whether the fold re-evaluates every parent key, at a declaration boundary.
    complete: bool,
}

/// Replays one source entry's rows into the fold: from its parent state where the fold re-evaluates
/// every parent key, from its changed keys and their parent presence where it folds members, and
/// from its changes alone where only event values are carried. False once the fold wants no more.
fn replay_entry(
    read: &Read<'_>,
    range: RangeInclusive<u32>,
    state: &Origin<'_>,
    source: &Source<'_>,
    fold: &mut Fold<'_>,
    emit: &mut Emit<'_>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<bool, StoreError> {
    let &Read { core, genesis, point, budget } = read;
    let Origin { published, publication: _, merkle: _ } = *state;
    let Source { entry, key, event, complete } = *source;
    if fold.member() && !complete {
        let admission = fold.admission()?;
        // plainstyle-allow(closure-binding): the merge holds this filter after the call that takes it
        let admits = |stored: &[u8]| match &admission {
            Some(admission) => admission.admits(stored),
            None => Ok(true),
        };
        let (mut merge, _merge_guard) = Merge::entry(
            &genesis,
            entry,
            None,
            range,
            &crate::close::merge::Selection::new(published, |installed| installed).only(&admits),
            budget,
        )?;
        let parent = state.merkle.position(key.bytes()).map(|_| state);
        replay_changed(read, parent, &mut merge, fold, emit, active)
    } else if fold.member() {
        let base = parent_base(read, state, entry, key)?;
        let (mut merge, _merge_guard) = Merge::entry(
            &genesis,
            entry,
            base,
            range,
            &crate::close::merge::Selection::new(published, |installed| installed),
            budget,
        )?;
        replay(&mut merge, fold, emit, active)
    } else if event && point < *range.end() {
        let mut changes = Input::new(
            core,
            &genesis,
            file::Storage::Changes(entry.clone()),
            range,
            budget,
            Arc::clone(published),
        )?;
        replay_changes(&mut changes, fold, emit, active)
    } else {
        Ok(true)
    }
}

/// Feeds the changed keys of `merge`, a merge of changes alone, to `fold`, each begun with its
/// presence in `parent`, the parent state, or absent where the parent state lacks the entry. A
/// fold without a declaration boundary emits nothing for a key the blocks leave unwritten, so the
/// parent keys between them are never read. False once the fold wants no more.
fn replay_changed(
    read: &Read<'_>,
    parent: Option<&Origin<'_>>,
    merge: &mut Merge<'_>,
    fold: &mut Fold<'_>,
    emit: &mut Emit<'_>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<bool, StoreError> {
    let &Read { genesis, point, budget, core: _ } = read;
    while let Some(row) = merge.next_role() {
        crate::import::require_active(active)?;
        let (row, role) = row?;
        crate::probe::count(crate::probe::Site::RowReplayed(role), 1);
        if fold.starts(row.key()) {
            let present = match parent {
                Some(&Origin { publication, merkle, published: _ }) => crate::state::kept::value(
                    publication,
                    &genesis,
                    point,
                    Some(merkle),
                    &crate::state::kept::Target { child: None, key: row.key() },
                    &mut crate::import::charge(budget, 0)?,
                    &mut |found| Ok(found.is_some()),
                )?,
                None => false,
            };
            let presence = if present { Presence::Present } else { Presence::Absent };
            if !fold.base(row.key(), presence, emit)? {
                crate::probe::reach(crate::probe::Site::MergeDecoded(crate::probe::Seen(merge)));
                return Ok(false);
            }
        }
        if !fold.change(&row, emit)? {
            crate::probe::reach(crate::probe::Site::MergeDecoded(crate::probe::Seen(merge)));
            return Ok(false);
        }
    }
    crate::probe::reach(crate::probe::Site::MergeDecoded(crate::probe::Seen(merge)));
    Ok(true)
}

/// Feeds the extrinsic bodies of `blocks` to the fold. False once the fold wants no more.
fn replay_bodies(
    read: &Read<'_>,
    blocks: RangeInclusive<u32>,
    published: Arc<crate::store::Committed>,
    fold: &mut Fold<'_>,
    emit: &mut Emit<'_>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<bool, StoreError> {
    let &Read { core, genesis, budget, point: _ } = read;
    let mut bodies = Input::new(
        core,
        &genesis,
        file::Storage::Changes(Entry::Extrinsics),
        blocks,
        budget,
        published,
    )?;
    while let Some(row) = bodies.take(active)? {
        if !fold.body(&row, emit)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The publication and the merkle values of the parent state at `point`, read under the files lock.
fn parent_view(
    core: &Arc<crate::store::Core>,
    published: &Arc<crate::store::Committed>,
    point: u32,
    budget: Option<&Arc<Budget>>,
    genesis: &H256,
) -> Result<
    (Arc<crate::state::kept::Publication>, (shukuzo_core::merkle::MerkleValues, Charge)),
    StoreError,
> {
    let publication = Arc::new(crate::state::kept::Publication::new(core, Arc::clone(published)));
    let merkle = crate::state::kept::merkle(&publication, point, budget, genesis)?;
    Ok((publication, merkle))
}

/// The value of `key` in the parent state, with the spare capacity of its buffer given back.
fn carried_value(
    publication: &crate::state::kept::Publication,
    read: &Read<'_>,
    merkle: &shukuzo_core::merkle::MerkleValues,
    key: &[u8],
) -> Result<Option<(Vec<u8>, Charge)>, StoreError> {
    let &Read { genesis, point, budget, core: _ } = read;
    let found = crate::state::kept::get(
        publication,
        &genesis,
        Some(point),
        Some(merkle),
        budget,
        None,
        key,
    )?;
    Ok(found.map(shrunk))
}

/// A carried value with the spare capacity of its buffer given back.
fn shrunk(found: crate::state::kept::Charged) -> (Vec<u8>, Charge) {
    let crate::state::kept::Charged {
        value: StorageBytes { hashed: _, bytes: mut value },
        mut charge,
    } = found;
    let capacity = value.capacity();
    value.shrink_to_fit();
    charge.shrink(capacity - value.capacity());
    (value, charge)
}

/// The parent state of `entry` at `point`: its snapshot file where the publication has one, else
/// its keys through kept history, and none where the inventory proves the source absent.
fn parent_base<'published>(
    read: &Read<'_>,
    state: &Origin<'published>,
    entry: &Entry,
    key: &shukuzo_core::merkle::Key<Box<[u8]>>,
) -> Result<Option<Parent<'published>>, StoreError> {
    let &Read { core: _, genesis, point, budget } = read;
    let &Origin { published, publication, merkle } = state;
    if merkle.position(key.bytes()).is_none() {
        return Ok(None);
    }
    let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
    let Some(record) = published.published.catalogue.get(&(kind.clone(), point)) else {
        let keys = crate::state::kept::HistoryRows::new(
            publication,
            &genesis,
            Some(point),
            crate::state::kept::Entries::Single(key.clone()),
            budget,
            &(core::ops::Bound::Included(key.bytes()), core::ops::Bound::Unbounded),
        )?;
        return Ok(Some(Parent::Keys { rows: Box::new(keys), point }));
    };
    let pin = record.held(&genesis, &kind);
    Ok(Some(Parent::Snapshot { pin: Box::new(pin), point }))
}

/// Feeds the rows of `merge` to `fold`, or stops with `false` when the fold wants no more.
fn replay(
    merge: &mut Merge<'_>,
    fold: &mut Fold<'_>,
    emit: &mut Emit<'_>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<bool, StoreError> {
    while let Some(row) = merge.next_role() {
        crate::import::require_active(active)?;
        let (row, role) = row?;
        crate::probe::count(crate::probe::Site::RowReplayed(role), 1);
        let more = match role {
            Role::Base => {
                let parent = if file::storage(row.payload())?.is_some() {
                    Presence::Present
                } else {
                    Presence::Absent
                };
                fold.base(row.key(), parent, emit)?
            }
            Role::Change => fold.change(&row, emit)?,
        };
        if !more {
            crate::probe::reach(crate::probe::Site::MergeDecoded(crate::probe::Seen(merge)));
            return Ok(false);
        }
    }
    crate::probe::reach(crate::probe::Site::MergeDecoded(crate::probe::Seen(merge)));
    Ok(true)
}

/// Feeds the changes of `changes` to `fold`, or stops with `false` when the fold wants no more.
fn replay_changes(
    changes: &mut Input,
    fold: &mut Fold<'_>,
    emit: &mut Emit<'_>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<bool, StoreError> {
    while let Some(row) = changes.take(active)? {
        if !fold.change(&row, emit)? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use core::ops::RangeInclusive;
    use std::sync::Arc;

    use parity_scale_codec::Encode as _;
    use scale_info::TypeInfo as _;
    use shukuzo_core::merkle::{Entry, StorageBytes};
    use sp_core::H256;
    use sp_core::crypto::AccountId32;

    use crate::StoreError;
    use crate::file::{self, Kind};
    use crate::import::index::identity::Occurrence;
    use crate::import::index::tests::{Blob, entry, evented, metadata, path, schema};
    use crate::import::index::{Sources, Wanted};
    use shukuzo_core::memory::{Budget, Charge};

    /// The rows the derivations of this thread read while the watch lives: base and change
    /// rows, then the bytes, payloads, nothing and cached pages of their files.
    fn watch_reads() -> crate::probe::tests::Watch<[u64; 6]> {
        use crate::close::merge::Role;
        use crate::probe::{Seen, Site};
        crate::probe::tests::Watch::new(|counts: &mut [u64; 6], site, _| match site {
            Site::RowTaken(Role::Base) | Site::RowReplayed(Role::Base) => counts[0] += 1,
            Site::RowTaken(Role::Change) | Site::RowReplayed(Role::Change) => counts[1] += 1,
            Site::CursorFinished(Seen(cursor)) => {
                for read in cursor.reads() {
                    counts[2] += read.bytes;
                    counts[3] += read.payloads;
                    counts[5] += read.cached;
                }
            }
            Site::MergeDecoded(Seen(merge)) => {
                let [decoded, cached] = merge.unit_decodes();
                counts[3] += decoded;
                counts[5] += cached;
            }
            _ => {}
        })
    }

    /// Records `prefix`'s entry in the flat state's authenticated inventory.
    fn inventory(facts: &mut crate::store::Published, prefix: &[u8]) {
        use sp_trie::TrieMut as _;
        let mut db = sp_trie::MemoryDB::<sp_runtime::traits::BlakeTwo256>::default();
        let mut root = H256::zero();
        let _ =
            sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256>>::new(
                &mut db, &mut root,
            )
            .build()
            .insert(&[prefix, &[0]].concat(), &[1])
            .unwrap();
        facts.drained_merkle =
            crate::store::tests::merkle_from_trie(&db, &root, &[prefix.to_vec()]);
    }

    fn install(store: &crate::Store, entry: &Entry, end: u32, rows: &[file::Row]) {
        let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
        let range = file::Range::Changes(1..=end);
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let identity = file::write_test(
            output.as_file_mut(),
            shukuzo_test_utils::directory::scratch().path(),
            store.chain(),
            &kind,
            &range,
            rows,
            32 << 20,
        )
        .unwrap();
        let _ = output.persist(store.core().directory.join(identity.name())).unwrap();
        let record = file::tests::record(store, identity, &kind, 1);
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let key = (kind, 1);
            publication.insert(store.core(), &key, &record).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key, record)
                .unwrap();
        }
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (end, [0; 32])).unwrap();
        store.commit_flushed(write, publication).unwrap();
    }

    #[test]
    fn declaration_boundaries_apply_same_block_writes_before_membership() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let source_entry = entry("First");
        let Entry::Main(prefix) = &source_entry else { unreachable!() };
        let alice = vec![3u8; 32];
        let bob = vec![5u8; 32];
        let carol = vec![7u8; 32];
        let writes = [
            (bob.clone(), 1, true),
            (alice.clone(), 2, false),
            (carol.clone(), 3, true),
            (bob.clone(), 5, false),
            (alice.clone(), 5, true),
        ];
        let mut rows: Vec<_> = writes
            .iter()
            .map(|(suffix, block, present)| {
                file::raw::storage(
                    &[prefix.bytes(), suffix.as_slice()].concat(),
                    *block,
                    if *present { Some(StorageBytes::inline(&[][..])) } else { None },
                    usize::MAX,
                )
                .unwrap()
            })
            .collect();
        rows.sort_unstable_by(|left, right| {
            (left.key(), left.block).cmp(&(right.key(), right.block))
        });
        crate::store::tests::stated(&store, |write| {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                [prefix.bytes(), alice.as_slice()].concat().as_slice(),
                Some(StorageBytes::inline(&[][..])),
                0,
            );
        });
        let write = store.core().db.begin_write().unwrap();
        let mut facts = store.core().facts();
        inventory(&mut facts, prefix.bytes());
        store.commit_flushed(write, facts).unwrap();
        install(&store, &source_entry, 6, &rows);
        let index = Entry::Index(path(AccountId32::type_info()));
        let selected = |upgraded| {
            let mut sources = schema(&metadata(upgraded), &index).unwrap().unwrap();
            sources.retain(|entry, _| entry == &source_entry);
            Some(sources)
        };
        let schemas = [(0..=2, selected(false)), (3..=4, selected(true)), (5..=6, selected(false))];
        let snapshot = file::Storage::Snapshot(index.clone());
        let changes = file::Storage::Changes(index.clone());
        let absent = [(0..=1, None)];
        let mut charge = Charge::default();
        assert!(matches!(
            crate::import::index::declarations(&snapshot, &(0..=0), &absent, &mut charge),
            Err(StoreError::UnknownIndex { block: 0 })
        ));
        assert!(matches!(
            crate::import::index::declarations(&changes, &(1..=1), &absent, &mut charge),
            Err(StoreError::UnknownIndex { block: 1 })
        ));
        assert!(matches!(
            crate::import::index::declarations(&changes, &(1..=6), &schemas[..2], &mut charge),
            Err(StoreError::MissingMetadata { block: 0 })
        ));
        let birth = [(0..=0, None), (1..=1, schema(&metadata(false), &index).unwrap())];
        let selected =
            crate::import::index::declarations(&changes, &(1..=1), &birth, &mut charge).unwrap();
        assert_eq!(
            selected.required,
            [entry("First"), entry("Second"), entry("Repeated")].into_iter().collect()
        );

        let mut expected: Vec<crate::import::Row> = [
            (&bob, 1, true),
            (&alice, 2, false),
            (&bob, 3, false),
            (&alice, 5, true),
            (&carol, 5, true),
        ]
        .into_iter()
        .map(|(key, block, present)| crate::import::Row {
            key: (key, &source_entry, key.as_slice()).encode(),
            block,
            value: if present { Some(StorageBytes::inline(Vec::new())) } else { None },
        })
        .collect();
        let budget = Arc::new(Budget::new(16 << 20).unwrap());
        let before = budget.remaining();
        let mut actual = Vec::new();
        let stream_reads = watch_reads();
        super::rows(
            store.core(),
            None,
            store.chain(),
            &[Wanted::new(&index, &schemas, 1..=6, Occurrence::Keys)],
            &[],
            0,
            Some(&budget),
            2,
            None,
            &mut super::rows_sink(&mut |rows: Vec<file::Row>, _charge: Charge| {
                assert!(rows.len() <= 2);
                actual.extend(rows.into_iter().map(|row| {
                    let present = file::storage(row.payload()).unwrap().is_some();
                    crate::import::Row {
                        key: row.key().to_vec(),
                        block: row.block,
                        value: if present { Some(StorageBytes::inline(Vec::new())) } else { None },
                    }
                }));
                Ok(true)
            }),
        )
        .unwrap();
        assert_eq!(budget.remaining(), before);
        assert_eq!(stream_reads.get()[0], 1);
        assert_eq!(stream_reads.get()[1], 5);
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 5);
    }

    #[test]
    fn an_overwrite_of_a_present_key_under_one_declaration_has_no_rows() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let source_entry = entry("First");
        let Entry::Main(prefix) = &source_entry else { unreachable!() };
        let alice = [3_u8; 32];
        let bob = [5_u8; 32];
        // Alice is present before the range and written twice in it; bob is written at 1 and
        // overwritten at 2.
        let rows: Vec<_> = [(&alice, 1, [1_u8]), (&alice, 2, [2]), (&bob, 1, [1]), (&bob, 2, [2])]
            .into_iter()
            .map(|(suffix, block, value)| {
                file::raw::storage(
                    &[prefix.bytes(), suffix.as_slice()].concat(),
                    block,
                    Some(StorageBytes::inline(&value[..])),
                    usize::MAX,
                )
                .unwrap()
            })
            .collect();
        crate::store::tests::stated(&store, |write| {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                [prefix.bytes(), alice.as_slice()].concat().as_slice(),
                Some(StorageBytes::inline(&[0][..])),
                0,
            );
        });
        let write = store.core().db.begin_write().unwrap();
        let mut facts = store.core().facts();
        inventory(&mut facts, prefix.bytes());
        store.commit_flushed(write, facts).unwrap();
        install(&store, &source_entry, 2, &rows);
        let index = Entry::Index(path(AccountId32::type_info()));
        let mut sources = schema(&metadata(false), &index).unwrap().unwrap();
        sources.retain(|entry, _| entry == &source_entry);
        let schemas = [(0..=2, Some(sources))];
        let mut actual = Vec::new();
        super::rows(
            store.core(),
            None,
            store.chain(),
            &[Wanted::new(&index, &schemas, 1..=2, Occurrence::Keys)],
            &[],
            0,
            None,
            2,
            None,
            &mut super::rows_sink(&mut |rows: Vec<file::Row>, _charge: Charge| {
                actual.extend(rows.into_iter().map(|row| (row.key().to_vec(), row.block)));
                Ok(true)
            }),
        )
        .unwrap();
        assert_eq!(actual, [((bob.to_vec(), &source_entry, bob.as_slice()).encode(), 1)]);
    }

    #[test]
    fn native_source_is_single_pass_bounded_and_cancellable() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            4096,
        );
        let source_entry = entry("First");
        let Entry::Main(prefix) = &source_entry else { unreachable!() };
        let key = [prefix.bytes(), &[3u8; 32]].concat();
        let end = store.chain().blocks_per_file() - 1;
        let rows: Vec<_> = (1..=end)
            .map(|block| {
                file::raw::storage(
                    &key,
                    block,
                    if block % 2 == 0 { Some(StorageBytes::inline(&[][..])) } else { None },
                    usize::MAX,
                )
                .unwrap()
            })
            .collect();
        let kind = Kind::Storage(file::Storage::Changes(source_entry.clone()));
        let range = file::Range::Changes(1..=end);
        let mut output = tempfile::NamedTempFile::new_in(directory.path()).unwrap();
        let identity = file::write_test(
            output.as_file_mut(),
            shukuzo_test_utils::directory::scratch().path(),
            store.chain(),
            &kind,
            &range,
            &rows,
            32 << 20,
        )
        .unwrap();
        let _ = output.persist(directory.path().join(identity.name())).unwrap();
        let record = file::tests::record(&store, identity, &kind, 1);
        crate::store::tests::stated(&store, |write| {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                key.as_slice(),
                Some(StorageBytes::inline(&[][..])),
                0,
            );
        });
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        inventory(&mut publication, prefix.bytes());
        {
            let key = (kind, 1);
            publication.insert(store.core(), &key, &record).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key, record)
                .unwrap();
        }
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (end, [0; 32])).unwrap();
        store.commit_flushed(write, publication).unwrap();
        let index = Entry::Index(path(AccountId32::type_info()));
        let schemas = [(0..=end, schema(&metadata(false), &index).unwrap())];
        let run = |end: u32, cancel: bool| {
            let stream_reads = watch_reads();
            let budget = Arc::new(Budget::new(16 << 20).unwrap());
            let before = budget.remaining();
            let mut count = 0;
            let mut calls = 0;
            super::rows(
                store.core(),
                None,
                store.chain(),
                &[Wanted::new(&index, &schemas, 1..=end, Occurrence::Keys)],
                &[],
                0,
                Some(&budget),
                17,
                None,
                &mut super::rows_sink(&mut |rows: Vec<file::Row>, _charge: Charge| {
                    assert!(rows.len() <= 17);
                    count += rows.len();
                    calls += 1;
                    Ok(!cancel)
                }),
            )
            .unwrap();
            assert_eq!(budget.remaining(), before);
            (count, calls, stream_reads.get())
        };
        let small_end = store.chain().blocks_per_file() / 4;
        let small = run(small_end, false);
        let large = run(end, false);
        assert_eq!(small.0, small_end as usize);
        assert_eq!(large.0, end as usize);
        // The parent state is never scanned: the written key's parent presence is a point read.
        assert_eq!(small.2[0], 0);
        assert_eq!(large.2[0], 0);
        assert_eq!(large.2[1], u64::from(end));
        // The account's versions form one run, whose header and values share one page at
        // either length: a single pass decodes it once, and the second run takes it from the
        // store's cache.
        assert_eq!([small.2[3], small.2[5]], [1, 0], "small payload pages: {:?}", small.2);
        assert_eq!([large.2[3], large.2[5]], [0, 1], "large payload pages: {:?}", large.2);
        let stopped = run(end, true);
        assert_eq!(stopped.0, 17);
        assert_eq!(stopped.1, 1);
        assert!(stopped.2[1] <= 18);
        let budget = Arc::new(Budget::new(1).unwrap());
        let error = super::rows(
            store.core(),
            None,
            store.chain(),
            &[Wanted::new(&index, &schemas, 1..=end, Occurrence::Keys)],
            &[],
            0,
            Some(&budget),
            17,
            None,
            &mut super::rows_sink(&mut |_: Vec<file::Row>, _: Charge| {
                panic!("refused source emitted rows")
            }),
        )
        .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
        assert_eq!(budget.remaining(), 1);
    }

    /// One write of a source key: the whole storage key, its block and whether it is present.
    type Write = (Vec<u8>, u32, bool);

    /// An index's selected sources under the declaration of one block range.
    type Declared = (RangeInclusive<u32>, Option<Sources>);

    /// A generation write of a main-storage key at a block, with its value or a deletion.
    type Written = (Vec<u8>, u32, Option<Vec<u8>>);

    /// A store whose flat state at block 0 holds `present`, with `prefix`'s source entry in the
    /// authenticated inventory.
    fn kept(
        present: &[Vec<u8>],
        prefix: &[u8],
    ) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>) {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        crate::store::tests::stated(&store, |write| {
            let mut state =
                crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
            for key in present {
                crate::state::flat::tests::set(
                    &mut state,
                    &key.as_slice(),
                    Some(StorageBytes::inline(&[][..])),
                    crate::state::flat::History::at(0),
                );
            }
        });
        let write = store.core().db.begin_write().unwrap();
        let mut facts = store.core().facts();
        inventory(&mut facts, prefix);
        store.commit_flushed(write, facts).unwrap();
        (directory, store)
    }

    /// Records history as kept through `end`.
    fn resume(store: &crate::Store, end: u32) {
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (end, [0; 32])).unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
    }

    /// `writes` as kept Storage rows, in key and block order.
    fn stored(writes: &[Write]) -> Vec<file::Row> {
        let mut rows: Vec<_> = writes
            .iter()
            .map(|(key, block, present)| {
                file::raw::storage(
                    key,
                    *block,
                    if *present { Some(StorageBytes::inline(&[][..])) } else { None },
                    usize::MAX,
                )
                .unwrap()
            })
            .collect();
        rows.sort_unstable_by(|left, right| {
            (left.key(), left.block).cmp(&(right.key(), right.block))
        });
        rows
    }

    /// `writes` as main-storage changes of a segment.
    fn opened(writes: &[Write]) -> Vec<crate::close::tests::Change> {
        writes
            .iter()
            .map(|(key, block, present)| {
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key },
                    *block,
                    if *present { Some(StorageBytes::inline(&[][..])) } else { None },
                )
                .unwrap()
            })
            .collect()
    }

    /// A generation of `writes`, one change set per written block, published over `blocks`.
    fn generation(
        store: &crate::Store,
        writes: &[Write],
        blocks: RangeInclusive<u32>,
    ) -> Arc<crate::generation::Generation> {
        let values: Vec<_> = writes
            .iter()
            .map(|(key, block, present)| (key.clone(), *block, present.then(Vec::new)))
            .collect();
        valued(store, &values, blocks)
    }

    /// A generation of `writes` with their values, one change set per written block, published
    /// over `blocks`.
    fn valued(
        store: &crate::Store,
        writes: &[Written],
        blocks: RangeInclusive<u32>,
    ) -> Arc<crate::generation::Generation> {
        let mut main = std::collections::BTreeMap::<u32, Vec<(Vec<u8>, Option<Vec<u8>>)>>::new();
        for (key, block, value) in writes {
            main.entry(*block).or_default().push((key.clone(), value.clone()));
        }
        let changes: Vec<_> = main
            .into_iter()
            .map(|(number, mut main)| {
                main.sort_unstable();
                Arc::new(
                    crate::changes::Changes::new(
                        number,
                        sp_storage::StateVersion::V1,
                        main,
                        Vec::new(),
                        Vec::new(),
                    )
                    .unwrap(),
                )
            })
            .collect();
        let generation = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
        generation.append(&changes).unwrap();
        let mut published = store.core().facts();
        // reason: `resume` names the head it finalizes by a zero hash.
        published.held = crate::state::held::tests::undrained(
            published.drained(),
            Some(&crate::store::CommittedHead::new(*blocks.end(), &H256::zero())),
            &changes,
        );
        published.generations = Arc::new(vec![crate::store::LiveGeneration {
            ordinal: 1,
            blocks,
            generation: Arc::clone(&generation),
        }]);
        store.core().install(store.core().opened(published).unwrap());
        generation
    }

    /// Drains `generation` as the closing owner does: the current catalogue holds its `writes` in
    /// a segment before its map is retired.
    fn drain(store: &crate::Store, generation: &crate::generation::Generation, writes: &[Write]) {
        crate::close::tests::segment_rows(store, opened(writes)).unwrap();
        let mut published = store.core().facts();
        published.generations = Arc::default();
        store.core().install(store.core().opened(published).unwrap());
        let _ = generation.clear();
    }

    /// `index`'s rows of the selected `sources` over `blocks`, in key and block order, emitted one
    /// per batch with `emitted` called after each, and the fold's base and change row counts.
    fn streamed(
        store: &crate::Store,
        (index, schemas): (&Entry, &[Declared]),
        blocks: RangeInclusive<u32>,
        budget: &Arc<Budget>,
        emitted: &mut dyn FnMut(),
    ) -> (Vec<crate::import::Row>, [u64; 2]) {
        let stream_reads = watch_reads();
        let before = budget.remaining();
        let mut actual = Vec::new();
        super::rows(
            store.core(),
            None,
            store.chain(),
            &[Wanted::new(index, schemas, blocks, Occurrence::Keys)],
            &[],
            0,
            Some(budget),
            1,
            None,
            &mut super::rows_sink(&mut |rows: Vec<file::Row>, _charge: Charge| {
                assert_eq!(rows.len(), 1);
                actual.extend(rows.into_iter().map(|row| {
                    let present = file::storage(row.payload()).unwrap().is_some();
                    crate::import::Row {
                        key: row.key().to_vec(),
                        block: row.block,
                        value: if present { Some(StorageBytes::inline(Vec::new())) } else { None },
                    }
                }));
                emitted();
                Ok(true)
            }),
        )
        .unwrap();
        assert_eq!(budget.remaining(), before);
        actual.sort_unstable();
        let [base, changes, ..] = stream_reads.get();
        (actual, [base, changes])
    }

    /// The Index rows of `writes`, each a membership transition of every member `members` decodes
    /// from the key's suffix after its 32-byte source prefix.
    fn transitions(
        writes: &[Write],
        members: impl Fn(&[u8]) -> Vec<Vec<u8>>,
    ) -> Vec<crate::import::Row> {
        let mut rows: Vec<_> = writes
            .iter()
            .flat_map(|(key, block, present)| {
                let source = Entry::Main(Entry::of(key).into_owned());
                let suffix = &key[32..];
                members(suffix).into_iter().map(move |member| crate::import::Row {
                    key: (member, &source, suffix).encode(),
                    block: *block,
                    value: if *present { Some(StorageBytes::inline(Vec::new())) } else { None },
                })
            })
            .collect();
        rows.sort_unstable();
        rows
    }

    /// The AccountId32 index with only `sources` selected, under one declaration through `end`.
    fn accounts(sources: &[&Entry], end: u32) -> (Entry, [Declared; 1]) {
        let index = Entry::Index(path(AccountId32::type_info()));
        let mut selected = schema(&metadata(false), &index).unwrap().unwrap();
        selected.retain(|entry, _| sources.contains(&entry));
        (index, [(0..=end, Some(selected))])
    }

    /// Index streaming reads a source entry's changes from a segment that also holds other
    /// entries, as storage keys beside the entry's parent keys.
    #[test]
    fn index_streaming_reads_segment_changes() {
        let source = entry("First");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let key = |account: u8| [prefix.bytes(), &[account; 32]].concat();
        let (_directory, store) = kept(&[key(3)], prefix.bytes());
        let writes = [
            (key(5), 1, true),
            (key(3), 2, false),
            (key(7), 3, true),
            (key(5), 5, false),
            (key(3), 5, true),
        ];
        let Entry::Main(other) = entry("Second") else { unreachable!("main storage source") };
        let mut rows = opened(&writes);
        rows.extend(opened(&[([other.bytes(), &[3; 40]].concat(), 2, true)]));
        crate::close::tests::segment_rows(&store, rows).unwrap();
        resume(&store, 6);
        let (index, schemas) = accounts(&[&source], 6);
        let budget = Arc::new(Budget::new(16 << 20).unwrap());
        let (actual, reads) = streamed(&store, (&index, &schemas), 1..=6, &budget, &mut || {});
        assert_eq!(actual, transitions(&writes, |suffix| vec![suffix.to_vec()]));
        assert_eq!(reads, [0, 5]);
    }

    /// A lookup's derivation reads only the changed keys whose members can lead a row under its
    /// prefixes, keeps every row of the unrestricted derivation under them, and refuses where a
    /// changed key's members do not read, as the unrestricted derivation does.
    #[test]
    fn index_streaming_under_prefixes_reads_only_their_keys() {
        let source = entry("First");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let key = |account: u8| [prefix.bytes(), &[account; 32]].concat();
        let (_directory, store) = kept(&[key(3)], prefix.bytes());
        let writes = [
            (key(5), 1, true),
            (key(3), 2, false),
            (key(7), 3, true),
            (key(5), 5, false),
            (key(3), 5, true),
        ];
        crate::close::tests::segment_rows(&store, opened(&writes)).unwrap();
        resume(&store, 6);
        let (index, schemas) = accounts(&[&source], 6);
        let budget = Arc::new(Budget::new(16 << 20).unwrap());
        let derived = |store: &crate::Store, under: Option<&[&[u8]]>| {
            let stream_reads = watch_reads();
            let mut rows = Vec::new();
            let result = super::rows(
                store.core(),
                None,
                store.chain(),
                &[match under {
                    Some(prefixes) => {
                        Wanted::new(&index, &schemas, 1..=6, Occurrence::Keys).under(prefixes)
                    }
                    None => Wanted::new(&index, &schemas, 1..=6, Occurrence::Keys),
                }],
                &[],
                0,
                Some(&budget),
                1,
                None,
                &mut super::rows_sink(&mut |batch: Vec<file::Row>, _charge: Charge| {
                    rows.extend(batch.into_iter().map(|row| {
                        let present = file::storage(row.payload()).unwrap().is_some();
                        crate::import::Row {
                            key: row.key().to_vec(),
                            block: row.block,
                            value: if present {
                                Some(StorageBytes::inline(Vec::new()))
                            } else {
                                None
                            },
                        }
                    }));
                    Ok(true)
                }),
            );
            rows.sort_unstable();
            result.map(|()| (rows, stream_reads.get()[1]))
        };
        let (all, every) = derived(&store, None).unwrap();
        assert_eq!(all, transitions(&writes, |suffix| vec![suffix.to_vec()]));
        assert_eq!(every, 5);
        for account in [3_u8, 5, 7, 9] {
            let member = vec![account; 32].encode();
            let expected: Vec<_> =
                all.iter().filter(|row| row.key.starts_with(&member)).cloned().collect();
            let written = writes.iter().filter(|(key, _, _)| key.ends_with(&[account; 32])).count();
            let (rows, read) = derived(&store, Some(&[&member])).unwrap();
            assert_eq!(rows, expected, "account {account}");
            assert_eq!(read, written as u64, "account {account}");
        }
        let short = [prefix.bytes(), &[9; 31]].concat();
        crate::close::tests::segment_rows(&store, opened(&[(short, 6, true)])).unwrap();
        let member = vec![5_u8; 32].encode();
        let unrestricted = derived(&store, None).unwrap_err();
        let restricted = derived(&store, Some(&[&member])).unwrap_err();
        assert_eq!(restricted.to_string(), unrestricted.to_string());
    }

    /// A drain during index streaming preserves every captured version and keeps the replay
    /// from opening the replacement file.
    #[test]
    fn index_streaming_keeps_a_drained_generation() {
        let first = entry("First");
        let second = entry("Second");
        let (Entry::Main(first_prefix), Entry::Main(second_prefix)) = (&first, &second) else {
            unreachable!("main storage sources")
        };
        let identity = |account: u8| [first_prefix.bytes(), &[account; 32]].concat();
        let hashed = |account: u8| {
            [second_prefix.bytes(), &sp_core::hashing::twox_64(&[account; 32]), &[account; 32]]
                .concat()
        };
        let (_directory, store) = kept(&[identity(3)], first_prefix.bytes());
        let writes = [
            (identity(5), 1, true),
            (identity(3), 2, false),
            (identity(7), 3, true),
            (identity(3), 5, true),
            (identity(5), 5, false),
            (identity(3), 6, false),
            (hashed(9), 1, true),
            (hashed(11), 2, true),
            (hashed(9), 3, false),
            (hashed(9), 4, true),
            (hashed(11), 5, false),
            (hashed(11), 6, true),
        ];
        let generation = generation(&store, &writes, 1..=6);
        resume(&store, 6);
        let (index, schemas) = accounts(&[&first, &second], 6);
        let budget = Arc::new(Budget::new(16 << 20).unwrap());
        let stream_reads = watch_reads();
        let mut drained = None;
        let mut held = usize::MAX;
        let (actual, reads) =
            streamed(&store, (&index, &schemas), 1..=6, &budget, &mut || match drained {
                None => {
                    drain(&store, &generation, &writes);
                    drained = Some((stream_reads.get()[1], budget.remaining()));
                }
                Some(_) => held = held.min(budget.remaining()),
            });
        let members = |suffix: &[u8]| vec![suffix[suffix.len() - 32..].to_vec()];
        assert_eq!(actual, transitions(&writes, members));
        assert_eq!(reads, [0, 12]);
        let (folded, unheld) = drained.unwrap();
        assert!(0 < folded && folded < 6, "drained within the first entry");
        assert!(
            held + file::READ_BYTES / 2 > unheld,
            "the capture must avoid opening a replacement reader: {held} of {unheld}"
        );
    }

    /// Index streaming folds each version once where a segment overlaps a closed
    /// changes file, and where a drained generation's replacing file holds the rows the
    /// generation delivered, the drain falling within a key's versions.
    #[test]
    fn index_streaming_folds_each_duplicated_version_once() {
        let source = entry("First");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let key = |account: u8| [prefix.bytes(), &[account; 32]].concat();
        let (_directory, store) = kept(&[key(3)], prefix.bytes());
        let writes = [
            (key(5), 1, true),
            (key(3), 2, false),
            (key(7), 3, true),
            (key(3), 5, true),
            (key(5), 5, false),
            (key(3), 7, false),
            (key(7), 7, false),
            (key(3), 8, true),
            (key(5), 8, true),
        ];
        let within = |blocks: RangeInclusive<u32>| -> Vec<Write> {
            writes.iter().filter(|(_, block, _)| blocks.contains(block)).cloned().collect()
        };
        install(&store, &source, 4, &stored(&within(1..=4)));
        crate::close::tests::segment_rows(&store, opened(&within(1..=6))).unwrap();
        let generation = generation(&store, &within(7..=8), 7..=8);
        resume(&store, 8);
        let (index, schemas) = accounts(&[&source], 8);
        let budget = Arc::new(Budget::new(16 << 20).unwrap());
        let mut drained = false;
        let (actual, reads) = streamed(&store, (&index, &schemas), 1..=8, &budget, &mut || {
            if !drained {
                drain(&store, &generation, &within(7..=8));
                drained = true;
            }
        });
        assert_eq!(actual, transitions(&writes, |suffix| vec![suffix.to_vec()]));
        assert_eq!(reads, [0, 9]);
    }

    /// The index's member rows come from the captured held scope, through its selected end.
    #[test]
    fn index_streaming_reads_a_scoped_held_publication() {
        let source = entry("First");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let key = |account: u8| [prefix.bytes(), &[account; 32]].concat();
        let (_directory, store) = kept(&[key(3)], prefix.bytes());
        let writes = [(key(5), 1, true), (key(7), 2, true)];
        let _ = generation(&store, &writes, 1..=2);
        resume(&store, 2);
        let (index, schemas) = accounts(&[&source], 2);
        let published = store.core().published.load_full();
        let captured = Arc::new(
            published
                .history(
                    &[index.clone(), source.clone()],
                    &(1..=1),
                    store.chain().blocks_per_file(),
                    None,
                )
                .unwrap(),
        );
        let mut actual = Vec::new();
        super::rows(
            store.core(),
            Some(&captured),
            store.chain(),
            &[Wanted::new(&index, &schemas, 1..=1, Occurrence::Keys)],
            &[],
            0,
            None,
            1,
            None,
            &mut super::rows_sink(&mut |rows: Vec<file::Row>, _charge: Charge| {
                actual.extend(rows.into_iter().map(|row| {
                    crate::import::Row {
                        key: row.key().to_vec(),
                        block: row.block,
                        value: file::storage(row.payload())
                            .unwrap()
                            .map(|_| StorageBytes::inline(Vec::new())),
                    }
                }));
                Ok(true)
            }),
        )
        .unwrap();
        assert_eq!(actual, transitions(&writes[..1], |suffix| vec![suffix.to_vec()]));
    }

    /// Index streaming folds a key longer than a file page, and than a reader's default
    /// allowance, through every input kind: its parent key, a closed changes file, a segment
    /// and a generation. Each of its versions fills a page alone, so each input refills within
    /// the key.
    #[test]
    fn index_streaming_reads_keys_longer_than_a_page() {
        let source = entry("Repeated");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let (left, right) = (Blob(vec![3; 62]), Blob(vec![5; 63]));
        let key = |length: usize| {
            [prefix.bytes(), &(left.clone(), right.clone(), vec![0x5A_u8; length]).encode()]
                .concat()
        };
        let long = key(file::READ_BYTES + (16 << 10));
        let short = key(1);
        assert!(long.len() > file::raw::paged::PAGE);
        let (_directory, store) = kept(core::slice::from_ref(&long), prefix.bytes());
        let writes = [
            (short.clone(), 1, true),
            (long.clone(), 2, false),
            (long.clone(), 3, true),
            (long.clone(), 4, false),
            (long.clone(), 5, true),
            (short.clone(), 6, false),
            (long.clone(), 7, false),
            (long.clone(), 8, true),
        ];
        let within = |blocks: RangeInclusive<u32>| -> Vec<Write> {
            writes.iter().filter(|(_, block, _)| blocks.contains(block)).cloned().collect()
        };
        install(&store, &source, 4, &stored(&within(1..=4)));
        crate::close::tests::segment_rows(&store, opened(&within(5..=6))).unwrap();
        let _ = generation(&store, &within(7..=8), 7..=8);
        resume(&store, 8);
        let index = Entry::Index(path(Blob::type_info()));
        let mut selected = schema(&evented::<()>(false, false, true), &index).unwrap().unwrap();
        selected.retain(|entry, _| entry == &source);
        let schemas = [(0..=8, Some(selected))];
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let (actual, reads) = streamed(&store, (&index, &schemas), 1..=8, &budget, &mut || {});
        assert_eq!(actual, transitions(&writes, |_| vec![left.encode(), right.encode()]));
        assert_eq!(reads, [0, 8]);
    }

    /// The rows a merged generation builds are charged to the query: a value larger than the
    /// budget refuses the query, though membership never decodes it.
    #[test]
    fn index_streaming_charges_generation_rows() {
        let source = entry("First");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let key = [prefix.bytes(), &[5; 32]].concat();
        let (_directory, store) = kept(&[], prefix.bytes());
        let _ = valued(&store, &[(key.clone(), 1, Some(vec![9; 4 << 20]))], 1..=1);
        resume(&store, 1);
        let (index, schemas) = accounts(&[&source], 1);
        let refused = Arc::new(Budget::new(3 << 20).unwrap());
        let before = refused.remaining();
        let error = super::rows(
            store.core(),
            None,
            store.chain(),
            &[Wanted::new(&index, &schemas, 1..=1, Occurrence::Keys)],
            &[],
            0,
            Some(&refused),
            1,
            None,
            &mut super::rows_sink(&mut |_: Vec<file::Row>, _: Charge| Ok(true)),
        )
        .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Exhausted, "{error}");
        assert_eq!(refused.remaining(), before);
        let budget = Arc::new(Budget::new(16 << 20).unwrap());
        let (actual, reads) = streamed(&store, (&index, &schemas), 1..=1, &budget, &mut || {});
        assert_eq!(actual, transitions(&[(key, 1, true)], |suffix| vec![suffix.to_vec()]));
        assert_eq!(reads, [0, 1]);
    }

    /// A parent key reconstructed through kept history stays charged while the merge converts,
    /// holds and hands out its row: a budget that holds the fold's work on the key, but not the
    /// row as well, refuses.
    #[test]
    fn index_streaming_charges_reconstructed_base_keys() {
        let source = entry("Repeated");
        let Entry::Main(prefix) = &source else { unreachable!("main storage source") };
        let long = [
            prefix.bytes(),
            &(Blob(vec![3; 62]), Blob(vec![5; 63]), vec![0x5A_u8; 4 << 20]).encode(),
        ]
        .concat();
        let (_directory, store) = kept(core::slice::from_ref(&long), prefix.bytes());
        resume(&store, 1);
        let index = Entry::Index(path(Blob::type_info()));
        let declared = schema(&evented::<()>(false, false, true), &index).unwrap().unwrap();
        let mut selected = declared.clone();
        selected.retain(|entry, _| entry == &source);
        // A second declaration of the source beside another one is a boundary at block 1, where
        // the fold re-evaluates every parent key, so the parent keys are rebuilt and charged.
        let first = entry("First");
        let mut beside = declared;
        beside.retain(|entry, _| *entry == source || *entry == first);
        let schemas = [(0..=0, Some(selected)), (1..=1, Some(beside))];
        // reason: the merge hands its winning row out by move rather than copying its key, so the
        // fold's work and the held row peak just above six key lengths.
        let refused = Arc::new(Budget::new(long.len() * 6).unwrap());
        let before = refused.remaining();
        let error = super::rows(
            store.core(),
            None,
            store.chain(),
            &[Wanted::new(&index, &schemas, 1..=1, Occurrence::Keys)],
            &[],
            0,
            Some(&refused),
            1,
            None,
            &mut super::rows_sink(&mut |_: Vec<file::Row>, _: Charge| Ok(true)),
        )
        .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Exhausted, "{error}");
        assert_eq!(refused.remaining(), before);
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let (actual, reads) = streamed(&store, (&index, &schemas), 1..=1, &budget, &mut || {});
        assert_eq!(actual, []);
        assert_eq!(reads, [1, 0]);
    }
}
