use core::iter::Peekable;
use core::ops::{Bound, RangeInclusive};
use std::collections::BTreeSet;
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};

use crate::file::{self, Kind, Storage};
use crate::import::index::fold::{Batch, Begun, Emit, Fold};
use crate::import::index::{Presence, RunBuilder, Wanted};
use crate::{Store, StoreError, schema};
use shukuzo_core::memory::Budget;

enum ParentRows {
    Absent,
    Complete(Peekable<crate::state::kept::HistoryRows<file::raw::KeyRow>>),
    Keys(Peekable<crate::state::kept::HistoryRows<file::raw::KeyRow>>),
}

impl ParentRows {
    fn before(&mut self, key: Option<&[u8]>) -> Result<Option<Vec<u8>>, StoreError> {
        match self {
            Self::Complete(rows) => rows
                .next_if(|row| match row {
                    Ok((held, _)) => key.is_none_or(|key| held.as_slice() < key),
                    Err(_) => true,
                })
                .transpose()
                .map(|row| row.map(|(parent, ())| parent)),
            Self::Absent | Self::Keys(_) => Ok(None),
        }
    }

    fn present(&mut self, key: &[u8]) -> Result<bool, StoreError> {
        match self {
            Self::Absent => Ok(false),
            Self::Complete(rows) | Self::Keys(rows) => {
                while let Some(row) = rows.next_if(|row| match row {
                    Ok((held, _)) => held.as_slice() < key,
                    Err(_) => true,
                }) {
                    drop(row?);
                }
                let row = rows
                    .next_if(|row| match row {
                        Ok((held, _)) => held.as_slice() == key,
                        Err(_) => true,
                    })
                    .transpose()?;
                Ok(row.is_some())
            }
        }
    }
}

struct Bodies {
    pins: Vec<(RangeInclusive<u32>, crate::pin::Pin<'static>)>,
    allowance: usize,
    _charge: shukuzo_core::memory::Charge,
}

/// Inserts one emitted batch into its wanted Index file's run builder.
fn insert(builders: &[Mutex<RunBuilder>]) -> impl FnMut(usize, Batch) -> Result<bool, StoreError> {
    move |at, batch| {
        // reason: the fold emits only for wanted files, and every one has a run builder.
        let builder = builders.get(at).expect("every wanted file has a run builder");
        match batch {
            Batch::Rows { rows, charge: _charge } => builder.lock().insert_rows(&rows)?,
            Batch::Refused(error) => builder.lock().refuse(error),
        }
        Ok(true)
    }
}

/// Resolves parent sources before serialization can begin.
pub(crate) struct Preparation<'wanted> {
    store: &'wanted Store,
    fold: Fold<'wanted>,
    state: u32,
    merkle: Arc<(MerkleValues, shukuzo_core::memory::Charge)>,
    published: Arc<crate::store::Committed>,
    publication: Arc<crate::state::kept::Publication>,
    blocks: Option<RangeInclusive<u32>>,
    lease: Arc<crate::store::Lease>,
}

/// One source's begun fold and captured parent readers, without a live store.
pub(crate) struct Prepared<'wanted> {
    fold: Fold<'wanted>,
    parent: Option<(ParentRows, shukuzo_core::memory::Charge)>,
    bodies: Option<Bodies>,
    lease: Arc<crate::store::Lease>,
}

/// An Index source folded directly into this closing's run builders.
pub(crate) struct Closing<'wanted, 'builders> {
    fold: Fold<'wanted>,
    parent: Option<(ParentRows, shukuzo_core::memory::Charge)>,
    bodies: Option<Bodies>,
    builders: &'builders [Mutex<RunBuilder>],
    _lease: Arc<crate::store::Lease>,
}

/// The blocks a preparation reads the parent state at and folds history from.
#[derive(Clone, Copy)]
pub(crate) struct Points {
    /// The block whose state is the parent of every wanted source.
    pub base: u32,
    /// The first history point the store holds.
    pub history: u32,
}

impl<'wanted> Preparation<'wanted> {
    pub(crate) fn new(
        store: &'wanted Store,
        wanted: &'wanted [Wanted<'wanted>],
        declarations_for_bodies: &'wanted [(RangeInclusive<u32>, Option<schema::FileSchema>)],
        points: Points,
        published: Arc<crate::store::Committed>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Self, StoreError> {
        let Points { base, history } = points;
        for source in wanted {
            let blocks = &source.blocks;
            let Some(parent) = blocks.start().checked_sub(1) else {
                return Err(StoreError::MissingParentState { block: *blocks.start() });
            };
            if parent < base {
                return Err(StoreError::MissingHistory { block: parent });
            }
        }
        let Ok(batch_rows) = usize::try_from(file::PAGE_ROWS) else {
            return Err(StoreError::CountOverflow);
        };
        // Every partition retains these shared parent readers through its fold or lease.
        let retained = crate::import::charge(
            budget,
            size_of::<crate::state::kept::Publication>()
                + size_of::<(MerkleValues, shukuzo_core::memory::Charge)>()
                + size_of::<crate::store::Lease>()
                + 6 * size_of::<usize>(),
        )?;
        let fold = Fold::new(
            wanted,
            declarations_for_bodies,
            store.chain().extension(),
            history,
            retained,
            batch_rows,
        )?;
        let _files_guard = store.core().files.read();
        let block_rows = published.read.open_table(crate::block::BLOCKS)?;
        // reason: a held base header proves the base available; nothing reads it.
        let base_header = crate::finality::capture(
            &store.chain().genesis_hash(),
            &block_rows,
            &published.published.catalogue,
            base,
            published.published.finalized.map(|(number, _)| number),
        )?;
        if base_header.is_none() {
            return Err(StoreError::MissingHeader { block: base });
        }
        let state = base;
        let publication =
            Arc::new(crate::state::kept::Publication::new(store.core(), Arc::clone(&published)));
        let merkle =
            crate::state::kept::merkle(&publication, state, budget, &store.chain().genesis_hash())?;
        let mut blocks: Option<RangeInclusive<u32>> = None;
        for source in wanted {
            let wanted_blocks = &source.blocks;
            blocks = match blocks {
                Some(span) => Some(
                    (*span.start()).min(*wanted_blocks.start())
                        ..=(*span.end()).max(*wanted_blocks.end()),
                ),
                None => Some(wanted_blocks.clone()),
            };
        }
        Ok(Self {
            store,
            fold,
            state,
            merkle: Arc::new(merkle),
            published,
            publication,
            blocks,
            lease: Arc::new(store.core().lease(base)),
        })
    }

    pub(crate) fn entries(&self) -> &BTreeSet<Entry> {
        self.fold.entries()
    }

    pub(crate) fn partition(
        &mut self,
        entry: &Entry,
    ) -> Result<Option<Prepared<'wanted>>, StoreError> {
        let Some(mut fold) = self.fold.partition(entry)? else { return Ok(None) };
        let begun = fold.begin(entry)?;
        let budget = fold.budget().cloned();
        let budget = budget.as_ref();
        let mut charge = crate::import::charge(budget, 0)?;
        let parent = match (entry, &begun) {
            (Entry::Main(key), Some(begun))
                if begun.member() && self.merkle.0.position(key.bytes()).is_some() =>
            {
                charge.grow(key.bytes().len())?;
                let rows = crate::state::kept::HistoryRows::new(
                    &self.publication,
                    &self.store.chain().genesis_hash(),
                    Some(self.state),
                    crate::state::kept::Entries::Single(key.clone()),
                    budget,
                    &(Bound::Included(key.bytes()), Bound::Unbounded),
                )?;
                if begun.complete() || matches!(key, shukuzo_core::merkle::Key::Short(_)) {
                    ParentRows::Complete(rows.peekable())
                } else {
                    ParentRows::Keys(rows.peekable())
                }
            }
            _ => ParentRows::Absent,
        };
        if begun.as_ref().is_some_and(Begun::event) {
            // reason: the caller begins event sources only for main storage entries.
            let Entry::Main(key) = entry else { unreachable!("an event source is main storage") };
            let mut rows: crate::state::kept::HistoryRows<file::Row> =
                crate::state::kept::HistoryRows::new(
                    &self.publication,
                    &self.store.chain().genesis_hash(),
                    Some(self.state),
                    crate::state::kept::Entries::Single(key.clone()),
                    budget,
                    &(Bound::Included(key.bytes()), Bound::Included(key.bytes())),
                )?;
            let carried = rows
                .next()
                .transpose()?
                .map(|(_, StorageBytes { hashed: _, bytes })| {
                    crate::import::charge(budget, bytes.capacity()).map(|held| (bytes, held))
                })
                .transpose()?;
            fold.carry(carried);
        }
        let bodies = if *entry == Entry::Extrinsics { Some(self.bodies(budget)?) } else { None };
        Ok(Some(Prepared {
            fold,
            parent: Some((parent, charge)),
            bodies,
            lease: Arc::clone(&self.lease),
        }))
    }

    /// The pinned body files of the captured blocks, with the workspace of their merge.
    fn bodies(&self, budget: Option<&Arc<Budget>>) -> Result<Bodies, StoreError> {
        let kind = Kind::Storage(Storage::Changes(Entry::Extrinsics));
        let mut working = crate::import::charge(budget, 0)?;
        let mut pins = Vec::new();
        if let Some(blocks) = &self.blocks {
            for (_, pin) in crate::close::pins(
                &self.store.chain().genesis_hash(),
                &self.published.published,
                &kind,
                blocks,
                crate::close::Selection::Others,
            ) {
                working.reserve(&mut pins, 1)?;
                let own = pin.range();
                let window = (*own.start()).max(*blocks.start())..=(*own.end()).min(*blocks.end());
                pins.push((window, pin));
            }
        }
        let (maximum, input) =
            crate::close::merge::Merge::bounds(pins.iter().map(|(_, pin)| pin), budget)?;
        let allowance = maximum.max(input);
        let owners = crate::close::merge::Merge::allocation_bytes(pins.len())?;
        let bytes = allowance
            .checked_mul(pins.len())
            .and_then(|bytes| bytes.checked_add(owners))
            .ok_or(StoreError::SizeOverflow)?;
        working.grow(bytes)?;
        Ok(Bodies { pins, allowance, _charge: working })
    }

    pub(crate) fn prepared(self) -> Prepared<'wanted> {
        Prepared { fold: self.fold, parent: None, bodies: None, lease: self.lease }
    }
}

impl<'wanted> Prepared<'wanted> {
    pub(crate) fn bind<'builders>(
        self,
        builders: &'builders [Mutex<RunBuilder>],
    ) -> Closing<'wanted, 'builders> {
        Closing {
            fold: self.fold,
            parent: self.parent,
            bodies: self.bodies,
            builders,
            _lease: self.lease,
        }
    }
}

impl Closing<'_, '_> {
    /// Starts the keys of the active source's parent before `key`, then `key` itself.
    fn parent(&mut self, key: Option<&[u8]>, emit: &mut Emit<'_>) -> Result<(), StoreError> {
        // reason: only a source with prepared parent readers reaches its keys.
        let (parent, _) = self.parent.as_mut().expect("the active source has a parent");
        while let Some(key) = parent.before(key)? {
            let _ = self.fold.base(&key, Presence::Present, emit)?;
        }
        if let Some(key) = key {
            let present = if parent.present(key)? { Presence::Present } else { Presence::Absent };
            let _ = self.fold.base(key, present, emit)?;
        }
        Ok(())
    }

    /// Whether this fold reads the rows of `kind`, once it began it.
    pub(crate) fn observes(&self, kind: &Kind) -> bool {
        match kind {
            Kind::Storage(Storage::Changes(entry)) => {
                *entry == Entry::Extrinsics || self.fold.active(entry)
            }
            Kind::Storage(Storage::Snapshot(_)) | Kind::Chain(_) => false,
        }
    }

    pub(crate) fn row(&mut self, kind: &Kind, row: &file::Row) -> Result<(), StoreError> {
        let Kind::Storage(Storage::Changes(entry)) = kind else { return Ok(()) };
        let builders = self.builders;
        let emit = &mut insert(builders);
        if *entry == Entry::Extrinsics {
            let _ = self.fold.body(row, emit)?;
            return Ok(());
        }
        if !self.fold.active(entry) {
            return Ok(());
        }
        if self.fold.member() && self.fold.starts(row.key()) {
            self.parent(Some(row.key()), emit)?;
        }
        let _ = self.fold.change(row, emit)?;
        Ok(())
    }

    pub(crate) fn end(&mut self, kind: &Kind) -> Result<(), StoreError> {
        let Kind::Storage(Storage::Changes(entry)) = kind else { return Ok(()) };
        if !self.fold.active(entry) {
            return Ok(());
        }
        let builders = self.builders;
        let emit = &mut insert(builders);
        if self.fold.member() {
            self.parent(None, emit)?;
        }
        self.parent = None;
        let _ = self.fold.end(emit)?;
        Ok(())
    }

    pub(crate) fn held_bodies(&mut self) -> Result<(), StoreError> {
        // reason: only the body partition holds bodies and reaches this call.
        let bodies = self.bodies.as_ref().expect("the body partition was prepared");
        let rows = crate::close::merge::Merge::files(&bodies.pins, bodies.allowance)?;
        let emit = &mut insert(self.builders);
        for row in rows {
            let _ = self.fold.body(&row?, emit)?;
        }
        Ok(())
    }

    /// Inserts the buffered rows once every source was consumed.
    pub(crate) fn finish(self) -> Result<(), StoreError> {
        let _ = self.fold.finish(&mut insert(self.builders))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use parity_scale_codec::Encode as _;
    use scale_info::TypeInfo as _;
    use shukuzo_core::merkle::{Entry, StorageBytes};

    use crate::file::{Kind, Storage};
    use crate::import::index::closing::{Points, Preparation};

    #[test]
    fn membership_projection_matches_parent_lookups_and_code_runs() {
        use crate::import::index::tests::{extension, metadata, path, schema, storage};
        use frame_decode::storage::encode_storage_key_prefix;

        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        let budget = crate::store::tests::budget();
        let mut retained = budget.charge(0).unwrap();
        let index = Entry::Index(path(sp_core::crypto::AccountId32::type_info()));
        let metadata = metadata(false);
        let schemas = schema(&metadata, &extension(false), &index).unwrap().unwrap();
        let native = schemas.get(&crate::import::index::tests::entry("First")).unwrap().0.clone();
        let entries = ["Written", "Second", "Missing"].map(|name| {
            Entry::Main(Entry::of(&encode_storage_key_prefix("Kept", name)).into_owned())
        });
        let sources = entries
            .iter()
            .cloned()
            .map(|entry| (entry, (native.clone(), vec![0])))
            .collect::<BTreeMap<_, _>>();
        let later = sources
            .iter()
            .filter(|(entry, _)| **entry != entries[0])
            .map(|(entry, source)| (entry.clone(), source.clone()))
            .collect::<BTreeMap<_, _>>();
        let earlier = sources
            .iter()
            .filter(|(entry, _)| **entry != entries[1])
            .map(|(entry, source)| (entry.clone(), source.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut reports = Vec::new();
        for transition in [false, true] {
            let declarations = if transition {
                vec![(4092..=4093, Some(earlier.clone())), (4094..=4095, Some(later.clone()))]
            } else {
                vec![(4092..=4095, Some(sources.clone()))]
            };
            let wanted = [crate::import::index::Wanted {
                occurrence: None,
                index: &index,
                declarations: declarations.as_slice(),
                blocks: 4093..=4095,
            }];
            let builders = crate::import::index::tests::builders(&store, &wanted);
            let mut capture = Preparation::new(
                &store,
                &wanted,
                &[],
                Points { base: 4092, history: 4092 },
                store.core().published.load_full(),
                Some(&budget),
            )
            .unwrap();
            let mut keys = BTreeMap::new();
            let mut writes = BTreeMap::new();
            let mut presence = Vec::new();
            for entry in &entries {
                let mut closing = capture.partition(entry).unwrap().unwrap().bind(&builders);
                // reason: the generated source entries are all main storage prefixes.
                let Entry::Main(prefix) = entry else { unreachable!("generated main entry") };
                let kind = Kind::Storage(Storage::Changes(entry.clone()));
                let mut initial = BTreeSet::new();
                let mut changed = Vec::new();
                for account in 0_u8..32 {
                    let suffix = vec![account; 32];
                    let key = [prefix.bytes(), suffix.as_slice()].concat();
                    let expected = crate::state::kept::get(
                        &crate::state::kept::Publication::current(store.core()),
                        &store.chain().genesis_hash(),
                        Some(4092),
                        Some(&capture.merkle.0),
                        Some(&budget),
                        None,
                        &key,
                    )
                    .unwrap()
                    .is_some();
                    if expected {
                        let _ = initial.insert(suffix.clone());
                    }
                    // reason: the unchanged Second/9 member must still react to a code-run boundary.
                    if account == 9 {
                        continue;
                    }
                    for block in 4093..=4095 {
                        let present = (u32::from(account) + block) % 3 != 0;
                        let value = block.encode();
                        let row = crate::file::raw::storage(
                            &key,
                            block,
                            if present {
                                Some(StorageBytes::inline(value.as_slice()))
                            } else {
                                None
                            },
                            4096,
                        )
                        .unwrap();
                        closing.row(&kind, &row).unwrap();
                        if block == 4093 {
                            presence.push((
                                entry.clone(),
                                account,
                                expected,
                                closing.fold.present(),
                            ));
                        }
                        changed.push((suffix.clone(), block, present));
                    }
                }
                closing.end(&kind).unwrap();
                closing.finish().unwrap();
                let _ = keys.insert(entry.clone(), initial);
                let _ = writes.insert(entry.clone(), changed);
            }
            let bodies = capture.partition(&Entry::Extrinsics).unwrap().unwrap().bind(&builders);
            bodies.finish().unwrap();
            capture.prepared().bind(&builders).finish().unwrap();
            let actual = crate::import::index::tests::emitted(builders).remove(0);
            let expected = storage(
                &Storage::Changes(index.clone()),
                &(4093..=4095),
                &declarations,
                keys,
                writes,
                &mut retained,
            )
            .unwrap();
            reports.push((transition, presence, expected, actual));
        }
        assert!(
            reports.iter().all(|(_, presence, expected, actual)| {
                presence.iter().all(|(_, _, expected, actual)| *actual == Some(*expected))
                    && expected == actual
            }),
            "membership projection/reference: {reports:#?}"
        );
    }
}
