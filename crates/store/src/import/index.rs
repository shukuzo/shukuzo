mod batch;
mod change;
pub(crate) use change::boundary_rows;
mod derive;
pub(crate) mod items;
pub(crate) use batch::{Batch, Block, Rows, anchor, bounds};
pub(crate) const OCCURRENCES: redb::TableDefinition<'_, u32, &'static [u8]> =
    redb::TableDefinition::new("occurrences");
pub(crate) use derive::{Head, finalized, imported};
pub(crate) mod boundary;
pub(crate) mod domain;
mod encoding;
pub use encoding::LookupEncoding;
pub(crate) mod extract;
pub(crate) mod identity;
pub(crate) mod membership;
pub(crate) mod prepare;
pub(crate) mod snapshot;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::sync::Arc;

use parity_scale_codec::Encode;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};

use crate::code::declared::Resolved;
use crate::code::declared::reader::Point;
use crate::file::raw::Presence;
pub(crate) use crate::import::index::snapshot::{RunBuilder, Runs, Scratch};
use crate::{ErrorKind, StoreError, availability, file, import};

/// One index's compiled value domain and posting sources for a runtime run.
#[derive(Clone)]
pub(crate) struct IndexRun {
    pub domain: Arc<domain::TypeDomain>,
    pub sources: BTreeMap<Entry, Source>,
}

/// One source entry posting into an index run.
#[derive(Clone)]
pub(crate) enum Source {
    Keys { storage: Resolved, positions: Vec<(usize, usize)>, keys: Arc<[Program]> },
    Events { storage: Resolved },
}

/// The first history point, which every store holding history has.
pub(crate) fn first_point(metadata: &redb::ReadOnlyTable<u8, u32>) -> Result<u32, StoreError> {
    let Some(point) = crate::store::metadata_row(metadata, crate::store::FIRST)? else {
        return Err(StoreError::MissingHead);
    };
    Ok(point)
}

/// The state an index file's storage rows derive after, `parent` being its first block's parent
/// state, or the snapshot block. The index's membership at the first history point `history` is
/// its snapshot there, so a changes file starting at that point derives storage presence changes
/// only after it, and its bodies from its first block.
pub(crate) fn derived_after(kind: &file::Storage, parent: u32, history: u32) -> u32 {
    match kind {
        file::Storage::Snapshot(_) => parent,
        file::Storage::Changes(_) => parent.max(history),
    }
}

pub(crate) fn snapshot_from_state<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    mut snapshot: RunBuilder,
    state: &B,
    index: &Entry,
    declarations: &[(RangeInclusive<u32>, Option<IndexRun>)],
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<Runs, StoreError> {
    import::require_active(active)?;
    let Entry::Index(_) = index else { return Err(StoreError::InvalidTag) };
    let point = snapshot.point();
    let Some((blocks, run)) = declarations.last() else { return Err(StoreError::RecordMismatch) };
    if !blocks.contains(&point) {
        return Err(StoreError::RecordMismatch);
    }
    let declared = run.as_ref().ok_or(StoreError::UnknownIndex { block: point })?;
    for (entry, source) in &declared.sources {
        let Source::Keys { storage, positions, keys } = source else { continue };
        import::require_active(active)?;
        // reason: index storage sources are always main storage prefixes.
        let Entry::Main(Key::Prefix(prefix)) = entry else { unreachable!("index storage source") };
        let mut args = sp_state_machine::IterArgs::default();
        args.prefix = Some(prefix);
        let Ok(scanned) = state.keys(args) else { return Err(StoreError::ReadState) };
        for key in scanned {
            let Ok(key) = key else { return Err(StoreError::ReadState) };
            let Some(suffix) = key.strip_prefix(prefix.as_slice()) else {
                return Err(StoreError::UnexpectedKey);
            };
            import::require_active(active)?;
            let mut scratch = import::charge(budget, 0)?;
            let projected = extract::storage_members(
                storage,
                keys,
                positions,
                entry,
                &key,
                point,
                &mut scratch,
            )?;
            let mut members = BTreeSet::new();
            scratch.grow(availability::tree_bytes::<std::borrow::Cow<'_, [u8]>>(
                projected.len() * 2,
            )?)?;
            for member in projected {
                let bytes = declared
                    .domain
                    .encoded(member.declaration, member.bytes, &mut scratch)
                    .map_err(extract::alignment_error)?;
                let _ = members.insert(bytes);
            }
            for member in members {
                snapshot.push(indexed(
                    &(member.as_ref(), entry, suffix),
                    point,
                    Presence::Present,
                ))?;
            }
        }
    }
    import::require_active(active)?;
    snapshot.finish()
}

pub(crate) fn schemas(
    point: &mut Point<'_>,
    selected: Option<&BTreeSet<Entry>>,
    charge: &mut Charge,
) -> Result<BTreeMap<Entry, IndexRun>, StoreError> {
    let event = point.event_storage(charge)?;
    let mut scratch = charge.split(0);
    let wanted = match selected {
        Some(entries) => availability::entries(
            entries.iter().filter(|entry| matches!(entry, Entry::Index(_))),
            &mut scratch,
        )?,
        None => point.indices(&mut scratch)?,
    };
    let mut key_programs: BTreeMap<[u8; crate::code::HASH_BYTES], Arc<[Program]>> = BTreeMap::new();
    let mut indices = BTreeMap::new();
    for entry in wanted {
        let Entry::Index(path) = &entry else { continue };
        let Some(index) = point.index(path, charge)? else { continue };
        let Some(domain) = domain::TypeDomain::available(&index, charge)? else { continue };
        let mut sources = BTreeMap::new();
        for (name, raw_positions) in &index.domain().sources {
            let storage = point.storage(name, charge)?;
            let keys = match key_programs.get(&name.prefix) {
                Some(compiled) => Arc::clone(compiled),
                None => {
                    let compiled = compile_key_programs(&storage, charge)?;
                    scratch.grow(availability::tree_bytes::<(
                        [u8; crate::code::HASH_BYTES],
                        Arc<[Program]>,
                    )>(1)?)?;
                    let _ = key_programs.insert(name.prefix, Arc::clone(&compiled));
                    compiled
                }
            };
            let entry_decl = storage.storage();
            let mut positions = Vec::new();
            charge.reserve(&mut positions, raw_positions.len())?;
            for &raw in raw_positions {
                let part = usize::try_from(raw).ok().ok_or(StoreError::CountOverflow)?;
                let key_tree = entry_decl.root.keys.get(part).ok_or(StoreError::RecordMismatch)?;
                let site = storage.bind(key_tree, &entry_decl.definitions)?;
                let slot = domain::position(index.domain(), &site, &mut scratch)
                    .map_err(extract::alignment_error)?
                    .ok_or(StoreError::RecordMismatch)?;
                positions.push((part, slot));
            }
            let source_entry = Entry::Main(Key::Prefix(name.prefix));
            charge.grow(
                availability::tree_bytes::<(Entry, Source)>(1)?
                    + availability::entry_bytes(&source_entry)?,
            )?;
            let _ = sources.insert(source_entry, Source::Keys { storage, positions, keys });
        }
        if let Some((event_name, event_storage)) = &event {
            let event_entry = Entry::Main(Key::Prefix(event_name.prefix));
            if let btree_map::Entry::Vacant(slot) = sources.entry(event_entry) {
                charge.grow(
                    availability::tree_bytes::<(Entry, Source)>(1)?
                        + availability::entry_bytes(slot.key())?,
                )?;
                let _ = slot.insert(Source::Events { storage: event_storage.clone() });
            }
        }
        charge.grow(
            availability::tree_bytes::<(Entry, IndexRun)>(1)? + availability::entry_bytes(&entry)?,
        )?;
        let _ = indices.insert(entry, IndexRun { domain, sources });
    }
    Ok(indices)
}

fn compile_key_programs(
    storage: &Resolved,
    charge: &mut Charge,
) -> Result<Arc<[Program]>, StoreError> {
    let entry_decl = storage.storage();
    let mut programs = Vec::new();
    charge.reserve(&mut programs, entry_decl.root.keys.len())?;
    for key_tree in &entry_decl.root.keys {
        let site = storage.bind(key_tree, &entry_decl.definitions)?;
        programs.push(Program::skip_declared(&site, charge).map_err(extract::alignment_error)?);
    }
    Ok(Arc::from(programs))
}

/// The index row of `term` at `block`, encoded once into the buffer that becomes the row.
pub(crate) fn indexed<Term: Encode>(term: &Term, block: u32, presence: Presence) -> file::Row {
    let mut key = Vec::with_capacity(term.encoded_size() + file::raw::PRESENCE_BYTES);
    term.encode_to(&mut key);
    file::raw::presence(key, block, presence)
}

/// Whether an input failure withholds only its own index.
pub(crate) const fn refuses(kind: ErrorKind) -> bool {
    match kind {
        ErrorKind::Source | ErrorKind::Request | ErrorKind::Unavailable => true,
        ErrorKind::Backend
        | ErrorKind::Damaged
        | ErrorKind::Newer
        | ErrorKind::Ended
        | ErrorKind::Exhausted => false,
    }
}

fn same_keys(left: &Resolved, right: &Resolved) -> bool {
    let left_decl = left.storage();
    let right_decl = right.storage();
    let same_root = left_decl.root.hashers == right_decl.root.hashers
        && left_decl.root.keys == right_decl.root.keys;
    same_root && left_decl.definitions == right_decl.definitions && left.outers() == right.outers()
}

#[cfg(test)]
pub(crate) mod tests;
