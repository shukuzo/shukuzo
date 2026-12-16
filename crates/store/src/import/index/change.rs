//! A changed declaration projects the parent keys and the block's writes together.

use core::ops::Bound;
use std::collections::BTreeSet;
use std::sync::Arc;

use scale_info::Path;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::changes::Changes;
use crate::code::declared::{self, reader};
use crate::file::Storage;
use crate::file::raw::{KeyRow, Presence};
use crate::import::index::identity::{self, Occurrence};
use crate::import::index::membership::Domains;
use crate::import::index::{self, Folded, KeyFold, Selection, items};
use crate::state::kept::{Entries, HistoryRows, Publication};
use crate::{Store, StoreError, code};

pub(crate) fn boundary_rows(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    changes: &Changes,
    entry: &Entry,
) -> Result<Option<(items::Members, items::Members)>, StoreError> {
    let (_, segments) = identity::decode(entry)?;
    let logical = Entry::Index(Path { segments: Vec::from(segments) });
    let capture = Arc::new(Publication::new(store.core(), Arc::clone(published)));
    match project(store, &capture, changes, &logical) {
        Ok(rows) => Ok(Some(rows)),
        Err(error) if index::refuses(error.kind()) => Ok(None),
        Err(error) => Err(error),
    }
}

fn project(
    store: &Store,
    capture: &Arc<Publication>,
    changes: &Changes,
    entry: &Entry,
) -> Result<(items::Members, items::Members), StoreError> {
    let number = changes.number();
    let parent = number - 1;
    let points = number..=number;
    let mut charge = Charge::default();
    let runs = declarations(capture, entry, parent, number, &mut charge)?;
    let Selection { runs: schemas, required } =
        index::declarations(&Storage::Changes(entry.clone()), &points, &runs, &mut charge)?;
    let domains = Domains::try_new(&schemas, &mut charge)?;
    let (mut output, mut snapshot) = (Vec::new(), Vec::new());
    let main = changes.main();
    for source in &required {
        let Entry::Main(prefix) = source else { return Err(StoreError::UnsupportedEntry) };
        let mut keys = HistoryRows::<KeyRow>::try_new(
            capture,
            &store.chain().genesis_hash(),
            Some(parent),
            Entries::Single(prefix.clone()),
            None,
            &(Bound::Included(prefix.bytes()), Bound::Unbounded),
        )?;
        let mut old = keys.next().transpose()?;
        let mut at = main.partition_point(|key| key < prefix.bytes());
        // Bound: each pass consumes a parent key, a write, or both.
        loop {
            let write = main.get(at).filter(|(key, _)| key.starts_with(prefix.bytes()));
            let prior = old.as_ref().map(|(key, ())| key.as_slice());
            let key = match (prior, write) {
                (Some(key), Some((changed, _))) => key.min(changed),
                (Some(key), None) | (None, Some((key, _))) => key,
                (None, None) => break,
            };
            let existed = prior == Some(key);
            let mut folded =
                Folded::new(if existed { Presence::Present } else { Presence::Absent });
            let mut fold = KeyFold {
                schemas: &schemas,
                points: &points,
                entry: source,
                key,
                output: &mut output,
                snapshot: Some(&mut snapshot),
                admit: &mut charge,
                domains: &domains,
            };
            if let Some((written, value)) = write
                && written == key
            {
                let current = match value {
                    Some(_) => Presence::Present,
                    None => Presence::Absent,
                };
                folded.write(number, current, parent, &mut fold)?;
                at += 1;
            }
            folded.end(&mut fold)?;
            if existed {
                old = keys.next().transpose()?;
            }
        }
    }
    let before =
        schemas.first().and_then(|run| run.sources).map(items::sources).unwrap_or(Vec::new());
    let after = schemas
        .last()
        .and_then(|run| run.sources)
        .ok_or(StoreError::UnknownIndex { block: number })?;
    let current = items::sources(after);
    Ok((
        items::pack(Occurrence::Keys, output, &before, &current)?,
        items::pack(Occurrence::Keys, snapshot, &current, &current)?,
    ))
}

fn declarations(
    capture: &Publication,
    entry: &Entry,
    parent: u32,
    number: u32,
    charge: &mut Charge,
) -> Result<crate::close::changes::Ranges, StoreError> {
    let read = &capture.committed().read;
    let table = read.open_table(declared::DECLARATIONS)?;
    let prepared = read.open_table(crate::runtime::PREPARED)?;
    let selected = BTreeSet::from([entry.clone()]);

    let mut runs = Vec::new();
    reader::visit(read, &(parent..=number), number, |range, runtime| {
        let schema = if let declared::Runtime::Read(hash) = runtime {
            let state = code::state(*range.start()).0;
            let mut point =
                reader::Point::recorded(&table, &prepared, state, &hash, Charge::default())?;
            index::schemas(&mut point, Some(&selected), charge)?.remove(entry)
        } else {
            None
        };
        runs.push((range, schema));
        Ok(true)
    })?;
    Ok(runs)
}
