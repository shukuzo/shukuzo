//! A changed declaration projects the parent keys and the block's writes together.

use core::ops::Bound;
use std::collections::BTreeSet;
use std::sync::Arc;

use scale_info::Path;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::changes::Changes;
use crate::code::declared::{self, reader};
use crate::file::raw::KeyRow;
use crate::import::index::boundary::Boundary;
use crate::import::index::membership::{KeyDeclaration, KeyPresence, Transition};
use crate::import::index::{self, extract, identity, items};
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
    let mut charge = Charge::default();
    let runs = declarations(capture, entry, parent, number, &mut charge)?;
    let previous = runs.first().and_then(|(_, run)| run.as_ref());
    let run = runs
        .last()
        .and_then(|(_, run)| run.as_ref())
        .ok_or(StoreError::UnknownIndex { block: number })?;
    let boundary = match previous {
        Some(old) if !old.domain.same_encoding(&run.domain) => Some(
            Boundary::try_new(&old.domain, &run.domain, &mut charge)
                .map_err(extract::alignment_error)?,
        ),
        Some(_) | None => None,
    };
    let before = previous.map(items::sources).unwrap_or(Vec::new());
    let current = items::sources(run);
    let mut required = BTreeSet::<&Entry>::new();
    required.extend(before.iter().chain(&current).copied());
    let (mut output, mut snapshot) = (Vec::new(), Vec::new());
    let main = changes.main();
    for source in required {
        let older = previous.and_then(|old| KeyDeclaration::get(old, source));
        let newer = KeyDeclaration::get(run, source);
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
            let written = write.filter(|(changed, _)| *changed == key);
            let present = match written {
                Some((_, value)) => {
                    at += 1;
                    value.is_some()
                }
                None => existed,
            };
            Transition {
                entry: source,
                key,
                block: number,
                before: KeyPresence { declaration: older, present: existed },
                after: KeyPresence { declaration: newer, present },
                boundary: boundary.as_ref(),
                written: written.is_some(),
            }
            .rows(&mut charge, Some(&mut snapshot), &mut output)?;
            if existed {
                old = keys.next().transpose()?;
            }
        }
    }
    Ok((items::pack(output, &before, &current)?, items::pack(snapshot, &current, &current)?))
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
    if runs.first().is_none_or(|(range, _)| !range.contains(&parent))
        || runs.last().is_none_or(|(range, _)| !range.contains(&number))
    {
        return Err(StoreError::RecordMismatch);
    }
    Ok(runs)
}
