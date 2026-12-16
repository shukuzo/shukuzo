use core::ops::RangeInclusive;
use std::path::Path;

use crate::close::{self, Encoded, Replacement, Writing, Written};
use crate::file::packed::{self, RegionRole};
use crate::file::{Kind, Range, Storage, raw};
use crate::import::index::identity::Floor;
use crate::import::index::{self, Batch};
use crate::state::Lineage;
use crate::{Store, StoreError};

pub(crate) fn write(
    store: &Store,
    published: &std::sync::Arc<crate::store::Committed>,
    source: &Lineage,
    range: &Range,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let writing = Writing::try_new(store)?;
    for floor in [Floor::State, Floor::Bodies] {
        let blocks = source.overlays().iter().map(|block| (block.number(), block.occurrences()));
        let batch = Batch::try_new(blocks, floor, |number, entry| {
            let at = source.overlays().partition_point(|block| block.number() < number);
            let changes = source.changes().get(at).expect("one payload per block");
            index::boundary_rows(store, published, changes, entry)
        })?;
        if batch.regions().next().is_none() {
            continue;
        }
        emit(store, &writing, &batch, range, written)?;
    }
    Ok(())
}

pub(crate) fn bodies<'body, I: Iterator<Item = (u32, index::Body<'body>)>>(
    store: &Store,
    directory: &Path,
    range: RangeInclusive<u32>,
    bodies: I,
    written: &mut Vec<Replacement>,
) -> Result<(), StoreError> {
    let blocks = index::bodies(&store.core().published.load().read, &range, bodies)?;
    replace(
        store,
        directory,
        range,
        blocks.iter().map(|(number, block)| (*number, block)),
        Floor::Bodies,
        written,
    )
}

pub(crate) fn genesis(
    store: &Store,
    write: &redb::WriteTransaction,
    next: &mut crate::store::Published,
    block: &index::Block,
) -> Result<(), StoreError> {
    let mut written = Vec::new();
    let directory = &store.core().directory;
    for floor in [Floor::State, Floor::Bodies] {
        replace(store, directory, 0..=0, core::iter::once((0, block)), floor, &mut written)?;
    }
    if !written.is_empty() {
        close::synced(directory, &store.core().writes);
    }
    close::gap::install(
        store,
        &mut written,
        next,
        &mut write.open_table(crate::store::FILES)?,
        &mut write.open_table(crate::store::CATALOGUE_REVISION)?,
    )
}

fn replace<'block, I: Iterator<Item = (u32, &'block index::Block)>>(
    store: &Store,
    directory: &Path,
    range: RangeInclusive<u32>,
    input: I,
    floor: Floor,
    written: &mut Vec<Replacement>,
) -> Result<(), StoreError> {
    let published = store.core().published.load_full();
    let batch = Batch::try_new(input, floor, |_, _| Err(StoreError::InvalidSource))?;
    if batch.regions().next().is_none() {
        return Ok(());
    }
    let mut writing = Writing::try_new(store)?;
    writing.directory = directory;
    let mut output = Vec::new();
    emit(store, &writing, &batch, &Range::Changes(range), &mut output)?;
    for Written { kind, record, blocks: _, points: _ } in output {
        let earlier = written.iter().map(|file| (&file.removed, &file.record));
        let removed =
            close::removed_after(store.core(), &published, &kind, record.range.blocks(), earlier)?;
        written.push(Replacement { kind, record, removed });
    }
    Ok(())
}

fn emit(
    store: &Store,
    writing: &Writing<'_>,
    batch: &Batch,
    range: &Range,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let binding = packed::Binding {
        chain: store.chain().genesis_hash(),
        kind: packed::Kind::Index,
        range: range.clone(),
    };
    let mut encoded = Vec::new();
    let output = close::write_kind(writing, &binding, |mut packed| {
        for (key, domain, rows) in batch.regions() {
            let entry = key.entry.as_ref().expect("an Index region names its entry");
            let (next, facts) = packed.append(
                key.clone(),
                domain,
                packed::Arrays::Absent,
                raw::paged::Source::Rows(&mut |sink| send(rows, sink)),
            )?;
            packed = next;
            encoded.push(Encoded {
                kind: Kind::Storage(if key.role == RegionRole::IndexSnapshot {
                    Storage::Snapshot(entry.clone())
                } else {
                    Storage::Changes(entry.clone())
                }),
                range: if key.role == RegionRole::IndexSnapshot {
                    Range::Snapshot(key.from)
                } else {
                    Range::Changes(domain.blocks())
                },
                region: facts.region,
                counts: close::snapshot::Counts::new(),
            });
        }
        Ok(packed)
    })?;
    written.extend(close::finished(output, encoded)?);
    Ok(())
}

fn send(rows: &[crate::file::Row], sink: &mut raw::paged::Sink<'_>) -> Result<(), StoreError> {
    for row in rows {
        sink(row.clone())?;
    }
    Ok(())
}
