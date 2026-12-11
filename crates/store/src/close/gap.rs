use core::ops::RangeInclusive;
use std::collections::BTreeMap;

use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::merkle::Entry;

use crate::close::{Flush, Replacement, Revisions, holds, persist_at};
use crate::file::{self, Kind};
use crate::store::FILES;
use crate::{Store, StoreError};

#[cfg(test)]
pub(crate) mod tests;

/// Writes the block file of `blocks`, a backfilled file range from the history start on, from its
/// gap rows with closing's writer, and returns whether a block file holds them: the warp target's
/// whole range replaces the partial file its closing wrote, once closing has closed it. `false`
/// while the gap rows do not hold every block of the range. Every gap row is authenticated, so the
/// file holds only authenticated headers.
pub(crate) fn blocks(store: &Store, blocks: RangeInclusive<u32>) -> Result<bool, StoreError> {
    let capture = store.core().files.read();
    let published = store.core().published.load_full();
    let read = &published.read;
    let file_rows = read.open_table(FILES)?;
    if holds(&file_rows, &Kind::Chain(file::Chain::Block), &file::Range::Changes(blocks.clone()))? {
        return Ok(true);
    }
    // reason: authenticated ancestry is contiguous from its lowest block up; below it only
    // warp-proof headers remain, one per set change, so a row there does not hold the range.
    if crate::store::metadata_row(&read.open_table(crate::store::METADATA)?, crate::store::LOWEST)?
        .is_none_or(|lowest| lowest > *blocks.start())
    {
        return Ok(false);
    }
    // Authenticated ancestors can span current rows and a previously closed partial file.
    let committed = crate::store::resume(read)?.committed.map(|head| head.number());
    let block_rows = read.open_table(crate::block::BLOCKS)?;
    let tables =
        crate::finality::HeaderTables { blocks: &block_rows, published: &published.published };
    let header = crate::finality::header(store, tables, *blocks.end(), committed)?;
    if header.is_none() {
        return Ok(false);
    }
    drop(block_rows);
    drop(file_rows);
    drop(published);
    drop(capture);
    bodies(store, blocks.clone())?;
    holds(
        &store.core().db.begin_read()?.open_table(FILES)?,
        &Kind::Chain(file::Chain::Block),
        &file::Range::Changes(blocks),
    )
}

/// Removes the gap rows below `start`, the first block of the pruning window, whose block file
/// holds their headers, as `sc-client-db`'s block pruning discards bodies below its window.
pub(crate) fn prune(store: &Store, start: u32) -> Result<(), StoreError> {
    loop {
        let read = store.core().db.begin_read()?;
        #[expect(
            clippy::disallowed_methods,
            reason = "Before the first committed state, the block-row reader can include only genesis."
        )]
        let committed = crate::store::resume(&read)?.committed.map_or(0, |head| head.number());
        let files = read.open_table(FILES)?;
        let settled = store.settled_from()?;
        let kind = Kind::Chain(file::Chain::Block);
        let block_rows = read.open_table(crate::block::BLOCKS)?;
        let mut ranges = Vec::new();
        let mut end = None;
        for row in crate::block::rows_in(&block_rows, 0..=start.saturating_sub(1), committed)? {
            let (key, _) = row?;
            let number = key.value().number;
            if number != 0 && settled.is_some_and(|from| number < from) {
                continue;
            }
            if number >= start {
                break;
            }
            let Some((_, file_row)) =
                files.range((kind.clone(), 0)..=(kind.clone(), number))?.next_back().transpose()?
            else {
                break;
            };
            let range = file_row.value().range.blocks();
            if !range.contains(&number) {
                break;
            }
            if ranges.last() != Some(&range) {
                ranges.push(range);
            }
            end = Some(number);
        }
        let Some(end) = end else { return Ok(()) };
        // reason: end is assigned only after the covering range is present in ranges.
        let through = *ranges.last().expect("gap end has a covering range").end();
        let revisions = Revisions::capture(&block_rows, 0..=through, Some(committed))?;
        drop((block_rows, files, read));
        let state = store.state()?;
        let mut written = Vec::with_capacity(ranges.len());
        for range in ranges {
            written.push(headers(store, &state, range)?);
        }
        drop(state);
        if record(
            store,
            written,
            Some(&revisions),
            None,
            |transaction, _next, catalogue, rows, _metadata, _catalogue_revision| {
                revisions.remove(
                    catalogue,
                    rows,
                    0..=end,
                    &mut transaction.open_table(crate::block::BODIES)?,
                )
            },
        )? {
            return Ok(());
        }
    }
}

/// Closes authenticated bodies and refreshes headers before retiring their captured rows.
pub(crate) fn bodies(store: &Store, blocks: RangeInclusive<u32>) -> Result<(), StoreError> {
    loop {
        let read = store.core().db.begin_read()?;
        #[expect(
            clippy::disallowed_methods,
            reason = "Before the first committed state, the block-row reader can include only genesis."
        )]
        let committed = crate::store::resume(&read)?.committed.map_or(0, |head| head.number());
        let mut first = None;
        let mut end = None;
        let block_rows = read.open_table(crate::block::BLOCKS)?;
        for row in crate::block::rows_in(&block_rows, blocks.clone(), committed)? {
            let (key, row) = row?;
            let key = key.value();
            let row = row.value();
            if key.number != 0 && first.is_some() && row.body.is_none() {
                return Ok(());
            }
            if key.number != 0 && first.is_none() && row.body.is_some() {
                first = Some(key.number);
            }
            end = Some(key.number);
        }
        // reason: a range exists only when a body row set `first` and a row set `end`; either
        // missing leaves none.
        let range = first.zip(end).map(|(first, end)| first..=end);
        let kind = Kind::Storage(file::Storage::Changes(Entry::Extrinsics));
        let files = read.open_table(FILES)?;
        let range = widened(&files, &kind, &blocks, store.chain().blocks_per_file(), range)?;
        let covered = match &range {
            Some(range) => holds(&files, &kind, &file::Range::Changes(range.clone()))?,
            None => true,
        };
        let header_blocks = header_span(store, &files, &blocks)?;
        drop(files);
        let revisions = Revisions::capture(&block_rows, header_blocks.clone(), Some(committed))?;
        drop((block_rows, read));
        if revisions.rows.is_empty() {
            return Ok(());
        }
        let state = store.state()?;
        let mut written = Vec::new();
        // reason: unsettled justification rows can outlive their immutable closed bodies.
        if let Some(range) = range.filter(|_| !covered) {
            written.extend(rewrite(store, &state, kind, range)?);
        }
        written.push(headers(store, &state, header_blocks)?);
        drop(state);
        if record(
            store,
            written,
            Some(&revisions),
            None,
            |transaction, _next, catalogue, rows, _metadata, _catalogue_revision| {
                revisions.remove(
                    catalogue,
                    rows,
                    blocks.clone(),
                    &mut transaction.open_table(crate::block::BODIES)?,
                )
            },
        )? {
            return Ok(());
        }
    }
}

/// `range` widened over the files of `kind` that touch `blocks`, where there is a range. Every
/// writer of `kind` keeps a file inside one file range, so only files from `blocks`' first file
/// range on can touch it.
fn widened(
    files: &impl redb::ReadableTable<(Kind, u32), file::Record>,
    kind: &Kind,
    blocks: &RangeInclusive<u32>,
    blocks_per_file: u32,
    mut range: Option<RangeInclusive<u32>>,
) -> Result<Option<RangeInclusive<u32>>, StoreError> {
    let first = *blocks.start() / blocks_per_file * blocks_per_file;
    for row in files.range((kind.clone(), first)..=(kind.clone(), *blocks.end()))? {
        let (_, row) = row?;
        let held = row.value().range.blocks();
        if held.end() >= blocks.start()
            && let Some(range) = &mut range
        {
            *range = (*range.start()).min((*held.start()).max(*blocks.start()))
                ..=(*range.end()).max((*held.end()).min(*blocks.end()));
        }
    }
    Ok(range)
}

/// The blocks the rewritten block file covers: `blocks` and the held block files of its file range.
fn header_span(
    store: &Store,
    files: &impl redb::ReadableTable<(Kind, u32), file::Record>,
    blocks: &RangeInclusive<u32>,
) -> Result<RangeInclusive<u32>, StoreError> {
    let kind = Kind::Chain(file::Chain::Block);
    let mut span = blocks.clone();
    let blocks_per_file = store.chain().blocks_per_file();
    let first = *blocks.start() / blocks_per_file * blocks_per_file;
    for row in files.range((kind.clone(), first)..=(kind, *blocks.end()))? {
        let (_, row) = row?;
        let held = row.value().range.blocks();
        // reason: a Block file's range lies inside one file range, so only a held file of
        // this range joins the rewritten one; an adjacent earlier range keeps its own file.
        if held.end().saturating_add(1) >= *blocks.start()
            && held.start() / blocks_per_file == blocks.start() / blocks_per_file
        {
            span = (*span.start()).min(*held.start())..=(*span.end()).max(*held.end());
        }
    }
    Ok(span)
}

/// The native file of `kind` over `blocks` that closing's writer writes from the store's rows and
/// files, or `None` where it writes none.
fn rewrite(
    store: &Store,
    state: &crate::BlockTrie,
    kind: Kind,
    blocks: RangeInclusive<u32>,
) -> Result<Option<Replacement>, StoreError> {
    let removed = crate::close::removed(store.core(), &kind, blocks.clone())?;
    let written = persist_at(
        &store.core().directory,
        &store.core().writes,
        Flush::Synced,
        |output| {
            crate::close::write(
                store,
                state,
                crate::close::Region { kind: &kind, rows: None },
                file::Range::Changes(blocks.clone()),
                output,
                None,
            )
        },
        |_, counts| Ok(counts),
    )?;
    written
        .map(|(claim, counts)| {
            Replacement::new(kind, file::Range::Changes(blocks), &claim, &counts, removed)
        })
        .transpose()
}

/// The block file of `blocks`, which their header rows always write.
fn headers(
    store: &Store,
    state: &crate::BlockTrie,
    blocks: RangeInclusive<u32>,
) -> Result<Replacement, StoreError> {
    rewrite(store, state, Kind::Chain(file::Chain::Block), blocks)?
        .ok_or(StoreError::MissingAncestry)
}

/// Once validation reaches the warp target W: lowers the first complete block to the earliest
/// kept `:code` snapshot's block, or the pruning window's first block if later. W's snapshots
/// stay: a closing snapshots an unchanged child trie only at a snapshot closing, so a later
/// pruning window's floor for such an entry is its snapshot at W.
pub(crate) fn derived(store: &Store, target: u32) -> Result<(), StoreError> {
    let current = store.core().published.load_full();
    let snapshots = Snapshots::capture(store, &current.published, &current.published, Some(target));
    let validated = current.published.validated;
    drop(current);
    if snapshots.waits(validated) {
        return Ok(());
    }
    let _ = record(
        store,
        Vec::new(),
        None,
        Some(snapshots.revision),
        |_, _, _, _, metadata, catalogue_revision| {
            crate::store::files_changed(metadata, catalogue_revision)?;
            snapshots.record(metadata)
        },
    )?;
    Ok(())
}

/// The first complete block a recording lowers, decided against the recording transaction's
/// validated prefix.
pub(crate) struct Snapshots {
    revision: u64,
    complete: Option<u32>,
    /// The validated block the recording waits for: every block of the validated prefix was
    /// executed over its validated parent and its whole change set recorded, so the first
    /// complete block lowers once that prefix reaches it.
    awaits: Option<u32>,
}

impl Snapshots {
    /// The snapshot frontier `next`, the publication replacing `current`, holds for `target`.
    pub(crate) fn capture(
        store: &Store,
        current: &crate::store::Published,
        next: &crate::store::Published,
        target: Option<u32>,
    ) -> Self {
        let mut result = Self { revision: current.revision, complete: None, awaits: None };
        let Some(target) = target else { return result };
        let point = crate::state::kept::history(&next.catalogue, target);
        let through = if next.committed.is_some_and(|head| head.number() > target) {
            target + 1
        } else {
            target
        };
        let window = crate::prune::window(store, next).map(|window| *window.start());
        let first = point.map(|point| window.into_iter().fold(point, u32::max));
        result.complete = first.filter(|first| *first < target);
        result.awaits = Some(through);
        result
    }

    pub(crate) fn matches(&self, revision: u64) -> bool {
        self.revision == revision
    }

    /// Whether the recording would record nothing at the validated block `validated`.
    pub(crate) fn waits(&self, validated: Option<u32>) -> bool {
        self.awaits.is_some_and(|through| validated.is_none_or(|validated| validated < through))
            || self.complete.is_none()
    }

    pub(crate) fn record(&self, metadata: &mut redb::Table<'_, u8, u32>) -> Result<(), StoreError> {
        let validated = metadata.get(crate::store::VALIDATED)?.map(|row| row.value());
        if self.waits(validated) {
            return Ok(());
        }
        if let Some(complete) = self.complete {
            crate::store::write_metadata(metadata, crate::store::COMPLETE, Some(complete))?;
        }
        Ok(())
    }
}

/// Records native identities and logical counts in one flushed transaction, after one sync of the
/// directory that names the written files, each of which its writer synced.
pub(crate) fn record(
    store: &Store,
    mut written: Vec<Replacement>,
    revisions: Option<&Revisions>,
    catalogue: Option<u64>,
    also: impl FnOnce(
        &redb::WriteTransaction,
        &mut crate::store::Published,
        &mut super::Files<'_>,
        &mut super::Blocks<'_>,
        &mut redb::Table<'_, u8, u32>,
        &mut redb::Table<'_, (), u64>,
    ) -> Result<(), StoreError>,
) -> Result<bool, StoreError> {
    if !written.is_empty() {
        crate::close::synced(&store.core().directory, &store.core().writes);
    }
    let _files_guard = store.core().files.write();
    let writing = store.core().writing.lock();
    let transaction = store.core().db.begin_write()?;
    let mut catalogue_revision = transaction.open_table(crate::store::CATALOGUE_REVISION)?;
    if let Some(expected) = catalogue
        && catalogue_revision.get(())?.is_none_or(|actual| actual.value() != expected)
    {
        return Ok(false);
    }
    let mut metadata = transaction.open_table(crate::store::METADATA)?;
    let mut files = transaction.open_table(FILES)?;
    let mut block_rows = transaction.open_table(crate::block::BLOCKS)?;
    if let Some(revisions) = revisions
        && !revisions.matches(&block_rows)?
    {
        return Ok(false);
    }
    for file in &written {
        if !file.removed.matches(&files)? {
            return Ok(false);
        }
    }
    let mut next = store.core().facts();
    install(store, &mut written, &mut next, &mut files, &mut metadata, &mut catalogue_revision)?;
    also(
        &transaction,
        &mut next,
        &mut files,
        &mut block_rows,
        &mut metadata,
        &mut catalogue_revision,
    )?;
    drop((files, block_rows, metadata));
    drop(catalogue_revision);
    store.commit_flushed(transaction, next)?;
    for file in written {
        file.removed.retire_except(Some(&file.record.file));
    }
    parking_lot::MutexGuard::unlock_fair(writing);
    Ok(true)
}

/// Adds prepared files to the caller's transaction and publication, without committing either.
pub(crate) fn install(
    store: &Store,
    written: &mut [Replacement],
    next: &mut crate::store::Published,
    files: &mut super::Files<'_>,
    metadata: &mut redb::Table<'_, u8, u32>,
    catalogue_revision: &mut redb::Table<'_, (), u64>,
) -> Result<(), StoreError> {
    if !written.is_empty() {
        crate::store::files_changed(metadata, catalogue_revision)?;
        for file in written {
            file.install(store.core(), files, next)?;
        }
    }
    Ok(())
}

/// Writes an authenticated source through closing's native writer and publication ledger: the
/// rows `rows` returns.
pub(crate) fn write_rows<I: Iterator<Item = Result<file::raw::Row, StoreError>>>(
    store: &Store,
    directory: &std::path::Path,
    kind: Kind,
    blocks: RangeInclusive<u32>,
    rows: impl Fn() -> Result<I, StoreError>,
) -> Result<Replacement, StoreError> {
    let range = file::Range::Changes(blocks.clone());
    let declaration = file::packed::Binding {
        chain: store.chain().genesis_hash(),
        kind: file::packed::Kind::of(&kind),
        range: range.clone(),
    };
    let binding = declaration.bytes(store.chain().blocks_per_file());
    let removed = crate::close::removed(store.core(), &kind, blocks.clone())?;
    let written = persist_at(
        directory,
        &store.core().writes,
        Flush::Synced,
        |output| {
            let pending = directory.join("pending");
            let packed =
                file::packed::Packed::new(output, &pending, &binding, declaration.domain(), 0)?;
            let (packed, facts) = packed.append(
                file::packed::RegionKey::of(&kind, &range),
                file::domain(&kind, &range),
                file::packed::Arrays::Absent,
                file::raw::paged::Source::Rows(&mut |sink| {
                    for row in rows()? {
                        sink(row?)?;
                    }
                    Ok(())
                }),
            )?;
            let (claim, closed, _) = packed.finish()?;
            store.core().checked.lock().record_directory(
                &claim.file.hash(),
                closed.footer,
                std::sync::Arc::<[u8]>::from(binding.clone()),
            );
            let counts = if matches!(kind, Kind::Storage(_)) {
                facts.blocks
            } else {
                crate::close::snapshot::Counts::new()
            };
            Ok(Some((claim, counts)))
        },
        |_, facts| Ok(facts),
    )?;
    // reason: this writer returns Some after every successful native write.
    let (claim, facts) = written.expect("authenticated source produces a native file");
    Replacement::new(kind, range, &claim, &facts, removed)
}

/// A finalized block's hash, its header and its GRANDPA justification proof.
#[derive(Debug, Clone)]
pub(crate) struct Proved {
    /// The block's hash.
    pub hash: sp_core::H256,
    /// The block's header.
    pub header: shukuzo_core::block::Header,
    /// The SCALE-encoded justification.
    pub proof: Vec<u8>,
}

/// Records later proofs of finalized blocks in their owning files or still-open block rows, in
/// one commit that advances the appended count the proofs record, so captures holding an earlier
/// count omit them.
pub(crate) fn justifications(
    store: &Store,
    proofs: &[Proved],
    also: impl FnOnce(
        &redb::WriteTransaction,
        &super::Files<'_>,
        &mut super::Blocks<'_>,
        &mut redb::Table<'_, crate::block::Key, &'static [u8]>,
        &mut redb::Table<'_, u8, u32>,
    ) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let _closing_guard = store.closing().lock();
    let appended = advanced_appended(store)?;
    let written = prepare_justifications(store, &store.core().directory, proofs, appended)?;
    let kind = Kind::Chain(file::Chain::Block);
    let _ = record(store, written, None, None, |transaction, next, files, rows, metadata, _| {
        if !proofs.is_empty() {
            let _ = metadata.insert(crate::store::APPENDED, appended)?;
        }
        appended_to_head(next, proofs)?;
        let mut bodies = transaction.open_table(crate::block::BODIES)?;
        for Proved { hash, header, proof } in proofs {
            if !holds(files, &kind, &file::Range::Changes(header.number..=header.number))? {
                crate::block::insert(
                    rows,
                    &mut bodies,
                    hash,
                    header,
                    None,
                    [(sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.as_slice())],
                    u64::from(appended),
                )?;
            }
        }
        also(transaction, files, rows, &mut bodies, metadata)
    })?;
    Ok(())
}

/// Installs `proofs` on the finalized head whose block they are appended to, in the publication
/// of the commit appending them, so the live head holds what a reopened store restores.
pub(crate) fn appended_to_head(
    next: &mut crate::store::Published,
    proofs: &[Proved],
) -> Result<(), StoreError> {
    let mut authorities = (*next.authorities).clone();
    for Proved { hash, header: _, proof } in proofs {
        authorities.appended(hash, proof)?;
    }
    next.authorities = std::sync::Arc::new(authorities);
    Ok(())
}

/// The appended count of the next commit appending proofs, which a caller holding closing
/// advances to: every append holds closing, so the published count is the committed one.
pub(crate) fn advanced_appended(store: &Store) -> Result<u32, StoreError> {
    store.core().published.load().published.appended.checked_add(1).ok_or(StoreError::CountOverflow)
}

/// Serializes later proofs, recording `appended`, while the caller holds closing; the caller
/// publishes them atomically in the commit advancing the appended count to `appended`.
pub(crate) fn prepare_justifications(
    store: &Store,
    directory: &std::path::Path,
    proofs: &[Proved],
    appended: u32,
) -> Result<Vec<Replacement>, StoreError> {
    let mut sources = BTreeMap::new();
    let kind = Kind::Chain(file::Chain::Block);
    let read = store.core().db.begin_read()?;
    let files = read.open_table(FILES)?;
    for Proved { hash: _, header, proof: _ } in proofs {
        if let Some((key, row)) = files
            .range((kind.clone(), 0)..=(kind.clone(), header.number))?
            .next_back()
            .transpose()?
            && row.value().range.blocks().contains(&header.number)
        {
            let key = key.value();
            if let std::collections::btree_map::Entry::Vacant(entry) = sources.entry(key.1) {
                let _ = entry.insert(crate::pin::open_row(
                    store.core(),
                    &store.chain().genesis_hash(),
                    &kind,
                    key.1,
                    &row.value(),
                )?);
            }
        }
    }
    drop((files, read));
    let mut written = Vec::new();
    for (_, held) in sources {
        let pin = held;
        let blocks = pin.range();
        let pinned = pinned_rows(&pin, blocks.clone())?;
        let mut rows = Vec::new();
        for row in pinned {
            rows.push(with_proof(row, proofs, appended)?);
        }
        written.push(write_rows(store, directory, kind.clone(), blocks, || {
            Ok(rows.iter().cloned().map(Ok))
        })?);
    }
    Ok(written)
}

/// Every row `pin` holds within `blocks`, in block order.
fn pinned_rows(
    pin: &crate::pin::Pin<'_>,
    blocks: RangeInclusive<u32>,
) -> Result<Vec<file::raw::Row>, StoreError> {
    let allowance = pin.block_allowance()?;
    let mut input =
        pin.scan_blocks(allowance, blocks, None, crate::generation::Direction::Forward)?;
    let mut rows = Vec::new();
    while let Some(page) = input.read(allowance)? {
        rows.extend(page);
    }
    Ok(rows)
}

/// `row` with the proof of its block appended to its facts, unless its facts already hold one.
fn with_proof(
    row: file::raw::Row,
    proofs: &[Proved],
    appended: u32,
) -> Result<file::raw::Row, StoreError> {
    use parity_scale_codec::Encode as _;
    let Some(Proved { hash: _, header: _, proof }) =
        proofs.iter().find(|proved| proved.header.number == row.block)
    else {
        return Ok(row);
    };
    let (encoded, facts) = file::block_payload(row.payload())?;
    let mut facts: crate::block::Proofs = match facts {
        Some(facts) => shukuzo_core::scale::decode_all(facts)?,
        None => Vec::new(),
    };
    if facts.iter().any(|(_, (engine, _))| *engine == sp_consensus_grandpa::GRANDPA_ENGINE_ID) {
        return Ok(row);
    }
    facts.push((u64::from(appended), (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone())));
    let encoded_facts = facts.encode();
    let bytes = encoded.len() + encoded_facts.len() + 64;
    file::raw::block(row.block, encoded, Some(&encoded_facts), bytes)
}

/// Prepares a missing body in its native file, preserving other blocks in that file. The caller
/// holds closing during serialization and checks the captured sources before recording.
pub(crate) fn prepare_body(
    store: &Store,
    directory: &std::path::Path,
    number: u32,
    version: sp_storage::StateVersion,
    encoded: &[u8],
) -> Result<Replacement, StoreError> {
    let kind = Kind::Storage(file::Storage::Changes(Entry::Extrinsics));
    let read = store.core().db.begin_read()?;
    let files = read.open_table(FILES)?;
    let found = files
        .range((kind.clone(), 0)..=(kind.clone(), number))?
        .next_back()
        .transpose()?
        .filter(|(_, row)| row.value().range.blocks().contains(&number));
    let source = found
        .map(|(key, row)| {
            crate::pin::open_row(
                store.core(),
                &store.chain().genesis_hash(),
                &kind,
                key.value().1,
                &row.value(),
            )
        })
        .transpose()?;
    drop((files, read));
    let (blocks, mut rows) = match source {
        Some(source) => {
            let pin = source;
            let blocks = pin.range();
            let rows = pinned_rows(&pin, blocks.clone())?;
            (blocks, rows)
        }
        None => (number..=number, Vec::new()),
    };
    // reason: the row holds its four-byte key, its tag and the encoded body.
    let Some(allowance) = encoded.len().checked_add(5) else {
        return Err(StoreError::SizeOverflow);
    };
    rows.push(file::raw::body(number, version, &[encoded], allowance)?);
    rows.sort_unstable_by(|left, right| left.key().cmp(right.key()));
    write_rows(store, directory, kind, blocks, || Ok(rows.iter().cloned().map(Ok)))
}
