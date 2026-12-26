//! Building proofs from the local store.

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Write;

use parity_scale_codec::{Compact, Encode};
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_state_machine::Backend as _;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_storage::{ChildInfo, well_known_keys};

use crate::code::declared::{self, Runtime, reader};
use crate::file::{self, Kind, Record};
use crate::{Store, StoreError, availability, finality};

/// Export exact raw keys, including proved absence, from kept finalized state: their values and
/// the SDK's read proof of them over the block's state.
pub fn write_point<Output: Write>(
    store: &Store,
    block: u32,
    child: Option<ChildInfo>,
    keys: &BTreeSet<Vec<u8>>,
    query: Option<String>,
    output: &mut Output,
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Err(StoreError::InvalidRange);
    }
    // reason: the hold comes first, so the publication the finality path reads keeps the block
    // for as long as the proof reads it; a publication that no longer keeps the block refuses it.
    let hold = crate::store::Hold::Read(store.core().lease(block));
    let published = store.core().published.load_full();
    hold.check(&published.published, block)?;
    let admit = &mut allowance()?;
    let finality = path(store, &published, block..=block, admit)?;
    // reason: a block whose state is not validated yet, or no longer kept, refuses each
    // requested entry as unavailable before the state is opened.
    let entries = match &child {
        Some(child) => BTreeSet::from([
            Entry::Child(Box::<[u8]>::from(child.storage_key())),
            Entry::Main(Entry::of(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()),
        ]),
        None => keys.iter().map(|key| Entry::Main(Entry::of(key).into_owned())).collect(),
    };
    for entry in &entries {
        availability::held(store, &published.published, &(block..=block), entry)?;
    }
    let Some(row) = finality
        .iter()
        .find(|finality::Row { header, proof: _, encoded: _ }| header.number == block)
    else {
        return Err(StoreError::MissingHistory { block });
    };
    let state = store.state_with_hash(
        &published,
        &crate::block::Key { number: block, hash: row.header.hash().0 },
        &row.header.state_root,
        hold,
        |metrics| &metrics.historical,
        &mut shukuzo_core::memory::Charge::default(),
    )?;
    drop(published);
    let mut rows = Vec::new();
    for key in keys {
        let value = match &child {
            Some(child) => state.child_storage(child, key)?,
            None => state.storage(key)?,
        };
        rows.push((key.clone(), value));
    }
    let proved = match &child {
        Some(child) => {
            sp_state_machine::prove_child_read_on_trie_backend(state.as_trie_backend(), child, keys)
        }
        None => sp_state_machine::prove_read_on_trie_backend(state.as_trie_backend(), keys),
    };
    let Ok(proof) = proved else { return Err(StoreError::ReadState) };
    drop(state);
    envelope(store, query, finality, output)?;
    put(&(0_u8, block, child), output)?;
    put(&(rows, proof), output)
}

/// Export the finality and merkle values of exactly `blocks`, with the identities of the closed
/// files that hold the entries' changes over them.
///
/// The files decide whether the interval is available and nothing else: a block they hold
/// outside `blocks` is not committed to. Open IPC rows must first be closed before an interval
/// can name immutable files.
pub fn write_interval<Output: Write>(
    store: &Store,
    blocks: RangeInclusive<u32>,
    entries: &BTreeSet<Entry>,
    query: Option<String>,
    output: &mut Output,
) -> Result<(), StoreError> {
    if entries.is_empty() || blocks.is_empty() {
        return Err(StoreError::InvalidRange);
    }
    let serving = *blocks.start();
    let admit = &mut allowance()?;
    let published = capture(store, &blocks, entries)?;
    availability::closed_through(store, &published, &blocks)?;
    let metadata = published.metadata()?;
    let first = crate::import::index::first_point(metadata)?;
    let catalogue = published.public_catalogue();
    let mut gathered = Gathered {
        files: BTreeMap::new(),
        pending: entries.iter().map(|entry| (entry.clone(), blocks.clone())).collect(),
    };
    // Bound: each pass pops one pending entry and only enqueues work for newly inserted catalogue files.
    while let Some((entry, span)) = gathered.pending.pop_front() {
        let physical;
        let file_entry = if matches!(entry, Entry::Index(_)) {
            physical = crate::import::Occurrence::Keys.entry(&entry)?;
            &physical
        } else {
            &entry
        };
        availability::prerequisite(store, &published, &catalogue, &span, file_entry)?;
        let selected = chosen(&catalogue, &published.published, file_entry, &span);
        follow(store, &published, &entry, selected, first, admit.budget(), &mut gathered)?;
    }
    let Gathered { files, pending: _ } = gathered;
    availability::merkle(&published.published, &catalogue, blocks.clone())?;
    let finalized_path = path(store, &published, blocks.clone(), admit);
    if let Err(StoreError::MissingHeader { block }) = finalized_path {
        return Err(StoreError::MissingHistory { block });
    }
    let finality = finalized_path?;
    let serves_state = entries.iter().any(|entry| !matches!(entry, Entry::Extrinsics));
    envelope(store, query, finality, output)?;
    put(&(1_u8, &blocks, entries), output)?;
    commitments(
        &crate::state::kept::Publication::held(
            store.core(),
            std::sync::Arc::clone(&published),
            if serves_state { Some(crate::store::Hold::Captured(serving)) } else { None },
            serving,
        )?,
        blocks,
        admit,
        output,
    )?;
    put(&files.into_values().collect::<Vec<_>>(), output)
}

/// Captures the proof files, commitments and runtime declarations in one revision.
fn capture(
    store: &Store,
    blocks: &RangeInclusive<u32>,
    entries: &BTreeSet<Entry>,
) -> Result<std::sync::Arc<crate::store::Committed>, StoreError> {
    let _lease_guard = store.core().lease(*blocks.start());
    let _files_guard = store.core().files.read();
    let published = store.core().published.load_full();
    for entry in entries {
        availability::held(store, &published.published, blocks, entry)?;
    }
    Ok(published)
}

/// The files of `entry` that cover `span`, each with its kind.
fn chosen(
    catalogue: &crate::store::FileCatalogue<'_>,
    published: &crate::store::Published,
    entry: &Entry,
    span: &RangeInclusive<u32>,
) -> Vec<(file::Storage, Record)> {
    let body = matches!(entry, Entry::Extrinsics);
    // reason: bodies and an index are held over their own files and read no earlier one; an
    // index's snapshot holds it only at its own block.
    let own = !matches!(entry, Entry::Main(_) | Entry::Child(_));
    let mut selected = Vec::new();
    let mut start = *span.start();
    let snapshot = file::Storage::Snapshot(entry.clone());
    if own {
        let kind = Kind::Storage(snapshot.clone());
        let through = if body { *span.end() } else { start };
        for (key, row) in catalogue.candidates().range(&kind, start..=through) {
            if catalogue.permits(key, row) {
                selected.push((snapshot.clone(), row.record().clone()));
            }
        }
    } else {
        let latest = catalogue.latest(entry, start);
        let anchor = crate::state::kept::holding::bounded(published, latest, start);
        if let Some(crate::import::history::point::Catalogued { key: (_, origin), held: record }) =
            anchor.snapshot()
        {
            start = *origin;
            selected.push((snapshot, record.record().clone()));
        }
    }
    let delta = file::Storage::Changes(entry.clone());
    let kind = Kind::Storage(delta.clone());
    for (key, row) in catalogue.candidates().overlapping(&kind, &(start..=*span.end())) {
        let end = *row.record().range.blocks().end();
        let covers = end > start || own && end == start;
        if covers && catalogue.permits(key, row) {
            selected.push((delta.clone(), row.record().clone()));
        }
    }
    if body {
        let ranges: Vec<_> = selected
            .iter()
            .filter(|(file_kind, _)| matches!(file_kind, file::Storage::Changes(_)))
            .map(|(_, Record { range, file: _, crc: _, writes: _ })| range.blocks())
            .collect();
        selected.retain(|(file_kind, Record { range, file: _, crc: _, writes: _ })| {
            !matches!(file_kind, file::Storage::Snapshot(_))
                || !ranges.iter().any(|covered| covered.contains(range.blocks().start()))
        });
    }
    selected
}

/// What an interval proof gathers while it follows its entries' dependencies.
struct Gathered {
    /// The files the proof names, by hash.
    files: BTreeMap<H256, file::File>,
    /// The entries still to follow, each with the blocks it is needed over.
    pending: VecDeque<(Entry, RangeInclusive<u32>)>,
}

/// Adds the files of `entry` to the gathered files and queues the entries they depend on.
fn follow(
    store: &Store,
    current: &std::sync::Arc<crate::store::Committed>,
    entry: &Entry,
    selected: Vec<(file::Storage, Record)>,
    first: u32,
    budget: Option<&std::sync::Arc<shukuzo_core::memory::Budget>>,
    gathered: &mut Gathered,
) -> Result<(), StoreError> {
    let Gathered { files, pending } = gathered;
    let mut snapshot = None;
    for (file_kind, Record { file, range, crc: _, writes: _ }) in selected {
        if let file::Range::Snapshot(at) = range {
            snapshot = Some(at);
        }
        if files.insert(file.hash(), file).is_some() {
            continue;
        }
        let range = range.blocks();
        let mut point = file_point(entry, first, &file_kind, &range);
        if matches!(file_kind, file::Storage::Changes(Entry::Main(_) | Entry::Child(_))) {
            // The selected snapshot starts the reconstruction even inside a changes file.
            if let Some(at) = snapshot.filter(|at| *at >= point) {
                point = at;
            } else {
                pending.push_back((entry.clone(), point..=point));
            }
        }
        if matches!(entry, Entry::Child(_)) {
            pending.push_back((
                Entry::Main(
                    Entry::of(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned(),
                ),
                point..=*range.end(),
            ));
        }
        if matches!(entry, Entry::Index(_) | Entry::Extrinsics) {
            pending.push_back((
                Entry::Main(Entry::of(well_known_keys::CODE).into_owned()),
                crate::code::parents(&range),
            ));
        }
        if let Entry::Index(path) = entry {
            index_sources(store, current, path, point, &range, budget, pending)?;
        }
    }
    Ok(())
}

// reason: imported Changes files start after genesis and require their preceding state; an
// index's storage rows derive after its snapshot at the first history point.
fn file_point(entry: &Entry, first: u32, kind: &file::Storage, range: &RangeInclusive<u32>) -> u32 {
    let body = matches!(entry, Entry::Extrinsics);
    let point = *range.start() - u32::from(matches!(kind, file::Storage::Changes(_)) && !body);
    if matches!(entry, Entry::Index(_)) {
        crate::import::index::derived_after(kind, point, first)
    } else {
        point
    }
}

fn index_sources(
    store: &Store,
    current: &std::sync::Arc<crate::store::Committed>,
    path: &scale_info::Path<scale_info::form::PortableForm>,
    point: u32,
    range: &RangeInclusive<u32>,
    budget: Option<&std::sync::Arc<shukuzo_core::memory::Budget>>,
    pending: &mut VecDeque<(Entry, RangeInclusive<u32>)>,
) -> Result<(), StoreError> {
    let span = point..=*range.end();
    let mut charge = crate::import::charge(budget, 0)?;
    reader::require(store.chain(), current, &span, &mut charge)?;
    let table = current.read.open_table(declared::DECLARATIONS)?;
    let prepared = current.read.open_table(crate::runtime::PREPARED)?;
    reader::visit(&current.read, &span, *span.end(), |interval, runtime| {
        let Runtime::Read(code) = runtime else { return Err(StoreError::RecordMismatch) };
        let blocks = (*interval.start()).max(*span.start())..=(*interval.end()).min(*span.end());
        let state = crate::code::state(*blocks.start());
        let mut declared_point =
            reader::Point::recorded(&table, &prepared, state, &code, charge.split(0))?;
        let mut scratch = charge.split(0);
        let _ = declared_point.event_storage(&mut scratch)?;
        if let Some(resolved) = declared_point.index(path, &mut scratch)? {
            for (source, _) in
                resolved.domain().sources.iter().filter(|(_, positions)| !positions.is_empty())
            {
                pending.push_back((
                    Entry::Main(shukuzo_core::merkle::Key::Prefix(source.prefix)),
                    blocks.clone(),
                ));
            }
        }
        pending.push_back((
            Entry::Main(Entry::of(well_known_keys::CODE).into_owned()),
            crate::code::parents(&blocks),
        ));
        Ok(true)
    })
}

/// A charge on a fresh budget of what a verifier holds: what a proof reads and keeps while it is
/// built is charged to it, so a proof no verifier holds is refused at that size.
fn allowance() -> Result<shukuzo_core::memory::Charge, StoreError> {
    Ok(std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(crate::proof::VERIFY_BYTES)?)
        .charge(0)?)
}

/// Writes a proof's version, chain and `query`, then its `finality` path.
fn envelope<Output: Write>(
    store: &Store,
    query: Option<String>,
    finality: Vec<finality::Row>,
    output: &mut Output,
) -> Result<(), StoreError> {
    let chain = store.chain();
    put(&(crate::proof::VERSION, chain.genesis_hash()), output)?;
    put(&(chain.hash(), chain.extension().hash(), query), output)?;
    put(
        &Compact(u32::try_from(finality.len()).map_err(|_error| StoreError::CountOverflow)?),
        output,
    )?;
    for finality::Row { header, proof, encoded: _ } in finality {
        put(&(header, proof), output)?;
    }
    Ok(())
}

/// Writes `part` of a proof to `output`.
fn put<Part: Encode, Output: Write>(part: &Part, output: &mut Output) -> Result<(), StoreError> {
    part.using_encoded(|bytes| output.write_all(bytes)).map_err(StoreError::Write)
}

/// A proof's finality path over `blocks`: the configured hard forks up to the latest at or
/// below the first block, the justified headers a fold jumps on from there ([`jumps`]), then
/// every header to the first justified or configured block at or above the last. Its rows stay
/// charged to `admit` and its reads to `admit`'s budget, so a path longer than a verifier holds
/// is refused before the proof is built.
fn path(
    store: &Store,
    committed: &crate::store::Committed,
    blocks: RangeInclusive<u32>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<finality::Row>, StoreError> {
    let target = *blocks.end();
    let Some(head) =
        committed.published.finalized().map(|head| head.number()).filter(|head| target <= *head)
    else {
        return Err(StoreError::MissingHistory { block: target });
    };
    let forks = store.chain().extension().hard_forks();
    // reason: the verifier's fold adopts a configured hard fork's block by its hash across a gap,
    // so the path runs from the latest one at or below the first block the proof names, and
    // below the first from it; `Request::try_from_input` refused an empty hard-fork list.
    let from = forks
        .get(forks.partition_point(|fork| fork.block.1 <= *blocks.start()).max(1) - 1)
        .expect("Chain::new refused an empty hard-fork list")
        .block
        .1;
    let span = Span { from, target, head };
    let blocks_table = committed.read.open_table(crate::block::BLOCKS)?;
    let walk = &mut finality::HeaderWalk::new(
        &store.chain().genesis_hash(),
        &committed.published.catalogue,
        &blocks_table,
        Some(head),
        Some(u64::from(committed.published.appended)),
        admit.budget(),
    );
    let jumped = jumps(&committed.read, walk, span, *blocks.start(), admit)?;
    headers(store, walk, span, jumped, admit)
}

/// The blocks a finality path spans.
#[derive(Clone, Copy)]
struct Span {
    /// The latest configured hard fork at or below the first block the proof names.
    from: u32,
    /// The last block the proof names.
    target: u32,
    /// The finalized head.
    head: u32,
}

/// The justified headers between the hard fork at `span.from` and `start`, the first block a
/// proof names, that a verifier's fold takes one by one across the gap below each: the last
/// block of every authority set ending there, whose header enacts the next set and whose
/// justification its own set signed, then the latest justified block below `start`. A fold
/// reads a signal only on a path that holds its header, so a set whose change an earlier header
/// signals is crossed by every header from the latest justified one below that signal, and no
/// jump crosses a recorded signal.
fn jumps(
    read: &redb::ReadTransaction,
    walk: &mut finality::HeaderWalk<'_>,
    span: Span,
    start: u32,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<finality::Row>, StoreError> {
    let signals = read.open_table(finality::SIGNALS)?;
    let mut ends = BTreeSet::new();
    for row in read.open_table(finality::AUTHORITY_SET_CHANGES)?.range::<u64>(..)? {
        let end = row?.1.value();
        if span.from < end && end < start {
            let _ = ends.insert(end);
        }
    }
    let mut rows = Vec::new();
    let mut at = span.from;
    for end in ends {
        let Some(&first) = signalled(&signals, at + 1..=end)?.first() else { return Ok(rows) };
        if first < end {
            let mut last = at;
            if let Some(row) = latest_justified(walk, &signals, admit, at, first)? {
                last = row.header.number;
                rows.push(row);
            }
            for number in last + 1..end {
                let row = walk.row(number, admit, None)?;
                rows.push(row.ok_or(StoreError::MissingHeader { block: number })?);
            }
        }
        let row = walk.row(end, admit, None)?;
        let Some(row) = row.filter(|row| row.proof.is_some()) else { return Ok(rows) };
        rows.push(row);
        at = end;
    }
    rows.extend(latest_justified(walk, &signals, admit, at, start)?);
    Ok(rows)
}

/// The latest justified header after block `after` and below block `below`, where no recorded
/// signal lies after `after` up to it.
fn latest_justified(
    walk: &mut finality::HeaderWalk<'_>,
    signals: &redb::ReadOnlyTable<(u32, [u8; size_of::<H256>()]), &'static [u8]>,
    admit: &mut shukuzo_core::memory::Charge,
    after: u32,
    below: u32,
) -> Result<Option<finality::Row>, StoreError> {
    for number in (after + 1..below).rev() {
        let mut read = admit.split(0);
        let Some(row) = walk.row(number, &mut read, None)? else { return Ok(None) };
        if row.proof.is_some() {
            admit.absorb(read);
            let unsignalled = signalled(signals, after + 1..=number)?.is_empty();
            return Ok(if unsignalled { Some(row) } else { None });
        }
    }
    Ok(None)
}

/// The blocks of `blocks` whose headers the store recorded a GRANDPA signal of, ascending.
fn signalled(
    signals: &redb::ReadOnlyTable<(u32, [u8; size_of::<H256>()]), &'static [u8]>,
    blocks: RangeInclusive<u32>,
) -> Result<Vec<u32>, StoreError> {
    let first = (*blocks.start(), [0; size_of::<H256>()]);
    let last = (*blocks.end(), [u8::MAX; size_of::<H256>()]);
    let mut numbers = Vec::new();
    for row in signals.range(first..=last)? {
        numbers.push(row?.0.value().0);
    }
    Ok(numbers)
}

/// The path's rows: the configured hard forks through `span.from`, then `jumped`, then every
/// header after the last of them to the first justified or configured block at or above the
/// target.
fn headers(
    store: &Store,
    walk: &mut finality::HeaderWalk<'_>,
    span: Span,
    jumped: Vec<finality::Row>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<finality::Row>, StoreError> {
    let Span { from, target, head } = span;
    let first = store.chain().first_hard_fork().1;
    let forks = store.chain().extension().hard_forks();
    // reason: each header has one source, as `import::Blocks::headers` reads them: genesis is
    // the chain's derived header, a block from the first open row on is its open row, and every
    // other block is its block file's row.
    let mut rows = Vec::new();
    if first == 0 {
        let header = store.chain().genesis();
        let row = finality::Row { header: header.clone(), proof: None, encoded: header.encode() };
        if push_row(&mut rows, forks, target, row) {
            return Ok(rows);
        }
    }
    let after = match jumped.last() {
        Some(row) => row.header.number,
        None => from,
    };
    let adopted =
        forks.iter().map(|fork| fork.block.1).filter(|number| *number > 0 && *number <= from);
    for number in adopted {
        let row =
            walk.row(number, admit, None)?.ok_or(StoreError::MissingHeader { block: number })?;
        if push_row(&mut rows, forks, target, row) {
            return Ok(rows);
        }
    }
    rows.extend(jumped);
    for number in after + 1..=head {
        let row =
            walk.row(number, admit, None)?.ok_or(StoreError::MissingHeader { block: number })?;
        if push_row(&mut rows, forks, target, row) {
            return Ok(rows);
        }
    }
    Err(StoreError::UnknownJustification { block: target })
}

fn push_row(
    rows: &mut Vec<finality::Row>,
    forks: &[crate::chain::AuthoritySetHardFork],
    target: u32,
    row: finality::Row,
) -> bool {
    let complete = justified(forks, target, &row);
    rows.push(row);
    complete
}

fn justified(
    forks: &[crate::chain::AuthoritySetHardFork],
    target: u32,
    row: &finality::Row,
) -> bool {
    row.header.number >= target
        && (row.proof.is_some() || forks.iter().any(|fork| fork.block.1 == row.header.number))
}

/// Writes the merkle values of the finalized `blocks`, read through `publication`, which the
/// caller's lease at or below their first block keeps serving them: the first block's in full,
/// and each later block's changes from the block before. Each block's values are released once
/// the next block's changes are taken from them, and those once written.
pub(crate) fn commitments<Output: Write>(
    publication: &crate::state::kept::Publication,
    blocks: RangeInclusive<u32>,
    admit: &shukuzo_core::memory::Charge,
    output: &mut Output,
) -> Result<(), StoreError> {
    if publication
        .at(*blocks.end())?
        .published
        .finalized()
        .is_none_or(|head| *blocks.end() > head.number())
    {
        return Err(StoreError::MissingHistory { block: *blocks.start() });
    }
    let (first, last) = (*blocks.start(), *blocks.end());
    put(&first, output)?;
    crate::state::kept::values(publication, blocks, admit.budget(), |previous, next| match previous
    {
        Some(previous) => put(&previous.changes(next)?.encode(), output),
        None => put(&(next.encode(), Compact(last - first)), output),
    })
}

/// The proof [`write_point`] writes.
#[cfg(any(test, feature = "testing"))]
pub fn point(
    store: &Store,
    block: u32,
    child: Option<ChildInfo>,
    keys: &BTreeSet<Vec<u8>>,
    query: Option<String>,
) -> Result<crate::proof::Proof, StoreError> {
    let mut written = Vec::new();
    write_point(store, block, child, keys, query, &mut written)?;
    Ok(shukuzo_core::scale::decode_all(&written)?)
}

/// The proof [`write_interval`] writes.
#[cfg(any(test, feature = "testing"))]
pub fn interval(
    store: &Store,
    blocks: RangeInclusive<u32>,
    entries: &BTreeSet<Entry>,
    query: Option<String>,
) -> Result<crate::proof::Proof, StoreError> {
    let mut written = Vec::new();
    write_interval(store, blocks, entries, query, &mut written)?;
    Ok(shukuzo_core::scale::decode_all(&written)?)
}

#[cfg(test)]
mod tests;
