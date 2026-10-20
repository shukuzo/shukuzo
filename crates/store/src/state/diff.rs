#[expect(
    clippy::disallowed_types,
    reason = "a cursor moved out and back whole, read by one thread"
)]
use core::cell::Cell;
use core::cmp::Reverse;
use core::fmt;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::collections::BinaryHeap;
use std::sync::Arc;

use shukuzo_core::merkle::Entry;
use sp_storage::ChildInfo;

use crate::generation::Rows;
use crate::state::FlatStorage;
use crate::store::Hold;
use crate::{BlockTrie, StoreError, availability};

fn checked() {
    cfg_select! {
        test => if let Some(hook) = tests::CHECKED.take() {
            hook();
        },
        _ => {}
    }
}

fn loaded() {
    cfg_select! {
        test => if let Some(hook) = tests::LOADED.take() {
            hook();
        },
        _ => {}
    }
}

fn opened_entry() {
    cfg_select! {
        test => tests::opened_entry(),
        _ => {}
    }
}

fn opened_file() {
    cfg_select! {
        test => tests::opened_file(),
        _ => {}
    }
}

fn moved_workspace() {
    cfg_select! {
        test => tests::moved_workspace(),
        _ => {}
    }
}

fn measuring() {
    cfg_select! {
        test => tests::BEFORE.set(crate::file::raw::paged::rows::KeyRows::key_counts()),
        _ => {}
    }
}

fn measured() {
    cfg_select! {
        test => tests::measured(),
        _ => {}
    }
}

fn walked_catalogue() {
    cfg_select! {
        test => tests::CATALOGUE_WALKS.set(tests::CATALOGUE_WALKS.get() + 1),
        _ => {}
    }
}

/// Ordered candidate keys from both states' complete transitions after one common ancestor.
///
/// The coverage check and every batch use the same immutable file and lineage owners.
#[expect(
    clippy::disallowed_types,
    reason = "reads take `&self` and share the keys across callers on one thread; the revision is \
              a Copy pair and the cursor moves out and back whole, so no borrow is ever held"
)]
pub struct TransitionKeys<'state> {
    state: &'state BlockTrie<FlatStorage>,
    previous: &'state BlockTrie<FlatStorage>,
    first: u64,
    end: u32,
    published: &'state crate::store::Committed,
    _hold: Hold,
    cursor: Cell<Option<DiffCursor>>,
}

impl fmt::Debug for TransitionKeys<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransitionKeys")
            .field("first", &self.first)
            .field("end", &self.end)
            .finish_non_exhaustive()
    }
}

impl<'state> TransitionKeys<'state> {
    #[expect(
        clippy::disallowed_types,
        reason = "builds the cells the struct declares for its shared reads"
    )]
    pub(crate) fn new(
        state: &'state BlockTrie<FlatStorage>,
        previous: &'state BlockTrie<FlatStorage>,
        ancestor: u32,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<Self>>, StoreError> {
        let (flat, earlier) = (state.flat(), previous.flat());
        if !Arc::ptr_eq(flat.core(), earlier.core()) {
            return Err(StoreError::InvalidSource);
        }
        let numbers = (flat.position()?.number, earlier.position()?.number);
        if ancestor > numbers.0.min(numbers.1) {
            return Err(StoreError::InvalidRange);
        }
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        let (Some(at), Some(before)) = (flat.at, earlier.at) else {
            return Ok(ControlFlow::Continue(None));
        };
        let first = u64::from(ancestor) + 1;
        let end = [flat.resolved().0, earlier.resolved().0]
            .into_iter()
            .flatten()
            .fold(at.number.max(before.number), u32::max);
        let hold = flat.publication.hold(ancestor).captured();
        let lowest = numbers.0.min(numbers.1).min(ancestor.saturating_add(1));
        let published = newest(flat, earlier);
        hold.check(&published.published, lowest)?;
        if first <= u64::from(end) {
            let blocks = u32::try_from(first).expect("the first block is at most the end")..=end;
            let transitions = availability::transitions(published, &blocks, cancelled)?;
            match transitions {
                ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(None)),
                ControlFlow::Continue(true) => {}
            }
        }
        checked();
        Ok(ControlFlow::Continue(Some(TransitionKeys {
            state,
            previous,
            first,
            end,
            published,
            _hold: hold,
            cursor: Cell::new(None),
        })))
    }
}

fn newest<'state>(
    first: &'state FlatStorage,
    second: &'state FlatStorage,
) -> &'state crate::store::Committed {
    let first = first.publication.committed();
    let second = second.publication.committed();
    if first.commit >= second.commit { first } else { second }
}

impl TransitionKeys<'_> {
    /// The next changed raw key in one trie and prefix, strictly after `after` when supplied.
    /// Cancellation is distinct from an exhausted candidate stream.
    pub fn next(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        after: Option<&[u8]>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<Vec<u8>>>, StoreError> {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        let after = after.filter(|after| *after >= prefix);
        loaded();
        let flat = self.state.flat();
        let mut cursor =
            match self.cursor.take().filter(|cursor| cursor.matches(child, prefix, after)) {
                Some(cursor) => cursor,
                None => {
                    let payloads = [flat.resolved().1, self.previous.flat().resolved().1];
                    let opened = DiffCursor::new(
                        self.published,
                        &flat.chain,
                        self.first,
                        self.end,
                        &Scan { child, prefix, after },
                        &payloads,
                        cancelled,
                    )?;
                    let ControlFlow::Continue(cursor) = opened else {
                        return Ok(ControlFlow::Break(()));
                    };
                    cursor
                }
            };
        let next = cursor.next(cancelled)?;
        if next.is_continue() {
            self.cursor.set(Some(cursor));
        }
        Ok(next)
    }
}

/// The keys a scan walks: one trie's keys under `prefix`, strictly after `after` when supplied.
#[derive(Clone, Copy)]
struct Scan<'scan> {
    /// The child trie, or none for the main trie.
    child: Option<&'scan ChildInfo>,
    /// The prefix every key starts with.
    prefix: &'scan [u8],
    /// The key the scan resumes after.
    after: Option<&'scan [u8]>,
}

struct DiffCursor {
    child: Option<ChildInfo>,
    prefix: Vec<u8>,
    after: Option<Vec<u8>>,
    rows: BinaryHeap<Rows>,
    files: Vec<Option<crate::file::raw::paged::rows::KeyRows<'static>>>,
    decoder: Option<zstd::zstd_safe::DCtx<'static>>,
    active_file: Option<usize>,
    keys: BinaryHeap<Reverse<(Vec<u8>, usize)>>,
}

impl DiffCursor {
    fn new(
        published: &crate::store::Committed,
        chain: &crate::chain::Chain,
        first: u64,
        end: u32,
        scan: &Scan<'_>,
        payloads: &[Vec<Arc<crate::changes::Changes>>; 2],
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Self>, StoreError> {
        let facts = &published.published;
        let blocks_per_file = chain.blocks_per_file();
        let Scan { child, prefix, after } = *scan;
        let mut cursor = Self {
            child: child.cloned(),
            prefix: Vec::from(prefix),
            after: after.map(Vec::from),
            rows: BinaryHeap::new(),
            files: Vec::new(),
            decoder: None,
            active_file: None,
            keys: BinaryHeap::new(),
        };
        if first <= u64::from(end) {
            let blocks = u32::try_from(first).expect("the first block is at most the end")..=end;
            let entries = match child {
                Some(child) => vec![Entry::Child(Box::from(child.storage_key()))],
                None => {
                    match catalogue_entries(facts, prefix, &blocks, blocks_per_file, cancelled) {
                        ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                        ControlFlow::Continue(found) => found,
                    }
                }
            };
            if cursor.open_files(facts, entries, &blocks, chain, cancelled)?.is_break() {
                return Ok(ControlFlow::Break(()));
            }
            for (_, range, lineage) in &published.sources {
                if range.start() > blocks.end() || range.end() < blocks.start() {
                    continue;
                }
                let selected =
                    lineage.changes().iter().filter(|changes| blocks.contains(&changes.number()));
                if cursor.overlay(selected, child, prefix, after, cancelled).is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            }
        }
        let changes =
            payloads.iter().flatten().filter(|changes| u64::from(changes.number()) >= first);
        if cursor.overlay(changes, child, prefix, after, cancelled).is_break() {
            return Ok(ControlFlow::Break(()));
        }
        if cursor.keys.is_empty() {
            cursor.decoder = None;
        }
        Ok(ControlFlow::Continue(cursor))
    }

    fn overlay<'changes>(
        &mut self,
        overlays: impl Iterator<Item = &'changes Arc<crate::changes::Changes>>,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        after: Option<&[u8]>,
        cancelled: &dyn Fn() -> bool,
    ) -> ControlFlow<()> {
        for changes in overlays {
            if cancelled() {
                return ControlFlow::Break(());
            }
            if let Some(row) =
                Rows::new(Arc::clone(changes), child.map(ChildInfo::storage_key), prefix, after)
            {
                self.rows.push(row);
            }
        }
        ControlFlow::Continue(())
    }

    fn matches(&self, child: Option<&ChildInfo>, prefix: &[u8], after: Option<&[u8]>) -> bool {
        self.child.as_ref().map(ChildInfo::storage_key) == child.map(ChildInfo::storage_key)
            && self.prefix.as_slice() == prefix
            && self.after.as_deref() == after
    }

    fn advance(&mut self, row: Rows) {
        if let Some(row) = row.advance() {
            self.rows.push(row);
        }
    }

    fn open_files(
        &mut self,
        published: &crate::store::Published,
        entries: Vec<Entry>,
        blocks: &RangeInclusive<u32>,
        chain: &crate::chain::Chain,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<()>, StoreError> {
        let blocks_per_file = chain.blocks_per_file();
        let chain = chain.genesis_hash();
        for entry in entries {
            if cancelled() {
                return Ok(ControlFlow::Break(()));
            }
            opened_entry();
            for (kind, kept) in
                recorded_files(&published.catalogue, &entry, blocks, blocks_per_file)
            {
                if cancelled() {
                    return Ok(ControlFlow::Break(()));
                }
                opened_file();
                self.park_file();
                let pin = kept.held(&chain, kind).owned();
                let workspace = pin.read_bytes()?;
                let mut rows = crate::file::raw::paged::rows::KeyRows::new(
                    pin.into_raw(workspace)?,
                    blocks.clone(),
                    if self.prefix.is_empty() { None } else { Some(self.prefix.clone()) },
                );
                if let Some(after) = &self.after {
                    rows.seek_key(Bound::Excluded(after.clone()));
                }
                let file = self.files.len();
                self.files.push(Some(rows));
                if self.advance_file(file, cancelled)?.is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn slot(
        &mut self,
        file: usize,
    ) -> &mut Option<crate::file::raw::paged::rows::KeyRows<'static>> {
        self.files.get_mut(file).expect("a selected file has a slot")
    }

    fn park_file(&mut self) {
        if let Some(file) = self.active_file.take() {
            // reason: a file stays open until its last advance parks it before dropping it.
            let rows = self.slot(file).as_mut().expect("an active file is open");
            self.decoder = rows.take_decoder();
            moved_workspace();
        }
    }

    fn advance_file(
        &mut self,
        file: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<()>, StoreError> {
        if self.active_file != Some(file) {
            self.park_file();
            // reason: a newly opened file or one whose key was popped stays open until EOF.
            let decoder = self.decoder.take();
            let rows = self.slot(file).as_mut().expect("a selected file is open");
            rows.restore_decoder(decoder);
            self.active_file = Some(file);
            moved_workspace();
        }
        // reason: only a newly opened file or one whose key was popped reaches this call.
        let rows = self.slot(file).as_mut().expect("a selected file is open");
        measuring();
        let next = rows.changed_key(cancelled);
        measured();
        let next = next?;
        match next {
            ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
            ControlFlow::Continue(Some(key)) => self.keys.push(Reverse((key, file))),
            ControlFlow::Continue(None) => {
                self.park_file();
                *self.slot(file) = None;
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn next(
        &mut self,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<Vec<u8>>>, StoreError> {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        let file_first = match (self.keys.peek(), self.rows.peek()) {
            (Some(Reverse((key, _))), Some(row)) => key.as_slice() <= row.key(),
            (Some(_), None) => true,
            (None, _) => false,
        };
        let candidate = if file_first {
            // reason: the file heap's least key was inspected above.
            let Reverse((key, file)) = self.keys.pop().expect("a file key exists");
            if self.advance_file(file, cancelled)?.is_break() {
                return Ok(ControlFlow::Break(()));
            }
            key
        } else if let Some(row) = self.rows.pop() {
            let key = Vec::from(row.key());
            self.advance(row);
            key
        } else {
            return Ok(ControlFlow::Continue(None));
        };
        while self.keys.peek().is_some_and(|Reverse((key, _))| *key == candidate) {
            if cancelled() {
                return Ok(ControlFlow::Break(()));
            }
            // reason: the least file key was just matched against the candidate.
            let Reverse((_, file)) = self.keys.pop().expect("a matching file key exists");
            if self.advance_file(file, cancelled)?.is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
        while self.rows.peek().is_some_and(|row| row.key() == candidate.as_slice()) {
            if cancelled() {
                return Ok(ControlFlow::Break(()));
            }
            // reason: the heap's least row has the key inspected above.
            let row = self.rows.pop().expect("a matching row exists");
            self.advance(row);
        }
        if file_first && self.keys.is_empty() {
            self.decoder = None;
        }
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        self.after.get_or_insert_with(Vec::new).clone_from(&candidate);
        Ok(ControlFlow::Continue(Some(candidate)))
    }
}

/// The entries of the catalogue whose changes files may hold a key under `prefix` in `blocks`.
fn catalogue_entries(
    published: &crate::store::Published,
    prefix: &[u8],
    blocks: &RangeInclusive<u32>,
    blocks_per_file: u32,
    cancelled: &dyn Fn() -> bool,
) -> ControlFlow<(), Vec<Entry>> {
    walked_catalogue();
    let mut entries = Vec::new();
    let mut kind = published.catalogue.first().map(|((kind, _), _)| kind.clone());
    while let Some(held) = kind.take() {
        if cancelled() {
            return ControlFlow::Break(());
        }
        if let crate::file::Kind::Storage(crate::file::Storage::Changes(
            entry @ Entry::Main(region),
        )) = &held
            && (region.bytes().starts_with(prefix)
                || match region {
                    shukuzo_core::merkle::Key::Short(_) => false,
                    shukuzo_core::merkle::Key::Prefix(_)
                    | shukuzo_core::merkle::Key::ChildRoots => prefix.starts_with(region.bytes()),
                })
            && overlapping(&published.catalogue, entry, blocks, blocks_per_file)
        {
            entries.push(entry.clone());
        }
        kind = published
            .catalogue
            .range((Bound::Excluded((held, u32::MAX)), Bound::Unbounded))
            .next()
            .map(|((next, _), _)| next.clone());
    }
    ControlFlow::Continue(entries)
}

/// Whether a recorded changes file of `entry` holds a block of `blocks`. A changes range lies
/// inside one file range, so such a file starts in the file range of `blocks`' start or later;
/// accepted overlapping files there end in any order.
fn overlapping(
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    blocks_per_file: u32,
) -> bool {
    recorded_files(catalogue, entry, blocks, blocks_per_file).next().is_some()
}

/// The recorded changes files of `entry` holding a block of `blocks`, by [`overlapping`]'s bound.
fn recorded_files<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    blocks: &'catalogue RangeInclusive<u32>,
    blocks_per_file: u32,
) -> impl Iterator<Item = (&'catalogue crate::file::Kind, &'catalogue crate::pin::Kept)> {
    let changes = crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone()));
    catalogue
        .range(
            (changes.clone(), *blocks.start() / blocks_per_file * blocks_per_file)
                ..=(changes, *blocks.end()),
        )
        .filter(|((kind, _), kept)| {
            crate::file::domain(kind, &kept.record().range).last >= *blocks.start()
        })
        .map(|((kind, _), kept)| (kind, kept))
}

#[cfg(test)]
pub(crate) mod tests {
    use shukuzo_core::merkle;
    mod counts;
    mod generated;

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(crate) struct Work {
        entries: usize,
        files: usize,
        runs: usize,
        versions: usize,
        file_steps: usize,
        workspace_moves: usize,
    }

    thread_local! {
        #[expect(
            clippy::disallowed_types,
            reason = "test counters and hooks are per thread, and each is only set and taken whole"
        )]
        pub(crate) static WORK: Cell<Work> = const { Cell::new(Work { entries: 0, files: 0, runs: 0, versions: 0, file_steps: 0, workspace_moves: 0 }) };
        #[expect(
            clippy::disallowed_types,
            reason = "test counters and hooks are per thread, and each is only set and taken whole"
        )]
        pub(crate) static BEFORE: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
        #[expect(
            clippy::disallowed_types,
            reason = "test counters and hooks are per thread, and each is only set and taken whole"
        )]
        pub(crate) static CATALOGUE_WALKS: Cell<usize> = const { Cell::new(0) };
        /// Runs once transition keys have checked their transitions, before they are returned.
        #[expect(
            clippy::disallowed_types,
            reason = "test counters and hooks are per thread, and each is only set and taken whole"
        )]
        pub(crate) static CHECKED: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
        /// Runs once a read of transition keys has loaded its publication, before it reads it.
        #[expect(
            clippy::disallowed_types,
            reason = "test counters and hooks are per thread, and each is only set and taken whole"
        )]
        pub(crate) static LOADED: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    }

    fn count(add: impl FnOnce(&mut Work)) {
        let mut work = WORK.get();
        add(&mut work);
        WORK.set(work);
    }

    pub(crate) fn opened_entry() {
        count(|work| work.entries += 1);
    }

    pub(crate) fn opened_file() {
        count(|work| work.files += 1);
    }

    pub(crate) fn moved_workspace() {
        count(|work| work.workspace_moves += 1);
    }

    pub(crate) fn measured() {
        let before = BEFORE.get();
        count(|work| {
            let after = crate::file::raw::paged::rows::KeyRows::key_counts();
            work.runs += after.0 - before.0;
            work.versions += after.1 - before.1;
            work.file_steps += 1;
        });
    }

    use super::*;
    use crate::store::tests::open;

    fn candidate(
        store: &crate::Store,
        child: Option<&ChildInfo>,
        blocks: &RangeInclusive<u32>,
        prefix: &[u8],
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<Vec<u8>>>, StoreError> {
        let published = store.core().published.load_full();
        match DiffCursor::new(
            &published,
            store.chain(),
            u64::from(*blocks.start()),
            *blocks.end(),
            &Scan { child, prefix, after: None },
            &[Vec::new(), Vec::new()],
            cancelled,
        )? {
            ControlFlow::Break(()) => Ok(ControlFlow::Break(())),
            ControlFlow::Continue(mut cursor) => cursor.next(cancelled),
        }
    }

    /// A segment's version in the blocks is found whatever a later segment holds, each
    /// namespace keeps its own keys, and a cancelled scan stops.
    #[test]
    fn segment_candidates_keep_earlier_segments_and_child_namespaces() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let prefix = [0x44; 32];
        let low = [&prefix[..], b"a"].concat();
        let high = [&prefix[..], b"z"].concat();
        let row = |child: Option<&[u8]>, key: &[u8], block| {
            crate::close::tests::change(
                crate::generation::KeyRef::Storage { child, key },
                block,
                Some(merkle::StorageBytes::inline(b"v")),
            )
            .unwrap()
        };
        crate::close::tests::segment_rows(
            &store,
            vec![row(None, &low, 4095), row(Some(b"child"), &low, 4095)],
        )
        .unwrap();
        crate::close::tests::segment_rows(
            &store,
            vec![row(None, &low, 4097), row(None, &high, 4097)],
        )
        .unwrap();
        let child = ChildInfo::new_default(b"child");
        for child in [None, Some(&child)] {
            let ControlFlow::Continue(Some(key)) =
                candidate(&store, child, &(4095..=4096), &prefix, &|| false).unwrap()
            else {
                panic!("the later segment hid the earlier version")
            };
            assert_eq!(key, low);
        }
        assert!(matches!(
            candidate(&store, None, &(4096..=4096), &prefix, &|| false).unwrap(),
            ControlFlow::Continue(None)
        ));
        assert!(matches!(
            candidate(&store, None, &(4095..=4096), &prefix, &|| true).unwrap(),
            ControlFlow::Break(())
        ));
    }

    /// Without consolidation, transition-key discovery reads each segment holding the entry over
    /// its blocks once, through one Keys search and no payload decode. The counts pin today's
    /// per-segment cost: the fan-in is the number of overlapping segments, at most N/32.
    #[test]
    fn transition_keys_read_each_segment_once_without_payload() {
        let interval = crate::store::SEGMENT_BLOCKS;
        let sources = 16_u32;
        let first = sources * interval;
        let prefix = [0x45_u8; 32];
        let key = |source: u32| [prefix.as_slice(), &source.to_be_bytes()].concat();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::state::kept::tests::segments(
            directory.path(),
            sources,
            vec![(prefix.to_vec(), Some(vec![0; 4]))],
            |source, from| {
                // Later sources write smaller keys, so no source's key hides another's search.
                vec![
                    crate::close::tests::change(
                        crate::generation::KeyRef::Storage {
                            child: None,
                            key: &key(sources - source),
                        },
                        from,
                        Some(merkle::StorageBytes::inline(b"v")),
                    )
                    .unwrap(),
                ]
            },
        );
        let published = store.core().published.load_full();
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let changes = crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone()));
        let open = published
            .published
            .catalogue
            .range((changes.clone(), 0)..=(changes, u32::MAX))
            .map(|(_, kept)| kept.record().file.hash())
            .collect::<Vec<_>>();
        assert_eq!(open.len(), sources as usize);
        for (prefix, expected, reads) in [
            (prefix.as_slice(), Some(key(1)), 1),
            (b"segment".as_slice(), Some(b"segment end".to_vec()), 1),
            (b"segment end".as_slice(), Some(b"segment end".to_vec()), 1),
            (b"segment end/absent".as_slice(), None, 0),
        ] {
            store.core().cache.clear();
            crate::file::raw::tests::reads::reset(
                [crate::store::tests::pool(&store), store.closing_pool()],
                open.len(),
            );
            let ControlFlow::Continue(found) =
                candidate(&store, None, &(first..=first + sources * interval - 1), prefix, &|| {
                    false
                })
                .unwrap()
            else {
                panic!("the uncancelled candidate read continues")
            };
            assert_eq!(found, expected);
            for hash in &open {
                let counts = crate::file::raw::tests::reads::of(*hash);
                assert_eq!(
                    (counts.opens, counts.keys_decodes, counts.payload_decodes),
                    (reads, reads, 0),
                    "prefix {prefix:?}: {counts:?}"
                );
            }
        }
    }

    /// Accepted overlapping changes files end in any order, so a file nested in an earlier one
    /// and ending before the blocks hides none of the earlier file's keys.
    #[test]
    fn transition_keys_read_nested_overlapping_files() {
        use crate::file::{Kind, Range, Storage};
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::keyed_through(directory.path(), 31);
        let prefix = [0x14; 32];
        let key = |suffix: u8| [&prefix[..], &[suffix]].concat();
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        for (blocks, written, block) in [(1..=31, 3, 20), (10..=15, 1, 12)] {
            let _ = crate::import::tests::points::record(
                &store,
                &changes,
                Range::Changes(blocks),
                &[crate::file::raw::storage(
                    &key(written),
                    block,
                    Some(merkle::StorageBytes::inline(b"v")),
                    32 << 20,
                )
                .unwrap()],
            );
        }
        let ControlFlow::Continue(Some(found)) =
            candidate(&store, None, &(20..=20), &prefix, &|| false).unwrap()
        else {
            panic!("the nested file hid the outer file's write at 20")
        };
        assert_eq!(found, key(3));
    }
}
