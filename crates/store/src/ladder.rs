//! Adaptive state cache and page ladder shared by serving-process and SQL boundary readers.

use core::fmt;
use core::ops::Bound;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use sp_storage::ChildInfo;

use crate::frame;

/// Initial non-zero page size in bytes when a storage prefix graduates from point reads to paging.
const INITIAL_PAGE_BYTES: u32 = 1024;

/// Length of a Substrate pallet + storage-item prefix used to key each adaptive page ladder.
const ITEM_PREFIX_BYTES: usize = 32;

/// Starting bound relative to the lookup key for [`StateCache::next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seek {
    /// Include `key` itself if present.
    At,
    /// Strictly after `key`.
    After,
}

/// One ordered page of `(key, value)` pairs returned by [`StateFetch::page`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// Ordered live `(key, value)` pairs in the page.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    /// `true` when no further keys exist matching the requested prefix after `rows`.
    pub complete: bool,
}

impl Page {
    fn end<E>(&self, prefix: &[u8]) -> Result<End, PageError<E>> {
        if self.complete {
            return Ok(End(crate::state::prefix_end(prefix, Vec::from)));
        }
        let Some((last, _)) = self.rows.last() else { return Err(PageError::Malformed) };
        Ok(End(Some(after(last))))
    }
}

/// Error returned by [`StateCache::read`] and [`StateCache::next`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageError<E> {
    /// The underlying state transport returned an error.
    Fetch(E),
    /// An incomplete page (`complete == false`) contained zero rows.
    Malformed,
}

impl<E: fmt::Display> fmt::Display for PageError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fetch(error) => fmt::Display::fmt(error, f),
            Self::Malformed => f.write_str("incomplete state page carried no rows"),
        }
    }
}

impl<E: core::error::Error + 'static> core::error::Error for PageError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Fetch(error) => Some(error),
            Self::Malformed => None,
        }
    }
}

/// Point and paged state reader backing a [`StateCache`].
pub trait StateFetch {
    /// Transport or boundary error type.
    type Error;

    /// Fetches a single value by exact key.
    fn get(&self, child: Option<&ChildInfo>, key: &[u8]) -> Result<Option<Vec<u8>>, Self::Error>;

    /// Fetches an ordered page of `(key, value)` pairs starting inclusively at `start` under `prefix`.
    ///
    /// When `bytes == 0`, returns at most one live `(key, value)` pair (the point rung); when
    /// `bytes > 0`, returns rows up to the requested byte budget.
    fn page(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        start: &[u8],
        bytes: u32,
    ) -> Result<Page, Self::Error>;
}

/// Immutable-block value cache and per-prefix adaptive page ladder.
///
/// It starts over, empty, when the account refuses what it would retain next.
#[derive(Debug)]
pub struct StateCache {
    tries: Mutex<Tries>,
}

impl StateCache {
    /// Retains state against the caller's account until this cache drops.
    pub fn new(budget: &Arc<Budget>) -> Self {
        let charge = budget.charge(0).expect("a new account admits a zero charge");
        Self { tries: Mutex::new(Tries::new(charge)) }
    }

    /// Reads `key` from cache if already known (present or covered as absent), without issuing I/O.
    pub fn cached<T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Option<T> {
        let mut tries = self.tries.lock();
        let trie = tries.get(child)?;
        if trie.values.contains_key(key) || trie.coverage(key).is_some() {
            return Some(receive(trie.take(key, key, ReadKind::Pair)));
        }
        None
    }

    /// Reads `key`, serving from cache or fetching via `get` (point rung) or, below the key's own
    /// storage item, `page` (paged rungs).
    pub fn read<S: StateFetch, T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        fetch: &S,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Result<T, PageError<S::Error>> {
        let mut state = self.tries.lock();
        if let Some(trie) = state.get(child)
            && (trie.values.contains_key(key) || trie.coverage(key).is_some())
        {
            return Ok(receive(trie.take(key, key, ReadKind::Pair)));
        }
        let request = state.miss(child, key);
        drop(state);
        if let Some((reply_id, bytes)) = request
            && bytes > 0
        {
            let item = item_prefix(key);
            let page = fetch.page(child, item, key, bytes).map_err(PageError::Fetch)?;
            let end = page.end(item)?;
            let first = page.rows.first().filter(|(row, _)| row == key);
            let answer = receive(first.map(|(_, value)| value.as_slice()));
            let mut tries = self.tries.lock();
            if let Some(trie) = tries.get(child) {
                if trie.keep(key, reply_id, key, end, page) {
                    let _ = trie.take(key, key, ReadKind::Pair);
                } else {
                    tries.restart();
                }
            }
            return Ok(answer);
        }
        let value = fetch.get(child, key).map_err(PageError::Fetch)?;
        let answer = receive(value.as_deref());
        if request.is_some() {
            let mut tries = self.tries.lock();
            if let Some(trie) = tries.get(child)
                && !trie.insert(key, value)
            {
                tries.restart();
            }
        }
        Ok(answer)
    }

    /// Returns the first live key matching `prefix` at or after `key`, retaining fetched rows and coverage.
    pub fn next<S: StateFetch>(
        &self,
        fetch: &S,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        key: &[u8],
        seek: Seek,
    ) -> Result<Option<Vec<u8>>, PageError<S::Error>> {
        let lower;
        let start = if matches!(seek, Seek::After) {
            lower = after(key);
            lower.as_slice()
        } else {
            key
        };
        if !start.starts_with(prefix) {
            return Ok(None);
        }

        let mut state = self.tries.lock();
        if let Some(trie) = state.get(child) {
            let covered = trie.coverage(start);
            if let Some(candidate) =
                covered.and_then(|end| trie.first(start).filter(|row| end.covers(row)))
            {
                if !candidate.starts_with(prefix) {
                    return Ok(None);
                }
                let found = candidate.clone();
                let _ = trie.take(key, &found, ReadKind::Key);
                return Ok(Some(found));
            }
            if covered.is_some_and(|end| end.covers_prefix(prefix)) {
                return Ok(None);
            }
        }
        let request = state.miss(child, key);
        drop(state);
        let bytes = request.map(|(_, bytes)| bytes).unwrap_or(0);
        let page = fetch.page(child, prefix, start, bytes).map_err(PageError::Fetch)?;
        let end = page.end(prefix)?;
        let next = page.rows.first().map(|(row, _)| row.clone());
        let mut tries = self.tries.lock();
        if let Some((reply_id, _)) = request
            && let Some(trie) = tries.get(child)
        {
            if !trie.keep(key, reply_id, start, end, page) {
                tries.restart();
            } else if let Some(row) = &next {
                let _ = trie.take(key, row, ReadKind::Key);
            }
        }
        Ok(next)
    }
}

/// The first key past one covered interval, which is unbounded where there is none.
#[derive(Debug)]
struct End(Option<Vec<u8>>);

impl End {
    fn capacity(&self) -> usize {
        self.0.as_ref().map(Vec::capacity).unwrap_or(0)
    }

    fn covers(&self, key: &[u8]) -> bool {
        self.0.as_deref().is_none_or(|end| key < end)
    }

    fn covers_prefix(&self, prefix: &[u8]) -> bool {
        self.0.as_deref().is_none_or(|end| prefix < end && !end.starts_with(prefix))
    }

    fn is_extended_by(&self, candidate: &Self) -> bool {
        self.0.as_deref().is_some_and(|end| candidate.covers(end))
    }
}

#[derive(Debug, Default)]
struct Ladder {
    reply: usize,
    bytes: u32,
    /// Bytes the last page still has to answer before the next one grows.
    needed: usize,
    /// Leading bytes the keys of the last page share.
    span: usize,
}

impl Ladder {
    /// After an unused page the reads stay points until they ascend as densely as its rows.
    fn miss<F: FnOnce(usize) -> bool>(&mut self, reply: usize, ascends: F) -> u32 {
        if self.bytes == 0 && self.needed > 0 && ascends(self.span) {
            self.needed = 0;
        }
        let limit = u32::try_from(frame::FRAME_BYTES).expect("boundary frame size fits u32");
        self.bytes = match (self.reply, self.needed, self.bytes) {
            (0, _, _) => 0,
            (_, 0, 0) => INITIAL_PAGE_BYTES,
            (_, 0, bytes) => bytes.saturating_mul(2).min(limit),
            (_, _, 0 | INITIAL_PAGE_BYTES) => 0,
            (_, _, bytes) => bytes / 2,
        };
        self.reply = reply;
        self.bytes
    }
}

#[derive(Clone, Copy)]
enum ReadKind {
    Key,
    Pair,
}

#[derive(Debug, Clone, Copy)]
enum Used {
    Neither(usize),
    Key(usize),
    Both,
}

#[derive(Debug)]
struct Row {
    bytes: Vec<u8>,
    used: Used,
}

#[derive(Debug)]
struct Tries {
    main: Trie,
    children: BTreeMap<Vec<u8>, Trie>,
}

impl Tries {
    const fn new(charge: Charge) -> Self {
        Self { main: Trie::new(charge), children: BTreeMap::new() }
    }

    fn restart(&mut self) {
        *self = Self::new(self.main.charge.split(0));
    }

    fn miss(&mut self, child: Option<&ChildInfo>, key: &[u8]) -> Option<(usize, u32)> {
        let request = self.trie(child).and_then(|trie| trie.miss(key));
        if request.is_none() {
            self.restart();
        }
        request
    }

    fn get(&mut self, child: Option<&ChildInfo>) -> Option<&mut Trie> {
        match child {
            Some(info) => self.children.get_mut(info.storage_key()),
            None => Some(&mut self.main),
        }
    }

    fn trie(&mut self, child: Option<&ChildInfo>) -> Option<&mut Trie> {
        let Some(child) = child else { return Some(&mut self.main) };
        let id = child.storage_key();
        if !self.children.contains_key(id) {
            self.main.charge.grow(node::<Trie>() + id.len()).ok()?;
            let _ = self.children.insert(Vec::from(id), Trie::new(self.main.charge.split(0)));
        }
        self.children.get_mut(id)
    }
}

#[derive(Debug)]
struct Trie {
    values: BTreeMap<Vec<u8>, Option<Row>>,
    pages: BTreeMap<Vec<u8>, End>,
    ladders: BTreeMap<Vec<u8>, Ladder>,
    replies: usize,
    charge: Charge,
}

fn node<V>() -> usize {
    crate::availability::tree_bytes::<(Vec<u8>, V)>(1).expect("one tree node fits in usize")
}

fn row_bytes(key: usize, value: usize) -> usize {
    node::<Option<Row>>() + key + value
}

impl Trie {
    const fn new(charge: Charge) -> Self {
        Self {
            values: BTreeMap::new(),
            pages: BTreeMap::new(),
            ladders: BTreeMap::new(),
            replies: 0,
            charge,
        }
    }

    /// Retains a point's answer, or returns `false` where the account refuses it.
    fn insert(&mut self, key: &[u8], value: Option<Vec<u8>>) -> bool {
        let bytes = row_bytes(key.len(), value.as_ref().map(Vec::capacity).unwrap_or(0));
        if let Entry::Vacant(slot) = self.values.entry(Vec::from(key)) {
            if self.charge.grow(bytes).is_err() {
                return false;
            }
            let _ = slot.insert(value.map(|data| Row { bytes: data, used: Used::Both }));
        }
        true
    }

    fn miss(&mut self, key: &[u8]) -> Option<(usize, u32)> {
        let prefix = item_prefix(key);
        if !self.ladders.contains_key(prefix) {
            self.charge.grow(node::<Ladder>() + prefix.len()).ok()?;
            let _ = self.ladders.insert(Vec::from(prefix), Ladder::default());
        }
        self.replies += 1;
        let ladder = self.ladders.get_mut(prefix).expect("the prefix has a ladder");
        let bytes = ladder.miss(self.replies, |span| ascends(&self.values, key, span));
        Some((self.replies, bytes))
    }

    fn take(&mut self, input: &[u8], key: &[u8], read: ReadKind) -> Option<&[u8]> {
        if !self.values.contains_key(key) {
            // reason: a page answers for the keys it proves absent as for its rows, once each.
            if self.insert(key, None)
                && let Some(ladder) = self.ladders.get_mut(item_prefix(input))
            {
                ladder.needed = ladder.needed.saturating_sub(key.len());
            }
            return None;
        }
        let row = self.values.get_mut(key)?.as_mut()?;
        let (reply, bytes) = match (row.used, read) {
            (Used::Neither(reply), ReadKind::Pair) => (reply, key.len() + row.bytes.len()),
            (Used::Neither(reply), ReadKind::Key) => (reply, key.len()),
            (Used::Key(reply), ReadKind::Pair) => (reply, row.bytes.len()),
            (Used::Key(_) | Used::Both, _) => return Some(&row.bytes),
        };
        row.used = if matches!(read, ReadKind::Pair) { Used::Both } else { Used::Key(reply) };
        if let Some(ladder) = self.ladders.get_mut(item_prefix(input))
            && ladder.reply == reply
        {
            ladder.needed = ladder.needed.saturating_sub(bytes);
        }
        Some(&row.bytes)
    }

    fn coverage(&self, key: &[u8]) -> Option<&End> {
        #[expect(clippy::disallowed_methods, reason = "the lower bound is unbounded")]
        let (_, end) =
            self.pages.range::<[u8], _>((Bound::Unbounded, Bound::Included(key))).next_back()?;
        if end.covers(key) { Some(end) } else { None }
    }

    /// Retains a page and what it covers, or returns `false` where the account refuses it.
    fn keep(
        &mut self,
        input: &[u8],
        reply_id: usize,
        start: &[u8],
        merge_end: End,
        page: Page,
    ) -> bool {
        // Admit coverage and its rows together so a dropped row never looks absent.
        let mut charge = node::<End>() + start.len() + merge_end.capacity();
        let mut bytes = 0;
        for (key, value) in &page.rows {
            charge += row_bytes(key.capacity(), value.capacity());
            bytes += key.len() + value.len();
        }
        if let Some(ladder) = self.ladders.get_mut(item_prefix(input))
            && ladder.reply == reply_id
        {
            ladder.needed = bytes.div_ceil(2);
            ladder.span = page.rows.last().map(|(last, _)| shared(start, last)).unwrap_or(0);
        }
        if self.charge.grow(charge).is_err() {
            return false;
        }
        for (key, value) in page.rows {
            let retained = row_bytes(key.capacity(), value.capacity());
            if let Entry::Vacant(slot) = self.values.entry(key) {
                let _ = slot.insert(Some(Row { bytes: value, used: Used::Neither(reply_id) }));
            } else {
                self.charge.shrink(retained);
            }
        }

        self.cover(start, merge_end);
        true
    }

    fn cover(&mut self, start: &[u8], mut merge_end: End) {
        // Merge any left-hand interval covering `start` so intervals stay pairwise disjoint.
        let mut merge_start = Vec::from(start);
        #[expect(clippy::disallowed_methods, reason = "the lower bound is unbounded")]
        let left_overlap = self
            .pages
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(start)))
            .next_back()
            .filter(|(_, end)| end.covers(start))
            .map(|(lo, _)| lo.clone());
        if let Some(prev_lo) = left_overlap {
            let prev_end = self.pages.remove(&prev_lo).expect("left overlapping page exists");
            self.merge(&mut merge_end, prev_end, merge_start.capacity());
            merge_start = prev_lo;
        }

        // Absorb any right-hand intervals covered by the merged range.
        #[expect(clippy::disallowed_methods, reason = "the upper bound is unbounded")]
        // Bound: each pass removes a kept interval until the first disjoint page.
        while let Some((lo, _)) = self
            .pages
            .range::<[u8], _>((Bound::Included(merge_start.as_slice()), Bound::Unbounded))
            .next()
        {
            if !merge_end.covers(lo) {
                break;
            }
            let lo = lo.clone();
            let old = self.pages.remove(&lo).expect("right overlapping page exists");
            self.merge(&mut merge_end, old, lo.len());
        }
        let _ = self.pages.insert(merge_start, merge_end);
    }

    fn merge(&mut self, end: &mut End, mut other: End, discarded: usize) {
        if end.is_extended_by(&other) {
            core::mem::swap(end, &mut other);
        }
        self.charge.shrink(node::<End>() + discarded + other.capacity());
    }

    fn first(&self, start: &[u8]) -> Option<&Vec<u8>> {
        #[expect(clippy::disallowed_methods, reason = "the upper bound is unbounded")]
        let range = self.values.range::<[u8], _>((Bound::Included(start), Bound::Unbounded));
        for (key, value) in range {
            if value.is_some() {
                return Some(key);
            }
        }
        None
    }
}

fn item_prefix(key: &[u8]) -> &[u8] {
    key.get(..ITEM_PREFIX_BYTES).unwrap_or(key)
}

/// Whether a page from the nearest key read below `key`, with rows that share `span` leading
/// bytes, would have brought `key`.
fn ascends(values: &BTreeMap<Vec<u8>, Option<Row>>, key: &[u8], span: usize) -> bool {
    #[expect(clippy::disallowed_methods, reason = "the lower bound is unbounded")]
    let below = values.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key))).next_back();
    match below {
        None | Some((_, Some(Row { bytes: _, used: Used::Neither(_) }))) => false,
        Some((last, _)) => shared(last, key) >= span,
    }
}

fn shared(left: &[u8], right: &[u8]) -> usize {
    // reason: the shorter key bounds the loop.
    left.iter().zip(right).take_while(|(left, right)| left == right).count()
}

fn after(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
}

#[cfg(test)]
mod tests {
    use core::convert::Infallible;

    use super::*;

    struct MemoryFetch {
        rows: BTreeMap<Vec<u8>, Vec<u8>>,
        gets: Mutex<usize>,
        pages: Mutex<Vec<u32>>,
    }

    impl StateFetch for MemoryFetch {
        type Error = Infallible;

        fn get(
            &self,
            _child: Option<&ChildInfo>,
            key: &[u8],
        ) -> Result<Option<Vec<u8>>, Self::Error> {
            *self.gets.lock() += 1;
            Ok(self.rows.get(key).cloned())
        }

        fn page(
            &self,
            _child: Option<&ChildInfo>,
            prefix: &[u8],
            start: &[u8],
            bytes: u32,
        ) -> Result<Page, Self::Error> {
            self.pages.lock().push(bytes);
            let mut rows = Vec::new();
            let mut used: usize = 0;
            let limit = usize::try_from(bytes).expect("page budget fits usize");
            let mut complete = true;
            for (key, value) in &self.rows {
                if key.as_slice() < start || !key.starts_with(prefix) {
                    continue;
                }
                let entry_bytes = key.len() + value.len();
                if !rows.is_empty() && used + entry_bytes > limit {
                    complete = false;
                    break;
                }
                rows.push((key.clone(), value.clone()));
                used += entry_bytes;
            }
            Ok(Page { rows, complete })
        }
    }

    #[test]
    fn overlapping_pages_keep_full_range_from_both_left_and_right() {
        for intervals in [
            [(3_u8, 5_u8), (1_u8, 8_u8)],
            [(1_u8, 8_u8), (3_u8, 5_u8)],
            [(1_u8, 5_u8), (3_u8, 8_u8)],
            [(3_u8, 8_u8), (1_u8, 5_u8)],
        ] {
            let mut trie = Trie::new(Charge::default());
            for (start, end) in intervals {
                let (reply_id, _) = trie.miss(&[start]).unwrap();
                let page = Page { rows: vec![(vec![end], vec![1])], complete: false };
                let end = page.end::<Infallible>(&[]).unwrap();
                assert!(trie.keep(&[start], reply_id, &[start], end, page));
            }
            assert!(trie.coverage(&[2]).is_some());
            assert!(trie.coverage(&[7]).is_some());
            assert_eq!(trie.first(&[7]), Some(&vec![8]));
            assert!(trie.coverage(&[9]).is_none());
        }
    }

    #[test]
    fn reads_past_the_cache_budget_refetch_without_retaining_the_reply() {
        let fetch = MemoryFetch {
            rows: BTreeMap::from([(vec![1], vec![7; 4096])]),
            gets: Mutex::new(0),
            pages: Mutex::new(Vec::new()),
        };
        let child = ChildInfo::new_default(b"child");
        for (limit, trie) in [(4096, None), (1, None), (1, Some(&child))] {
            let budget = Arc::new(Budget::try_new(limit).unwrap());
            let cache = StateCache::new(&budget);
            for _ in 0..2 {
                cache
                    .read(&fetch, trie, &[1], |value| {
                        assert_eq!(value, Some(&[7; 4096][..]));
                    })
                    .unwrap();
                assert_eq!(cache.cached(trie, &[1], |_| ()), None);
            }
            assert_eq!(cache.next(&fetch, trie, &[], &[1], Seek::At).unwrap(), Some(vec![1]));
            assert_eq!(cache.cached(trie, &[1], |_| ()), None);
            drop(cache);
            assert_eq!(budget.remaining(), budget.limit());
        }
        assert_eq!(*fetch.gets.lock() + fetch.pages.lock().len(), 9);
    }

    #[test]
    fn a_full_cache_starts_over_with_the_reads_that_follow() {
        let fetch = MemoryFetch {
            rows: (0..=u8::MAX).map(|key| (vec![key], vec![key; 4096])).collect(),
            gets: Mutex::new(0),
            pages: Mutex::new(Vec::new()),
        };
        let budget = Arc::new(Budget::try_new(64 << 10).unwrap());
        let cache = StateCache::new(&budget);
        let read = |key: u8| {
            let value = cache.read(&fetch, None, &[key], |value| value.map(Vec::from));
            assert_eq!(value.unwrap(), Some(vec![key; 4096]));
            cache.cached(None, &[key], |_| ()).is_some()
        };
        let retained = (0..=u8::MAX).filter(|key| read(*key)).count();
        assert!(retained > 128, "{retained}");
        assert_eq!(*fetch.gets.lock(), 256);
    }

    #[test]
    fn next_point_rung_retains_value_for_following_read() {
        let mut rows = BTreeMap::new();
        let _ = rows.insert(b"k1".to_vec(), b"v1".to_vec());
        let _ = rows.insert(b"k2".to_vec(), b"v2".to_vec());
        let fetch = MemoryFetch { rows, gets: Mutex::new(0), pages: Mutex::new(Vec::new()) };
        let budget = Arc::new(Budget::try_new(frame::CALL_BYTES).unwrap());
        let cache = StateCache::new(&budget);

        assert_eq!(
            cache.next(&fetch, None, &[], b"k0", Seek::After).unwrap(),
            Some(b"k1".to_vec())
        );
        assert_eq!(
            cache.read(&fetch, None, b"k1", |value| value.map(Vec::from)).unwrap(),
            Some(b"v1".to_vec())
        );
        assert!(budget.remaining() < budget.limit());
        drop(cache);
        assert_eq!(budget.remaining(), budget.limit());
        assert_eq!(*fetch.gets.lock(), 0);
        assert_eq!(fetch.pages.lock().as_slice(), &[0]);
    }

    #[test]
    fn scattered_reads_take_one_page_until_they_ascend_densely() {
        let key = |item: u8, group: u8, last: u8| {
            [[item; ITEM_PREFIX_BYTES].as_slice(), &[group, last]].concat()
        };
        let item = (0..=u8::MAX).flat_map(|group| (0..=u8::MAX).map(move |last| (group, last)));
        let rows = item.map(|(group, last)| (key(1, group, last), vec![last; 64]));
        let fetch = MemoryFetch {
            rows: rows.chain([(key(2, 0, 0), vec![0; 64])]).collect(),
            gets: Mutex::new(0),
            pages: Mutex::new(Vec::new()),
        };
        let cache = StateCache::new(&Arc::new(Budget::try_new(frame::CALL_BYTES).unwrap()));
        let read = |group: u8, last: u8| {
            let value =
                cache.read(&fetch, None, &key(1, group, last), |value| value.map(Vec::from));
            assert_eq!(value.unwrap(), Some(vec![last; 64]));
        };
        for step in 0..40_u8 {
            read(step.wrapping_mul(157), step.wrapping_mul(91));
        }
        assert_eq!((*fetch.gets.lock(), fetch.pages.lock().as_slice()), (39, &[1024][..]));

        for last in 0..100 {
            read(255, last);
        }
        assert_eq!(*fetch.gets.lock(), 40);
        assert_eq!(fetch.pages.lock().as_slice(), &[1024, 1024, 2048, 4096, 8192]);
        read(255, 255);
        assert_eq!(cache.cached(None, &key(2, 0, 0), |_| ()), None);
    }

    #[test]
    fn a_page_that_proves_keys_absent_is_a_used_page() {
        let key =
            |group: u8, last: u8| [[1; ITEM_PREFIX_BYTES].as_slice(), &[group, last]].concat();
        let rows = (0..=u8::MAX).map(|group| (key(group, 0), vec![group; 32]));
        let fetch = MemoryFetch {
            rows: rows.collect(),
            gets: Mutex::new(0),
            pages: Mutex::new(Vec::new()),
        };
        let cache = StateCache::new(&Arc::new(Budget::try_new(frame::CALL_BYTES).unwrap()));
        for group in 0..=u8::MAX {
            for last in 0..40 {
                cache.read(&fetch, None, &key(group, last), |_| ()).unwrap();
            }
        }
        assert_eq!(*fetch.gets.lock(), 1);
        assert!(fetch.pages.lock().len() < 32);
    }

    #[test]
    fn merged_prefix_and_included_pages_keep_full_interval_coverage() {
        let mut trie = Trie::new(Charge::default());
        let (reply_id, _) = trie.miss(&[0x01, 0x05]).unwrap();
        let complete = Page { rows: Vec::new(), complete: true };
        let end = complete.end::<Infallible>(&[0x01, 0x05]).unwrap();
        assert!(trie.keep(&[0x01, 0x05], reply_id, &[0x01, 0x05], end, complete));
        let (reply_id, _) = trie.miss(&[0x01, 0x00]).unwrap();
        let partial = Page { rows: vec![(vec![0x01, 0x05], vec![1])], complete: false };
        let end = partial.end::<Infallible>(&[]).unwrap();
        assert!(trie.keep(&[0x01, 0x00], reply_id, &[0x01, 0x00], end, partial));
        assert_eq!(trie.pages.len(), 1);
        assert!(trie.coverage(&[0x01, 0x02]).is_some());
        assert!(trie.coverage(&[0x01, 0x05, 0x99]).is_some());
        assert!(trie.coverage(&[0x01, 0x06]).is_none());

        let fetch = MemoryFetch {
            rows: BTreeMap::from([(vec![0x01, 0x06], vec![2]), (vec![0x01, 0x07], vec![3])]),
            gets: Mutex::new(0),
            pages: Mutex::new(Vec::new()),
        };
        let budget = Arc::new(Budget::try_new(frame::CALL_BYTES).unwrap());
        let cache = StateCache::new(&budget);
        assert_eq!(
            cache.next(&fetch, None, &[], &[0x01, 0x05], Seek::At).unwrap(),
            Some(vec![0x01, 0x06])
        );
        assert_eq!(cache.next(&fetch, None, &[0x01, 0x05], &[0x01, 0x05], Seek::At).unwrap(), None);
        assert_eq!(fetch.pages.lock().len(), 1);
    }
}
