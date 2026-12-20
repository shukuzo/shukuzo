//! Adaptive state cache and page ladder shared by serving-process and SQL boundary readers.

use core::fmt;
use core::ops::Bound;
use std::collections::BTreeMap;

use parking_lot::Mutex;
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
#[derive(Debug, Default)]
pub struct StateCache {
    tries: Mutex<Tries>,
}

impl StateCache {
    /// Reads `key` from cache if already known (present or covered as absent), without issuing I/O.
    pub fn cached<T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Option<T> {
        let mut tries = self.tries.lock();
        let trie = tries.trie(child);
        if trie.values.contains_key(key) || trie.coverage(key).is_some() {
            return Some(receive(trie.take(key, key, ReadKind::Pair)));
        }
        None
    }

    /// Reads `key`, serving from cache or fetching via `get` (point rung) or `page` (paged rungs).
    pub fn read<S: StateFetch, T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        fetch: &S,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Result<T, PageError<S::Error>> {
        let (reply_id, bytes) = {
            let mut tries = self.tries.lock();
            let trie = tries.trie(child);
            if trie.values.contains_key(key) || trie.coverage(key).is_some() {
                return Ok(receive(trie.take(key, key, ReadKind::Pair)));
            }
            trie.miss(key)
        };
        if bytes == 0 {
            let value = fetch.get(child, key).map_err(PageError::Fetch)?;
            let answer = receive(value.as_deref());
            let mut tries = self.tries.lock();
            let trie = tries.trie(child);
            let _ = trie
                .values
                .insert(Vec::from(key), value.map(|data| Row { bytes: data, used: Used::Both }));
            return Ok(answer);
        }
        let page = fetch.page(child, &[], key, bytes).map_err(PageError::Fetch)?;
        let mut tries = self.tries.lock();
        let trie = tries.trie(child);
        trie.keep(key, reply_id, &[], key, page)?;
        Ok(receive(trie.take(key, key, ReadKind::Pair)))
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

        let (reply_id, bytes) = {
            let mut tries = self.tries.lock();
            let trie = tries.trie(child);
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
            if matches!(covered, Some(End::Prefix(done)) if prefix.starts_with(done)) {
                return Ok(None);
            }
            trie.miss(key)
        };

        let page = fetch.page(child, prefix, start, bytes).map_err(PageError::Fetch)?;
        let next = page.rows.first().map(|(row, _)| row.clone());
        let mut tries = self.tries.lock();
        let trie = tries.trie(child);
        trie.keep(key, reply_id, prefix, start, page)?;
        if let Some(row) = &next {
            let _ = trie.take(key, row, ReadKind::Key);
        }
        Ok(next)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum End {
    Through(Vec<u8>),
    Prefix(Vec<u8>),
}

impl End {
    fn covers(&self, key: &[u8]) -> bool {
        match self {
            Self::Through(last) => key <= last.as_slice(),
            Self::Prefix(prefix) => key.starts_with(prefix),
        }
    }

    fn is_extended_by(&self, candidate: &Self) -> bool {
        match (self, candidate) {
            (Self::Through(current), Self::Through(other)) => other > current,
            (Self::Through(current), Self::Prefix(prefix)) => {
                current.starts_with(prefix) || current.as_slice() < prefix.as_slice()
            }
            (Self::Prefix(prefix), Self::Through(other)) => {
                !other.starts_with(prefix) && other.as_slice() > prefix.as_slice()
            }
            (Self::Prefix(current), Self::Prefix(other)) => {
                current.starts_with(other) && current != other
            }
        }
    }
}

#[derive(Debug, Default)]
struct Ladder {
    reply: usize,
    bytes: u32,
    needed: usize,
}

impl Ladder {
    fn miss(&mut self, reply: usize) -> u32 {
        let limit = u32::try_from(frame::FRAME_BYTES).expect("boundary frame size fits u32");
        self.bytes = match (self.reply, self.needed, self.bytes) {
            (0, _, _) => 0,
            (_, 0, 0) => INITIAL_PAGE_BYTES,
            (_, 0, bytes) => bytes.saturating_mul(2).min(limit),
            (_, _, 0 | INITIAL_PAGE_BYTES) => 0,
            (_, _, bytes) => bytes / 2,
        };
        self.needed = 0;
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

#[derive(Debug, Default)]
struct Tries {
    main: Trie,
    children: BTreeMap<Vec<u8>, Trie>,
}

impl Tries {
    fn trie(&mut self, child: Option<&ChildInfo>) -> &mut Trie {
        let Some(child) = child else { return &mut self.main };
        let key = child.storage_key();
        if !self.children.contains_key(key) {
            let _ = self.children.insert(Vec::from(key), Trie::default());
        }
        self.children.get_mut(key).expect("child trie cache inserted above")
    }
}

#[derive(Debug, Default)]
struct Trie {
    values: BTreeMap<Vec<u8>, Option<Row>>,
    pages: BTreeMap<Vec<u8>, End>,
    ladders: BTreeMap<Vec<u8>, Ladder>,
    replies: usize,
}

impl Trie {
    fn miss(&mut self, key: &[u8]) -> (usize, u32) {
        self.replies += 1;
        let reply_id = self.replies;
        let bytes = self
            .ladders
            .entry(Vec::from(item_prefix(key)))
            .or_insert(Ladder::default())
            .miss(reply_id);
        (reply_id, bytes)
    }

    fn take(&mut self, input: &[u8], key: &[u8], read: ReadKind) -> Option<&[u8]> {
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

    fn keep<E>(
        &mut self,
        input: &[u8],
        reply_id: usize,
        prefix: &[u8],
        start: &[u8],
        page: Page,
    ) -> Result<(), PageError<E>> {
        let mut merge_end = if page.complete {
            End::Prefix(Vec::from(prefix))
        } else {
            let Some((last, _)) = page.rows.last() else { return Err(PageError::Malformed) };
            End::Through(last.clone())
        };
        let mut bytes: usize = 0;
        for (key, value) in page.rows {
            bytes += key.len() + value.len();
            let _ = self
                .values
                .entry(key)
                .or_insert(Some(Row { bytes: value, used: Used::Neither(reply_id) }));
        }
        if let Some(ladder) = self.ladders.get_mut(item_prefix(input))
            && ladder.reply == reply_id
        {
            ladder.needed = bytes.div_ceil(2);
        }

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
            if merge_end.is_extended_by(&prev_end) {
                merge_end = prev_end;
            }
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
            let old = self.pages.remove(&lo.clone()).expect("right overlapping page exists");
            if merge_end.is_extended_by(&old) {
                merge_end = old;
            }
        }
        let _ = self.pages.insert(merge_start, merge_end);
        Ok(())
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
            let mut trie = Trie::default();
            for (start, end) in intervals {
                let (reply_id, _) = trie.miss(&[start]);
                let page = Page { rows: vec![(vec![end], vec![1])], complete: false };
                trie.keep::<Infallible>(&[start], reply_id, &[], &[start], page).unwrap();
            }
            assert!(trie.coverage(&[2]).is_some());
            assert!(trie.coverage(&[7]).is_some());
            assert_eq!(trie.first(&[7]), Some(&vec![8]));
            assert!(trie.coverage(&[9]).is_none());
        }
    }

    #[test]
    fn next_point_rung_retains_value_for_following_read() {
        let mut rows = BTreeMap::new();
        let _ = rows.insert(b"k1".to_vec(), b"v1".to_vec());
        let _ = rows.insert(b"k2".to_vec(), b"v2".to_vec());
        let fetch = MemoryFetch { rows, gets: Mutex::new(0), pages: Mutex::new(Vec::new()) };
        let cache = StateCache::default();

        assert_eq!(
            cache.next(&fetch, None, &[], b"k0", Seek::After).unwrap(),
            Some(b"k1".to_vec())
        );
        assert_eq!(
            cache.read(&fetch, None, b"k1", |value| value.map(Vec::from)).unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(*fetch.gets.lock(), 0);
        assert_eq!(fetch.pages.lock().as_slice(), &[0]);
    }
}
