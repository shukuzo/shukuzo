//! A persistent ordered map that can keep just the subtrees a range selects.

use core::cmp::Ordering;
use core::ops::{Bound, RangeBounds, RangeInclusive};
use std::sync::Arc;

use crate::file::Domain;
use crate::import::Direction;

type Link<K, V> = Option<Arc<Node<K, V>>>;

struct Row<K, V> {
    pair: (K, V),
    blocks: Domain,
}

#[derive(Clone, Copy)]
struct Extent {
    first: (u32, u32),
    last: (u32, u32),
}

impl Extent {
    fn from(blocks: Domain) -> Self {
        Self { first: (blocks.first, blocks.first), last: (blocks.last, blocks.last) }
    }

    fn include(&mut self, other: Self) {
        self.first = (self.first.0.min(other.first.0), self.first.1.max(other.first.1));
        self.last = (self.last.0.min(other.last.0), self.last.1.max(other.last.1));
    }

    fn excludes(self, blocks: &RangeInclusive<u32>) -> bool {
        self.first.0 > *blocks.end() || self.last.1 < *blocks.start()
    }

    fn includes_only(self, blocks: &RangeInclusive<u32>) -> bool {
        self.first.1 <= *blocks.end() && self.last.0 >= *blocks.start()
    }
}

struct Node<K, V> {
    row: Arc<Row<K, V>>,
    left: Link<K, V>,
    right: Link<K, V>,
    height: u8,
    size: usize,
    extent: Extent,
}

impl<K, V> Clone for Node<K, V> {
    fn clone(&self) -> Self {
        Self {
            row: Arc::clone(&self.row),
            left: self.left.clone(),
            right: self.right.clone(),
            height: self.height,
            size: self.size,
            extent: self.extent,
        }
    }
}

impl<K, V> Node<K, V> {
    fn joined(row: Arc<Row<K, V>>, left: Link<K, V>, right: Link<K, V>) -> Arc<Self> {
        let extent = Extent::from(row.blocks);
        let mut node = Self { row, left, right, height: 1, size: 1, extent };
        node.update();
        Arc::new(node)
    }

    fn edge_key(&self, direction: Direction) -> &K {
        let mut node = self;
        loop {
            let child = if direction == Direction::Reverse { &node.right } else { &node.left };
            let Some(child) = child else { return &node.row.pair.0 };
            node = child;
        }
    }

    fn height(link: &Link<K, V>) -> u8 {
        link.as_ref().map(|node| node.height).unwrap_or(0)
    }

    fn size(link: &Link<K, V>) -> usize {
        link.as_ref().map(|node| node.size).unwrap_or(0)
    }

    fn update(&mut self) {
        self.height = 1 + Self::height(&self.left).max(Self::height(&self.right));
        self.size = 1 + Self::size(&self.left) + Self::size(&self.right);
        self.extent = Extent::from(self.row.blocks);
        for child in [&self.left, &self.right].into_iter().flatten() {
            self.extent.include(child.extent);
        }
    }

    fn balance(root: &mut Arc<Self>) {
        let node = Arc::make_mut(root);
        node.update();
        if Self::height(&node.left) > Self::height(&node.right) + 1 {
            let left = node.left.as_mut().expect("a taller side has a node");
            if Self::height(&left.right) > Self::height(&left.left) {
                Self::rotate_left(left);
            }
            Self::rotate_right(root);
        } else if Self::height(&node.right) > Self::height(&node.left) + 1 {
            let right = node.right.as_mut().expect("a taller side has a node");
            if Self::height(&right.left) > Self::height(&right.right) {
                Self::rotate_right(right);
            }
            Self::rotate_left(root);
        }
    }

    fn rotate_left(root: &mut Arc<Self>) {
        let node = Arc::make_mut(root);
        let mut right = node.right.take().expect("rotation has a right node");
        let pivot = Arc::make_mut(&mut right);
        node.right = pivot.left.take();
        node.update();
        pivot.left = Some(Arc::clone(root));
        pivot.update();
        *root = right;
    }

    fn rotate_right(root: &mut Arc<Self>) {
        let node = Arc::make_mut(root);
        let mut left = node.left.take().expect("rotation has a left node");
        let pivot = Arc::make_mut(&mut left);
        node.left = pivot.right.take();
        node.update();
        pivot.right = Some(Arc::clone(root));
        pivot.update();
        *root = left;
    }

    // plainstyle-allow(recursion-limit): a balanced tree fitting in memory has fewer than two levels per bit of usize, and each call descends one level.
    fn join(left: Link<K, V>, row: Arc<Row<K, V>>, right: Link<K, V>) -> Arc<Self> {
        let left_height = Self::height(&left);
        let right_height = Self::height(&right);
        if left_height > right_height + 1 {
            let mut root = left.expect("the taller tree has a root");
            let top = Arc::make_mut(&mut root);
            top.right = Some(Self::join(top.right.take(), row, right));
            Self::balance(&mut root);
            root
        } else if right_height > left_height + 1 {
            let mut root = right.expect("the taller tree has a root");
            let top = Arc::make_mut(&mut root);
            top.left = Some(Self::join(left, row, top.left.take()));
            Self::balance(&mut root);
            root
        } else {
            Self::joined(row, left, right)
        }
    }

    // plainstyle-allow(recursion-limit): a balanced tree fitting in memory has fewer than two levels per bit of usize, and each call descends one level.
    fn owned(root: &Link<K, V>) -> usize {
        match root {
            Some(root) if Arc::strong_count(root) == 1 => {
                1 + Self::owned(&root.left) + Self::owned(&root.right)
            }
            Some(_) | None => 0,
        }
    }

    // plainstyle-allow(recursion-limit): a balanced tree fitting in memory has fewer than two levels per bit of usize, and each call descends one level.
    fn pop_first(link: &mut Link<K, V>) -> Option<Arc<Row<K, V>>> {
        let root = link.as_mut()?;
        let node = Arc::make_mut(root);
        if let Some(row) = Self::pop_first(&mut node.left) {
            Self::balance(root);
            Some(row)
        } else {
            let row = Arc::clone(&node.row);
            *link = node.right.take();
            Some(row)
        }
    }
}

impl<K: Ord, V> Node<K, V> {
    // plainstyle-allow(recursion-limit): a balanced tree fitting in memory has fewer than two levels per bit of usize, and each call descends one level.
    fn insert(link: &mut Link<K, V>, row: Arc<Row<K, V>>) {
        let Some(root) = link else {
            *link = Some(Self::joined(row, None, None));
            return;
        };
        let node = Arc::make_mut(root);
        match row.pair.0.cmp(&node.row.pair.0) {
            Ordering::Less => Self::insert(&mut node.left, row),
            Ordering::Greater => Self::insert(&mut node.right, row),
            Ordering::Equal => node.row = row,
        }
        Self::balance(root);
    }

    // plainstyle-allow(recursion-limit): a balanced tree fitting in memory has fewer than two levels per bit of usize, and each call descends one level.
    fn remove(link: &mut Link<K, V>, key: &K) -> Option<Arc<Row<K, V>>> {
        let root = link.as_mut()?;
        let node = Arc::make_mut(root);
        let removed = match key.cmp(&node.row.pair.0) {
            Ordering::Less => Self::remove(&mut node.left, key)?,
            Ordering::Greater => Self::remove(&mut node.right, key)?,
            Ordering::Equal => {
                let old = Arc::clone(&node.row);
                let Some(next) = Self::pop_first(&mut node.right) else {
                    *link = node.left.take();
                    return Some(old);
                };
                node.row = next;
                old
            }
        };
        Self::balance(root);
        Some(removed)
    }

    fn overlap(&self, keys: &RangeInclusive<K>, blocks: &RangeInclusive<u32>) -> Option<(&K, &V)> {
        if self.extent.excludes(blocks) {
            return None;
        }
        let (key, value) = &self.row.pair;
        if key < keys.start() {
            return self.right.as_ref()?.overlap(keys, blocks);
        }
        if key > keys.end() {
            return self.left.as_ref()?.overlap(keys, blocks);
        }
        if let Some(left) = &self.left
            && let Some(found) = left.overlap(keys, blocks)
        {
            return Some(found);
        }
        if self.row.blocks.first <= *blocks.end() && self.row.blocks.last >= *blocks.start() {
            Some((key, value))
        } else {
            self.right.as_ref()?.overlap(keys, blocks)
        }
    }

    fn find_in<T>(
        &self,
        range: &RangeInclusive<K>,
        visit: &mut impl FnMut(&K, &V) -> Option<T>,
    ) -> Option<T> {
        let (key, value) = &self.row.pair;
        if key > range.start()
            && let Some(result) = self.left.as_ref().and_then(|left| left.find_in(range, visit))
        {
            return Some(result);
        }
        if range.contains(key)
            && let Some(result) = visit(key, value)
        {
            return Some(result);
        }
        if key < range.end() { self.right.as_ref()?.find_in(range, visit) } else { None }
    }

    fn last_block(&self, lower: Bound<&K>, upper: Bound<&K>) -> Option<u32> {
        if matches!((lower, upper), (Bound::Unbounded, Bound::Unbounded)) {
            return Some(self.extent.last.1);
        }
        let key = &self.row.pair.0;
        if below(key, lower) {
            return self.right.as_ref()?.last_block(lower, upper);
        }
        if above(key, upper) {
            return self.left.as_ref()?.last_block(lower, upper);
        }
        let left = self.left.as_ref().and_then(|node| node.last_block(lower, Bound::Unbounded));
        let right = self.right.as_ref().and_then(|node| node.last_block(Bound::Unbounded, upper));
        Some(self.row.blocks.last.max(left.unwrap_or(0)).max(right.unwrap_or(0)))
    }

    fn select(
        node: &Arc<Self>,
        lower: Bound<&K>,
        upper: Bound<&K>,
        blocks: Option<&RangeInclusive<u32>>,
    ) -> Link<K, V> {
        let blocks = if let Some(blocks) = blocks {
            if node.extent.excludes(blocks) {
                return None;
            }
            if !node.extent.includes_only(blocks) { Some(blocks) } else { None }
        } else {
            None
        };
        if matches!((lower, upper), (Bound::Unbounded, Bound::Unbounded)) && blocks.is_none() {
            return Some(Arc::clone(node));
        }
        let key = &node.row.pair.0;
        if below(key, lower) {
            return node.right.as_ref().and_then(|right| Self::select(right, lower, upper, blocks));
        }
        if above(key, upper) {
            return node.left.as_ref().and_then(|left| Self::select(left, lower, upper, blocks));
        }
        let left =
            node.left.as_ref().and_then(|left| Self::select(left, lower, Bound::Unbounded, blocks));
        let mut right = node
            .right
            .as_ref()
            .and_then(|right| Self::select(right, Bound::Unbounded, upper, blocks));
        if blocks.is_none_or(|blocks| !Extent::from(node.row.blocks).excludes(blocks)) {
            if same(&left, &node.left) && same(&right, &node.right) {
                Some(Arc::clone(node))
            } else {
                Some(Self::join(left, Arc::clone(&node.row), right))
            }
        } else if let Some(first) = Self::pop_first(&mut right) {
            Some(Self::join(left, first, right))
        } else {
            left
        }
    }
}

pub(crate) fn relative<K: Ord, R: RangeBounds<K>>(key: &K, bounds: &R) -> Ordering {
    if below(key, bounds.start_bound()) {
        Ordering::Less
    } else if above(key, bounds.end_bound()) {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

fn below<K: Ord>(key: &K, lower: Bound<&K>) -> bool {
    match lower {
        Bound::Included(lower) => key < lower,
        Bound::Excluded(lower) => key <= lower,
        Bound::Unbounded => false,
    }
}

fn above<K: Ord>(key: &K, upper: Bound<&K>) -> bool {
    match upper {
        Bound::Included(upper) => key > upper,
        Bound::Excluded(upper) => key >= upper,
        Bound::Unbounded => false,
    }
}

fn same<K, V>(left: &Link<K, V>, right: &Link<K, V>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// A map whose clones, writes and subranges share unchanged AVL branches and row owners.
pub(crate) struct Map<K, V> {
    root: Link<K, V>,
}

impl<K, V> Clone for Map<K, V> {
    fn clone(&self) -> Self {
        Self { root: self.root.clone() }
    }
}

impl<K: Ord, V> Default for Map<K, V> {
    fn default() -> Self {
        Self::new_sync()
    }
}

impl<K: Ord, V> FromIterator<(K, V)> for Map<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let mut map = Self::new_sync();
        for (key, value) in iter {
            map.insert_mut(key, value);
        }
        map
    }
}

impl<K: Ord, V> Map<K, V> {
    pub(crate) const fn new_sync() -> Self {
        Self { root: None }
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.root.is_none()
    }

    pub(crate) fn row(&self, key: &K) -> Option<(&K, &V)> {
        let mut next = self.root.as_deref();
        while let Some(node) = next {
            let (held, value) = &node.row.pair;
            next = match key.cmp(held) {
                Ordering::Less => node.left.as_deref(),
                Ordering::Greater => node.right.as_deref(),
                Ordering::Equal => return Some((held, value)),
            };
        }
        None
    }

    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        self.row(key).map(|(_, value)| value)
    }

    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    pub(crate) fn first(&self) -> Option<(&K, &V)> {
        self.nearest(&.., Direction::Forward)
    }

    pub(crate) fn nearest<R: RangeBounds<K>>(
        &self,
        bounds: &R,
        direction: Direction,
    ) -> Option<(&K, &V)> {
        let reverse = direction == Direction::Reverse;
        let lower = bounds.start_bound();
        let upper = bounds.end_bound();
        let mut found = None;
        let mut next = self.root.as_deref();
        while let Some(node) = next {
            let key = &node.row.pair.0;
            let excluded = if reverse { above(key, upper) } else { below(key, lower) };
            if !excluded {
                found = Some(&node.row.pair);
            }
            next = if reverse == excluded { node.left.as_deref() } else { node.right.as_deref() };
        }
        let (key, value) = found?;
        let within = if reverse { !below(key, lower) } else { !above(key, upper) };
        if within { Some((key, value)) } else { None }
    }

    /// Finds the next row and whether the same key interval has another row. A point
    /// interval most often contains a single row; its cursor then needs just one seek.
    pub(crate) fn nearest_with_remaining(
        &self,
        relative: impl Fn(&K) -> Ordering,
        direction: Direction,
    ) -> Option<(&K, &V, bool)> {
        let reverse = direction == Direction::Reverse;
        let mut found = None;
        let mut multiple = false;
        let mut next = self.root.as_deref();
        while let Some(node) = next {
            next = match relative(&node.row.pair.0) {
                Ordering::Less => node.right.as_deref(),
                Ordering::Greater => node.left.as_deref(),
                Ordering::Equal => {
                    multiple |= found.replace(node).is_some();
                    if reverse { node.right.as_deref() } else { node.left.as_deref() }
                }
            };
        }
        let node = found?;
        let sibling = if reverse { node.left.as_deref() } else { node.right.as_deref() };
        let more = multiple
            || sibling
                .is_some_and(|sibling| relative(sibling.edge_key(direction)) == Ordering::Equal);
        let (key, value) = &node.row.pair;
        Some((key, value, more))
    }

    pub(crate) fn insert_mut(&mut self, key: K, value: V) {
        self.insert_spanning(key, value, Domain { first: 0, last: 0 });
    }

    pub(crate) fn insert_spanning(&mut self, key: K, value: V, blocks: Domain) {
        Node::insert(&mut self.root, Arc::new(Row { pair: (key, value), blocks }));
    }

    pub(crate) fn remove_mut(&mut self, key: &K) -> bool {
        Node::remove(&mut self.root, key).is_some()
    }

    pub(crate) fn move_to(&mut self, key: &K, target: &mut Self) {
        if let Some(row) = Node::remove(&mut self.root, key) {
            Node::insert(&mut target.root, row);
        }
    }

    pub(crate) fn overlap(
        &self,
        keys: &RangeInclusive<K>,
        blocks: &RangeInclusive<u32>,
    ) -> Option<(&K, &V)> {
        self.root.as_ref()?.overlap(keys, blocks)
    }

    pub(crate) fn find_in<T>(
        &self,
        range: RangeInclusive<K>,
        mut visit: impl FnMut(&K, &V) -> Option<T>,
    ) -> Option<T> {
        self.root.as_ref()?.find_in(&range, &mut visit)
    }

    pub(crate) fn last_block(&self, keys: &RangeInclusive<K>) -> Option<u32> {
        self.root.as_ref()?.last_block(keys.start_bound(), keys.end_bound())
    }

    pub(crate) fn select<R: RangeBounds<K>>(
        &self,
        bounds: R,
        blocks: Option<&RangeInclusive<u32>>,
    ) -> Self {
        let lower = bounds.start_bound();
        let upper = bounds.end_bound();
        Self { root: self.root.as_ref().and_then(|root| Node::select(root, lower, upper, blocks)) }
    }

    /// Joins maps whose keys are strictly ordered, leaving one owner of each row.
    pub(crate) fn append(&mut self, mut other: Self) {
        if self.is_empty() {
            *self = other;
        } else if let Some(first) = Node::pop_first(&mut other.root) {
            self.root = Some(Node::join(self.root.take(), first, other.root));
        }
    }

    pub(crate) fn slice_bytes(&self) -> Result<usize, crate::StoreError> {
        let count = Node::owned(&self.root);
        count
            .checked_mul(size_of::<Node<K, V>>() + 2 * size_of::<usize>())
            .ok_or(crate::StoreError::SizeOverflow)
    }

    pub(crate) fn range<R: RangeBounds<K>>(&self, bounds: R) -> Iter<'_, K, V, R> {
        Iter { root: self.root.as_deref(), bounds, front: None, back: None }
    }
}

type Path<'map, K, V> = Vec<&'map Node<K, V>>;

pub(crate) struct Iter<'map, K, V, R> {
    root: Option<&'map Node<K, V>>,
    bounds: R,
    front: Option<Path<'map, K, V>>,
    back: Option<Path<'map, K, V>>,
}

fn edge<'map, K: Ord, V>(
    mut node: Option<&'map Node<K, V>>,
    bound: Bound<&K>,
    direction: Direction,
) -> Path<'map, K, V> {
    let mut path = Path::with_capacity(node.map(|root| usize::from(root.height)).unwrap_or(0));
    while let Some(current) = node {
        let key = &current.row.pair.0;
        if direction == Direction::Reverse {
            if above(key, bound) {
                node = current.left.as_deref();
            } else {
                path.push(current);
                node = current.right.as_deref();
            }
        } else if below(key, bound) {
            node = current.right.as_deref();
        } else {
            path.push(current);
            node = current.left.as_deref();
        }
    }
    path
}

impl<'map, K: Ord, V, R: RangeBounds<K>> Iterator for Iter<'map, K, V, R> {
    type Item = (&'map K, &'map V);

    fn next(&mut self) -> Option<Self::Item> {
        let bound = self.bounds.start_bound();
        let front = self.front.get_or_insert_with(|| edge(self.root, bound, Direction::Forward));
        let node = front.pop()?;
        let (key, value) = &node.row.pair;
        if above(key, self.bounds.end_bound())
            || self
                .back
                .as_ref()
                .is_some_and(|path| path.last().is_none_or(|last| key > &last.row.pair.0))
        {
            front.clear();
            return None;
        }
        let mut next = node.right.as_deref();
        while let Some(child) = next {
            front.push(child);
            next = child.left.as_deref();
        }
        Some((key, value))
    }
}

impl<K: Ord, V, R: RangeBounds<K>> DoubleEndedIterator for Iter<'_, K, V, R> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let bound = self.bounds.end_bound();
        let back = self.back.get_or_insert_with(|| edge(self.root, bound, Direction::Reverse));
        let node = back.pop()?;
        let (key, value) = &node.row.pair;
        if below(key, self.bounds.start_bound())
            || self
                .front
                .as_ref()
                .is_some_and(|path| path.last().is_none_or(|last| key < &last.row.pair.0))
        {
            back.clear();
            return None;
        }
        let mut next = node.left.as_deref();
        while let Some(child) = next {
            back.push(child);
            next = child.right.as_deref();
        }
        Some((key, value))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::{Iter, Map, Node, relative};
    use crate::file::Domain;
    use crate::import::Direction;

    impl<K: Ord, V> Map<K, V> {
        pub(crate) fn size(&self) -> usize {
            Node::size(&self.root)
        }
    }

    impl<K: Ord, V: PartialEq> PartialEq for Map<K, V> {
        fn eq(&self, other: &Self) -> bool {
            self.size() == other.size() && self.iter().eq(other.iter())
        }
    }

    impl<K: Ord + core::fmt::Debug, V: core::fmt::Debug> core::fmt::Debug for Map<K, V> {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.debug_map().entries(self.iter()).finish()
        }
    }

    impl<K: Ord, V> core::ops::Index<&K> for Map<K, V> {
        type Output = V;

        fn index(&self, index: &K) -> &Self::Output {
            self.get(index).expect("the test supplies a present key")
        }
    }

    impl<K: Ord, V> Map<K, V> {
        pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
            self.iter().map(|(key, _)| key)
        }

        pub(crate) fn insert(&self, key: K, value: V) -> Self {
            let mut next = self.clone();
            next.insert_mut(key, value);
            next
        }

        pub(crate) fn iter(&self) -> Iter<'_, K, V, core::ops::RangeFull> {
            self.range(..)
        }
    }

    #[test]
    fn slices_keep_only_overlapping_rows_in_key_order() {
        let mut original = Map::new_sync();
        let mut expected = BTreeMap::new();
        for position in 0_u32..117 {
            let first = position * 73 % 117;
            let last = first + first % 10;
            original.insert_spanning(first, last, Domain { first, last });
            let _ = expected.insert(first, last);
        }
        for key in (0..117).step_by(3) {
            assert_eq!(original.remove_mut(&key), expected.remove(&key).is_some());
        }
        for low in (0..117).step_by(7) {
            for high in (low..117).step_by(5) {
                let window = low..=high;
                for direction in [Direction::Forward, Direction::Reverse] {
                    let mut matching = expected.range(window.clone());
                    let nearest = if direction == Direction::Reverse {
                        matching.next_back()
                    } else {
                        matching.next()
                    };
                    assert_eq!(original.nearest(&window, direction), nearest);
                    let more = matching.next().is_some();
                    assert_eq!(
                        original.nearest_with_remaining(|key| relative(key, &window), direction),
                        nearest.map(|(key, value)| (key, value, more))
                    );
                }
                let matches = |key: &u32, value: &u32| {
                    if key % 5 == 1 { Some((*key, *value)) } else { None }
                };
                assert_eq!(
                    original.find_in(window.clone(), matches),
                    expected.range(window.clone()).find_map(|(key, value)| matches(key, value)),
                );
                let cut = original.select(1..116, Some(&window));
                let mut found = cut.iter();
                let mut want =
                    expected.range(1..116).filter(|(first, last)| **first <= high && **last >= low);
                while let Some(next) = want.next() {
                    assert_eq!(found.next(), Some(next));
                    assert_eq!(found.next_back(), want.next_back());
                }
                assert_eq!(found.next(), None);
                assert_eq!(found.next_back(), None);
            }
        }
        assert!(original.iter().eq(expected.iter()));
    }

    #[test]
    fn a_slice_keeps_only_its_rows_after_the_map_drops() {
        let mut map = Map::new_sync();
        let owners: Vec<_> = (0..128)
            .map(|key| {
                let owner = Arc::new(key);
                let weak = Arc::downgrade(&owner);
                map.insert_mut(key, owner);
                weak
            })
            .collect();
        let held = map.select(32..96, None);
        drop(map);
        for (key, owner) in owners.iter().enumerate() {
            assert_eq!(owner.upgrade().is_some(), (32..96).contains(&key));
        }
        drop(held);
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
    }
}
