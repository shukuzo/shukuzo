//! The merge of an entry's sources in key order: a binary heap of source indexes, each ordered by
//! its head where it lies.

use core::mem;

use crate::StoreError;
use crate::import::history::point::Input;

/// The sources that have a head, least first: the lesser key, then the newer version, then the
/// later source, which is the one the catalogue lists over the earlier. The first stands above one
/// child, the root of a binary heap of the others, so a source that steps and stays first is
/// compared with one other.
pub(crate) struct Heap(Vec<usize>);

impl Heap {
    /// A heap with room for `sources` sources.
    pub(crate) fn with_capacity(sources: usize) -> Result<Self, StoreError> {
        let mut heap = Vec::new();
        let Ok(()) = heap.try_reserve_exact(sources) else { return Err(StoreError::OutOfMemory) };
        Ok(Self(heap))
    }

    /// The source whose head merges first.
    pub(crate) fn first(&self) -> Option<usize> {
        self.0.first().copied()
    }

    /// Adds source `index`, which has a head.
    pub(crate) fn push(&mut self, sources: &[Input<'_>], index: usize) {
        let heap = &mut self.0;
        heap.push(index);
        let mut at = heap.len() - 1;
        // Bound: each swap climbs one level until the heap is ordered or the root is reached.
        while at > 0 {
            let parent = at / 2;
            let [below, above] = heap
                .get_disjoint_mut([at, parent])
                .expect("a heap position and its parent are two positions in the heap");
            if !before(sources, *below, *above) {
                break;
            }
            mem::swap(below, above);
            at = parent;
        }
    }

    /// Removes the first source; no other source's head is compared with its own.
    pub(crate) fn pop(&mut self, sources: &[Input<'_>]) {
        let last = self.0.pop().expect("a heap pops only while it holds a source");
        if let Some(first) = self.0.first_mut() {
            *first = last;
        }
        if let Some(&first) = self.0.first() {
            let (key, block) = head(sources, first);
            sunk(&mut self.0, sources, key, block);
        }
    }

    /// Restores the heap after its first source stepped: it sinks to its next head's place, or
    /// leaves the heap if it has none.
    pub(crate) fn replace(&mut self, sources: &[Input<'_>]) {
        let first = self.0.first().expect("a heap is restored only while it holds a source");
        match sources.get(*first).and_then(Input::head) {
            Some((key, block)) => sunk(&mut self.0, sources, key, block),
            None => self.pop(sources),
        }
    }
}

/// The head of source `index`, which the heap holds only while it has one.
pub(crate) fn head<'input>(sources: &'input [Input<'_>], index: usize) -> (&'input [u8], u32) {
    sources.get(index).and_then(Input::head).expect("a heap entry is a source with a head")
}

/// Whether source `first`'s head merges before source `second`'s.
fn before(sources: &[Input<'_>], first: usize, second: usize) -> bool {
    let (key, block) = head(sources, second);
    precedes(sources, first, key, block, second)
}

/// Whether source `first`'s head merges before the head `key` at `block` of source `second`, as
/// [`before`].
fn precedes(sources: &[Input<'_>], first: usize, key: &[u8], block: u32, second: usize) -> bool {
    let left = head(sources, first);
    // reason: a fenced source opens before any version of its first key is handed, so its own
    // versions of that key merge with theirs; a version's block alone cannot order it first,
    // since a version may be written at the last block a number holds.
    match left.0.cmp(key) {
        core::cmp::Ordering::Less => true,
        core::cmp::Ordering::Greater => false,
        core::cmp::Ordering::Equal => {
            (fenced(sources, first), left.1, first) > (fenced(sources, second), block, second)
        }
    }
}

fn fenced(sources: &[Input<'_>], index: usize) -> bool {
    sources.get(index).is_some_and(Input::fenced)
}

/// Sinks the heap's first source, whose head is `key` at `block`, below every source that merges
/// before it.
fn sunk(heap: &mut [usize], sources: &[Input<'_>], key: &[u8], block: u32) {
    let &sinking = heap.first().expect("a heap sinks only while it holds a source");
    let mut at = 0;
    // Bound: each swap descends to the lesser child, stopping at heap order or a leaf.
    loop {
        let (left, right) = ((2 * at).max(1), 2 * at + 1);
        let Some(&left_source) = heap.get(left) else { return };
        let (least, least_source) = match heap.get(right) {
            Some(&right_source) if left < right && before(sources, right_source, left_source) => {
                (right, right_source)
            }
            Some(_) | None => (left, left_source),
        };
        if !precedes(sources, least_source, key, block, sinking) {
            return;
        }
        let [here, below] = heap
            .get_disjoint_mut([at, least])
            .expect("a heap position and its child are two positions in the heap");
        mem::swap(here, below);
        at = least;
    }
}
