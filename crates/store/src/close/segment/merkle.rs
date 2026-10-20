use crate::StoreError;
use crate::changes::Changes;
use crate::close::segment::{self, Row};
use redb::{AccessGuard, ReadOnlyTable, ReadableTable as _, StorageError, Table};
use shukuzo_core::merkle::{Element, Entry, Key, StorageBytes, closest_descendant, validate_depth};
use std::sync::Arc;
use trie_db::NibbleSlice;

pub(crate) fn parent(
    table: &ReadOnlyTable<&'static [u8], crate::state::MerkleBytes>,
) -> Result<impl Iterator<Item = Result<Element, StoreError>>, StoreError> {
    Ok(table.iter()?.map(element))
}

/// One row of the merkle table as its iterator yields it.
type MerkleEntry<'guard> = Result<
    (AccessGuard<'guard, &'static [u8]>, AccessGuard<'guard, crate::state::MerkleBytes>),
    StorageError,
>;

fn element(row: MerkleEntry<'_>) -> Result<Element, StoreError> {
    let (key, value) = row?;
    element_of(key.value(), &value.value())
}

/// The Merkle element of a stored key and its value with its `hashed` fact.
fn element_of(key: &[u8], value: &StorageBytes<&[u8]>) -> Result<Element, StoreError> {
    Ok(Element::new(Entry::of(key).into_owned(), value.into_owned())?)
}

cfg_select! {
    test => {
        /// A live parent row, counted while it lives for the tests that bound how many rows a
        /// close holds.
        type Counted = crate::tests::merkle::Row;
    }
    _ => {
        /// A live parent row.
        type Counted = ();
    }
}

pub(crate) struct Parent {
    element: Element,
    depth: usize,
    _row: Counted,
}

impl Parent {
    pub(crate) fn element(&self) -> &Element {
        &self.element
    }
}

/// Counts one live row until the returned guard drops.
fn counted() -> Counted {
    cfg_select! {
        test => crate::tests::merkle::row(),
        _ => {}
    }
}

fn depth(key: &[u8], left: Option<&[u8]>, right: Option<&[u8]>) -> usize {
    left.into_iter()
        .chain(right)
        .map(|neighbor| 1 + NibbleSlice::new(key).common_prefix(&NibbleSlice::new(neighbor)))
        .fold(0, usize::max)
}

pub(crate) fn positions(
    parent: impl Iterator<Item = Result<Element, StoreError>>,
) -> impl Iterator<Item = Result<Parent, StoreError>> {
    let mut parent = parent.map(|row| row.map(|element| (element, counted()))).peekable();
    let mut left: Option<Vec<u8>> = None;
    core::iter::from_fn(move || {
        let (element, row) = match parent.next()? {
            Ok(counted) => counted,
            Err(error) => return Some(Err(error)),
        };
        let right = match parent.peek() {
            Some(Ok((next, _))) => Some(next.key()),
            Some(Err(_)) => {
                let Some(Err(error)) = parent.next() else {
                    unreachable!("the row just peeked is an error")
                };
                return Some(Err(error));
            }
            None => None,
        };
        let depth = depth(element.key(), left.as_deref(), right);
        if let Err(error) = validate_depth(&element, depth) {
            return Some(Err(StoreError::from(error)));
        }
        left = Some(Vec::from(element.key()));
        Some(Ok(Parent { element, depth, _row: row }))
    })
}

/// An element the apply writes, with the depth its value was computed at and the parent element
/// at its key.
struct Pending {
    /// The element.
    element: Element,
    /// The depth its value was computed at.
    from: usize,
    /// The parent element at its key, when the parent state held one.
    previous: Option<Parent>,
}

fn record(
    output: &mut Table<'_, &'static [u8], crate::state::MerkleBytes>,
    entry: Pending,
    depth: usize,
) -> Result<(), StoreError> {
    let Pending { mut element, from, previous } = entry;
    if from == depth
        && previous
            .as_ref()
            .is_some_and(|previous| previous.depth == depth && previous.element == element)
    {
        return Ok(());
    }
    if from != depth && !matches!(Entry::of(element.key()), Key::Short(_)) {
        let (bytes, _) = closest_descendant(element.key(), from, depth, element.value().bytes)?;
        element = Element::new(Entry::of(element.key()).into_owned(), StorageBytes::inline(bytes))?;
    }
    validate_depth(&element, depth)?;
    if previous.as_ref().is_none_or(|previous| previous.element != element) {
        let _ = output.insert(element.key(), element.value())?;
    }
    Ok(())
}

/// Holds `next` as the pending element and records the one it replaces, whose right neighbor
/// `next` is.
fn accept(
    pending: &mut Option<Pending>,
    left: &mut Option<Vec<u8>>,
    next: Pending,
    output: &mut Table<'_, &'static [u8], crate::state::MerkleBytes>,
) -> Result<(), StoreError> {
    if let Some(previous) = pending.replace(next) {
        let right = pending.as_ref().map(|current| current.element.key());
        let depth = depth(previous.element.key(), left.as_deref(), right);
        let key = Vec::from(previous.element.key());
        record(output, previous, depth)?;
        *left = Some(key);
    }
    Ok(())
}

pub(crate) fn apply(
    table: &ReadOnlyTable<&'static [u8], crate::state::MerkleBytes>,
    blocks: &[Arc<Changes>],
    output: &mut Table<'_, &'static [u8], crate::state::MerkleBytes>,
) -> Result<(), StoreError> {
    let mut changes = segment::merkle_rows(blocks).peekable();
    let changes = core::iter::from_fn(move || {
        loop {
            let row = changes.next()?;
            if changes.peek().is_none_or(|next| next.key != row.key) {
                return Some(row);
            }
        }
    });
    let mut changes = changes.peekable();
    let mut pending = None;
    let mut left: Option<Vec<u8>> = None;
    for old in positions(parent(table)?) {
        let old = old?;
        while let Some(Row { key, value, block: _ }) =
            changes.next_if(|row| row.key < old.element.key())
        {
            if let Some(value) = value {
                let element = element_of(key, &value)?;
                let next = Pending { element, from: key.len() * 2, previous: None };
                accept(&mut pending, &mut left, next, output)?;
            }
        }
        if let Some(Row { key, value, block: _ }) =
            changes.next_if(|row| row.key == old.element.key())
        {
            match value {
                Some(value) => {
                    let element = element_of(key, &value)?;
                    let next = Pending { element, from: key.len() * 2, previous: Some(old) };
                    accept(&mut pending, &mut left, next, output)?;
                }
                None => {
                    let _ = output.remove(key)?;
                }
            }
        } else {
            let next =
                Pending { element: old.element.clone(), from: old.depth, previous: Some(old) };
            accept(&mut pending, &mut left, next, output)?;
        }
    }
    for Row { key, value, block: _ } in changes {
        if let Some(value) = value {
            let element = element_of(key, &value)?;
            let next = Pending { element, from: key.len() * 2, previous: None };
            accept(&mut pending, &mut left, next, output)?;
        }
    }
    if let Some(last) = pending {
        let depth = depth(last.element.key(), left.as_deref(), None);
        record(output, last, depth)?;
    }
    Ok(())
}
