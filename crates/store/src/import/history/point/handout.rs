//! What a batch gathers of the rows its merge selects, out of the module's scope so a row's own
//! methods stay unambiguous.

use std::sync::Arc;

use crate::StoreError;
use crate::file::raw::{RowFacts, StorageRow};
use crate::import::history::point::page::Filling;
use crate::import::history::point::{
    FlatPosition, Handed, Input, Lent, Source, flat_key, flat_value, grow,
};
use crate::state::held::Branch;

/// What a batch admits: what its sources hold through `reserve`, and what it holds itself ahead
/// in doubling steps, so it calls the admission once per doubling, not per row, and admits at
/// most twice what it holds.
pub(crate) struct Admission<'batch, F> {
    pub reserve: &'batch mut F,
    /// The bytes admitted for what the batch itself holds.
    pub handed: &'batch mut usize,
    held: usize,
    prepaid: usize,
}

impl<'batch, F: FnMut(usize) -> Result<(), StoreError>> Admission<'batch, F> {
    pub(crate) const fn new(reserve: &'batch mut F, handed: &'batch mut usize) -> Self {
        Self { reserve, handed, held: 0, prepaid: 0 }
    }

    pub(crate) fn hold(&mut self, bytes: usize) -> Result<(), StoreError> {
        if bytes > self.prepaid {
            let ahead = bytes.max(self.held);
            (self.reserve)(ahead)?;
            *self.handed += ahead;
            self.prepaid += ahead;
        }
        self.prepaid -= bytes;
        self.held += bytes;
        Ok(())
    }
}

/// What a batch gathers of the rows its merge selects.
pub(crate) trait Handout {
    /// Takes the head of source `index`, `length` bytes as that source counts them, and returns
    /// the bytes the batch's byte limit counts.
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        input: &mut Input<'_>,
        index: usize,
        length: usize,
        lent: &mut Lent,
        admission: &mut Admission<'_, F>,
    ) -> Result<usize, StoreError>;
    /// The last key taken.
    fn last_key<'key>(&'key self, branch: &'key Branch) -> Option<&'key [u8]>;
}

impl<R: StorageRow> Handout for Vec<Handed<R>> {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        input: &mut Input<'_>,
        index: usize,
        length: usize,
        lent: &mut Lent,
        admission: &mut Admission<'_, F>,
    ) -> Result<usize, StoreError> {
        let row = match &mut input.source {
            Source::Flat(flat) => {
                let (row, _, _) = flat.take_head(admission.reserve)?;
                let row = FlatPosition { row, view: Arc::clone(&flat.view) };
                Handed::Flat { row, bytes: length }
            }
            Source::Held(held) => {
                Handed::Held { place: held.take_place(length, admission.reserve)?, bytes: length }
            }
            Source::Keys(keys) => {
                let (run, _, _) = keys.head.take().expect("a merge source holds a row");
                Handed::Walked { source: index, run }
            }
            Source::Indexed(indexed) => {
                Handed::Row(indexed.take(&mut lent.decoding, admission.reserve)?)
            }
            // reason: the merge opens a fenced source before its first key can win.
            Source::Fenced(_) => unreachable!("a merge takes an opened source"),
        };
        let bytes = row.bytes();
        admission.hold(3 * size_of::<Handed<R>>() + row.capacity(self.last()))?;
        self.push(row);
        Ok(bytes)
    }

    fn last_key<'key>(&'key self, branch: &'key Branch) -> Option<&'key [u8]> {
        self.last().map(|row| row.key(branch))
    }
}

impl Handout for Filling {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        input: &mut Input<'_>,
        _: usize,
        _: usize,
        lent: &mut Lent,
        admission: &mut Admission<'_, F>,
    ) -> Result<usize, StoreError> {
        match &mut input.source {
            Source::Flat(flat) => {
                let (row, written, _) = flat.take_head(admission.reserve)?;
                let (key, head) = (flat_key(&row), flat_value(&row));
                if !self.columns.values {
                    return self.push(key, written, Some(&[]));
                }
                let value = crate::state::flat::held(&head, || flat.out(key, admission.reserve()))?;
                self.push(key, written, Some(value.get().bytes))
            }
            Source::Held(held) => {
                let (key, place) = held.served().expect("a merge source holds a row");
                let value = crate::generation::value(held.branch.changes(place), place.item());
                let value = value.map(|value| value.bytes);
                let bytes = self.push(key, place.number(), value)?;
                held.release();
                Ok(bytes)
            }
            Source::Keys(keys) => {
                let (run, block, payload) = keys.head.take().expect("a merge source holds a row");
                // reason: a deletion's native payload is its one tag byte.
                let present = payload != 1;
                if keys.snapshot && present && block != 0 {
                    self.page.seeded = self.page.seeded.max(Some(block));
                }
                if !present || !self.columns.values {
                    let value = if present { Some([].as_slice()) } else { None };
                    return self.push(run.key(), block, value);
                }
                grow(&mut keys.capacity, payload, admission.reserve)?;
                let value =
                    keys.pages.walked_position(&mut lent.decoding, &run, &mut lent.spare)?;
                let bytes = value.as_ref().map(|value| value.value().bytes);
                let bytes = self.push(run.key(), block, bytes)?;
                if let Some(value) = value {
                    value.recycle(&mut lent.spare);
                }
                Ok(bytes)
            }
            Source::Indexed(indexed) => {
                let row: crate::file::Row = indexed.take(&mut lent.decoding, admission.reserve)?;
                let value = crate::file::storage(row.payload())?.map(|value| value.bytes);
                self.push(row.key(), row.block, value)
            }
            // reason: the merge opens a fenced source before its first key can win.
            Source::Fenced(_) => unreachable!("a merge takes an opened source"),
        }
    }

    fn last_key<'key>(&'key self, _: &'key Branch) -> Option<&'key [u8]> {
        self.page.after.as_deref()
    }
}

impl<R: StorageRow> Handed<R> {
    /// The key the batch groups it under.
    pub(crate) fn key<'key>(&'key self, branch: &'key Branch) -> &'key [u8] {
        match self {
            Self::Row(row) => RowFacts::key(row),
            Self::Flat { row, bytes: _ } => row.key(),
            Self::Held { place, bytes: _ } => branch.changes(*place).storage_key(place.item()),
            Self::Walked { source: _, run } => run.key(),
        }
    }

    /// The bytes the batch's byte limit counts.
    fn bytes(&self) -> usize {
        match self {
            Self::Row(row) => RowFacts::bytes(row),
            Self::Flat { row: _, bytes } | Self::Held { place: _, bytes } => *bytes,
            // reason: a handed run chose a version.
            Self::Walked { source: _, run } => {
                run.key().len() + run.chosen().expect("a head has a chosen version").1
            }
        }
    }

    /// The bytes it holds beyond itself, those it shares with `previous` counted there.
    fn capacity(&self, previous: Option<&Self>) -> usize {
        match self {
            Self::Row(row) => RowFacts::capacity(row),
            Self::Flat { row: _, bytes: _ } | Self::Held { place: _, bytes: _ } => 0,
            Self::Walked { source: _, run } => run.workspace(match previous {
                Some(Self::Walked { source: _, run: earlier }) => Some(earlier),
                Some(
                    Self::Row(_)
                    | Self::Flat { row: _, bytes: _ }
                    | Self::Held { place: _, bytes: _ },
                )
                | None => None,
            }),
        }
    }
}
