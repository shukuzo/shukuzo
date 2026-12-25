//! What a batch gathers of the rows its merge selects, out of the module's scope so a row's own
//! methods stay unambiguous.

use std::sync::Arc;

use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::file::raw::{RowFacts, StorageRow};
use crate::import::history::point::page::Filling;
use crate::import::history::point::{self, EntryKey, FlatPosition, Handed, Input, Lent, Source};
use crate::state::flat::Kept;
use crate::state::held::Branch;
use crate::store::Committed;

/// What a batch admits: what its sources hold through `reserve`, and what it holds itself ahead
/// in doubling steps, so it calls the admission once per doubling, not per row, and admits at
/// most twice what it holds.
pub(crate) struct Admission<'batch, F> {
    reserve: &'batch mut F,
    /// The bytes admitted for what the batch itself holds.
    handed: &'batch mut usize,
    held: usize,
    prepaid: usize,
}

impl<'batch, F: FnMut(usize) -> Result<(), StoreError>> Admission<'batch, F> {
    pub(crate) const fn new(reserve: &'batch mut F, handed: &'batch mut usize) -> Self {
        Self { reserve, handed, held: 0, prepaid: 0 }
    }

    /// What the batch's sources admit through.
    pub(crate) const fn reserve(&mut self) -> &mut F {
        self.reserve
    }

    /// Admits `bytes` the batch holds.
    pub(crate) fn admit(&mut self, bytes: usize) -> Result<(), StoreError> {
        (self.reserve)(bytes)?;
        *self.handed += bytes;
        Ok(())
    }

    /// Admits `bytes` the batch holds, ahead of those it will.
    pub(crate) fn hold(&mut self, bytes: usize) -> Result<(), StoreError> {
        if bytes > self.prepaid {
            let ahead = bytes.max(self.held);
            self.admit(ahead)?;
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
                let (row, _, _) = flat.take_head(admission.reserve())?;
                let row = FlatPosition { row, view: Arc::clone(&flat.view) };
                Handed::Flat { row, bytes: length }
            }
            Source::Held(held) => {
                Handed::Held { place: held.take_place(length, admission.reserve())?, bytes: length }
            }
            Source::Keys(keys) => {
                let (run, _, _) = keys.head.take().expect("a merge source holds a row");
                Handed::Walked { source: index, run }
            }
            Source::Indexed(indexed) => {
                Handed::Row(indexed.take(&mut lent.decoding, admission.reserve())?)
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
                let (row, written, _) = flat.take_head(admission.reserve())?;
                let (key, head) = (point::flat_key(&row), point::flat_value(&row));
                if !self.columns.values {
                    return self.push(key, written, Some(&[]));
                }
                let value = crate::state::flat::held(&head, || flat.out(key, admission.reserve()))?;
                self.push(key, written, Some(value.get().bytes), admission)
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
                point::grow(&mut keys.capacity, payload, admission.reserve())?;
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
                let row: crate::file::Row =
                    indexed.take(&mut lent.decoding, admission.reserve())?;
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

/// How the writes after the flat state's block change the number of its live keys.
pub(crate) struct Moved<'read> {
    pub tables: &'read Committed,
    pub entry: &'read Entry,
    /// What a flat lookup admits.
    pub admit: Charge,
    pub live: i64,
    pub last: Vec<u8>,
    /// The bytes admitted for the last key.
    pub capacity: usize,
}

impl Handout for Moved<'_> {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        input: &mut Input<'_>,
        _: usize,
        _: usize,
        _: &mut Lent,
        admission: &mut Admission<'_, F>,
    ) -> Result<usize, StoreError> {
        let (key, _) = input.head().expect("a merge source holds a row");
        point::grow(&mut self.capacity, key.len(), admission.reserve())?;
        self.last.clear();
        self.last.extend_from_slice(key);
        let present = match &mut input.source {
            Source::Held(held) => {
                let (_, place) = held.served().expect("a merge source holds a row");
                let value = crate::generation::value(held.branch.changes(place), place.item());
                let present = value.is_some();
                held.release();
                present
            }
            Source::Indexed(indexed) => {
                let selected = indexed.head.take().expect("a merge source holds a row");
                // reason: a deletion's native payload is its one tag byte.
                selected.payload() != 1
            }
            Source::Flat(_) | Source::Keys(_) | Source::Fenced(_) => {
                unreachable!("the writes after the flat state are held or indexed")
            }
        };
        let written = EntryKey { entry: self.entry, key: &self.last };
        let before = point::flat::<Kept>(self.tables, &written, &mut self.admit)?;
        self.live += i64::from(present) - i64::from(matches!(before, Some(Kept::Head(_))));
        Ok(0)
    }

    fn last_key<'key>(&'key self, _: &'key Branch) -> Option<&'key [u8]> {
        Some(&self.last)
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
