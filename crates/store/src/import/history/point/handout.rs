//! What a batch holds per key it returns, out of the module's scope so a row's own methods stay
//! unambiguous.

use std::sync::Arc;

use crate::StoreError;
use crate::file::raw::paged::Decoding;
use crate::file::raw::{RowFacts, StorageRow};
use crate::import::history::point::{FlatPosition, Handed, Input, Source};
use crate::state::held::Branch;

/// What a batch holds per key it returns.
pub(crate) trait Handout<R: StorageRow>: Sized {
    /// The winner of source `index`, which the merge just chose.
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        index: usize,
        bytes: usize,
        decoding: &mut Decoding,
        reserve: &mut F,
    ) -> Result<Self, StoreError>;
    /// The key the batch groups it under.
    fn key<'key>(&'key self, _: &'key Branch) -> &'key [u8];
    /// The bytes the batch's byte limit counts.
    fn bytes(&self) -> usize;
    /// The bytes it holds beyond itself, those it shares with `previous` counted there.
    fn capacity(&self, previous: Option<&Self>) -> usize;
}

impl Handout<Self> for crate::file::Row {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        _: usize,
        _: usize,
        decoding: &mut Decoding,
        reserve: &mut F,
    ) -> Result<Self, StoreError> {
        input.take(decoding, reserve)
    }
    fn key<'key>(&'key self, _: &'key Branch) -> &'key [u8] {
        RowFacts::key(self)
    }
    fn bytes(&self) -> usize {
        RowFacts::bytes(self)
    }
    fn capacity(&self, _: Option<&Self>) -> usize {
        RowFacts::capacity(self)
    }
}

impl Handout<Self> for crate::file::raw::KeyRow {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        _: usize,
        _: usize,
        decoding: &mut Decoding,
        reserve: &mut F,
    ) -> Result<Self, StoreError> {
        input.take(decoding, reserve)
    }
    fn key<'key>(&'key self, _: &'key Branch) -> &'key [u8] {
        RowFacts::key(self)
    }
    fn bytes(&self) -> usize {
        RowFacts::bytes(self)
    }
    fn capacity(&self, _: Option<&Self>) -> usize {
        RowFacts::capacity(self)
    }
}

impl<R: StorageRow> Handout<R> for Handed<R> {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        index: usize,
        bytes: usize,
        decoding: &mut Decoding,
        reserve: &mut F,
    ) -> Result<Self, StoreError> {
        match &mut input.source {
            Source::Flat(flat) => {
                let (row, _, _) = flat.take_head(reserve)?;
                Ok(Self::Flat { row: FlatPosition { row, view: Arc::clone(&flat.view) }, bytes })
            }
            Source::Held(held) => {
                let place = held.take_place(bytes, reserve)?;
                Ok(Self::Held { place, bytes })
            }
            Source::Keys(keys) => {
                let (run, _, _) = keys.head.take().expect("a merge source holds a row");
                Ok(Self::Walked { source: index, run })
            }
            Source::Fenced(_) | Source::Indexed(_) => Ok(Self::Row(input.take(decoding, reserve)?)),
        }
    }
    fn key<'key>(&'key self, branch: &'key Branch) -> &'key [u8] {
        match self {
            Self::Row(row) => RowFacts::key(row),
            Self::Flat { row, bytes: _ } => row.key(),
            Self::Held { place, bytes: _ } => branch.changes(*place).storage_key(place.item()),
            Self::Walked { source: _, run } => run.key(),
        }
    }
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
