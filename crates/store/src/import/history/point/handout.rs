use crate::StoreError;
use crate::file::Row;
use crate::file::raw::{KeyRow, RowFacts, StorageRow};
use crate::import::history::point::{Handed, Input, Source};

/// What a batch holds per key it returns.
pub(crate) trait Handout<R: StorageRow>: Sized {
    /// The winner of source `index`, which the merge just chose.
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        index: usize,
        reserve: &mut F,
    ) -> Result<Self, StoreError>;
    /// The key the batch groups it under.
    fn key(&self) -> &[u8];
    /// The bytes the batch's byte limit counts.
    fn bytes(&self) -> usize;
    /// The bytes it holds beyond itself, those it shares with `previous` counted there.
    fn capacity(&self, previous: Option<&Self>) -> usize;
}

impl Handout<Self> for Row {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        _: usize,
        reserve: &mut F,
    ) -> Result<Self, StoreError> {
        input.take(reserve)
    }
    fn key(&self) -> &[u8] {
        RowFacts::key(self)
    }
    fn bytes(&self) -> usize {
        RowFacts::bytes(self)
    }
    fn capacity(&self, _: Option<&Self>) -> usize {
        RowFacts::capacity(self)
    }
}

impl Handout<Self> for KeyRow {
    fn take<F: FnMut(usize) -> Result<(), StoreError>>(
        input: &mut Input<'_>,
        _: usize,
        reserve: &mut F,
    ) -> Result<Self, StoreError> {
        input.take(reserve)
    }
    fn key(&self) -> &[u8] {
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
        reserve: &mut F,
    ) -> Result<Self, StoreError> {
        // reason: only a Keys source's run reads its value when its key is handed out.
        let Source::Keys(keys) = &mut input.source else {
            return Ok(Self::Row(input.take(reserve)?));
        };
        // reason: the merge hands out only a source that has a head.
        Ok(Self::Walked {
            source: index,
            run: keys.head.take().expect("a merge source holds a row"),
        })
    }
    fn key(&self) -> &[u8] {
        match self {
            Self::Row(row) => RowFacts::key(row),
            Self::Walked { source: _, run } => run.key(),
        }
    }
    fn bytes(&self) -> usize {
        match self {
            Self::Row(row) => RowFacts::bytes(row),
            // reason: a handed run chose a version.
            Self::Walked { source: _, run } => {
                run.key().len() + run.chosen().expect("a head has a chosen version").1
            }
        }
    }
    fn capacity(&self, previous: Option<&Self>) -> usize {
        match self {
            Self::Row(row) => RowFacts::capacity(row),
            Self::Walked { source: _, run } => run.workspace(match previous {
                Some(Self::Walked { source: _, run: earlier }) => Some(earlier),
                Some(Self::Row(_)) | None => None,
            }),
        }
    }
}
