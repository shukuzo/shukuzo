use crate::error::SqlError;
use core::ops::RangeInclusive;
use parking_lot::Mutex;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::code::Run;
use shukuzo_store::finality::Finalized;
use shukuzo_store::runtime::Metadata;
use shukuzo_store::{Store, StoreError, code, schema};
use sp_core::traits::CallContext;
use std::sync::Arc;

/// Counts one capture, for the tests that prove how many a statement takes.
fn captured() {
    cfg_select! {
        test => tests::CAPTURES.set(tests::CAPTURES.get() + 1),
        _ => {}
    }
}

/// One statement's runtime sources over `0..=head`, read from a capture that ends with `new`; a
/// runtime is selected only for the runs a statement reads.
pub(crate) struct Preparation {
    store: Arc<Store>,
    head: u32,
    finalized: Finalized,
    states: RangeInclusive<u32>,
    query: Option<Arc<shukuzo_core::memory::Budget>>,
    /// The block rows of `states`: the statement's capture's, else read on the first use.
    blocks: Mutex<Option<Arc<shukuzo_store::import::Blocks>>>,
    source: Arc<code::Capture>,
}

impl Preparation {
    /// The block the capture ends with.
    pub(crate) const fn head(&self) -> u32 {
        self.head
    }

    /// The statement's capture, shared by its readers.
    pub(crate) const fn source(&self) -> &Arc<code::Capture> {
        &self.source
    }

    pub(crate) fn new(
        store: &Arc<Store>,
        head: &Finalized,
        states: RangeInclusive<u32>,
        query: Option<Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Self, StoreError> {
        Self::prepare(store, head, states, query, None)
    }

    pub(crate) fn captured(
        store: &Arc<Store>,
        head: &Finalized,
        states: RangeInclusive<u32>,
        blocks: Arc<shukuzo_store::import::Blocks>,
    ) -> Result<Self, StoreError> {
        let query = blocks.budget().cloned();
        Self::prepare(store, head, states, query, Some(blocks))
    }

    fn prepare(
        store: &Arc<Store>,
        head: &Finalized,
        states: RangeInclusive<u32>,
        query: Option<Arc<shukuzo_core::memory::Budget>>,
        blocks: Option<Arc<shukuzo_store::import::Blocks>>,
    ) -> Result<Self, StoreError> {
        captured();
        let source = Arc::new(store.code_history(
            head,
            states.clone(),
            CallContext::Offchain,
            query.as_ref(),
        )?);
        Ok(Self {
            store: Arc::clone(store),
            head: head.header().number,
            finalized: head.clone(),
            states,
            query,
            blocks: Mutex::new(blocks),
            source,
        })
    }

    /// The block rows of the statement's states.
    pub(crate) fn blocks(&self) -> Result<Arc<shukuzo_store::import::Blocks>, StoreError> {
        if let Some(blocks) = &*self.blocks.lock() {
            return Ok(Arc::clone(blocks));
        }
        let blocks = Arc::new(self.store.blocks(
            &self.finalized,
            self.states.clone(),
            self.query.as_ref(),
        )?);
        Ok(Arc::clone(self.blocks.lock().get_or_insert(blocks)))
    }

    pub(crate) fn read(
        &self,
        blocks: RangeInclusive<u32>,
    ) -> Result<impl DoubleEndedIterator<Item = RangeInclusive<u32>>, SqlError> {
        if blocks.is_empty() {
            return Err(SqlError::InvalidRange);
        }
        let head = self.head;
        if *blocks.end() > head {
            return Err(SqlError::MissingHistory { head });
        }
        Ok(self.source.sources().filter_map(move |(range, _)| overlap(range, &blocks)))
    }

    /// The runtime each run of `states` selects under `context`, coalesced as `code::prepare`
    /// coalesces them.
    pub(crate) fn selected<T, Row: FnMut(Run) -> Option<T>>(
        &self,
        states: RangeInclusive<u32>,
        context: CallContext,
        row: Row,
    ) -> Result<(Vec<T>, Charge), StoreError> {
        let mut charge = self.source.charge()?;
        let runs = code::project(
            self.source.sources().filter_map(|(range, source)| {
                overlap(range, &states).map(|common| (common, source))
            }),
            context,
            &mut charge,
            row,
        )?;
        Ok((runs, charge))
    }

    /// The typed runs of `blocks`: each run's source state and context (see `code::typing`).
    pub(crate) fn typed(
        &self,
        blocks: RangeInclusive<u32>,
    ) -> Result<impl DoubleEndedIterator<Item = (RangeInclusive<u32>, u32, CallContext)>, SqlError>
    {
        let runs = self.read(code::parents(&blocks))?;
        Ok(code::typing(runs.map(|run| (run, ())), &blocks).map(|typed| {
            (typed.blocks.clone(), code::state(*typed.blocks.start()).0, typed.context)
        }))
    }

    /// [`Self::typed`] for `entry`: Extrinsics have no genesis body.
    pub(crate) fn entry(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
    ) -> Result<impl DoubleEndedIterator<Item = (RangeInclusive<u32>, u32, CallContext)>, SqlError>
    {
        let extrinsics = *entry == Entry::Extrinsics;
        Ok(self
            .typed(blocks)?
            .filter(move |(_, _, context)| !extrinsics || *context == CallContext::Onchain))
    }

    pub(crate) fn declaration(
        &self,
        entry: &Entry,
        state: u32,
        context: CallContext,
    ) -> Result<schema::Declaration, StoreError> {
        Ok(match self.metadata(state, context)? {
            None => schema::Declaration::Unavailable(state),
            Some(metadata) => match self.store.storage(&metadata, entry)? {
                Some(storage) => schema::Declaration::Storage(storage),
                None => schema::Declaration::Absent,
            },
        })
    }

    /// `schema::compatible` over the declarations of `entry` in `runs`, in their order.
    pub(crate) fn compatible(
        &self,
        entry: &Entry,
        selected: Arc<schema::Storage>,
        runs: impl IntoIterator<Item = (RangeInclusive<u32>, u32, CallContext)>,
        mode: schema::Ranges,
    ) -> Result<(Arc<schema::Storage>, Vec<RangeInclusive<u32>>), StoreError> {
        schema::compatible(
            selected,
            runs.into_iter().map(|(range, state, context)| {
                self.declaration(entry, state, context).map(|declaration| (range, declaration))
            }),
            mode,
        )
    }

    pub(crate) fn metadata(
        &self,
        block: u32,
        context: CallContext,
    ) -> Result<Option<Metadata>, StoreError> {
        let Some((_, Some(source))) =
            self.source.sources().find(|(range, _)| range.contains(&block))
        else {
            return Ok(None);
        };
        source.prepare(context)?.map(|selected| selected.code().metadata()).transpose()
    }
}

/// The blocks that `range` and `within` have in common, or `None` when they share none.
pub(crate) fn overlap(
    range: RangeInclusive<u32>,
    within: &RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let first = (*range.start()).max(*within.start());
    let last = (*range.end()).min(*within.end());
    if first <= last { Some(first..=last) } else { None }
}

#[cfg(test)]
pub(crate) mod tests {

    std::thread_local! {
        #[expect(
            clippy::disallowed_types,
            reason = "the count of captures is read and written by the one test thread"
        )]
        pub(crate) static CAPTURES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    }
}
