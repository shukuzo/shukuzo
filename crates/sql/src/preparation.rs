use core::ops::RangeInclusive;
use parking_lot::Mutex;
use shukuzo_store::code;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{ReadView, StoreError};
use sp_core::traits::CallContext;
use std::sync::Arc;

/// One statement's runtime sources over `0..=head`, read from a capture that ends with `new`; a
/// runtime is selected only for the runs a statement reads.
pub(crate) struct Preparation {
    view: ReadView,
    finalized: Finalized,
    states: RangeInclusive<u32>,
    query: Option<Arc<shukuzo_core::memory::Budget>>,
    /// The block rows of `states`: the statement's capture's, else read on the first use.
    blocks: Mutex<Option<Arc<shukuzo_store::import::Blocks>>>,
    source: Arc<code::Capture>,
}

impl Preparation {
    /// The finalized header the capture ends with.
    pub(crate) const fn head(&self) -> &Finalized {
        &self.finalized
    }

    /// The statement's capture, shared by its readers.
    pub(crate) const fn source(&self) -> &Arc<code::Capture> {
        &self.source
    }

    pub(crate) const fn view(&self) -> &ReadView {
        &self.view
    }

    pub(crate) fn within(
        view: ReadView,
        head: &Finalized,
        states: RangeInclusive<u32>,
        query: Option<Arc<shukuzo_core::memory::Budget>>,
        blocks: Option<Arc<shukuzo_store::import::Blocks>>,
    ) -> Result<Self, StoreError> {
        let source = Arc::new(view.code_history(
            head,
            states.clone(),
            CallContext::Offchain,
            query.as_ref(),
        )?);
        Ok(Self {
            view,
            finalized: head.clone(),
            states,
            query,
            blocks: Mutex::new(blocks),
            source,
        })
    }

    /// Reuses the history capture's block rows after binding the statement's inputs.
    pub(crate) fn use_history_blocks(&self, blocks: Arc<shukuzo_store::import::Blocks>) {
        *self.blocks.lock() = Some(blocks);
    }

    /// The block rows of the statement's states.
    pub(crate) fn blocks(&self) -> Result<Arc<shukuzo_store::import::Blocks>, StoreError> {
        if let Some(blocks) = &*self.blocks.lock() {
            return Ok(Arc::clone(blocks));
        }
        let blocks = Arc::new(self.view.blocks(
            &self.finalized,
            self.states.clone(),
            self.query.as_ref(),
        )?);
        Ok(Arc::clone(self.blocks.lock().get_or_insert(blocks)))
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
    use super::*;

    impl Preparation {
        pub(crate) fn new(
            store: &Arc<shukuzo_store::Store>,
            head: &Finalized,
            states: RangeInclusive<u32>,
            query: Option<Arc<shukuzo_core::memory::Budget>>,
        ) -> Result<Self, StoreError> {
            Self::within(store.read_view(), head, states, query, None)
        }
    }
}
