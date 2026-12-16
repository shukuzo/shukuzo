use core::ops::RangeInclusive;
use std::sync::Arc;

use shukuzo_store::finality::Finalized;
use shukuzo_store::{ReadView, StoreError, code};
use sp_core::traits::CallContext;

/// The runtime sources a statement captures over `0..=head` for its scans of `runtimes`.
pub(crate) struct Preparation {
    view: ReadView,
    finalized: Finalized,
    source: Arc<code::Capture>,
}

impl Preparation {
    pub(crate) fn within(
        view: ReadView,
        head: &Finalized,
        states: RangeInclusive<u32>,
        query: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Self, StoreError> {
        let source = view.code_history(head, states, CallContext::Offchain, query)?;
        Ok(Self { view, finalized: head.clone(), source: Arc::new(source) })
    }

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
