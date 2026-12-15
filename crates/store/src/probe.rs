//! The points of the store that its tests pause at. Production code reaches them through
//! [`reach`]; outside the tests its body is empty.

/// A point of this crate that the tests observe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Site {
    /// A point read that selected a file source, after it released the publication and before it
    /// reads the file.
    Detached,
    /// A pin that holds its lease and has not yet taken writing.
    PinLeased,
    /// A prune about to publish.
    PrunePublishing,
    /// A prune between its selection and its transaction.
    PruneSelected,
    /// A point read that captured its publication's tables, before it reads them.
    TablesCaptured,
}

/// Runs the hooks a test set for `site`, for the tests that run another thread at a named point.
pub(crate) fn reach(site: Site) {
    cfg_select! {
        test => tests::reach(site),
        _ => {
            let _ = site;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
