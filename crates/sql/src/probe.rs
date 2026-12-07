//! The points of the SQL engine that its tests observe. Production code reaches them through
//! [`count`] and [`reach`]; outside the tests their bodies are empty.

use datafusion::execution::SessionState;

/// A point of this crate that the tests observe. A variant carries what the hook at that point
/// inspects.
#[derive(Clone, Copy)]
pub(crate) enum Site<'at> {
    /// A statement between its code capture and its history capture.
    BeforeHistory {
        /// The session that plans the statement.
        state: &'at SessionState,
        /// The statement, which holds its code capture.
        statement: &'at crate::tables::Statement,
    },
    /// A capture of the store's code history for a statement.
    Captured,
}

impl core::fmt::Debug for Site<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::BeforeHistory { state, statement } => f
                .debug_struct("BeforeHistory")
                .field("state", &core::ptr::from_ref(*state))
                .field("statement", &core::ptr::from_ref(*statement))
                .finish(),
            Self::Captured => f.write_str("Captured"),
        }
    }
}

/// Adds `amount` to the count of `site`, for the tests that prove how many a statement takes.
pub(crate) fn count(site: Site<'_>, amount: usize) {
    cfg_select! {
        test => tests::count(site, amount),
        _ => {
            let _ = (site, amount);
        }
    }
}

/// Runs the hook a test set for `site`, for the tests that act at a named point.
pub(crate) fn reach(site: Site<'_>) {
    cfg_select! {
        test => tests::reach(site),
        _ => {
            let _ = site;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
