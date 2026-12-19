//! The points of the SQL engine that its tests observe. Production code reaches them through
//! [`count`] and [`reach`]; outside the tests their bodies are empty.

use datafusion::execution::config::SessionConfig;

/// A point of this crate that the tests observe. A variant carries what the hook at that point
/// inspects.
#[derive(Clone, Copy)]
pub(crate) enum Site<'at> {
    /// A complete request written to the node.
    Request { socket: &'at std::os::unix::net::UnixStream },
    /// A statement about to capture its history.
    BeforeHistory {
        /// The session that plans the statement.
        config: &'at SessionConfig,
    },
    /// An envelope declaration read from this store.
    BodyRead { store: &'at shukuzo_store::Store },
    /// An outer declaration read for a wire decoder.
    OuterRead { store: &'at shukuzo_store::Store },
    /// A function whose declaration is being resolved.
    Resolve { control: &'at crate::session::control::StatementControl },
    /// A forward pass over a block's events value.
    EventsPassed {
        /// The value the pass decodes.
        value: &'at &'at [u8],
    },
}

impl core::fmt::Debug for Site<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Request { socket } => f.debug_tuple("Request").field(socket).finish(),
            Self::BeforeHistory { config } => f
                .debug_struct("BeforeHistory")
                .field("config", &core::ptr::from_ref(*config))
                .finish(),
            Self::BodyRead { store } => {
                f.debug_tuple("BodyRead").field(&core::ptr::from_ref(*store)).finish()
            }
            Self::OuterRead { store } => {
                f.debug_tuple("OuterRead").field(&core::ptr::from_ref(*store)).finish()
            }
            Self::Resolve { control } => {
                f.debug_tuple("Resolve").field(&core::ptr::from_ref(*control)).finish()
            }
            Self::EventsPassed { value } => {
                f.debug_struct("EventsPassed").field("bytes", &value.len()).finish()
            }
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
