use super::Site;

/// Adds `amount` to the count of `site` on this thread, then runs its hook.
pub(crate) fn count(site: Site<'_>, amount: usize) {
    match site {
        Site::Captured => {
            crate::preparation::tests::CAPTURES
                .set(crate::preparation::tests::CAPTURES.get() + amount);
        }
        Site::BeforeHistory { state: _, statement: _ } => {}
    }
    reach(site);
}

/// Runs the hook a test set for `site`.
pub(crate) fn reach(site: Site<'_>) {
    match site {
        Site::BeforeHistory { state, statement } => {
            crate::tables::tests::before_history(state, statement);
        }
        Site::Captured => {}
    }
}
