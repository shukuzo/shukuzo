use crate::error::external;
use crate::history;
use crate::lookup::{self, Prepared};
use crate::tables::Statement;
use core::ops::RangeInclusive;
use datafusion::common::{Result, ScalarValue};
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::Occurrence;

/// A signer's runs over `blocks`, one per runtime: the postings of its index where the index
/// covers the run, and none where the index does not cover it.
pub(crate) fn postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    literal: &ScalarValue,
    runs: &[shukuzo_store::code::declared::Run],
) -> Result<Vec<(RangeInclusive<u32>, Option<Prepared>)>> {
    let history = statement.captured();
    let entry = Entry::Index(shukuzo_core::schema::declaration::account_path());
    let mut signed = Vec::new();
    let mut charge = history::charge(&history, 0).map_err(external("signed_account"))?;
    charge.reserve(&mut signed, runs.len()).map_err(lookup::memory)?;
    for run in runs {
        let span =
            (*blocks.start()).max(*run.blocks.start())..=(*blocks.end()).min(*run.blocks.end());
        let indexed = history
            .lookup_runs(&entry, span.clone())
            .next()
            .is_some_and(|(range, indexed)| indexed && range == span);
        let postings = if indexed {
            Some(Prepared::new(
                statement,
                entry.clone(),
                Occurrence::Signers,
                literal,
                span.clone(),
            )?)
        } else {
            None
        };
        signed.push((span, postings));
    }
    Ok(signed)
}
