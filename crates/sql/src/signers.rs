use crate::error::external;
use crate::history;
use crate::lookup::{self, Prepared};
use crate::tables::Statement;
use core::ops::RangeInclusive;
use datafusion::common::{Result, ScalarValue};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::declaration::Address;
use shukuzo_store::import::Occurrence;

/// A signer's runs over `blocks`, one per runtime: the postings of its index where the runtime's
/// unique declared address path matches `signer.0`, `signer.1` is a valid SS58 address in the
/// chain's format, and the index covers the run. Non-matching paths or non-SS58 text fall through
/// to ordinary text equality without refusing.
pub(crate) fn postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    signer: &(String, ScalarValue),
    runs: &[shukuzo_store::code::declared::Run],
) -> Result<Vec<(RangeInclusive<u32>, Option<Prepared>)>> {
    let Some(format) = crate::ss58::format(statement.tables.store.chain().ss58_format()) else {
        return Ok(Vec::new());
    };
    let Some(Some(text)) = signer.1.try_as_str() else { return Ok(Vec::new()) };
    let Ok(bytes) = format.decode(text) else { return Ok(Vec::new()) };
    let literal = ScalarValue::FixedSizeBinary(32, Some(Vec::from(bytes.as_slice())));
    let history = statement.captured();
    let entry = Entry::Index(shukuzo_core::schema::declaration::account_path());
    let mut signed = Vec::new();
    let mut charge = history::charge(&history, 0).map_err(external("signers"))?;
    charge.reserve(&mut signed, runs.len()).map_err(lookup::memory)?;
    for run in runs {
        let span =
            (*blocks.start()).max(*run.blocks.start())..=(*blocks.end()).min(*run.blocks.end());
        let matches_path = run.resolution.as_ref().is_ok_and(|outcomes| {
            matches!(&outcomes.address, Ok(Address::One { path, id: _ }) if *path == signer.0)
        });
        let indexed = matches_path
            && history
                .lookup_runs(&entry, span.clone())
                .next()
                .is_some_and(|(range, indexed)| indexed && range == span);
        let postings = if indexed {
            Some(Prepared::new(
                statement,
                entry.clone(),
                Occurrence::Signers,
                &literal,
                span.clone(),
            )?)
        } else {
            None
        };
        signed.push((span, postings));
    }
    if signed.iter().all(|(_, postings)| postings.is_none()) {
        return Ok(Vec::new());
    }
    Ok(signed)
}
