use crate::error::external;
use crate::history;
use crate::lookup::{self, Prepared};
use crate::tables::Statement;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::Occurrence;

/// A signer's runs over `blocks`, one per runtime: the postings of its index where the index
/// covers the run and the signer is representable there, and none otherwise.
pub(crate) fn postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    literal: &ScalarValue,
    runs: &[shukuzo_store::code::declared::Run],
    declaration: &Table,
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
        // Every selected address holds the same SDK account type.
        let postings = if indexed && representable(declaration, literal, &mut charge)? {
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

fn representable(declaration: &Table, literal: &ScalarValue, charge: &mut Charge) -> Result<bool> {
    let Some((field, _)) = declaration.account() else { return Ok(false) };
    let mut scratch = charge.split(0);
    match lookup::literal(literal, field, &mut scratch) {
        Ok(_) => Ok(true),
        Err(error)
            if matches!(
                error.find_root(),
                DataFusionError::Plan(_) | DataFusionError::ArrowError(_, _)
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}
