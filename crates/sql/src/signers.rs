use crate::error::external;
use crate::history;
use crate::lookup::{self, Prepared};
use crate::tables::Statement;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::import::{LookupMetadata, Occurrence};

/// A signer's runs over `blocks`, one per runtime: the postings of its index where the index
/// covers the run and the signer is representable there, and none otherwise.
pub(crate) fn postings(
    statement: &Statement,
    blocks: &RangeInclusive<u32>,
    literal: &ScalarValue,
) -> Result<Vec<(RangeInclusive<u32>, Option<Prepared>)>> {
    let history = statement.captured();
    let (runs, _allocation) = history
        .lookup_metadata(&statement.tables.store, blocks.clone())
        .map_err(external("signed_account"))?;
    let extension = statement.tables.store.chain().extension();
    let mut signed = Vec::new();
    let mut charge = history::charge(&history, 0).map_err(external("signed_account"))?;
    charge.reserve(&mut signed, runs.len()).map_err(lookup::memory)?;
    for LookupMetadata { blocks: span, identity } in runs {
        let block = *span.start();
        let declaration = identity
            .map(|identity| statement.tables.store.recorded_table(&identity))
            .transpose()
            .map_err(external("signed_account"))?
            .flatten();
        let Some(declaration) = declaration else {
            return Err(external("signed_account")(StoreError::MissingMetadata { block }));
        };
        let entry = declaration
            .account()
            .filter(|(_, path)| !path.segments.is_empty())
            .map(|(_, path)| Entry::Index(extension.index_path(path).clone()));
        let indexed = entry.as_ref().is_some_and(|entry| {
            history
                .lookup_runs(entry, span.clone())
                .next()
                .is_some_and(|(range, indexed)| indexed && range == span)
        });
        let postings = match entry {
            Some(entry) if indexed && representable(&declaration, literal, &mut charge)? => {
                Some(Prepared::new(statement, entry, Occurrence::Signers, literal, span.clone())?)
            }
            Some(_) | None => None,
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
