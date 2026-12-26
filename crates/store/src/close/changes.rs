use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};

use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::code::declared::reader::{self, Point};
use crate::code::declared::{self, Runtime};
use crate::code::{self, history};
use crate::import::index;

/// What the runtimes typing a closing's blocks declare of its indices.
pub(crate) struct Indices {
    /// Each index the last block's runtime declares.
    pub last: BTreeMap<Entry, index::IndexRun>,
    /// The entries any of the runtimes derives an index from.
    pub sources: BTreeSet<Entry>,
}

impl Indices {
    /// The indices of `blocks`, whose runtimes declare none where their `:code` is not kept or
    /// their metadata is unread.
    pub(crate) fn try_new(
        chain: &crate::chain::Chain,
        current: &crate::store::Committed,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Self, StoreError> {
        let table = current.read.open_table(declared::DECLARATIONS)?;
        let prepared = current.read.open_table(crate::runtime::PREPARED)?;
        let mut indices = Self { last: BTreeMap::new(), sources: BTreeSet::new() };
        let held = history::typed(chain, current, blocks, &mut Charge::default())?;
        for kept in &held {
            reader::visit(&current.read, kept, *kept.end(), |run, runtime| {
                indices.last = match runtime {
                    Runtime::Read(code) => {
                        let state = code::state(*run.start());
                        let charge = Charge::default();
                        schemas(Point::recorded(&table, &prepared, state, &code, charge)?, &run)?
                    }
                    Runtime::Unread(_) | Runtime::Missing => BTreeMap::new(),
                };
                let sources = indices.last.values().flat_map(|index| index.sources.keys());
                indices.sources.extend(sources.cloned());
                Ok(true)
            })?;
        }
        Ok(indices)
    }
}

/// The indices the runtime typing `run` declares, none where a source of one is unknown: closing
/// cannot certify any then.
fn schemas(
    mut point: Point<'_>,
    run: &RangeInclusive<u32>,
) -> Result<BTreeMap<Entry, index::IndexRun>, StoreError> {
    match index::schemas(&mut point, None).map_err(|cause| cause.index_sources(run)) {
        Err(StoreError::IndexSources { blocks: _, cause: _ }) => Ok(BTreeMap::new()),
        known => known,
    }
}
