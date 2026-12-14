use core::fmt;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use redb::ReadableTableMetadata as _;
use shukuzo_core::block::Block;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::generic::BlockId;

use crate::finality::{self, Finalized};
use crate::store::{self, Clock, Committed, Hold, Store};
use crate::{StoreError, availability, import};

/// A publication shared by the captures of a statement. Drop it after selecting those captures;
/// the resulting readers keep the specific sources they use.
#[derive(Clone)]
pub struct ReadView {
    store: Arc<Store>,
    published: Arc<Committed>,
    pin_floor: Option<u32>,
}

impl fmt::Debug for ReadView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadView")
            .field("head", &self.head())
            .field("revision", &self.revision())
            .finish_non_exhaustive()
    }
}

impl ReadView {
    pub(crate) fn new(store: &Arc<Store>) -> Self {
        let _files_guard = store.core.files.read();
        Self {
            store: Arc::clone(store),
            published: store.core.published.load_full(),
            pin_floor: store.pin_floor(),
        }
    }

    /// The store serving this view.
    pub const fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// The catalogue and tables of this publication.
    pub(crate) const fn committed(&self) -> &Arc<Committed> {
        &self.published
    }

    /// The SDK client's pin floor at capture.
    pub(crate) const fn pin_floor(&self) -> Option<u32> {
        self.pin_floor
    }

    /// The finalized number and hash in this publication.
    pub fn head(&self) -> Option<(u32, H256)> {
        self.published.published.finalized().map(|head| (head.number(), head.hash()))
    }

    /// The slot file and code runs through this publication's finalized head.
    pub fn clock(&self) -> Result<Arc<Clock>, StoreError> {
        store::opened(&self.published.clock, || Clock::capture(self).map(Arc::new)).map(Arc::clone)
    }

    /// The catalogue revision of this publication.
    pub fn revision(&self) -> u64 {
        self.published.published.revision
    }

    /// The first point where this publication holds state.
    pub fn first_history_point(&self) -> Result<u32, StoreError> {
        store::metadata_row(self.published.metadata()?, store::FIRST)?
            .ok_or(StoreError::MissingHead)
    }

    /// The selected authenticated header from this publication.
    pub fn finalized(&self, at: Option<&BlockId<Block>>) -> Result<Option<Finalized>, StoreError> {
        let store = &self.store;
        let published = &self.published;
        let committed = published.published.committed.map(|head| head.number());
        let authorities = Arc::clone(&published.published.authorities);
        let head = published.published.finalized().map(|head| head.number());
        // reason: KEY_LOOKUP keeps every authenticated header, including closed blocks.
        let number = match at {
            None => head,
            Some(BlockId::Number(number)) => Some(*number),
            Some(BlockId::Hash(hash)) => {
                let numbers = published.key_lookup()?;
                let found = numbers.get(hash.0)?;
                match found {
                    Some(number) => Some(number.value()),
                    None if numbers.is_empty()? => return Ok(None),
                    None => return Err(StoreError::UnknownBlock { hash: *hash }),
                }
            }
        };
        let (Some(number), Some(head)) = (number, head) else { return Ok(None) };
        availability::through(&(number..=number), head)?;
        if number == 0 {
            return Finalized::retained(
                store.chain().genesis(),
                &store.chain().genesis_hash(),
                None,
                None,
            )
            .map(Some);
        }
        if let Some(header) = authorities.head().filter(|header| header.header().number == number) {
            return Ok(Some(header.clone()));
        }
        let appended = published.published.appended;
        let source = finality::capture(
            &store.chain().genesis_hash(),
            published.blocks()?,
            &published.published.catalogue,
            number,
            committed,
        )?;
        let header = source
            .map(|source| source.finalized(number, u64::from(appended)))
            .transpose()?
            .filter(|header| !matches!(at, Some(BlockId::Hash(hash)) if header.hash() != *hash));
        let Some(header) = header else { return Err(store::missing(at, number)) };
        Ok(Some(header))
    }

    /// Captures block sources.
    pub fn blocks(
        &self,
        head: &Finalized,
        blocks: RangeInclusive<u32>,
        query: Option<&Arc<Budget>>,
    ) -> Result<import::Blocks, StoreError> {
        availability::requested(&blocks, head)?;
        let lease = Hold::Read(self.store.core.lease(*blocks.start()));
        let mut captured = import::blocks::capture_view(self, head, blocks, lease, query)?;
        captured.prepare_bodies()?;
        captured.head(self.published.blocks()?, &self.published)?;
        Ok(captured)
    }

    /// Captures the code identities and byte locations from this publication.
    pub fn code_history(
        &self,
        head: &Finalized,
        states: RangeInclusive<u32>,
        context: CallContext,
        budget: Option<&Arc<Budget>>,
    ) -> Result<crate::code::Capture, StoreError> {
        crate::code::capture(&self.store, head, states, context, budget)?.check_in(
            &self.store,
            &self.published,
            crate::code::Headers::Captured,
        )
    }

    /// How often the declaration history's rows have changed: what is declared from them is
    /// good for one value of it.
    pub fn declarations_revision(&self) -> Result<u64, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        crate::code::declared::revision(&table)
    }

    /// The full runtime intervals meeting `blocks`, from this publication. A gap has no code.
    pub fn runtime_runs(
        &self,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Vec<crate::code::declared::Run>, StoreError> {
        let mut runs = Vec::new();
        self.visit_runtimes(blocks, |run| {
            runs.push(run);
            true
        })?;
        Ok(runs)
    }

    /// Visits complete runtime intervals in block order until the reader returns false.
    pub fn visit_runtimes<F: FnMut(crate::code::declared::Run) -> bool>(
        &self,
        blocks: &RangeInclusive<u32>,
        mut visit: F,
    ) -> Result<(), StoreError> {
        if blocks.is_empty() {
            return Ok(());
        }
        let (head, _) = self.head().ok_or(StoreError::MissingHead)?;
        let selected = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        let prepared = self.published.read.open_table(crate::runtime::PREPARED)?;
        let mut selections = crate::code::declared::selections(&selected)?;
        let mut current = selections.next().transpose()?;
        // Bound: each pass consumes one selection, through the requested last block.
        while let Some((state, runtime)) = current {
            let first = if state == 0 { 0 } else { state.saturating_add(1) };
            if first > *blocks.end() || first > head {
                break;
            }
            current = selections.next().transpose()?;
            let last = match &current {
                Some((next, _)) => head.min(*next),
                None => head,
            };
            if last < *blocks.start() {
                continue;
            }
            if let Some(code) = runtime.code() {
                let row = prepared.get(code)?.ok_or(StoreError::MissingRecord)?;
                let (version, Some(choice)) =
                    crate::runtime::head::<crate::code::declared::Resolution, _>(&mut row.value())?
                else {
                    return Err(StoreError::RecordMismatch);
                };
                let resolution = match choice {
                    Ok(outcome) => outcome,
                    Err(reason) => Err(reason),
                };
                if !visit(crate::code::declared::Run {
                    blocks: first..=last,
                    spec: version.spec_version,
                    resolution,
                }) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// What the chain's runtimes declare as `pallet`.`member`: a row at each source state from
    /// which that changes, ascending, typing blocks as `crate::code::typing` maps source states.
    pub fn declarations(
        &self,
        kind: crate::code::declared::Kind,
        pallet: &str,
        member: &str,
    ) -> Result<Vec<(u32, crate::code::declared::Held)>, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        crate::code::declared::read(&table, kind, pallet, member)
    }

    /// Every name of `kind` that a runtime selected at or below state `through` declares, each
    /// pallet with its members.
    pub fn declared_names(
        &self,
        kind: crate::code::declared::Kind,
        through: u32,
    ) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        crate::code::declared::names(&table, kind, through)
    }

    /// Selects history from this publication.
    pub fn history(
        &self,
        head: &Finalized,
        inputs: &[import::Requested],
        query: Option<&Arc<Budget>>,
    ) -> Result<import::History, StoreError> {
        self.history_with_lookups(head, inputs, &[], query)
    }

    /// Captures history and resolves lookup sources in this publication.
    pub fn history_with_lookups(
        &self,
        head: &Finalized,
        inputs: &[import::Requested],
        lookups: &[import::LookupSource],
        query: Option<&Arc<Budget>>,
    ) -> Result<import::History, StoreError> {
        import::history::capture(self, head, inputs, lookups, query)
    }

    /// The connected intervals of writes in this publication.
    pub fn write_ranges(&self, head: &Finalized) -> Vec<RangeInclusive<u32>> {
        retained_writes(&self.published, head)
    }

    /// Refuses the first state in `blocks` that this publication does not hold through `head`.
    pub fn require_state_range(
        &self,
        head: &Finalized,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        self.published.published.require_states(blocks, head)
    }

    /// A point's availability and sources in this publication.
    pub fn require_point(
        &self,
        head: &Finalized,
        entry: &Entry,
        block: u32,
    ) -> Result<availability::Sources, StoreError> {
        availability::sources_in(&self.store, entry, block, head, &self.published)
    }
}

pub(crate) fn retained_writes(published: &Committed, head: &Finalized) -> Vec<RangeInclusive<u32>> {
    let facts = &published.published;
    let mut ranges = facts.states(head.header().number);
    for range in &mut ranges {
        let first = facts.first_write(*range.end()).max(*range.start());
        *range = first..=*range.end();
    }
    ranges.retain(|range| !range.is_empty());
    ranges
}
