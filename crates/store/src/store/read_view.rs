use super::{Committed, Hold, Store, metadata_row};
use crate::chain::Chain;
use crate::finality::Finalized;
use crate::{StoreError, availability, code, finality, import};
use core::fmt;
use core::ops::RangeInclusive;
use redb::ReadableTableMetadata as _;
use shukuzo_core::block::Block;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

/// Whether a capture includes the state sources of block timestamps.
#[derive(Debug, Clone, Copy)]
pub enum BlockTimes {
    /// The requested columns include the timestamp.
    Included,
    /// The requested columns do not include the timestamp.
    Omitted,
}

impl BlockTimes {
    pub(crate) fn configured(chain: &Chain) -> Self {
        if chain.extension().timestamp().is_some() { Self::Included } else { Self::Omitted }
    }
}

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

    /// The earliest body the publication and its captured SDK pin floor serve.
    pub(crate) fn body_floor(&self, head: u32) -> u32 {
        let at = self.head().map(|(number, _)| number).unwrap_or(head);
        let first = self.store.pruning().first_body(at);
        self.pin_floor.map(|pinned| first.min(pinned)).unwrap_or(first)
    }

    /// The state pruning window at capture, including the SDK pin floor.
    pub(crate) fn window(&self) -> RangeInclusive<u32> {
        crate::prune::kept(&self.store, &self.published.published, self.pin_floor)
    }

    /// The finalized number and hash in this publication.
    pub fn head(&self) -> Option<(u32, H256)> {
        self.published.published.finalized
    }

    /// The catalogue revision of this publication.
    pub fn revision(&self) -> u64 {
        self.published.published.revision
    }

    /// The first point where this publication holds state.
    pub fn first_history_point(&self) -> Result<u32, StoreError> {
        metadata_row(self.published.metadata()?, super::FIRST)?.ok_or(StoreError::MissingHead)
    }

    /// The selected authenticated header from this publication.
    pub fn finalized(&self, at: Option<&BlockId<Block>>) -> Result<Option<Finalized>, StoreError> {
        let store = &self.store;
        let published = &self.published;
        let finalized = published.published.finalized.map(|(number, _)| number);
        let authorities = Arc::clone(&published.published.authorities);
        let head = finalized.or_else(|| authorities.head().map(|head| head.header().number));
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
        availability::requested(&(number..=number), head)?;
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
            finalized,
        )?;
        let header = source
            .map(|source| source.finalized(number, u64::from(appended)))
            .transpose()?
            .filter(|header| !matches!(at, Some(BlockId::Hash(hash)) if header.hash() != *hash));
        let Some(header) = header else { return Err(super::missing(at, number)) };
        Ok(Some(header))
    }

    /// Captures block sources and, where requested, the timestamp state sources.
    pub fn blocks(
        &self,
        head: &Finalized,
        blocks: RangeInclusive<u32>,
        query: Option<&Arc<Budget>>,
        block_times: BlockTimes,
    ) -> Result<import::Blocks, StoreError> {
        availability::requested(&blocks, head.header().number)?;
        let lease = Hold::Read(self.store.core.lease(*blocks.start()));
        let mut captured =
            import::blocks::capture_view(self, head, blocks, lease, query, block_times)?;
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
    ) -> Result<code::Capture, StoreError> {
        code::capture(&self.store, head, states, context, budget)?.check_in(
            &self.store,
            &self.published,
            code::Headers::Captured,
        )
    }

    /// Selects history and optional timestamp sources from this publication.
    pub fn history(
        &self,
        head: &Finalized,
        inputs: &[import::Requested],
        query: Option<&Arc<Budget>>,
        block_times: BlockTimes,
    ) -> Result<import::History, StoreError> {
        self.history_with_lookups(head, inputs, &[], query, block_times)
    }

    /// Captures history and resolves lookup sources in this publication.
    pub fn history_with_lookups(
        &self,
        head: &Finalized,
        inputs: &[import::Requested],
        lookups: &[import::LookupSource],
        query: Option<&Arc<Budget>>,
        block_times: BlockTimes,
    ) -> Result<import::History, StoreError> {
        import::history::capture(self, head, inputs, lookups, query, block_times)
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
        self.published.published.require_states(blocks, head.header().number)
    }

    /// A point's availability and sources in this publication.
    pub fn require_point(
        &self,
        head: &Finalized,
        entry: &Entry,
        block: u32,
    ) -> Result<availability::Sources, StoreError> {
        availability::sources_in(&self.store, entry, block, head.header().number, &self.published)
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
