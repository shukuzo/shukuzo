use core::fmt;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use redb::ReadableTableMetadata as _;
use shukuzo_core::block::Block;
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::declaration::Tree;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::generic::BlockId;

use crate::finality::{self, Finalized};
use crate::store::{self, Clock, Committed, Hold, Store};
use crate::{StoreError, availability, import};

type Outer = Option<Stored>;

/// A publication shared by the captures of a statement. Drop it after selecting those captures;
/// the resulting readers keep the specific sources they use.
#[derive(Clone)]
pub struct ReadView {
    store: Arc<Store>,
    published: Arc<Committed>,
    pin_floor: Option<u32>,
    prepared: Option<Arc<store::Lease>>,
    limit: Option<(u32, H256)>,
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
            prepared: None,
            limit: None,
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

    /// The finalized number and hash in this publication, capped at any statement head limit.
    pub fn head(&self) -> Option<(u32, H256)> {
        let head = self.published.published.finalized()?;
        let current = (head.number(), head.hash());
        match self.limit {
            Some(limit) if current.0 > limit.0 => Some(limit),
            Some(_) | None => Some(current),
        }
    }

    /// The slot file and code runs through this publication's finalized head.
    pub fn clock(&self) -> Result<Arc<Clock>, StoreError> {
        store::opened(&self.published.clock, || Clock::capture(self).map(Arc::new)).map(Arc::clone)
    }

    /// The catalogue revision of this publication.
    pub fn revision(&self) -> u64 {
        self.published.published.revision
    }

    /// The lowest authenticated header in this publication.
    pub fn lowest_number(&self) -> Option<u32> {
        self.published.published.lowest
    }

    /// The first point where this publication holds state.
    pub fn first_history_point(&self) -> Result<u32, StoreError> {
        store::metadata_row(self.published.metadata()?, store::FIRST)?
            .ok_or(StoreError::MissingHead)
    }

    /// The imported starting state block of this publication.
    pub fn starting_state(&self) -> Result<u32, StoreError> {
        self.published.starting_state()
    }

    /// The selected authenticated header from this publication.
    pub fn finalized(&self, at: Option<&BlockId<Block>>) -> Result<Option<Finalized>, StoreError> {
        let store = &self.store;
        let published = &self.published;
        let authorities = Arc::clone(&published.published.authorities);
        let head = self.head().map(|(head, _)| head);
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
        let source = self.header_source(number)?;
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

    /// The declaration revision and the starts of the execution and post-state runs.
    pub fn declaration_key(&self, block: u32) -> Result<(u64, [Option<u32>; 2]), StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        let mut selections = crate::code::declared::selections(&table, 0..=block)?;
        let post = selections.next_back().transpose()?.map(|(state, _)| state);
        let execution = if post.is_some_and(|state| state > crate::code::state(block).0) {
            selections.next_back().transpose()?.map(|(state, _)| state)
        } else {
            post
        };
        Ok((crate::code::declared::revision(&table)?, [execution, post]))
    }

    /// The full runtime intervals meeting `blocks`, from this publication. A gap has no code.
    pub fn runtime_runs(
        &self,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Vec<crate::code::declared::Run>, StoreError> {
        let mut runs = Vec::new();
        let mut working = charge.split(0);
        let mut retained = charge.split(0);
        self.visit_runtimes(blocks, &mut working, |run, mut owner| {
            owner.grow(size_of::<crate::code::declared::Run>())?;
            crate::code::history::push(&mut runs, run, &mut owner)?;
            retained.absorb(owner);
            Ok(true)
        })?;
        charge.absorb(retained);
        Ok(runs)
    }

    /// Visits complete runtime intervals in block order until the reader returns false.
    pub fn visit_runtimes<
        F: FnMut(crate::code::declared::Run, Charge) -> Result<bool, StoreError>,
    >(
        &self,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
        visit: F,
    ) -> Result<(), StoreError> {
        if blocks.is_empty() {
            return Ok(());
        }
        let head = self.head().ok_or(StoreError::MissingHead)?.0;
        crate::code::declared::reader::runtimes(&self.published.read, blocks, head, charge, visit)
    }

    /// The post-state runtime holding at `block`, with its complete post-state interval.
    pub fn post_state_runtime(
        &self,
        block: u32,
        charge: &mut Charge,
    ) -> Result<Option<crate::code::declared::Run>, StoreError> {
        let head = self.head().ok_or(StoreError::MissingHead)?.0;
        crate::code::declared::reader::post_state_runtime(&self.published.read, block, head, charge)
    }

    /// The execution interval and the code selected at this block.
    pub fn selection(
        &self,
        block: u32,
    ) -> Result<(RangeInclusive<u32>, crate::code::declared::Runtime), StoreError> {
        let head = self.head().ok_or(StoreError::MissingHead)?.0;
        selected_runtime_through(&self.published, block, head)
    }

    /// Resolves the storage entry typing `block` and only its required outer declarations.
    /// Keep `charge` with the result. A failed read leaves it unchanged.
    pub fn storage_at(
        &self,
        name: &crate::code::declared::StorageName,
        block: u32,
        charge: &mut Charge,
    ) -> Result<crate::code::declared::Resolved, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        let (state, _) = crate::code::state(block);
        crate::code::declared::reader::storage_at(&table, state, name, charge)
    }

    /// Resolves only the outer declarations reachable from `trees` at source state `state`,
    /// together with the source-state interval over which they hold unchanged.
    pub fn outers_at(
        &self,
        state: u32,
        trees: &[&Tree],
        definitions: &[Tree],
        charge: &mut Charge,
    ) -> Result<(RangeInclusive<u32>, [Outer; 2]), StoreError> {
        self.outers(state, crate::code::declared::References::required(trees, definitions), charge)
    }

    /// Resolves reachable outer declarations and the interval where they stay unchanged.
    pub fn outers(
        &self,
        state: u32,
        needed: crate::code::declared::References,
        charge: &mut Charge,
    ) -> Result<(RangeInclusive<u32>, [Outer; 2]), StoreError> {
        crate::code::declared::reader::outers_at(&self.published.read, state, needed, charge)
    }

    /// The declarations of `pallet`.`member` at source states `0..=through`, in order.
    /// Keep `charge` with the returned rows. A failed read leaves it unchanged.
    pub fn declarations(
        &self,
        kind: crate::code::declared::Kind,
        pallet: &str,
        member: &str,
        through: u32,
        charge: &mut Charge,
    ) -> Result<Vec<(u32, crate::code::declared::Held)>, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        crate::code::declared::reader::read(&table, kind, pallet, member, &(0..=through), charge)
    }

    /// Changes to the name itself over the blocks, including the preceding definition in force.
    /// Keep the charge with the rows. Symbolic references are bound when reading a runtime.
    pub fn timeline(
        &self,
        kind: crate::code::declared::Kind,
        pallet: &str,
        member: &str,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Vec<crate::code::declared::Row>, StoreError> {
        if blocks.is_empty() {
            return Ok(Vec::new());
        }
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        let mut definitions = charge.split(0);
        let mut rows = charge.split(0);
        let changes = crate::code::declared::reader::steps(
            &table,
            kind,
            pallet,
            member,
            Some(&crate::code::parents(blocks)),
            &mut definitions,
            &mut rows,
        )?;
        charge.absorb(definitions);
        charge.absorb(rows);
        Ok(changes)
    }

    /// The extension runs typing `blocks`, starting with the one in force at the first block.
    /// Each run is keyed by its source state. Keep `charge` with the returned rows.
    pub fn extensions(
        &self,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Vec<(u32, crate::code::declared::Held)>, StoreError> {
        self.declaration_runs(crate::code::declared::Kind::Extension, "", "", blocks, charge)
    }

    /// The declarations typing execution of `blocks`, keyed by source state.
    /// Keep `charge` with the returned rows.
    pub fn declaration_runs(
        &self,
        kind: crate::code::declared::Kind,
        pallet: &str,
        member: &str,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Vec<(u32, crate::code::declared::Held)>, StoreError> {
        if blocks.is_empty() {
            return Ok(Vec::new());
        }
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        crate::code::declared::reader::read(
            &table,
            kind,
            pallet,
            member,
            &crate::code::parents(blocks),
            charge,
        )
    }

    /// Every name of `kind` declared in `states`, grouped by pallet.
    pub fn declared_names(
        &self,
        kind: crate::code::declared::Kind,
        states: RangeInclusive<u32>,
    ) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
        self.names(kind, states, &mut Charge::default())
    }

    /// Names held by a reader's account while it builds its catalogue.
    pub fn names(
        &self,
        kind: crate::code::declared::Kind,
        states: RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        crate::code::declared::names(&table, kind, states, charge)
    }

    /// All `Kind::Error` declarations holding at source state `state` and their unchanged interval.
    pub fn errors_at(
        &self,
        state: u32,
        charge: &mut Charge,
    ) -> Result<crate::code::declared::ErrorsAt, StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        let head = self.head().map(|(head, _)| head);
        crate::code::declared::reader::errors_at(&table, state, head, charge)
    }

    /// Selects history from this publication.
    pub fn history(
        &self,
        head: &Finalized,
        inputs: &[import::Requested],
        query: Option<&Arc<Budget>>,
    ) -> Result<import::History, StoreError> {
        import::history::capture(self, head, inputs, query)
    }

    /// Pins the covered blocks of one occurrence from the first in scan order.
    /// A gap at that first block refuses the read. A later gap ends the returned index
    /// and supplies the refusal to raise if the read reaches it.
    pub fn prepare_lookup(
        &self,
        head: &Finalized,
        entry: Entry,
        occurrence: import::Occurrence,
        blocks: RangeInclusive<u32>,
        direction: import::Direction,
        budget: &Arc<Budget>,
    ) -> Result<(import::Index, Option<StoreError>), StoreError> {
        import::index::prepare::prepare(self, head, entry, occurrence, blocks, direction, budget)
    }

    /// The encoder of the run in force at `block`, with its predecessor on a key boundary.
    pub fn lookup_encoding(
        &self,
        entry: &Entry,
        occurrence: import::Occurrence,
        block: u32,
        charge: &mut Charge,
    ) -> Result<import::LookupEncoding, StoreError> {
        import::index::prepare::lookup_encoding(&self.published, entry, occurrence, block, charge)
    }

    /// The maximal block range containing `block` through `head` over which `occurrence` of
    /// `entry` shares one lookup encoding.
    pub fn lookup_encoding_run(
        &self,
        head: &Finalized,
        entry: &Entry,
        occurrence: import::Occurrence,
        block: u32,
        charge: &mut Charge,
    ) -> Result<RangeInclusive<u32>, StoreError> {
        import::index::prepare::encoding_run(
            &self.published,
            head,
            entry,
            occurrence,
            block,
            charge,
        )
    }

    /// The contiguous kept prefix of `blocks` in `direction` for `entry`, plus any later gap's
    /// refusal.
    pub fn kept_extent(
        &self,
        head: &Finalized,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        direction: import::Direction,
    ) -> Result<(RangeInclusive<u32>, Option<StoreError>), StoreError> {
        availability::requested(&blocks, head)?;
        let first = match direction {
            import::Direction::Forward => *blocks.start(),
            import::Direction::Reverse => *blocks.end(),
        };
        let span = if matches!(entry, Entry::Extrinsics) {
            let facts = &self.published.published;
            let floor =
                facts.first_kept.max(facts.first_body(self.store.pruning(), self.pin_floor));
            let allowed = (*blocks.start()).max(floor)..=*blocks.end();
            if !allowed.contains(&first) || !self.holds_body_at(first, head.header().number)? {
                return Err(StoreError::MissingHistory { block: first });
            }
            allowed
        } else {
            let states = self.published.published.states(head.header().number);
            let origin = self.published.history_start(self.store.chain().blocks_per_file())?;
            let mut found = None;
            for part in availability::selection::held(
                self.store.chain(),
                &self.published.published,
                states.as_slice(),
                origin,
                entry,
                &blocks,
                availability::Provenance::Applied,
            ) {
                let part = part?;
                if part.blocks.contains(&first) {
                    found = Some(part.blocks);
                    break;
                }
            }
            found.ok_or(StoreError::MissingHistory { block: first })?
        };
        let refusal = if span != blocks {
            let block = match direction {
                import::Direction::Forward => *span.end() + 1,
                import::Direction::Reverse => *span.start() - 1,
            };
            Some(StoreError::MissingHistory { block })
        } else {
            None
        };
        Ok((span, refusal))
    }

    /// The index file or open tail containing `block`. A gap is checked at that block alone.
    pub fn index_span(
        &self,
        entry: &Entry,
        occurrence: import::Occurrence,
        block: u32,
    ) -> Result<RangeInclusive<u32>, StoreError> {
        let published = &self.published.published;
        let drained = published.drained();
        if block > drained {
            let (head, _) = self.head().ok_or(StoreError::MissingHead)?;
            return Ok(drained + 1..=head);
        }
        let physical = occurrence.entry(entry)?;
        let storage = if block == 0 && occurrence == import::Occurrence::Keys {
            crate::file::Storage::Snapshot(physical)
        } else {
            crate::file::Storage::Changes(physical)
        };
        let kind = crate::file::Kind::Storage(storage);
        Ok(match import::index::prepare::covered(&published.catalogue, &kind, block) {
            Some((_, held)) => held.record().range.blocks(),
            None => block..=block,
        })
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

    /// Holds one finalized runtime state through this publication and charges its readers to the call.
    pub fn call_state(
        &self,
        head: &Finalized,
        block: u32,
        charge: &mut Charge,
    ) -> Result<crate::BlockTrie, StoreError> {
        self.require_state_range(head, &(block..=block))?;
        let hold = Hold::Read(self.store.core.lease(block));
        let mut working = charge.split(0);
        let row;
        let (header, hash) = if block == head.header().number {
            (head.header(), head.hash())
        } else if block == 0 {
            (self.store.chain().genesis(), self.store.chain().genesis_hash())
        } else {
            let source = self.header_source(block)?.ok_or(StoreError::MissingHeader { block })?;
            row = source.row(block, None, charge.budget(), &mut working)?;
            (&row.header, H256::from(sp_core::hashing::blake2_256(&row.encoded)))
        };
        self.store.state_with_hash(
            &self.published,
            header,
            &hash,
            hold,
            |metrics| &metrics.historical,
            charge,
        )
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

    /// The finalized block number of `hash` through this publication's head, or `None` when
    /// unknown or above the head.
    pub fn finalized_number(&self, hash: &H256) -> Result<Option<u32>, StoreError> {
        let Some((head, _)) = self.head() else { return Ok(None) };
        if *hash == self.store.chain().genesis_hash() {
            return Ok(Some(0));
        }
        let Some(number) = self.published.finalized_number(hash)? else { return Ok(None) };
        Ok(if number <= head { Some(number) } else { None })
    }

    /// The connected block ranges in `blocks` where `key` of `entry` may have been written,
    /// derived from one flat lookup, unapplied key indexes and the open branch.
    pub fn key_write_ranges(
        &self,
        head: &Finalized,
        entry: &Entry,
        key: &[u8],
        blocks: &RangeInclusive<u32>,
        admit: &mut Charge,
    ) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
        if matches!(entry, Entry::Main(wanted) if *wanted != Entry::of(key)) {
            return Err(StoreError::InvalidPrefix);
        }
        import::history::point::key_write_ranges(
            &self.store.core,
            &self.published,
            head.header().number,
            entry,
            key,
            blocks,
            admit,
        )
    }

    /// Checks every block and returns one row per pair in input order, with `None` for a missing
    /// key or an absent or deleted value. Distinct keys read flat state once and historical
    /// range files open at most one reader at a time across the batch.
    pub fn point_pairs(
        &self,
        head: &Finalized,
        entry: &Entry,
        pairs: &[(Option<&[u8]>, u32)],
        provenance: availability::Provenance,
        admit: &mut Charge,
    ) -> Result<(Vec<Option<crate::file::Row>>, Vec<import::cursor::FileReads>), StoreError> {
        let mut scratch = admit.split(0);
        scratch.grow(availability::tree_bytes::<u32>(pairs.len())?)?;
        let mut checked = BTreeSet::new();
        for (position, &(key, block)) in pairs.iter().enumerate() {
            import::check_batch(admit, position)?;
            if let Some(key) = key
                && matches!(entry, Entry::Main(wanted) if *wanted != Entry::of(key))
            {
                return Err(StoreError::InvalidPrefix);
            }
            if checked.insert(block) {
                let _ = self.require_point(head, entry, block)?;
            }
        }
        drop(checked);
        drop(scratch);
        import::history::point::pairs(
            &self.store.core,
            &self.published,
            entry,
            pairs,
            provenance,
            admit,
        )
    }

    /// Streams all live rows of `entry` under `prefix` at `block` in key order, optionally
    /// resuming strictly after `after`, bounded by `max_rows` and `max_bytes`. Historical blocks
    /// resolve through flat state and open at most one range file at a time.
    #[expect(
        clippy::too_many_arguments,
        reason = "the stream accepts the head, entry, block, prefix, resume key, batch bounds, provenance and memory charge"
    )]
    pub fn as_of_rows(
        &self,
        head: &Finalized,
        entry: Entry,
        block: u32,
        prefix: Vec<u8>,
        after: Option<&[u8]>,
        max_rows: usize,
        max_bytes: usize,
        provenance: availability::Provenance,
        admit: Charge,
    ) -> Result<import::Rows<crate::file::Row>, StoreError> {
        let _ = self.require_point(head, &entry, block)?;
        import::history::point::as_of_rows(
            Arc::clone(&self.store.core),
            Arc::clone(&self.published),
            entry,
            block,
            prefix,
            after,
            max_rows,
            max_bytes,
            provenance,
            admit,
        )
    }

    /// A prepared reader can outlive pruning before its first poll. One lease on the
    /// earliest requested state keeps every later one.
    pub fn hold_state_range(
        &mut self,
        head: &Finalized,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        self.require_state_range(head, blocks)?;
        let first = *blocks.start();
        if self.store.pruning().states.is_some()
            && !blocks.is_empty()
            && self.prepared.as_ref().is_none_or(|held| first < held.number())
        {
            self.prepared = Some(Arc::new(self.store.core.lease(first)));
        }
        Ok(())
    }

    /// Caps finalized head queries on this view at `head`, matching an earlier statement head
    /// without pinning the earlier publication.
    pub const fn capped(mut self, head: &(u32, H256)) -> Self {
        self.limit = Some(*head);
        self
    }

    fn header_source(&self, number: u32) -> Result<Option<finality::Source<'_>>, StoreError> {
        finality::capture(
            &self.store.chain().genesis_hash(),
            self.published.blocks()?,
            &self.published.published.catalogue,
            number,
            self.published.published.committed.map(|head| head.number()),
        )
    }

    fn holds_body_at(&self, block: u32, head: u32) -> Result<bool, StoreError> {
        let catalogue = &self.published.published.catalogue;
        let changes = crate::file::Kind::Storage(crate::file::Storage::Changes(Entry::Extrinsics));
        if import::index::prepare::covered(catalogue, &changes, block).is_some() {
            return Ok(true);
        }
        let snapshot =
            crate::file::Kind::Storage(crate::file::Storage::Snapshot(Entry::Extrinsics));
        if import::index::prepare::covered(catalogue, &snapshot, block).is_some() {
            return Ok(true);
        }
        let rows = self.published.block_rows()?;
        Ok(crate::block::rows_in(rows, block..=block, head)?
            .next()
            .transpose()?
            .is_some_and(|(_, row)| row.value().body.is_some()))
    }
}

pub(crate) fn selected_runtime_through(
    published: &Committed,
    block: u32,
    head: u32,
) -> Result<(RangeInclusive<u32>, crate::code::declared::Runtime), StoreError> {
    let mut selected = None;
    crate::code::declared::reader::visit(
        &published.read,
        &(block..=block),
        head,
        |blocks, runtime| {
            selected = Some((blocks, runtime));
            Ok(false)
        },
    )?;
    selected.ok_or(StoreError::MissingHistory { block })
}

pub(crate) fn retained_writes(published: &Committed, head: &Finalized) -> Vec<RangeInclusive<u32>> {
    published.published.writes(head.header().number).into_iter().collect()
}
