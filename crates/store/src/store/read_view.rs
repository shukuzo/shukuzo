use core::fmt;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::block::Block;
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_runtime::generic::BlockId;

use crate::finality::{self, Finalized};
use crate::state::kept::Bodies;
use crate::store::{self, Clock, Committed, Hold, Store};
use crate::{StoreError, availability, import};

type Outer = Option<Stored>;

/// Extrinsics read by their positions.
#[derive(Debug)]
pub struct Extrinsics {
    /// The length of each; none for a position past its block's end.
    pub lengths: Vec<Option<u32>>,
    /// The bytes, one extrinsic after the other.
    pub values: Vec<u8>,
    /// The bytes read from files.
    pub read: u64,
}

/// A finalized block and its state root, resolved once for every state opened there.
#[derive(Debug, Clone, Copy)]
pub struct StateBlock {
    at: crate::block::Key,
    root: H256,
}

/// The code that executed a finalized block, where its state is held, and its declaration key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadRuntime {
    /// The hash of the executing code, or `None` without that state or code.
    pub code: Option<H256>,
    /// The declaration revision and the starts of the execution and post-state runs.
    pub declaration_key: (u64, [Option<u32>; 2]),
}

/// A publication shared by the captures of a statement. Drop it after selecting those captures;
/// the resulting readers keep the specific sources they use.
#[derive(Clone)]
pub struct ReadView {
    store: Arc<Store>,
    published: Arc<Committed>,
    pin_floor: Option<u32>,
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
        Self {
            store: Arc::clone(store),
            published: store.core.published.load_full(),
            pin_floor: store.pin_floor(),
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

    /// The commit that made this publication, as [`Store::latest_commit`] names it.
    pub fn commit(&self) -> u64 {
        self.published.commit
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
        let head = self.head().map(|(head, _)| head);
        let number = match at {
            None => head,
            Some(BlockId::Number(number)) => Some(*number),
            Some(BlockId::Hash(hash)) if *hash == store.chain().genesis_hash() => Some(0),
            Some(BlockId::Hash(hash)) => match published.finalized_number(hash)? {
                Some(number) => Some(number),
                None if head.is_none() => return Ok(None),
                None => return Err(StoreError::UnknownBlock { hash: *hash }),
            },
        };
        let (Some(number), Some(head)) = (number, head) else { return Ok(None) };
        availability::through(&(number..=number), head)?;
        if number == 0 {
            return Ok(Some(Finalized::retained(
                store.chain().genesis(),
                &store.chain().genesis_hash(),
                None,
            )));
        }
        if let Some(header) =
            published.published.authorities.head().filter(|header| header.header().number == number)
        {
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

    /// What a statement at `head` opens with, read once per publication for its own head.
    pub fn head_runtime(&self, head: &Finalized) -> Result<HeadRuntime, StoreError> {
        let at = (head.header().number, head.hash());
        let latest = self.published.published.finalized();
        if latest.is_some_and(|latest| (latest.number(), latest.hash()) == at) {
            store::opened(&self.published.runtime, || self.read_runtime(head)).copied()
        } else {
            self.read_runtime(head)
        }
    }

    /// The declaration revision and the starts of the execution and post-state runs.
    pub fn declaration_key(&self, block: u32) -> Result<(u64, [Option<u32>; 2]), StoreError> {
        let table = self.published.read.open_table(crate::code::declared::DECLARATIONS)?;
        let mut selections = crate::code::declared::selections(&table, 0..=block)?;
        let post = selections.next_back().transpose()?.map(|(state, _)| state);
        let execution = if post.is_some_and(|state| state > crate::code::state(block)) {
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
        if blocks.is_empty() {
            return Ok(Vec::new());
        }
        let head = self.head().ok_or(StoreError::MissingHead)?.0;
        let mut runs = Vec::new();
        let mut working = charge.split(0);
        let mut retained = charge.split(0);
        crate::code::declared::reader::runtimes(
            &self.published.read,
            blocks,
            head,
            &mut working,
            |run, mut owner| {
                owner.grow(size_of::<crate::code::declared::Run>())?;
                crate::code::history::push(&mut runs, run, &mut owner)?;
                retained.absorb(owner);
                Ok(true)
            },
        )?;
        charge.absorb(retained);
        Ok(runs)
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
        let state = crate::code::state(block);
        crate::code::declared::reader::storage_at(&table, state, name, charge)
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

    /// Every name of `kind` declared in `states`, grouped by pallet, held by a reader's account
    /// while it builds its catalogue.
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
            body_extent(
                &self.published,
                &allowed,
                first,
                direction,
                self.store.chain().blocks_per_file(),
            )?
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
        self.published.published.writes(head.header().number).into_iter().collect()
    }

    /// Refuses the first state in `blocks` that this publication does not hold through `head`.
    pub fn require_state_range(
        &self,
        head: &Finalized,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        self.published.published.require_states(blocks, head)
    }

    /// Resolves a block whose state this publication holds through `head`.
    pub fn state_block(
        &self,
        head: &Finalized,
        block: u32,
        charge: &mut Charge,
    ) -> Result<StateBlock, StoreError> {
        self.require_state_range(head, &(block..=block))?;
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
        let at = crate::block::Key { number: block, hash: hash.0 };
        Ok(StateBlock { at, root: header.state_root })
    }

    /// Holds one finalized runtime state through this publication and charges its readers to the call.
    pub fn call_state(
        &self,
        head: &Finalized,
        block: &StateBlock,
        charge: &mut Charge,
    ) -> Result<crate::BlockTrie, StoreError> {
        let number = block.at.number;
        self.require_state_range(head, &(number..=number))?;
        let hold = Hold::Read(self.store.core.lease(number));
        self.store.state_with_hash(
            &self.published,
            &block.at,
            &block.root,
            hold,
            |metrics| &metrics.historical,
            charge,
        )
    }

    /// Refuses a point read of `entry` at `block` where this publication keeps no state at `block`
    /// through the finalized `head`: at a kept block an entry holding no value is absent.
    pub fn require_point(
        &self,
        head: &Finalized,
        entry: &Entry,
        block: u32,
    ) -> Result<(), StoreError> {
        let chain = self.store.chain();
        let facts = &self.published.published;
        let blocks = block..=block;
        let states = facts.states(head.header().number);
        let origin = self.published.history_start(chain.blocks_per_file())?;
        let first =
            availability::selection::held(chain, facts, states.as_slice(), origin, entry, &blocks)
                .next()
                .transpose()?;
        availability::selection::require(first, &blocks)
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

    /// Checks every block and answers every pair in input order, with `None` for a missing key or
    /// an absent or deleted value. The pairs after rows of `max_bytes` stay unread, and at least
    /// one is read. Distinct keys read flat state once and historical range files open at most
    /// one reader at a time across the batch.
    pub fn point_pairs(
        &self,
        head: &Finalized,
        entry: &Entry,
        pairs: &[(Option<&[u8]>, u32)],
        provenance: availability::Provenance,
        max_bytes: usize,
        admit: &mut Charge,
    ) -> Result<(Vec<import::Answer>, Vec<import::cursor::FileReads>), StoreError> {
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
                self.require_point(head, entry, block)?;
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
            max_bytes,
            admit,
        )
    }

    /// One page of the live rows of `entry` under `prefixes` at `block` in key order, holding
    /// `columns`, from strictly after `after` where one is given. It reads at most `max_rows` keys
    /// and stops at `max_bytes`. The prefixes are in order and none of them starts another.
    #[expect(
        clippy::too_many_arguments,
        reason = "the read accepts the head, entry, block, prefixes, resume key, columns, page bounds and memory charge"
    )]
    pub fn as_of_rows(
        &self,
        head: &Finalized,
        entry: Entry,
        block: u32,
        prefixes: Arc<[Vec<u8>]>,
        after: Option<&[u8]>,
        columns: import::Columns,
        max_rows: usize,
        max_bytes: usize,
        admit: &mut Charge,
    ) -> Result<(import::Page, Vec<import::cursor::FileReads>), StoreError> {
        self.require_point(head, &entry, block)?;
        import::history::point::as_of_rows(
            &self.store.core,
            Arc::clone(&self.published),
            entry,
            block,
            prefixes,
            after,
            columns,
            max_rows,
            max_bytes,
            admit,
        )
    }

    /// How many live rows `entry` held after the last block applied to the flat state; `None` for a
    /// block before it, which no count is kept of.
    pub fn stored_rows(&self, entry: &Entry, block: u32) -> Result<Option<u64>, StoreError> {
        let facts = &self.published.published;
        if !crate::state::kept::holding::flat_available(facts, block) {
            return Ok(None);
        }
        store::counts::live(&facts.view, entry).map(Some)
    }

    /// How many live rows `entry` holds at `block`, and the reads counting them; `None` where
    /// only reading the rows tells.
    pub fn live_rows(
        &self,
        head: &Finalized,
        entry: &Entry,
        block: u32,
        admit: &mut Charge,
    ) -> Result<(Option<u64>, Vec<import::cursor::FileReads>), StoreError> {
        self.require_point(head, entry, block)?;
        let Some(stored) = self.stored_rows(entry, block)? else { return Ok((None, Vec::new())) };
        let (core, published) = (&self.store.core, &self.published);
        let (moved, reads) =
            import::history::point::moved_rows(core, published, entry, block, admit)?;
        let count = stored.checked_add_signed(moved).ok_or(StoreError::RecordMismatch)?;
        Ok((Some(count), reads))
    }

    /// The extrinsics at `posted`, each a block and a position in it, through the block whose
    /// extrinsics reach `max_bytes`. Keep `charge` with the result.
    pub fn extrinsics(
        &self,
        posted: &[(u32, u32)],
        max_bytes: usize,
        charge: &mut Charge,
    ) -> Result<Extrinsics, StoreError> {
        let head = self.head().ok_or(StoreError::MissingHead)?.0;
        let floor = self.published.published.first_body(self.store.pruning(), self.pin_floor);
        let mut lengths = Vec::new();
        let mut values = Vec::new();
        charge.reserve(&mut lengths, posted.len())?;
        let mut bodies = Bodies::new(self.store.chain(), &self.published, charge.split(0));
        for group in posted.chunk_by(|(left, _), (right, _)| left == right) {
            if values.len() >= max_bytes {
                break;
            }
            import::check(charge)?;
            let block = group.first().expect("a chunk holds a position").0;
            if !(floor..=head).contains(&block) {
                return Err(StoreError::MissingHistory { block });
            }
            let read = bodies.read(block, None, |body, refuse| {
                let walk = crate::block::extrinsics(body, refuse)?;
                let mut working = charge.split(0);
                let mut encoded = Vec::new();
                working.reserve(&mut encoded, crate::cast::widen_u32_to_usize(walk.left()))?;
                for extrinsic in walk {
                    encoded.push(extrinsic?.0);
                }
                for (_, position) in group {
                    let found = encoded.get(crate::cast::widen_u32_to_usize(*position)).copied();
                    let value = found.unwrap_or(&[]);
                    charge.extend(&mut values, value)?;
                    let length = u32::try_from(value.len()).expect("an extrinsic fits a block");
                    lengths.push(found.map(|_| length));
                }
                Ok(())
            })?;
            read.ok_or(StoreError::MissingHistory { block })?;
        }
        Ok(Extrinsics { lengths, values, read: bodies.requested() })
    }

    /// Caps finalized head queries on this view at `head`, matching an earlier statement head
    /// without pinning the earlier publication.
    pub const fn capped(mut self, head: &(u32, H256)) -> Self {
        self.limit = Some(*head);
        self
    }

    fn read_runtime(&self, head: &Finalized) -> Result<HeadRuntime, StoreError> {
        let number = head.header().number;
        let declaration_key = self.declaration_key(number)?;
        if self.first_history_point()? > number {
            return Ok(HeadRuntime { code: None, declaration_key });
        }
        let parent = crate::code::state(number);
        let (chain, charge) = (self.store.chain(), &mut Charge::default());
        let kept = crate::code::history::kept(chain, &self.published, &(parent..=parent), charge)?;
        let code = if kept.is_empty() || (parent != 0 && self.header_source(parent)?.is_none()) {
            None
        } else {
            selected_runtime_through(&self.published, number, number)?.1.code().map(H256)
        };
        Ok(HeadRuntime { code, declaration_key })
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
}

/// The run of held bodies in `allowed` from `first` on in `direction`.
fn body_extent(
    published: &Committed,
    allowed: &RangeInclusive<u32>,
    first: u32,
    direction: import::Direction,
    per_file: u32,
) -> Result<RangeInclusive<u32>, StoreError> {
    let mut last = None;
    let mut next = Some(first);
    // Bound: each step moves at least one block toward the end of `allowed`.
    while let Some(block) = next.filter(|block| allowed.contains(block)) {
        let Some(span) = published.holding(block).body_span(per_file)? else { break };
        (last, next) = match direction {
            import::Direction::Forward => (Some(*span.end()), span.end().checked_add(1)),
            import::Direction::Reverse => (Some(*span.start()), span.start().checked_sub(1)),
        };
    }
    let last = last.ok_or(StoreError::MissingHistory { block: first })?;
    Ok(match direction {
        import::Direction::Forward => first..=last.min(*allowed.end()),
        import::Direction::Reverse => last.max(*allowed.start())..=first,
    })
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
