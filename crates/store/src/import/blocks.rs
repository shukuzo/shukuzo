use core::fmt;
use core::num::NonZeroUsize;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::{Entry, StorageBytes, descendant_depths};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use trie_db::NodeCodec as _;
use trie_db::node::{Node, Value};

use crate::file::{self, Kind, Storage};
use crate::finality::{self, Finalized};
use crate::import::Direction;
use crate::pin::Pin;
use crate::{BlockTimes, StoreError};

mod extrinsics;
#[cfg(test)]
mod tests;

/// A block read with its body sources fixed at capture.
pub struct Blocks {
    at: (u32, H256),
    blocks: RangeInclusive<u32>,
    body_floor: u32,
    _core: Arc<crate::store::Core>,
    chain: Arc<crate::chain::Chain>,
    budget: Option<Arc<shukuzo_core::memory::Budget>>,
    hold: crate::store::Hold,
    headers: HeaderSources,
    bodies: Option<BodySources>,
    timestamps: Option<TimestampSources>,
    appended: u64,
    _charge: shukuzo_core::memory::Charge,
}

/// Which justification, if any, an exact header read returns.
#[derive(Debug, Clone, Copy)]
pub enum HeaderProof {
    /// The proof held in the captured read.
    Held,
    /// No proof.
    Omit,
}

/// Header files in the captured window and the original open rows.
struct HeaderSources {
    files: crate::store::Catalogue,
    rows: Arc<redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>,
    finalized: Option<u32>,
}

impl HeaderSources {
    fn capture(
        published: &crate::store::Committed,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let kind = Kind::Chain(file::Chain::Block);
        let files = published.published.catalogue.blocks(&[kind], blocks);
        charge.grow(files.slice_bytes()?)?;
        Ok(Self {
            files,
            rows: Arc::clone(published.block_rows()?),
            finalized: published.published.committed.map(|head| head.number()),
        })
    }
}

/// Only files overlapping the captured body range, with the original open rows.
struct BodySources {
    catalogue: crate::store::Catalogue,
    blocks: Arc<redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>,
    bodies: Arc<redb::ReadOnlyTable<crate::block::Key, &'static [u8]>>,
    coverage: parking_lot::Mutex<Option<Arc<crate::availability::Rows>>>,
}

impl BodySources {
    fn capture(
        published: &crate::store::Committed,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let catalogue = published.published.catalogue.blocks(
            &[
                Kind::Storage(Storage::Changes(Entry::Extrinsics)),
                Kind::Storage(Storage::Snapshot(Entry::Extrinsics)),
            ],
            blocks,
        );
        charge.grow(catalogue.slice_bytes()?)?;
        Ok(Self {
            catalogue,
            blocks: Arc::clone(published.block_rows()?),
            bodies: Arc::clone(published.body_rows()?),
            coverage: parking_lot::Mutex::new(None),
        })
    }

    fn availability(
        &self,
        head: u32,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Arc<crate::availability::Rows>, StoreError> {
        let mut coverage = self.coverage.lock();
        if let Some(rows) = coverage.as_ref() {
            return Ok(Arc::clone(rows));
        }
        let rows = Arc::new(crate::availability::bodies(
            &self.blocks,
            &self.catalogue,
            head,
            blocks,
            budget,
        )?);
        if budget.is_none() {
            *coverage = Some(Arc::clone(&rows));
        }
        Ok(rows)
    }
}

/// Timestamp reads keep only the overlapping Merkle files and the flat base and writes.
struct TimestampSources {
    files: crate::store::Catalogue,
    flat: Option<FlatMerkle>,
    kept: Vec<RangeInclusive<u32>>,
}

type TimestampRows = BTreeMap<u32, BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>>;

struct FlatMerkle {
    from: u32,
    table: redb::ReadOnlyTable<&'static [u8], crate::state::MerkleBytes>,
    writes: Vec<Arc<crate::state::Lineage>>,
}

impl TimestampSources {
    fn capture(
        published: &crate::store::Committed,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let facts = &published.published;
        let kind = Kind::Chain(file::Chain::Merkle);
        let files = facts.catalogue.blocks(&[kind], blocks);
        charge.grow(files.slice_bytes()?)?;
        let from = facts.drained();
        let flat = if from <= *blocks.end() {
            let mut writes = Vec::new();
            for (_, range, source) in &published.sources {
                if *range.start() > *blocks.end() {
                    break;
                }
                if *range.end() > from {
                    charge.reserve(&mut writes, 1)?;
                    writes.push(Arc::clone(source));
                }
            }
            Some(FlatMerkle {
                from,
                table: published.read.open_table(crate::store::MERKLE)?,
                writes,
            })
        } else {
            None
        };
        let kept = facts.states(*blocks.end());
        charge.grow(kept.capacity() * size_of::<RangeInclusive<u32>>())?;
        Ok(Self { files, flat, kept })
    }
}

/// A directional part of a body read, either a gap or a kept range and its first block.
type BodySelection = ControlFlow<RangeInclusive<u32>, (RangeInclusive<u32>, u32)>;

/// One directional read of bodies, ending at a count of blocks or a byte target.
#[derive(Clone, Copy)]
struct BodyWalk<'walk> {
    /// The blocks whose bodies are read.
    blocks: &'walk RangeInclusive<u32>,
    /// The order the blocks are read in.
    direction: Direction,
    /// The most bodies the read returns.
    max_blocks: usize,
    /// The byte target, which the last body may cross.
    max_bytes: usize,
}

/// Whether a timestamp row is the first of its fold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    /// The first row, whose key depth is read from its neighbours.
    First,
    /// A later row, whose key sits at full depth.
    Later,
}

impl fmt::Debug for Blocks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blocks").field("head", &self.at).field("blocks", &self.blocks).finish()
    }
}

impl Blocks {
    /// A hold of this view's owner at `block`, for a reader of the same capture.
    pub(crate) fn hold(&self, block: u32) -> crate::store::Hold {
        self.hold.at(block)
    }

    /// The query account already owning this captured block view, none for the node's own reads.
    pub fn budget(&self) -> Option<&Arc<shukuzo_core::memory::Budget>> {
        self.budget.as_ref()
    }

    /// The first block whose body this capture serves.
    pub(crate) fn body_floor(&self) -> u32 {
        self.body_floor
    }

    /// The captured block range.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.blocks.clone()
    }

    /// Binds the body coverage of a charged block capture before output admission.
    pub(crate) fn prepare_bodies(&mut self) -> Result<(), StoreError> {
        if let (Some(bodies), Some(budget)) = (&mut self.bodies, &self.budget) {
            let from = (*self.blocks.start()).max(self.body_floor);
            let coverage =
                bodies.availability(self.at.0, from..=*self.blocks.end(), Some(budget))?;
            *bodies.coverage.get_mut() = Some(coverage);
        }
        Ok(())
    }

    /// Refuses a capture whose head's kept header in `published` no longer has the captured
    /// identity, before any read.
    pub(crate) fn head(
        &self,
        block_rows: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        published: &crate::store::Committed,
    ) -> Result<(), StoreError> {
        if self.at.0 == 0 {
            return if self.chain.genesis_hash() == self.at.1 {
                Ok(())
            } else {
                Err(StoreError::RecordMismatch)
            };
        }
        let mut charge = crate::import::charge(self.budget.as_ref(), 0)?;
        let Some(finality::Row { header, proof: _, encoded: _ }) = finality::capture(
            &self.chain.genesis_hash(),
            block_rows,
            &published.published.catalogue,
            self.at.0,
            published.published.committed.map(|head| head.number()),
        )?
        .map(|source| {
            source.row(self.at.0, Some(self.appended), self.budget.as_ref(), &mut charge, None)
        })
        .transpose()?
        else {
            return Err(StoreError::MissingHeader { block: self.at.0 });
        };
        if header.hash() == self.at.1 { Ok(()) } else { Err(StoreError::RecordMismatch) }
    }

    /// Checks header coverage in the captured catalogue and open rows without decoding payloads.
    pub fn require_headers(&self, blocks: &RangeInclusive<u32>) -> Result<(), StoreError> {
        let at = &self.headers;
        let kind = Kind::Chain(file::Chain::Block);
        let last = u64::from(*blocks.end());
        let mut next = u64::from((*blocks.start()).max(1));
        while next <= last {
            // reason: `last` is a u32 block number.
            let number = u32::try_from(next).expect("a requested block fits its number type");
            let bounds = (kind.clone(), 0)..=(kind.clone(), number);
            let closed = at
                .files
                .nearest(&bounds, Direction::Reverse)
                .map(|(_, record)| *record.record().range.blocks().end())
                .filter(|end| *end >= number);
            next = match closed {
                Some(end) => u64::from(end) + 1,
                None => {
                    if crate::block::at(&at.rows, number, at.finalized)?.is_none() {
                        return Err(StoreError::MissingHeader { block: number });
                    }
                    next + 1
                }
            };
        }
        Ok(())
    }

    /// `reads` accumulates this iterator's native header reads, including failed point reads.
    /// Genesis and headers kept in the flat tables contribute no native reads.
    pub fn headers<'call>(
        &'call self,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        admit: &'call mut shukuzo_core::memory::Charge,
        reads: Option<&'call mut file::Reads>,
    ) -> HeaderSteps<'call> {
        self.headers_projected(blocks, direction, admit, reads, Some(self.appended))
    }

    /// The captured headers without loading their separate justification values.
    pub fn headers_without_proofs<'call>(
        &'call self,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        admit: &'call mut shukuzo_core::memory::Charge,
        reads: Option<&'call mut file::Reads>,
    ) -> HeaderSteps<'call> {
        self.headers_projected(blocks, direction, admit, reads, None)
    }

    fn headers_projected<'call>(
        &'call self,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        admit: &'call mut shukuzo_core::memory::Charge,
        reads: Option<&'call mut file::Reads>,
        appended: Option<u64>,
    ) -> HeaderSteps<'call> {
        let range =
            (*blocks.start()).max(*self.blocks.start())..=(*blocks.end()).min(*self.blocks.end());
        let next = if !range.is_empty() {
            Some(if direction == Direction::Reverse { *range.end() } else { *range.start() })
        } else {
            None
        };
        HeaderSteps { captured: self, next, range, direction, admit, reads, appended }
    }

    /// The first captured header from `from` through `range` in reading order, with its number.
    fn step(
        &self,
        from: u32,
        range: &RangeInclusive<u32>,
        direction: Direction,
        admit: &mut shukuzo_core::memory::Charge,
        reads: Option<&mut file::Reads>,
        appended: Option<u64>,
    ) -> Result<Option<(u32, finality::Row)>, StoreError> {
        let reverse = direction == Direction::Reverse;
        let block_rows = &self.headers.rows;
        let open = if reverse {
            crate::block::rows_in(block_rows, *range.start()..=from, self.at.0)?.next_back()
        } else {
            crate::block::rows_in(block_rows, from..=*range.end(), self.at.0)?.next()
        }
        .transpose()?
        .map(|(key, _)| key.value().number);
        let closed = closed_from(&self.headers.files, from, *range.end(), direction);
        let genesis = if range.contains(&0) && (reverse || from == 0) { Some(0) } else { None };
        let mut nearest: Option<u32> = None;
        for candidate in [open, closed, genesis].into_iter().flatten() {
            nearest = Some(match nearest {
                Some(best) if reverse => best.max(candidate),
                Some(best) => best.min(candidate),
                None => candidate,
            });
        }
        let Some(number) = nearest.filter(|number| range.contains(number)) else {
            return Ok(None);
        };
        let row = self.header_row(number, admit, reads, appended)?;
        Ok(Some((number, row)))
    }

    /// Reads exactly this block's header and any requested proof in the captured range.
    pub fn header_at(
        &self,
        number: u32,
        proof: HeaderProof,
        admit: &mut shukuzo_core::memory::Charge,
        reads: Option<&mut file::Reads>,
    ) -> Result<finality::Row, StoreError> {
        if !self.blocks.contains(&number) {
            return Err(StoreError::MissingHeader { block: number });
        }
        let appended = match proof {
            HeaderProof::Held => Some(self.appended),
            HeaderProof::Omit => None,
        };
        self.header_row(number, admit, reads, appended)
    }

    /// Reads a captured header and the proofs its captured revision holds.
    fn header_row(
        &self,
        number: u32,
        admit: &mut shukuzo_core::memory::Charge,
        reads: Option<&mut file::Reads>,
        appended: Option<u64>,
    ) -> Result<finality::Row, StoreError> {
        if number == 0 {
            let header = self.chain.genesis();
            finality::admission(admit, header.encoded_size())?;
            return finality::decoded_header(&header.encode(), 0, None, admit);
        }
        let headers = &self.headers;
        let kind = Kind::Chain(file::Chain::Block);
        let kept = headers
            .files
            .nearest(&((kind.clone(), 0)..=(kind.clone(), number)), Direction::Reverse)
            .filter(|(_, record)| record.record().range.blocks().contains(&number));
        let source = match kept {
            Some((_, record)) => {
                Some(finality::Source::File(record.held(&self.chain.genesis_hash(), &kind)))
            }
            None => crate::block::at(&headers.rows, number, headers.finalized)?
                .map(|(_, row)| finality::Source::Row(row)),
        };
        let Some(row) = source
            .map(|source| source.row(number, appended, self.budget.as_ref(), admit, reads))
            .transpose()?
        else {
            return Err(StoreError::MissingHeader { block: number });
        };
        self.header_identity(number, row, admit)
    }

    fn header_identity(
        &self,
        number: u32,
        row: finality::Row,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<finality::Row, StoreError> {
        if number == self.at.0 {
            finality::admission(admit, row.header.encoded_size())?;
            if row.header.hash() != self.at.1 {
                return Err(StoreError::RecordMismatch);
            }
        }
        Ok(row)
    }

    /// Emits the captured body changes and any snapshots those changes do not cover.
    pub(crate) fn files<Emit: FnMut(&Storage, RangeInclusive<u32>) -> Result<(), StoreError>>(
        &self,
        blocks: &RangeInclusive<u32>,
        served: u32,
        emit: &mut Emit,
    ) -> Result<(), StoreError> {
        let Some(bodies) = &self.bodies else { return Ok(()) };
        let catalogue = &bodies.catalogue;
        let changes = Kind::Storage(Storage::Changes(Entry::Extrinsics));
        for ((kind, _), record) in catalogue.range((changes.clone(), 0)..=(changes.clone(), served))
        {
            let held = *record.record().range.blocks().start()
                ..=served.min(*record.record().range.blocks().end());
            if *held.end() < *blocks.start() {
                continue;
            }
            let Kind::Storage(kind) = kind else { unreachable!("storage kind range") };
            emit(kind, held)?;
        }
        let snapshot = Kind::Storage(Storage::Snapshot(Entry::Extrinsics));
        for ((kind, from), record) in catalogue
            .range((snapshot.clone(), *blocks.start())..=(snapshot, *blocks.end()))
            .take_while(|((_, from), _)| *from <= served)
        {
            // A body snapshot supplies only its own block, unless a changes file has it.
            if catalogue
                .range((changes.clone(), 0)..=(changes.clone(), *from))
                .any(|(_, candidate)| candidate.record().range.blocks().contains(from))
            {
                continue;
            }
            let Kind::Storage(kind) = kind else { unreachable!("storage kind range") };
            emit(kind, record.record().range.blocks())?;
        }
        Ok(())
    }

    /// Authenticated bodies in the captured pruning window; empty bodies remain present.
    #[cfg(any(test, feature = "testing"))]
    pub fn bodies(
        &self,
        blocks: RangeInclusive<u32>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<BTreeMap<u32, Vec<Vec<u8>>>, StoreError> {
        let mut kept = BTreeMap::new();
        let mut next = blocks;
        while !next.is_empty() {
            let walk = BodyWalk {
                blocks: &next,
                direction: Direction::Forward,
                max_blocks: usize::MAX,
                max_bytes: usize::MAX,
            };
            let covered = self.fill_bodies(&walk, admit, None, &mut kept)?;
            let Some(first) = covered.end().checked_add(1) else { break };
            next = first..=*next.end();
        }
        Ok(kept)
    }

    /// A directional prefix containing complete bodies; the byte target may be crossed by
    /// its last body, whose successor's payload is not read.
    #[expect(
        clippy::type_complexity,
        reason = "one read must return both traversal progress and its native body map"
    )]
    pub fn bodies_batch(
        &self,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        max_blocks: NonZeroUsize,
        max_bytes: NonZeroUsize,
        admit: &mut shukuzo_core::memory::Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<(RangeInclusive<u32>, BTreeMap<u32, Vec<Vec<u8>>>)>, StoreError> {
        if blocks.is_empty() {
            return Ok(None);
        }
        let mut kept = BTreeMap::new();
        let walk = BodyWalk {
            blocks: &blocks,
            direction,
            max_blocks: max_blocks.get(),
            max_bytes: max_bytes.get(),
        };
        let covered = self.fill_bodies(&walk, admit, active, &mut kept)?;
        Ok(Some((covered, kept)))
    }

    fn fill_bodies(
        &self,
        walk: &BodyWalk<'_>,
        admit: &mut shukuzo_core::memory::Charge,
        active: Option<&dyn Fn() -> bool>,
        kept: &mut BTreeMap<u32, Vec<Vec<u8>>>,
    ) -> Result<RangeInclusive<u32>, StoreError> {
        let BodyWalk { blocks: requested, direction, max_blocks, max_bytes } = *walk;
        crate::import::require_active(active)?;
        let (selected, first) = match self.body_selection(requested, direction)? {
            ControlFlow::Break(covered) => return Ok(covered),
            ControlFlow::Continue(selection) => selection,
        };
        let Some(bodies) = &self.bodies else {
            return Err(StoreError::MissingBody { block: first });
        };
        let Some((source, selected)) =
            crate::import::cursor::body_source(&selected, first, direction, &bodies.catalogue)
        else {
            return Err(StoreError::MissingBody { block: first });
        };
        let part = BodyWalk { blocks: &selected, direction, max_blocks, max_bytes };
        match source {
            crate::import::cursor::Source::File { kind: file, record } => {
                let pin = record.held(&self.chain.genesis_hash(), &file);
                bodies_batch(&pin, &part, kept, self.budget.as_ref(), admit, active)
            }
            crate::import::cursor::Source::Bodies => {
                let last = self.read_body_rows(bodies, &part, kept, admit, active)?;
                Ok(last.map(|last| cover(requested, direction, last)).unwrap_or(selected))
            }
            crate::import::cursor::Source::Generation(_)
            | crate::import::cursor::Source::Snapshot => {
                // reason: the Extrinsics source selector returns only native body files or local bodies.
                unreachable!("non-body source for Extrinsics")
            }
        }
    }

    /// The part of `requested` that holds no readable body, ending the read, or the captured
    /// range to read with the block it starts from.
    fn body_selection(
        &self,
        requested: &RangeInclusive<u32>,
        direction: Direction,
    ) -> Result<BodySelection, StoreError> {
        let reverse = direction == Direction::Reverse;
        let first = if reverse { *requested.end() } else { *requested.start() };
        let body_start = (*self.blocks.start()).max(self.body_floor);
        let body_end = *self.blocks.end();
        if first < body_start {
            return Ok(ControlFlow::Break(if reverse {
                requested.clone()
            } else {
                cover(requested, direction, (*requested.end()).min(body_start.saturating_sub(1)))
            }));
        }
        if first > body_end {
            return Ok(ControlFlow::Break(if reverse {
                cover(requested, direction, (*requested.start()).max(body_end.saturating_add(1)))
            } else {
                requested.clone()
            }));
        }
        let Some(bodies) = &self.bodies else {
            return Err(StoreError::MissingBody { block: first });
        };
        let availability =
            bodies.availability(self.at.0, body_start..=body_end, self.budget.as_ref())?;
        // reason: the captured body rows begin at body_start, and first is within this range.
        let index = availability.as_slice().partition_point(|row| row.at <= first) - 1;
        let crate::availability::Row { at: start, available, absent: _ } =
            availability.as_slice().get(index).expect("the partition index is inside the rows");
        let end = match availability.as_slice().get(index + 1) {
            Some(next) => next.at - 1,
            None => body_end,
        };
        let selected = (*requested.start()).max(*start).max(body_start)
            ..=(*requested.end()).min(end).min(body_end);
        if !available.contains(&Entry::Extrinsics) {
            let last = if reverse { *selected.start() } else { *selected.end() };
            return Ok(ControlFlow::Break(cover(requested, direction, last)));
        }
        Ok(ControlFlow::Continue((selected, first)))
    }

    /// Reads the bodies of `walk`'s range from the local rows into `kept`, returning the block
    /// whose body reached a limit, or none when the whole range was read.
    fn read_body_rows(
        &self,
        tables: &BodySources,
        walk: &BodyWalk<'_>,
        kept: &mut BTreeMap<u32, Vec<Vec<u8>>>,
        admit: &mut shukuzo_core::memory::Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<u32>, StoreError> {
        let BodyWalk { blocks: selected, direction, max_blocks, max_bytes } = *walk;
        let reverse = direction == Direction::Reverse;
        let mut blocks = crate::import::cursor::ordered(
            crate::block::rows_in(&tables.blocks, selected.clone(), self.at.0)?,
            direction,
        );
        let mut count = 0_usize;
        let mut bytes = 0_usize;
        let mut expected = Some(if reverse { *selected.end() } else { *selected.start() });
        loop {
            crate::import::require_active(active)?;
            let row = blocks.next();
            let Some(row) = row else { break };
            let (key, row) = row?;
            let key = key.value();
            if expected != Some(key.number) {
                return Err(StoreError::MissingBody { block: expected.unwrap_or(key.number) });
            }
            if row.value().body.is_none() {
                return Err(StoreError::MissingBody { block: key.number });
            }
            let Some(body) = tables.bodies.get(key)? else { return Err(StoreError::MissingRecord) };
            let extrinsics = crate::block::extrinsics(body.value(), crate::block::damaged)?;
            let length = usize::try_from(extrinsics.left()).expect("a block count fits in usize");
            let extrinsics = extrinsics.map(|extrinsic| extrinsic.map(|(encoded, _)| encoded));
            let _ =
                kept.insert(key.number, extrinsics::body(length, extrinsics, admit, &mut bytes)?);
            count += 1;
            if count >= max_blocks || bytes >= max_bytes {
                return Ok(Some(key.number));
            }
            expected =
                (if reverse { key.number.checked_sub(1) } else { key.number.checked_add(1) })
                    .filter(|next| selected.contains(next));
        }
        if let Some(block) = expected {
            return Err(StoreError::MissingBody { block });
        }
        Ok(None)
    }

    /// The timestamp storage value in force over each interval of `states`, from merkle values.
    #[expect(
        clippy::type_complexity,
        reason = "timestamp intervals keep optional inline or hashed bytes"
    )]
    pub fn timestamps(
        &self,
        states: RangeInclusive<u32>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<(RangeInclusive<u32>, Option<StorageBytes<Vec<u8>>>)>, StoreError> {
        let Some((key, _)) = self.chain.extension().timestamp() else { return Ok(Vec::new()) };
        self.timestamp_values(key, states, admit)
    }

    /// Refuses any gap in the captured post-states that supply timestamps.
    pub fn require_timestamp_states(&self, states: &RangeInclusive<u32>) -> Result<(), StoreError> {
        let Some(sources) = &self.timestamps else {
            return Err(StoreError::MissingHistory { block: *states.start() });
        };
        crate::store::require_kept(&sources.kept, states)
    }

    /// The captured intervals over which the declared timestamp key holds a value.
    #[expect(
        clippy::type_complexity,
        reason = "timestamp intervals keep optional inline or hashed bytes"
    )]
    pub fn timestamps_for_key(
        &self,
        key: &[u8; size_of::<H256>()],
        states: RangeInclusive<u32>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<(RangeInclusive<u32>, Option<StorageBytes<Vec<u8>>>)>, StoreError> {
        self.require_timestamp_states(&states)?;
        self.timestamp_values(key, states, admit)
    }

    #[expect(
        clippy::type_complexity,
        reason = "timestamp intervals keep optional inline or hashed bytes"
    )]
    fn timestamp_values(
        &self,
        key: &[u8; size_of::<H256>()],
        states: RangeInclusive<u32>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<(RangeInclusive<u32>, Option<StorageBytes<Vec<u8>>>)>, StoreError> {
        let states =
            (*states.start()).max(*self.blocks.start())..=(*states.end()).min(*self.blocks.end());
        if states.is_empty() {
            return Ok(Vec::new());
        }
        let Some(sources) = &self.timestamps else {
            return Err(StoreError::MissingHistory { block: *states.start() });
        };
        finality::admission(
            admit,
            crate::availability::tree_bytes::<(u32, Option<StorageBytes<Vec<u8>>>)>(1)?,
        )?;
        let mut values = BTreeMap::from([(0, None)]);
        let through = self.timestamp_files(&states, &sources.files, key, admit, &mut values)?;
        if let Some(flat) = &sources.flat {
            Self::timestamp_flat(&states, flat, key.as_slice(), through, admit, &mut values)?;
        }
        timestamp_intervals(&states, values, admit)
    }

    /// Folds the timestamp values of the merkle files overlapping `states` into `values`,
    /// returning the last block they cover.
    fn timestamp_files(
        &self,
        states: &RangeInclusive<u32>,
        files: &crate::store::Catalogue,
        key: &[u8],
        admit: &mut shukuzo_core::memory::Charge,
        values: &mut BTreeMap<u32, Option<StorageBytes<Vec<u8>>>>,
    ) -> Result<Option<u32>, StoreError> {
        let mut through: Option<u32> = None;
        let kind = Kind::Chain(file::Chain::Merkle);
        for (_, record) in files {
            let file::Domain { first, last } = file::domain(&kind, &record.record().range);
            let range = first..=last;
            if *range.start() > *states.end() || range.end() < states.start() {
                continue;
            }
            let pin = record.held(&self.chain.genesis_hash(), &kind);
            if let Some(after) =
                through.filter(|end| *range.start() <= *end).and_then(|end| end.checked_add(1))
            {
                let _ = values.remove(&after);
            }
            if !values.contains_key(range.start()) {
                finality::admission(
                    admit,
                    crate::availability::tree_bytes::<(u32, Option<StorageBytes<Vec<u8>>>)>(1)?,
                )?;
            }
            let _ = values.insert(*range.start(), None);
            through = through.max(Some(*range.end()));
            if let Some(after) = through.and_then(|end| end.checked_add(1)) {
                if !values.contains_key(&after) {
                    finality::admission(
                        admit,
                        crate::availability::tree_bytes::<(u32, Option<StorageBytes<Vec<u8>>>)>(1)?,
                    )?;
                }
                let _ = values.insert(after, None);
            }
            let selected =
                (*range.start()).max(*states.start())..=(*range.end()).min(*states.end());
            read_timestamps(&pin, *range.start(), selected, key, values, admit)?;
        }
        Ok(through)
    }

    /// Folds the timestamp values of the flat tables, read at the drained point and rolled
    /// forward through `states`, into `values`.
    fn timestamp_flat(
        states: &RangeInclusive<u32>,
        flat: &FlatMerkle,
        key: &[u8],
        through: Option<u32>,
        admit: &mut shukuzo_core::memory::Charge,
        values: &mut BTreeMap<u32, Option<StorageBytes<Vec<u8>>>>,
    ) -> Result<(), StoreError> {
        let from = flat.from;
        if from <= *states.end() {
            // reason: the key's depth at the drained point follows from its two neighbours alone.
            let table = &flat.table;
            let mut parent = BTreeMap::new();
            if let Some(value) = table.get(key)? {
                parent_node(&mut parent, key, &value.value(), admit)?;
            }
            let before = table.range::<&[u8]>(..key)?.next_back();
            let next = table.range::<&[u8]>((Bound::Excluded(key), Bound::Unbounded))?.next();
            for row in before.into_iter().chain(next) {
                let (name, value) = row?;
                parent_node(&mut parent, name.value(), &value.value(), admit)?;
            }
            finality::admission(
                admit,
                crate::availability::tree_bytes::<(
                    u32,
                    BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>,
                )>(1)?,
            )?;
            let mut rows = TimestampRows::from([(from, parent)]);
            flat.changes_through(key, *states.end(), &mut rows, admit)?;
            if let Some(after) = through
                .filter(|end| from <= end.saturating_add(1))
                .and_then(|end| end.checked_add(1))
            {
                let _ = values.remove(&after);
            }
            if !values.contains_key(&from) {
                finality::admission(
                    admit,
                    crate::availability::tree_bytes::<(u32, Option<StorageBytes<Vec<u8>>>)>(1)?,
                )?;
            }
            let _ = values.insert(from, None);
            fold_timestamps(rows, key, values, admit)?;
        }
        Ok(())
    }
}

impl FlatMerkle {
    /// Adds the selected timestamp writes after the base, through `end`.
    fn changes_through(
        &self,
        key: &[u8],
        end: u32,
        rows: &mut TimestampRows,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        for source in &self.writes {
            for changes in source.changes() {
                let number = changes.number();
                if number <= self.from {
                    continue;
                }
                if number > end {
                    return Ok(());
                }
                let Some(row) = crate::generation::merkle_written(changes, key) else { continue };
                let value = row.value;
                #[expect(
                    clippy::disallowed_methods,
                    reason = "a deletion has no value bytes to keep"
                )]
                finality::admission(
                    admit,
                    key.len()
                        + value.map_or(0, |value| value.bytes.len())
                        + crate::availability::tree_bytes::<(
                            Vec<u8>,
                            Option<StorageBytes<Vec<u8>>>,
                        )>(2)?,
                )?;
                let _ = rows
                    .entry(number)
                    .or_insert(BTreeMap::new())
                    .insert(Vec::from(key), value.map(StorageBytes::into_owned));
            }
        }
        Ok(())
    }
}

/// Captures the headers, body sources and appended proof count of `published` under `hold`.
pub(crate) fn capture_view(
    view: &crate::ReadView,
    head: &Finalized,
    blocks: RangeInclusive<u32>,
    hold: crate::store::Hold,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    block_times: BlockTimes,
) -> Result<Blocks, StoreError> {
    let head_number = head.header().number;
    crate::availability::requested(&blocks, head_number)?;
    let store = view.store();
    let published = view.committed();
    let requested = published.published.first_body(store.pruning(), view.pin_floor());
    let body_floor = match &hold {
        crate::store::Hold::Work(lease) => requested.min(lease.number()),
        crate::store::Hold::Read(_) | crate::store::Hold::Captured(_) => requested,
    };
    let mut charge = crate::import::charge(budget, size_of::<Blocks>() + 2 * size_of::<usize>())?;
    let body_range = (*blocks.start()).max(body_floor)..=*blocks.end();
    let bodies = if !body_range.is_empty() {
        Some(BodySources::capture(published, &body_range, &mut charge)?)
    } else {
        None
    };
    let timestamps = match block_times {
        BlockTimes::Included => Some(TimestampSources::capture(published, &blocks, &mut charge)?),
        BlockTimes::Omitted => None,
    };
    let headers = HeaderSources::capture(published, &blocks, &mut charge)?;
    Ok(Blocks {
        at: (head_number, head.hash()),
        blocks,
        body_floor,
        _core: Arc::clone(store.core()),
        chain: Arc::clone(store.chain()),
        budget: budget.cloned(),
        hold: hold.captured(),
        headers,
        bodies,
        timestamps,
        appended: u64::from(published.published.appended),
        _charge: charge,
    })
}

/// Headers of a captured range in reading order, one kept header per step.
pub struct HeaderSteps<'capture> {
    captured: &'capture Blocks,
    next: Option<u32>,
    range: RangeInclusive<u32>,
    direction: Direction,
    admit: &'capture mut shukuzo_core::memory::Charge,
    reads: Option<&'capture mut file::Reads>,
    appended: Option<u64>,
}

impl fmt::Debug for HeaderSteps<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeaderSteps")
            .field("next", &self.next)
            .field("range", &self.range)
            .field("direction", &self.direction)
            .finish_non_exhaustive()
    }
}

impl Iterator for HeaderSteps<'_> {
    type Item = Result<finality::Row, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let from = self.next?;
        let step = self
            .captured
            .step(
                from,
                &self.range,
                self.direction,
                self.admit,
                self.reads.as_deref_mut(),
                self.appended,
            )
            .transpose()?;
        self.next = match &step {
            Ok((number, _)) => (if self.direction == Direction::Reverse {
                number.checked_sub(1)
            } else {
                number.checked_add(1)
            })
            .filter(|number| self.range.contains(number)),
            Err(_) => None,
        };
        Some(step.map(|(_, row)| row))
    }
}

/// The part of `requested` from its reading-order start through `last`.
fn cover(requested: &RangeInclusive<u32>, direction: Direction, last: u32) -> RangeInclusive<u32> {
    match direction {
        Direction::Reverse => last..=*requested.end(),
        Direction::Forward => *requested.start()..=last,
    }
}

/// The nearest header in the captured files, in the direction of the read.
fn closed_from(
    files: &crate::store::Catalogue,
    from: u32,
    end: u32,
    direction: Direction,
) -> Option<u32> {
    let kind = Kind::Chain(file::Chain::Block);
    let below = files
        .nearest(&((kind.clone(), 0)..=(kind.clone(), from)), Direction::Reverse)
        .map(|(_, record)| record.record().range.blocks());
    if direction == Direction::Reverse {
        return below.map(|blocks| from.min(*blocks.end()));
    }
    if below.is_some_and(|blocks| blocks.contains(&from)) {
        return Some(from);
    }
    let after = from.checked_add(1)?;
    files
        .nearest(&((kind.clone(), after)..=(kind, end)), Direction::Forward)
        .map(|((_, first), _)| *first)
}

fn bodies_batch(
    pin: &Pin<'_>,
    walk: &BodyWalk<'_>,
    output: &mut BTreeMap<u32, Vec<Vec<u8>>>,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    admit: &mut shukuzo_core::memory::Charge,
    active: Option<&dyn Fn() -> bool>,
) -> Result<RangeInclusive<u32>, StoreError> {
    let (region, opening) = pin.region()?;
    let workspace = pin.region_bytes(&region)?;
    let _reader_guard = crate::import::charge(budget, workspace)?;
    let selected = walk.blocks;
    let single = selected.start() == selected.end();
    let _prefix_guard = crate::import::charge(budget, usize::from(single) * size_of::<u32>())?;
    let rows = file::raw::paged::rows::BlockRows::new(
        pin.opened(&region, opening, workspace)?,
        selected.clone(),
        if single { Some(Vec::from(selected.start().to_be_bytes())) } else { None },
        walk.direction,
    );
    extrinsics::read_batch(rows, walk, output, budget, admit, active)
}

/// Adds the merkle node `name` holding `value` to the flat parent rows, admitted first.
fn parent_node(
    parent: &mut BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>,
    name: &[u8],
    value: &StorageBytes<&[u8]>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    finality::admission(
        admit,
        name.len()
            + value.bytes.len()
            + crate::availability::tree_bytes::<(Vec<u8>, Option<StorageBytes<Vec<u8>>>)>(1)?,
    )?;
    let _ = parent.insert(
        Vec::from(name),
        Some(StorageBytes { hashed: value.hashed, bytes: Vec::from(value.bytes) }),
    );
    Ok(())
}

#[expect(
    clippy::type_complexity,
    reason = "timestamp intervals keep optional inline or hashed bytes"
)]
fn timestamp_intervals(
    states: &RangeInclusive<u32>,
    values: BTreeMap<u32, Option<StorageBytes<Vec<u8>>>>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<(RangeInclusive<u32>, Option<StorageBytes<Vec<u8>>>)>, StoreError> {
    let mut values = values.into_iter().peekable();
    let mut output = Vec::new();
    while let Some((first, value)) = values.next() {
        let to = match values.peek() {
            Some((next, _)) => next - 1,
            None => *states.end(),
        };
        if first <= *states.end() && to >= *states.start() {
            if output.len() == output.capacity() {
                let additional = output.capacity().max(1);
                finality::admission(
                    admit,
                    additional * size_of::<(RangeInclusive<u32>, Option<StorageBytes<Vec<u8>>>)>(),
                )?;
                output.reserve_exact(additional);
            }
            output.push((first.max(*states.start())..=to.min(*states.end()), value));
        }
    }
    Ok(output)
}

/// Reads the version at the window start, then only the selected key's writes within the window.
fn read_timestamps(
    pin: &Pin<'_>,
    base: u32,
    blocks: RangeInclusive<u32>,
    key: &[u8],
    output: &mut BTreeMap<u32, Option<StorageBytes<Vec<u8>>>>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let (region, opening) = pin.region()?;
    let workspace = pin.region_bytes(&region)?;
    let mut working = crate::import::charge(admit.budget(), workspace)?;
    let start = *blocks.start();
    let mut pages = pin.opened(&region, opening, workspace)?;
    let seed = if let Some(selected) = pages.select(key, start)? {
        let bytes = key.len().checked_add(selected.payload()).ok_or(StoreError::SizeOverflow)?;
        finality::admission(&mut working, bytes)?;
        Some(pages.row::<file::raw::Row>(key, &selected, bytes)?)
    } else {
        None
    };
    drop(pages);
    if let Some(row) = seed {
        let depth = if row.block == base {
            crate::inventory::base_depth(
                pin,
                workspace,
                base,
                key,
                &mut |bytes| finality::admission(&mut working, bytes),
                &|| false,
            )?
            .expect("an uncancelled seed read has a depth")
        } else {
            key.len() * 2
        };
        let encoded = file::storage(row.payload())?.map(|node| node.bytes);
        let value = timestamp_node(encoded, key, depth, admit)?;
        record_timestamp(output, start, value, admit)?;
    }

    if start < *blocks.end() {
        let mut rows = pin.scan_keys(workspace, start + 1..=*blocks.end(), None)?;
        finality::admission(&mut working, 2 * key.len())?;
        rows.seek_versions(Vec::from(key));
        let mut capacity = rows.key_scan_bytes()?;
        finality::admission(&mut working, capacity)?;
        while let Some(required) = rows.required()? {
            if required > capacity {
                finality::admission(&mut working, required - capacity)?;
                capacity = required;
            }
            let Some(batch) = rows.read(required)? else { break };
            for row in batch {
                let encoded = file::storage(row.payload())?.map(|node| node.bytes);
                let value = timestamp_node(encoded, key, key.len() * 2, admit)?;
                record_timestamp(output, row.block, value, admit)?;
            }
        }
    }
    Ok(())
}

fn record_timestamp(
    values: &mut BTreeMap<u32, Option<StorageBytes<Vec<u8>>>>,
    block: u32,
    value: Option<StorageBytes<Vec<u8>>>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    if !values.contains_key(&block) {
        finality::admission(
            admit,
            crate::availability::tree_bytes::<(u32, Option<StorageBytes<Vec<u8>>>)>(1)?,
        )?;
    }
    let _ = values.insert(block, value);
    Ok(())
}

fn fold_timestamps(
    rows: TimestampRows,
    id: &[u8],
    output: &mut BTreeMap<u32, Option<StorageBytes<Vec<u8>>>>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let key = id;
    let mut position = Position::First;
    let mut value: Option<StorageBytes<Vec<u8>>> = None;
    for (number, changes) in rows {
        if position == Position::First || changes.contains_key(key) {
            value = timestamp_value(&changes, key, position, admit)?;
        }
        position = Position::Later;
        #[expect(
            clippy::disallowed_methods,
            reason = "an absent timestamp carries no inline or hashed value bytes"
        )]
        finality::admission(admit, value.as_ref().map_or(0, |value| value.bytes.len()))?;
        record_timestamp(output, number, value.clone(), admit)?;
    }
    Ok(())
}

/// The timestamp value `changes` stores under `key`, none for a deletion or an absent key.
fn timestamp_value(
    changes: &BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>,
    key: &[u8],
    position: Position,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<StorageBytes<Vec<u8>>>, StoreError> {
    let Some(Some(node)) = changes.get(key) else { return Ok(None) };
    let depth = match position {
        Position::First => key_depth(changes, key, admit)?,
        Position::Later => key.len() * 2,
    };
    timestamp_node(Some(node.bytes.as_slice()), key, depth, admit)
}

fn timestamp_node(
    encoded: Option<&[u8]>,
    key: &[u8],
    depth: usize,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<StorageBytes<Vec<u8>>>, StoreError> {
    let Some(encoded) = encoded else { return Ok(None) };
    finality::admission(admit, encoded.len())?;
    let (partial, value) = match sp_trie::NodeCodec::<BlakeTwo256>::decode(encoded)
        .map_err(shukuzo_core::merkle::MerkleError::from)?
    {
        Node::Leaf(partial, value) => (partial, Some(value)),
        Node::NibbledBranch(partial, _, value) => (partial, value),
        Node::Empty | Node::Extension(..) | Node::Branch(..) => {
            unreachable!("stored boundary node")
        }
    };
    // A longer partial belongs to a descendant, not to the timestamp key itself.
    Ok(value.filter(|_| partial.len() == key.len() * 2 - depth).map(|value| match value {
        Value::Inline(value) => StorageBytes::inline(Vec::from(value)),
        Value::Node(value) => StorageBytes::hashed(Vec::from(value)),
    }))
}

/// The depth of `key` among the keys of `changes`, from its neighbours.
#[expect(
    clippy::disallowed_methods,
    reason = "one bound of each range is unbounded, so the bounds cannot be inverted"
)]
fn key_depth(
    changes: &BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>,
    key: &[u8],
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<usize, StoreError> {
    let before = changes
        .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
        .next_back()
        .map(|(key, _)| key.as_slice());
    let after = changes
        .range::<[u8], _>((Bound::Excluded(key), Bound::Unbounded))
        .next()
        .map(|(key, _)| key.as_slice());
    let index = usize::from(before.is_some());
    finality::admission(admit, 3 * size_of::<usize>())?;
    let depths = descendant_depths(before.into_iter().chain(core::iter::once(key)).chain(after));
    Ok(*depths.get(index).expect("a depth is listed for every key"))
}
