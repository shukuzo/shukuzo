use core::fmt;
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;

use crate::code::{self, declared};
use crate::file::{self, Storage};
use crate::finality::Finalized;
use crate::import::Direction;
use crate::import::index::domain::TypeDomain;
use crate::import::index::identity::Occurrence;
use crate::import::index::{LookupEncoding, Rows, items};
use crate::store::{Committed, Core};
use crate::{ReadView, StoreError, availability};

// The single-row batch's Vec reserves four slots for this row type.
const ROW_SLOTS: usize = 4;

/// Complete canonical Index sources for one relation at one captured chain point: the files of
/// the closed ranges and the open blocks' committed rows.
pub struct Index {
    core: Arc<Core>,
    published: Arc<Committed>,
    head: u32,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    coverage: Coverage,
    charge: Charge,
}

struct Coverage {
    occurrence: Occurrence,
    changes: file::Kind,
    genesis: Option<file::Kind>,
    /// The first block no file covers, where the open rows begin.
    open: Option<u32>,
    /// The open blocks' rows, in block order.
    tail: Vec<crate::state::BlockOverlay>,
}

impl Coverage {
    fn at(&self, block: u32) -> &file::Kind {
        if block == 0
            && let Some(genesis) = &self.genesis
        {
            return genesis;
        }
        &self.changes
    }

    fn filed(&self, block: u32) -> bool {
        self.open.is_none_or(|open| block < open)
    }
}

/// One source of an [`Index`]: a closed range's file or open rows held in memory.
enum Piece<'index> {
    File { kind: &'index file::Kind, kept: &'index crate::pin::Kept, blocks: RangeInclusive<u32> },
    Open { tail_index: usize, blocks: RangeInclusive<u32> },
}

struct CoverageCursor {
    from: Option<u32>,
    blocks: RangeInclusive<u32>,
    pending: Option<RangeInclusive<u32>>,
    direction: Direction,
}

impl CoverageCursor {
    fn new(blocks: RangeInclusive<u32>, direction: Direction) -> Self {
        let from = match direction {
            Direction::Forward => *blocks.start(),
            Direction::Reverse => *blocks.end(),
        };
        Self { from: Some(from), blocks, pending: None, direction }
    }

    fn skip_to(&mut self, target: u32) {
        // Bound: advances past at most `blocks` and one `pending` range.
        loop {
            let within = match self.direction {
                Direction::Forward => target <= *self.blocks.end(),
                Direction::Reverse => target >= *self.blocks.start(),
            };
            if within {
                self.clamp(target);
                return;
            }
            let Some(next_blocks) = self.pending.take() else {
                self.from = None;
                return;
            };
            self.from = Some(match self.direction {
                Direction::Forward => *next_blocks.start(),
                Direction::Reverse => *next_blocks.end(),
            });
            self.blocks = next_blocks;
        }
    }

    fn clamp(&mut self, target: u32) {
        match self.direction {
            Direction::Forward => {
                let start = (*self.blocks.start()).max(target);
                self.blocks = start..=*self.blocks.end();
                if let Some(from) = self.from {
                    self.from = Some(from.max(target));
                }
            }
            Direction::Reverse => {
                let end = (*self.blocks.end()).min(target);
                self.blocks = *self.blocks.start()..=end;
                if let Some(from) = self.from {
                    self.from = Some(from.min(target));
                }
            }
        }
    }

    fn next<'index>(&mut self, index: &'index Index) -> Option<(Piece<'index>, bool)> {
        let switched = if self.from.is_none()
            && let Some(next_blocks) = self.pending.take()
        {
            self.from = Some(match self.direction {
                Direction::Forward => *next_blocks.start(),
                Direction::Reverse => *next_blocks.end(),
            });
            self.blocks = next_blocks;
            true
        } else {
            false
        };
        let from = self.from?;
        let coverage = &index.coverage;
        let (piece, blocks) = if coverage.filed(from) {
            let ((kind, _), kept) =
                covered(&index.published.published.catalogue, coverage.at(from), from)
                    .expect("preparation validated this immutable cover");
            let range = kept.record().range.blocks();
            let first = (*range.start()).max(*self.blocks.start());
            let mut last = (*range.end()).min(*self.blocks.end());
            if let Some(open) = coverage.open {
                last = last.min(open - 1);
            }
            let blocks = first..=last;
            (Piece::File { kind, kept, blocks: blocks.clone() }, blocks)
        } else {
            let tail_index = coverage.tail.partition_point(|block| block.number() < from);
            let blocks = from..=from;
            (Piece::Open { tail_index, blocks: blocks.clone() }, blocks)
        };
        let next = match self.direction {
            Direction::Forward => blocks.end().checked_add(1),
            Direction::Reverse => blocks.start().checked_sub(1),
        };
        self.from = next.filter(|next| self.blocks.contains(next));
        Some((piece, switched))
    }
}

impl fmt::Debug for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Index").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

impl Index {
    /// The blocks the index spans.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.blocks.clone()
    }

    /// The posting source names for the run containing `block`, held by `charge`.
    pub fn source_names(
        &self,
        block: u32,
        charge: &mut Charge,
    ) -> Result<(RangeInclusive<u32>, Arc<declared::Definition>), StoreError> {
        index_definition(&self.published, self.head, &self.entry, block, charge)
    }

    /// The declarations a reader needs to encode its literal at this block.
    pub fn declarations(
        &self,
        block: u32,
        charge: &mut Charge,
    ) -> Result<LookupDeclarations, StoreError> {
        lookup_declarations(&self.published, &self.entry, self.coverage.occurrence, block, charge)
    }

    /// Opens an owned cursor over one occurrence kind and covered interval, borrowing the index
    /// only during each advance.
    pub fn cursor_in(
        &self,
        blocks: RangeInclusive<u32>,
        prefix: &[u8],
        direction: Direction,
        limit: usize,
        admission: &Charge,
    ) -> Result<Candidates, StoreError> {
        availability::nonempty(&blocks)?;
        if blocks.start() < self.blocks.start() || blocks.end() > self.blocks.end() {
            return Err(StoreError::InvalidRange);
        }
        let charge = self.workspace(admission, prefix.len())?;
        Ok(Candidates {
            prefix: Vec::from(prefix),
            outer_blocks: blocks.clone(),
            files: CoverageCursor::new(blocks, direction),
            current: None,
            previous: None,
            piece: None,
            items: None,
            names: None,
            working: None,
            left: limit,
            completed_bytes: 0,
            last_delivered: None,
            resume: None,
            done: false,
            charge,
        })
    }

    /// Holds a read in the recipient's account and in the preparation's account when distinct.
    fn workspace(&self, recipient: &Charge, bytes: usize) -> Result<Workspace, StoreError> {
        let output = crate::import::charge(recipient.budget(), bytes)?;
        let prepared = if crate::import::same(self.charge.budget(), recipient.budget()) {
            None
        } else {
            self.charge.budget().map(|budget| budget.charge(bytes)).transpose()?
        };
        Ok(Workspace { output, prepared })
    }
}

/// Reservations for one read, released together unless the output moves to the recipient.
struct Workspace {
    output: Charge,
    prepared: Option<Charge>,
}

/// Stateless logical position of a [`Candidates`] cursor, invariant across open-tail drains into
/// closed index files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidatePosition(CandidateMark);

#[derive(Debug, Clone, PartialEq, Eq)]
enum CandidateMark {
    Done,
    Start {
        blocks: RangeInclusive<u32>,
    },
    After {
        piece: RangeInclusive<u32>,
        after_piece: Option<RangeInclusive<u32>>,
        member: Vec<u8>,
        block: u32,
        in_block: usize,
        continues: bool,
    },
}

impl CandidatePosition {
    /// Whether the posting cursor has reached the end of its block range.
    pub const fn is_done(&self) -> bool {
        matches!(self.0, CandidateMark::Done)
    }

    /// Heap bytes retained by the resume member key.
    pub fn bytes(&self) -> usize {
        match &self.0 {
            CandidateMark::After {
                piece: _,
                after_piece: _,
                member,
                block: _,
                in_block: _,
                continues: _,
            } => member.capacity(),
            CandidateMark::Done | CandidateMark::Start { blocks: _ } => 0,
        }
    }

    const fn exhausted() -> Self {
        Self(CandidateMark::Done)
    }
}

struct LastDelivered {
    piece: RangeInclusive<u32>,
    member: Vec<u8>,
    block: u32,
    in_block: usize,
    continues: bool,
}

struct ResumePoint {
    member: Vec<u8>,
    block: u32,
    skip_remaining: usize,
    delivered_before: usize,
    continues: bool,
    single_block: bool,
}

/// Owned cursor state for a prefix scan over an [`Index`].
pub struct Candidates {
    prefix: Vec<u8>,
    outer_blocks: RangeInclusive<u32>,
    files: CoverageCursor,
    current: Option<Reading>,
    previous: Option<Arc<crate::pin::CheckedRegion>>,
    piece: Option<RangeInclusive<u32>>,
    items: Option<(items::Cursor, Charge)>,
    names: Option<items::Sources>,
    working: Option<Workspace>,
    left: usize,
    completed_bytes: u64,
    last_delivered: Option<LastDelivered>,
    resume: Option<ResumePoint>,
    done: bool,
    #[expect(dead_code, reason = "holds the prefix scan reservations until the scan drops")]
    charge: Workspace,
}

enum OpenStart {
    Prefix,
    Included(Vec<u8>),
    Excluded(Vec<u8>),
}

/// The piece a [`Candidates`] reads: a file's rows under the prefix, or the open rows from the
/// prefix's first key with the blocks they may hold.
#[expect(
    clippy::large_enum_variant,
    reason = "a candidate list holds one reading at a time, so boxing the file cursor would save no space and add an allocation per file"
)]
enum Reading {
    File { rows: file::raw::paged::rows::KeyRows<'static>, domain_first: u32 },
    Open { tail: usize, start: OpenStart },
}

impl fmt::Debug for Candidates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidates")
            .field("prefix", &self.prefix)
            .field("left", &self.left)
            .finish_non_exhaustive()
    }
}

impl Candidates {
    /// Total storage bytes requested from closed index files by this cursor so far.
    pub fn read_bytes(&self) -> u64 {
        let active = match &self.current {
            Some(Reading::File { rows, domain_first: _ }) => rows.reads().requested_bytes,
            Some(Reading::Open { tail: _, start: _ }) | None => 0,
        };
        self.completed_bytes.saturating_add(active)
    }

    /// Whether the selected member has another occurrence in the block just returned.
    pub fn continues(&self) -> bool {
        self.items.as_ref().is_some_and(|(cursor, _)| cursor.continues())
    }

    /// Positions a fresh cursor at a previously captured [`CandidatePosition`] before its first
    /// read.
    pub fn resume(&mut self, position: CandidatePosition) -> Result<(), StoreError> {
        let started = self.current.is_some() || self.items.is_some();
        if started || self.last_delivered.is_some() || self.done {
            return Err(StoreError::InvalidCursor);
        }
        match position.0 {
            CandidateMark::Done => {
                self.done = true;
                self.files.from = None;
            }
            CandidateMark::Start { blocks } => {
                if !self.in_outer(&blocks) {
                    return Err(StoreError::InvalidCursor);
                }
                self.files = CoverageCursor::new(blocks, self.files.direction);
            }
            CandidateMark::After { piece, after_piece, member, block, in_block, continues } => {
                if !self.in_outer(&piece)
                    || after_piece.as_ref().is_some_and(|after| !self.in_outer(after))
                {
                    return Err(StoreError::InvalidCursor);
                }
                let single_block = piece.start() == piece.end();
                self.files = CoverageCursor::new(piece, self.files.direction);
                self.files.pending = after_piece;
                self.resume = Some(ResumePoint {
                    member,
                    block,
                    skip_remaining: in_block,
                    delivered_before: in_block,
                    continues,
                    single_block,
                });
            }
        }
        Ok(())
    }

    /// Advances the cursor by one row with its reservation.
    pub fn advance(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Option<Result<(file::Row, Charge), StoreError>> {
        let row = self.row(index, admission);
        self.finish(row)
    }

    /// Advances the cursor of an event or extrinsic occurrence by one posting.
    pub fn posting(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Option<Result<items::Posting, StoreError>> {
        let posting = self
            .read(index, admission)
            .and_then(|found| found.map(|(cursor, _)| cursor.posting()).transpose());
        self.finish(posting)
    }

    /// Returns the next group range containing an entry for this exact member without reading
    /// value pages or advancing past it.
    pub fn peek_group(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        if self.prefix.is_empty() {
            return Err(StoreError::InvalidCursor);
        }
        if self.done {
            return Ok(None);
        }
        if let Some((cursor, _)) = &self.items {
            return Ok(Some(cursor.group()));
        }
        // Bound: each pass inspects the current piece or opens the next finite piece.
        loop {
            match self.current.take() {
                Some(Reading::File { mut rows, domain_first }) => {
                    if let Some(version) = rows.version()? {
                        let piece = self.piece.as_ref().expect("a file reading belongs to a piece");
                        let group = version.max(*piece.start())
                            ..=crate::import::index::batch::last(version).min(*piece.end());
                        self.current = Some(Reading::File { rows, domain_first });
                        return Ok(Some(group));
                    }
                    self.completed_bytes =
                        self.completed_bytes.saturating_add(rows.reads().requested_bytes);
                    self.working = None;
                }
                Some(Reading::Open { tail, start }) if self.open_has_member(index, tail)? => {
                    let piece = self.piece.as_ref().expect("an open reading belongs to a piece");
                    self.current = Some(Reading::Open { tail, start });
                    return Ok(Some(piece.clone()));
                }
                Some(Reading::Open { tail: _, start: _ }) | None => {}
            }
            crate::import::check(admission)?;
            if !self.open_piece(index, admission)? {
                self.done = true;
                return Ok(None);
            }
        }
    }

    /// Advances an exact-member cursor without reading value pages to the first group overlapping
    /// or past `target` in the cursor's direction.
    pub fn seek_group(
        &mut self,
        index: &Index,
        target: u32,
        admission: &Charge,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        if self.prefix.is_empty() {
            return Err(StoreError::InvalidCursor);
        }
        if self.done {
            return Ok(None);
        }
        let direction = self.files.direction;
        if let Some((cursor, _)) = &self.items {
            let group = cursor.group();
            let reached = match direction {
                Direction::Forward => *group.end() >= target,
                Direction::Reverse => *group.start() <= target,
            };
            if reached {
                return Ok(Some(group));
            }
            self.items = None;
        }
        // Bound: each pass seeks within the current piece, skips a piece, or opens the next piece.
        loop {
            if let Some(group) = self.seek_active_piece(index, target, direction)? {
                return Ok(Some(group));
            }
            if self.previous.is_none() {
                self.files.skip_to(target);
            }
            crate::import::check(admission)?;
            if !self.open_piece(index, admission)? {
                self.done = true;
                return Ok(None);
            }
        }
    }

    /// Decodes only the currently positioned group (at most one stored group row) and yields its
    /// next posting, returning `Ok(None)` once that group is exhausted without advancing into
    /// later groups or pieces.
    pub fn next_posting_in_group(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Result<Option<items::Posting>, StoreError> {
        if self.prefix.is_empty() {
            return Err(StoreError::InvalidCursor);
        }
        if self.items.is_none() {
            let found = match self.current.take() {
                Some(Reading::File { rows, domain_first }) => {
                    self.read_file(index, admission, rows, domain_first)?
                }
                Some(Reading::Open { tail, start }) => {
                    self.read_open(index, admission, tail, &start)?
                }
                None => None,
            };
            let Some((row, mut held)) = found else { return Ok(None) };
            let blocks = self.piece.as_ref().expect("the row belongs to an open piece");
            self.items = Some((
                items::Cursor::try_new(
                    row,
                    blocks.clone(),
                    index.coverage.occurrence,
                    self.files.direction,
                    &mut held,
                )?,
                held,
            ));
        }
        if !self.next_decoded_item(admission)? {
            return Ok(None);
        }
        self.items.as_ref().expect("next_decoded_item kept active items").0.posting().map(Some)
    }

    /// Consumes the cursor and returns its stateless logical position for resuming on a fresh
    /// reader, invariant across open-tail drains into closed index files.
    pub fn into_position(self) -> CandidatePosition {
        if self.done {
            return CandidatePosition::exhausted();
        }
        let Some(last) = self.last_delivered else {
            return CandidatePosition(CandidateMark::Start { blocks: self.outer_blocks });
        };
        if !self.prefix.is_empty() {
            return exact_position(&self.outer_blocks, self.files.direction, &last);
        }
        let after_piece = match self.files.direction {
            Direction::Forward => last
                .piece
                .end()
                .checked_add(1)
                .filter(|block| block <= self.outer_blocks.end())
                .map(|block| block..=*self.outer_blocks.end()),
            Direction::Reverse => last
                .piece
                .start()
                .checked_sub(1)
                .filter(|block| block >= self.outer_blocks.start())
                .map(|block| *self.outer_blocks.start()..=block),
        };
        CandidatePosition(CandidateMark::After {
            piece: last.piece,
            after_piece,
            member: last.member,
            block: last.block,
            in_block: last.in_block,
            continues: last.continues,
        })
    }

    fn seek_active_piece(
        &mut self,
        index: &Index,
        target: u32,
        direction: Direction,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        match self.current.take() {
            Some(Reading::File { rows, domain_first }) => {
                self.seek_file_piece(rows, domain_first, target, direction)
            }
            Some(Reading::Open { tail, start }) => {
                self.seek_open_piece(index, tail, start, target, direction)
            }
            None => Ok(None),
        }
    }

    fn seek_file_piece(
        &mut self,
        mut rows: file::raw::paged::rows::KeyRows<'static>,
        domain_first: u32,
        target: u32,
        direction: Direction,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        let piece = self.piece.as_ref().expect("a file reading belongs to a piece").clone();
        let past = match direction {
            Direction::Forward => *piece.end() < target,
            Direction::Reverse => *piece.start() > target,
        };
        if past {
            self.completed_bytes =
                self.completed_bytes.saturating_add(rows.reads().requested_bytes);
            self.working = None;
            self.previous = None;
            self.resume = None;
            self.files.skip_to(target);
            return Ok(None);
        }
        let seek_at = match direction {
            Direction::Forward => crate::import::index::batch::anchor(domain_first, target),
            Direction::Reverse => target,
        };
        if let Some(version) = rows.seek_block(seek_at)? {
            let group = version.max(*piece.start())
                ..=crate::import::index::batch::last(version).min(*piece.end());
            self.current = Some(Reading::File { rows, domain_first });
            return Ok(Some(group));
        }
        self.completed_bytes = self.completed_bytes.saturating_add(rows.reads().requested_bytes);
        self.working = None;
        Ok(None)
    }

    fn seek_open_piece(
        &mut self,
        index: &Index,
        tail: usize,
        start: OpenStart,
        target: u32,
        direction: Direction,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        let piece = self.piece.as_ref().expect("an open reading belongs to a piece").clone();
        let block = *piece.start();
        let past = match direction {
            Direction::Forward => block < target,
            Direction::Reverse => block > target,
        };
        if past {
            self.resume = None;
            self.files.skip_to(target);
            return Ok(None);
        }
        if self.open_has_member(index, tail)? {
            self.current = Some(Reading::Open { tail, start });
            return Ok(Some(piece));
        }
        Ok(None)
    }

    fn open_has_member(&self, index: &Index, tail: usize) -> Result<bool, StoreError> {
        let coverage = &index.coverage;
        let block = coverage.tail.get(tail).expect("each open piece names its block");
        let file::Kind::Storage(Storage::Changes(entry)) = &coverage.changes else {
            return Err(StoreError::InvalidSource);
        };
        let Some(Rows::Ready(members)) = block.occurrences().0.get(entry) else {
            return Err(StoreError::InvalidSource);
        };
        Ok(members.contains_key(&self.prefix))
    }

    fn row(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let Some((cursor, names)) = self.read(index, admission)? else { return Ok(None) };
        let mut output = index.workspace(admission, 0)?.output;
        let row = cursor.row(&index.published, index.head, &index.entry, names, &mut output)?;
        Ok(Some((row, output)))
    }

    fn finish<T>(&mut self, item: Result<Option<T>, StoreError>) -> Option<Result<T, StoreError>> {
        if !matches!(item, Ok(Some(_))) {
            if matches!(item, Ok(None)) {
                self.done = true;
            }
            self.files.from = None;
            self.previous = None;
            self.items = None;
            if let Some(Reading::File { rows, domain_first: _ }) = self.current.take() {
                self.completed_bytes =
                    self.completed_bytes.saturating_add(rows.reads().requested_bytes);
            }
            self.working = None;
        }
        item.transpose()
    }

    fn in_outer(&self, range: &RangeInclusive<u32>) -> bool {
        range.start() >= self.outer_blocks.start() && range.end() <= self.outer_blocks.end()
    }

    /// Reads the row `rows` sized as `required`, charging its output.
    fn selected(
        index: &Index,
        admission: &Charge,
        rows: &mut file::raw::paged::rows::KeyRows<'static>,
        required: usize,
    ) -> Result<(file::Row, Charge), StoreError> {
        let slots = (ROW_SLOTS - 1) * size_of::<file::Row>();
        let scanned = rows.key_scan_bytes()?;
        let sized = required.checked_sub(scanned).and_then(|bytes| bytes.checked_add(slots));
        let output = sized.ok_or(StoreError::SizeOverflow)?;
        let held = index.workspace(admission, output)?;
        // reason: required sizes exactly the next row; read cannot fit another.
        let mut page = rows.read(required)?.expect("a selected row is sized");
        // reason: a sized key-order read returns its selected row.
        let row = page.pop().expect("a sized read returns one row");
        Ok((row, held.output))
    }

    fn read_open(
        &mut self,
        index: &Index,
        admission: &Charge,
        tail: usize,
        start: &OpenStart,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let coverage = &index.coverage;
        // reason: the open piece names this block of the captured tail.
        let block = coverage.tail.get(tail).expect("each open piece names its block");
        let file::Kind::Storage(Storage::Changes(entry)) = &coverage.changes else {
            return Err(StoreError::InvalidSource);
        };
        let Some(Rows::Ready(members)) = block.occurrences().0.get(entry) else {
            return Err(StoreError::InvalidSource);
        };
        let exact = !self.prefix.is_empty();
        let lower = match start {
            OpenStart::Prefix => Bound::Included(self.prefix.as_slice()),
            OpenStart::Included(key) => Bound::Included(key.as_slice()),
            OpenStart::Excluded(key) => Bound::Excluded(key.as_slice()),
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the upper bound is unbounded for every start"
        )]
        let Some((key, items)) = members.range::<[u8], _>((lower, Bound::Unbounded)).next() else {
            return Ok(None);
        };
        if !key.starts_with(&self.prefix) || (exact && key.len() != self.prefix.len()) {
            return Ok(None);
        }
        let held = index.workspace(admission, key.len() * 2 + items.len() + 6)?;
        let value = shukuzo_core::merkle::StorageBytes::inline(items.as_slice());
        let row = file::raw::storage(key, block.number(), Some(value), usize::MAX)?;
        if !exact {
            self.current = Some(Reading::Open { tail, start: OpenStart::Excluded(key.clone()) });
        }
        Ok(Some((row, held.output)))
    }

    fn locate(
        pin: &crate::pin::Pin<'_>,
        previous: Option<&crate::pin::CheckedRegion>,
        member: &[u8],
        resume_member: Option<&[u8]>,
        versions: &RangeInclusive<u32>,
        direction: Direction,
    ) -> Result<(Arc<crate::pin::CheckedRegion>, file::raw::Reads, bool), StoreError> {
        let reverse = direction == Direction::Reverse && !member.is_empty();
        let target;
        let bound = match previous {
            Some(part) if reverse => Bound::Excluded(part.region().first.as_slice()),
            Some(part) => Bound::Included(part.next_part().expect("a forward cut has a successor")),
            None if !member.is_empty() => {
                let at = if reverse { versions.end() } else { versions.start() };
                target = file::packed::Region::position(member, *at)?;
                Bound::Included(target.as_slice())
            }
            None => Bound::Included(resume_member.unwrap_or(member)),
        };
        let (region, opening) = pin.part(&bound)?;
        let more = if member.is_empty() {
            region.next_part().is_some()
        } else if reverse {
            let first = &region.region().first;
            !first.is_empty() && *first > file::packed::Region::position(member, *versions.start())?
        } else if let Some(next) = region.next_part() {
            next <= file::packed::Region::position(member, *versions.end())?.as_slice()
        } else {
            false
        };
        Ok((region, opening, more))
    }

    fn open_file_piece(
        &mut self,
        index: &Index,
        admission: &Charge,
        kind: &file::Kind,
        kept: &crate::pin::Kept,
        blocks: RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        let previous = self.previous.take();
        let pin = kept.held(&index.core.chain.genesis_hash(), kind).owned();
        let finding = crate::pin::finding_bytes(kind, &kept.record().range)?;
        let _finding_guard = index.workspace(admission, finding)?;
        let domain = file::domain(kind, &kept.record().range);
        let (member, versions) = crate::import::index::bounds(&self.prefix, &blocks, domain);
        let direction = self.files.direction;
        let resume_member = self
            .resume
            .as_ref()
            .filter(|_| member.is_empty())
            .map(|resume| resume.member.as_slice());
        let (region, opening, more) =
            Self::locate(&pin, previous.as_deref(), &member, resume_member, &versions, direction)?;
        let workspace = pin.region_bytes(&region)?;
        let bytes = workspace.checked_add(self.prefix.len()).ok_or(StoreError::SizeOverflow)?;
        let mut working = index.workspace(admission, bytes)?;
        let pages = pin.into_region(&region, opening, workspace)?;
        let rows = if !member.is_empty() {
            let mut rows = file::raw::paged::rows::KeyRows::new(pages, versions, None);
            rows.seek_versions(member, direction);
            rows
        } else {
            let mut rows = file::raw::paged::rows::KeyRows::new(pages, versions, Some(member));
            if previous.is_none()
                && let Some(resume) = &self.resume
            {
                let bound = if resume.single_block && !resume.continues {
                    Bound::Excluded(resume.member.clone())
                } else {
                    Bound::Included(resume.member.clone())
                };
                rows.seek_key(bound);
            }
            rows
        };
        let cursor = rows.key_scan_bytes()?.saturating_sub(workspace);
        working.output.grow(cursor)?;
        if let Some(prepared) = &mut working.prepared {
            prepared.grow(cursor)?;
        }
        if more {
            self.files.from = Some(match self.files.direction {
                Direction::Forward => *blocks.start(),
                Direction::Reverse => *blocks.end(),
            });
            self.previous = Some(region);
        }
        self.piece = Some(blocks);
        self.current = Some(Reading::File { rows, domain_first: domain.first });
        self.working = Some(working);
        Ok(())
    }

    fn open_piece(&mut self, index: &Index, admission: &Charge) -> Result<bool, StoreError> {
        let Some((piece, switched)) = self.files.next(index) else { return Ok(false) };
        if switched {
            self.resume = None;
        }
        match piece {
            Piece::Open { tail_index, blocks } => {
                let start = match &self.resume {
                    Some(resume) if self.prefix.is_empty() => {
                        if resume.continues {
                            OpenStart::Included(resume.member.clone())
                        } else {
                            OpenStart::Excluded(resume.member.clone())
                        }
                    }
                    Some(_) | None => OpenStart::Prefix,
                };
                self.piece = Some(blocks);
                self.current = Some(Reading::Open { tail: tail_index, start });
            }
            Piece::File { kind, kept, blocks } => {
                self.open_file_piece(index, admission, kind, kept, blocks)?;
            }
        }
        Ok(true)
    }

    fn read_file(
        &mut self,
        index: &Index,
        admission: &Charge,
        mut rows: file::raw::paged::rows::KeyRows<'static>,
        domain_first: u32,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let selected = rows.required().and_then(|required| {
            required.map(|bytes| Self::selected(index, admission, &mut rows, bytes)).transpose()
        });
        if matches!(selected, Ok(Some(_))) {
            self.current = Some(Reading::File { rows, domain_first });
        } else {
            self.completed_bytes =
                self.completed_bytes.saturating_add(rows.reads().requested_bytes);
            self.working = None;
        }
        selected
    }

    fn skip_file_segment(&mut self, domain_first: u32, row: &file::Row) -> bool {
        let Some(resume) = &self.resume else { return false };
        if !self.prefix.is_empty() || resume.single_block || row.key() != resume.member.as_slice() {
            return false;
        }
        let target = crate::import::index::batch::anchor(domain_first, resume.block);
        if row.block < target {
            return true;
        }
        if row.block > target {
            self.resume = None;
        }
        false
    }

    fn next_decoded_item(&mut self, admission: &Charge) -> Result<bool, StoreError> {
        // Bound: consumes decoded items from the active posting until one passes resume or finishes.
        loop {
            crate::import::check_batch(admission, self.left)?;
            let Some((cursor, _held)) = &mut self.items else { return Ok(false) };
            let Some(block) = cursor.step()? else {
                self.items = None;
                return Ok(false);
            };
            let member = if self.prefix.is_empty() { Some(cursor.key()) } else { None };
            let Some(base) = resumed(&mut self.resume, member, block, self.files.direction) else {
                continue;
            };
            let member = member.unwrap_or(&[]);
            let piece = self.piece.as_ref().expect("the row belongs to an open piece");
            let continues = cursor.continues();
            if let Some(last) = &mut self.last_delivered
                && last.member == member
                && last.piece == *piece
                && last.block == block
            {
                last.in_block += 1;
                last.continues = continues;
            } else {
                self.last_delivered = Some(LastDelivered {
                    piece: piece.clone(),
                    member: Vec::from(member),
                    block,
                    in_block: base + 1,
                    continues,
                });
            }
            self.left = self.left.checked_sub(1).ok_or(StoreError::TooManyRows)?;
            return Ok(true);
        }
    }

    fn read(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Result<Option<(&items::Cursor, &mut Option<items::Sources>)>, StoreError> {
        // Bound: each pass consumes one row from the active piece or opens one of the finite pieces.
        loop {
            if self.next_decoded_item(admission)? {
                break;
            }
            let found = match self.current.take() {
                Some(Reading::File { rows, domain_first }) => self
                    .read_file(index, admission, rows, domain_first)?
                    .map(|(row, held)| (row, held, Some(domain_first))),
                Some(Reading::Open { tail, start }) => self
                    .read_open(index, admission, tail, &start)?
                    .map(|(row, held)| (row, held, None)),
                None => None,
            };
            if let Some((row, mut held, domain_first)) = found {
                if let Some(first) = domain_first
                    && self.skip_file_segment(first, &row)
                {
                    continue;
                }
                let blocks = self.piece.as_ref().expect("the row belongs to an open piece");
                self.items = Some((
                    items::Cursor::try_new(
                        row,
                        blocks.clone(),
                        index.coverage.occurrence,
                        self.files.direction,
                        &mut held,
                    )?,
                    held,
                ));
                continue;
            }
            crate::import::check(admission)?;
            if !self.open_piece(index, admission)? {
                return Ok(None);
            }
        }
        Ok(self.items.as_ref().map(|(cursor, _)| (cursor, &mut self.names)))
    }
}

/// The number already delivered in this block, or no value while replaying earlier items.
fn resumed(
    position: &mut Option<ResumePoint>,
    member: Option<&[u8]>,
    block: u32,
    direction: Direction,
) -> Option<usize> {
    let Some(resume) = position.as_mut() else { return Some(0) };
    let passed = match member {
        Some(key) => key > resume.member.as_slice(),
        None => block != resume.block,
    };
    if passed {
        *position = None;
        return Some(0);
    }
    let before = match direction {
        Direction::Forward => block < resume.block,
        Direction::Reverse => block > resume.block,
    };
    if before {
        return None;
    }
    if block != resume.block {
        *position = None;
        return Some(0);
    }
    if !resume.continues {
        return None;
    }
    if resume.skip_remaining > 0 {
        resume.skip_remaining -= 1;
        return None;
    }
    let base = resume.delivered_before;
    *position = None;
    Some(base)
}

fn exact_position(
    outer_blocks: &RangeInclusive<u32>,
    direction: Direction,
    last: &LastDelivered,
) -> CandidatePosition {
    if last.continues {
        let piece = match direction {
            Direction::Forward => last.block..=*outer_blocks.end(),
            Direction::Reverse => *outer_blocks.start()..=last.block,
        };
        return CandidatePosition(CandidateMark::After {
            piece,
            after_piece: None,
            member: Vec::new(),
            block: last.block,
            in_block: last.in_block,
            continues: true,
        });
    }
    let next = match direction {
        Direction::Forward => last.block.checked_add(1),
        Direction::Reverse => last.block.checked_sub(1),
    };
    let Some(next) = next.filter(|block| outer_blocks.contains(block)) else {
        return CandidatePosition::exhausted();
    };
    let piece = match direction {
        Direction::Forward => next..=*outer_blocks.end(),
        Direction::Reverse => *outer_blocks.start()..=next,
    };
    CandidatePosition(CandidateMark::Start { blocks: piece })
}

pub(crate) fn prepare(
    view: &ReadView,
    head: &Finalized,
    entry: Entry,
    occurrence: Occurrence,
    mut blocks: RangeInclusive<u32>,
    direction: Direction,
    budget: &Arc<Budget>,
) -> Result<(Index, Option<StoreError>), StoreError> {
    let Ok(physical) = occurrence.entry(&entry) else { return Err(StoreError::InvalidSource) };
    availability::requested(&blocks, head)?;
    let published = view.committed();
    let capped_head = view.head().ok_or(StoreError::MissingHead)?.0;
    published.published.kept_from(*blocks.start())?;
    let mut charge = budget
        .charge(availability::entry_bytes(&entry)? + size_of::<Index>() + 2 * size_of::<usize>())?;
    let mut refusal = lookup_typed(view, &entry, occurrence, &mut blocks, direction, budget)?;
    let open = published
        .published
        .drained()
        .checked_add(1)
        .map(|first| first.max(*blocks.start()))
        .filter(|first| first <= blocks.end());
    let path = availability::entry_bytes(&physical)?;
    charge.grow(path * (1 + usize::from(occurrence == Occurrence::Keys)))?;
    let genesis = if occurrence == Occurrence::Keys {
        Some(file::Kind::Storage(Storage::Snapshot(physical.clone())))
    } else {
        None
    };
    let mut coverage = Coverage {
        occurrence,
        changes: file::Kind::Storage(Storage::Changes(physical)),
        genesis,
        open,
        tail: Vec::new(),
    };
    let stop = cover(published, &mut coverage, &blocks, direction, &mut charge)?;
    if let Some((block, mut error)) = stop {
        if matches!(error, StoreError::MissingIndexRows { index: _, block: _ })
            && let Err(cause) =
                require_lookup_input(view, head, capped_head, &entry, occurrence, block, budget)
        {
            error = cause;
        }
        blocks = match direction {
            Direction::Forward if block > *blocks.start() => *blocks.start()..=block - 1,
            Direction::Reverse if block < *blocks.end() => block + 1..=*blocks.end(),
            Direction::Forward | Direction::Reverse => return Err(error),
        };
        refusal = Some(error);
    }
    Ok((
        Index {
            core: Arc::clone(view.store().core()),
            published: Arc::clone(published),
            head: capped_head,
            entry,
            blocks,
            coverage,
            charge,
        },
        refusal,
    ))
}

pub(crate) fn key_entries(domain: &declared::Domain) -> impl Iterator<Item = Entry> {
    domain
        .sources
        .iter()
        .map(|(name, _)| Entry::Main(shukuzo_core::merkle::Key::Prefix(name.prefix)))
}

fn with_point<
    T,
    F: FnOnce(&mut declared::reader::Point<'_>, &mut Charge) -> Result<T, StoreError>,
>(
    published: &Committed,
    state: u32,
    hash: &[u8; code::HASH_BYTES],
    charge: &mut Charge,
    read: F,
) -> Result<T, StoreError> {
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let prepared = published.read.open_table(crate::runtime::PREPARED)?;
    let mut point =
        declared::reader::Point::recorded(&table, &prepared, state, hash, charge.split(0))?;
    read(&mut point, charge)
}

fn index_definition(
    published: &Committed,
    head: u32,
    entry: &Entry,
    block: u32,
    charge: &mut Charge,
) -> Result<(RangeInclusive<u32>, Arc<declared::Definition>), StoreError> {
    let Entry::Index(path) = entry else { return Err(StoreError::InvalidSource) };
    let (range, runtime) =
        crate::store::read_view::selected_runtime_through(published, block, head)?;
    if !matches!(runtime, declared::Runtime::Read(_)) {
        return Err(StoreError::MissingMetadata { block });
    }
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let state = code::state(*range.start());
    let rows = declared::reader::read(
        &table,
        declared::Kind::Index,
        "",
        &format!("{path}"),
        &(state..=state),
        charge,
    )?;
    match rows.last() {
        Some((_, declared::Held::Typed { declared: Some((definition, _)), retained: _ })) => {
            Ok((range, Arc::clone(definition)))
        }
        Some((_, declared::Held::Unread(reason))) => {
            Err(StoreError::UnreadDeclaration(Box::new((**reason).clone())).index_sources(&range))
        }
        Some((
            _,
            declared::Held::Typed { declared: None, retained: _ } | declared::Held::Untyped(_),
        ))
        | None => Err(StoreError::MissingMetadata { block }),
    }
}

pub(crate) fn lookup_items(
    published: &Committed,
    head: u32,
    entry: &Entry,
    block: u32,
    mut charge: Charge,
) -> Result<items::Sources, StoreError> {
    let (range, definition) = index_definition(published, head, entry, block, &mut charge)?;
    let declared::Definition::Index(domain) = definition.as_ref() else {
        unreachable!("an index row declares a domain");
    };
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let state = code::state(*range.start());
    let mut scratch = charge.split(0);
    let source_rows = declared::reader::read(
        &table,
        declared::Kind::Sources,
        "",
        "",
        &(state..=state),
        &mut scratch,
    )?;
    let event = match source_rows.last() {
        Some((_, declared::Held::Typed { declared: Some((sources, _)), retained: _ })) => {
            let declared::Definition::Sources { event, signer: _ } = sources.as_ref() else {
                unreachable!("a sources row declares the event entry and signer path");
            };
            event
                .as_ref()
                .map(|name| Entry::Main(shukuzo_core::merkle::Key::Prefix(name.prefix)))
                .filter(|source| !key_entries(domain).any(|key| key == *source))
        }
        Some((
            _,
            declared::Held::Typed { declared: None, retained: _ }
            | declared::Held::Untyped(_)
            | declared::Held::Unread(_),
        ))
        | None => None,
    };
    let mut keys = Vec::new();
    charge.reserve(&mut keys, domain.sources.len())?;
    keys.extend(key_entries(domain));
    keys.sort_unstable();
    Ok(items::Sources { blocks: range, keys, event, charge })
}

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices to bytes and converts their tags"
)]
mod tags;
pub use tags::LookupDeclarations;

impl LookupDeclarations {
    /// Builds the encoder where the literal is bound.
    pub fn encoding(&self) -> Result<LookupEncoding, StoreError> {
        let Self::Domain { current, previous } = self else {
            return LookupEncoding::try_new(&TypeDomain::account()?, None);
        };
        let current = TypeDomain::try_new(current, &mut Charge::default())?;
        let predecessor = match previous {
            Some(older) => TypeDomain::available(older, &mut Charge::default())?,
            None => None,
        };
        LookupEncoding::try_new(&current, predecessor.as_ref())
    }
}

pub(crate) fn lookup_declarations(
    published: &Committed,
    entry: &Entry,
    occurrence: Occurrence,
    block: u32,
    charge: &mut Charge,
) -> Result<LookupDeclarations, StoreError> {
    let Entry::Index(path) = entry else { return Err(StoreError::InvalidSource) };
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let state = code::state(block);
    let Some((run_state, declared::Runtime::Read(hash))) =
        declared::selections(&table, 0..=state)?.next_back().transpose()?
    else {
        return Err(StoreError::MissingMetadata { block });
    };
    if occurrence == Occurrence::Signers {
        let has = with_point(published, state, &hash, charge, |point, working| {
            Ok(point.signer(working)?.is_some())
        })?;
        if !has {
            return Err(StoreError::MissingMetadata { block });
        }
        return Ok(LookupDeclarations::Account);
    }
    let declared = with_point(published, state, &hash, charge, |point, working| {
        let index = point.index(path, working)?.ok_or(StoreError::MissingMetadata { block })?;
        if occurrence == Occurrence::Events && point.event_source()?.is_none() {
            return Err(StoreError::UnsupportedMetadata);
        }
        Ok(index)
    })?;
    let previous = if occurrence == Occurrence::Keys
        && block > 0
        && run_state == state
        && let Some(prev_state) = run_state.checked_sub(1)
        && let Some((_, declared::Runtime::Read(prev_hash))) =
            declared::selections(&table, 0..=prev_state)?.next_back().transpose()?
    {
        with_point(published, prev_state, &prev_hash, charge, |point, working| {
            point.index(path, working)
        })?
    } else {
        None
    };
    Ok(LookupDeclarations::Domain { current: declared, previous: previous.map(Box::new) })
}

pub(crate) fn span_in(
    rows: &[(u32, declared::Held)],
    index: usize,
    bounds: &RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let state = rows.get(index)?.0;
    let first = if state == 0 { 0 } else { state.saturating_add(1) };
    let last = match rows.get(index + 1) {
        Some((next, _)) => (*next).min(*bounds.end()),
        None => *bounds.end(),
    };
    let start = first.max(*bounds.start());
    if start <= last { Some(start..=last) } else { None }
}

fn source_present(held: &declared::Held, occurrence: Occurrence) -> bool {
    let declared::Held::Typed { declared: Some((definition, _)), retained: _ } = held else {
        return false;
    };
    let declared::Definition::Sources { event, signer } = definition.as_ref() else {
        unreachable!("a sources row declares the event entry and signer path");
    };
    match occurrence {
        Occurrence::Events => event.is_some(),
        Occurrence::Signers => signer.is_some(),
        Occurrence::Keys | Occurrence::Hashes | Occurrence::Calls | Occurrence::EventNames => true,
    }
}

fn check_sources(
    view: &ReadView,
    source_rows: &[(u32, declared::Held)],
    span: &RangeInclusive<u32>,
    occurrence: Occurrence,
    direction: Direction,
    unindexed: &mut Option<RangeInclusive<u32>>,
    scratch: &mut Charge,
) -> Result<(), StoreError> {
    let published = view.committed();
    let head = view.head().ok_or(StoreError::MissingHead)?.0;
    for (position, (_, held)) in source_rows.iter().enumerate() {
        let Some(part) = span_in(source_rows, position, span) else { continue };
        if source_present(held, occurrence) {
            continue;
        }
        if occurrence == Occurrence::Events {
            let (_, runtime) =
                crate::store::read_view::selected_runtime_through(published, *part.start(), head)?;
            let declared::Runtime::Read(hash) = runtime else {
                return Err(StoreError::MissingMetadata { block: *part.start() });
            };
            with_point(published, code::state(*part.start()), &hash, scratch, |point, _| {
                point.event_source().map(|_| ())
            })
            .map_err(|cause| cause.index_sources(&part))?;
        }
        if direction == Direction::Reverse || unindexed.is_none() {
            *unindexed = Some(part);
        }
    }
    Ok(())
}

fn find_unindexed(
    view: &ReadView,
    index_rows: &[(u32, declared::Held)],
    source_rows: &[(u32, declared::Held)],
    bounds: [&RangeInclusive<u32>; 2],
    occurrence: Occurrence,
    direction: Direction,
    scratch: &mut Charge,
) -> Result<Option<RangeInclusive<u32>>, StoreError> {
    let [blocks, error_bounds] = bounds;
    let mut unindexed: Option<RangeInclusive<u32>> = None;
    for (position, (_, held)) in index_rows.iter().enumerate() {
        if let declared::Held::Unread(reason) = held
            && let Some(span) = span_in(index_rows, position, error_bounds)
        {
            return Err(
                StoreError::UnreadDeclaration(Box::new((**reason).clone())).index_sources(&span)
            );
        }
        let Some(span) = span_in(index_rows, position, blocks) else { continue };
        match held {
            declared::Held::Unread(_) => unreachable!("handled above"),
            declared::Held::Typed { declared: None, retained: _ } | declared::Held::Untyped(_) => {
                if direction == Direction::Reverse || unindexed.is_none() {
                    unindexed = Some(span);
                }
            }
            declared::Held::Typed { declared: Some(_), retained: _ } => {
                check_sources(
                    view,
                    source_rows,
                    &span,
                    occurrence,
                    direction,
                    &mut unindexed,
                    scratch,
                )?;
            }
        }
    }
    Ok(unindexed)
}

fn lookup_typed(
    view: &ReadView,
    entry: &Entry,
    occurrence: Occurrence,
    blocks: &mut RangeInclusive<u32>,
    direction: Direction,
    budget: &Arc<Budget>,
) -> Result<Option<StoreError>, StoreError> {
    let published = view.committed();
    if occurrence == Occurrence::Hashes {
        return Ok(None);
    }
    let (start, end) = (*blocks.start(), *blocks.end());
    if occurrence == Occurrence::Keys && start != 0 {
        let first = crate::store::metadata_row(published.metadata()?, crate::store::FIRST)?;
        if first.map(crate::import::keys_after).is_none_or(|from| start < from) {
            return Err(StoreError::MissingParentState { block: start });
        }
    }
    let mut scratch = crate::import::charge(Some(budget), 0)?;
    declared::reader::require(view.store().chain(), published, blocks, &mut scratch)?;
    let Entry::Index(path) = entry else { return Ok(None) };
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let member = format!("{path}");
    let parent_start = if occurrence == Occurrence::Keys && start > 0 { start - 1 } else { start };
    let states = code::state(parent_start)..=code::state(end);
    let index_rows =
        declared::reader::read(&table, declared::Kind::Index, "", &member, &states, &mut scratch)?;
    if occurrence == Occurrence::Keys
        && start > 0
        && !index_rows.first().is_some_and(|(_, held)| {
            matches!(held, declared::Held::Typed { declared: Some(_), retained: _ })
        })
    {
        declared::reader::require(
            view.store().chain(),
            published,
            &(start - 1..=start - 1),
            &mut scratch,
        )?;
    }
    let source_rows = if matches!(occurrence, Occurrence::Events | Occurrence::Signers) {
        declared::reader::read(&table, declared::Kind::Sources, "", "", &states, &mut scratch)?
    } else {
        Vec::new()
    };
    let error_bounds = parent_start..=end;
    let Some(gap) = find_unindexed(
        view,
        &index_rows,
        &source_rows,
        [blocks, &error_bounds],
        occurrence,
        direction,
        &mut scratch,
    )?
    else {
        return Ok(None);
    };
    match direction {
        Direction::Forward => Err(StoreError::UnknownIndex { block: *gap.start() }),
        Direction::Reverse if *gap.end() == end => Err(StoreError::UnknownIndex { block: end }),
        Direction::Reverse => {
            *blocks = *gap.end() + 1..=end;
            Ok(Some(StoreError::UnknownIndex { block: *gap.end() }))
        }
    }
}

fn same_row_encoding(
    published: &Committed,
    path: &scale_info::Path<scale_info::form::PortableForm>,
    left: &(u32, declared::Held),
    right: &(u32, declared::Held),
    scratch: &mut Charge,
) -> Result<bool, StoreError> {
    let (
        declared::Held::Typed { declared: Some((left_def, left_code)), retained: _ },
        declared::Held::Typed { declared: Some((right_def, right_code)), retained: _ },
    ) = (&left.1, &right.1)
    else {
        return Ok(false);
    };
    let (declared::Definition::Index(older), declared::Definition::Index(newer)) =
        (left_def.as_ref(), right_def.as_ref())
    else {
        unreachable!("an index row declares a domain");
    };
    let left_refs = left_def.references();
    let right_refs = right_def.references();
    let left_outer = left_refs.calls || left_refs.events;
    let right_outer = right_refs.calls || right_refs.events;
    if !left_outer && !right_outer && older.candidates == newer.candidates {
        return Ok(true);
    }
    let older_resolved = with_point(published, left.0, left_code, scratch, |point, working| {
        point.index(path, working)
    })?;
    let newer_resolved = with_point(published, right.0, right_code, scratch, |point, working| {
        point.index(path, working)
    })?;
    let (Some(older_resolved), Some(newer_resolved)) = (older_resolved, newer_resolved) else {
        return Ok(false);
    };
    let older_domain = TypeDomain::available(&older_resolved, scratch)?;
    let newer_domain = TypeDomain::available(&newer_resolved, scratch)?;
    Ok(
        matches!((older_domain, newer_domain), (Some(older_type), Some(newer_type)) if older_type.same_encoding(&newer_type)),
    )
}

/// The maximal block range containing `block` through `head` over which `occurrence` of `entry`
/// shares one lookup encoding (splitting a `Keys` encoding-changing upgrade into `{b}` and
/// `b+1..`).
pub(crate) fn encoding_run(
    published: &Committed,
    head: &Finalized,
    entry: &Entry,
    occurrence: Occurrence,
    block: u32,
    charge: &mut Charge,
) -> Result<RangeInclusive<u32>, StoreError> {
    let head_num = head.header().number;
    let Entry::Index(path) = entry else { return Ok(0..=head_num) };
    if occurrence == Occurrence::Signers {
        return Ok(0..=head_num);
    }
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let mut scratch = charge.split(0);
    let rows = declared::reader::read(
        &table,
        declared::Kind::Index,
        "",
        &format!("{path}"),
        &(0..=code::state(head_num)),
        &mut scratch,
    )?;
    let bounds = 0..=head_num;
    let at = rows.partition_point(|(state, _)| *state <= code::state(block)).checked_sub(1);
    let Some(at) = at else { return Ok(block..=block) };
    let Some(current_span) = span_in(&rows, at, &bounds) else { return Ok(block..=block) };
    if !matches!(rows.get(at), Some((_, declared::Held::Typed { declared: Some(_), retained: _ })))
    {
        return Ok(current_span);
    }
    let mut lower = at;
    // Bound: walks backward at most `at` rows in `rows`.
    while let Some(before) = lower.checked_sub(1)
        && let (Some(left), Some(right)) = (rows.get(before), rows.get(lower))
        && same_row_encoding(published, path, left, right, &mut scratch)?
    {
        lower = before;
    }
    let mut start = *span_in(&rows, lower, &bounds).expect("lower lies in rows").start();
    if occurrence == Occurrence::Keys
        && let Some(before) = lower.checked_sub(1)
        && let Some((_, declared::Held::Typed { declared: Some(_), retained: _ })) =
            rows.get(before)
    {
        if block == start {
            return Ok(start..=start);
        }
        start += 1;
    }
    let mut upper = at;
    // Bound: walks forward at most `rows.len() - at` rows in `rows`.
    while let (Some(left), Some(right)) = (rows.get(upper), rows.get(upper + 1))
        && same_row_encoding(published, path, left, right, &mut scratch)?
    {
        upper += 1;
    }
    let end = *span_in(&rows, upper, &bounds).expect("upper lies in rows").end();
    Ok(start..=end)
}

fn require_lookup_input(
    view: &ReadView,
    head: &Finalized,
    capped_head: u32,
    entry: &Entry,
    occurrence: Occurrence,
    block: u32,
    budget: &Arc<Budget>,
) -> Result<(), StoreError> {
    let store = view.store();
    let published = view.committed();
    let mut charge = crate::import::charge(Some(budget), 0)?;
    if matches!(entry, Entry::Extrinsics) || occurrence == Occurrence::Signers {
        if !availability::holds_body(store, &published.published, block)
            || published.holding(block).body_span(store.chain().blocks_per_file())?.is_none()
        {
            return Err(StoreError::MissingHistory { block });
        }
        if matches!(entry, Entry::Extrinsics) {
            return Ok(());
        }
        let (_, runtime) =
            crate::store::read_view::selected_runtime_through(published, block, capped_head)?;
        let declared::Runtime::Read(hash) = runtime else {
            return Err(StoreError::MissingMetadata { block });
        };
        if !with_point(published, code::state(block), &hash, &mut charge, |point, working| {
            Ok(point.signer(working)?.is_some())
        })? {
            return Err(crate::import::index::extract::at_input(
                block,
                crate::IndexInput::Signer(0),
                StoreError::UnsupportedMetadata,
            ));
        }
        return Ok(());
    }
    let sources;
    let inputs = if matches!(entry, Entry::Main(_)) {
        core::slice::from_ref(entry)
    } else {
        sources = lookup_items(published, capped_head, entry, block, charge.split(0))?;
        if occurrence == Occurrence::Events {
            sources.event.as_slice()
        } else {
            sources.keys.as_slice()
        }
    };
    let requested = availability::entries(inputs, &mut charge)?;
    let states = published.published.states(head.header().number);
    let origin = published.history_start(store.chain().blocks_per_file())?;
    let rows = availability::selection::project(
        store.core(),
        published,
        &(block..=block),
        states.as_slice(),
        &requested,
        (head.header().number, origin),
        Some(budget),
    )?;
    availability::require(&rows, &requested)
}

fn cover(
    latest: &Committed,
    coverage: &mut Coverage,
    blocks: &RangeInclusive<u32>,
    direction: Direction,
    charge: &mut Charge,
) -> Result<Option<(u32, StoreError)>, StoreError> {
    let public = latest.public_catalogue();
    let mut next = Some(match direction {
        Direction::Forward => *blocks.start(),
        Direction::Reverse => *blocks.end(),
    });
    // Bound: each pass consumes an entire file or the open tail.
    while let Some(from) = next.filter(|from| blocks.contains(from)) {
        crate::import::check(charge)?;
        if let Some(open) = coverage.open.filter(|open| from >= *open) {
            match capture_open(latest, coverage, open, *blocks.end(), direction, charge) {
                Ok(None) if direction == Direction::Forward => return Ok(None),
                Ok(None) => {
                    next = open.checked_sub(1);
                    continue;
                }
                Ok(Some(block)) => next = Some(block),
                Err(error @ StoreError::KeysPending { block })
                    if direction == Direction::Forward =>
                {
                    return Ok(Some((block, error)));
                }
                Err(error) => return Err(error),
            }
            break;
        }
        let Some((binding, held)) = covered(&latest.published.catalogue, coverage.at(from), from)
        else {
            break;
        };
        let _ = public.row(binding)?;
        let range = held.record().range.blocks();
        next = match direction {
            Direction::Forward => range.end().checked_add(1),
            Direction::Reverse => range.start().checked_sub(1),
        };
    }
    Ok(next
        .filter(|from| blocks.contains(from))
        .map(|block| (block, StoreError::MissingIndexRows { index: coverage.occurrence, block })))
}

fn capture_open(
    latest: &Committed,
    coverage: &mut Coverage,
    open: u32,
    end: u32,
    direction: Direction,
    charge: &mut Charge,
) -> Result<Option<u32>, StoreError> {
    let file::Kind::Storage(Storage::Changes(physical)) = &coverage.changes else {
        return Err(StoreError::InvalidSource);
    };
    let mut expected = open;
    let mut gap = None;
    let overlays = latest.sources.iter().flat_map(|(_, _, source)| source.overlays());
    for block in overlays.take_while(|block| block.number() <= end) {
        let number = block.number();
        let group = block.occurrences().0.get(physical);
        if matches!(group, Some(Rows::Pending)) {
            return Err(StoreError::KeysPending { block: number });
        }
        if number < open {
            continue;
        }
        if number != expected || group.is_none() {
            if direction == Direction::Forward {
                return Ok(Some(expected));
            }
            coverage.tail.clear();
            gap = Some(if group.is_none() { number } else { number - 1 });
        }
        if group.is_some() {
            charge.reserve(&mut coverage.tail, 1)?;
            coverage.tail.push(block.clone());
        }
        if number == end {
            return Ok(gap);
        }
        expected = number + 1;
    }
    Ok(Some(match direction {
        Direction::Forward => expected,
        Direction::Reverse => end,
    }))
}

pub(crate) fn covered<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    kind: &file::Kind,
    from: u32,
) -> Option<(&'catalogue (file::Kind, u32), &'catalogue crate::pin::Kept)> {
    catalogue
        .range(kind, ..=from)
        .next_back()
        .filter(|(_, held)| held.record().range.blocks().contains(&from))
}

#[cfg(test)]
pub(crate) mod tests;
