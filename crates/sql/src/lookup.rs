use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef};
use arrow::datatypes::Field;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::code::declared::{Held, Kind, Resolved};
use shukuzo_store::import::{self, Direction, History, Index, Occurrence};
use shukuzo_store::{StoreError, file};

use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{error, history, relation};

pub(crate) struct Prepared {
    index: Index,
    occurrence: Occurrence,
    seeks: Vec<Seek>,
    charge: Charge,
}

struct Seek {
    blocks: RangeInclusive<u32>,
    prefix: Vec<u8>,
}

const _: () = assert!(
    size_of::<Seek>()
        <= size_of::<RangeInclusive<u32>>() + size_of::<Vec<u8>>() + size_of::<usize>(),
    "a seek holds one interval and one account prefix",
);

impl Prepared {
    pub(crate) fn try_new(
        statement: &Statement,
        entry: &Entry,
        occurrence: Occurrence,
        value: &ScalarValue,
        blocks: RangeInclusive<u32>,
    ) -> Result<Self> {
        let history = statement.captured();
        let format = statement.tables.store.chain().ss58_format();
        let query = history::query_for(&statement.pool, "lookup preparation")?;
        let mut charge = query.charge(size_of::<Self>()).map_err(memory)?;
        let mut seeks = Vec::new();
        let mut next = Some(*blocks.start());
        for (span, indexed) in history.lookup_runs(entry, blocks.clone()) {
            let first = *span.start();
            if next != Some(first) || !indexed {
                return Err(unindexed(statement, entry, occurrence, next.unwrap_or(first))?);
            }
            let prefix = encode(&history, entry, occurrence, value, format, first, &mut charge)?;
            if seeks.len() == seeks.capacity() {
                let additional = seeks.capacity().max(1);
                charge.reserve(&mut seeks, additional).map_err(memory)?;
            }
            seeks.push(Seek { blocks: span.clone(), prefix });
            next = span.end().checked_add(1);
        }
        if let Some(first) = next.filter(|first| first <= blocks.end()) {
            return Err(unindexed(statement, entry, occurrence, first)?);
        }
        let index = match statement.tables.store.prepare_lookup(
            history,
            entry.clone(),
            occurrence,
            blocks,
            &query,
            &|| true,
        ) {
            Ok(index) => index,
            Err(StoreError::MissingParentState { block }) if occurrence == Occurrence::Keys => {
                return Err(unindexed(statement, entry, occurrence, block)?);
            }
            Err(
                error @ (StoreError::MissingIndexRows { index: _, block: _ }
                | StoreError::KeysPending { block: _ }),
            ) => {
                return Err(error::converted(error));
            }
            Err(error) => return Err(error::external("lookup")(error)),
        };
        Ok(Self { index, occurrence, seeks, charge })
    }

    /// An owned cursor advancing one matched posting row per call across seeks and files.
    pub(crate) fn cursor(
        self: &Arc<Self>,
        direction: Direction,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        self.open(None, direction, control)
    }

    pub(crate) fn grouped<T>(
        self: &Arc<Self>,
        blocks: Option<RangeInclusive<u32>>,
        direction: Direction,
        control: Option<Arc<StatementControl>>,
    ) -> Result<GroupedCursor<T>> {
        Ok(GroupedCursor {
            cursor: self.open(blocks, direction, control)?,
            rows: Vec::new(),
            charge: empty_charge(&self.charge)?,
        })
    }

    fn open(
        self: &Arc<Self>,
        blocks: Option<RangeInclusive<u32>>,
        direction: Direction,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        Ok(PostingCursor {
            prepared: Arc::clone(self),
            blocks,
            direction,
            seeks: 0..self.seeks.len(),
            current: None,
            scan: empty_charge(&self.charge)?,
            control,
        })
    }
}

/// One matched posting row with the seek that produced it and its output charge.
pub(crate) struct MatchedRow {
    pub row: file::Row,
    pub seek: usize,
    pub charge: Charge,
}

/// Pulls matched posting rows one at a time across the prepared seeks without a background thread.
pub(crate) struct PostingCursor {
    prepared: Arc<Prepared>,
    blocks: Option<RangeInclusive<u32>>,
    direction: Direction,
    seeks: core::ops::Range<usize>,
    current: Option<PostingSeek>,
    scan: Charge,
    control: Option<Arc<StatementControl>>,
}

struct PostingSeek {
    cursor: import::Candidates<(), (), ()>,
    counted: u64,
    seek: usize,
    names: Option<(RangeInclusive<u32>, Resolved, Charge)>,
    previous: Option<(Resolved, Charge)>,
}

impl PostingCursor {
    pub(crate) fn charge(&self) -> Result<Charge> {
        empty_charge(&self.prepared.charge)
    }

    pub(crate) fn prefix(&self, seek: usize) -> &[u8] {
        &self.prepared.seeks.get(seek).expect("posting cursor yielded a prepared seek").prefix
    }

    pub(crate) fn source_name(
        &mut self,
        block: u32,
        prefix: &[u8],
    ) -> Result<Option<(&str, &str)>, StoreError> {
        let active = self.current.as_mut().expect("the posting row belongs to an open seek");
        let seek = self.prepared.seeks.get(active.seek).expect("the seek was prepared");
        let first = *seek.blocks.start();
        // Removals at the boundary can interleave with additions throughout its first block.
        let previous = block < first;
        if active.names.as_ref().is_none_or(|(range, _, _)| !range.contains(&block))
            && !(previous && active.previous.is_some())
        {
            let mut charge = self.scan.split(0);
            let (range, index) = self.prepared.index.source_names(block, &mut charge)?;
            if range.contains(&first) {
                active.names = Some((range, index, charge));
            } else {
                active.previous = Some((index, charge));
            }
        }
        let index = match &active.previous {
            Some((index, _)) if previous => index,
            _ => &active.names.as_ref().expect("the posting run is open").1,
        };
        Ok(index
            .domain()
            .sources
            .iter()
            .find(|(name, _)| name.prefix.as_slice() == prefix)
            .map(|(name, _)| (name.pallet.as_str(), name.name.as_str())))
    }

    pub(crate) fn next_row(&mut self) -> Option<Result<MatchedRow>> {
        // Bound: each pass returns a row or consumes one of the prepared seeks.
        loop {
            if let Some(active) = &mut self.current {
                let found = active.cursor.advance(&self.prepared.index, &self.scan);
                let total = active.cursor.read_bytes();
                if let Some(control) = &self.control {
                    control.add_bytes_fetched(total.saturating_sub(active.counted));
                }
                active.counted = total;
                if let Some(row) = found {
                    return Some(
                        row.map(|(row, charge)| MatchedRow { row, seek: active.seek, charge })
                            .map_err(error::external("lookup")),
                    );
                }
                self.current = None;
            }
            let seek = match self.direction {
                Direction::Forward => self.seeks.next()?,
                Direction::Reverse => self.seeks.next_back()?,
            };
            let selected = self.prepared.seeks.get(seek).expect("the seek was prepared");
            let mut blocks = selected.blocks.clone();
            if let Some(filter) = &self.blocks {
                blocks =
                    (*blocks.start()).max(*filter.start())..=(*blocks.end()).min(*filter.end());
                if blocks.is_empty() {
                    continue;
                }
            }
            let cursor = self.prepared.index.cursor_in(
                self.prepared.occurrence,
                blocks,
                &selected.prefix,
                self.direction,
                usize::MAX,
                &self.scan,
            );
            match cursor {
                Ok(cursor) => {
                    self.current =
                        Some(PostingSeek { cursor, counted: 0, seek, names: None, previous: None })
                }
                Err(error) => return Some(Err(error::external("lookup")(error))),
            }
        }
    }
}

/// One block's deduplicated posting identities borrowed from a [`GroupedCursor`].
pub(crate) struct Group<'cursor, T> {
    pub block: u32,
    pub rows: &'cursor [(u32, T)],
}

/// Reads one event block or a bounded slice of signer positions from the same member walk.
pub(crate) struct GroupedCursor<T> {
    cursor: PostingCursor,
    rows: Vec<(u32, T)>,
    charge: Charge,
}

impl<T> GroupedCursor<T> {
    pub(crate) fn next_group<F: FnMut(&file::Row, &[u8]) -> Result<(u32, T)>>(
        &mut self,
        locate: F,
    ) -> Result<Option<Group<'_, T>>> {
        let Some(rows) = self.read(None, locate)? else { return Ok(None) };
        let block = rows.first().expect("a group is nonempty").0;
        Ok(Some(Group { block, rows }))
    }

    pub(crate) fn next_slice<F: FnMut(&file::Row, &[u8]) -> Result<(u32, T)>>(
        &mut self,
        bound: NonZeroUsize,
        locate: F,
    ) -> Result<Option<&[(u32, T)]>> {
        self.read(Some(bound), locate)
    }

    fn read<F: FnMut(&file::Row, &[u8]) -> Result<(u32, T)>>(
        &mut self,
        bound: Option<NonZeroUsize>,
        mut locate: F,
    ) -> Result<Option<&[(u32, T)]>> {
        self.rows.clear();
        // Bound: one block's occurrences or the requested number of rows.
        while let Some(found) = self.cursor.next_row() {
            let matched = found?;
            let row = locate(&matched.row, self.cursor.prefix(matched.seek))?;
            if self.rows.len() == self.rows.capacity() {
                let additional = self.rows.capacity().max(1);
                self.charge.reserve(&mut self.rows, additional).map_err(memory)?;
            }
            self.rows.push(row);
            let full = match bound {
                Some(limit) => self.rows.len() == limit.get(),
                None => !self
                    .cursor
                    .current
                    .as_ref()
                    .expect("a row has an active seek")
                    .cursor
                    .continues(),
            };
            if full {
                break;
            }
        }
        Ok(if self.rows.is_empty() { None } else { Some(self.rows.as_slice()) })
    }
}

/// The entry and unframed occurrence suffix from one matched canonical term.
pub(crate) fn source<'row>(row: &'row file::Row, prefix: &[u8]) -> Result<(Entry, &'row [u8])> {
    let Some(mut input) = row.key().strip_prefix(prefix) else { return Err(invalid_source()) };
    let entry = Entry::decode(&mut input).map_err(error::external("lookup source"))?;
    let length = Compact::<u32>::decode(&mut input).map_err(error::external("lookup source"))?.0;
    if usize::try_from(length) != Ok(input.len()) {
        return Err(invalid_source());
    }
    Ok((entry, input))
}

fn invalid_source() -> DataFusionError {
    error::external("lookup")(StoreError::UnexpectedKey)
}

fn empty_charge(charge: &Charge) -> Result<Charge> {
    charge
        .budget()
        .ok_or(StoreError::MissingAdmission)
        .and_then(|budget| budget.charge(0).map_err(StoreError::from))
        .map_err(error::external("lookup"))
}

fn encode(
    history: &History,
    entry: &Entry,
    occurrence: Occurrence,
    value: &ScalarValue,
    format: Option<sp_core::crypto::Ss58AddressFormat>,
    block: u32,
    charge: &mut Charge,
) -> Result<Vec<u8>> {
    let mut scratch = charge.split(0);
    let encoding = history
        .lookup_encoding(entry, occurrence, block, &mut scratch)
        .map_err(error::external("lookup"))?;
    let typed = literal(value, encoding.field(), &mut scratch)
        .map_err(|error| error.context(format!("invalid lookup value at block {block}")))?;
    let ss58 = crate::ss58::format(format);
    let [_, Some(prefix)] =
        encoding.prefixes(typed.as_ref(), 0, ss58, charge).map_err(error::external("lookup"))?
    else {
        return Err(DataFusionError::Plan(format!(
            "lookup value cannot be represented at block {block}"
        )));
    };
    Ok(prefix)
}

fn literal(value: &ScalarValue, field: &Field, charge: &mut Charge) -> Result<ArrayRef> {
    if value.is_null() {
        return Err(DataFusionError::Plan(String::from("a lookup value must be non-null")));
    }
    charge.grow(4 * value.size() + 4 * size_of::<ScalarValue>()).map_err(memory)?;
    let array = if relation::is_binary(&value.data_type()) {
        let fixed =
            Field::new(field.name(), arrow::datatypes::DataType::FixedSizeBinary(32), false);
        relation::array(value, &fixed)?
    } else {
        relation::array(value, field)?
    };
    if array.is_null(0) {
        return Err(DataFusionError::Plan(String::from("a lookup value must be representable")));
    }
    Ok(array)
}

fn unindexed(
    statement: &Statement,
    entry: &Entry,
    occurrence: Occurrence,
    block: u32,
) -> Result<DataFusionError> {
    let head = statement.tables.head.header().number;
    let Entry::Index(path) = entry else {
        return Err(error::external("lookup")(StoreError::InvalidSource));
    };
    let query = history::query(&statement.pool)?;
    let mut charge = query.charge(0).map_err(memory)?;
    let (through, _) = shukuzo_store::code::state(head);
    let rows = statement
        .view
        .declarations(Kind::Index, "", &format!("{path}"), through, &mut charge)
        .map_err(error::external("lookup"))?;
    let mut start = None;
    for (position, (state, held)) in rows.iter().enumerate() {
        let first = if *state == 0 { 0 } else { state.saturating_add(1) };
        let last = match rows.get(position + 1) {
            Some((next, _)) => *next,
            None => head,
        };
        if last < block || first > head {
            continue;
        }
        let first = first.max(block);
        let last = last.min(head);
        match held {
            Held::Typed { declared: Some(_), retained: _ } => {
                if start.is_none() {
                    start = Some(first);
                }
            }
            Held::Typed { declared: None, retained: _ } | Held::Untyped(_) => {
                start = None;
            }
            Held::Unread(reason) => {
                return Err(error::external("lookup")(
                    StoreError::UnreadDeclaration(Box::new((**reason).clone()))
                        .index_sources(&(first..=last)),
                ));
            }
        }
    }
    let history = statement.captured();
    let covered = match start {
        Some(first) => {
            history.indexed_from(entry, occurrence, first).map_err(error::external("lookup"))?
        }
        None => None,
    };
    let cause = if occurrence == Occurrence::Keys
        && history.first().is_some_and(|first| block <= first && block != 0)
    {
        format!("keys at block {block} have no typed parent state")
    } else {
        format!("{entry:?} is not indexed at block {block}")
    };
    Ok(DataFusionError::Plan(match covered.filter(|first| *first > block) {
        Some(first) => format!("{cause}; lookup can start at block {first}"),
        None => format!("{cause}; no indexed interval extends through the session block"),
    }))
}

pub(crate) fn memory(error: MemoryError) -> DataFusionError {
    error::external("lookup")(StoreError::from(error))
}
