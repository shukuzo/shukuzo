use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef};
use arrow::datatypes::Field;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::code::declared::{Held, Kind, Resolved};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, History, Index, Occurrence};
use shukuzo_store::{ReadView, StoreError, file};

use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{error, history, relation};

pub(crate) struct Prepared {
    request: Arc<Request>,
    query: Arc<Budget>,
    direction: Direction,
    remaining: Option<RangeInclusive<u32>>,
    whole: Option<Arc<Index>>,
    refusal: Option<StoreError>,
}

pub(crate) struct Request {
    view: ReadView,
    head: Finalized,
    occurrence: Occurrence,
    typed: Option<(Entry, ScalarValue)>,
}

impl Request {
    pub(crate) fn new(
        statement: &Statement,
        entry: &Entry,
        occurrence: Occurrence,
        value: &ScalarValue,
    ) -> Self {
        Self {
            view: statement.view.clone(),
            head: statement.tables.head.clone(),
            occurrence,
            typed: Some((entry.clone(), value.clone())),
        }
    }

    pub(crate) fn direct(view: &ReadView, head: &Finalized, occurrence: Occurrence) -> Arc<Self> {
        Arc::new(Self { view: view.clone(), head: head.clone(), occurrence, typed: None })
    }

    pub(crate) fn prepare(
        self: &Arc<Self>,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        fetch: Option<usize>,
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        events: Option<&crate::events::Reader>,
    ) -> Result<Prepared> {
        let query = history::query_for(pool, "lookup preparation")?;
        let mut prepared = Prepared {
            request: Arc::clone(self),
            query,
            direction,
            remaining: Some(blocks.clone()),
            whole: None,
            refusal: None,
        };
        if fetch.is_none() && !matches!(self.occurrence, Occurrence::EventNames | Occurrence::Calls)
        {
            let source = match self.occurrence {
                Occurrence::Signers | Occurrence::Hashes => Some(Entry::Extrinsics),
                Occurrence::Events
                | Occurrence::Keys
                | Occurrence::EventNames
                | Occurrence::Calls => None,
            };
            let index = prepared.capture(blocks, None, source, events)?;
            prepared.require()?;
            prepared.whole = Some(index);
        }
        Ok(prepared)
    }

    fn source_name(&self) -> &'static str {
        match self.occurrence {
            Occurrence::Signers | Occurrence::Hashes | Occurrence::Calls => "extrinsics",
            Occurrence::Events | Occurrence::EventNames => "events",
            Occurrence::Keys => "keys",
        }
    }
}

impl Prepared {
    pub(crate) fn charge(&self) -> Result<Charge> {
        self.query.charge(0).map_err(memory)
    }

    pub(crate) fn block(&mut self) -> Result<Option<u32>> {
        self.require()?;
        Ok(self.remaining.as_ref().map(|range| match self.direction {
            Direction::Forward => *range.start(),
            Direction::Reverse => *range.end(),
        }))
    }

    pub(crate) fn keys(
        &mut self,
        control: Option<Arc<StatementControl>>,
    ) -> Result<Option<PostingCursor>> {
        let Some(block) = self.block()? else { return Ok(None) };
        let (run, _) = self.request.view.selection(block).map_err(error::external("lookup"))?;
        self.enter(run, None, None, control).map(Some)
    }

    pub(crate) fn enter(
        &mut self,
        run: RangeInclusive<u32>,
        source: Option<Entry>,
        member: Option<&[u8]>,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        let (index, blocks) = self.advance(run, source)?;
        let mut scan = self.query.charge(size_of::<PostingCursor>()).map_err(memory)?;
        let first = *blocks.start();
        let request = &self.request;
        let prefix = match &request.typed {
            Some((entry, value)) => encode(
                &index.history(),
                entry,
                request.occurrence,
                value,
                request.view.store().chain().ss58_format(),
                first,
                &mut scan,
            )?,
            None => {
                let member = member.expect("a direct lookup enters with its member");
                scan.grow(member.encoded_size()).map_err(memory)?;
                member.encode()
            }
        };
        let cursor = index
            .cursor_in(blocks, &prefix, self.direction, usize::MAX, &scan)
            .map_err(error::external("lookup"))?;
        Ok(PostingCursor {
            index,
            first,
            prefix,
            cursor,
            counted: 0,
            names: None,
            previous: None,
            scan,
            control,
        })
    }

    pub(crate) fn skip(&mut self, run: RangeInclusive<u32>, source: Entry) -> Result<()> {
        let _ = self.advance(run, Some(source))?;
        self.require()
    }

    fn advance(
        &mut self,
        run: RangeInclusive<u32>,
        source: Option<Entry>,
    ) -> Result<(Arc<Index>, RangeInclusive<u32>)> {
        let remaining = self.remaining.take().expect("the lookup has another block");
        let span = crate::preparation::overlap(run, &remaining).expect("the run meets this scan");
        let (index, blocks) = match &self.whole {
            Some(index) => (Arc::clone(index), span),
            None => {
                let index = self.capture(span, Some(self.direction), source, None)?;
                let blocks = index.blocks();
                (index, blocks)
            }
        };
        self.remaining = history::after(&remaining, &blocks, self.direction);
        Ok((index, blocks))
    }

    fn require(&mut self) -> Result<()> {
        let Some(error) = self.refusal.take() else { return Ok(()) };
        if let StoreError::MissingParentState { block } | StoreError::UnknownIndex { block } = error
        {
            return Err(unindexed(&self.request, &self.query, block)?);
        }
        if let StoreError::MissingHistory { block: _ } = error {
            return Err(error::external(self.request.source_name())(error));
        }
        Err(failure(error))
    }

    fn coverage(
        &self,
        history: &History,
        source: Entry,
        blocks: RangeInclusive<u32>,
        fetch: Option<Direction>,
    ) -> Result<(RangeInclusive<u32>, Option<StoreError>)> {
        let name = self.request.source_name();
        let span = history::extent(history, &source, blocks.clone(), fetch)
            .map_err(error::external(name))?;
        history
            .require(&BTreeSet::from([source]), span.clone(), Some(&self.query))
            .map_err(error::external(name))?;
        let refusal =
            history::after(&blocks, &span, self.direction).map(|rest| StoreError::MissingHistory {
                block: match self.direction {
                    Direction::Forward => *rest.start(),
                    Direction::Reverse => *rest.end(),
                },
            });
        Ok((span, refusal))
    }

    fn capture(
        &mut self,
        mut blocks: RangeInclusive<u32>,
        fetch: Option<Direction>,
        source: Option<Entry>,
        events: Option<&crate::events::Reader>,
    ) -> Result<Arc<Index>> {
        let direction = fetch.unwrap_or(Direction::Forward);
        let request = &self.request;
        let entry = match &request.typed {
            Some((entry, _)) => entry.clone(),
            None => source.clone().expect("direct occurrence has a source"),
        };
        let occurrence = request.occurrence;
        let query = &self.query;
        let history = Arc::new(
            request
                .view
                .lookup_history(&request.head, &entry, occurrence, blocks.clone(), query)
                .map_err(error::external("lookup"))?,
        );
        if let Some(source) = source {
            (blocks, self.refusal) = self.coverage(&history, source, blocks, fetch)?;
        }
        if occurrence == Occurrence::Keys
            && direction == Direction::Reverse
            && let Some(parent) = history.first()
            && parent != 0
            && blocks.contains(&parent)
            && parent < *blocks.end()
        {
            self.refusal = Some(StoreError::MissingParentState { block: parent });
            blocks = import::keys_after(parent)..=*blocks.end();
        }
        for (span, indexed) in history.lookup_runs(&entry, blocks.clone()) {
            if indexed {
                continue;
            }
            if direction == Direction::Reverse && span.end() != blocks.end() {
                self.refusal = Some(StoreError::UnknownIndex { block: *span.end() });
                blocks = *span.end() + 1..=*blocks.end();
                continue;
            }
            let block = match direction {
                Direction::Forward => *span.start(),
                Direction::Reverse => *span.end(),
            };
            if let Some(reader) = events {
                let _ = reader.enter(block, error::declared::Rule::Account, &mut self.charge()?)?;
            }
            return Err(unindexed(request, query, block)?);
        }
        if let Some(reader) = events {
            reader.require_sources(&history, &blocks, &mut self.charge()?)?;
        }
        let (index, refusal) = match request
            .view
            .store()
            .prepare_lookup(history, entry, occurrence, blocks, direction, query)
        {
            Ok(prepared) => prepared,
            Err(StoreError::MissingParentState { block }) if occurrence == Occurrence::Keys => {
                return Err(unindexed(request, query, block)?);
            }
            Err(error) => return Err(failure(error)),
        };
        if let Some(error) = refusal {
            self.refusal = Some(error);
        }
        Ok(Arc::new(index))
    }
}

fn failure(error: StoreError) -> DataFusionError {
    if matches!(
        error,
        StoreError::MissingIndexRows { index: _, block: _ } | StoreError::KeysPending { block: _ }
    ) {
        return error::converted(error);
    }
    error::external("lookup")(error)
}

pub(crate) struct MatchedRow {
    pub row: file::Row,
    pub charge: Charge,
}

/// One seek in the runtime the scan has entered.
pub(crate) struct PostingCursor {
    index: Arc<Index>,
    first: u32,
    prefix: Vec<u8>,
    cursor: import::Candidates,
    counted: u64,
    names: Option<(RangeInclusive<u32>, Resolved, Charge)>,
    previous: Option<(Resolved, Charge)>,
    scan: Charge,
    control: Option<Arc<StatementControl>>,
}

impl PostingCursor {
    pub(crate) fn history(&self) -> Arc<History> {
        self.index.history()
    }

    pub(crate) fn prefix(&self) -> &[u8] {
        &self.prefix
    }

    pub(crate) fn source_name(
        &mut self,
        block: u32,
        prefix: &[u8],
    ) -> Result<Option<(&str, &str)>, StoreError> {
        let first = self.first;
        // Removals at the boundary can interleave with additions throughout its first block.
        let previous = block < first;
        if self.names.as_ref().is_none_or(|(range, _, _)| !range.contains(&block))
            && !(previous && self.previous.is_some())
        {
            let mut charge = self.scan.split(0);
            let (range, index) = self.index.source_names(block, &mut charge)?;
            if range.contains(&first) {
                self.names = Some((range, index, charge));
            } else {
                self.previous = Some((index, charge));
            }
        }
        let index = match &self.previous {
            Some((index, _)) if previous => index,
            _ => &self.names.as_ref().expect("the posting run is open").1,
        };
        Ok(index
            .domain()
            .sources
            .iter()
            .find(|(name, _)| name.prefix.as_slice() == prefix)
            .map(|(name, _)| (name.pallet.as_str(), name.name.as_str())))
    }

    pub(crate) fn next_row(&mut self) -> Option<Result<MatchedRow>> {
        let found = self.cursor.advance(&self.index, &self.scan);
        let total = self.cursor.read_bytes();
        if let Some(control) = &self.control {
            control.add_bytes_fetched(total.saturating_sub(self.counted));
        }
        self.counted = total;
        Some(
            found?
                .map(|(row, charge)| MatchedRow { row, charge })
                .map_err(error::external("lookup")),
        )
    }

    pub(crate) fn grouped<T>(mut self) -> GroupedCursor<T> {
        let charge = self.scan.split(0);
        GroupedCursor { cursor: self, rows: Vec::new(), charge }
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
            let row = locate(&matched.row, self.cursor.prefix())?;
            if self.rows.len() == self.rows.capacity() {
                let additional = self.rows.capacity().max(1);
                self.charge.reserve(&mut self.rows, additional).map_err(memory)?;
            }
            self.rows.push(row);
            let full = match bound {
                Some(limit) => self.rows.len() == limit.get(),
                None => !self.cursor.cursor.continues(),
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

fn unindexed(request: &Request, query: &Arc<Budget>, block: u32) -> Result<DataFusionError> {
    let head = request.head.header().number;
    let (entry, _) = request.typed.as_ref().expect("only a typed index can be undeclared");
    let occurrence = request.occurrence;
    let Entry::Index(path) = entry else {
        return Err(error::external("lookup")(StoreError::InvalidSource));
    };
    let mut charge = query.charge(0).map_err(memory)?;
    let (through, _) = shukuzo_store::code::state(head);
    let rows = request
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
    let covered = match start {
        Some(first) => import::indexed_from(&request.view, &request.head, entry, occurrence, first)
            .map_err(error::external("lookup"))?,
        None => None,
    };
    let cause = if occurrence == Occurrence::Keys
        && block != 0
        && block <= request.view.first_history_point().map_err(error::external("lookup"))?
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
