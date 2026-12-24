use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef};
use arrow::datatypes::{Field, Schema};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::code::declared::{Definition, Held, Kind};
use shukuzo_store::import::{self, Direction, Occurrence, Posting};
use shukuzo_store::{StoreError, file};

use crate::block::set::BlockSet;
use crate::boundary::{self, Client, Failure};
use crate::history::{self, Capture};
use crate::pruning::Pruning;
use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{error, relation};

const MAX_POSTINGS: NonZeroU32 = NonZeroU32::new(file::PAGE_ROWS).expect("a page holds postings");
pub(crate) struct Prepared {
    request: Arc<Request>,
    direction: Direction,
    remaining: BlockSet,
    refusal: Option<Failure>,
}

pub(crate) struct Request {
    client: Arc<Client>,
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
            client: Arc::clone(&statement.client),
            occurrence,
            typed: Some((entry.clone(), value.clone())),
        }
    }

    pub(crate) fn member(client: &Arc<Client>, occurrence: Occurrence) -> Arc<Self> {
        Arc::new(Self { client: Arc::clone(client), occurrence, typed: None })
    }

    pub(crate) fn prepare(self: &Arc<Self>, blocks: BlockSet, direction: Direction) -> Prepared {
        Prepared { request: Arc::clone(self), direction, remaining: blocks, refusal: None }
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
    pub(crate) fn step_span(&self, block: u32) -> Result<RangeInclusive<u32>> {
        let remaining = self.remaining.hull();
        let Some((entry, _)) = &self.request.typed else { return Ok(remaining) };
        let file = self
            .request
            .client
            .index_span(entry.clone(), self.request.occurrence, block)
            .map_err(failure)?;
        Ok(crate::preparation::overlap(file, &remaining).expect("the file holds the next block"))
    }

    pub(crate) fn prune(&mut self, pruning: &Pruning, schema: &Schema) -> Result<()> {
        self.remaining = pruning.blocks(core::mem::take(&mut self.remaining), schema)?;
        Ok(())
    }

    pub(crate) fn block(&mut self) -> Result<Option<u32>> {
        self.require()?;
        Ok(self.remaining.first(self.direction))
    }

    pub(crate) fn keys(
        &mut self,
        control: Option<Arc<StatementControl>>,
    ) -> Result<Option<PostingCursor>> {
        let Some(_) = self.block()? else { return Ok(None) };
        self.enter(self.remaining.hull(), None, None, control).map(Some)
    }

    pub(crate) fn skip(&mut self, run: RangeInclusive<u32>, source: Entry) -> Result<()> {
        let _ = self.advance(run, Some(source))?;
        self.require()
    }

    pub(crate) fn enter(
        &mut self,
        mut run: RangeInclusive<u32>,
        source: Option<Entry>,
        member: Option<&[u8]>,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        if let Some((entry, _)) = &self.request.typed
            && let Some(at) = self.remaining.first(self.direction)
        {
            let encoding = self
                .request
                .client
                .lookup_encoding_run(entry.clone(), self.request.occurrence, at)
                .map_err(failure)?;
            run = crate::preparation::overlap(run, &encoding)
                .expect("the encoding run meets this scan");
        }
        let (index, blocks) = self.advance(run, source)?;
        let mut scan = Charge::default();
        let request = &self.request;
        let prefix = match &request.typed {
            Some((_, value)) => encode(&index, value, *blocks.start(), &mut scan)?,
            None => {
                let member = member.expect("a direct lookup enters with its member");
                scan.grow(member.encoded_size()).map_err(memory)?;
                member.encode()
            }
        };
        index.client.seek(index.id, prefix.clone(), self.direction).map_err(failure)?;
        Ok(PostingCursor {
            direction: self.direction,
            index,
            blocks,
            prefix,
            names: None,
            previous: None,
            scan,
            control,
        })
    }

    fn advance(
        &mut self,
        run: RangeInclusive<u32>,
        source: Option<Entry>,
    ) -> Result<(Capture, RangeInclusive<u32>)> {
        let span = crate::preparation::overlap(run, &self.remaining.hull())
            .expect("the run meets this scan");
        let (index, blocks) = self.capture(span, source)?;
        let _ = self.remaining.take(usize::MAX, &blocks, self.direction);
        Ok((index, blocks))
    }

    fn require(&mut self) -> Result<()> {
        let Some(error) = self.refusal.take() else { return Ok(()) };
        if let Failure::MissingParent(block) | Failure::UnknownIndex(block) = error {
            return Err(unindexed(&self.request, block)?);
        }
        if let Failure::MissingHistory(_) = error {
            return Err(error.into_error().context(self.request.source_name()));
        }
        Err(failure(error))
    }

    /// Keeps the `refusal` of the block past `span` when that block is wanted: a gap is none.
    fn refuse(&mut self, refusal: Option<Failure>, span: &RangeInclusive<u32>) {
        if refusal.is_some() && self.remaining.follows(span, self.direction) {
            self.refusal = refusal;
        }
    }

    fn capture(
        &mut self,
        mut blocks: RangeInclusive<u32>,
        source: Option<Entry>,
    ) -> Result<(Capture, RangeInclusive<u32>)> {
        let direction = self.direction;
        let request = Arc::clone(&self.request);
        let entry = match &request.typed {
            Some((entry, _)) => entry.clone(),
            None => source.clone().expect("direct occurrence has a source"),
        };
        let occurrence = request.occurrence;
        let at = history::first(&blocks, direction);
        let client = &request.client;
        let file = client.index_span(entry.clone(), occurrence, at).map_err(failure)?;
        blocks = crate::preparation::overlap(file, &blocks).expect("the file holds the next block");
        if let Some(source) = source {
            let name = request.source_name();
            let (span, refusal) = client
                .kept_extent(source, blocks, direction)
                .map_err(|error| error.into_error().context(name))?;
            self.refuse(refusal, &span);
            blocks = span;
        }
        if occurrence == Occurrence::Keys && direction == Direction::Reverse {
            match client.open().first.clone() {
                Ok(parent) if parent != 0 && blocks.contains(&parent) && parent < *blocks.end() => {
                    blocks = import::keys_after(parent)..=*blocks.end();
                    self.refuse(Some(Failure::MissingParent(parent)), &blocks);
                }
                Ok(_) | Err(Failure::MissingHead) => {}
                Err(error) => return Err(failure(error)),
            }
        }
        let boundary::Lookup { id, blocks, refusal } = match client.prepare_lookup(
            entry,
            occurrence,
            self.remaining.within(&blocks),
            direction,
        ) {
            Ok(prepared) => prepared,
            Err(Failure::MissingParent(block)) if occurrence == Occurrence::Keys => {
                return Err(unindexed(&request, block)?);
            }
            Err(Failure::UnknownIndex(block)) if request.typed.is_some() => {
                return Err(unindexed(&request, block)?);
            }
            Err(error) => return Err(failure(error)),
        };
        if refusal.is_some() {
            self.refusal = refusal;
        }
        Ok((Capture { client: Arc::clone(client), id }, blocks))
    }
}

fn failure(error: Failure) -> DataFusionError {
    if matches!(error, Failure::MissingIndexRows { index: _, block: _ } | Failure::KeysPending(_)) {
        return error.into_error();
    }
    error.into_error().context("lookup")
}

/// One seek in the runtime the scan has entered.
pub(crate) struct PostingCursor {
    direction: Direction,
    index: Capture,
    blocks: RangeInclusive<u32>,
    prefix: Vec<u8>,
    names: Option<(RangeInclusive<u32>, Arc<Definition>, Charge)>,
    previous: Option<(Arc<Definition>, Charge)>,
    scan: Charge,
    control: Option<Arc<StatementControl>>,
}

impl PostingCursor {
    pub(crate) fn source(&self) -> (Arc<Client>, RangeInclusive<u32>) {
        (Arc::clone(&self.index.client), self.blocks.clone())
    }

    pub(crate) fn prefix(&self) -> &[u8] {
        &self.prefix
    }

    pub(crate) fn rows(
        &self,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Result<Vec<(file::Row, bool)>> {
        let (batch, read) = self.index.client.postings(self.index.id, limit).map_err(failure)?;
        if let Some(control) = &self.control {
            control.add_bytes_fetched(read);
        }
        let mut bytes = batch.capacity() * size_of::<(file::Row, bool)>();
        for (row, _) in &batch {
            bytes += row.capacity();
        }
        charge.resize(bytes).map_err(memory)?;
        Ok(batch)
    }

    pub(crate) fn source_name(
        &mut self,
        block: u32,
        prefix: &[u8],
    ) -> Result<Option<(&str, &str)>> {
        let first = *self.blocks.start();
        // Removals at the boundary can interleave with additions throughout its first block.
        let previous = block < first;
        if self.names.as_ref().is_none_or(|(range, _, _)| !range.contains(&block))
            && !(previous && self.previous.is_some())
        {
            let mut charge = self.scan.split(0);
            let (range, index) = self
                .index
                .client
                .source_names(self.index.id, block)
                .map_err(|error| error.into_error().context("index key name"))?;
            charge.grow(index.encoded_size()).map_err(memory)?;
            if previous {
                self.previous = Some((index, charge));
            } else {
                self.names = Some((range, index, charge));
            }
        }
        let index = match &self.previous {
            Some((index, _)) if previous => index,
            _ => &self.names.as_ref().expect("the posting run is open").1,
        };
        let Definition::Index(domain) = index.as_ref() else {
            unreachable!("an index name declares a domain");
        };
        Ok(domain
            .sources
            .iter()
            .find(|(name, _)| name.prefix.as_slice() == prefix)
            .map(|(name, _)| (name.pallet.as_str(), name.name.as_str())))
    }

    pub(crate) fn grouped(mut self) -> GroupedCursor {
        let charge = self.scan.split(0);
        let held = self.scan.split(0);
        GroupedCursor {
            cursor: self,
            pending: Vec::new().into_iter(),
            held,
            rows: Vec::new(),
            charge,
        }
    }

    fn ordinals(&self, charge: &mut Charge) -> Result<Vec<Posting>> {
        let (batch, read) =
            self.index.client.ordinals(self.index.id, MAX_POSTINGS).map_err(failure)?;
        if let Some(control) = &self.control {
            control.add_bytes_fetched(read);
        }
        charge.resize(batch.capacity() * size_of::<Posting>()).map_err(memory)?;
        Ok(batch)
    }
}

/// One block's deduplicated posting identities borrowed from a [`GroupedCursor`].
pub(crate) struct Group<'cursor> {
    pub block: u32,
    pub rows: &'cursor [Posting],
}

/// One block's postings in the order a scan in `direction` delivers them.
pub(crate) fn ordered(group: &[Posting], direction: Direction) -> impl Iterator<Item = &Posting> {
    match direction {
        Direction::Forward => either::Either::Left(group.iter()),
        Direction::Reverse => either::Either::Right(group.iter().rev()),
    }
}

/// Reads one block's deduplicated occurrences from a member walk.
pub(crate) struct GroupedCursor {
    cursor: PostingCursor,
    pending: std::vec::IntoIter<Posting>,
    held: Charge,
    rows: Vec<Posting>,
    charge: Charge,
}

impl GroupedCursor {
    pub(crate) const fn direction(&self) -> Direction {
        self.cursor.direction
    }

    /// The block of the next group.
    pub(crate) fn next_block(&mut self) -> Result<Option<u32>> {
        if self.pending.as_slice().is_empty() {
            self.pending = self.cursor.ordinals(&mut self.held)?.into_iter();
        }
        Ok(self.pending.as_slice().first().map(|posting| posting.block))
    }

    pub(crate) fn next_group(&mut self) -> Result<Option<Group<'_>>> {
        self.rows.clear();
        // Bound: consumes one block's occurrences from the finite cursor.
        while self.next_block()?.is_some()
            && let Some(posting) = self.pending.next()
        {
            crate::table::push(&mut self.rows, posting, &mut self.charge).map_err(memory)?;
            if !posting.continues {
                break;
            }
        }
        let Some(first) = self.rows.first() else { return Ok(None) };
        Ok(Some(Group { block: first.block, rows: self.rows.as_slice() }))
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
    index: &Capture,
    value: &ScalarValue,
    block: u32,
    charge: &mut Charge,
) -> Result<Vec<u8>> {
    let mut scratch = charge.split(0);
    let declarations = index.client.encoding(index.id, block).map_err(failure)?;
    scratch.grow(declarations.encoded_size()).map_err(memory)?;
    let encoding = declarations.encoding(&mut scratch).map_err(error::external("lookup"))?;
    let typed = literal(value, encoding.field(), &mut scratch)
        .map_err(|error| error.context(format!("invalid lookup value at block {block}")))?;
    let ss58 = index.client.format();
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

fn unindexed(request: &Request, block: u32) -> Result<DataFusionError> {
    let client = &request.client;
    let head = client.open().head.number;
    let (entry, _) = request.typed.as_ref().expect("only a typed index can be undeclared");
    let occurrence = request.occurrence;
    let Entry::Index(path) = entry else {
        return Err(error::external("lookup")(StoreError::InvalidSource));
    };
    let through = shukuzo_store::code::state(head);
    let rows = client
        .declarations(Kind::Index, String::new(), format!("{path}"), through)
        .map_err(failure)?;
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
        Some(first) => client.indexed_from(entry.clone(), occurrence, first).map_err(failure)?,
        None => None,
    };
    let cause = if occurrence == Occurrence::Keys
        && block != 0
        && block <= client.open().first.clone().map_err(failure)?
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
