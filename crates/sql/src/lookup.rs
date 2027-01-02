use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef};
use arrow::datatypes::{Field, Schema};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::merkle::Entry;
use shukuzo_core::ss58;
use shukuzo_store::code::declared::{Definition, Held, Kind};
use shukuzo_store::import::{self, Direction, Occurrence, Posting};
use shukuzo_store::{StoreError, file};

use crate::block::set::BlockSet;
use crate::boundary::{self, Client, EventFilter, Failure, TopicCompanion};
use crate::error::{self, Place as _};
use crate::history::{self, Capture};
use crate::pruning::Pruning;
use crate::relation;
use crate::session::control::StatementControl;
use crate::tables::Statement;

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

    /// The occurrences of `value` in the typed index `entry`.
    pub(crate) fn typed(
        client: &Arc<Client>,
        entry: Entry,
        occurrence: Occurrence,
        value: ScalarValue,
    ) -> Self {
        Self { client: Arc::clone(client), occurrence, typed: Some((entry, value)) }
    }

    /// The occurrences of the account whose public key is `account`.
    pub(crate) fn account(
        client: &Arc<Client>,
        occurrence: Occurrence,
        account: &[u8; ss58::ACCOUNT_BYTES],
    ) -> Self {
        let entry = Entry::Index(shukuzo_core::schema::declaration::account_path());
        let value = ScalarValue::FixedSizeBinary(32, Some(Vec::from(account)));
        Self::typed(client, entry, occurrence, value)
    }

    pub(crate) fn member(client: &Arc<Client>, occurrence: Occurrence) -> Arc<Self> {
        Arc::new(Self { client: Arc::clone(client), occurrence, typed: None })
    }

    pub(crate) fn prepare(self: &Arc<Self>, blocks: BlockSet, direction: Direction) -> Prepared {
        Prepared { request: Arc::clone(self), direction, remaining: blocks, refusal: None }
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) const fn occurrence(&self) -> Occurrence {
        self.occurrence
    }

    pub(crate) fn is_account(&self) -> bool {
        matches!(
            &self.typed,
            Some((Entry::Index(path), _))
                if *path == shukuzo_core::schema::declaration::account_path()
        )
    }

    pub(crate) fn h160_bytes(&self) -> Option<[u8; crate::ss58::H160_BYTES]> {
        match &self.typed {
            Some((Entry::Index(path), value))
                if *path == shukuzo_core::schema::declaration::h160_path() =>
            {
                crate::ss58::h160_bytes(value).expect("H160 lookup request carries 20 bytes")
            }
            _ => None,
        }
    }

    pub(crate) fn index_span(&self, block: u32) -> Result<Option<RangeInclusive<u32>>> {
        let Some((entry, _)) = &self.typed else { return Ok(None) };
        let encoding = self
            .client
            .lookup_encoding_run(entry.clone(), self.occurrence, block)
            .map_err(failure)?;
        let file =
            self.client.index_span(entry.clone(), self.occurrence, block).map_err(failure)?;
        Ok(crate::preparation::overlap(encoding, &file))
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
    pub(crate) fn occurrence(&self) -> Occurrence {
        self.request.occurrence
    }

    pub(crate) fn step_span(&self, block: u32, source: Entry) -> Result<RangeInclusive<u32>> {
        let remaining = self.remaining.hull();
        let entry = match &self.request.typed {
            Some((entry, _)) => entry.clone(),
            None => source,
        };
        let file = self
            .request
            .client
            .index_span(entry, self.request.occurrence, block)
            .map_err(failure)?;
        Ok(crate::preparation::overlap(file, &remaining).expect("the file holds the next block"))
    }

    pub(crate) fn prune(&mut self, pruning: &Pruning, schema: &Schema) -> Result<()> {
        let remaining = core::mem::take(&mut self.remaining);
        self.remaining = pruning.blocks(&self.request.client, remaining, schema)?;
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
        self.enter(self.remaining.hull(), None, &[], control).map(Some)
    }

    pub(crate) fn skip(&mut self, mut run: RangeInclusive<u32>, source: Entry) -> Result<()> {
        if let Some((entry, _)) = &self.request.typed {
            run = self.encoding_run(entry, self.request.occurrence, run)?;
        }
        let _ = self.advance(run, Some(source))?;
        self.require()
    }

    pub(crate) fn enter(
        &mut self,
        run: RangeInclusive<u32>,
        source: Option<Entry>,
        members: &[Vec<u8>],
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        self.enter_run(run, source, members, None, None, control)
    }

    pub(crate) fn enter_events(
        &mut self,
        run: RangeInclusive<u32>,
        source: Entry,
        filter: Option<EventFilter>,
        topic_tag: Option<[u8; 2]>,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        self.enter_run(run, Some(source), &[], filter, topic_tag, control)
    }

    /// Enters an `Occurrence::EventNames` run intersected with `member` (`Events(account/H160/H256)`)
    /// using symmetric node-side leapfrog, falling back cleanly to `EventNames` when `member`'s
    /// index does not cover the run.
    pub(crate) fn enter_intersected(
        &mut self,
        run: RangeInclusive<u32>,
        source: Entry,
        tags: &[[u8; 2]],
        member: &Request,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        let (member_entry, member_value) = member.typed.as_ref().expect("a member lookup is typed");
        let run = self.encoding_run(member_entry, member.occurrence, run)?;
        let (event_names, span, active_blocks) = self.advance(run, Some(source.clone()))?;
        let client = &self.request.client;
        match client.prepare_lookup(
            member_entry.clone(),
            member.occurrence,
            active_blocks,
            self.direction,
        ) {
            Ok(found) if found.blocks == span => {
                let member_index = Capture { client: Arc::clone(client), id: found.id };
                let prefix = encode(&member_index, member_value, *span.start())?;
                let filter =
                    Some(EventFilter::Intersect { event_entry: source, tags: Vec::from(tags) });
                return self.open_cursor(member_index, span, vec![prefix], filter, None, control);
            }
            Ok(found) => {
                drop(Capture { client: Arc::clone(client), id: found.id });
            }
            Err(Failure::UnknownIndex(_) | Failure::MissingIndexRows { index: _, block: _ }) => {}
            Err(error) => return Err(failure(error)),
        }
        let prefixes: Vec<Vec<u8>> = tags.iter().map(|tag| tag.as_slice().encode()).collect();
        self.open_cursor(event_names, span, prefixes, None, None, control)
    }

    fn enter_run(
        &mut self,
        mut run: RangeInclusive<u32>,
        source: Option<Entry>,
        members: &[Vec<u8>],
        filter: Option<EventFilter>,
        topic_tag: Option<[u8; 2]>,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        if let Some((entry, _)) = &self.request.typed {
            run = self.encoding_run(entry, self.request.occurrence, run)?;
        }
        let companion = match (topic_tag, self.request.h160_bytes(), &source) {
            (Some(tag), Some(addr20), Some(event_entry)) => {
                self.prepare_companion(&mut run, event_entry, &addr20, tag)?
            }
            _ => None,
        };
        let (index, blocks, _) = self.advance(run, source)?;
        let prefixes = match &self.request.typed {
            Some((_, value)) => vec![encode(&index, value, *blocks.start())?],
            None => Vec::from(members),
        };
        self.open_cursor(index, blocks, prefixes, filter, companion, control)
    }

    fn prepare_companion(
        &self,
        run: &mut RangeInclusive<u32>,
        event_entry: &Entry,
        addr20: &[u8; crate::ss58::H160_BYTES],
        tag: [u8; 2],
    ) -> Result<Option<TopicCompanion>> {
        let span = crate::preparation::overlap(run.clone(), &self.remaining.hull())
            .expect("the run meets this scan");
        let at = history::first(&span, self.direction);
        let client = &self.request.client;
        let path = shukuzo_core::schema::declaration::h256_path();
        let h256_entry = Entry::Index(path.clone());
        let encoding = client
            .lookup_encoding_run(h256_entry.clone(), Occurrence::Events, at)
            .map_err(failure)?;
        let file =
            client.index_span(h256_entry.clone(), Occurrence::Events, at).map_err(failure)?;
        let window = crate::preparation::overlap(span, &encoding)
            .and_then(|overlap| crate::preparation::overlap(overlap, &file))
            .expect("the H256 run and file hold the next block");
        match client.prepare_lookup(
            h256_entry.clone(),
            Occurrence::Events,
            self.remaining.within(&window),
            self.direction,
        ) {
            Ok(found) => {
                let capture = Capture { client: Arc::clone(client), id: found.id };
                let mut padded = [0_u8; crate::ss58::H256_BYTES];
                *padded
                    .last_chunk_mut::<{ crate::ss58::H160_BYTES }>()
                    .expect("20-byte H160 fits at the tail of 32-byte H256") = *addr20;
                let value =
                    ScalarValue::FixedSizeBinary(crate::ss58::h256_len(), Some(Vec::from(padded)));
                let prefix = encode(&capture, &value, *found.blocks.start())?;
                drop(capture);
                *run = found.blocks;
                Ok(Some(TopicCompanion {
                    entry: h256_entry,
                    prefix,
                    event_entry: event_entry.clone(),
                    tag,
                }))
            }
            Err(Failure::UnknownIndex(_)) => {
                *run = crate::preparation::overlap(run.clone(), &encoding)
                    .expect("the undeclared H256 run holds the next block");
                Ok(None)
            }
            Err(error) => Err(failure(error)),
        }
    }

    fn encoding_run(
        &self,
        entry: &Entry,
        occurrence: Occurrence,
        run: RangeInclusive<u32>,
    ) -> Result<RangeInclusive<u32>> {
        let Some(at) = self.remaining.first(self.direction) else { return Ok(run) };
        let encoding = self
            .request
            .client
            .lookup_encoding_run(entry.clone(), occurrence, at)
            .map_err(failure)?;
        Ok(crate::preparation::overlap(run, &encoding).expect("the encoding run meets this scan"))
    }

    fn open_cursor(
        &self,
        index: Capture,
        blocks: RangeInclusive<u32>,
        prefixes: Vec<Vec<u8>>,
        filter: Option<EventFilter>,
        companion: Option<TopicCompanion>,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        let prefix = match prefixes.first() {
            Some(first) => first.clone(),
            None => Vec::new(),
        };
        index
            .client
            .seek(index.id, prefixes, self.direction, filter, companion.map(Box::new))
            .map_err(failure)?;
        Ok(PostingCursor {
            direction: self.direction,
            index,
            blocks,
            prefix,
            names: None,
            previous: None,
            control,
        })
    }

    fn advance(
        &mut self,
        run: RangeInclusive<u32>,
        source: Option<Entry>,
    ) -> Result<(Capture, RangeInclusive<u32>, BlockSet)> {
        let span = crate::preparation::overlap(run, &self.remaining.hull())
            .expect("the run meets this scan");
        let (index, blocks) = self.capture(span, source)?;
        let active = self.remaining.within(&blocks);
        let _ = self.remaining.take(usize::MAX, &blocks, self.direction);
        Ok((index, blocks, active))
    }

    fn require(&mut self) -> Result<()> {
        let Some(error) = self.refusal.take() else { return Ok(()) };
        if let Failure::MissingParent(block) | Failure::UnknownIndex(block) = error {
            return Err(unindexed(&self.request, block)?);
        }
        if let Failure::MissingHistory(_) = error {
            return Err(error.into_error().at(self.request.source_name()));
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
                .map_err(|error| error.into_error().at(name))?;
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
    error.into_error().at("lookup")
}

/// One seek in the runtime the scan has entered.
pub(crate) struct PostingCursor {
    direction: Direction,
    index: Capture,
    blocks: RangeInclusive<u32>,
    prefix: Vec<u8>,
    names: Option<(RangeInclusive<u32>, Arc<Definition>)>,
    previous: Option<Arc<Definition>>,
    control: Option<Arc<StatementControl>>,
}

impl PostingCursor {
    pub(crate) fn client(&self) -> &Arc<Client> {
        &self.index.client
    }

    pub(crate) fn prefix(&self) -> &[u8] {
        &self.prefix
    }

    pub(crate) fn rows(&self, limit: NonZeroU32) -> Result<Vec<(file::Row, bool)>> {
        let (batch, read) = self.index.client.postings(self.index.id, limit).map_err(failure)?;
        if let Some(control) = &self.control {
            control.add_bytes_fetched(read);
        }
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
        if self.names.as_ref().is_none_or(|(range, _)| !range.contains(&block))
            && !(previous && self.previous.is_some())
        {
            let (range, index) = self
                .index
                .client
                .source_names(self.index.id, block)
                .map_err(|error| error.into_error().at("index key name"))?;
            if previous {
                self.previous = Some(index);
            } else {
                self.names = Some((range, index));
            }
        }
        let index = match &self.previous {
            Some(index) if previous => index,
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

    /// Reads whole blocks: as many postings as `limit` rows need first, and twice as many each
    /// time those did not do, up to `most`.
    pub(crate) fn grouped(self, limit: Option<usize>, most: NonZeroUsize) -> GroupedCursor {
        let most = history::row_limit(most);
        let first = limit.and_then(NonZeroUsize::new).map(history::row_limit).unwrap_or(most);
        GroupedCursor { cursor: self, pending: Vec::new().into_iter(), next: first.min(most), most }
    }

    fn ordinals(&self, limit: NonZeroU32) -> Result<Vec<Posting>> {
        let (batch, read) = self.index.client.ordinals(self.index.id, limit).map_err(failure)?;
        if let Some(control) = &self.control {
            control.add_bytes_fetched(read);
        }
        Ok(batch)
    }
}

/// One block's postings, in the order of the block.
#[derive(Clone, Copy)]
pub(crate) struct Group<'page> {
    pub block: u32,
    pub rows: &'page [Posting],
}

/// The postings of a page, block by block.
pub(crate) fn groups(page: &[Posting]) -> impl Iterator<Item = Group<'_>> {
    page.chunk_by(|left, right| left.block == right.block)
        .filter_map(|rows| rows.first().map(|first| Group { block: first.block, rows }))
}

/// The postings of a page in the order a scan in `direction` delivers them.
pub(crate) fn ordered(page: &[Posting], direction: Direction) -> impl Iterator<Item = &Posting> {
    groups(page).flat_map(move |group| match direction {
        Direction::Forward => either::Either::Left(group.rows.iter()),
        Direction::Reverse => either::Either::Right(group.rows.iter().rev()),
    })
}

/// Reads a member walk by whole blocks.
pub(crate) struct GroupedCursor {
    cursor: PostingCursor,
    pending: std::vec::IntoIter<Posting>,
    next: NonZeroU32,
    most: NonZeroU32,
}

impl GroupedCursor {
    pub(crate) const fn direction(&self) -> Direction {
        self.cursor.direction
    }

    /// How many postings one reply counts; none after the last posting.
    pub(crate) fn count(&self) -> Result<u32> {
        let index = &self.cursor.index;
        let (count, read) = index.client.count(index.id, self.next).map_err(failure)?;
        if let Some(control) = &self.cursor.control {
            control.add_bytes_fetched(read);
        }
        Ok(count)
    }

    /// The block of the next posting.
    pub(crate) fn next_block(&mut self) -> Result<Option<u32>> {
        if self.pending.as_slice().is_empty() {
            self.pending = self.cursor.ordinals(self.next)?.into_iter();
            self.next = self.next.saturating_add(self.next.get()).min(self.most);
        }
        Ok(self.pending.as_slice().first().map(|posting| posting.block))
    }

    /// The postings one reply holds of `blocks`, and the rest of the block it ends in; none once
    /// the next posting lies outside `blocks`.
    pub(crate) fn page(&mut self, blocks: &RangeInclusive<u32>) -> Result<Vec<Posting>> {
        let _ = self.next_block()?;
        let held = self.pending.len();
        let mut page: Vec<Posting> = Vec::with_capacity(held);
        // Bound: consumes the postings of the finite cursor.
        while (page.len() < held || page.last().is_some_and(|posting| posting.continues))
            && let Some(next) = self.next_block()?
            && blocks.contains(&next)
            && (page.len() < held || page.last().is_some_and(|posting| posting.block == next))
        {
            page.extend(self.pending.next());
        }
        Ok(page)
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

fn encode(index: &Capture, value: &ScalarValue, block: u32) -> Result<Vec<u8>> {
    let declarations = index.client.encoding(index.id, block).map_err(failure)?;
    let encoding = declarations.encoding().map_err(error::external("lookup"))?;
    let typed = literal(value, encoding.field())
        .map_err(|error| error.at(format!("invalid lookup value at block {block}")))?;
    let ss58 = index.client.format();
    let [_, Some(prefix)] =
        encoding.prefixes(typed.as_ref(), 0, ss58).map_err(error::external("lookup"))?
    else {
        return Err(DataFusionError::Plan(format!(
            "lookup value cannot be represented at block {block}"
        )));
    };
    Ok(prefix)
}

fn literal(value: &ScalarValue, field: &Field) -> Result<ArrayRef> {
    if value.is_null() {
        return Err(DataFusionError::Plan(String::from("a lookup value must be non-null")));
    }
    let array = if relation::is_binary(&value.data_type())
        && !matches!(field.data_type(), arrow::datatypes::DataType::FixedSizeBinary(_))
    {
        let fixed = Field::new(
            field.name(),
            arrow::datatypes::DataType::FixedSizeBinary(crate::ss58::account_len()),
            false,
        );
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
