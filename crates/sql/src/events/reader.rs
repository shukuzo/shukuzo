use crate::error::{converted, external};
use crate::history;
use crate::tables::{IDENTITY_LEN, Statement};
use arrow::datatypes::{DataType, Field};
use core::ops::{ControlFlow, RangeInclusive};
use datafusion::common::{DataFusionError, Result};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::decode::program::{Program, ScannedMember, Selection};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_core::schema::SchemaError;
use shukuzo_core::schema::alignment::AlignmentError;
use shukuzo_core::schema::declaration::Tree;
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved, StorageName};
use shukuzo_store::import::History;
use shukuzo_store::{ErrorKind, ReadView, StoreError};
use std::collections::BTreeSet;
use std::sync::Arc;

/// One validated event record, before Arrow projection. The bytes borrow the captured row.
pub(crate) struct Record<'record> {
    pub index: u32,
    pub bytes: &'record [u8],
    pub event: &'record [u8],
}

/// One event an index posting names in its block: its position and its pallet and variant
/// indices, which the event there must carry.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Witness {
    pub index: u32,
    pub tags: [u8; 2],
}

/// Opens block event records in the statement's pinned publication.
pub(crate) struct Reader {
    history: Arc<History>,
    runs: Vec<Run>,
    _allocation: Charge,
}

pub(crate) struct Run {
    blocks: RangeInclusive<u32>,
    identity: [u8; IDENTITY_LEN],
    storage: Resolved,
    source: Entry,
    scan: Program,
    keyed: [bool; 256],
    event_member: usize,
}

impl Reader {
    pub(crate) fn new(
        statement: &Statement,
        blocks: RangeInclusive<u32>,
        written: &str,
    ) -> Result<Self> {
        let history = statement.captured();
        let mut allocation =
            history::charge(&history, size_of::<Self>()).map_err(external("events"))?;
        let mut runs = Vec::new();
        if !blocks.is_empty() {
            let declared = crate::error::declared::Rule::Events.read(
                &statement.view,
                &blocks,
                written,
                &mut allocation,
            )?;
            for selected in declared {
                let first = (*selected.blocks.start()).max(*blocks.start());
                let span = first..=(*selected.blocks.end()).min(*blocks.end());
                let outcomes =
                    selected.resolution.expect("the read requires a declared event source");
                let identity = outcomes.identity;
                if let Some(run) = runs.last_mut().filter(|run: &&mut Run| {
                    run.identity == identity && run.blocks.end().checked_add(1) == Some(first)
                }) {
                    run.blocks = *run.blocks.start()..=*span.end();
                    continue;
                }
                let source_name =
                    outcomes.event_source().expect("the read requires one event entry");
                let source = Entry::Main(Key::Prefix(source_name.prefix));
                let storage = event_storage(&statement.view, source_name, first, &mut allocation)
                    .map_err(at_block(first))?;
                let last = *span.end();
                let run = Run::new(span, &identity, source, storage, &mut allocation).map_err(
                    |error| {
                        if first == last {
                            at_block(first)(error)
                        } else {
                            contextual(error, format!("events over blocks {first} to {last}"))
                        }
                    },
                )?;
                keep(&mut runs, run, &mut allocation).map_err(at_block(first))?;
            }
            for run in &runs {
                let first = *run.blocks.start();
                let mut scratch = allocation.split(0);
                scratch
                    .grow(12 * (size_of::<Entry>() + 2 * size_of::<usize>()))
                    .map_err(StoreError::from)
                    .map_err(at_block(first))?;
                history
                    .require(&BTreeSet::from([run.source.clone()]), run.blocks.clone(), None)
                    .map_err(external("events"))?;
            }
        }
        Ok(Self { history, runs, _allocation: allocation })
    }

    pub(crate) fn runs(&self) -> &[Run] {
        &self.runs
    }

    pub(crate) fn run(&self, block: u32) -> Option<&Run> {
        self.runs
            .get(self.runs.partition_point(|run| *run.blocks.end() < block))
            .filter(|run| run.blocks.contains(&block))
    }

    /// Opens the event records of `block` for one forward pass borrowing the captured row.
    /// A witness whose position the block's events do not hold, or whose event there carries
    /// other pallet and variant indices, disagrees with the index that posted it.
    pub(crate) fn records<R>(
        &self,
        block: u32,
        witnesses: Option<&[(u32, Witness)]>,
        charge: &mut Charge,
        body: impl FnOnce(Records<'_>, &mut Charge) -> Result<R>,
    ) -> Result<R> {
        let Some(run) = self.run(block) else { return Err(missing(block)) };
        let Entry::Main(prefix) = &run.source else { return Err(missing(block)) };
        let posted = witnesses.and_then(|list| list.first().map(|(_, witness)| witness.index));
        let mut source = charge.split(0);
        let (row, _reads) = self.history.point_row(
            &run.source,
            block,
            prefix.bytes(),
            Provenance::Applied,
            &mut source,
        );
        let row = row.map_err(at_block(block))?;
        let stored = row
            .as_ref()
            .map(|row| shukuzo_store::file::storage(row.payload()))
            .transpose()
            .map_err(at_block(block))?
            .flatten();
        let mut input = match (stored, posted) {
            (Some(value), _) => value.bytes,
            (None, Some(index)) => return Err(mismatch(block, index)),
            (None, None) => run
                .storage
                .storage()
                .root
                .default_value()
                .ok_or(StoreError::UnsupportedMetadata)
                .map_err(at_block(block))?,
        };
        crate::probe::count(crate::probe::Site::EventsPassed { value: &input }, 1);
        let count = Compact::<u32>::decode(&mut input)
            .map_err(StoreError::from)
            .map_err(at_block(block))?
            .0;
        body(Records { run, block, count, input, witnesses, source }, charge)
    }
}

/// One block's validated event records borrowing the captured storage row.
pub(crate) struct Records<'input> {
    run: &'input Run,
    block: u32,
    count: u32,
    input: &'input [u8],
    witnesses: Option<&'input [(u32, Witness)]>,
    source: Charge,
}

impl<'input> Records<'input> {
    pub(crate) fn expected(&self) -> usize {
        match self.witnesses {
            Some(list) => list.len(),
            None => usize::try_from(self.count).unwrap_or(0),
        }
    }

    pub(crate) const fn bytes(&self) -> usize {
        self.input.len()
    }

    pub(crate) fn walk(mut self, mut each: impl FnMut(Record<'input>) -> Result<()>) -> Result<()> {
        let mut next = 0;
        let walked = self.run.scan.scan_members(
            &mut self.input,
            self.count,
            &mut self.source,
            |index, bytes, found| {
                next = index + 1;
                let read = event_bytes(&self.run.keyed, bytes, found)
                    .map_err(at_record(self.block, index))
                    .and_then(|event| {
                        let record = Record { index, bytes, event };
                        let Some(remaining) = &mut self.witnesses else {
                            each(record)?;
                            return Ok(true);
                        };
                        while let Some(((_, witness), rest)) = remaining.split_first()
                            && witness.index == index
                        {
                            if !record.event.starts_with(&witness.tags) {
                                return Err(mismatch(self.block, index));
                            }
                            each(Record {
                                index: record.index,
                                bytes: record.bytes,
                                event: record.event,
                            })?;
                            *remaining = rest;
                        }
                        Ok(!remaining.is_empty())
                    });
                match read {
                    Ok(false) if next < self.count => ControlFlow::Break(Ok(())),
                    Ok(_) => ControlFlow::Continue(()),
                    Err(error) => ControlFlow::Break(Err(error)),
                }
            },
        );
        if let ControlFlow::Break(read) =
            walked.map_err(StoreError::from).map_err(at_record(self.block, next))?
        {
            return read;
        }
        if !self.input.is_empty() {
            let error =
                shukuzo_core::scale::ScaleError::UnexpectedBytes { count: self.input.len() };
            return Err(at_block(self.block)(StoreError::from(error)));
        }
        if let Some((_, witness)) = self.witnesses.and_then(|list| list.first()) {
            return Err(mismatch(self.block, witness.index));
        }
        Ok(())
    }
}

impl Run {
    fn new(
        blocks: RangeInclusive<u32>,
        identity: &[u8; IDENTITY_LEN],
        source: Entry,
        storage: Resolved,
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        let (record, direct, event_member) = storage.event_record()?;
        let keyed = storage.event_keyed()?;
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let scan = Program::reporting(
            record,
            &Selection::new(field),
            |site| Ok(core::ptr::eq(site.tree, direct).then_some(0)),
            charge,
        )
        .map_err(alignment_error)?;
        Ok(Self { blocks, identity: *identity, storage, source, scan, keyed, event_member })
    }

    pub(crate) const fn blocks(&self) -> &RangeInclusive<u32> {
        &self.blocks
    }

    pub(crate) const fn identity(&self) -> &[u8; IDENTITY_LEN] {
        &self.identity
    }

    pub(crate) const fn storage(&self) -> &Resolved {
        &self.storage
    }

    pub(crate) const fn source(&self) -> &Entry {
        &self.source
    }

    pub(crate) fn event_column_name(&self) -> String {
        event_column_name(&self.storage, self.event_member)
    }
}

pub(crate) fn event_storage(
    view: &ReadView,
    source: &StorageName,
    block: u32,
    charge: &mut Charge,
) -> Result<Resolved, StoreError> {
    let (state, _) = shukuzo_store::code::state(block);
    let mut rows = view.declarations(Kind::Storage, &source.pallet, &source.name, state, charge)?;
    match rows.pop() {
        Some((_, Held::Typed { declared: Some((storage, _)), retained: _ }))
            if matches!(
                storage.definition.as_ref(),
                Definition::Storage { prefix, entry: _ } if *prefix == source.prefix
            ) =>
        {
            Ok(storage)
        }
        Some((_, Held::Unread(reason))) => {
            Err(StoreError::UnreadDeclaration(Box::new((*reason).clone())))
        }
        _ => Err(StoreError::RecordMismatch),
    }
}

pub(crate) fn event_column_name(storage: &Resolved, event_member: usize) -> String {
    let Tree::List { length: None, element } = &storage.storage().root.value else {
        unreachable!("validated event record list");
    };
    let Tree::Record(fields) = element.body() else {
        unreachable!("validated event record");
    };
    let (name, _) = fields.get(event_member).expect("validated direct event position");
    match name {
        Some(name) if !name.is_empty() => name.clone(),
        _ => format!("_{event_member}"),
    }
}

fn event_bytes<'record>(
    keyed: &[bool; 256],
    bytes: &'record [u8],
    found: &[ScannedMember],
) -> Result<&'record [u8], StoreError> {
    let event =
        found.iter().find(|member| member.ty() == 0).ok_or(StoreError::UnsupportedEventShape)?;
    let encoded = bytes.get(event.range().clone()).ok_or(StoreError::UnsupportedEventShape)?;
    let [pallet, _arm] = encoded.first_chunk::<2>().ok_or(StoreError::UnsupportedEventShape)?;
    if !keyed[usize::from(*pallet)] {
        return Err(StoreError::UnsupportedEventShape);
    }
    Ok(encoded)
}

fn alignment_error(error: AlignmentError) -> StoreError {
    match error {
        AlignmentError::Memory(error) => StoreError::from(error),
        AlignmentError::Decode(error) => StoreError::from(error).reservation(),
        AlignmentError::Schema(error) => StoreError::from(error),
        AlignmentError::Encode(error) => StoreError::from(error),
        AlignmentError::Arrow(error) => StoreError::from(*error),
        AlignmentError::Nesting => StoreError::from(SchemaError::NestingTooDeep { ty: 0 }),
        AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::OutsideDomain
        | AlignmentError::UnexpectedTrailingBytes
        | AlignmentError::UnknownDeclaration => StoreError::UnsupportedEventShape,
    }
}

fn keep<T>(items: &mut Vec<T>, item: T, charge: &mut Charge) -> Result<(), StoreError> {
    if items.len() == items.capacity() {
        charge.reserve(items, items.capacity().max(1))?;
    }
    items.push(item);
    Ok(())
}

/// The refusal of an index posting for event `index` of `block` that the block's events do not
/// hold: the index disagrees with the history it derives from.
pub(crate) fn mismatch(block: u32, index: u32) -> DataFusionError {
    at_record(block, index)(StoreError::RecordMismatch)
}

fn missing(block: u32) -> DataFusionError {
    external("events")(StoreError::MissingHistory { block })
}

fn at_block(block: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| contextual(error, format!("events at block {block}"))
}

fn at_record(block: u32, index: u32) -> impl FnOnce(StoreError) -> DataFusionError {
    move |error| contextual(error, format!("event {index} at block {block}"))
}

fn contextual(error: StoreError, context: String) -> DataFusionError {
    match error.kind() {
        ErrorKind::Ended | ErrorKind::Exhausted => external("events")(error),
        ErrorKind::Backend
        | ErrorKind::Damaged
        | ErrorKind::Newer
        | ErrorKind::Source
        | ErrorKind::Request
        | ErrorKind::Unavailable => converted(error).context(context),
    }
}
