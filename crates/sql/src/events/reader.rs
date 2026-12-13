use crate::error::{converted, external};
use crate::history;
use crate::tables::{IDENTITY_LEN, Statement};
use core::ops::{ControlFlow, RangeInclusive};
use datafusion::common::{DataFusionError, Result};
use parity_scale_codec::{Compact, Decode as _};
use scale_info::form::PortableForm;
use scale_info::{Field, PortableRegistry, TypeDef, Variant};
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability::Provenance;
use shukuzo_store::import::{History, LookupMetadata};
use shukuzo_store::schema::Storage;
use shukuzo_store::{ErrorKind, StoreError};
use std::collections::BTreeSet;
use std::sync::Arc;

/// One validated event, before Arrow projection. The bytes borrow the captured record.
pub(crate) struct Record<'record> {
    pub index: u32,
    pub extrinsic_index: Option<u32>,
    pub phase: u8,
    pub identity: &'record [u8; IDENTITY_LEN],
    pub pallet: &'record str,
    pub name: &'record str,
    pub encoded: &'record [u8],
    pub payload: &'record [u8],
    pub fields: &'record [Field<PortableForm>],
    pub topics: &'record [u8],
}

/// One checked event encoding and its application position.
pub(crate) struct Encoded<'record> {
    pub extrinsic_index: Option<u32>,
    pub encoded: &'record [u8],
    pub payload: &'record [u8],
    pub phase: u8,
    pub topics: &'record [u8],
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

const WRAPPER_WORDS: usize = 4;
const WORD_BITS: usize = 64;

pub(crate) struct Run {
    blocks: RangeInclusive<u32>,
    identity: [u8; IDENTITY_LEN],
    storage: Arc<Storage>,
    outer: u32,
    topics: u32,
    phase: u32,
    source: Entry,
    wrappers: [u64; WRAPPER_WORDS],
    scan: Program,
}

const _: () = assert!(
    size_of::<Run>()
        <= size_of::<RangeInclusive<u32>>()
            + size_of::<[u8; IDENTITY_LEN]>()
            + size_of::<Arc<Storage>>()
            + size_of::<Entry>()
            + size_of::<Program>()
            + size_of::<[u64; WRAPPER_WORDS]>()
            + 4 * size_of::<u32>(),
    "an event run keeps its source, compilation and three portable type IDs",
);

impl Reader {
    pub(crate) fn new(statement: &Statement, blocks: RangeInclusive<u32>) -> Result<Self> {
        let history = statement.captured();
        let mut allocation =
            history::charge(&history, size_of::<Self>()).map_err(external("events"))?;
        let mut runs = Vec::new();
        if !blocks.is_empty() {
            let (typed, _typed_charge) = history
                .lookup_metadata(&statement.tables.store, blocks.clone())
                .map_err(external("events"))?;
            for LookupMetadata { blocks: span, identity } in typed {
                let first = *span.start();
                let Some(identity) = identity else {
                    return Err(external("events")(StoreError::MissingMetadata { block: first }));
                };
                if let Some(run) = runs.last_mut().filter(|run: &&mut Run| {
                    run.identity == identity && run.blocks.end().checked_add(1) == Some(first)
                }) {
                    run.blocks = *run.blocks.start()..=*span.end();
                    continue;
                }
                let store = &statement.tables.store;
                let facts = store.recorded_facts(&identity).map_err(at_block(first))?;
                let Some(source) = facts.metadata().events() else {
                    return Err(at_block(first)(StoreError::MissingEventDeclaration));
                };
                let storage = store.recorded_storage(&identity, source).map_err(at_block(first))?;
                let Some(storage) = storage else {
                    return Err(at_block(first)(StoreError::MissingEventDeclaration));
                };
                let source = source.clone();
                let run = Run::new(span, &identity, source, storage, &mut allocation)
                    .map_err(at_block(first))?;
                keep(&mut runs, run, &mut allocation).map_err(at_block(first))?;
            }
            let mut next = Some(*blocks.start());
            for run in &runs {
                let first = *run.blocks.start();
                if next != Some(first) {
                    return Err(missing(next.unwrap_or(first)));
                }
                let mut scratch = allocation.split(0);
                scratch
                    .grow(12 * (size_of::<Entry>() + 2 * size_of::<usize>()))
                    .map_err(StoreError::from)
                    .map_err(at_block(first))?;
                history
                    .require(&BTreeSet::from([run.source.clone()]), run.blocks.clone(), None)
                    .map_err(external("events"))?;
                next = run.blocks.end().checked_add(1);
            }
            if let Some(block) = next.filter(|next| next <= blocks.end()) {
                return Err(missing(block));
            }
        }
        Ok(Self { history, runs, _allocation: allocation })
    }

    /// The outer event enum in a declared record layout.
    pub(crate) fn outer(storage: &Storage) -> Result<u32, StoreError> {
        Ok(layout(storage.types())?.outer)
    }

    /// Declarations are exposed without loading event records.
    pub(crate) fn declarations(&self) -> impl Iterator<Item = (u32, &[u8; IDENTITY_LEN], u32)> {
        self.runs.iter().map(|run| (*run.blocks.start(), &run.identity, run.outer))
    }

    pub(crate) fn runs(&self) -> &[Run] {
        &self.runs
    }

    pub(crate) fn run(&self, block: u32) -> Option<&Run> {
        self.runs
            .get(self.runs.partition_point(|run| *run.blocks.end() < block))
            .filter(|run| run.blocks.contains(&block))
    }

    /// Visits the events of `block`: those `witnesses` name, in one forward pass that stops at the
    /// last of them, or without them every event. A witness whose position the block's events do
    /// not hold, or whose event there carries other pallet and variant indices, disagrees with the
    /// index that posted it.
    pub(crate) fn visit(
        &self,
        block: u32,
        witnesses: Option<&[(u32, Witness)]>,
        charge: &mut Charge,
        mut each: impl FnMut(Record<'_>, &mut Charge) -> Result<()>,
    ) -> Result<()> {
        let Some(mut witnesses) = witnesses else {
            return self.pass(block, None, charge, |run, index, encoded, charge| {
                run.describe(index, &encoded)
                    .map_err(at_record(block, index))
                    .and_then(|record| each(record, charge))
                    .map(|()| true)
            });
        };
        let posted = witnesses.first().map(|(_, witness)| witness.index);
        self.pass(block, posted, charge, |run, index, encoded, charge| {
            while let Some(((_, witness), rest)) = witnesses.split_first()
                && witness.index == index
            {
                if !encoded.encoded.starts_with(&witness.tags) {
                    return Err(mismatch(block, index));
                }
                each(run.describe(index, &encoded).map_err(at_record(block, index))?, charge)?;
                witnesses = rest;
            }
            Ok(!witnesses.is_empty())
        })?;
        match witnesses.first() {
            Some((_, witness)) => Err(mismatch(block, witness.index)),
            None => Ok(()),
        }
    }

    /// Visits checked event encodings without looking up names or payload fields.
    pub(crate) fn visit_encoded(
        &self,
        block: u32,
        charge: &mut Charge,
        mut each: impl FnMut(Encoded<'_>, &mut Charge) -> Result<()>,
    ) -> Result<()> {
        self.pass(block, None, charge, |run, index, encoded, charge| {
            run.check_wrapper(&encoded)
                .map_err(at_record(block, index))
                .and_then(|()| each(encoded, charge))
                .map(|()| true)
        })
    }

    /// Walks the events of `block` in order while `each` asks for the next. A walk reads a block
    /// keeping no value as the declared default; a read of the event at `posted` refuses it.
    fn pass(
        &self,
        block: u32,
        posted: Option<u32>,
        charge: &mut Charge,
        mut each: impl FnMut(&Run, u32, Encoded<'_>, &mut Charge) -> Result<bool>,
    ) -> Result<()> {
        let Some(run) = self.run(block) else { return Err(missing(block)) };
        let Entry::Main(prefix) = &run.source else { return Err(missing(block)) };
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
                .default_value()
                .ok_or(StoreError::UnsupportedMetadata)
                .map_err(at_block(block))?,
        };
        crate::probe::count(crate::probe::Site::EventsPassed { value: &input }, 1);
        let count = Compact::<u32>::decode(&mut input)
            .map_err(StoreError::from)
            .map_err(at_block(block))?
            .0;
        let mut next = 0;
        let walked =
            run.scan.scan_members(&mut input, count, &mut source, |index, bytes, found| {
                next = index + 1;
                let read = run
                    .encoded(bytes, found)
                    .map_err(at_record(block, index))
                    .and_then(|encoded| each(run, index, encoded, charge));
                match read {
                    Ok(false) if next < count => ControlFlow::Break(Ok(())),
                    Ok(_) => ControlFlow::Continue(()),
                    Err(error) => ControlFlow::Break(Err(error)),
                }
            });
        if let ControlFlow::Break(read) =
            walked.map_err(StoreError::from).map_err(at_record(block, next))?
        {
            return read;
        }
        if !input.is_empty() {
            let error = shukuzo_core::scale::ScaleError::UnexpectedBytes { count: input.len() };
            return Err(at_block(block)(StoreError::from(error)));
        }
        Ok(())
    }
}

struct Layout {
    phase: u32,
    outer: u32,
    topics: u32,
}

fn layout(types: &shukuzo_core::schema::Schema) -> Result<Layout, StoreError> {
    let registry = types.registry();
    let Some((root, _)) = types.columns().first() else {
        return Err(StoreError::UnsupportedEventShape);
    };
    let Some(TypeDef::Sequence(items)) = registry.resolve(*root).map(|item| &item.type_def) else {
        return Err(StoreError::UnsupportedEventShape);
    };
    let Some(TypeDef::Composite(record)) =
        registry.resolve(items.type_param.id).map(|item| &item.type_def)
    else {
        return Err(StoreError::UnsupportedEventShape);
    };
    let [phase, event, topics] = record.fields.as_slice() else {
        return Err(StoreError::UnsupportedEventShape);
    };
    Ok(Layout { phase: phase.ty.id, outer: event.ty.id, topics: topics.ty.id })
}

impl Run {
    fn new(
        blocks: RangeInclusive<u32>,
        identity: &[u8; IDENTITY_LEN],
        source: Entry,
        storage: Arc<Storage>,
        charge: &mut Charge,
    ) -> Result<Self, StoreError> {
        let types = storage.types();
        let Layout { phase, outer, topics } = layout(types)?;
        let mut work = charge.split(0);
        work.grow(12 * (size_of::<u32>() + 2 * size_of::<usize>()))?;
        let scan = Program::scanner_item(types, 0, &BTreeSet::from([outer, topics]), &mut work)?;
        charge.absorb(work.split(scan.retained_bytes()));
        let wrappers = wrappers(types.registry(), outer);
        Ok(Self {
            blocks,
            identity: *identity,
            storage,
            outer,
            topics,
            phase,
            source,
            wrappers,
            scan,
        })
    }

    fn encoded<'record>(
        &self,
        bytes: &'record [u8],
        found: &[ScannedMember],
    ) -> Result<Encoded<'record>, StoreError> {
        let (&phase, tail) = bytes.split_first().ok_or(StoreError::UnsupportedEventShape)?;
        let (extrinsic_index, start) = if phase == 0 {
            let ordinal = tail
                .first_chunk::<{ size_of::<u32>() }>()
                .ok_or(StoreError::UnsupportedEventShape)?;
            (Some(u32::from_le_bytes(*ordinal)), 1 + size_of::<u32>())
        } else {
            (None, 1)
        };
        let event = found
            .iter()
            .find(|member| member.ty() == self.outer && member.range().start == start)
            .ok_or(StoreError::UnsupportedEventShape)?;
        let topics = found
            .iter()
            .find(|member| {
                member.ty() == self.topics
                    && member.range().start == event.range().end
                    && member.range().end == bytes.len()
            })
            .ok_or(StoreError::UnsupportedEventShape)?;
        let encoded = bytes.get(event.range().clone()).ok_or(StoreError::UnsupportedEventShape)?;
        let payload = encoded.get(2..).ok_or(StoreError::UnsupportedEventShape)?;
        let topics = bytes.get(topics.range().clone()).ok_or(StoreError::UnsupportedEventShape)?;
        Ok(Encoded { extrinsic_index, encoded, payload, phase, topics })
    }

    fn check_wrapper(&self, encoded: &Encoded<'_>) -> Result<(), StoreError> {
        let [pallet, _] = encoded.encoded.first_chunk().expect("encoded events keep two tags");
        let (slot, bit) = wrapper_bit(*pallet);
        if self.wrappers.get(slot).is_some_and(|word| word & bit != 0) {
            Ok(())
        } else {
            Err(StoreError::UnsupportedEventShape)
        }
    }

    fn describe<'record>(
        &'record self,
        index: u32,
        event: &Encoded<'record>,
    ) -> Result<Record<'record>, StoreError> {
        let Encoded { extrinsic_index, encoded, payload, phase, topics } = *event;
        let [pallet, arm] = encoded.first_chunk().expect("encoded events keep two tags");
        let registry = self.storage.types().registry();
        let pallet = variant(registry, self.outer, *pallet)?;
        let [wrapped] = pallet.fields.as_slice() else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let arm = variant(registry, wrapped.ty.id, *arm)?;
        Ok(Record {
            index,
            extrinsic_index,
            phase,
            identity: &self.identity,
            pallet: &pallet.name,
            name: &arm.name,
            encoded,
            payload,
            fields: &arm.fields,
            topics,
        })
    }

    pub(crate) const fn blocks(&self) -> &RangeInclusive<u32> {
        &self.blocks
    }

    pub(crate) const fn source(&self) -> &Entry {
        &self.source
    }

    pub(crate) fn topics(&self) -> (&Storage, u32) {
        (&self.storage, self.topics)
    }

    pub(crate) fn phase_name(&self, index: u8) -> Result<&str, StoreError> {
        Ok(&variant(self.storage.types().registry(), self.phase, index)?.name)
    }
}

/// Arms whose payload is an event enum. The checked walker has validated its chosen arm.
fn wrappers(registry: &PortableRegistry, outer: u32) -> [u64; WRAPPER_WORDS] {
    let mut allowed = [0_u64; WRAPPER_WORDS];
    let Some(TypeDef::Variant(declaration)) = registry.resolve(outer).map(|item| &item.type_def)
    else {
        return allowed;
    };
    let mut observed = [0_u64; WRAPPER_WORDS];
    for pallet in &declaration.variants {
        let (index, bit) = wrapper_bit(pallet.index);
        let slot = observed.get_mut(index).expect("a tag is eight bits");
        let first = *slot & bit == 0;
        *slot |= bit;
        let [wrapped] = pallet.fields.as_slice() else { continue };
        if first
            && registry
                .resolve(wrapped.ty.id)
                .is_some_and(|ty| matches!(ty.type_def, TypeDef::Variant(_)))
        {
            *allowed.get_mut(index).expect("a tag is eight bits") |= bit;
        }
    }
    allowed
}

fn wrapper_bit(tag: u8) -> (usize, u64) {
    let index = usize::from(tag) / WORD_BITS;
    let bit = 1_u64.unbounded_shl(u32::from(tag) % u64::BITS);
    (index, bit)
}

fn variant(
    registry: &PortableRegistry,
    id: u32,
    index: u8,
) -> Result<&Variant<PortableForm>, StoreError> {
    let Some(TypeDef::Variant(declaration)) = registry.resolve(id).map(|item| &item.type_def)
    else {
        return Err(StoreError::UnsupportedEventShape);
    };
    declaration
        .variants
        .iter()
        .find(|variant| variant.index == index)
        .ok_or(StoreError::UnsupportedEventShape)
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
