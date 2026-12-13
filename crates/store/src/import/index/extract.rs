use core::ops::ControlFlow;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::{Compact, Decode as _, Encode as _};
use scale_info::TypeDef;
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::AlignmentError;

use crate::schema::Storage;
use crate::{ErrorKind, IndexInput, StoreError};

use crate::import::index::boundary::Member;
use crate::import::index::domain::TypeDomain;
use crate::import::index::{PALLET_COUNT, event_suffix};

/// Visits the selected parts of a whole key after verifying every selected and unselected part.
pub(crate) fn storage_members<'key>(
    schema: &Storage,
    positions: &[usize],
    entry: &Entry,
    key: &'key [u8],
    block: u32,
    domain: &TypeDomain,
    admit: &mut Charge,
) -> Result<Vec<Member<'key>>, StoreError> {
    let Entry::Main(prefix) = entry else { return Err(StoreError::UnsupportedEntry) };
    let Some(suffix) = key.strip_prefix(prefix.bytes()) else {
        let failure = key_error(block, key, StoreError::UnexpectedKey, admit)?;
        return Err(failure);
    };
    let mut members = Vec::new();
    admit.reserve(&mut members, positions.len())?;
    let mut unknown = None;
    let decoded = shukuzo_core::storage::key_parts(
        schema.keys(),
        schema.hashers(),
        suffix,
        admit,
        |part, bytes| {
            if !positions.contains(&part) {
                return;
            }
            let (id, _) = schema.types().columns().get(part).expect("each key part has a column");
            if let Some(declaration) = domain.position(*id) {
                members.push(Member { declaration, bytes });
            } else {
                unknown = Some(*id);
            }
        },
    );
    if let Err(error) = decoded {
        let error = StoreError::from(error).reservation();
        if error.kind() == ErrorKind::Source {
            let failure = key_error(block, key, error, admit)?;
            return Err(failure);
        }
        return Err(error);
    }
    if let Some(id) = unknown {
        let failure = key_error(block, key, StoreError::UnknownType { id }, admit)?;
        return Err(failure);
    }
    Ok(members)
}

fn key_error(
    block: u32,
    key: &[u8],
    error: StoreError,
    admit: &mut Charge,
) -> Result<StoreError, StoreError> {
    admit.grow(key.len())?;
    Ok(at_input(block, IndexInput::Key(Box::from(key)), error))
}

pub(crate) fn signer<'encoded>(
    table: Option<&Table>,
    encoded: &'encoded [u8],
    block: u32,
    position: u32,
    admit: &mut Charge,
) -> Result<Option<&'encoded [u8]>, StoreError> {
    let Some(table) = table else {
        return Err(at_input(block, IndexInput::Signer(position), StoreError::UnsupportedMetadata));
    };
    table.signed_account(encoded, admit).map_err(|error| {
        at_input(block, IndexInput::Signer(position), StoreError::from(error).reservation())
    })
}

/// The complete event record and the extent of its event member, excluding phase and topics, for
/// every Events index `domains` names by its wanted file, one walk serving them all.
pub(crate) struct Events {
    program: Program,
    outer: u32,
    keyed: [bool; PALLET_COUNT],
    domains: Vec<(usize, TypeDomain)>,
}

impl Events {
    pub(crate) fn new(
        storage: &Storage,
        domains: Vec<(usize, TypeDomain)>,
        admit: &mut Charge,
    ) -> Result<Self, StoreError> {
        let registry = storage.types().registry();
        let records = storage.info().value_id;
        let Some(TypeDef::Sequence(sequence)) = registry.resolve(records).map(|ty| &ty.type_def)
        else {
            return Err(StoreError::UnsupportedMetadata);
        };
        let Some(TypeDef::Composite(record)) =
            registry.resolve(sequence.type_param.id).map(|ty| &ty.type_def)
        else {
            return Err(StoreError::UnsupportedMetadata);
        };
        let [_, event, _] = record.fields.as_slice() else {
            return Err(StoreError::UnsupportedMetadata);
        };
        let outer = event.ty.id;
        let keyed = crate::schema::events::keyed(registry, records)?;
        let mut work = admit.split(0);
        let ids = domains.iter().map(|(_, domain)| domain.len()).sum::<usize>();
        work.grow(crate::availability::tree_bytes::<u32>(ids + 1)?)?;
        let mut reported: BTreeSet<_> =
            domains.iter().flat_map(|(_, domain)| domain.ids()).collect();
        let _ = reported.insert(outer);
        let program = Program::scanner_item(storage.types(), 0, &reported, &mut work)?;
        admit.absorb(work.split(program.retained_bytes()));
        Ok(Self { program, outer, keyed, domains })
    }

    /// Walks the event records of `value` once, handing each of the wanted files `takers` its
    /// rows through `emit`, or the failure of a member only its index reads. A failure of the walk
    /// itself is returned, the same input failing for every taker.
    pub(crate) fn values(
        &self,
        entry: &Entry,
        block: u32,
        value: &[u8],
        takers: &[usize],
        admit: &mut Charge,
        mut emit: impl FnMut(usize, Result<crate::file::Row, StoreError>) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        let mut input = value;
        let count = Compact::<u32>::decode(&mut input)
            .map_err(|error| at_input(block, IndexInput::Event(None), StoreError::from(error)))?
            .0;
        let mut next = 0;
        let mut walk = admit.split(0);
        let decoded =
            self.program.scan_members(&mut input, count, &mut walk, |position, record, found| {
                next = position + 1;
                match self.record(
                    &Record { entry, block, position, bytes: record },
                    found,
                    takers,
                    admit,
                    &mut emit,
                ) {
                    Ok(true) => ControlFlow::Continue(()),
                    Ok(false) => ControlFlow::Break(Ok(())),
                    Err(error) => ControlFlow::Break(Err(error)),
                }
            });
        match decoded.map_err(|error| {
            at_input(block, IndexInput::Event(Some(next)), StoreError::from(error).reservation())
        })? {
            ControlFlow::Break(stopped) => return stopped.map(|()| false),
            ControlFlow::Continue(()) => {}
        }
        if !input.is_empty() {
            let cause = shukuzo_core::scale::ScaleError::UnexpectedBytes { count: input.len() };
            return Err(at_input(block, IndexInput::Event(None), StoreError::from(cause)));
        }
        Ok(true)
    }

    fn record(
        &self,
        source: &Record<'_>,
        found: &[ScannedMember],
        takers: &[usize],
        admit: &mut Charge,
        emit: &mut impl FnMut(usize, Result<crate::file::Row, StoreError>) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        let Record { entry, block, position, bytes: record } = *source;
        let Some((suffix, used)) = event_suffix(record, &self.keyed, position) else {
            return Err(at_input(
                block,
                IndexInput::Event(Some(position)),
                StoreError::UnsupportedEventShape,
            ));
        };
        let suffix = suffix.get(..used).expect("a compact position fits its suffix");
        let start = if record.first() == Some(&0) { 5 } else { 1 };
        let Some(event) = found.iter().find(|member| {
            member.ty() == self.outer
                && member.range().start == start
                && member.range().end >= start + 2
        }) else {
            return Err(at_input(
                block,
                IndexInput::Event(Some(position)),
                StoreError::UnsupportedEventShape,
            ));
        };
        let payload = start + 2..event.range().end;
        for (at, domain) in self.domains.iter().filter(|(at, _)| takers.contains(at)) {
            let mut scratch = admit.split(0);
            let values = match occurrences(domain, source, found, &payload, &mut scratch) {
                Ok(values) => values,
                Err(error) => {
                    if !emit(*at, Err(error))? {
                        return Ok(false);
                    }
                    continue;
                }
            };
            for value in values {
                let term = (value.as_ref(), entry, suffix);
                admit.grow(
                    term.encoded_size()
                        + crate::file::raw::PRESENCE_BYTES
                        + 3 * size_of::<crate::file::Row>(),
                )?;
                let row = super::indexed(&term, block, crate::file::raw::Presence::Present);
                if !emit(*at, Ok(row))? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// The distinct occurrences in `domain` of the members `found` within the event `payload` of the
/// record `source`, charged to `scratch`.
fn occurrences<'record>(
    domain: &TypeDomain,
    source: &Record<'record>,
    found: &[ScannedMember],
    payload: &core::ops::Range<usize>,
    scratch: &mut Charge,
) -> Result<BTreeSet<Cow<'record, [u8]>>, StoreError> {
    let Record { entry: _, block, position, bytes: record } = *source;
    let mut values = BTreeSet::<Cow<'record, [u8]>>::new();
    for member in found {
        let range = member.range();
        if range.start < payload.start
            || range.end > payload.end
            || domain.position(member.ty()).is_none()
        {
            continue;
        }
        let raw = record.get(range.clone()).expect("a scanner report is within the record");
        let mut integer = [0; size_of::<u128>()];
        let plain = member.plain(record, &mut integer).map_err(|error| {
            at_input(block, IndexInput::Event(Some(position)), StoreError::from(error))
        })?;
        let mut member_charge = scratch.split(0);
        let value = domain.occurrence(member.ty(), plain, &mut member_charge).map_err(|error| {
            at_input(block, IndexInput::Event(Some(position)), alignment_error(error))
        })?;
        if values.contains(value.as_ref()) {
            continue;
        }
        scratch.absorb(member_charge);
        scratch.grow(crate::availability::tree_bytes::<Cow<'_, [u8]>>(2)?)?;
        let value = match value {
            Cow::Borrowed(bytes) if bytes == raw => Cow::Borrowed(raw),
            Cow::Borrowed(bytes) => {
                scratch.grow(bytes.len())?;
                Cow::Owned(Vec::from(bytes))
            }
            Cow::Owned(bytes) => Cow::Owned(bytes),
        };
        let _ = values.insert(value);
    }
    Ok(values)
}

struct Record<'event> {
    entry: &'event Entry,
    block: u32,
    position: u32,
    bytes: &'event [u8],
}

pub(crate) fn at_input(block: u32, input: IndexInput, error: StoreError) -> StoreError {
    match error.kind() {
        ErrorKind::Ended
        | ErrorKind::Exhausted
        | ErrorKind::Backend
        | ErrorKind::Damaged
        | ErrorKind::Newer => error,
        ErrorKind::Source | ErrorKind::Request | ErrorKind::Unavailable => {
            StoreError::InvalidIndexInput { block, input, cause: Arc::new(error) }
        }
    }
}

pub(crate) fn alignment_error(error: AlignmentError) -> StoreError {
    match error {
        AlignmentError::Memory(error) => StoreError::from(error),
        AlignmentError::Decode(error) => StoreError::from(error).reservation(),
        AlignmentError::Schema(error) => StoreError::from(error),
        cause @ (AlignmentError::Empty
        | AlignmentError::Incompatible
        | AlignmentError::IncompatibleMember(_)
        | AlignmentError::UnknownDeclaration
        | AlignmentError::Nesting
        | AlignmentError::UnexpectedTrailingBytes
        | AlignmentError::Encode(_)
        | AlignmentError::Arrow(_)
        | AlignmentError::OutsideDomain) => StoreError::InvalidIndexDomain(Arc::new(cause)),
    }
}
