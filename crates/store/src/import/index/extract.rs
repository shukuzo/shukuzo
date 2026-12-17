use core::ops::ControlFlow;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::decode::program::declared::{Report, Selection, Site};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::extrinsic::table::{Payload, Signer};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::AlignmentError;

use crate::code::declared::{self, Resolved};
use crate::import::index::boundary::Member;
use crate::import::index::domain::TypeDomain;
use crate::import::index::identity::Occurrence;
use crate::import::index::items::{Event, Ordinals};
use crate::{ErrorKind, IndexInput, StoreError};

/// Visits the selected parts of a whole key after verifying every selected and unselected part.
pub(crate) fn storage_members<'key>(
    storage: &Resolved,
    keys: &[Program],
    positions: &[(usize, usize)],
    entry: &Entry,
    key: &'key [u8],
    block: u32,
    admit: &mut Charge,
) -> Result<Vec<Member<'key>>, StoreError> {
    let Entry::Main(prefix) = entry else { return Err(StoreError::UnsupportedEntry) };
    let Some(suffix) = key.strip_prefix(prefix.bytes()) else {
        let failure = key_error(block, key, StoreError::UnexpectedKey, admit)?;
        return Err(failure);
    };
    let mut members = Vec::new();
    admit.reserve(&mut members, positions.len())?;
    let decoded = shukuzo_core::storage::key_parts(
        keys,
        storage.storage().root.hashers(),
        suffix,
        admit,
        |part, bytes| {
            if let Some(&(_, declaration)) = positions.iter().find(|&&(index, _)| index == part) {
                members.push(Member { declaration, bytes });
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
    signer: Option<&Signer>,
    payload: &mut Payload<'encoded>,
    block: u32,
    position: u32,
    admit: &mut Charge,
) -> Result<Option<&'encoded [u8]>, StoreError> {
    let Some(signer) = signer else {
        return Err(at_input(block, IndexInput::Signer(position), StoreError::UnsupportedMetadata));
    };
    signer.account(payload, admit).map_err(|error| {
        at_input(block, IndexInput::Signer(position), StoreError::from(error).reservation())
    })
}

/// One wanted event file, its value domain, and its `(report_id, candidate_slot)` bindings.
struct Target {
    at: usize,
    domain: Arc<TypeDomain>,
    slots: Vec<(u32, usize)>,
}

const _: () = assert!(
    size_of::<Target>() == 40,
    "an event target holds its index, shared domain and slot bindings",
);

/// The complete event record and the extent of its unique direct event member, for every Events
/// index `domains` names by its wanted file, one walk serving them all.
pub(crate) struct Events {
    program: Program,
    outer: Stored,
    targets: Vec<Target>,
}

impl Events {
    pub(crate) fn try_new(
        storage: &Resolved,
        domains: &[(usize, &str, &Arc<TypeDomain>)],
        admit: &mut Charge,
    ) -> Result<Self, StoreError> {
        let declared::EventRecord { record, event, position: _ } = storage.event_record()?;
        let outer = storage.outer(OuterEnum::Event)?.clone();
        if !outer.has_pallets() {
            return Err(StoreError::UnsupportedMetadata);
        }
        let mut targets = Vec::new();
        admit.reserve(&mut targets, domains.len())?;
        for &(at, _, domain) in domains {
            targets.push(Target { at, domain: Arc::clone(domain), slots: Vec::new() });
        }
        let mut next_report: u32 = 1;
        let mut bind = admit.split(0);
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let program = Program::reporting(
            &record,
            &Selection::new(field),
            Report::Occurrences {
                event,
                select: &mut |site| {
                    bind_aliases(&site, domains, &mut targets, &mut next_report, &mut bind)
                },
            },
            admit,
        )
        .map_err(alignment_error)?;
        admit.absorb(bind);
        Ok(Self { program, outer, targets })
    }

    /// Walks the event records of `value` once, handing each of the wanted files `takers` its
    /// rows through `emit`, or the failure of a member only its index reads. A failure of the walk
    /// itself is returned, the same input failing for every taker.
    pub(crate) fn values<
        'value,
        F: FnMut(usize, Result<Event<'value>, StoreError>) -> Result<bool, StoreError>,
    >(
        &self,
        block: u32,
        value: &'value [u8],
        takers: &[usize],
        names: &mut Ordinals<[u8; 2]>,
        admit: &mut Charge,
        mut emit: F,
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
                    &Record { block, position, bytes: record },
                    found,
                    names,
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

    fn record<
        'value,
        F: FnMut(usize, Result<Event<'value>, StoreError>) -> Result<bool, StoreError>,
    >(
        &self,
        source: &Record<'value>,
        found: &[ScannedMember],
        names: &mut Ordinals<[u8; 2]>,
        takers: &[usize],
        admit: &mut Charge,
        emit: &mut F,
    ) -> Result<bool, StoreError> {
        let Record { block, position, bytes: record } = *source;
        let mut reports = found.iter();
        let event = reports.find(|member| member.ty() == 0);
        let Some(event) = event else { return Err(unsupported_event(block, position)) };
        let members = reports.as_slice().get(..event.descendants());
        let Some(members) = members else { return Err(unsupported_event(block, position)) };
        let encoded = record.get(event.range().clone());
        let Some(encoded) = encoded else { return Err(unsupported_event(block, position)) };
        let Some(&tags) = encoded.first_chunk::<2>() else {
            return Err(unsupported_event(block, position));
        };
        if !self.outer.is_keyed(tags[0]) {
            return Err(unsupported_event(block, position));
        }
        names.push(Occurrence::EventNames, tags, block, position, &[]);
        let payload = event.range().start + 2;
        for Target { at, domain, slots } in &self.targets {
            if !takers.contains(at) {
                continue;
            }
            let mut scratch = admit.split(0);
            let values = match occurrences(domain, slots, source, members, payload, &mut scratch) {
                Ok(values) => values,
                Err(error @ StoreError::InvalidIndexInput { block: _, input: _, cause: _ }) => {
                    if !emit(*at, Err(error))? {
                        return Ok(false);
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            for member in values {
                admit.grow(member.len() + size_of::<Event<'_>>())?;
                if !emit(*at, Ok(Event { member, tags, position }))? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// The distinct occurrences in `domain` of the members `found` within the event payload of the
/// record `source`, charged to `scratch`.
fn occurrences<'record>(
    domain: &TypeDomain,
    slots: &[(u32, usize)],
    source: &Record<'record>,
    found: &[ScannedMember],
    payload: usize,
    scratch: &mut Charge,
) -> Result<BTreeSet<Cow<'record, [u8]>>, StoreError> {
    let Record { block, position, bytes: record } = *source;
    let mut values = BTreeSet::<Cow<'record, [u8]>>::new();
    for member in found {
        let range = member.range();
        let Some(&(_, declaration)) = slots.iter().find(|&&(ty, _)| ty == member.ty()) else {
            continue;
        };
        if range.start < payload {
            continue;
        }
        let raw = record.get(range.clone());
        let Some(raw) = raw else { return Err(unsupported_event(block, position)) };
        let mut integer = [0; size_of::<u128>()];
        let plain = member.plain(record, &mut integer).map_err(|error| {
            at_input(block, IndexInput::Event(Some(position)), StoreError::from(error))
        })?;
        let mut member_charge = scratch.split(0);
        let value = domain.encoded(declaration, plain, &mut member_charge).map_err(|error| {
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
    block: u32,
    position: u32,
    bytes: &'event [u8],
}

fn unsupported_event(block: u32, position: u32) -> StoreError {
    at_input(block, IndexInput::Event(Some(position)), StoreError::UnsupportedEventShape)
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
        | AlignmentError::InvalidAccount { text: _, error: _, format: _ }
        | AlignmentError::MissingSs58Format
        | AlignmentError::UnknownDeclaration
        | AlignmentError::Nesting
        | AlignmentError::UnexpectedTrailingBytes
        | AlignmentError::Arrow(_)
        | AlignmentError::OutsideDomain) => StoreError::InvalidIndexDomain(Arc::new(cause)),
    }
}

fn bind_aliases(
    site: &Site<'_>,
    domains: &[(usize, &str, &Arc<TypeDomain>)],
    targets: &mut [Target],
    next_report: &mut u32,
    bind: &mut Charge,
) -> Result<Option<u32>, AlignmentError> {
    let Site::Stored(aliases) = *site else { return Ok(None) };
    let mut matched = false;
    // reason: `targets` was built with one entry per domain.
    for ((_, path, _), target) in domains.iter().zip(targets) {
        let Some(&(_, slot)) = aliases.iter().find(|(alias, _)| alias.as_str() == *path) else {
            continue;
        };
        let slot = usize::try_from(slot)
            .map_err(|_overflow| AlignmentError::Memory(MemoryError::Overflow))?;
        bind.reserve(&mut target.slots, 1)?;
        target.slots.push((*next_report, slot));
        matched = true;
    }
    if !matched {
        return Ok(None);
    }
    let id = *next_report;
    *next_report =
        next_report.checked_add(1).ok_or(AlignmentError::Memory(MemoryError::Overflow))?;
    Ok(Some(id))
}

#[cfg(test)]
mod tests;
