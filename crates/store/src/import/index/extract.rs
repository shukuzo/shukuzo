use core::ops::ControlFlow;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::decode::program::{Binding, Program, ScannedMember, Selection};
use shukuzo_core::extrinsic::table::Signer;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::AlignmentError;
use shukuzo_core::schema::declaration::{Tree, Wire};

use crate::code::declared::{Domain as DeclaredDomain, Resolved};
use crate::{ErrorKind, IndexInput, StoreError};

use crate::import::index::boundary::Member;
use crate::import::index::domain::{self, TypeDomain};
use crate::import::index::{PALLET_COUNT, event_suffix};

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
    encoded: &'encoded [u8],
    block: u32,
    position: u32,
    admit: &mut Charge,
) -> Result<Option<&'encoded [u8]>, StoreError> {
    let Some(signer) = signer else {
        return Err(at_input(block, IndexInput::Signer(position), StoreError::UnsupportedMetadata));
    };
    signer.signed_account(encoded, admit).map_err(|error| {
        at_input(block, IndexInput::Signer(position), StoreError::from(error).reservation())
    })
}

/// One wanted event file, its value domain, and its `(report_id, candidate_slot)` bindings.
struct Target {
    at: usize,
    domain: Arc<TypeDomain>,
    slots: Vec<(u32, usize)>,
}

/// The complete event record and the extent of its unique direct event member, for every Events
/// index `domains` names by its wanted file, one walk serving them all.
pub(crate) struct Events {
    program: Program,
    keyed: [bool; PALLET_COUNT],
    targets: Vec<Target>,
}

impl Events {
    pub(crate) fn new(
        storage: &Resolved,
        domains: &[(usize, &DeclaredDomain, &Arc<TypeDomain>)],
        admit: &mut Charge,
    ) -> Result<Self, StoreError> {
        let (record, direct, _) = storage.event_record()?;
        let keyed = crate::schema::events::keyed(storage.outer(OuterEnum::Event)?)?;
        let mut scratch = admit.split(0);
        let mut candidates: Vec<&Wire<Tree>> = Vec::new();
        let mut targets = Vec::new();
        admit.reserve(&mut targets, domains.len())?;
        for &(at, declared, domain) in domains {
            let mut slots = Vec::new();
            admit.reserve(&mut slots, declared.candidates.len())?;
            for (slot, candidate) in declared.candidates.iter().enumerate() {
                let mut found = None;
                for (position, seen) in candidates.iter().enumerate() {
                    if domain::same_wire(seen, Binding::from(candidate), &mut scratch)
                        .map_err(alignment_error)?
                    {
                        found = Some(position);
                        break;
                    }
                }
                let id = match found {
                    Some(position) => position,
                    None => {
                        scratch.reserve(&mut candidates, 1)?;
                        candidates.push(candidate);
                        candidates.len() - 1
                    }
                };
                let report = u32::try_from(id + 1).map_err(|_| StoreError::SizeOverflow)?;
                slots.push((report, slot));
            }
            targets.push(Target { at, domain: Arc::clone(domain), slots });
        }
        let field = Arc::new(Field::new("record", DataType::Null, true));
        let program = Program::reporting(
            record,
            &Selection::new(field),
            |site| {
                if core::ptr::eq(site.tree, direct) {
                    return Ok(Some(0));
                }
                for (id, candidate) in candidates.iter().enumerate() {
                    if domain::same_wire(candidate, site, &mut scratch)? {
                        let report = u32::try_from(id + 1)
                            .map_err(|_| shukuzo_core::memory::MemoryError::Overflow)?;
                        return Ok(Some(report));
                    }
                }
                Ok(None)
            },
            admit,
        )
        .map_err(alignment_error)?;
        Ok(Self { program, keyed, targets })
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
        let invalid = || {
            at_input(block, IndexInput::Event(Some(position)), StoreError::UnsupportedEventShape)
        };
        let mut reports = found.iter();
        let event = reports.find(|member| member.ty() == 0).ok_or_else(invalid)?;
        let members = reports.as_slice().get(..event.descendants()).ok_or_else(invalid)?;
        let encoded = record.get(event.range().clone()).ok_or_else(invalid)?;
        let (suffix, used) = event_suffix(encoded, &self.keyed, position).ok_or_else(invalid)?;
        let suffix = suffix.get(..used).expect("a compact position fits its suffix");
        let payload = event.range().start + 2;
        for Target { at, domain, slots } in &self.targets {
            if !takers.contains(at) {
                continue;
            }
            let mut scratch = admit.split(0);
            let values = match occurrences(domain, slots, source, members, payload, &mut scratch) {
                Ok(values) => values,
                Err(error @ StoreError::InvalidIndexInput { .. }) => {
                    if !emit(*at, Err(error))? {
                        return Ok(false);
                    }
                    continue;
                }
                Err(error) => return Err(error),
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
    let Record { entry: _, block, position, bytes: record } = *source;
    let mut values = BTreeSet::<Cow<'record, [u8]>>::new();
    for member in found {
        let range = member.range();
        let Some(&(_, declaration)) = slots.iter().find(|&&(ty, _)| ty == member.ty()) else {
            continue;
        };
        if range.start < payload {
            continue;
        }
        let raw = record.get(range.clone()).ok_or_else(|| {
            at_input(block, IndexInput::Event(Some(position)), StoreError::UnsupportedEventShape)
        })?;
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
