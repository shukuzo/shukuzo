use core::ops::ControlFlow;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::{Compact, Decode as _, Encode as _};
use scale_info::TypeDef;
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::import::Row;
use crate::schema::Storage;
use crate::{ErrorKind, IndexInput, StoreError};

use crate::import::index::{COMPACT_LEN, Members, PALLET_COUNT, event_suffix};

pub(crate) fn storage_members<'key>(
    schema: &Storage,
    positions: &[usize],
    entry: &Entry,
    key: &'key [u8],
    block: u32,
    admit: &mut Charge,
) -> Result<Members<'key>, StoreError> {
    let Entry::Main(prefix) = entry else { return Err(StoreError::UnsupportedEntry) };
    let Some(suffix) = key.strip_prefix(prefix.bytes()) else {
        return Err(StoreError::UnexpectedKey);
    };
    let mut members = BTreeSet::new();
    admit.grow(crate::availability::tree_bytes::<([u8; COMPACT_LEN], &[u8])>(
        positions.len().checked_mul(2).ok_or(StoreError::SizeOverflow)?,
    )?)?;
    let mut too_long = false;
    let decoded = shukuzo_core::storage::key_parts(
        schema.keys(),
        schema.hashers(),
        suffix,
        admit,
        |part, member| {
            if positions.contains(&part) {
                if let Ok(length) = u32::try_from(member.len()) {
                    let mut length_prefix = [0; COMPACT_LEN];
                    Compact(length).encode_to(&mut &mut length_prefix[..]);
                    let _ = members.insert((length_prefix, member));
                } else {
                    too_long = true;
                }
            }
        },
    );
    if let Err(error) = decoded {
        let error = StoreError::from(error).reservation();
        if error.kind() == ErrorKind::Source {
            admit.grow(key.len())?;
            return Err(at_input(block, IndexInput::Key(key.into()), error));
        }
        return Err(error);
    }
    if too_long {
        return Err(StoreError::KeyTooLong);
    }
    Ok(members)
}

pub(crate) fn signer<'encoded>(
    table: Option<&Table>,
    encoded: &'encoded [u8],
    block: u32,
    position: u32,
    admit: &mut Charge,
) -> Result<Option<&'encoded [u8]>, StoreError> {
    let input = || IndexInput::Signer(position);
    let table = table.ok_or_else(|| at_input(block, input(), StoreError::UnsupportedMetadata))?;
    table
        .strict_signed_account(encoded, admit)
        .map_err(|error| at_input(block, input(), StoreError::from(error).reservation()))
}

/// An event record the scanner reported, at its place in the block.
struct Scanned<'record> {
    block: u32,
    position: u32,
    record: &'record [u8],
    found: &'record [ScannedMember],
}

/// The complete event record and the extent of its event member, excluding phase and topics.
pub(crate) struct Events {
    program: Program,
    outer: u32,
    keyed: [bool; PALLET_COUNT],
}

impl Events {
    pub(crate) fn new(
        storage: &Storage,
        types: &BTreeSet<u32>,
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
        work.grow(crate::availability::tree_bytes::<u32>(types.len() + 1)?)?;
        let mut reported = types.clone();
        let _ = reported.insert(outer);
        let program = Program::scanner_item(storage.types(), 0, &reported, &mut work)?;
        admit.absorb(work.split(program.size()));
        Ok(Self { program, outer, keyed })
    }

    pub(crate) fn values(
        &self,
        types: &BTreeSet<u32>,
        entry: &Entry,
        block: u32,
        value: &[u8],
        admit: &mut Charge,
        mut emit: impl FnMut(Row) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        let mut input = value;
        let count = Compact::<u32>::decode(&mut input)
            .map_err(|error| at_input(block, IndexInput::Event(None), error.into()))?
            .0;
        let mut next = 0;
        let mut walk = admit.split(0);
        let decoded =
            self.program.scan_members(&mut input, count, &mut walk, |position, record, found| {
                next = position + 1;
                let scanned = Scanned { block, position, record, found };
                match self.record(types, entry, &scanned, admit, &mut emit) {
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
            return Err(at_input(block, IndexInput::Event(None), cause.into()));
        }
        Ok(true)
    }

    fn record(
        &self,
        types: &BTreeSet<u32>,
        entry: &Entry,
        scanned: &Scanned<'_>,
        admit: &mut Charge,
        emit: &mut impl FnMut(Row) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        let &Scanned { block, position, record, found } = scanned;
        let Some((suffix, used)) = event_suffix(record, &self.keyed, position) else {
            return Err(at_input(
                block,
                IndexInput::Event(Some(position)),
                StoreError::UnsupportedEventShape,
            ));
        };
        let suffix = suffix.get(..used).expect("a compact position fits its suffix");
        let start = if record.first() == Some(&0) { 5 } else { 1 };
        let event = found
            .iter()
            .find(|member| member.ty() == self.outer && member.range().start == start)
            .expect("the scanner reports the event member");
        let payload = start + 2..event.range().end;
        let mut scratch = admit.split(0);
        let mut values = BTreeSet::<Cow<'_, [u8]>>::new();
        for member in found {
            let range = member.range();
            if range.start < payload.start
                || range.end > payload.end
                || !types.contains(&member.ty())
            {
                continue;
            }
            let raw = record.get(range.clone()).expect("a scanner report is within the record");
            let mut integer = [0; 16];
            let plain = member.plain(record, &mut integer)?;
            if values.contains(plain) {
                continue;
            }
            scratch.grow(crate::availability::tree_bytes::<Cow<'_, [u8]>>(2)?)?;
            let value = if raw == plain {
                Cow::Borrowed(raw)
            } else {
                scratch.grow(plain.len())?;
                Cow::Owned(plain.to_vec())
            };
            let _ = values.insert(value);
        }
        for value in values {
            let term = (value.as_ref(), entry, suffix);
            admit.grow(term.encoded_size() + 3 * size_of::<Row>())?;
            let row =
                Row { key: term.encode(), block, value: Some(StorageBytes::inline(Vec::new())) };
            if !emit(row)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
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
