//! Finney event-record scans beside a scale-decode visitor with the same ordered byte ranges.

use core::ops::{ControlFlow, Range};
use std::collections::BTreeSet;
use std::sync::Arc;

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use scale_decode::visitor::types::{Array, BitSequence, Composite, Sequence, Str, Tuple, Variant};
use scale_decode::visitor::{DecodeAsTypeResult, DecodeError, DecodeItemIterator, Visitor};
use scale_info::{PortableRegistry, TypeDef};
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Tree;

use crate::columns::Declared;

const WORK: usize = 1024;

#[derive(Debug, PartialEq, Eq)]
struct Record {
    position: u32,
    bytes: usize,
    values: Vec<(u32, Range<usize>)>,
}

pub(crate) fn run() {
    let encoded = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut encoded.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16 metadata") };
    let id = native.storage_info("System", "Events").unwrap().value_id;
    let TypeDef::Sequence(sequence) = &native.types.resolve(id).unwrap().type_def else {
        panic!("events are a sequence")
    };
    let id = sequence.type_param.id;
    let declared = Declared::from_metadata(Arc::clone(&metadata), id);
    let account_id = declared
        .registry()
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "AccountId32"))
        .unwrap()
        .id;
    let accounts = BTreeSet::from([account_id]);
    for (number, expected_records, account_count, account_digest) in [
        (8_870_129, 186, 148, "ee2cef8b6b509b683702932f80ad124437c023bc24f5b20adefcf89648ee6de2"),
        (8_870_204, 174, 164, "70917506882ede1ec90c4bd4cb24833b42eeb860f88d600d80b34afad66aba86"),
        (8_874_603, 128, 124, "ad1db88cc943688f472a0a47f96b32a82d78804ef0ee42f72fbe6020a81c6abd"),
    ] {
        let block: serde_json::Value = serde_json::from_slice(
            &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
        )
        .unwrap();
        let encoded = hex::decode(block["events"].as_str().unwrap()).unwrap();
        let mut input = encoded.as_slice();
        let count = Compact::<u32>::decode(&mut input).unwrap().0;
        assert_eq!(count, expected_records);
        let none = BTreeSet::new();
        let records = library(input, count, id, declared.registry(), &none);
        let mut cursor = input;
        let chunks: Vec<_> = records
            .iter()
            .map(|record| {
                let (record, rest) = cursor.split_at(record.bytes);
                cursor = rest;
                record
            })
            .collect();
        assert_eq!(cursor, [0_u8; 0]);
        for (selection, reported, expected_reports, expected_digest) in [
            ("none", &none, 0, None),
            ("account ids", &accounts, account_count, Some(account_digest)),
        ] {
            let expected = library(input, count, id, declared.registry(), reported);
            assert_eq!(
                expected.iter().map(|record| record.values.len()).sum::<usize>(),
                expected_reports
            );
            if let Some(expected_digest) = expected_digest {
                let mut bytes = Compact(count).encode();
                for record in &expected {
                    let values: Vec<_> = record
                        .values
                        .iter()
                        .map(|(id, range)| (*id, range.start as u32, range.end as u32))
                        .collect();
                    (record.position, values).encode_to(&mut bytes);
                }
                assert_eq!(hex::encode(sp_crypto_hashing::blake2_256(&bytes)), expected_digest);
            }
            let report_accounts = !reported.is_empty();
            let program = Program::reporting(
                &declared.binding(),
                &crate::columns::scan_selection(),
                shukuzo_core::decode::program::declared::Report::Members(&mut |site| {
                    if !report_accounts {
                        return Ok(None);
                    }
                    match site {
                        shukuzo_core::decode::program::declared::Site::Local(site) => {
                            Ok(matches!(site.tree, Tree::Account).then_some(account_id))
                        }
                        shukuzo_core::decode::program::declared::Site::Stored(aliases) => {
                            Ok(aliases
                                .iter()
                                .any(|(path, _)| path == "account")
                                .then_some(account_id))
                        }
                    }
                }),
                &mut Charge::default(),
            )
            .unwrap();
            for count in [1, 16, 256] {
                let input = chunks.iter().cycle().take(count).copied().collect::<Vec<_>>().concat();
                let ours = || {
                    let mut cursor = input.as_slice();
                    let mut records = Vec::with_capacity(count);
                    let _ = program
                        .scan::<(), _>(
                            &mut cursor,
                            count as u32,
                            &mut Charge::default(),
                            |position, record, values| {
                                records.push(Record {
                                    position,
                                    bytes: record.len(),
                                    values: values.to_vec(),
                                });
                                ControlFlow::Continue(())
                            },
                        )
                        .unwrap();
                    assert_eq!(cursor, [0_u8; 0]);
                    records
                };
                let direct = || library(&input, count as u32, id, declared.registry(), reported);
                let expected = direct();
                assert_eq!(expected.len(), count);
                assert!(
                    expected
                        .iter()
                        .enumerate()
                        .all(|(position, record)| record.position as usize == position)
                );
                assert_eq!(ours(), expected);
                let name =
                    format!("{count} System.Events records from block {number} for {selection}");
                let iterations = (WORK / count) as u32;
                shukuzo_test_utils::bench::bench(&format!("scan {name}"), iterations, ours);
                shukuzo_test_utils::bench::bench(
                    &format!("scan {name} with scale-decode"),
                    iterations,
                    direct,
                );
            }
        }
    }
}

fn library(
    mut input: &[u8],
    count: u32,
    id: u32,
    registry: &PortableRegistry,
    reported: &BTreeSet<u32>,
) -> Vec<Record> {
    let mut records = Vec::with_capacity(count as usize);
    let mut values = Vec::new();
    for position in 0..count {
        values.clear();
        let base = input.len();
        scale_decode::visitor::decode_with_visitor(
            &mut input,
            id,
            registry,
            Reporting {
                base,
                start: 0,
                compact: false,
                pending: 0..0,
                reported,
                values: &mut values,
            },
        )
        .unwrap();
        records.push(Record { position, bytes: base - input.len(), values: values.clone() });
    }
    assert_eq!(input, [0_u8; 0]);
    records
}

struct Reporting<'a> {
    base: usize,
    start: usize,
    compact: bool,
    pending: Range<usize>,
    reported: &'a BTreeSet<u32>,
    values: &'a mut Vec<(u32, Range<usize>)>,
}

impl Reporting<'_> {
    fn finish(self, end: usize) {
        for index in self.pending {
            self.values[index].1.end = end;
        }
    }

    fn items<'scale, 'resolver>(
        &mut self,
        value: &mut impl DecodeItemIterator<'scale, 'resolver, PortableRegistry>,
    ) -> Result<(), DecodeError> {
        while let Some(result) = value.decode_item(Reporting {
            base: self.base,
            start: 0,
            compact: self.compact,
            pending: 0..0,
            reported: self.reported,
            values: &mut *self.values,
        }) {
            result?;
        }
        Ok(())
    }
}

macro_rules! fixed {
    ($method:ident, $ty:ty, $bytes:expr) => {
        fn $method<'scale, 'resolver>(
            self,
            _: $ty,
            _: u32,
        ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
            let end = self.start + $bytes;
            self.finish(end);
            Ok(())
        }
    };
}

macro_rules! unsigned {
    ($method:ident, $ty:ty) => {
        fn $method<'scale, 'resolver>(
            self,
            value: $ty,
            _: u32,
        ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
            let bytes = if self.compact { Compact(value).encoded_size() } else { size_of::<$ty>() };
            let end = self.start + bytes;
            self.finish(end);
            Ok(())
        }
    };
}

macro_rules! container {
    ($method:ident, $ty:ident) => {
        fn $method<'scale, 'resolver>(
            mut self,
            value: &mut $ty<'scale, 'resolver, PortableRegistry>,
            _: u32,
        ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
            self.items(value)?;
            let end = self.base - value.bytes_from_undecoded().len();
            self.finish(end);
            Ok(())
        }
    };
}

impl Visitor for Reporting<'_> {
    type Value<'scale, 'resolver> = ();
    type Error = DecodeError;
    type TypeResolver = PortableRegistry;

    fn unchecked_decode_as_type(
        mut self,
        input: &mut &[u8],
        id: u32,
        types: &PortableRegistry,
    ) -> DecodeAsTypeResult<Self, Result<(), DecodeError>> {
        self.start = self.base - input.len();
        if self.reported.contains(&id) {
            if self.pending.is_empty() {
                self.pending.start = self.values.len();
            }
            self.values.push((id, self.start..self.start));
            self.pending.end = self.values.len();
        }
        if matches!(types.resolve(id).unwrap().type_def, TypeDef::Compact(_)) {
            self.compact = true;
        }
        DecodeAsTypeResult::Skipped(self)
    }

    fixed!(visit_bool, bool, 1);
    fixed!(visit_char, char, 4);
    fixed!(visit_i8, i8, 1);
    fixed!(visit_i16, i16, 2);
    fixed!(visit_i32, i32, 4);
    fixed!(visit_i64, i64, 8);
    fixed!(visit_i128, i128, 16);
    unsigned!(visit_u8, u8);
    unsigned!(visit_u16, u16);
    unsigned!(visit_u32, u32);
    unsigned!(visit_u64, u64);
    unsigned!(visit_u128, u128);
    container!(visit_array, Array);
    container!(visit_sequence, Sequence);
    container!(visit_composite, Composite);
    container!(visit_tuple, Tuple);

    fn visit_u256<'resolver>(
        self,
        _: &[u8; 32],
        _: u32,
    ) -> Result<Self::Value<'_, 'resolver>, DecodeError> {
        let end = self.start + 32;
        self.finish(end);
        Ok(())
    }

    fn visit_i256<'resolver>(
        self,
        _: &[u8; 32],
        _: u32,
    ) -> Result<Self::Value<'_, 'resolver>, DecodeError> {
        let end = self.start + 32;
        self.finish(end);
        Ok(())
    }

    fn visit_variant<'scale, 'resolver>(
        mut self,
        value: &mut Variant<'scale, 'resolver, PortableRegistry>,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        self.items(value.fields())?;
        let end = self.base - value.bytes_from_undecoded().len();
        self.finish(end);
        Ok(())
    }

    fn visit_str<'scale, 'resolver>(
        self,
        value: &mut Str<'scale>,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        let _ = value.as_str()?;
        let end = self.base - value.bytes_after()?.len();
        self.finish(end);
        Ok(())
    }

    fn visit_bitsequence<'scale, 'resolver>(
        self,
        value: &mut BitSequence<'scale>,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        let _decoded = value.decode()?;
        let end = self.base - value.bytes_after()?.len();
        self.finish(end);
        Ok(())
    }
}
