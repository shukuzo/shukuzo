//! Finney event records split and their accounts found in one pass, beside a scale-decode
//! visitor reporting the same byte ranges.

use core::ops::{ControlFlow, Range};

use scale_decode::visitor::types::{Array, Composite, Sequence, Tuple, Variant};
use scale_decode::visitor::{
    DecodeAsTypeResult, DecodeError, DecodeItemIterator, Unexpected, Visitor,
};
use scale_info::PortableRegistry;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;

use crate::support::schema::Declared;
use crate::{columns, finney, payload_cases};

/// One record: its position, its length and the accounts in it.
type Record = (u32, usize, Vec<Range<usize>>);

pub(crate) fn run() {
    let metadata = finney::metadata();
    let native = finney::v16(&metadata);
    let [_, record] = finney::events(native);
    let account = native
        .types
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "AccountId32"))
        .unwrap()
        .id;
    let blocks = finney::blocks(native);
    let declared = Declared::try_new(metadata.clone(), record).unwrap();
    let binding = declared.binding();
    let split = Program::skip_declared(&binding, &mut Charge::default()).unwrap();
    let accounts = Program::address(&binding, &mut Charge::default()).unwrap();
    for (number, records) in blocks {
        for count in payload_cases::BATCHES {
            let input: Vec<_> = records.iter().cycle().take(count).flatten().copied().collect();
            let name = format!("{count} System.Events records of block {number}");
            measure(&format!("split {name}"), &split, count, &input, |input, _| {
                columns::skip(input, record, &native.types);
            });
            measure(
                &format!("find the accounts of {name}"),
                &accounts,
                count,
                &input,
                |input, found| {
                    let visitor = Accounts { account, length: input.len(), found };
                    scale_decode::visitor::decode_with_visitor(
                        input,
                        record,
                        &native.types,
                        visitor,
                    )
                    .unwrap();
                },
            );
        }
    }
}

fn measure(
    name: &str,
    program: &Program,
    count: usize,
    input: &[u8],
    scan: impl Fn(&mut &[u8], &mut Vec<Range<usize>>),
) {
    let ours = || {
        let mut records: Vec<Record> = Vec::with_capacity(count);
        let _ = program
            .scan_members::<(), _>(
                &mut &input[..],
                count as u32,
                &mut Charge::default(),
                |position, record, found| {
                    let found = found.iter().map(|member| member.range().clone()).collect();
                    records.push((position, record.len(), found));
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
        records
    };
    let library = || {
        let mut rest = input;
        (0..count as u32)
            .map(|position| {
                let length = rest.len();
                let mut found = Vec::new();
                scan(&mut rest, &mut found);
                (position, length - rest.len(), found)
            })
            .collect::<Vec<Record>>()
    };
    assert_eq!(ours(), library(), "{name}");
    let iterations = columns::iterations(count);
    shukuzo_test_utils::bench::bench(name, iterations, ours);
    shukuzo_test_utils::bench::bench(&format!("{name} with scale-decode"), iterations, library);
}

/// Records where in a value of `length` bytes and what follows it each account lies.
struct Accounts<'a> {
    account: u32,
    length: usize,
    found: &'a mut Vec<Range<usize>>,
}

impl Accounts<'_> {
    fn items<'scale, 'resolver>(
        self,
        value: &mut impl DecodeItemIterator<'scale, 'resolver, PortableRegistry>,
    ) -> Result<(), DecodeError> {
        let Self { account, length, found } = self;
        while let Some(item) = value.decode_item(Accounts { account, length, found }) {
            item?;
        }
        Ok(())
    }
}

macro_rules! container {
    ($method:ident, $ty:ident) => {
        fn $method<'scale, 'resolver>(
            self,
            value: &mut $ty<'scale, 'resolver, PortableRegistry>,
            _: u32,
        ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
            self.items(value)
        }
    };
}

impl Visitor for Accounts<'_> {
    type Value<'scale, 'resolver> = ();
    type Error = DecodeError;
    type TypeResolver = PortableRegistry;

    fn unchecked_decode_as_type(
        self,
        input: &mut &[u8],
        id: u32,
        _: &PortableRegistry,
    ) -> DecodeAsTypeResult<Self, Result<(), DecodeError>> {
        if id != self.account {
            return DecodeAsTypeResult::Skipped(self);
        }
        let start = self.length - input.len();
        self.found.push(start..start + 32);
        *input = &input[32..];
        DecodeAsTypeResult::Decoded(Ok(()))
    }

    fn visit_unexpected<'scale, 'resolver>(
        self,
        _: Unexpected,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        Ok(())
    }

    container!(visit_array, Array);
    container!(visit_sequence, Sequence);
    container!(visit_composite, Composite);
    container!(visit_tuple, Tuple);

    fn visit_variant<'scale, 'resolver>(
        self,
        value: &mut Variant<'scale, 'resolver, PortableRegistry>,
        _: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, DecodeError> {
        self.items(value.fields())
    }
}
