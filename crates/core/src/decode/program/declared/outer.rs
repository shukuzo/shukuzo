//! Selected opaque values and their origin-relative call positions.

use arrow::datatypes::DataType;

use crate::decode::program::declared::Target;
use crate::decode::program::walk::Stored;
use crate::decode::program::{At, Compiler, Run, Skip, Values};
use crate::decode::{DecodeError, admission};
use crate::schema::alignment::AlignmentError;

pub(crate) struct Encoded {
    node: u32,
    pass: Skip,
    columns: Option<Box<Columns>>,
}

struct Columns {
    outer: Stored,
    pallet: Option<u32>,
    name: Option<u32>,
    encoded: Option<u32>,
    call: Option<u32>,
}

impl Encoded {
    pub(crate) const fn recursive(node: u32, pass: Skip) -> Self {
        Self { node, pass, columns: None }
    }

    pub(crate) fn outer(
        compiler: &mut Compiler<Target<'_, '_>>,
        node: u32,
        pass: Skip,
        outer: Stored,
    ) -> Result<Self, AlignmentError> {
        let DataType::Struct(fields) = compiler.data(node) else {
            return Err(AlignmentError::Incompatible);
        };
        for field in fields.iter() {
            match (field.name().as_str(), field.data_type()) {
                ("pallet" | "name", DataType::Utf8)
                | ("encoded", DataType::Binary)
                | ("call", DataType::UInt32) => {}
                _ => return Err(AlignmentError::IncompatibleMember(field.name().clone())),
            }
        }
        let pallet = compiler.child(node, "pallet");
        let name = compiler.child(node, "name");
        let encoded = compiler.child(node, "encoded");
        let call = compiler.child(node, "call");
        admission::reserve(&mut compiler.schema.allocation, size_of::<Columns>())?;
        let columns = Some(Box::new(Columns { outer, pallet, name, encoded, call }));
        Ok(Self { node, pass, columns })
    }

    pub(crate) const fn node(&self) -> u32 {
        self.node
    }

    pub(crate) fn owned_bytes(&self) -> usize {
        self.columns.as_deref().map(size_of_val).unwrap_or(0)
    }

    pub(crate) fn delimited(
        &self,
        run: &mut Run<'_, '_, '_>,
        bytes: &[u8],
        row: usize,
    ) -> Result<(), DecodeError> {
        let columns = self.columns.as_ref().expect("a delimited call has an outer declaration");
        let selected = columns.outer.header(bytes)?;
        self.write(run, bytes, row, selected)
    }

    pub(crate) fn read(
        &self,
        run: &mut Run<'_, '_, '_>,
        input: &mut &[u8],
        row: usize,
    ) -> Result<(), DecodeError> {
        let start = *input;
        if let Some(target) = self.columns.as_ref().and_then(|columns| columns.call) {
            let (origin, reports) = run.calls;
            let offset = start.as_ptr().addr() - origin.as_ptr().addr();
            let position = reports
                .binary_search_by_key(&offset, |member| member.range().start)
                .expect("each nested call has a report");
            let report = reports.get(position).expect("the search found this report");
            let (bytes, rest) = start
                .split_at_checked(report.range().len())
                .expect("the reported call belongs to this row");
            *input = rest;
            let Values::UInt32(values) = run.column(target, row)? else {
                unreachable!("call positions are unsigned integers")
            };
            values.append_value(u32::try_from(position).expect("a call has at least two bytes"));
            return self.delimited(run, bytes, row);
        }
        run.skip(self.pass, input, crate::decode::NESTED_TYPES)?;
        let bytes = start.get(..start.len() - input.len()).expect("the walk consumed a prefix");
        let selected = match &self.columns {
            Some(columns) if columns.pallet.is_some() || columns.name.is_some() => {
                columns.outer.header(bytes)?
            }
            Some(_) | None => [None; 2],
        };
        self.write(run, bytes, row, selected)
    }

    fn write(
        &self,
        run: &mut Run<'_, '_, '_>,
        bytes: &[u8],
        row: usize,
        selected: [Option<u32>; 2],
    ) -> Result<(), DecodeError> {
        let target = if let Some(columns) = &self.columns {
            run.valid(self.node, At::From(row), 1)?;
            for (target, id) in [(columns.pallet, selected[0]), (columns.name, selected[1])] {
                if let (Some(node), Some(id)) = (target, id) {
                    run.write_text(node, row, columns.outer.label(id))?;
                }
            }
            let Some(target) = columns.encoded else { return Ok(()) };
            target
        } else {
            self.node
        };
        let (column, charge) = run.charged_column(target, row)?;
        let Values::Binary(values) = column else { unreachable!("encoded calls are binary") };
        crate::decode::program::bytes::append(values, bytes, charge)
    }
}
