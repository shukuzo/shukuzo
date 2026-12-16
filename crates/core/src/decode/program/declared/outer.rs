//! The selected runtime's opaque values and the payload of a named outer arm.

use std::sync::Arc;

use arrow::datatypes::DataType;

use crate::decode::program::declared::{Binding, Place, Selection, Target};
use crate::decode::program::{self, At, Compiler, Program, Run, Skip, Tags, Values};
use crate::decode::{DecodeError, admission};
use crate::memory::Charge;
use crate::schema::alignment::AlignmentError;
use crate::schema::declaration::{Tree, Variants, Wire};

/// A payload program bound to the named arm of one actual outer declaration.
#[derive(Debug)]
pub struct SelectedArm {
    outer: Arc<Wire<Tree>>,
    positions: (usize, usize),
    payload: Program,
}

impl SelectedArm {
    /// Selects one literal pair, resolving nested references from the same runtime.
    pub fn try_new(
        outer: &[Option<Arc<Wire<Tree>>>; 2],
        which: crate::schema::OuterEnum,
        pallet: &str,
        name: &str,
        selection: &Selection,
        charge: &mut Charge,
    ) -> Result<Self, AlignmentError> {
        let selected = match which {
            crate::schema::OuterEnum::Call => &outer[0],
            crate::schema::OuterEnum::Event => &outer[1],
        }
        .as_ref()
        .ok_or(AlignmentError::UnknownDeclaration)?;
        let (first, pallet) = selected
            .pallets()
            .and_then(|arms| arms.choices().enumerate().find(|(_, arm)| arm.name() == pallet))
            .ok_or(AlignmentError::UnknownDeclaration)?;
        let (second, arm) = selected
            .wrapped(&pallet)
            .and_then(|arms| arms.choices().enumerate().find(|(_, arm)| arm.name() == name))
            .ok_or(AlignmentError::UnknownDeclaration)?;
        let source = Binding {
            tree: &selected.root,
            definitions: &selected.definitions,
            outer: outer.each_ref().map(Option::as_ref),
        };
        let payload = program::declared::compile_payload(
            &source,
            arm.payload(),
            Place::Reserved,
            selection,
            None,
            charge,
        )?;
        Ok(Self { outer: Arc::clone(selected), positions: (first, second), payload })
    }

    /// Opens a batch with the selected payload's columns.
    pub fn decoder<'program, 'input>(
        &'program self,
        rows: usize,
        charge: &mut Charge,
    ) -> Result<program::Decoder<'program, 'input>, DecodeError> {
        self.payload.decoder(rows, charge)
    }

    /// Tests both declared indices of a delimited value before opening the payload columns.
    pub fn append<'program, 'input>(
        &'program self,
        rows: program::Decoder<'program, 'input>,
        mut value: &'input [u8],
        charge: &mut Charge,
    ) -> Result<program::Decoder<'program, 'input>, AlignmentError> {
        let mut rows = rows.bind(&self.payload, charge)?;
        let at = rows.rows;
        let (pallet, arm) = self.positions;
        let selected = header(&self.outer, &mut value).map_err(|error| self.refuse(at, error))?;
        if selected != [Some(pallet), Some(arm)] {
            rows.append_null(charge).map_err(|error| self.refuse(at, error))?;
            return Ok(rows);
        }
        let (rows, rest) = rows.append(value, charge).map_err(|error| self.refuse(at, error))?;
        if !rest.is_empty() {
            return Err(self.refuse(at, DecodeError::UnexpectedTrailingBytes));
        }
        Ok(rows)
    }

    fn refuse(&self, at: usize, error: DecodeError) -> AlignmentError {
        AlignmentError::Decode(self.payload.layout.refusal(None, at, error))
    }
}

impl Variants<'_> {
    fn select(self, input: &mut &[u8]) -> Result<usize, DecodeError> {
        let (&index, rest) = input.split_first().ok_or(DecodeError::UnexpectedEnd)?;
        let position = match self {
            Self::Enum(arms) => arms.binary_search_by_key(&index, |arm| arm.index).ok(),
            Self::Option(_) => self.choices().position(|arm| arm.index() == index),
        }
        .ok_or(DecodeError::UnknownVariant { index })?;
        *input = rest;
        Ok(position)
    }
}

/// A delimited call has no enclosing walk to consume its header.
fn header(outer: &Wire<Tree>, input: &mut &[u8]) -> Result<[Option<usize>; 2], DecodeError> {
    let Some(pallets) = outer.pallets() else { return Ok([None, None]) };
    let position = pallets.select(input)?;
    let pallet = pallets.choices().nth(position).expect("a declared pallet position");
    let arm = outer.wrapped(&pallet).map(|arms| arms.select(input)).transpose()?;
    Ok([Some(position), arm])
}

pub(crate) struct Encoded {
    node: u32,
    pass: Skip,
    columns: Option<Box<Columns>>,
}

struct Columns {
    outer: Arc<Wire<Tree>>,
    pallet: Option<(u32, Tags)>,
    name: Option<(u32, Box<[Option<Tags>]>)>,
    encoded: Option<u32>,
    call: Option<u32>,
}

fn tags(arms: Variants<'_>, charge: &mut Charge) -> Result<Tags, DecodeError> {
    Tags::try_new(arms.choices().map(|arm| arm.name()), charge)
}

impl Encoded {
    pub(crate) const fn recursive(node: u32, pass: Skip) -> Self {
        Self { node, pass, columns: None }
    }

    pub(crate) fn outer(
        compiler: &mut Compiler<Target<'_>>,
        node: u32,
        pass: Skip,
        outer: &Arc<Wire<Tree>>,
    ) -> Result<Self, AlignmentError> {
        let DataType::Struct(fields) = compiler.data(node) else {
            return Err(AlignmentError::Incompatible);
        };
        for field in fields.iter() {
            match (field.name().as_str(), field.data_type()) {
                ("pallet" | "name", DataType::Utf8View)
                | ("encoded", DataType::BinaryView)
                | ("call", DataType::UInt32) => {}
                _ => return Err(AlignmentError::IncompatibleMember(field.name().clone())),
            }
        }
        let pallet = compiler.child(node, "pallet");
        let name = compiler.child(node, "name");
        let encoded = compiler.child(node, "encoded");
        let call = compiler.child(node, "call");
        let allocation = &mut compiler.schema.allocation;
        admission::reserve(allocation, size_of::<Columns>())?;
        let pallets = outer.pallets();
        let pallet = match (pallet, pallets) {
            (Some(target), Some(arms)) => Some((target, tags(arms, allocation)?)),
            (None, _) | (Some(_), None) => None,
        };
        let name = match (name, pallets) {
            (Some(target), Some(variants)) => {
                let choices = variants.choices();
                admission::vector::<Option<Tags>>(allocation, choices.len())?;
                let mut names = Vec::with_capacity(choices.len());
                for choice in choices {
                    names.push(
                        outer.wrapped(&choice).map(|arms| tags(arms, allocation)).transpose()?,
                    );
                }
                Some((target, names.into_boxed_slice()))
            }
            (None, _) | (Some(_), None) => None,
        };
        let columns =
            Some(Box::new(Columns { outer: Arc::clone(outer), pallet, name, encoded, call }));
        Ok(Self { node, pass, columns })
    }

    pub(crate) const fn node(&self) -> u32 {
        self.node
    }

    pub(crate) fn owned_bytes(&self) -> usize {
        let Some(columns) = &self.columns else { return 0 };
        let mut bytes = size_of::<Columns>();
        if let Some((_, tags)) = &columns.pallet {
            bytes += tags.bytes();
        }
        if let Some((_, names)) = &columns.name {
            bytes += size_of_val(names.as_ref())
                + names.iter().flatten().map(Tags::bytes).sum::<usize>();
        }
        bytes
    }

    pub(crate) fn delimited(
        &self,
        run: &mut Run<'_, '_, '_>,
        bytes: &[u8],
        row: usize,
    ) -> Result<(), DecodeError> {
        let columns = self.columns.as_ref().expect("a delimited call has an outer declaration");
        let selected = header(&columns.outer, &mut &bytes[..])?;
        self.write(run, bytes, row, &selected)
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
        if let Some(columns) = &self.columns
            && (columns.pallet.is_some() || columns.name.is_some())
        {
            run.labels = Some([None; 2]);
        }
        run.skip(self.pass, input, crate::decode::NESTED_TYPES)?;
        let bytes = start.get(..start.len() - input.len()).expect("the walk consumed a prefix");
        let selected = match run.labels.take() {
            Some(labels) => labels.map(|label| label.map(usize::from)),
            None => [None; 2],
        };
        self.write(run, bytes, row, &selected)
    }

    fn write(
        &self,
        run: &mut Run<'_, '_, '_>,
        bytes: &[u8],
        row: usize,
        selected: &[Option<usize>; 2],
    ) -> Result<(), DecodeError> {
        let target = if let Some(columns) = &self.columns {
            run.valid(self.node, At::From(row), 1)?;
            if let [Some(first), second] = *selected {
                if let Some((node, names)) = &columns.pallet {
                    run.label(*node, row, names, first)?;
                }
                if let (Some((node, names)), Some(index)) = (&columns.name, second)
                    && let Some(Some(tags)) = names.get(first)
                {
                    run.label(*node, row, tags, index)?;
                }
            }
            let Some(target) = columns.encoded else { return Ok(()) };
            target
        } else {
            self.node
        };
        let (column, charge) = run.charged_column(target, row)?;
        let Values::Views(views) = column else { unreachable!("opaque bytes use views") };
        views.append(bytes, charge)
    }
}

impl Run<'_, '_, '_> {
    fn label(
        &mut self,
        node: u32,
        row: usize,
        names: &Tags,
        position: usize,
    ) -> Result<(), DecodeError> {
        let (column, charge) = self.charged_column(node, row)?;
        let Values::Views(views) = column else { unreachable!("opaque names use views") };
        let block = views.block(names, charge)?;
        views.tag(names, block, position);
        Ok(())
    }
}
