//! Call and event payloads are records of the fields of one declared arm.
use core::ops::{ControlFlow, RangeInclusive};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryViewArray, BinaryViewBuilder, ByteView,
    StringViewBuilder, UInt32Array,
};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, TableReference};
use shukuzo_core::decode::program::declared::Selection;
use shukuzo_core::decode::program::{Program, ScannedMember};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::{FieldMode, FieldOwner, Shape};
use shukuzo_core::schema::declaration::{Tree, Wire};
use shukuzo_store::ReadView;
use shukuzo_store::code::declared::{Definition, Held, Kind, Resolved};

use crate::errors::{Errors, ResolutionPoint};
use crate::tables::Statement;
use crate::{error, storage};

/// The outer call type reports itself at the root and wherever the runtime nests it.
struct Walk(Program);

impl Walk {
    fn try_new(resolved: &Resolved, charge: &mut Charge) -> Result<Self> {
        let source = resolved.bind(&Tree::OuterCall, &[]).map_err(error::external("calls"))?;
        let field = Arc::new(Field::new("call", DataType::Null, true));
        Program::reporting(
            &source,
            &Selection::new(field),
            |site| Ok(if matches!(site.tree, Tree::OuterCall) { Some(0) } else { None }),
            charge,
        )
        .map(Self)
        .map_err(error::external("calls"))
    }

    /// Each position is the report's index before any filtering by pallet or name.
    fn rows<T, F: FnMut(&[ScannedMember]) -> Result<T>>(
        &self,
        block: u32,
        bytes: &[u8],
        charge: &mut Charge,
        mut read: F,
    ) -> Result<T> {
        let mut input = bytes;
        let result = self
            .0
            .scan_members(&mut input, 1, charge, |_, value, members| {
                if value.len() != bytes.len() {
                    return ControlFlow::Break(Err(DataFusionError::Execution(format!(
                        "call at block {block} leaves {} undecoded bytes",
                        bytes.len() - value.len()
                    ))));
                }
                ControlFlow::Break(read(members))
            })
            .map_err(|failure| {
                error::external("calls")(failure).context(format!("block {block}"))
            })?;
        let ControlFlow::Break(rows) = result else { unreachable!("one call was scanned") };
        rows
    }
}

/// One run of an arm. Its indices can change at the next declaration of the same name.
pub(crate) struct Payload {
    indices: [u8; 2],
    program: (Program, Arc<FieldOwner>),
}

impl Payload {
    /// Each slice contains one whole occurrence including the pallet and arm discriminants.
    pub(crate) fn values<'input, I: IntoIterator<Item = (u32, &'input [u8])>>(
        &self,
        rows: I,
        calls: Option<&(&[u8], &[ScannedMember])>,
        errors: &mut Errors,
        charge: &mut Charge,
    ) -> Result<ArrayRef> {
        let rows = rows.into_iter();
        let (program, _owner) = &self.program;
        let mut decoder =
            program.decoder(rows.size_hint().0, charge).map_err(error::external("payload"))?;
        for (block, input) in rows {
            let Some(payload) = input.strip_prefix(&self.indices) else {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} does not start with the declared indices {:?}",
                    self.indices
                )));
            };
            let resolver = Some((block, errors.as_resolver()));
            let (next, rest) = match calls {
                Some((origin, reports)) => {
                    decoder.append_call(payload, origin, reports, resolver, charge)
                }
                None => decoder.append_with(payload, resolver, charge),
            }
            .map_err(|failure| {
                error::external("payload")(failure).context(format!("block {block}"))
            })?;
            if !rest.is_empty() {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} leaves {} undecoded bytes",
                    rest.len()
                )));
            }
            decoder = next;
        }
        let column = decoder.finish(charge).map_err(error::external("payload"))?;
        Ok(Arc::clone(column.value()))
    }

    fn compile(
        resolved: &Resolved,
        selection: &Selection,
        owner: Arc<FieldOwner>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let (Definition::Call(arm) | Definition::Event(arm)) = resolved.definition().as_ref()
        else {
            return Err(DataFusionError::Internal(String::from("expected a call or event")));
        };
        let tree = Tree::Record(arm.root.fields.clone());
        let binding = resolved.bind(&tree, &arm.definitions).map_err(error::external("payload"))?;
        let program =
            Program::declared(&binding, selection, charge).map_err(error::external("payload"))?;
        Ok(Self { indices: arm.root.indices, program: (program, owner) })
    }
}

/// The selected arm of a relation, in the runtime of its FROM item.
#[derive(Debug, Clone)]
pub(crate) struct Arm {
    pub name: TableReference,
    pub at: u32,
}

impl Arm {
    pub(crate) fn field(
        &self,
        view: &ReadView,
        kind: Kind,
        charge: &mut Charge,
    ) -> Result<FieldRef> {
        let mut scratch = charge.split(0);
        match self.read(view, kind, self.at, &mut scratch)? {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => {
                let (selection, _) = payload_type(&resolved, &mut scratch)?
                    .finish(mode(kind))
                    .map_err(error::external("payload"))?;
                Ok(Arc::clone(selection.field()))
            }
            held @ (Held::Unread(_) | Held::Untyped(_)) => {
                Err(self.failure(view, self.at, &held, charge)?)
            }
            Held::Typed { declared: None, retained: _ } => Err(error::declared::absent(
                &self.name,
                self.at,
                None,
                self.rows(view, kind, charge)?
                    .typed(&(0..=self.at))
                    .filter(|(_, _, held)| {
                        matches!(held, Held::Typed { declared: Some(_), retained: _ })
                    })
                    .map(|(_, span, _)| span),
            )),
        }
    }

    fn failure(
        &self,
        view: &ReadView,
        block: u32,
        held: &Held,
        charge: &mut Charge,
    ) -> Result<DataFusionError> {
        error::declared::failed(view, block, &self.name, "a variant", held.reason(), charge)
    }

    fn read(&self, view: &ReadView, kind: Kind, block: u32, charge: &mut Charge) -> Result<Held> {
        let mut rows = view
            .declaration_runs(
                kind,
                self.name.schema().expect("an arm has a pallet"),
                self.name.table(),
                &(block..=block),
                charge,
            )
            .map_err(error::external("declarations"))?;
        Ok(rows.pop().expect("a point has a declaration outcome").1)
    }

    fn rows(
        &self,
        view: &ReadView,
        kind: Kind,
        charge: &mut Charge,
    ) -> Result<storage::Rows<Held>> {
        storage::Rows::read(
            view,
            kind,
            self.name.schema().expect("an arm has a pallet"),
            self.name.table(),
            self.at,
            charge,
        )
    }
}

fn payload_arm(resolved: &Resolved) -> &Wire<shukuzo_store::code::declared::Arm> {
    let (Definition::Call(arm) | Definition::Event(arm)) = resolved.definition().as_ref() else {
        unreachable!("only calls and events have a payload")
    };
    arm
}

fn payload_type(resolved: &Resolved, charge: &mut Charge) -> Result<Shape> {
    let arm = payload_arm(resolved);
    let tree = Tree::Record(arm.root.fields.clone());
    let binding = resolved.bind(&tree, &arm.definitions).map_err(error::external("payload"))?;
    Shape::bound("value", &binding, charge).map_err(error::external("payload"))
}

fn mode(kind: Kind) -> FieldMode {
    if kind == Kind::Call { FieldMode::Call } else { FieldMode::Public }
}

/// All runs decode into the declared type of the FROM item.
pub(crate) struct Runs {
    view: ReadView,
    arm: Arm,
    kind: Kind,
    aligned: Selection,
    owner: Arc<FieldOwner>,
    spans: Vec<(RangeInclusive<u32>, [u8; 2])>,
    boundary: Option<(u32, Arc<DataFusionError>)>,
    charge: Charge,
}

impl Runs {
    pub(crate) fn try_new(
        view: &ReadView,
        kind: Kind,
        arm: &Arm,
        blocks: &RangeInclusive<u32>,
        charge: &mut Charge,
    ) -> Result<Self> {
        let mut scratch = charge.split(0);
        let Held::Typed { declared: Some((target, _)), retained: _ } =
            arm.read(view, kind, arm.at, &mut scratch)?
        else {
            unreachable!("the selected arm supplied the field")
        };
        let format = crate::ss58::format(view.store().chain().ss58_format());
        let mode = mode(kind);
        let selected_mode =
            if kind == Kind::Event && format.is_none() { FieldMode::WithoutSs58 } else { mode };
        let (aligned, owner) = payload_type(&target, &mut scratch)?
            .finish(selected_mode)
            .map_err(error::external("payload"))?;
        let selected = storage::runtime(view, arm.at, &mut scratch)?;
        let mut runs = Self {
            view: view.clone(),
            arm: arm.clone(),
            kind,
            aligned: aligned.with_ss58(format),
            owner,
            spans: Vec::new(),
            boundary: None,
            charge: charge.split(0),
        };
        runs.include(selected.blocks.clone(), &target)?;
        runs.earlier(blocks, &selected, &target)?;
        runs.spans.reverse();
        Ok(runs)
    }

    pub(crate) fn boundary(&self) -> Option<u32> {
        self.boundary.as_ref().map(|(last, _)| *last)
    }

    pub(crate) fn check(&self, block: u32) -> Result<()> {
        if let Some((last, failure)) = &self.boundary
            && block <= *last
        {
            return Err(DataFusionError::from(failure));
        }
        Ok(())
    }

    pub(crate) const fn aligned(&self) -> &Selection {
        &self.aligned
    }

    pub(crate) fn spans(&self) -> &[(RangeInclusive<u32>, [u8; 2])] {
        &self.spans
    }

    pub(crate) fn indices(&self, block: u32) -> Option<[u8; 2]> {
        let spans = self.spans();
        let index = spans.partition_point(|(span, _)| *span.end() < block);
        spans.get(index).filter(|(span, _)| span.contains(&block)).map(|(_, tags)| *tags)
    }

    pub(crate) fn payload(
        &self,
        block: u32,
        selection: &Selection,
        charge: &mut Charge,
    ) -> Result<Option<Payload>> {
        let mut scratch = charge.split(0);
        let held = self.arm.read(&self.view, self.kind, block, &mut scratch)?;
        match held {
            Held::Typed { declared: Some((resolved, _)), retained: _ } => {
                Payload::compile(&resolved, selection, Arc::clone(&self.owner), &mut scratch)
                    .map(Some)
            }
            Held::Typed { declared: None, retained: _ } => Ok(None),
            Held::Unread(_) | Held::Untyped(_) => unreachable!("planning checked the arm"),
        }
    }

    fn earlier(
        &mut self,
        blocks: &RangeInclusive<u32>,
        selected: &shukuzo_store::code::declared::Run,
        target: &Resolved,
    ) -> Result<()> {
        let mut next = *selected.blocks.start();
        // Bound: each runtime starts before the one just checked.
        loop {
            if next <= *blocks.start() {
                break;
            }
            let mut working = self.charge.split(0);
            let earlier =
                storage::runtime(&self.view, (next - 1).min(*blocks.end()), &mut working)?;
            next = *earlier.blocks.start();
            let first = next.max(*blocks.start());
            let held = self.arm.read(&self.view, self.kind, first, &mut working)?;
            let resolved = match held {
                Held::Typed { declared: Some((resolved, _)), retained: _ } => resolved,
                Held::Typed { declared: None, retained: _ } => continue,
                Held::Unread(_) | Held::Untyped(_) => {
                    return Err(self.arm.failure(&self.view, first, &held, &mut working)?);
                }
            };
            let source = payload_type(&resolved, &mut working)?;
            let destination = payload_type(target, &mut working)?;
            let member =
                match source.merge(destination).and_then(|shape| shape.finish(mode(self.kind))) {
                    Ok((merged, _)) if merged.field() == self.aligned.field() => {
                        self.include(earlier.blocks, &resolved)?;
                        continue;
                    }
                    Ok(_) => Vec::new(),
                    Err(failure) if failure.is_incompatible() => storage::member_path(failure, &[]),
                    Err(failure) => return Err(error::external("payload")(failure)),
                };
            let before = payload_type(&resolved, &mut working)?;
            let after = payload_type(target, &mut working)?;
            let (left, right) = Shape::describe_pair(&before, &after, &member, &mut working)
                .map_err(error::external("payload"))?;
            let last = *earlier.blocks.end();
            let failure = error::declared::payload(
                &self.arm.name,
                &member,
                *selected.blocks.start()..=self.arm.at,
                last,
                (earlier.spec, left),
                (selected.spec, right),
            );
            self.boundary = Some((last, Arc::new(failure)));
            break;
        }
        Ok(())
    }

    fn include(&mut self, blocks: RangeInclusive<u32>, resolved: &Resolved) -> Result<()> {
        if self.spans.len() == self.spans.capacity() {
            let extra = self.spans.capacity().max(1);
            self.charge.reserve(&mut self.spans, extra).map_err(error::external("payload"))?;
        }
        self.spans.push((blocks, payload_arm(resolved).root.indices));
        Ok(())
    }
}

fn concatenate(field: &FieldRef, parts: &[ArrayRef], charge: &mut Charge) -> Result<ArrayRef> {
    match parts {
        [] => Ok(arrow::array::new_empty_array(field.data_type())),
        [only] => Ok(Arc::clone(only)),
        _ => {
            let arrays: Vec<_> = parts.iter().map(AsRef::as_ref).collect();
            charge
                .grow(arrays.iter().map(|array| array.get_buffer_memory_size()).sum())
                .map_err(error::external("payload"))?;
            Ok(arrow::compute::concat(&arrays)?)
        }
    }
}

/// The envelope supplies the signer; only the call tree multiplies rows.
pub(crate) fn fields(
    view: &ReadView,
    at: u32,
    arm: Option<&Arm>,
    charge: &mut Charge,
) -> Result<SchemaRef> {
    let body = storage::body_fields(view, at, charge)?;
    let DataType::Struct(members) = body.field_with_name("value")?.data_type() else {
        unreachable!("the envelope is a struct")
    };
    let (_, address) = members.find("address").expect("the envelope has an address");
    let payload = arm.map(|arm| arm.field(view, Kind::Call, charge)).transpose()?;
    Ok(crate::block::time::fields(&crate::table::views(&schema(Arc::clone(address), payload))))
}

fn schema(address: FieldRef, payload: Option<FieldRef>) -> SchemaRef {
    let mut fields = Vec::from(
        ["block", "extrinsic", "call"]
            .map(|label| Arc::new(Field::new(label, DataType::UInt32, label != "block"))),
    );
    fields.push(address);
    if let Some(value) = payload {
        fields.push(value);
    } else {
        fields.extend(
            ["pallet", "name"].map(|label| Arc::new(Field::new(label, DataType::Utf8View, true))),
        );
        fields.push(Arc::new(Field::new("encoded", DataType::BinaryView, true)));
    }
    Arc::new(Schema::new(fields))
}

pub(crate) struct Read {
    typed: Option<Runs>,
}

impl Read {
    pub(crate) fn try_new(
        statement: &Statement,
        arm: Option<&Arm>,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Self> {
        let mut charge = statement.declaration_charge()?;
        let typed = arm
            .map(|name| Runs::try_new(&statement.view, Kind::Call, name, blocks, &mut charge))
            .transpose()?;
        Ok(Self { typed })
    }

    pub(crate) fn runs(&self) -> Option<&Runs> {
        self.typed.as_ref()
    }

    pub(crate) fn fields(&self, address: FieldRef) -> SchemaRef {
        schema(address, self.typed.as_ref().map(|runs| Arc::clone(runs.aligned.field())))
    }
}

pub(crate) struct Source {
    body: Arc<storage::BodyDeclaration>,
    walk: Walk,
    indices: Option<[u8; 2]>,
    payload: Option<(Payload, Errors)>,
}

impl Source {
    pub(crate) fn open(
        read: &Read,
        body: Arc<storage::BodyDeclaration>,
        block: u32,
        paths: Option<&[Vec<usize>]>,
        fields: &Fields,
        charge: &mut Charge,
    ) -> Result<Self> {
        let mut indices = None;
        let mut payload = None;
        if let Some(runs) = &read.typed {
            if fields.find("value").is_some() {
                let projected;
                let selected = if let Some(paths) = paths {
                    let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
                    projected = runs.aligned.project(&paths).map_err(error::external("calls"))?;
                    &projected
                } else {
                    &runs.aligned
                };
                let value = runs
                    .payload(block, selected, charge)?
                    .expect("each input selects a declared call");
                indices = Some(value.indices);
                let errors = Errors::new(
                    runs.view.clone(),
                    crate::ss58::format(runs.view.store().chain().ss58_format()),
                    ResolutionPoint::Execution,
                    charge.split(0),
                );
                payload = Some((value, errors));
            } else {
                indices = Some(runs.indices(block).expect("each input selects a declared call"));
            }
        }
        let walk = Walk::try_new(&body.resolved, charge)?;
        Ok(Self { body, walk, indices, payload })
    }

    pub(crate) fn wire(fields: &Fields) -> Fields {
        let encoded = Field::new("encoded", DataType::BinaryView, true);
        let call = Field::new("call", DataType::Struct(Fields::from(vec![encoded])), true);
        let mut wire = vec![Arc::new(call)];
        if let Some((_, address)) = fields.find("address") {
            wire.push(Arc::clone(address));
        }
        Fields::from(wire)
    }

    pub(crate) fn expand(
        &mut self,
        blocks: &[u32],
        array: &ArrayRef,
        fields: &Fields,
        limit: usize,
        charge: &mut Charge,
    ) -> Result<Expanded> {
        let call = array.as_struct().column_by_name("call").expect("the envelope projects calls");
        let calls = call
            .as_struct()
            .column_by_name("encoded")
            .expect("a wire call has encoded bytes")
            .as_binary_view();
        let mut result = Expanded::new(fields, calls);
        for indices in [&mut result.parents, &mut result.positions].into_iter().flatten() {
            charge.reserve(indices, calls.len()).map_err(error::external("calls"))?;
        }
        let wire = if result.pallets.is_some() || result.names.is_some() {
            Some(
                self.body
                    .resolved
                    .outer(OuterEnum::Call)
                    .map_err(error::external("calls"))?
                    .as_ref(),
            )
        } else {
            None
        };
        // reason: the decoder emits one call slot for each body row.
        for (row, (&block, bytes)) in blocks.iter().zip(calls.iter()).enumerate() {
            if result.count == limit {
                break;
            }
            let Some(bytes) = bytes else { continue };
            let start = result.count;
            self.walk.rows(block, bytes, &mut charge.split(0), |members| {
                let taken = (limit - start).min(members.len());
                if let Some(positions) = &mut result.positions {
                    charge.reserve(positions, taken).map_err(error::external("calls"))?;
                }
                if let Some(indices) = self.indices {
                    result.typed(
                        indices,
                        &mut self.payload,
                        block,
                        &(bytes, members),
                        taken,
                        charge,
                    )
                } else {
                    let view = ByteView::from(*calls.views().get(row).expect("one view per call"));
                    result.general(
                        wire,
                        view,
                        bytes,
                        members.get(..taken).expect("the limit fits the reports"),
                        charge,
                    )
                }
            })?;
            if let Some(parents) = &mut result.parents {
                charge.reserve(parents, result.count - start).map_err(error::external("calls"))?;
                parents.resize(result.count, u32::try_from(row).expect("a batch fits in u32"));
            }
        }
        Ok(result)
    }
}

pub(crate) struct Expanded {
    count: usize,
    parents: Option<Vec<u32>>,
    positions: Option<Vec<u32>>,
    pallets: Option<StringViewBuilder>,
    names: Option<StringViewBuilder>,
    encoded: Option<BinaryViewBuilder>,
    parts: Vec<ArrayRef>,
}

impl Expanded {
    pub(crate) fn rows(&mut self) -> (usize, Option<UInt32Array>) {
        (self.count, self.parents.take().map(UInt32Array::from))
    }

    pub(crate) fn column(&mut self, field: &FieldRef, charge: &mut Charge) -> Result<ArrayRef> {
        Ok(match field.name().as_str() {
            "call" => Arc::new(UInt32Array::from(
                self.positions.take().expect("the scan projects call positions"),
            )),
            "pallet" => {
                Arc::new(self.pallets.as_mut().expect("the scan projects pallets").finish())
            }
            "name" => Arc::new(self.names.as_mut().expect("the scan projects names").finish()),
            "encoded" => Arc::new(self.encoded.as_mut().expect("the scan projects bytes").finish()),
            "value" => concatenate(field, &self.parts, charge)?,
            _ => unreachable!("a call member column"),
        })
    }

    fn new(fields: &Fields, calls: &BinaryViewArray) -> Self {
        let parents = fields.iter().any(|field| {
            matches!(field.name().as_str(), "block" | "timestamp" | "extrinsic" | "address")
        });
        let encoded = if fields.find("encoded").is_some() {
            let mut builder = BinaryViewBuilder::with_capacity(calls.len());
            for buffer in calls.data_buffers() {
                let _ = builder.append_block(buffer.clone());
            }
            Some(builder)
        } else {
            None
        };
        Self {
            count: 0,
            parents: if parents { Some(Vec::new()) } else { None },
            positions: fields.find("call").map(|_| Vec::new()),
            pallets: fields.find("pallet").map(|_| StringViewBuilder::new()),
            names: fields.find("name").map(|_| StringViewBuilder::new()),
            encoded,
            parts: Vec::new(),
        }
    }

    fn typed(
        &mut self,
        indices: [u8; 2],
        payload: &mut Option<(Payload, Errors)>,
        block: u32,
        calls: &(&[u8], &[ScannedMember]),
        taken: usize,
        charge: &mut Charge,
    ) -> Result<()> {
        let (bytes, members) = calls;
        let selected = members
            .iter()
            .enumerate()
            .filter_map(|(position, member)| self.matching(indices, block, bytes, position, member))
            .take(taken);
        let Some((payload, errors)) = payload else {
            let _ = selected.count();
            return Ok(());
        };
        let mut selected = selected.peekable();
        if selected.peek().is_none() {
            return Ok(());
        }
        let part = payload.values(selected, Some(calls), errors, charge)?;
        if self.parts.len() == self.parts.capacity() {
            let additional = self.parts.len().max(1);
            charge.reserve(&mut self.parts, additional).map_err(error::external("calls"))?;
        }
        self.parts.push(part);
        Ok(())
    }

    fn matching<'input>(
        &mut self,
        indices: [u8; 2],
        block: u32,
        bytes: &'input [u8],
        position: usize,
        member: &ScannedMember,
    ) -> Option<(u32, &'input [u8])> {
        let value = bytes.get(member.range().clone()).expect("a report lies inside its call");
        if !value.starts_with(&indices) {
            return None;
        }
        self.count += 1;
        if let Some(positions) = &mut self.positions {
            positions.push(u32::try_from(position).expect("a call has at least two bytes"));
        }
        Some((block, value))
    }

    fn general(
        &mut self,
        wire: Option<&Wire<Tree>>,
        view: ByteView,
        bytes: &[u8],
        members: &[ScannedMember],
        charge: &mut Charge,
    ) -> Result<()> {
        let taken = members.len();
        self.count += taken;
        if let Some(positions) = &mut self.positions {
            positions.extend(0..u32::try_from(taken).expect("each call has two discriminants"));
        }
        if self.encoded.is_none() && wire.is_none() {
            return Ok(());
        }
        if self.encoded.is_some() {
            charge.grow(taken * size_of::<u128>()).map_err(error::external("calls"))?;
        }
        for member in members {
            let range = member.range();
            let value = bytes.get(range.clone()).expect("a report lies inside its call");
            self.append(wire, view, range.start, value, charge)?;
        }
        Ok(())
    }

    fn append(
        &mut self,
        wire: Option<&Wire<Tree>>,
        view: ByteView,
        offset: usize,
        bytes: &[u8],
        charge: &mut Charge,
    ) -> Result<()> {
        if let Some(encoded) = &mut self.encoded {
            let length = u32::try_from(bytes.len()).expect("a call fits its parent view");
            if length <= arrow::array::MAX_INLINE_VIEW_LEN {
                encoded.append_value(bytes);
            } else {
                let start = u32::try_from(offset).expect("a call starts inside its parent view");
                encoded.try_append_view(view.buffer_index, view.offset + start, length)?;
            }
        }
        let Some(wire) = wire else { return Ok(()) };
        let [pallet_index, arm_index, ..] = bytes else {
            unreachable!("a call has two discriminants")
        };
        let pallet = wire
            .pallets()
            .and_then(|arms| arms.choices().find(|arm| arm.index() == *pallet_index))
            .expect("a scanned call has a pallet");
        if let Some(pallets) = &mut self.pallets {
            charge
                .grow(size_of::<u128>() + pallet.name().len())
                .map_err(error::external("calls"))?;
            pallets.append_value(pallet.name());
        }
        if let Some(names) = &mut self.names {
            let name = wire
                .wrapped(&pallet)
                .and_then(|arms| arms.choices().find(|arm| arm.index() == *arm_index))
                .expect("a scanned call has a name");
            charge.grow(size_of::<u128>() + name.name().len()).map_err(error::external("calls"))?;
            names.append_value(name.name());
        }
        Ok(())
    }
}
