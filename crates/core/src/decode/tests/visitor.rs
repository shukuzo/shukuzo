//! The scale-decode visitor: one value at a time through upstream's visitor, the decoder the
//! program's output and refusals are held to.

use crate::decode::tests::records::{Records, Visitor};
use crate::decode::tests::{ReferenceError, records};
use crate::decode::{self, Column, Depth, NESTED_TYPES, admission, select};
use crate::memory::Charge;
use crate::scale::MAX_RECURSION;
use crate::schema::{Mapping, Schema};
use arrow::array::ArrayBuilder;
use arrow::datatypes::FieldRef;
#[expect(
    clippy::disallowed_types,
    reason = "TypeResolver resolves through a shared reference, and one thread owns the Copy counters"
)]
use core::cell::Cell;
use core::fmt;
use parity_scale_codec::{Compact, Decode as _};
use scale_decode::visitor;
use scale_decode::visitor::types::{Array, Composite, Sequence, Tuple, Variant};
use scale_decode::visitor::{DecodeAsTypeResult, Unexpected, decode_with_visitor};
use scale_type_resolver::{ResolvedTypeVisitor, TypeResolver};
use std::sync::Arc;

#[expect(
    clippy::disallowed_types,
    reason = "TypeResolver resolves through a shared reference, and one thread owns the Copy counters"
)]
pub(crate) struct Resolver<'schema> {
    pub schema: &'schema Schema,
    depths: Vec<Cell<usize>>,
    /// The budget left to the types being resolved, which nest on the native stack.
    nesting: Cell<Depth>,
    failed: Cell<bool>,
}

impl<'schema> Resolver<'schema> {
    #[expect(
        clippy::disallowed_types,
        reason = "TypeResolver resolves through a shared reference, and one thread owns the Copy counters"
    )]
    pub(crate) fn new(schema: &'schema Schema) -> Self {
        Self {
            schema,
            depths: vec![Cell::new(0); schema.registry().types.len()],
            nesting: Cell::new(NESTED_TYPES),
            failed: Cell::new(false),
        }
    }
}

/// Reasons a type is not resolved.
#[derive(Debug)]
pub(crate) enum ResolveError {
    /// An earlier resolution already failed.
    Denied,
    /// The nesting of types exceeds the recursion bound.
    RecursionTooDeep,
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Denied => f.write_str("decoding already failed"),
            Self::RecursionTooDeep => {
                f.write_str("decoding exceeds the runtime's nested call depth")
            }
        }
    }
}

impl TypeResolver for Resolver<'_> {
    type TypeId = u32;
    type Error = ResolveError;

    fn resolve_type<'this, V: ResolvedTypeVisitor<'this, TypeId = u32>>(
        &'this self,
        mut type_id: u32,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        if self.failed.get() {
            return Err(ResolveError::Denied);
        }
        while let Mapping::Compact { target, unit: true } = self.schema.mapping(type_id) {
            type_id = *target;
        }
        let slot = usize::try_from(type_id).expect("a type id fits in usize");
        let depth = self.depths.get(slot).expect("every type id has a depth slot");
        let outer = self.nesting.get();
        let Some(inner) = outer.descend().filter(|_| depth.get() <= MAX_RECURSION) else {
            self.failed.set(true);
            return Err(ResolveError::RecursionTooDeep);
        };
        self.nesting.set(inner);
        depth.set(depth.get() + 1);
        // reason: the resolver also bounds upstream IgnoreVisitor after a container fails.
        // reason: the registry refuses only a bit sequence's formats, which Schema validated for
        // every type it reaches.
        let value = self
            .schema
            .registry()
            .resolve_type(type_id, visitor)
            .expect("Schema validated the bit sequences of the types it reaches");
        depth.set(depth.get() - 1);
        self.nesting.set(outer);
        Ok(value)
    }
}

impl Resolver<'_> {
    pub(crate) fn checked<T>(
        &self,
        decode: impl FnOnce() -> Result<T, ReferenceError>,
    ) -> Result<T, ReferenceError> {
        let result = decode();
        if result.is_err() {
            self.failed.set(true);
        }
        result
    }
}

/// An unfinished column. A failed append consumes it before arrays can escape.
///
pub(crate) struct Builder<'s, 'a> {
    schema: &'s Schema,
    column: usize,
    field: FieldRef,
    value: Box<dyn ArrayBuilder>,
    records: Records<'a>,
    resolver: Resolver<'s>,
}

impl fmt::Debug for Builder<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("column", &self.column)
            .field("field", &self.field)
            .finish_non_exhaustive()
    }
}

impl<'s, 'a> Builder<'s, 'a> {
    /// Builds the reference column under the caller's charge.
    pub(crate) fn with_capacity(
        schema: &'s Schema,
        column: usize,
        rows: usize,
        bytes: usize,
        admit: &'a mut Charge,
    ) -> Result<Self, ReferenceError> {
        let field = Arc::clone(&schema.column(column).map_err(decode::DecodeError::from)?.1);
        Self::start(schema, column, field, rows, bytes, admit)
    }

    /// Select Arrow field paths relative to this root, in schema order. An empty path selects
    /// its whole subtree; no paths produces a null column. Struct positions and list child
    /// position zero follow the schema's finite Arrow field tree. Omitted values are skipped.
    pub(crate) fn selected_with_capacity(
        schema: &'s Schema,
        column: usize,
        paths: &[Vec<usize>],
        rows: usize,
        bytes: usize,
        admit: &'a mut Charge,
    ) -> Result<Self, ReferenceError> {
        admission::vector::<&[usize]>(admit, paths.len())?;
        let field = select(
            &schema.column(column).map_err(decode::DecodeError::from)?.1,
            &paths.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        )?;
        Self::start(schema, column, field, rows, bytes, admit)
    }

    fn start(
        schema: &'s Schema,
        column: usize,
        field: FieldRef,
        rows: usize,
        bytes: usize,
        admit: &'a mut Charge,
    ) -> Result<Self, ReferenceError> {
        workspace(admit, schema)?;
        let value = records::builder(field.data_type(), rows, bytes, admit)?;
        Ok(Self {
            schema,
            column,
            field,
            value,
            records: Records::new(admit, rows),
            resolver: Resolver::new(schema),
        })
    }

    /// Append a canonical SCALE root and return its unconsumed input.
    pub(crate) fn append(mut self, input: &[u8]) -> Result<(Self, &[u8]), ReferenceError> {
        self.admit_row()?;
        let (id, field) = &self.schema.columns()[self.column];
        let mut cursor = input;
        let types = &self.resolver;
        decode_with_visitor(
            &mut cursor,
            *id,
            types,
            Visitor::selected(types, &mut self.records, self.value.as_mut(), &self.field, field),
        )?;
        Ok((self, cursor))
    }

    fn admit_row(&mut self) -> Result<(), ReferenceError> {
        let rows = self.value.len();
        if rows >= self.records.rows() {
            let count = if rows == self.records.rows() { rows + 1 } else { 1 };
            admission::growth(self.records.admit(), self.field.data_type(), count, Depth::ROOT)?;
        }
        Ok(())
    }

    /// The finished column.
    pub(crate) fn finish(mut self) -> Result<Column<'s>, ReferenceError> {
        let field = &self.field;
        records::null(self.value.as_mut(), field.data_type(), 0)?;
        Ok(Column {
            _program: core::marker::PhantomData,
            field: self.field,
            value: self.value.finish(),
        })
    }
}

/// Passes over a value as the upstream visitor walks it: each sequence's length is admitted
/// before its items are walked, and byte sequences are passed over whole.
pub(crate) struct Values<'t, 's> {
    resolver: &'t Resolver<'s>,
    admit: &'t mut Charge,
}

impl<'t, 's> Values<'t, 's> {
    pub(crate) fn ignore(resolver: &'t Resolver<'s>, admit: &'t mut Charge) -> Self {
        Self { resolver, admit }
    }

    fn items(
        self,
        mut next: impl FnMut(Values<'_, 's>) -> Option<Result<(), ReferenceError>>,
    ) -> Result<(), ReferenceError> {
        while let Some(result) = next(Values::ignore(self.resolver, self.admit)) {
            result?;
        }
        Ok(())
    }
}

impl<'s> visitor::Visitor for Values<'_, 's> {
    type Value<'scale, 'resolver> = ();
    type Error = ReferenceError;
    type TypeResolver = Resolver<'s>;

    fn unchecked_decode_as_type<'scale, 'resolver>(
        self,
        input: &mut &'scale [u8],
        id: u32,
        types: &'resolver Self::TypeResolver,
    ) -> DecodeAsTypeResult<Self, Result<Self::Value<'scale, 'resolver>, Self::Error>> {
        let result = types.checked(|| {
            match types.schema.mapping(id) {
                Mapping::List { element: _, length: None } => {
                    let length = Compact::<u64>::decode(&mut &**input)
                        .map_err(|error| ReferenceError::from(visitor::DecodeError::from(error)))?
                        .0;
                    admission::reserve(
                        self.admit,
                        usize::try_from(length).ok().ok_or(decode::DecodeError::LengthOverflow)?,
                    )?;
                }
                Mapping::List { element: _, length: Some(length) } => {
                    admission::reserve(self.admit, *length as usize)?;
                }
                Mapping::Bytes { element: _, length } => {
                    let length = match length {
                        Some(length) => *length,
                        None => {
                            Compact::<u32>::decode(input).map_err(visitor::DecodeError::from)?.0
                        }
                    };
                    let (_, rest) = input
                        .split_at_checked(length as usize)
                        .ok_or(visitor::DecodeError::NotEnoughInput)?;
                    *input = rest;
                    return Ok(true);
                }
                Mapping::Primitive(_)
                | Mapping::Compact { target: _, unit: _ }
                | Mapping::Unit
                | Mapping::Newtype(_)
                | Mapping::Struct(_)
                | Mapping::Variant { variants: _, option: _, positions: _ }
                | Mapping::Bits(_)
                | Mapping::Outer { event: _, pallets: _, positions: _ } => {}
            }
            Ok(false)
        });
        match result {
            Ok(true) => DecodeAsTypeResult::Decoded(Ok(())),
            Ok(false) => DecodeAsTypeResult::Skipped(self),
            Err(error) => DecodeAsTypeResult::Decoded(Err(error)),
        }
    }

    fn visit_unexpected<'scale, 'resolver>(
        self,
        _unexpected: Unexpected,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        Ok(())
    }

    fn visit_composite<'scale, 'resolver>(
        self,
        value: &mut Composite<'scale, 'resolver, Self::TypeResolver>,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        self.resolver.checked(|| self.items(|visitor| value.decode_item(visitor)))
    }

    fn visit_variant<'scale, 'resolver>(
        self,
        value: &mut Variant<'scale, 'resolver, Self::TypeResolver>,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        self.resolver.checked(|| self.items(|visitor| value.fields().decode_item(visitor)))
    }

    fn visit_sequence<'scale, 'resolver>(
        self,
        value: &mut Sequence<'scale, 'resolver, Self::TypeResolver>,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        self.resolver.checked(|| self.items(|visitor| value.decode_item(visitor)))
    }

    fn visit_array<'scale, 'resolver>(
        self,
        value: &mut Array<'scale, 'resolver, Self::TypeResolver>,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        self.resolver.checked(|| self.items(|visitor| value.decode_item(visitor)))
    }

    fn visit_tuple<'scale, 'resolver>(
        self,
        value: &mut Tuple<'scale, 'resolver, Self::TypeResolver>,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        self.resolver.checked(|| self.items(|visitor| value.decode_item(visitor)))
    }
}

/// A builder keeps its resolver workspace charged until its output is released. Upstream
/// `SmallVec` spill buffers coexist along the type-resolution path; only recursive types can
/// appear more than once on that path.
fn workspace(admit: &mut Charge, schema: &Schema) -> Result<(), ReferenceError> {
    admission::vector::<usize>(admit, schema.registry().types.len())?;
    for portable in &schema.registry().types {
        let ty = &portable.ty;
        let fields = match &ty.type_def {
            scale_info::TypeDef::Composite(composite) => composite.fields.len(),
            scale_info::TypeDef::Tuple(tuple) => tuple.fields.len(),
            scale_info::TypeDef::Variant(variant) => {
                variant.variants.iter().map(|variant| variant.fields.len()).fold(0, usize::max)
            }
            scale_info::TypeDef::Sequence(_)
            | scale_info::TypeDef::Array(_)
            | scale_info::TypeDef::Primitive(_)
            | scale_info::TypeDef::Compact(_)
            | scale_info::TypeDef::BitSequence(_) => 0,
        };
        let depth = if schema.recursive(portable.id) { MAX_RECURSION + 1 } else { 1 };
        if fields > 16 {
            admission::vector::<scale_type_resolver::Field<'_, u32>>(
                admit,
                admission::multiply(fields, depth)?,
            )?;
        }
        if ty.path.segments.len() > 5
            && matches!(
                ty.type_def,
                scale_info::TypeDef::Composite(_)
                    | scale_info::TypeDef::Variant(_)
                    | scale_info::TypeDef::Sequence(_)
            )
        {
            admission::vector::<&str>(admit, admission::multiply(ty.path.segments.len(), depth)?)?;
        }
    }
    Ok(())
}
