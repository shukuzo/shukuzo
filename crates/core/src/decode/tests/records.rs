use crate::decode::tests::ReferenceError;
use crate::decode::tests::visitor::{Resolver, Values};
use crate::decode::{self, admission};
use crate::memory::{Charge, MemoryError};
use crate::schema::{Mapping, Schema};
use arrow::array::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Decimal256Builder, FixedSizeBinaryBuilder,
    FixedSizeListBuilder, Int8Builder, Int16Builder, Int32Builder, Int64Builder, ListBuilder,
    NullBuilder, StringBuilder, StringViewBuilder, StructBuilder, UInt8Builder, UInt16Builder,
    UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Fields, i256};
use parity_scale_codec::{Compact, Decode as _};
use scale_decode::visitor;
use scale_decode::visitor::types::{Array, BitSequence, Composite, Sequence, Str, Tuple, Variant};
use scale_decode::visitor::{
    DecodeAsTypeResult, DecodeError, DecodeItemIterator, decode_with_visitor,
};
use scale_info::TypeDefPrimitive;
use scale_type_resolver::{BitsOrderFormat, BitsStoreFormat};

pub(crate) struct Records<'a> {
    admit: &'a mut Charge,
    rows: usize,
}

impl<'a> Records<'a> {
    pub(crate) fn new(admit: &'a mut Charge, rows: usize) -> Self {
        Self { admit, rows }
    }

    pub(crate) fn admit(&mut self) -> &mut Charge {
        self.admit
    }

    pub(crate) const fn rows(&self) -> usize {
        self.rows
    }
}

pub(crate) fn builder(
    data: &DataType,
    rows: usize,
    bytes: usize,
    admit: &mut Charge,
) -> Result<Box<dyn ArrayBuilder>, ReferenceError> {
    let bytes = if byte_columns(data, decode::Depth::ROOT) == 1 { bytes } else { 0 };
    sized(data, rows, bytes, admit)
}

fn byte_columns(data: &DataType, depth: decode::Depth) -> usize {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match data {
        DataType::Binary | DataType::Utf8 => 1,
        DataType::List(field) | DataType::FixedSizeList(field, _) => {
            byte_columns(field.data_type(), below)
        }
        DataType::Struct(fields) => {
            fields.iter().map(|field| byte_columns(field.data_type(), below)).sum()
        }
        _ => 0,
    }
}

fn sized(
    data: &DataType,
    rows: usize,
    bytes: usize,
    admit: &mut Charge,
) -> Result<Box<dyn ArrayBuilder>, ReferenceError> {
    admission::builder_node(admit, data)?;
    admission::reserve(admit, admission::multiply(rows, admission::width(data))?)?;
    if matches!(data, DataType::Binary | DataType::Utf8) {
        admission::reserve(admit, bytes)?;
    }
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    Ok(match data {
        DataType::Null => Box::new(NullBuilder::new()),
        DataType::Boolean => Box::new(BooleanBuilder::with_capacity(rows)),
        DataType::UInt8 => Box::new(UInt8Builder::with_capacity(rows)),
        DataType::UInt16 => Box::new(UInt16Builder::with_capacity(rows)),
        DataType::UInt32 => Box::new(UInt32Builder::with_capacity(rows)),
        DataType::UInt64 => Box::new(UInt64Builder::with_capacity(rows)),
        DataType::Int8 => Box::new(Int8Builder::with_capacity(rows)),
        DataType::Int16 => Box::new(Int16Builder::with_capacity(rows)),
        DataType::Int32 => Box::new(Int32Builder::with_capacity(rows)),
        DataType::Int64 => Box::new(Int64Builder::with_capacity(rows)),
        DataType::Decimal256(_, _) => {
            Box::new(Decimal256Builder::with_capacity(rows).with_data_type(data.clone()))
        }
        DataType::FixedSizeBinary(width) => {
            Box::new(FixedSizeBinaryBuilder::with_capacity(rows, *width))
        }
        DataType::Binary => Box::new(BinaryBuilder::with_capacity(rows, bytes)),
        DataType::Utf8 => Box::new(StringBuilder::with_capacity(rows, bytes)),
        DataType::Utf8View => Box::new(StringViewBuilder::with_capacity(rows)),
        DataType::List(field) => Box::new(
            ListBuilder::with_capacity(sized(field.data_type(), 0, bytes, admit)?, rows)
                .with_field(field.clone()),
        ),
        DataType::FixedSizeList(field, length) => {
            let children = admission::multiply(rows, *length as usize)?;
            let values = sized(field.data_type(), children, bytes, admit)?;
            Box::new(
                FixedSizeListBuilder::with_capacity(values, *length, rows)
                    .with_field(field.clone()),
            )
        }
        DataType::Struct(fields) => {
            let builders = fields
                .iter()
                .map(|field| sized(field.data_type(), rows, bytes, admit))
                .collect::<Result<Vec<_>, _>>()?;
            Box::new(StructBuilder::new(fields.clone(), builders))
        }
        // reason: Schema's closed SCALE mapping produces only the Arrow datatypes listed above.
        _ => unreachable!("accepted SCALE Arrow mapping"),
    })
}

pub(crate) struct Visitor<'a, 's, 'm> {
    types: &'a Resolver<'s>,
    records: &'a mut Records<'m>,
    builder: &'a mut dyn ArrayBuilder,
    field: &'a Field,
    source: &'a Field,
    outer: bool,
}

impl<'a, 's, 'm> Visitor<'a, 's, 'm> {
    pub(crate) fn selected(
        types: &'a Resolver<'s>,
        records: &'a mut Records<'m>,
        builder: &'a mut dyn ArrayBuilder,
        field: &'a Field,
        source: &'a Field,
    ) -> Self {
        Self { types, records, builder, field, source, outer: true }
    }

    /// This visitor for a member of a value.
    fn member(self) -> Self {
        Self { outer: false, ..self }
    }

    /// Decodes the declared items of a payload into a unit or its Struct members.
    fn members<'scale, 'resolver>(
        self,
        value: &mut impl DecodeItemIterator<'scale, 'resolver, Resolver<'s>>,
    ) -> Result<(), ReferenceError> {
        if matches!(self.field.data_type(), DataType::Boolean) {
            cast::<BooleanBuilder>(self.builder).append_value(true);
            return Ok(());
        }
        let builder = cast::<StructBuilder>(self.builder);
        let mut selected = fields(self.field).iter().zip(builder.field_builders_mut()).peekable();
        for source in fields(self.source) {
            if selected.peek().is_some_and(|(field, _)| field.name() == source.name()) {
                // reason: the matching peek proves this selected field exists.
                let (field, member) = selected.next().expect("selected member");
                item(
                    value,
                    Visitor::selected(self.types, self.records, member.as_mut(), field, source)
                        .member(),
                )?;
            } else {
                // reason: source fields and upstream declared items have the same order.
                value
                    .decode_item(Values::ignore(self.types, self.records.admit))
                    .expect("declared omitted item")?;
            }
        }
        builder.append(true);
        Ok(())
    }

    fn items<'scale, 'resolver>(
        self,
        value: &mut impl DecodeItemIterator<'scale, 'resolver, Resolver<'s>>,
        id: u32,
        length: usize,
    ) -> Result<(), ReferenceError> {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "source items follow Arrow's list datatype"
        )]
        let source = match self.source.data_type() {
            DataType::List(source) | DataType::FixedSizeList(source, _) => source,
            // reason: Schema maps sequences and arrays to these containers.
            _ => unreachable!("accepted source list"),
        };
        let mut fill = |records: &mut Records<'_>, values: &mut dyn ArrayBuilder, field: &Field| {
            while let Some(item) = value
                .decode_item(Visitor::selected(self.types, records, values, field, source).member())
            {
                item?;
            }
            Ok::<_, ReferenceError>(())
        };
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match self.field.data_type() {
            DataType::List(field) => {
                let list = cast::<ListBuilder<Box<dyn ArrayBuilder>>>(self.builder);
                extent(id, list.values().len(), length as u64)?;
                admission::growth(
                    self.records.admit,
                    field.data_type(),
                    length,
                    decode::Depth::ROOT,
                )?;
                fill(self.records, list.values().as_mut(), field)?;
                list.append(true);
            }
            DataType::FixedSizeList(field, _) => {
                let list = cast::<FixedSizeListBuilder<Box<dyn ArrayBuilder>>>(self.builder);
                fill(self.records, list.values().as_mut(), field)?;
                list.append(true);
            }
            // reason: byte arrays and sequences are consumed by the owned visitor's byte hook.
            _ => unreachable!("accepted list mapping"),
        }
        Ok(())
    }
}

/// Decodes the next declared item of a value.
fn item<'scale, 'resolver, 's>(
    value: &mut impl DecodeItemIterator<'scale, 'resolver, Resolver<'s>>,
    visitor: Visitor<'_, 's, '_>,
) -> Result<(), ReferenceError> {
    // reason: Schema maps each declared item of a value to one Arrow position, in declaration
    // order, so every requested item exists.
    value.decode_item(visitor).expect("declared item")
}

/// The members of a position Schema maps to Struct.
fn fields(field: &Field) -> &Fields {
    let DataType::Struct(fields) = field.data_type() else {
        // reason: Schema maps every nonempty payload and every populated enum below a root
        // Option to Struct, and an enum's variants to its second Struct member.
        unreachable!("accepted Struct mapping")
    };
    fields
}

macro_rules! primitive {
    ($method:ident, $value:ty, $builder:ty) => {
        fn $method<'scale, 'resolver>(
            self,
            value: $value,
            _id: u32,
        ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
            self.types.checked(|| {
                cast::<$builder>(self.builder).append_value(value);
                Ok(())
            })
        }
    };
}

impl<'s> visitor::Visitor for Visitor<'_, 's, '_> {
    type Value<'scale, 'resolver> = ();
    type Error = ReferenceError;
    type TypeResolver = Resolver<'s>;

    fn unchecked_decode_as_type(
        self,
        input: &mut &[u8],
        id: u32,
        types: &Self::TypeResolver,
    ) -> DecodeAsTypeResult<Self, Result<(), ReferenceError>> {
        let result = types.checked(|| {
            if self.field.data_type() == &DataType::Null {
                decode_with_visitor(
                    input,
                    id,
                    types,
                    Values::ignore(self.types, self.records.admit),
                )?;
                cast::<NullBuilder>(self.builder).append_null();
                return Ok(None);
            }
            match types.schema.mapping(id) {
                mapping
                    if types.schema.recursive(id)
                        || matches!(
                            mapping,
                            Mapping::Outer { event: _, pallets: _, positions: _ }
                        ) =>
                {
                    let start = *input;
                    decode_with_visitor(
                        input,
                        id,
                        types,
                        Values::ignore(self.types, self.records.admit),
                    )?;
                    let encoded = &start[..start.len() - input.len()];
                    return opaque(
                        self.builder,
                        self.field,
                        types.schema,
                        id,
                        encoded,
                        self.records.admit,
                    )
                    .map(|()| None);
                }
                Mapping::Primitive(TypeDefPrimitive::U256 | TypeDefPrimitive::I256) => {
                    let encoded = *input;
                    if types
                        .schema
                        .registry()
                        .resolve(id)
                        .is_some_and(|ty| matches!(ty.type_def, scale_info::TypeDef::Composite(_)))
                    {
                        decode_with_visitor(
                            input,
                            id,
                            types,
                            Values::ignore(self.types, self.records.admit),
                        )?;
                    } else {
                        *input = input.get(32..).ok_or(DecodeError::NotEnoughInput)?;
                    }
                    let mut big_endian = *encoded.first_chunk::<32>().unwrap();
                    big_endian.reverse();
                    cast::<FixedSizeBinaryBuilder>(self.builder).append_value(big_endian).unwrap();
                    return Ok(None);
                }
                Mapping::Bytes { element: _, length } => {
                    return bytes(self.builder, input, id, *length, self.records.admit)
                        .map(|()| None);
                }
                Mapping::List { element: _, length: _ }
                | Mapping::Primitive(_)
                | Mapping::Compact { target: _, unit: _ }
                | Mapping::Unit
                | Mapping::Newtype(_)
                | Mapping::Struct(_)
                | Mapping::Variant { variants: _, option: _, positions: _ }
                | Mapping::Bits(_)
                | Mapping::Outer { event: _, pallets: _, positions: _ } => {}
            }
            match types.schema.mapping(id) {
                Mapping::List { element: _, length: None } => {
                    // reason: scale-decode skips every remaining item after a visitor error, so a
                    // sequence's length is bounded before upstream visits it.
                    let length = Compact::<u64>::decode(&mut &**input)
                        .map_err(|error| ReferenceError::from(DecodeError::from(error)))
                        .and_then(|length| {
                            extent(id, 0, length.0)?;
                            let length = usize::try_from(length.0)
                                .ok()
                                .ok_or(decode::DecodeError::LengthOverflow)?;
                            Ok(admission::reserve(self.records.admit, length)?)
                        });
                    length?;
                }
                Mapping::List { element: _, length: Some(length) } => {
                    admission::reserve(self.records.admit, *length as usize)?;
                }
                Mapping::Primitive(_)
                | Mapping::Bytes { element: _, length: _ }
                | Mapping::Compact { target: _, unit: _ }
                | Mapping::Unit
                | Mapping::Newtype(_)
                | Mapping::Struct(_)
                | Mapping::Variant { variants: _, option: _, positions: _ }
                | Mapping::Bits(_)
                | Mapping::Outer { event: _, pallets: _, positions: _ } => {}
            }
            Ok(Some(self))
        });
        match result {
            Ok(Some(visitor)) => DecodeAsTypeResult::Skipped(visitor),
            result => DecodeAsTypeResult::Decoded(result.map(|_| ())),
        }
    }

    fn visit_unexpected<'scale, 'resolver>(
        self,
        unexpected: visitor::Unexpected,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        self.types.checked(|| Err(DecodeError::Unexpected(unexpected).into()))
    }

    primitive!(visit_bool, bool, BooleanBuilder);
    primitive!(visit_u8, u8, UInt8Builder);
    primitive!(visit_u16, u16, UInt16Builder);
    primitive!(visit_u32, u32, UInt32Builder);
    primitive!(visit_u64, u64, UInt64Builder);
    primitive!(visit_i8, i8, Int8Builder);
    primitive!(visit_i16, i16, Int16Builder);
    primitive!(visit_i32, i32, Int32Builder);
    primitive!(visit_i64, i64, Int64Builder);

    fn visit_u128<'scale, 'resolver>(
        self,
        value: u128,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            cast::<Decimal256Builder>(self.builder).append_value(i256::from_parts(value, 0));
            Ok(())
        })
    }

    fn visit_i128<'scale, 'resolver>(
        self,
        value: i128,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            cast::<Decimal256Builder>(self.builder).append_value(i256::from_i128(value));
            Ok(())
        })
    }

    fn visit_char<'scale, 'resolver>(
        self,
        value: char,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            let builder = cast::<StringBuilder>(self.builder);
            extent(id, builder.values_slice().len(), value.len_utf8() as u64)?;
            bytes_charge(
                self.records.admit,
                builder.values_slice().len(),
                builder.values_capacity(),
                value.len_utf8(),
            )?;
            builder.append_value(value.encode_utf8(&mut [0; 4]));
            Ok(())
        })
    }

    fn visit_str<'scale, 'resolver>(
        self,
        value: &mut Str<'scale>,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            let builder = cast::<StringBuilder>(self.builder);
            extent(id, builder.values_slice().len(), value.len() as u64)?;
            let value = value.as_str()?;
            bytes_charge(
                self.records.admit,
                builder.values_slice().len(),
                builder.values_capacity(),
                value.len(),
            )?;
            builder.append_value(value);
            Ok(())
        })
    }

    fn visit_sequence<'scale, 'resolver>(
        self,
        value: &mut Sequence<'scale, 'resolver, Self::TypeResolver>,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            let length = value.remaining();
            self.items(value, id, length)
        })
    }

    fn visit_array<'scale, 'resolver>(
        self,
        value: &mut Array<'scale, 'resolver, Self::TypeResolver>,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            let length = value.remaining();
            self.items(value, id, length)
        })
    }

    fn visit_composite<'scale, 'resolver>(
        self,
        value: &mut Composite<'scale, 'resolver, Self::TypeResolver>,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            if let Mapping::Newtype(_) = self.types.schema.mapping(id) {
                let outer = self.outer;
                return item(value, Visitor { outer, ..self.member() });
            }
            self.members(value)
        })
    }

    fn visit_tuple<'scale, 'resolver>(
        self,
        value: &mut Tuple<'scale, 'resolver, Self::TypeResolver>,
        _id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| self.members(value))
    }

    fn visit_variant<'scale, 'resolver>(
        self,
        value: &mut Variant<'scale, 'resolver, Self::TypeResolver>,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            let index = value.index();
            if let Mapping::Variant { option: Some(_), variants: _, positions: _ } =
                self.types.schema.mapping(id)
                && self.outer
            {
                if index == 0 {
                    null(self.builder, self.field.data_type(), 1)?;
                    return Ok(());
                }
                return item(value.fields(), self.member());
            }
            let tagged = fields(self.field);
            let source = fields(self.source);
            let builder = cast::<StructBuilder>(self.builder);
            if let Some(position) = tagged.iter().position(|field| field.name() == source[0].name())
            {
                cast::<UInt8Builder>(builder.field_builders_mut()[position].as_mut())
                    .append_value(index);
            }
            let mut consumed = false;
            if let Some(position) = tagged.iter().position(|field| field.name() == source[1].name())
            {
                let variants = fields(&tagged[position]);
                let payloads =
                    cast::<StructBuilder>(builder.field_builders_mut()[position].as_mut());
                let rows = payloads.len();
                // reason: the upstream visitor resolved this index against the same registry.
                let Mapping::Variant { positions, variants: _, option: _ } =
                    self.types.schema.mapping(id)
                else {
                    unreachable!("variant mapping")
                };
                let original = &fields(&source[1])[positions[index as usize] as usize];
                if let Some(at) = variants.iter().position(|field| field.name() == original.name())
                {
                    let field = &variants[at];
                    let payload = &mut payloads.field_builders_mut()[at];
                    let missing = rows - payload.len();
                    if missing != 0 {
                        null(payload.as_mut(), field.data_type(), missing)?;
                    }
                    Visitor::selected(self.types, self.records, payload.as_mut(), field, original)
                        .members(value.fields())?;
                    consumed = true;
                }
                payloads.append(true);
            }
            if !consumed {
                while let Some(result) =
                    value.fields().decode_item(Values::ignore(self.types, self.records.admit))
                {
                    result?;
                }
            }
            builder.append(true);
            Ok(())
        })
    }

    fn visit_bitsequence<'scale, 'resolver>(
        self,
        value: &mut BitSequence<'scale>,
        id: u32,
    ) -> Result<Self::Value<'scale, 'resolver>, Self::Error> {
        let types = self.types;
        types.checked(|| {
            let bits = value.decode()?;
            // reason: the visitor is called only for a bit-sequence type in this schema.
            let Mapping::Bits(format) = types.schema.mapping(id) else {
                unreachable!("bit-sequence mapping")
            };
            let width = match format.store {
                BitsStoreFormat::U8 => 1,
                BitsStoreFormat::U16 => 2,
                BitsStoreFormat::U32 => 4,
                BitsStoreFormat::U64 => 8,
            };
            // reason: scale-bits ignores unused bits; Arrow cannot preserve them.
            let used = bits.len() % (width * 8);
            if used != 0 {
                let end = bits.encoded_size();
                let mut word = [0; 8];
                word[..width].copy_from_slice(&value.bytes_from_start()[end - width..end]);
                let word = u64::from_le_bytes(word);
                let padding = match format.order {
                    BitsOrderFormat::Lsb0 => word >> used,
                    BitsOrderFormat::Msb0 => word & (u64::MAX >> (64 - (width * 8 - used))),
                };
                if padding != 0 {
                    return Err(decode::DecodeError::InvalidPadding { ty: id }.into());
                }
            }

            let builder = cast::<ListBuilder<Box<dyn ArrayBuilder>>>(self.builder);
            extent(id, builder.values().len(), bits.len() as u64)?;
            admission::rows(self.records.admit, &DataType::Boolean, bits.len())?;
            for bit in bits {
                cast::<BooleanBuilder>(builder.values().as_mut())
                    .append_value(bit.map_err(DecodeError::from)?);
            }
            builder.append(true);
            Ok(())
        })
    }
}

/// Appends a byte sequence (`None`), or a byte array of the declared length, from the front of
/// `input`.
fn bytes(
    builder: &mut dyn ArrayBuilder,
    input: &mut &[u8],
    id: u32,
    declared: Option<u32>,
    admit: &mut Charge,
) -> Result<(), ReferenceError> {
    let length = match declared {
        Some(length) => length,
        None => Compact::<u32>::decode(input).map_err(DecodeError::from)?.0,
    };
    let (bytes, rest) =
        input.split_at_checked(length as usize).ok_or(DecodeError::NotEnoughInput)?;
    *input = rest;
    match declared {
        Some(1..) => cast::<FixedSizeBinaryBuilder>(builder)
            .append_value(bytes)
            .expect("a byte array column is as wide as its length"),
        Some(0) | None => {
            let builder = cast::<BinaryBuilder>(builder);
            extent(id, builder.values_slice().len(), bytes.len() as u64)?;
            bytes_charge(
                admit,
                builder.values_slice().len(),
                builder.values_capacity(),
                bytes.len(),
            )?;
            builder.append_value(bytes);
        }
    }
    Ok(())
}

/// The pallet and variant names an outer enum value's two index bytes select, each absent where
/// the metadata declares no such name.
fn variant<'a>(
    schema: &'a Schema,
    id: u32,
    encoded: &[u8],
) -> Result<(Option<&'a str>, Option<&'a str>), ReferenceError> {
    let Mapping::Outer { pallets, positions, event: _ } = schema.mapping(id) else {
        panic!("portable type {id} is not an outer enum");
    };
    let Some((_, pallet, wrapped)) = encoded
        .first()
        .and_then(|&index| positions.get(usize::from(index)))
        .and_then(|&position| pallets.get(usize::from(position)))
    else {
        return Ok((None, None));
    };
    // reason: the name needs both a wrapped pallet enum and an index byte, so either absent
    // leaves it absent.
    let name = match (wrapped, encoded.get(1)) {
        (Some(enum_id), Some(&index)) => {
            // reason: an outer enum maps with the pallet enums it wraps, and a wrapped type
            // is a variant type other than an outer enum.
            let Mapping::Variant { variants, positions: inner_positions, option: _ } =
                schema.mapping(*enum_id)
            else {
                unreachable!("wrapped pallet enum")
            };
            inner_positions
                .get(usize::from(index))
                .and_then(|&position| variants.get(usize::from(position)))
                .map(|(_, name, _)| name.as_str())
        }
        _ => None,
    };
    Ok((Some(pallet), name))
}

/// Appends one opaque value, `encoded` being exactly its bytes, to the members `field` selects: an
/// outer enum value's pallet and variant names its index bytes select (NULL where the metadata
/// declares none), the bytes, and the metadata identity they decode under.
pub(crate) fn opaque(
    builder: &mut dyn ArrayBuilder,
    field: &Field,
    schema: &Schema,
    id: u32,
    encoded: &[u8],
    admit: &mut Charge,
) -> Result<(), ReferenceError> {
    let (pallet, name) =
        if schema.recursive(id) { (None, None) } else { variant(schema, id, encoded)? };
    if field.data_type() == &DataType::Null {
        cast::<NullBuilder>(builder).append_null();
        return Ok(());
    }
    let text = |value: &mut dyn ArrayBuilder, text: Option<&str>, admit: &mut Charge| {
        let value = cast::<StringViewBuilder>(value);
        let Some(text) = text else {
            value.append_null();
            return Ok(());
        };
        // A view holds up to twelve bytes in its row; a longer name is copied to a data block.
        if text.len() <= 12 {
            value.append_value(text);
            return Ok(());
        }
        admission::vector::<u8>(admit, text.len())?;
        // The builder sizes a new block itself, so what it allocated beyond the name's bytes
        // is charged once it is known: nothing for a batch whose names all fit in their views.
        let before = value.allocated_size();
        value.append_value(text);
        let grown = value.allocated_size().saturating_sub(before);
        admission::vector::<u8>(admit, grown.saturating_sub(text.len()))
    };
    let builder = cast::<StructBuilder>(builder);
    for (member, value) in fields(field).iter().zip(builder.field_builders_mut()) {
        match member.name().as_str() {
            "pallet" => text(value.as_mut(), pallet, admit)?,
            "name" => text(value.as_mut(), name, admit)?,
            "encoded" => {
                let value = cast::<BinaryBuilder>(value.as_mut());
                extent(id, value.values_slice().len(), encoded.len() as u64)?;
                bytes_charge(
                    admit,
                    value.values_slice().len(),
                    value.values_capacity(),
                    encoded.len(),
                )?;
                value.append_value(encoded);
            }
            "metadata_identity" => {
                cast::<FixedSizeBinaryBuilder>(value.as_mut())
                    .append_value(schema.identity())
                    .expect("the identity column holds 32 bytes");
            }
            // reason: Schema maps an opaque value to these members.
            _ => unreachable!("opaque value member"),
        }
    }
    builder.append(true);
    Ok(())
}

fn extent(id: u32, current: usize, additional: u64) -> Result<(), ReferenceError> {
    let length = current as u64 + additional;
    if length > i32::MAX as u64 {
        return Err(decode::DecodeError::ColumnTooLong { ty: id, items: length }.into());
    }
    Ok(())
}

fn cast<T: ArrayBuilder>(builder: &mut dyn ArrayBuilder) -> &mut T {
    // reason: builders are created from Schema's accepted mapping and selected by that same mapping.
    builder.as_any_mut().downcast_mut().expect("accepted Arrow builder")
}

pub(crate) fn null(
    builder: &mut dyn ArrayBuilder,
    data: &DataType,
    count: usize,
) -> Result<(), ReferenceError> {
    if count == 0
        && !matches!(data, DataType::List(_) | DataType::FixedSizeList(_, _) | DataType::Struct(_))
    {
        return Ok(());
    }
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match data {
        DataType::Null => cast::<NullBuilder>(builder).append_nulls(count),
        DataType::Boolean => cast::<BooleanBuilder>(builder).append_nulls(count),
        DataType::UInt8 => cast::<UInt8Builder>(builder).append_nulls(count),
        DataType::UInt16 => cast::<UInt16Builder>(builder).append_nulls(count),
        DataType::UInt32 => cast::<UInt32Builder>(builder).append_nulls(count),
        DataType::UInt64 => cast::<UInt64Builder>(builder).append_nulls(count),
        DataType::Int8 => cast::<Int8Builder>(builder).append_nulls(count),
        DataType::Int16 => cast::<Int16Builder>(builder).append_nulls(count),
        DataType::Int32 => cast::<Int32Builder>(builder).append_nulls(count),
        DataType::Int64 => cast::<Int64Builder>(builder).append_nulls(count),
        DataType::Decimal256(_, _) => cast::<Decimal256Builder>(builder).append_nulls(count),
        DataType::Utf8 => cast::<StringBuilder>(builder).append_nulls(count),
        DataType::Utf8View => {
            let builder = cast::<StringViewBuilder>(builder);
            for _ in 0..count {
                builder.append_null();
            }
        }
        DataType::Binary => cast::<BinaryBuilder>(builder).append_nulls(count),
        DataType::FixedSizeBinary(_) => {
            cast::<FixedSizeBinaryBuilder>(builder).append_nulls(count);
        }
        DataType::List(field) => {
            let builder = cast::<ListBuilder<Box<dyn ArrayBuilder>>>(builder);
            null(builder.values().as_mut(), field.data_type(), 0)?;
            if count != 0 {
                builder.append_nulls(count);
            }
        }
        DataType::FixedSizeList(field, length) => {
            let builder = cast::<FixedSizeListBuilder<Box<dyn ArrayBuilder>>>(builder);
            let missing = (builder.len() + count) * *length as usize - builder.values().len();
            null(builder.values().as_mut(), field.data_type(), missing)?;
            for _ in 0..count {
                builder.append(false);
            }
        }
        DataType::Struct(fields) => {
            let builder = cast::<StructBuilder>(builder);
            let rows = builder.len() + count;
            for (field, builder) in fields.iter().zip(builder.field_builders_mut()) {
                let missing = rows - builder.len();
                null(builder.as_mut(), field.data_type(), missing)?;
            }
            if count != 0 {
                builder.append_nulls(count);
            }
        }
        // reason: Schema's closed SCALE mapping produces only the Arrow datatypes listed above.
        _ => unreachable!("accepted null mapping"),
    }
    Ok(())
}

/// Charges the doubling a byte builder of `capacity` makes to hold `additional` more bytes after
/// `current`, as an Arrow builder grows.
fn bytes_charge(
    admit: &mut Charge,
    current: usize,
    capacity: usize,
    additional: usize,
) -> Result<(), decode::DecodeError> {
    let Some(required) = current.checked_add(additional) else {
        return Err(decode::DecodeError::Memory(MemoryError::Overflow));
    };
    if required > capacity {
        admission::reserve(admit, admission::multiply(capacity, 2)?.max(required).max(8))?;
    }
    Ok(())
}
