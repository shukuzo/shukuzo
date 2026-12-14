//! Compiles portable declarations to SCALE trees independent of registry numbering.

use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Decode, Encode};
use scale_info::form::PortableForm;
use scale_info::{
    Field, IntoPortable as _, PortableRegistry, Type, TypeDef, TypeDefPrimitive, TypeInfo as _,
};

use crate::decode::Depth;
use crate::schema::{self, Schema, SchemaError};

/// Matches of the outer rules in one registry. Only a singleton selects a type for decoding.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Outer {
    /// The declared call types.
    pub calls: Vec<u32>,
    /// The declared event types.
    pub events: Vec<u32>,
}

impl Outer {
    /// Resolves the two outer declarations when the registry enters the node.
    pub fn read(
        metadata: &RuntimeMetadata,
        registry: &PortableRegistry,
    ) -> Result<Self, SchemaError> {
        for (position, ty) in registry.types.iter().enumerate() {
            if schema::as_index(ty.id) != position {
                return Err(SchemaError::MisplacedType { ty: ty.id, position });
            }
        }
        #[expect(clippy::wildcard_enum_match_arm, reason = "only V14 to V16 have a registry")]
        match metadata {
            RuntimeMetadata::V14(native) => {
                let mut calls = Vec::new();
                if let Some(extrinsic) = registry.resolve(native.extrinsic.ty.id) {
                    calls.extend(
                        extrinsic
                            .type_params
                            .iter()
                            .filter(|param| param.name == "Call")
                            .filter_map(|param| param.ty.map(|ty| ty.id)),
                    );
                }
                let mut pallets = Vec::new();
                for pallet in &native.pallets {
                    if let Some(event) = &pallet.event {
                        pallets.push((pallet.index, pallet.name.as_str(), event.ty.id));
                    }
                }
                let mut events = Vec::new();
                for ty in &registry.types {
                    if schema::wraps_events(&ty.ty, &pallets) {
                        events.push(ty.id);
                    }
                }
                Ok(Self { calls, events })
            }
            RuntimeMetadata::V15(native) => Ok(Self::declared(&native.outer_enums)),
            RuntimeMetadata::V16(native) => Ok(Self::declared(&native.outer_enums)),
            _ => Err(SchemaError::MissingRegistry),
        }
    }

    pub(crate) fn types(&self) -> [Option<u32>; 2] {
        [&self.calls, &self.events].map(|ids| match ids.as_slice() {
            [id] => Some(*id),
            [] | [_, _, ..] => None,
        })
    }

    fn declared(enums: &frame_metadata::v15::OuterEnums<PortableForm>) -> Self {
        Self { calls: vec![enums.call_enum_ty.id], events: vec![enums.event_enum_ty.id] }
    }
}

/// A record in declaration order. Unnamed fields are positional.
pub type Fields = Vec<(Option<String>, Tree)>;

pub use encoded::{Address, Tree};

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the parity_scale_codec::Encode enum derive writes the variant index with a cast and conversion"
)]
mod encoded {
    use super::{Arm, Fields};
    use parity_scale_codec::{Decode, Encode};
    use scale_info::TypeDefPrimitive;

    /// One declared type. References stop at recursive groups and at the runtime's outer enums.
    #[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
    pub enum Tree {
        /// A SCALE primitive.
        Primitive(TypeDefPrimitive),
        /// The linked SDK's account type.
        Account,
        /// The linked SDK's module error.
        ModuleError,
        /// A byte sequence or fixed array.
        Bytes(Option<u32>),
        /// A sequence or fixed array of the element.
        List {
            /// The length of a fixed array.
            length: Option<u32>,
            /// The element declaration.
            element: Box<Self>,
        },
        /// A tuple or composite.
        Record(Fields),
        /// The SCALE index, name and payload of each arm.
        Enum(Vec<Arm>),
        /// A validated prelude option.
        Option(Box<Self>),
        /// A compact value.
        Compact(Box<Self>),
        /// A named single-field type.
        Wrapper {
            /// The declared path.
            path: String,
            /// The wrapped declaration.
            inner: Box<Self>,
        },
        /// Bit storage and bit order.
        Bits {
            /// The storage integer.
            store: TypeDefPrimitive,
            /// The order's path.
            order: String,
        },
        /// The call arms of this runtime.
        OuterCall,
        /// The event arms of this runtime.
        OuterEvent,
        /// A type belonging to a recursive group.
        Recursive(String),
    }

    /// The account paths of a single address. Only one match selects a decoder.
    #[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
    pub enum Address {
        /// The address declares no SDK account.
        None,
        /// The one declared account and its position in this registry.
        One {
            /// The account's path in the address.
            path: String,
            /// The node the decoder reports.
            id: u32,
        },
        /// A repeated path or alternative paths, in encoding order.
        Several(Vec<String>),
    }
}

/// The SDK path used for both type recognition and account index keys.
pub fn account_path() -> scale_info::Path<PortableForm> {
    sp_core::crypto::AccountId32::type_info().path.into_portable(&mut scale_info::Registry::new())
}

fn bytes(registry: &PortableRegistry, id: u32, length: u32) -> bool {
    let Some(ty) = registry.resolve(id) else { return false };
    let TypeDef::Array(array) = &ty.type_def else { return false };
    array.len == length && byte(registry, array.type_param.id)
}

fn byte(registry: &PortableRegistry, id: u32) -> bool {
    matches!(
        registry.resolve(id).map(|ty| &ty.type_def),
        Some(TypeDef::Primitive(TypeDefPrimitive::U8))
    )
}

pub(crate) fn account(registry: &PortableRegistry, id: u32) -> bool {
    let Some(ty) = registry.resolve(id) else { return false };
    let TypeDef::Composite(record) = &ty.type_def else { return false };
    let [field] = record.fields.as_slice() else { return false };
    if field.name.is_some() || !ty.type_params.is_empty() || !bytes(registry, field.ty.id, 32) {
        return false;
    }
    let sdk = sp_core::crypto::AccountId32::type_info();
    ty.path.segments.iter().map(String::as_str).eq(sdk.path.segments)
}

fn module_error(
    registry: &PortableRegistry,
    ty: &Type<PortableForm>,
    fields: &[Field<PortableForm>],
) -> bool {
    let [index, error] = fields else { return false };
    if !byte(registry, index.ty.id) || !bytes(registry, error.ty.id, 4) {
        return false;
    }
    let sdk = sp_runtime::ModuleError::type_info();
    let TypeDef::Composite(record) = sdk.type_def else { return false };
    ty.type_params.is_empty()
        && ty.path.segments.iter().map(String::as_str).eq(sdk.path.segments)
        && fields
            .iter()
            .map(|field| field.name.as_deref())
            .eq(record.fields.iter().map(|field| field.name))
}

/// A variant of a declared enum.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Arm {
    /// The SCALE discriminant.
    pub index: u8,
    /// The runtime's spelling.
    pub name: String,
    /// The encoded payload.
    pub fields: Fields,
}

const _: () = assert!(
    size_of::<Arm>() <= size_of::<String>() + size_of::<Fields>() + size_of::<usize>(),
    "an arm holds its discriminant, name and fields",
);

impl Address {
    /// The account to report while scanning the address.
    pub fn signer(&self) -> Option<u32> {
        match self {
            Self::One { id, path: _ } => Some(*id),
            Self::None | Self::Several(_) => None,
        }
    }
}

pub(crate) struct Compiler<'schema> {
    schema: &'schema Schema,
    account: Option<u32>,
}

impl<'schema> Compiler<'schema> {
    pub(crate) fn new(schema: &'schema Schema) -> Self {
        Self { schema, account: None }
    }

    pub(crate) fn fields_tree(
        &mut self,
        fields: &[Field<PortableForm>],
        depth: Depth,
    ) -> Result<Fields, SchemaError> {
        let mut members = Vec::with_capacity(fields.len());
        for field in fields {
            members.push((field.name.clone(), self.node(field.ty.id, depth)?));
        }
        Ok(members)
    }

    pub(crate) fn node(&mut self, id: u32, depth: Depth) -> Result<Tree, SchemaError> {
        let registry = self.schema.registry();
        let Some(ty) = registry.resolve(id) else { return Err(schema::absent(id)) };
        let [call, event] = self.schema.outer;
        if Some(id) == call {
            return Ok(Tree::OuterCall);
        }
        if Some(id) == event {
            return Ok(Tree::OuterEvent);
        }
        if self.schema.recursive(id) {
            return Ok(Tree::Recursive(ty.path.to_string()));
        }
        let below = schema::deeper(id, depth)?;
        match &ty.type_def {
            TypeDef::Primitive(value) => Ok(Tree::Primitive(value.clone())),
            TypeDef::Composite(record) => {
                if self.schema.account(id) {
                    self.account = Some(id);
                    return Ok(Tree::Account);
                }
                if module_error(registry, ty, &record.fields) {
                    return Ok(Tree::ModuleError);
                }
                if let [field] = record.fields.as_slice()
                    && field.name.is_none()
                {
                    return Ok(Tree::Wrapper {
                        path: ty.path.to_string(),
                        inner: Box::new(self.node(field.ty.id, below)?),
                    });
                }
                Ok(Tree::Record(self.fields_tree(&record.fields, below)?))
            }
            TypeDef::Tuple(tuple) => {
                let mut fields = Vec::with_capacity(tuple.fields.len());
                for field in &tuple.fields {
                    fields.push((None, self.node(field.id, below)?));
                }
                Ok(Tree::Record(fields))
            }
            TypeDef::Variant(value) => {
                if ty.path.segments == ["Option"] {
                    let inner = schema::option(id, value)?;
                    return Ok(Tree::Option(Box::new(self.node(inner, below)?)));
                }
                let mut arms = Vec::with_capacity(value.variants.len());
                for arm in &value.variants {
                    arms.push(Arm {
                        index: arm.index,
                        name: arm.name.clone(),
                        fields: self.fields_tree(&arm.fields, below)?,
                    });
                }
                arms.sort_unstable_by_key(|arm| arm.index);
                Ok(Tree::Enum(arms))
            }
            TypeDef::Sequence(value) => self.list_tree(value.type_param.id, None, below),
            TypeDef::Array(value) => self.list_tree(value.type_param.id, Some(value.len), below),
            TypeDef::Compact(value) => {
                Ok(Tree::Compact(Box::new(self.node(value.type_param.id, below)?)))
            }
            TypeDef::BitSequence(value) => bits(registry, id, value),
        }
    }

    pub(crate) fn address(mut self, id: u32) -> Result<(Tree, Address), SchemaError> {
        let tree = self.node(id, schema::COLUMN)?;
        let account = tree.address(self.account);
        Ok((tree, account))
    }

    fn list_tree(
        &mut self,
        id: u32,
        length: Option<u32>,
        depth: Depth,
    ) -> Result<Tree, SchemaError> {
        if schema::is_bytes(self.schema.registry(), id)? {
            return Ok(Tree::Bytes(length));
        }
        Ok(Tree::List { length, element: Box::new(self.node(id, depth)?) })
    }
}

#[derive(Clone, Copy)]
enum Cardinality {
    Single,
    Repeated,
}

impl Tree {
    /// The paths that reach an account in the declared address, in encoding order.
    fn address(&self, account: Option<u32>) -> Address {
        let Some(id) = account else { return Address::None };
        let mut found = Vec::new();
        let mut repeated = false;
        let mut pending = vec![(self, String::from("address"), Cardinality::Single)];
        // Bound: each node of the finite declaration is visited once.
        while let Some((node, path, cardinality)) = pending.pop() {
            match node {
                Self::Account => {
                    found.push(path);
                    repeated |= matches!(cardinality, Cardinality::Repeated);
                }
                Self::Record(fields) => places(fields, &path, cardinality, &mut pending),
                Self::Enum(arms) => {
                    for Arm { index: _, name, fields } in arms.iter().rev() {
                        places(fields, &format!("{path}.{name}"), cardinality, &mut pending);
                    }
                }
                Self::Option(inner) | Self::Wrapper { inner, path: _ } | Self::Compact(inner) => {
                    pending.push((inner, path, cardinality));
                }
                Self::List { length: _, element } => {
                    pending.push((element, format!("{path}[]"), Cardinality::Repeated));
                }
                Self::Primitive(_)
                | Self::Bytes(_)
                | Self::Recursive(_)
                | Self::ModuleError
                | Self::Bits { store: _, order: _ }
                | Self::OuterCall
                | Self::OuterEvent => {}
            }
        }
        match found.as_mut_slice() {
            [path] if !repeated => Address::One { path: core::mem::take(path), id },
            _ => Address::Several(found),
        }
    }

    /// Whether this value is a list of records holding the runtime's event.
    pub fn event_records(&self) -> bool {
        let Self::List { length: None, element } = self else { return false };
        let Self::Record(fields) = element.as_ref() else { return false };
        fields.iter().any(|(_, field)| matches!(field, Self::OuterEvent))
    }
}

fn places<'tree>(
    fields: &'tree Fields,
    path: &str,
    cardinality: Cardinality,
    pending: &mut Vec<(&'tree Tree, String, Cardinality)>,
) {
    for (position, (name, field)) in fields.iter().enumerate().rev() {
        let member = match name {
            Some(name) => format!("{path}.{name}"),
            None if fields.len() == 1 => String::from(path),
            None => format!("{path}._{position}"),
        };
        pending.push((field, member, cardinality));
    }
}

fn bits(
    registry: &PortableRegistry,
    id: u32,
    value: &scale_info::TypeDefBitSequence<PortableForm>,
) -> Result<Tree, SchemaError> {
    let _ = scale_type_resolver::portable_registry::bits_from_metadata(value, registry)
        .map_err(|source| SchemaError::InvalidBitSequence { ty: id, source })?;
    let Some(store) = registry.resolve(value.bit_store_type.id) else {
        return Err(schema::absent(value.bit_store_type.id));
    };
    let TypeDef::Primitive(store) = &store.type_def else { unreachable!("validated bit storage") };
    let Some(order) = registry.resolve(value.bit_order_type.id) else {
        return Err(schema::absent(value.bit_order_type.id));
    };
    Ok(Tree::Bits { store: store.clone(), order: format!("{}", order.path) })
}
