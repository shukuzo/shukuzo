//! Compiles portable declarations to SCALE trees independent of registry numbering.

#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the parity_scale_codec::Encode enum derive writes the variant index with a cast and conversion"
)]

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Decode, Encode, Input, Output};
use petgraph::graph::{DiGraph, NodeIndex};
use scale_bits::scale::format::{Format, OrderFormat, StoreFormat};
use scale_info::form::PortableForm;
use scale_info::{
    Field, IntoPortable as _, Path, PortableRegistry, Type, TypeDef, TypeDefPrimitive,
    TypeInfo as _,
};
use shukuzo_kernel::limits::Depth;

use crate::schema::{self, SchemaError};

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

/// A declaration with its finite definitions in first-use order.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Wire<T> {
    /// The roots in declaration order.
    pub root: T,
    /// The body of each local recursive reference.
    pub definitions: Vec<Tree>,
}

/// The validated SCALE bit layout. Its code is the store byte count and the order bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bits(pub Format);

impl Encode for Bits {
    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        let bytes = match self.0.store {
            StoreFormat::U8 => 1_u8,
            StoreFormat::U16 => 2,
            StoreFormat::U32 => 4,
            StoreFormat::U64 => 8,
        };
        (bytes, self.0.order == OrderFormat::Msb0).encode_to(dest);
    }
}

impl Decode for Bits {
    fn decode<T: Input>(input: &mut T) -> Result<Self, parity_scale_codec::Error> {
        let (bytes, high) = <(u8, bool)>::decode(input)?;
        let store = match bytes {
            1 => StoreFormat::U8,
            2 => StoreFormat::U16,
            4 => StoreFormat::U32,
            8 => StoreFormat::U64,
            _ => return Err("invalid bit store width".into()),
        };
        let order = if high { OrderFormat::Msb0 } else { OrderFormat::Lsb0 };
        Ok(Self(Format::new(store, order)))
    }
}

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
    /// A record or enum with a declared path.
    Named {
        /// Every segment, including the module.
        path: Path<PortableForm>,
        /// The record or enum body.
        inner: Box<Self>,
    },
    /// A named single-field type.
    Wrapper {
        /// The declared path.
        path: Path<PortableForm>,
        /// The wrapped declaration.
        inner: Box<Self>,
    },
    /// Bit storage and bit order.
    Bits(Bits),
    /// The call arms of this runtime.
    OuterCall,
    /// The event arms of this runtime.
    OuterEvent,
    /// The zero-based position of a recursive type in this declaration's definitions.
    Recursive(u32),
}

const _: () = assert!(size_of::<Tree>() == 40, "a declaration holds its tag, path and child");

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

/// The SDK path used for both type recognition and account index keys.
pub fn account_path() -> Path<PortableForm> {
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

/// One runtime's portable metadata, outer-enum selection, and recursive type set.
#[derive(Debug)]
pub struct Runtime<'meta> {
    metadata: &'meta RuntimeMetadata,
    registry: &'meta PortableRegistry,
    outer: [Option<u32>; 2],
    recursive: Box<[bool]>,
}

impl<'meta> Runtime<'meta> {
    /// Prepares a runtime using the outer enums already resolved at admission.
    pub fn try_new(
        metadata: &'meta RuntimeMetadata,
        selected: &Outer,
    ) -> Result<Self, SchemaError> {
        let registry = schema::registry(metadata).ok_or(SchemaError::MissingRegistry)?;
        let outer = selected.types();
        let mut graph = DiGraph::<(), (), usize>::with_capacity(registry.types.len(), 0);
        for _ in &registry.types {
            let _ = graph.add_node(());
        }
        let mut children = Vec::new();
        for (id, ty) in registry.types.iter().enumerate() {
            // An outer enum's value is opaque, so a call nesting calls is no recursion.
            if outer.contains(&Some(ty.id)) {
                continue;
            }
            schema::targets(&ty.ty, &mut children);
            for &target in &children {
                let target = schema::as_index(target);
                if target < registry.types.len() {
                    let _ = graph.add_edge(NodeIndex::new(id), NodeIndex::new(target), ());
                }
            }
        }
        let mut recursive = vec![false; registry.types.len()];
        for component in petgraph::algo::kosaraju_scc(&graph) {
            if let [node] = component[..]
                && !graph.contains_edge(node, node)
            {
                continue;
            }
            for node in component {
                let slot =
                    recursive.get_mut(node.index()).expect("a graph node is a registry type");
                *slot = true;
            }
        }
        Ok(Self { metadata, registry, outer, recursive: recursive.into_boxed_slice() })
    }

    /// Resolves outer enums and prepares the runtime from its metadata.
    pub fn read(metadata: &'meta RuntimeMetadata) -> Result<Self, SchemaError> {
        let registry = schema::registry(metadata).ok_or(SchemaError::MissingRegistry)?;
        let outer = Outer::read(metadata, registry)?;
        Self::try_new(metadata, &outer)
    }

    /// The runtime's metadata.
    pub const fn metadata(&self) -> &'meta RuntimeMetadata {
        self.metadata
    }

    /// The portable type registry.
    pub const fn registry(&self) -> &'meta PortableRegistry {
        self.registry
    }

    /// The resolved outer call and outer event type ids.
    pub const fn outer(&self) -> [Option<u32>; 2] {
        self.outer
    }

    /// The SDK account types in this registry.
    pub fn accounts(&self) -> Vec<u32> {
        self.registry
            .types
            .iter()
            .filter(|ty| account(self.registry, ty.id))
            .map(|ty| ty.id)
            .collect()
    }

    /// Compiles a declaration root into a registry-independent tree.
    pub fn tree(&self, id: u32) -> Result<Wire<Tree>, SchemaError> {
        let mut compiler = Compiler::new(self);
        let tree = compiler.tree(id)?;
        compiler.finish(tree)
    }

    /// Compiles a designated outer type itself, keeping nested occurrences symbolic.
    pub fn outer_tree(&self, id: u32) -> Result<Wire<Tree>, SchemaError> {
        let mut compiler = Compiler::new(self);
        let tree = compiler.definition(id)?;
        compiler.finish(tree)
    }

    /// Compiles one pallet arm's payload.
    pub fn payload_tree(
        &self,
        id: u32,
        fields: &[Field<PortableForm>],
    ) -> Result<Wire<Fields>, SchemaError> {
        let mut compiler = Compiler::new(self);
        let payload = compiler.fields_tree(id, fields, schema::COLUMN)?;
        compiler.finish(payload)
    }

    /// Keeps the account node of the address itself, independently of unrelated registry ids.
    pub fn address(&self, id: u32) -> Result<Address, SchemaError> {
        let (_, address) = Compiler::new(self).address(id)?;
        Ok(address)
    }

    /// Whether `id` belongs to a recursive type group.
    fn recursive(&self, id: u32) -> bool {
        self.recursive
            .get(schema::as_index(id))
            .copied()
            .expect("a portable type is in the registry")
    }
}

/// Compiles the roots of one declaration with a single directory of recursive types.
#[derive(Debug)]
pub struct Compiler<'runtime> {
    runtime: &'runtime Runtime<'runtime>,
    account: Option<u32>,
    positions: BTreeMap<u32, u32>,
    pending: Vec<u32>,
}

impl<'runtime> Compiler<'runtime> {
    /// Starts a declaration in this runtime.
    pub fn new(runtime: &'runtime Runtime<'runtime>) -> Self {
        Self { runtime, account: None, positions: BTreeMap::new(), pending: Vec::new() }
    }

    /// Compiles one root in the declaration.
    pub fn tree(&mut self, id: u32) -> Result<Tree, SchemaError> {
        self.node(id, schema::COLUMN)
    }

    /// Compiles the address before the signature and the extension roots.
    pub fn address(&mut self, id: u32) -> Result<(Tree, Address), SchemaError> {
        let tree = self.node(id, schema::COLUMN)?;
        let account = tree.address(self.account);
        Ok((tree, account))
    }

    pub(crate) fn fields_tree(
        &mut self,
        id: u32,
        fields: &[Field<PortableForm>],
        depth: Depth,
    ) -> Result<Fields, SchemaError> {
        fields_named(id, fields)?;
        let mut members = Vec::with_capacity(fields.len());
        for field in fields {
            members.push((field.name.clone(), self.node(field.ty.id, depth)?));
        }
        Ok(members)
    }

    pub(crate) fn definition(&mut self, id: u32) -> Result<Tree, SchemaError> {
        let Some(ty) = self.runtime.registry().resolve(id) else { return Err(schema::absent(id)) };
        self.body(id, ty, schema::COLUMN)
    }

    /// Closes cycles after compiling the roots. A back edge always names an existing slot.
    pub fn finish<T>(mut self, root: T) -> Result<Wire<T>, SchemaError> {
        let mut definitions = Vec::with_capacity(self.pending.len());
        // Bound: consume one distinct registry id until none remain or a definition fails.
        while let Some(&id) = self.pending.get(definitions.len()) {
            definitions.push(self.definition(id)?);
        }
        Ok(Wire { root, definitions })
    }

    fn node(&mut self, id: u32, depth: Depth) -> Result<Tree, SchemaError> {
        let Some(ty) = self.runtime.registry().resolve(id) else { return Err(schema::absent(id)) };
        let [call, event] = self.runtime.outer;
        if Some(id) == call {
            return Ok(Tree::OuterCall);
        }
        if Some(id) == event {
            return Ok(Tree::OuterEvent);
        }
        if self.runtime.recursive(id) {
            let at = self.positions.entry(id).or_insert_with(|| {
                let position =
                    u32::try_from(self.pending.len()).expect("one slot per portable type");
                self.pending.push(id);
                position
            });
            return Ok(Tree::Recursive(*at));
        }
        self.body(id, ty, depth)
    }

    fn body(
        &mut self,
        id: u32,
        ty: &Type<PortableForm>,
        depth: Depth,
    ) -> Result<Tree, SchemaError> {
        let registry = self.runtime.registry();
        let below = schema::deeper(id, depth)?;
        match &ty.type_def {
            TypeDef::Primitive(value) => Ok(Tree::Primitive(value.clone())),
            TypeDef::Composite(record) => {
                if account(registry, id) {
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
                        path: ty.path.clone(),
                        inner: Box::new(self.node(field.ty.id, below)?),
                    });
                }
                Ok(named(&ty.path, Tree::Record(self.fields_tree(id, &record.fields, below)?)))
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
                for arm in variants(id, value)? {
                    arms.push(Arm {
                        index: arm.index,
                        name: arm.name.clone(),
                        fields: self.fields_tree(id, &arm.fields, below)?,
                    });
                }
                arms.sort_unstable_by_key(|arm| arm.index);
                Ok(named(&ty.path, Tree::Enum(arms)))
            }
            TypeDef::Sequence(value) => self.list_tree(value.type_param.id, None, below),
            TypeDef::Array(value) => {
                if i32::try_from(value.len).is_err() {
                    return Err(SchemaError::ArrayTooLong { ty: id });
                }
                self.list_tree(value.type_param.id, Some(value.len), below)
            }
            TypeDef::Compact(value) => {
                Ok(Tree::Compact(Box::new(self.node(value.type_param.id, below)?)))
            }
            TypeDef::BitSequence(value) => Ok(Tree::Bits(Bits(bits(registry, id, value)?))),
        }
    }

    fn list_tree(
        &mut self,
        id: u32,
        length: Option<u32>,
        depth: Depth,
    ) -> Result<Tree, SchemaError> {
        if schema::is_bytes(self.runtime.registry(), id)? {
            return Ok(Tree::Bytes(length));
        }
        Ok(Tree::List { length, element: Box::new(self.node(id, depth)?) })
    }
}

/// The variants of a declared enum, including the validated prelude option.
#[derive(Debug, Clone, Copy)]
pub enum Variants<'tree> {
    /// Explicitly named and numbered arms.
    Enum(&'tree [Arm]),
    /// The payload of Some.
    Option(&'tree Tree),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Payload<'tree> {
    Unit,
    Single(&'tree Tree),
    Record(&'tree Fields),
}

/// A declared discriminant, label and payload in wire order.
#[derive(Debug, Clone, Copy)]
pub struct Choice<'tree> {
    index: u8,
    name: &'tree str,
    payload: Payload<'tree>,
}

impl<'tree> Choice<'tree> {
    /// The encoded tag.
    pub const fn index(&self) -> u8 {
        self.index
    }

    /// The declared arm name.
    pub const fn name(&self) -> &'tree str {
        self.name
    }

    pub(crate) const fn payload(&self) -> Payload<'tree> {
        self.payload
    }
}

/// The remaining arms of a declared enum in wire order.
#[derive(Debug, Clone)]
pub struct Choices<'tree> {
    /// The declaration that supplies the arm payloads.
    variants: Variants<'tree>,
    /// Positions still to visit in the declaration.
    positions: core::ops::Range<usize>,
}

impl<'tree> Iterator for Choices<'tree> {
    type Item = Choice<'tree>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(self.variants.choice(self.positions.next()?))
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        Some(self.variants.choice(self.positions.nth(n)?))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.positions.size_hint()
    }
}

impl ExactSizeIterator for Choices<'_> {}

impl<'tree> Variants<'tree> {
    /// The same arm order used by the variant walk and its dispatch table.
    pub fn choices(self) -> Choices<'tree> {
        let count = match self {
            Self::Enum(arms) => arms.len(),
            Self::Option(_) => 2,
        };
        Choices { variants: self, positions: 0..count }
    }

    fn choice(self, position: usize) -> Choice<'tree> {
        match self {
            Self::Enum(arms) => {
                let arm = arms.get(position).expect("one position per arm");
                Choice { index: arm.index, name: &arm.name, payload: Payload::of(arm) }
            }
            Self::Option(_) if position == 0 => {
                Choice { index: 0, name: "None", payload: Payload::Unit }
            }
            Self::Option(inner) => {
                Choice { index: 1, name: "Some", payload: Payload::Single(inner) }
            }
        }
    }

    fn of(tree: &'tree Tree) -> Option<Self> {
        match tree.body() {
            Tree::Enum(arms) => Some(Self::Enum(arms)),
            Tree::Option(inner) => Some(Self::Option(inner)),
            Tree::Primitive(_)
            | Tree::Account
            | Tree::ModuleError
            | Tree::Bytes(_)
            | Tree::List { length: _, element: _ }
            | Tree::Record(_)
            | Tree::Compact(_)
            | Tree::Named { path: _, inner: _ }
            | Tree::Wrapper { path: _, inner: _ }
            | Tree::Bits(_)
            | Tree::OuterCall
            | Tree::OuterEvent
            | Tree::Recursive(_) => None,
        }
    }
}

impl<'tree> Payload<'tree> {
    fn of(arm: &'tree Arm) -> Self {
        match arm.fields.as_slice() {
            [] => Self::Unit,
            [(None, inner)] => Self::Single(inner),
            [_, ..] => Self::Record(&arm.fields),
        }
    }
}

impl Wire<Tree> {
    /// The designated outer enum's own arms.
    pub fn pallets(&self) -> Option<Variants<'_>> {
        Variants::of(&self.root)
    }

    /// The wrapped enum only when the outer arm has one direct variant field.
    pub fn wrapped<'wire>(&'wire self, pallet: &Choice<'wire>) -> Option<Variants<'wire>> {
        let Payload::Single(field) = pallet.payload else { return None };
        let field = if let Tree::Recursive(slot) = field {
            self.definitions.get(schema::as_index(*slot))?
        } else {
            field
        };
        Variants::of(field)
    }
}

#[derive(Clone, Copy)]
enum Cardinality {
    Single,
    Repeated,
}

fn named(path: &Path<PortableForm>, tree: Tree) -> Tree {
    if path.segments.is_empty() {
        tree
    } else {
        Tree::Named { path: path.clone(), inner: Box::new(tree) }
    }
}

impl Tree {
    /// The structural declaration, retaining single-field wrappers.
    pub fn body(&self) -> &Self {
        if let Self::Named { inner, path: _ } = self { inner } else { self }
    }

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
                Self::Option(inner)
                | Self::Named { inner, path: _ }
                | Self::Wrapper { inner, path: _ }
                | Self::Compact(inner) => {
                    pending.push((inner, path, cardinality));
                }
                Self::List { length: _, element } => {
                    pending.push((element, format!("{path}[]"), Cardinality::Repeated));
                }
                Self::Primitive(_)
                | Self::Bytes(_)
                | Self::Recursive(_)
                | Self::ModuleError
                | Self::Bits(_)
                | Self::OuterCall
                | Self::OuterEvent => {}
            }
        }
        match found.as_mut_slice() {
            [path] if !repeated => Address::One { path: core::mem::take(path), id },
            _ => Address::Several(found),
        }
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

/// An enum's arms in declaration order. Both the index and the public name must select one arm.
pub fn variants(
    id: u32,
    value: &scale_info::TypeDefVariant<PortableForm>,
) -> Result<&[scale_info::Variant<PortableForm>], SchemaError> {
    let mut names = BTreeSet::new();
    let mut indices = BTreeSet::new();
    for variant in &value.variants {
        if !names.insert(&variant.name) || !indices.insert(variant.index) {
            return Err(SchemaError::DuplicateVariant { ty: id, index: variant.index });
        }
    }
    Ok(&value.variants)
}

pub(crate) fn fields_named(id: u32, fields: &[Field<PortableForm>]) -> Result<(), SchemaError> {
    let mut names = BTreeSet::new();
    for (index, field) in fields.iter().enumerate() {
        let name = match &field.name {
            Some(name) => Cow::Borrowed(name.as_str()),
            None => Cow::Owned(format!("_{index}")),
        };
        if !names.insert(name) {
            return Err(SchemaError::DuplicateField { ty: id, index });
        }
    }
    Ok(())
}

pub(crate) fn bits(
    registry: &PortableRegistry,
    id: u32,
    value: &scale_info::TypeDefBitSequence<PortableForm>,
) -> Result<Format, SchemaError> {
    let (order, store) =
        scale_type_resolver::portable_registry::bits_from_metadata(value, registry)
            .map_err(|source| SchemaError::InvalidBitSequence { ty: id, source })?;
    Ok(Format::new(store, order))
}
