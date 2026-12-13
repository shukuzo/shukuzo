//! Maps portable types in runtime metadata to Arrow schemas.

use core::{error, fmt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{self, Arc};

use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use frame_decode::storage::{StorageHasher, StorageInfo};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parking_lot::Mutex;
use petgraph::graph::{DiGraph, NodeIndex};
use scale_bits::scale::format::Format;
use scale_info::form::PortableForm;
use scale_info::{PortableRegistry, Type, TypeDef, TypeDefPrimitive, TypeInfo as _};
use scale_type_resolver::portable_registry;

use crate::decode::program::{CompileError, Program};
use crate::decode::{DecodeError, Depth};
use crate::error::ErrorKind;
use crate::memory::{Budget, Charge, MemoryError};

pub mod alignment;

/// Arrow field metadata key for a portable type's path.
pub(crate) const TYPE_PATH: &str = "scale_path";

/// Field metadata identifying a value decoded from an `AccountId32` declaration.
pub const ACCOUNT: &str = "shukuzo.account";

/// Reasons runtime metadata gives no schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaError {
    /// A portable array is longer than an Arrow list addresses.
    ArrayTooLong {
        /// The portable array type.
        ty: u32,
    },
    /// Two roots share a column name.
    DuplicateColumn {
        /// Position of the second root among the roots.
        index: usize,
    },
    /// Two fields of a portable type share a name.
    DuplicateField {
        /// The portable type.
        ty: u32,
        /// Position of the second field among the type's fields.
        index: usize,
    },
    /// Two variants of a portable enum share a name or an index.
    DuplicateVariant {
        /// The portable enum type.
        ty: u32,
        /// Index byte of the second variant.
        index: u8,
    },
    /// A bit sequence names store or order types the decoder does not read; the inner error
    /// says which.
    InvalidBitSequence {
        /// The bit sequence type.
        ty: u32,
        /// What the registry declares wrongly.
        source: portable_registry::Error,
    },
    /// A compact type wraps neither unit nor an unsigned integer through single fields.
    InvalidCompact {
        /// The compact type.
        ty: u32,
    },
    /// A type named `Option` differs from the `None`/`Some` encoding.
    InvalidOption {
        /// The portable `Option` type.
        ty: u32,
    },
    /// The metadata version has no portable registry.
    MissingRegistry,
    /// An Arrow field would nest deeper than `MAX_DEPTH`.
    NestingTooDeep {
        /// The portable type met beyond the bound.
        ty: u32,
    },
    /// A column position is outside the schema's roots.
    UnknownColumn,
    /// A portable type is absent from the registry.
    UnknownType {
        /// The absent type id.
        ty: u32,
    },
}

impl SchemaError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::ArrayTooLong { ty: _ } | Self::NestingTooDeep { ty: _ } => ErrorKind::Exhausted,
            Self::DuplicateColumn { index: _ }
            | Self::DuplicateField { ty: _, index: _ }
            | Self::DuplicateVariant { ty: _, index: _ }
            | Self::InvalidBitSequence { ty: _, source: _ }
            | Self::InvalidCompact { ty: _ }
            | Self::InvalidOption { ty: _ }
            | Self::MissingRegistry
            | Self::UnknownColumn
            | Self::UnknownType { ty: _ } => ErrorKind::Source,
        }
    }
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ArrayTooLong { ty } => {
                write!(f, "portable array {ty} is longer than Arrow's i32 length")
            }
            Self::DuplicateColumn { index } => write!(f, "root {index} repeats a column name"),
            Self::DuplicateField { ty, index } => {
                write!(f, "field {index} of portable type {ty} repeats a field name")
            }
            Self::DuplicateVariant { ty, index } => {
                write!(f, "portable enum {ty} has a duplicate variant name or index {index}")
            }
            Self::InvalidBitSequence { ty, source: _ } => {
                write!(f, "bit sequence {ty} has store or order types that are not read")
            }
            Self::InvalidCompact { ty } => write!(
                f,
                "compact type {ty} does not contain unit or an unsigned integer through single fields"
            ),
            Self::InvalidOption { ty } => {
                write!(f, "portable Option {ty} differs from the declared None/Some encoding")
            }
            Self::MissingRegistry => f.write_str("metadata has no portable registry"),
            Self::NestingTooDeep { ty } => write!(
                f,
                "Arrow field for portable type {ty} exceeds the accepted nesting depth of {}",
                crate::scale::MAX_DEPTH
            ),
            Self::UnknownColumn => f.write_str("column is outside the schema's roots"),
            Self::UnknownType { ty } => write!(f, "portable type {ty} is absent"),
        }
    }
}

impl error::Error for SchemaError {}

/// Preserve the declared field while requesting native Arrow view values.
pub fn view(field: &Field) -> Field {
    viewed(field, Depth::ROOT)
}

fn viewed(field: &Field, depth: Depth) -> Field {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    let data_type = match field.data_type() {
        DataType::Binary => DataType::BinaryView,
        DataType::Utf8 => DataType::Utf8View,
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|child| Arc::new(viewed(child, below))).collect())
        }
        DataType::List(field) => DataType::List(Arc::new(viewed(field, below))),
        DataType::FixedSizeList(field, length) => {
            DataType::FixedSizeList(Arc::new(viewed(field, below)), *length)
        }
        data_type => data_type.clone(),
    };
    field.clone().with_data_type(data_type)
}

/// The portable registry of V14 to V16 metadata.
pub fn registry(metadata: &RuntimeMetadata) -> Option<&PortableRegistry> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match metadata {
        RuntimeMetadata::V14(metadata) => Some(&metadata.types),
        RuntimeMetadata::V15(metadata) => Some(&metadata.types),
        RuntimeMetadata::V16(metadata) => Some(&metadata.types),
        _ => None,
    }
}

/// Member names and portable types; an unnamed member is `_{index}`.
type Members = Vec<(String, u32)>;

/// The number of values a variant index byte takes.
const INDEX_COUNT: usize = 256;

/// The length of the identity that names a metadata in every opaque value, in bytes.
pub(crate) const IDENTITY_BYTES: usize = 32;

/// Which of the two outer enums of the metadata a lookup reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OuterEnum {
    /// The call enum.
    Call,
    /// The event enum.
    Event,
}

/// Where a projected field stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// A member of a struct, a variant or a list.
    Member,
    /// A root of the schema.
    Root,
}

/// How `Schema::try_new` maps one accepted portable type to Arrow and back to SCALE.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Mapping {
    Primitive(TypeDefPrimitive),
    /// `Compact` over `target`; `unit` where the target is a unit through single fields, which
    /// the codec encodes as nothing.
    Compact {
        target: u32,
        unit: bool,
    },
    /// An empty composite or tuple, mapped to `true`.
    Unit,
    /// A composite with one unnamed field, mapped as that field.
    Newtype(u32),
    Struct(Members),
    /// A `u8` sequence (`None`) or `u8` array of its length, with the element's portable type.
    Bytes {
        element: u32,
        length: Option<u32>,
    },
    /// Another sequence (`None`) or array of its length.
    List {
        element: u32,
        length: Option<u32>,
    },
    /// Variants in index order; `option` is the payload of a prelude Option's `Some`, mapped as a
    /// nullable payload at a root.
    Variant {
        variants: Vec<(u8, String, Members)>,
        option: Option<u32>,
        positions: Box<[u16; INDEX_COUNT]>,
    },
    Bits(Format),
    /// The runtime's call enum (`event` false) or event enum: each variant is one pallet, listed
    /// as its index, its name and the pallet enum it wraps, where it wraps exactly one. Its values
    /// are opaque, so its contents take no part in Arrow fields, recursion or compatibility.
    Outer {
        event: bool,
        pallets: Vec<(u8, String, Option<u32>)>,
        positions: Box<[u16; INDEX_COUNT]>,
    },
}

/// The finite Arrow fields bound to their validated portable registry roots.
///
#[derive(Debug, Clone)]
pub struct Schema {
    metadata: Arc<RuntimeMetadataPrefixed>,
    identity: [u8; IDENTITY_BYTES],
    /// The call enum and the event enum, where the metadata declares them.
    outer: [Option<u32>; 2],
    mappings: Arc<[Slot<Mapping, SchemaError>]>,
    local: Option<Arc<LocalMappings>>,
    /// Whether each type belongs to a recursive group: its values are opaque.
    recursive: Arc<[bool]>,
    columns: Vec<(u32, FieldRef)>,
    programs: Arc<Programs>,
}

/// A storage declaration that [`Schema::storage`] selected.
#[derive(Debug)]
pub struct SelectedStorage {
    /// The schema of the declaration's keys and value.
    pub schema: Schema,
    /// The declaration's key hashers, in key order.
    pub hashers: Vec<StorageHasher>,
}

impl Schema {
    /// The schema of the named portable `roots` of `metadata`, which needs a portable registry.
    /// `identity` names the metadata in every opaque value; the caller derives it from the
    /// metadata's bytes, which this schema never encodes again. A type that belongs to a
    /// recursive group is opaque wherever it is referenced, as the outer enums are, so no Arrow
    /// field recurs.
    pub fn try_new(
        metadata: Arc<RuntimeMetadataPrefixed>,
        identity: &[u8; IDENTITY_BYTES],
        roots: &[(&str, u32)],
    ) -> Result<Self, SchemaError> {
        let Some(registry) = registry(&metadata.1) else {
            return Err(SchemaError::MissingRegistry);
        };
        let outer = outer(&metadata.1, registry);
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
            targets(&ty.ty, &mut children);
            for &target in &children {
                let target = as_index(target);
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
        let mappings = slots(registry.types.len());
        Self {
            metadata,
            identity: *identity,
            outer,
            mappings,
            local: None,
            recursive: Arc::from(recursive),
            columns: Vec::new(),
            programs: Arc::new(Programs::new(0, None)),
        }
        .select(roots)
    }

    /// Select roots while sharing the runtime's derived portable mappings and recursive groups.
    /// Only declarations reachable from these roots are validated.
    pub fn select(&self, roots: &[(&str, u32)]) -> Result<Self, SchemaError> {
        let mut names = BTreeSet::new();
        for (index, &(name, _)) in roots.iter().enumerate() {
            if !names.insert(name) {
                return Err(SchemaError::DuplicateColumn { index });
            }
        }
        let registry = self.registry();
        let reached = reachable(registry, roots)?;
        for (id, ty) in reached {
            let slot =
                self.mappings.get(as_index(id)).expect("a reachable type is in the registry");
            let _ = slot.filled(|| mapping(registry, &self.recursive, self.outer, id, ty))?;
        }
        let types = Types { schema: self, registry };
        let mut columns = Vec::new();
        for &(name, id) in roots {
            let depth = deeper(id, COLUMN)?;
            columns.push((id, Arc::new(types.projected(id, name, Place::Root, depth)?)));
        }
        let programs = Arc::new(Programs::new(columns.len(), None));
        Ok(Self {
            metadata: Arc::clone(&self.metadata),
            identity: self.identity,
            outer: self.outer,
            mappings: Arc::clone(&self.mappings),
            local: self.local.clone(),
            recursive: Arc::clone(&self.recursive),
            columns,
            programs,
        })
    }

    /// Whether another clone or root selection shares this runtime's dense mapping owner.
    pub fn is_shared(&self) -> bool {
        Arc::strong_count(&self.mappings) > 1
    }

    /// The portable registry of the schema's metadata.
    // plainstyle-allow(recursion-limit): this calls the free function `registry`, not itself.
    pub fn registry(&self) -> &PortableRegistry {
        // reason: the schema requires metadata containing a portable registry.
        registry(&self.metadata.1).expect("accepted metadata has a portable registry")
    }

    pub(crate) fn wide_limbs(&self, id: u32) -> Option<u32> {
        let registry = self.registry();
        unsigned_256(registry, registry.resolve(id)?)
    }

    pub(crate) fn mapping(&self, id: u32) -> &Mapping {
        // reason: the schema maps every root and every type it reaches. Decoding and encoding
        // visit no other type.
        self.mapped(id).expect("every reached portable type is mapped")
    }

    /// Whether `id` is the linked SDK's `AccountId32`: a newtype of 32 bytes at its path, with no
    /// type parameters.
    pub(crate) fn account(&self, id: u32) -> bool {
        let Mapping::Newtype(target) = self.mapping(id) else { return false };
        let Mapping::Bytes { element: _, length: Some(32) } = self.mapping(*target) else {
            return false;
        };
        let Some(ty) = self.registry().resolve(id) else { return false };
        let sdk = sp_core::crypto::AccountId32::type_info();
        ty.type_params.is_empty()
            && ty.path.segments.iter().map(String::as_str).eq(sdk.path.segments)
    }

    /// Each root's portable type and Arrow field, in root order.
    pub fn columns(&self) -> &[(u32, FieldRef)] {
        &self.columns
    }

    /// The root at `column`, or an error naming the schema's extent.
    pub(crate) fn column(&self, column: usize) -> Result<&(u32, FieldRef), SchemaError> {
        let Some(root) = self.columns.get(column) else { return Err(SchemaError::UnknownColumn) };
        Ok(root)
    }

    /// Selects one root under the supplied budget. Its fields and cold programs belong to this
    /// selection. Mappings warmed in the source are shared. Missing mappings belong to the
    /// selection, leaving the source's shared memo alone.
    pub fn select_charged(
        &self,
        name: &str,
        id: u32,
        charge: &mut Charge,
    ) -> Result<Self, alignment::AlignmentError> {
        let registry = self.registry();
        let mut workspace = charge.split(0);
        workspace.grow(reachability_bytes(registry)?)?;
        let reachable = reachable(registry, &[(name, id)])?;

        let mut local_charge = charge.split(0);
        let mut entries = BTreeMap::new();
        for (reached_id, ty) in reachable {
            if self.mapped(reached_id).is_some() {
                continue;
            }
            let mut build = charge.split(0);
            build.grow(mapping_build_bytes(ty)?)?;
            let mapped = mapping(registry, &self.recursive, self.outer, reached_id, ty)?;
            // Each entry needs index storage and, on a split, room alongside its previous node.
            let node = 12 * (size_of::<(u32, Mapping)>() + 2 * size_of::<usize>());
            local_charge.grow(if entries.is_empty() { node } else { node / 3 })?;
            let retained = mapping_owned_bytes(&mapped);
            if retained > build.bytes() {
                return Err(alignment::AlignmentError::Memory(MemoryError::Overflow));
            }
            local_charge.absorb(build.split(retained));
            let _ = entries.insert(reached_id, mapped);
        }
        drop(workspace);
        let local = if entries.is_empty() {
            self.local.clone()
        } else {
            local_charge.grow(size_of::<LocalMappings>() + 2 * size_of::<usize>())?;
            Some(Arc::new(LocalMappings {
                entries,
                parent: self.local.clone(),
                allocation: local_charge,
            }))
        };

        let mut projected = charge.split(0);
        let mut schema = self.mapped_root(id, None, &mut projected, None)?;
        schema.local = local;
        let depth = deeper(id, COLUMN)?;
        let types = Types { schema: &schema, registry };
        let mut build = charge.split(0);
        build.grow(types.projected_bytes(id, name, Place::Root, depth)?)?;
        let field = Arc::new(types.projected(id, name, Place::Root, depth)?);
        let retained = field
            .size()
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(size_of::<Charge>() + 2 * size_of::<usize>()))
            .ok_or(MemoryError::Overflow)?;
        if retained > build.bytes() {
            return Err(alignment::AlignmentError::Memory(MemoryError::Overflow));
        }
        schema.columns.push((id, field));
        let programs = Arc::get_mut(&mut schema.programs).expect("a new root owns its slots");
        programs.projection = Some(Arc::new(build.split(retained)));
        programs.allocation = projected;
        Ok(schema)
    }

    pub(crate) fn program(&self, column: usize) -> Result<&Program, DecodeError> {
        let root = self.column(column)?;
        let slot = self.programs.slots.get(column).expect("every column has a program slot");
        if let Some(program) = slot.value.get() {
            return program.as_ref().map_err(|error| error.decode());
        }
        let fill_guard = self.programs.fill.lock();
        if let Some(program) = slot.value.get() {
            return program.as_ref().map_err(|error| error.decode());
        }
        let mut allocation = match self.programs.budget() {
            Some(budget) => budget.charge(0).map_err(DecodeError::Memory)?,
            None => Charge::default(),
        };
        if allocation.budget().is_some() {
            Program::reserve_build(self, &root.1, &mut allocation)?;
        }
        let program = slot.filled(|| {
            Program::build(self, root, Arc::clone(&root.1), &BTreeSet::new())
                .map(|program| program.own_build(allocation))
        });
        drop(fill_guard);
        program.map_err(CompileError::decode)
    }

    /// Reuses warm programs. An operation with a budget may compile a private program from a
    /// cold legacy schema. A budget owned by the schema is used for all fills of its memo.
    pub(crate) fn charged_program(
        &self,
        column: usize,
        charge: &mut Charge,
    ) -> Result<Program, DecodeError> {
        if self.programs.budget().is_some() || charge.budget().is_none() {
            return self.program(column).cloned();
        }
        let root = self.column(column)?;
        let slot = self.programs.slots.get(column).expect("every column has a program slot");
        if let Some(program) = slot.value.get() {
            return program.clone().map_err(CompileError::decode);
        }
        let mut allocation = charge.split(0);
        Program::reserve_build(self, &root.1, &mut allocation)?;
        Program::build(self, root, Arc::clone(&root.1), &BTreeSet::new())
            .map(|program| program.own_build(allocation))
            .map_err(CompileError::decode)
    }

    pub(crate) fn program_fields(&self) -> Option<&Arc<Charge>> {
        self.programs.projection.as_ref()
    }

    pub(crate) fn metadata(&self) -> &RuntimeMetadataPrefixed {
        &self.metadata
    }

    /// The identity of the metadata every opaque value names.
    pub fn identity(&self) -> [u8; IDENTITY_BYTES] {
        self.identity
    }

    /// The call enum and the event enum, where the metadata declares them.
    pub fn outer(&self) -> [Option<u32>; 2] {
        self.outer
    }

    /// The index bytes that select variant `name` of pallet `pallet` in the enum `which`, and
    /// the pallet enum that variant belongs to; `None` where the metadata declares no such
    /// pair. Read from the registry, so no type is mapped.
    pub fn outer_variant(
        &self,
        which: OuterEnum,
        pallet: &str,
        name: &str,
    ) -> Option<([u8; 2], u32)> {
        let (outer, wrapped) = self.pallet_enums(which).find(|(outer, _)| outer.name == pallet)?;
        let inner =
            variants(self.registry(), wrapped)?.iter().find(|variant| variant.name == name)?;
        Some(([outer.index, inner.index], wrapped))
    }

    /// Every variant the pallets declare in the enum `which`, each by its pallet's name.
    pub fn outer_variants(
        &self,
        which: OuterEnum,
    ) -> Vec<(&str, &scale_info::Variant<PortableForm>)> {
        let mut found = Vec::new();
        for (outer, wrapped) in self.pallet_enums(which) {
            for inner in variants(self.registry(), wrapped).into_iter().flatten() {
                found.push((outer.name.as_str(), inner));
            }
        }
        found
    }

    /// Whether `id` belongs to a recursive group, whose values are opaque wherever they occur.
    pub(crate) fn recursive(&self, id: u32) -> bool {
        *self.recursive.get(as_index(id)).expect("a portable type is in the registry")
    }

    /// Structural compatibility of the Arrow mapping and SCALE reconstruction.
    /// Storage callers also compare their ordered hashers.
    pub fn compatible(&self, other: &Self) -> bool {
        if core::ptr::eq(self, other) {
            return true;
        }
        if self.columns.len() != other.columns.len() {
            return false;
        }
        let mut pending = Vec::new();
        // reason: the guard above returned unless both schemas have the same number of columns.
        for ((own_id, own_field), (other_id, other_field)) in
            self.columns.iter().zip(&other.columns)
        {
            if own_field.name() != other_field.name() {
                return false;
            }
            let pair = (*own_id, *other_id);
            if pending.last() != Some(&pair) {
                pending.push(pair);
            }
        }
        self.alike(other, pending)
    }

    /// Whether the type `id` this schema reaches holds the values of the type `other_id` that
    /// `other` reaches, as [`Schema::compatible`] decides it for roots: the same SCALE type, a
    /// unit never a bool and a variant only at its own index.
    pub fn compatible_type(&self, id: u32, other: &Self, other_id: u32) -> bool {
        self.alike(other, vec![(id, other_id)])
    }

    /// Whether the type `id` and `other`'s `other_id` are one declaration: the same paths, names,
    /// indices and shapes through every type either reaches, opaque values included, so one
    /// decoder and one Arrow type serve the values of both. `same` holds the pairs earlier
    /// calls proved and gains this call's.
    pub fn identical(
        &self,
        id: u32,
        other: &Self,
        other_id: u32,
        same: &mut BTreeSet<(u32, u32)>,
    ) -> bool {
        let mut seen = BTreeSet::new();
        let mut pending = vec![(id, other_id)];
        // Bound: pop one pair until empty. Only unseen pairs enqueue their members.
        while let Some(pair) = pending.pop() {
            if same.contains(&pair) || !seen.insert(pair) {
                continue;
            }
            let (Some(own), Some(peer)) =
                (self.registry().resolve(pair.0), other.registry().resolve(pair.1))
            else {
                return false;
            };
            if own.path != peer.path || !defined_alike(&own.type_def, &peer.type_def, &mut pending)
            {
                return false;
            }
        }
        same.append(&mut seen);
        true
    }

    /// The members of the variant `name` of the enum at root `column`, none where that root is no
    /// enum or declares no such variant.
    pub fn variant_members(&self, column: usize, name: &str) -> Option<&[(String, u32)]> {
        let (id, _) = self.columns.get(column)?;
        let Mapping::Variant { variants, option: _, positions: _ } = self.mapping(*id) else {
            return None;
        };
        variants
            .iter()
            .find(|(_, variant, _)| variant == name)
            .map(|(_, _, members)| members.as_slice())
    }

    /// Whether all payload members of this declared arm have names.
    pub fn variant_is_named(&self, column: usize, name: &str) -> Option<bool> {
        let (id, _) = self.columns.get(column)?;
        let arms = variants(self.registry(), *id)?;
        let arm = arms.iter().find(|variant| variant.name == name)?;
        Some(arm.fields.iter().all(|member| member.name.is_some()))
    }

    /// Selects one storage declaration with its ordered hashers and whole value.
    pub fn storage(self, info: &StorageInfo<'_, u32>) -> Result<SelectedStorage, SchemaError> {
        let names: Vec<String> = (0..info.keys.len()).map(|index| format!("key_{index}")).collect();
        // reason: names hold one name for each key.
        let mut roots: Vec<(&str, u32)> =
            info.keys.iter().zip(&names).map(|(key, name)| (name.as_str(), key.key_id)).collect();
        roots.push(("value", info.value_id));
        Ok(SelectedStorage {
            schema: self.select(&roots)?,
            hashers: info.keys.iter().map(|key| key.hasher).collect(),
        })
    }

    fn mapped(&self, id: u32) -> Option<&Mapping> {
        let mut local = self.local.as_deref();
        // Bound: visit one parent per pass until a hit or the oldest layer.
        while let Some(layer) = local {
            if let Some(mapping) = layer.entries.get(&id) {
                return Some(mapping);
            }
            local = layer.parent.as_deref();
        }
        self.mappings.get(as_index(id)).and_then(Slot::get)
    }

    /// One root whose mappings and Arrow field have already been accepted by this schema.
    fn mapped_root(
        &self,
        id: u32,
        field: Option<&FieldRef>,
        charge: &mut Charge,
        projection: Option<Arc<Charge>>,
    ) -> Result<Self, MemoryError> {
        let arc_header = 2 * size_of::<usize>();
        charge.grow(
            size_of::<(u32, FieldRef)>()
                + size_of::<Programs>()
                + 2 * arc_header
                + size_of::<Slot<Program, CompileError>>(),
        )?;
        let mut columns = Vec::with_capacity(1);
        if let Some(field) = field {
            columns.push((id, Arc::clone(field)));
        }
        Ok(Self {
            metadata: Arc::clone(&self.metadata),
            identity: self.identity,
            outer: self.outer,
            mappings: Arc::clone(&self.mappings),
            local: self.local.clone(),
            recursive: Arc::clone(&self.recursive),
            columns,
            programs: Arc::new(Programs::new(1, projection)),
        })
    }

    /// The pallets of the enum `which`, each with the enum of its own variants.
    fn pallet_enums(
        &self,
        which: OuterEnum,
    ) -> impl Iterator<Item = (&scale_info::Variant<PortableForm>, u32)> {
        let [call, event] = self.outer;
        let root = match which {
            OuterEnum::Call => call,
            OuterEnum::Event => event,
        };
        root.and_then(|root| variants(self.registry(), root)).into_iter().flatten().filter_map(
            |outer| match &outer.fields[..] {
                [field] if !self.outer.contains(&Some(field.ty.id)) => Some((outer, field.ty.id)),
                _ => None,
            },
        )
    }

    /// Whether every pair in `pending`, this schema's type and `other`'s, maps and reconstructs
    /// alike, with the pairs their members reach.
    fn alike(&self, other: &Self, mut pending: Vec<(u32, u32)>) -> bool {
        let mut seen = BTreeSet::new();
        // Bound: pop one pair until empty. Only unseen pairs enqueue their members.
        while let Some((own_id, other_id)) = pending.pop() {
            // reason: each row decodes under its own block's metadata and an opaque value's
            // Arrow type is fixed, so a recursive value is compatible with any other.
            match (self.recursive(own_id), other.recursive(other_id)) {
                (true, true) => continue,
                (false, false) => {}
                _ => return false,
            }
            let same = match (self.mapping(own_id), other.mapping(other_id)) {
                (Mapping::Primitive(own), Mapping::Primitive(peer)) => own == peer,
                (Mapping::Unit, Mapping::Unit) => true,
                (Mapping::Bits(own), Mapping::Bits(peer)) => own == peer,
                // reason: each row decodes under its own block's metadata and an opaque value's
                // Arrow type is fixed, so its kind is its whole contract.
                (
                    Mapping::Outer { event: own, pallets: _, positions: _ },
                    Mapping::Outer { event: peer, pallets: _, positions: _ },
                ) => own == peer,
                // Only a comparison that can reach child types needs a visited pair.
                _ if !seen.insert((own_id, other_id)) => continue,
                (
                    Mapping::Compact { target: own, unit: _ },
                    Mapping::Compact { target: peer, unit: _ },
                )
                | (Mapping::Newtype(own), Mapping::Newtype(peer)) => {
                    pending.push((*own, *peer));
                    true
                }
                (Mapping::Struct(own), Mapping::Struct(peer)) => members(own, peer, &mut pending),
                (
                    Mapping::Bytes { element: own, length: left },
                    Mapping::Bytes { element: peer, length: right },
                )
                | (
                    Mapping::List { element: own, length: left },
                    Mapping::List { element: peer, length: right },
                ) => {
                    pending.push((*own, *peer));
                    left == right
                }
                (
                    Mapping::Variant { variants: own, option: left, positions: _ },
                    Mapping::Variant { variants: peer, option: right, positions: _ },
                ) => {
                    // reason: the length test before the `zip` returns unless both enums have
                    // the same number of variants.
                    left.is_some() == right.is_some()
                        && own.len() == peer.len()
                        && own.iter().zip(peer).all(|(own_variant, peer_variant)| {
                            own_variant.0 == peer_variant.0
                                && own_variant.1 == peer_variant.1
                                && members(&own_variant.2, &peer_variant.2, &mut pending)
                        })
                }
                _ => false,
            };
            if !same {
                return false;
            }
        }
        true
    }
}

/// Pairs equally named members of two compared types.
fn members(left: &[(String, u32)], right: &[(String, u32)], pending: &mut Vec<(u32, u32)>) -> bool {
    if left.len() != right.len() {
        return false;
    }
    // reason: the length test above returns unless both types have the same number of members.
    let pairs = left.iter().zip(right);
    if !pairs.clone().all(|(own, peer)| own.0 == peer.0) {
        return false;
    }
    pending.extend(pairs.map(|(own, peer)| (own.1, peer.1)));
    true
}

/// Whether two portable definitions have one shape, with the pairs of types their members name.
fn defined_alike(
    own: &TypeDef<PortableForm>,
    peer: &TypeDef<PortableForm>,
    pending: &mut Vec<(u32, u32)>,
) -> bool {
    match (own, peer) {
        (TypeDef::Primitive(left), TypeDef::Primitive(right)) => left == right,
        (TypeDef::Composite(left), TypeDef::Composite(right)) => {
            fields_alike(&left.fields, &right.fields, pending)
        }
        (TypeDef::Variant(left), TypeDef::Variant(right)) => {
            // reason: the length test before the `zip` returns unless both enums have the same
            // number of variants.
            left.variants.len() == right.variants.len()
                && left.variants.iter().zip(&right.variants).all(|(left, right)| {
                    left.name == right.name
                        && left.index == right.index
                        && fields_alike(&left.fields, &right.fields, pending)
                })
        }
        (TypeDef::Sequence(left), TypeDef::Sequence(right)) => {
            pending.push((left.type_param.id, right.type_param.id));
            true
        }
        (TypeDef::Array(left), TypeDef::Array(right)) => {
            pending.push((left.type_param.id, right.type_param.id));
            left.len == right.len
        }
        (TypeDef::Tuple(left), TypeDef::Tuple(right)) => {
            // reason: the length test returns unless both tuples have the same number of members.
            pending.extend(
                left.fields.iter().zip(&right.fields).map(|(one, other)| (one.id, other.id)),
            );
            left.fields.len() == right.fields.len()
        }
        (TypeDef::Compact(left), TypeDef::Compact(right)) => {
            pending.push((left.type_param.id, right.type_param.id));
            true
        }
        (TypeDef::BitSequence(left), TypeDef::BitSequence(right)) => {
            pending.push((left.bit_store_type.id, right.bit_store_type.id));
            pending.push((left.bit_order_type.id, right.bit_order_type.id));
            true
        }
        _ => false,
    }
}

/// Pairs the members of two field lists that name and order them alike.
fn fields_alike(
    left: &[scale_info::Field<PortableForm>],
    right: &[scale_info::Field<PortableForm>],
    pending: &mut Vec<(u32, u32)>,
) -> bool {
    // reason: the length test returns unless both lists have the same number of fields.
    pending.extend(left.iter().zip(right).map(|(own, peer)| (own.ty.id, peer.ty.id)));
    // reason: of one length, so each field meets its peer.
    left.len() == right.len() && left.iter().zip(right).all(|(own, peer)| own.name == peer.name)
}

const fn absent(id: u32) -> SchemaError {
    SchemaError::UnknownType { ty: id }
}

/// Every portable type reachable through an encoded child, in discovery order. Opaque contents
/// are reached too: scanning and skipping walk them.
fn reachable<'registry>(
    registry: &'registry PortableRegistry,
    roots: &[(&str, u32)],
) -> Result<Vec<(u32, &'registry Type<PortableForm>)>, SchemaError> {
    let mut found = Vec::new();
    let mut seen = vec![false; registry.types.len()];
    for &(_, id) in roots {
        insert(registry, &mut seen, &mut found, id)?;
    }
    let mut next = 0;
    let mut children = Vec::new();
    // Bound: visit one queued type until caught up. Each registry id enters once.
    while let Some(&(_, ty)) = found.get(next) {
        next += 1;
        targets(ty, &mut children);
        for &id in &children {
            insert(registry, &mut seen, &mut found, id)?;
        }
    }
    Ok(found)
}

/// A visited bit and the growth of the work queue per type, plus one type's child vector.
fn reachability_bytes(registry: &PortableRegistry) -> Result<usize, MemoryError> {
    let mut widest = 4;
    for portable in &registry.types {
        let width = match &portable.ty.type_def {
            TypeDef::Composite(record) => record.fields.len(),
            TypeDef::Tuple(tuple) => tuple.fields.len(),
            TypeDef::Variant(declaration) => {
                let mut width: usize = 0;
                for arm in &declaration.variants {
                    width = width.checked_add(arm.fields.len()).ok_or(MemoryError::Overflow)?;
                }
                width
            }
            TypeDef::Array(_) | TypeDef::Sequence(_) | TypeDef::Compact(_) => 1,
            TypeDef::Primitive(_) | TypeDef::BitSequence(_) => 0,
        };
        widest = widest.max(width);
    }
    let queue = registry
        .types
        .len()
        .checked_mul(1 + 3 * size_of::<(u32, &Type<PortableForm>)>())
        .ok_or(MemoryError::Overflow)?;
    queue
        .checked_add(widest.checked_mul(3 * size_of::<u32>()).ok_or(MemoryError::Overflow)?)
        .ok_or(MemoryError::Overflow)
}

/// Each field and arm may grow a vector and a name-validation tree at once.
const MAPPING_MEMBER_GROWTH: usize = 8 * size_of::<(String, u32)>();
const MAPPING_ARM_GROWTH: usize = 8 * size_of::<(u8, String, Members)>();

fn mapping_members_bytes(
    members: &[scale_info::Field<PortableForm>],
) -> Result<usize, MemoryError> {
    // Each member can allocate its name and entries in both the mapping and duplicate-name set.
    let entry = MAPPING_MEMBER_GROWTH;
    let mut bytes: usize = 0;
    for member in members {
        let name = member.name.as_ref().map(String::len).unwrap_or(0).max(24);
        bytes = bytes.checked_add(entry + name).ok_or(MemoryError::Overflow)?;
    }
    Ok(bytes)
}

fn mapping_build_bytes(ty: &Type<PortableForm>) -> Result<usize, MemoryError> {
    let mut bytes: usize = 1024;
    match &ty.type_def {
        TypeDef::Composite(record) => {
            bytes = bytes
                .checked_add(mapping_members_bytes(&record.fields)?)
                .ok_or(MemoryError::Overflow)?;
        }
        TypeDef::Tuple(tuple) => {
            let entry = MAPPING_MEMBER_GROWTH + 24;
            let slots = tuple.fields.len().checked_mul(entry).ok_or(MemoryError::Overflow)?;
            bytes = bytes.checked_add(slots).ok_or(MemoryError::Overflow)?;
        }
        TypeDef::Variant(declaration) => {
            for arm in &declaration.variants {
                let names = mapping_members_bytes(&arm.fields)?;
                bytes = bytes
                    .checked_add(MAPPING_ARM_GROWTH)
                    .and_then(|sum| sum.checked_add(arm.name.len()))
                    .and_then(|sum| sum.checked_add(names))
                    .ok_or(MemoryError::Overflow)?;
            }
        }
        TypeDef::Array(_)
        | TypeDef::Sequence(_)
        | TypeDef::Compact(_)
        | TypeDef::Primitive(_)
        | TypeDef::BitSequence(_) => {}
    }
    Ok(bytes)
}

fn members_owned_bytes(members: &Members) -> usize {
    members.capacity() * size_of::<(String, u32)>()
        + members.iter().map(|(name, _)| name.capacity()).sum::<usize>()
}

fn mapping_owned_bytes(mapping: &Mapping) -> usize {
    match mapping {
        Mapping::Struct(fields) => members_owned_bytes(fields),
        Mapping::Variant { variants, positions, option: _ } => {
            size_of_val(positions.as_ref())
                + variants.capacity() * size_of::<(u8, String, Members)>()
                + variants
                    .iter()
                    .map(|(_, name, fields)| name.capacity() + members_owned_bytes(fields))
                    .sum::<usize>()
        }
        Mapping::Outer { pallets, positions, event: _ } => {
            size_of_val(positions.as_ref())
                + pallets.capacity() * size_of::<(u8, String, Option<u32>)>()
                + pallets.iter().map(|(_, name, _)| name.capacity()).sum::<usize>()
        }
        Mapping::Primitive(_)
        | Mapping::Unit
        | Mapping::Bits(_)
        | Mapping::Compact { target: _, unit: _ }
        | Mapping::Newtype(_)
        | Mapping::Bytes { element: _, length: _ }
        | Mapping::List { element: _, length: _ } => 0,
    }
}

/// Appends the type `id` to `found` unless `seen` has it.
fn insert<'registry>(
    registry: &'registry PortableRegistry,
    seen: &mut [bool],
    found: &mut Vec<(u32, &'registry Type<PortableForm>)>,
    id: u32,
) -> Result<(), SchemaError> {
    let Some(visited) = seen.get_mut(as_index(id)) else { return Err(absent(id)) };
    if !*visited {
        *visited = true;
        let Some(ty) = registry.resolve(id) else { return Err(absent(id)) };
        found.push((id, ty));
    }
    Ok(())
}

/// The variants of the variant type `id`, none where it is another kind or absent.
fn variants(
    registry: &PortableRegistry,
    id: u32,
) -> Option<&Vec<scale_info::Variant<PortableForm>>> {
    match &registry.resolve(id)?.type_def {
        TypeDef::Variant(value) => Some(&value.variants),
        TypeDef::Composite(_)
        | TypeDef::Sequence(_)
        | TypeDef::Array(_)
        | TypeDef::Tuple(_)
        | TypeDef::Primitive(_)
        | TypeDef::Compact(_)
        | TypeDef::BitSequence(_) => None,
    }
}

/// The call enum and the event enum. V15 and V16 declare both; in V14 the call enum is the
/// extrinsic's `Call` parameter and the event enum is the one variant type wrapping each pallet's
/// declared event at that pallet's index and name.
fn outer(metadata: &RuntimeMetadata, registry: &PortableRegistry) -> [Option<u32>; 2] {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match metadata {
        RuntimeMetadata::V14(metadata) => {
            // reason: frame-decode 0.18.1 reads only the Address and Signature parameters of
            // V14's UncheckedExtrinsic, because it decodes calls per pallet; the Call parameter it
            // leaves is the outer call type V15 declares as `call_enum_ty`.
            let call = registry
                .resolve(metadata.extrinsic.ty.id)
                .and_then(|ty| ty.type_params.iter().find(|param| param.name == "Call"))
                .and_then(|param| param.ty)
                .map(|ty| ty.id);
            let mut events = Vec::new();
            for pallet in &metadata.pallets {
                if let Some(event) = pallet.event.as_ref() {
                    events.push((pallet.index, pallet.name.as_str(), event.ty.id));
                }
            }
            // Two types wrapping every pallet's event leave the event enum undeclared, and
            // event values map like every other type.
            let mut found =
                registry.types.iter().filter(|ty| wraps_events(&ty.ty, &events)).map(|ty| ty.id);
            let event = found.next().filter(|_| found.next().is_none());
            [call, event]
        }
        RuntimeMetadata::V15(metadata) => [
            Some(metadata.outer_enums.call_enum_ty.id),
            Some(metadata.outer_enums.event_enum_ty.id),
        ],
        RuntimeMetadata::V16(metadata) => [
            Some(metadata.outer_enums.call_enum_ty.id),
            Some(metadata.outer_enums.event_enum_ty.id),
        ],
        // reason: the schema requires a portable registry, present in V14 to V16.
        _ => unreachable!("portable metadata version"),
    }
}

/// Whether `ty` is a variant type wrapping each of the `(index, name, event type)` pallets.
fn wraps_events(ty: &Type<PortableForm>, events: &[(u8, &str, u32)]) -> bool {
    match &ty.type_def {
        TypeDef::Variant(value) => {
            !events.is_empty()
                && value.variants.len() == events.len()
                && value.variants.iter().all(|variant| {
                    events.iter().any(|&(index, name, event)| {
                        variant.index == index
                            && variant.name == name
                            && matches!(
                                &variant.fields[..],
                                [field] if field.name.is_none() && field.ty.id == event
                            )
                    })
                })
        }
        TypeDef::Composite(_)
        | TypeDef::Sequence(_)
        | TypeDef::Array(_)
        | TypeDef::Tuple(_)
        | TypeDef::Primitive(_)
        | TypeDef::Compact(_)
        | TypeDef::BitSequence(_) => false,
    }
}

fn targets(ty: &Type<PortableForm>, children: &mut Vec<u32>) {
    children.clear();
    match &ty.type_def {
        TypeDef::Composite(value) => children.extend(value.fields.iter().map(|field| field.ty.id)),
        TypeDef::Variant(value) => children.extend(
            value
                .variants
                .iter()
                .flat_map(|variant| variant.fields.iter().map(|field| field.ty.id)),
        ),
        TypeDef::Tuple(value) => children.extend(value.fields.iter().map(|field| field.id)),
        TypeDef::Sequence(value) => children.push(value.type_param.id),
        TypeDef::Array(value) => children.push(value.type_param.id),
        TypeDef::Compact(value) => children.push(value.type_param.id),
        // Bit store/order and phantom parameters are not encoded child values.
        TypeDef::Primitive(_) | TypeDef::BitSequence(_) => {}
    }
}

/// An outer enum's mapping: the pallet each index byte selects and the pallet enum it wraps.
/// A runtime whose outer type is not an enum, or whose variant does not wrap exactly one enum,
/// still maps: its values stay opaque and the names it does not declare are absent.
fn outer_mapping(
    registry: &PortableRegistry,
    outer: [Option<u32>; 2],
    kind: usize,
    id: u32,
    ty: &Type<PortableForm>,
) -> Result<Mapping, SchemaError> {
    let mut pallets = Vec::new();
    let mut positions = Box::new([u16::MAX; INDEX_COUNT]);
    if let TypeDef::Variant(value) = &ty.type_def {
        for variant in &value.variants {
            let wrapped = wrapped_enum(registry, outer, &variant.fields)?;
            let slot = positions
                .get_mut(usize::from(variant.index))
                .expect("a variant index is below 256");
            // reason: SCALE decodes the first variant declaring an index, so a second one would
            // name a pallet the bytes do not select.
            if *slot != u16::MAX || pallets.iter().any(|(_, name, _)| *name == variant.name) {
                return Err(SchemaError::DuplicateVariant { ty: id, index: variant.index });
            }
            *slot = u16::try_from(pallets.len()).expect("at most 256 pallets exist");
            pallets.push((variant.index, variant.name.clone(), wrapped));
        }
    }
    Ok(Mapping::Outer { event: kind == 1, pallets, positions })
}

/// The pallet enum a variant wraps, where its fields are exactly one enum other than an outer one.
fn wrapped_enum(
    registry: &PortableRegistry,
    outer: [Option<u32>; 2],
    fields: &[scale_info::Field<PortableForm>],
) -> Result<Option<u32>, SchemaError> {
    let [field] = fields else { return Ok(None) };
    if outer.contains(&Some(field.ty.id)) {
        return Ok(None);
    }
    let Some(ty) = registry.resolve(field.ty.id) else { return Err(absent(field.ty.id)) };
    Ok(if matches!(ty.type_def, TypeDef::Variant(_)) { Some(field.ty.id) } else { None })
}

const WIDE_LIMBS: u32 = 4;

fn unsigned_256(registry: &PortableRegistry, ty: &Type<PortableForm>) -> Option<u32> {
    if !ty.path.segments.iter().map(String::as_str).eq(["primitive_types", "U256"]) {
        return None;
    }
    let TypeDef::Composite(record) = &ty.type_def else { return None };
    let [field] = record.fields.as_slice() else { return None };
    if field.name.is_some() {
        return None;
    }
    let TypeDef::Array(array) = &registry.resolve(field.ty.id)?.type_def else { return None };
    if array.len == WIDE_LIMBS
        && registry
            .resolve(array.type_param.id)
            .is_some_and(|limb| limb.type_def == TypeDef::Primitive(TypeDefPrimitive::U64))
    {
        Some(field.ty.id)
    } else {
        None
    }
}

fn mapping(
    registry: &PortableRegistry,
    recursive: &[bool],
    outer: [Option<u32>; 2],
    id: u32,
    ty: &Type<PortableForm>,
) -> Result<Mapping, SchemaError> {
    if let Some(kind) = outer.iter().position(|outer| *outer == Some(id)) {
        return outer_mapping(registry, outer, kind, id, ty);
    }
    if unsigned_256(registry, ty).is_some() {
        return Ok(Mapping::Primitive(TypeDefPrimitive::U256));
    }
    Ok(match &ty.type_def {
        TypeDef::Primitive(primitive) => Mapping::Primitive(primitive.clone()),
        TypeDef::Composite(value) => match &value.fields[..] {
            [] => Mapping::Unit,
            [field] if field.name.is_none() => Mapping::Newtype(field.ty.id),
            fields => Mapping::Struct(named(id, fields)?),
        },
        TypeDef::Tuple(value) if value.fields.is_empty() => Mapping::Unit,
        TypeDef::Tuple(value) => Mapping::Struct(
            value
                .fields
                .iter()
                .enumerate()
                .map(|(index, member)| (format!("_{index}"), member.id))
                .collect(),
        ),
        TypeDef::Sequence(value) if is_bytes(registry, value.type_param.id)? => {
            Mapping::Bytes { element: value.type_param.id, length: None }
        }
        TypeDef::Sequence(value) => Mapping::List { element: value.type_param.id, length: None },
        TypeDef::Array(value) => {
            if i32::try_from(value.len).is_err() {
                return Err(SchemaError::ArrayTooLong { ty: id });
            }
            if is_bytes(registry, value.type_param.id)? {
                Mapping::Bytes { element: value.type_param.id, length: Some(value.len) }
            } else {
                Mapping::List { element: value.type_param.id, length: Some(value.len) }
            }
        }
        TypeDef::Variant(value) => variant_mapping(id, ty, value)?,
        TypeDef::Compact(value) => {
            let unit = compact_unit(registry, recursive, outer, id, value.type_param.id)?;
            Mapping::Compact { target: value.type_param.id, unit }
        }
        TypeDef::BitSequence(value) => {
            let (order, store) = portable_registry::bits_from_metadata(value, registry)
                .map_err(|source| SchemaError::InvalidBitSequence { ty: id, source })?;
            Mapping::Bits(Format::new(store, order))
        }
    })
}

/// The mapping of the variant type `ty` at `id`, with its Option encoding checked.
fn variant_mapping(
    id: u32,
    ty: &Type<PortableForm>,
    value: &scale_info::TypeDefVariant<PortableForm>,
) -> Result<Mapping, SchemaError> {
    let mut variants = Vec::new();
    let mut names = BTreeSet::new();
    let mut indices = BTreeSet::new();
    for variant in &value.variants {
        if !names.insert(&variant.name) || !indices.insert(variant.index) {
            return Err(SchemaError::DuplicateVariant { ty: id, index: variant.index });
        }
        variants.push((variant.index, variant.name.clone(), named(id, &variant.fields)?));
    }
    variants.sort_unstable_by_key(|variant| variant.0);
    let mut positions = Box::new([u16::MAX; INDEX_COUNT]);
    for (position, (index, _, _)) in variants.iter().enumerate() {
        let slot = positions.get_mut(usize::from(*index)).expect("a variant index is below 256");
        *slot = u16::try_from(position).expect("at most 256 variants exist");
    }
    let option = if ty.path.segments == ["Option"] {
        let none = value.variants.iter().any(|variant| {
            variant.index == 0 && variant.name == "None" && variant.fields.is_empty()
        });
        let some = value
            .variants
            .iter()
            .filter_map(|variant| match &variant.fields[..] {
                [field] if variant.index == 1 && variant.name == "Some" && field.name.is_none() => {
                    Some(field.ty.id)
                }
                _ => None,
            })
            .next();
        match (value.variants.len(), none, some) {
            (2, true, Some(some)) => Some(some),
            _ => return Err(SchemaError::InvalidOption { ty: id }),
        }
    } else {
        None
    };
    Ok(Mapping::Variant { variants, option, positions })
}

/// Whether the compact type `id` over `target` wraps unit, `false` where it wraps an unsigned
/// integer, through single fields.
fn compact_unit(
    registry: &PortableRegistry,
    recursive: &[bool],
    outer: [Option<u32>; 2],
    id: u32,
    mut target: u32,
) -> Result<bool, SchemaError> {
    // Bound: follow one field or compact target until unit, an integer or a refusal.
    loop {
        // A recursive or opaque target is never a single-field integer as decoded.
        let known = recursive.get(as_index(target));
        if *known.expect("a validated type is in the registry") || outer.contains(&Some(target)) {
            return Err(unsigned(id));
        }
        let Some(resolved) = registry.resolve(target) else { return Err(absent(target)) };
        match &resolved.type_def {
            TypeDef::Primitive(
                TypeDefPrimitive::U8
                | TypeDefPrimitive::U16
                | TypeDefPrimitive::U32
                | TypeDefPrimitive::U64
                | TypeDefPrimitive::U128,
            ) => return Ok(false),
            TypeDef::Composite(composite) => match &composite.fields[..] {
                [] => return Ok(true),
                [field] => target = field.ty.id,
                _ => return Err(unsigned(id)),
            },
            TypeDef::Tuple(tuple) => match &tuple.fields[..] {
                [] => return Ok(true),
                [field] => target = field.id,
                _ => return Err(unsigned(id)),
            },
            TypeDef::Compact(inner) => target = inner.type_param.id,
            TypeDef::Variant(_)
            | TypeDef::Sequence(_)
            | TypeDef::Array(_)
            | TypeDef::Primitive(_)
            | TypeDef::BitSequence(_) => return Err(unsigned(id)),
        }
    }
}

/// Whether the type `item` is `u8`.
fn is_bytes(registry: &PortableRegistry, item: u32) -> Result<bool, SchemaError> {
    let Some(ty) = registry.resolve(item) else { return Err(absent(item)) };
    Ok(matches!(ty.type_def, TypeDef::Primitive(TypeDefPrimitive::U8)))
}

/// The error of a compact type that does not wrap unit or an unsigned integer.
const fn unsigned(id: u32) -> SchemaError {
    SchemaError::InvalidCompact { ty: id }
}

/// Member names, `_{index}` where unnamed, refusing a repeated one.
fn named(id: u32, fields: &[scale_info::Field<PortableForm>]) -> Result<Members, SchemaError> {
    let mut names = BTreeSet::new();
    let mut members = Vec::with_capacity(fields.len());
    for (index, field) in fields.iter().enumerate() {
        #[expect(
            clippy::disallowed_methods,
            reason = "SHUKUZO 749 names unnamed tuple fields _0, _1; scale-info states them as None"
        )]
        let name = field.name.clone().unwrap_or_else(|| format!("_{index}"));
        if !names.insert(name.clone()) {
            return Err(SchemaError::DuplicateField { ty: id, index });
        }
        members.push((name, field.ty.id));
    }
    Ok(members)
}

/// The nesting a column may take below its level, counting itself.
const COLUMN: Depth = Depth::new(crate::scale::MAX_DEPTH);

/// `depth` one level deeper, where `id`'s field takes that level.
fn deeper(id: u32, depth: Depth) -> Result<Depth, SchemaError> {
    depth.descend().ok_or(SchemaError::NestingTooDeep { ty: id })
}

/// A selection's cold program fills are serialized so admission failure leaves a vacant slot.
#[derive(Debug)]
struct Programs {
    slots: Arc<[Slot<Program, CompileError>]>,
    fill: Mutex<()>,
    projection: Option<Arc<Charge>>,
    allocation: Charge,
}

impl Programs {
    fn new(count: usize, projection: Option<Arc<Charge>>) -> Self {
        Self {
            slots: slots(count),
            fill: Mutex::new(()),
            projection,
            allocation: Charge::default(),
        }
    }

    fn budget(&self) -> Option<&Arc<Budget>> {
        self.projection.as_deref()?.budget()
    }
}

#[derive(Debug)]
struct LocalMappings {
    entries: BTreeMap<u32, Mapping>,
    parent: Option<Arc<Self>>,
    #[expect(dead_code, reason = "dropping the last mapping owner releases the budget")]
    allocation: Charge,
}

/// A value computed on first use and kept, failure included, for as long as the slot lives: one
/// caller computes it while the others wait, and the computation is a pure function of the
/// registry, so a retry would fail the same way.
#[derive(Debug)]
struct Slot<T, E> {
    #[expect(
        clippy::disallowed_types,
        reason = "CONC-7: a lock is a private field of the type that owns the data; this memo belongs to its schema, not the process"
    )]
    value: sync::OnceLock<Result<T, E>>,
}

impl<T, E: Clone> Slot<T, E> {
    fn get(&self) -> Option<&T> {
        self.value.get()?.as_ref().ok()
    }

    /// The value, computed by `compute` when no caller has computed it yet.
    fn filled<F: FnOnce() -> Result<T, E>>(&self, compute: F) -> Result<&T, E> {
        self.value.get_or_init(compute).as_ref().map_err(Clone::clone)
    }
}

/// `count` empty slots.
#[expect(
    clippy::disallowed_types,
    reason = "CONC-7: a lock is a private field of the type that owns the data; the cells that the `value` field declares"
)]
fn slots<T, E>(count: usize) -> Arc<[Slot<T, E>]> {
    core::iter::repeat_with(|| Slot { value: sync::OnceLock::new() }).take(count).collect()
}

/// The accepted declarations Arrow fields derive from.
struct Types<'registry> {
    schema: &'registry Schema,
    registry: &'registry PortableRegistry,
}

fn bytes_field(name: &str, length: Option<u32>) -> Field {
    let mut output = Field::new(
        name,
        match length {
            Some(length @ 1..) => DataType::FixedSizeBinary(
                i32::try_from(length).expect("a validated array length fits i32"),
            ),
            Some(0) | None => DataType::Binary,
        },
        false,
    );
    mark_empty_array(length, &mut output);
    output
}

fn list_field(name: &str, item: FieldRef, length: Option<u32>) -> Field {
    let mut output = Field::new(
        name,
        match length {
            Some(length @ 1..) => DataType::FixedSizeList(
                item,
                i32::try_from(length).expect("a validated array length fits i32"),
            ),
            Some(0) | None => DataType::List(item),
        },
        false,
    );
    mark_empty_array(length, &mut output);
    output
}

const FIELD: usize = 1024 + 4 * size_of::<Field>();
impl Types<'_> {
    /// An Arrow field, its member list and small metadata map, including transient growth.
    fn projected_bytes(
        &self,
        id: u32,
        name: &str,
        place: Place,
        depth: Depth,
    ) -> Result<usize, alignment::AlignmentError> {
        let next = deeper(id, depth)?;
        let Some(ty) = self.registry.resolve(id) else {
            return Err(alignment::AlignmentError::Schema(absent(id)));
        };
        let mut bytes = FIELD + name.len();
        for part in &ty.path.segments {
            bytes = bytes.checked_add(2 * (part.len() + 2)).ok_or(MemoryError::Overflow)?;
        }
        let children = match self.schema.mapping(id) {
            _ if self.schema.recursive(id) => 3 * FIELD,
            Mapping::Compact { target, unit: _ } | Mapping::Newtype(target) => {
                self.projected_bytes(*target, name, place, next)?
            }
            Mapping::Struct(members) => self.projected_members_bytes(members, next)?,
            Mapping::List { element, length: _ } => {
                self.projected_bytes(*element, "item", Place::Member, next)?
            }
            Mapping::Bits(_) => FIELD,
            Mapping::Outer { event: _, pallets: _, positions: _ } => 5 * FIELD,
            Mapping::Variant { option: Some(some), variants: _, positions: _ }
                if place == Place::Root =>
            {
                self.projected_bytes(*some, name, Place::Member, next)?
            }
            Mapping::Variant { variants, option: _, positions: _ } => {
                let arm_depth = deeper(id, deeper(id, next)?)?;
                let mut arms = 2 * FIELD;
                for (_, arm_name, members) in variants {
                    let body = self.projected_members_bytes(members, arm_depth)?;
                    arms = arms
                        .checked_add(FIELD + arm_name.len())
                        .and_then(|sum| sum.checked_add(body))
                        .ok_or(MemoryError::Overflow)?;
                }
                arms
            }
            Mapping::Primitive(_) | Mapping::Unit | Mapping::Bytes { element: _, length: _ } => 0,
        };
        Ok(bytes.checked_add(children).ok_or(MemoryError::Overflow)?)
    }

    fn projected_members_bytes(
        &self,
        members: &Members,
        depth: Depth,
    ) -> Result<usize, alignment::AlignmentError> {
        let mut bytes: usize = 0;
        for (name, id) in members {
            let member = self.projected_bytes(*id, name, Place::Member, depth)?;
            bytes = bytes.checked_add(member).ok_or(MemoryError::Overflow)?;
        }
        Ok(bytes)
    }

    fn path(&self, id: u32) -> Result<String, SchemaError> {
        let Some(ty) = self.registry.resolve(id) else { return Err(absent(id)) };
        Ok(ty.path.segments.join("::"))
    }

    // A sequence element becomes a root, but keeps its declaration's nested Option depth.
    fn projected(
        &self,
        id: u32,
        name: &str,
        place: Place,
        depth: Depth,
    ) -> Result<Field, SchemaError> {
        let Some(mapping) = self.schema.mapped(id) else { return Err(absent(id)) };
        let mut output = match mapping {
            _ if self.schema.recursive(id) => {
                let _ = deeper(id, depth)?;
                self.opaque(id, name, None)?
            }
            Mapping::Primitive(primitive) => primitive_field(name, primitive),
            Mapping::Compact { target, unit: _ } | Mapping::Newtype(target) => {
                self.projected(*target, name, place, deeper(*target, depth)?)?
            }
            Mapping::Unit => unit(name),
            Mapping::Struct(members) => self.payload(name, members, depth)?,
            Mapping::Bytes { element: _, length } => bytes_field(name, *length),
            Mapping::List { element: item, length } => {
                let item = Arc::new(self.member(*item, "item", deeper(*item, depth)?)?);
                list_field(name, item, *length)
            }
            Mapping::Bits(_) => {
                let _ = deeper(id, depth)?;
                Field::new(
                    name,
                    DataType::List(Arc::new(Field::new("item", DataType::Boolean, true))),
                    false,
                )
            }
            Mapping::Outer { event, pallets: _, positions: _ } => {
                let _ = deeper(id, depth)?;
                self.opaque(id, name, Some(*event))?
            }
            Mapping::Variant { variants, option: _, positions: _ } if variants.is_empty() => {
                let mut output = Field::new(name, DataType::Null, false);
                let _ = output
                    .metadata_mut()
                    .insert(String::from("scale_uninhabited"), String::from("true"));
                output
            }
            Mapping::Variant { option: Some(some), variants: _, positions: _ }
                if place == Place::Root =>
            {
                self.member(*some, name, deeper(*some, depth)?)?.with_nullable(true)
            }
            Mapping::Variant { variants, option: _, positions: _ } => {
                self.tagged_variants(id, name, variants, depth)?
            }
        };
        output.set_nullable(place == Place::Member || output.is_nullable());
        self.projected_metadata(id, output)
    }

    fn projected_metadata(&self, id: u32, mut output: Field) -> Result<Field, SchemaError> {
        let _ = output.metadata_mut().insert(String::from("scale_type"), format!("{id}"));
        let path = self.path(id)?;
        if self.schema.account(id) {
            let _ = output.metadata_mut().insert(String::from(ACCOUNT), String::from("true"));
        }
        let fixed = path.starts_with("substrate_fixed::");
        let _ = output.metadata_mut().insert(String::from(TYPE_PATH), path);
        if fixed
            && let Some(ty) = self.registry.resolve(id)
            && let Some(bits) = alignment::fixed_bits(self.registry, ty)
            && let DataType::Struct(fields) = output.data_type()
            && let [member] = fields.as_ref()
        {
            let mut member = member.as_ref().clone();
            let metadata = member.metadata_mut();
            let _ =
                metadata.insert(String::from("fractional_bits"), format!("{}", bits.fractional));
            let _ = metadata
                .insert(String::from("width"), format!("{}", u16::from(bits.number.bytes) * 8));
            let _ = metadata.insert(String::from("signed"), format!("{}", bits.number.signed));
            output = output.with_data_type(DataType::Struct(Fields::from(vec![member])));
        }
        Ok(output)
    }

    /// A struct holding the tag and one nullable payload field for each of `variants`.
    fn tagged_variants(
        &self,
        id: u32,
        name: &str,
        variants: &[(u8, String, Members)],
        depth: Depth,
    ) -> Result<Field, SchemaError> {
        let payload_depth = deeper(id, deeper(id, depth)?)?;
        let mut fields = Vec::new();
        for (index, variant, members) in variants {
            let mut field = self.payload(variant, members, payload_depth)?.with_nullable(true);
            let _ = field
                .metadata_mut()
                .insert(String::from("scale_variant_index"), format!("{index}"));
            fields.push(field);
        }
        Ok(Field::new(
            name,
            DataType::Struct(Fields::from(vec![
                Field::new("tag", DataType::UInt8, true),
                Field::new("variants", DataType::Struct(Fields::from(fields)), true),
            ])),
            false,
        ))
    }

    fn member(&self, id: u32, name: &str, depth: Depth) -> Result<Field, SchemaError> {
        self.projected(id, name, Place::Member, depth)
    }

    /// An opaque value: the pallet and variant names of an outer enum value (`event` given), then
    /// the value's bytes and the identity of the metadata they decode under.
    fn opaque(&self, id: u32, name: &str, event: Option<bool>) -> Result<Field, SchemaError> {
        // A list's unnested items keep their members' fields but lose their own field's
        // metadata, so the encoded member also names the type it holds and, for an outer enum,
        // its kind, which a reader under other metadata cannot tell from the type's id.
        let mut encoded = Field::new("encoded", DataType::Binary, true);
        let mut members = Vec::new();
        if let Some(event) = event {
            let _ = encoded.metadata_mut().insert(
                String::from("scale_outer"),
                String::from(if event { "event" } else { "call" }),
            );
            // Views: a name of up to twelve bytes is held in its row.
            members.push(Field::new("pallet", DataType::Utf8View, true));
            members.push(Field::new("name", DataType::Utf8View, true));
        }
        let _ = encoded.metadata_mut().insert(String::from("scale_type"), format!("{id}"));
        let _ = encoded.metadata_mut().insert(String::from(TYPE_PATH), self.path(id)?);
        members.push(encoded);
        members.push(Field::new("metadata_identity", DataType::FixedSizeBinary(32), true));
        Ok(Field::new(name, DataType::Struct(Fields::from(members)), false))
    }

    fn payload(
        &self,
        name: &str,
        members: &[(String, u32)],
        depth: Depth,
    ) -> Result<Field, SchemaError> {
        if members.is_empty() {
            return Ok(unit(name));
        }
        let mut fields = Vec::new();
        for (member, ty) in members {
            fields.push(self.member(*ty, member, deeper(*ty, depth)?)?);
        }
        Ok(Field::new(name, DataType::Struct(Fields::from(fields)), false))
    }
}

/// The Arrow field of a primitive; a wide integer notes its sign.
fn primitive_field(name: &str, primitive: &TypeDefPrimitive) -> Field {
    let data = match primitive {
        TypeDefPrimitive::Bool => DataType::Boolean,
        TypeDefPrimitive::Char | TypeDefPrimitive::Str => DataType::Utf8,
        TypeDefPrimitive::U8 => DataType::UInt8,
        TypeDefPrimitive::U16 => DataType::UInt16,
        TypeDefPrimitive::U32 => DataType::UInt32,
        TypeDefPrimitive::U64 => DataType::UInt64,
        TypeDefPrimitive::I8 => DataType::Int8,
        TypeDefPrimitive::I16 => DataType::Int16,
        TypeDefPrimitive::I32 => DataType::Int32,
        TypeDefPrimitive::I64 => DataType::Int64,
        TypeDefPrimitive::U128 | TypeDefPrimitive::I128 => DataType::Decimal256(39, 0),
        TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => DataType::FixedSizeBinary(32),
    };
    let mut output = Field::new(name, data, false);
    if matches!(
        primitive,
        TypeDefPrimitive::U128
            | TypeDefPrimitive::I128
            | TypeDefPrimitive::U256
            | TypeDefPrimitive::I256
    ) {
        let _ = output.metadata_mut().insert(
            String::from("signed"),
            String::from(if matches!(primitive, TypeDefPrimitive::I128 | TypeDefPrimitive::I256) {
                "true"
            } else {
                "false"
            }),
        );
    }
    output
}

/// Notes on `output` that it stands for an array of length zero.
fn mark_empty_array(length: Option<u32>, output: &mut Field) {
    if length == Some(0) {
        let _ = output.metadata_mut().insert(String::from("scale_array_length"), String::from("0"));
    }
}

fn unit(name: &str) -> Field {
    let mut field = Field::new(name, DataType::Boolean, false);
    let _ = field.metadata_mut().insert(String::from("scale_unit"), String::from("true"));
    field
}

/// A portable type id as a position in the registry.
fn as_index(id: u32) -> usize {
    usize::try_from(id).expect("a portable type id fits usize")
}

#[cfg(test)]
pub(crate) mod tests;
