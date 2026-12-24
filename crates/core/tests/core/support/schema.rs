use std::sync::Arc;

use arrow::array::Array;
use arrow::datatypes::{DataType, Field, FieldRef};
use frame_metadata::v14::{ExtrinsicMetadata, RuntimeMetadataV14};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use scale_info::{PortableRegistry, Registry, TypeInfo};
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::walk::{self, Stored};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::{Runtime, Tree, Wire};
use shukuzo_core::schema::{OuterEnum, SchemaError};
use shukuzo_core::ss58::Format;

pub fn store_outer<F: FnMut(Binding<'_>) -> Result<Vec<(String, u32)>, AlignmentError>>(
    kind: OuterEnum,
    wire: &Wire<Tree>,
    aliases: F,
) -> Stored {
    let bytes = walk::encode(kind, wire, aliases).unwrap();
    let stored = Stored::read(&bytes, &mut Charge::default()).unwrap();
    assert_eq!(
        parity_scale_codec::Encode::encode(&stored),
        parity_scale_codec::Encode::encode(&bytes)
    );
    stored
}

pub fn stored_outers(runtime: &Runtime<'_>) -> Result<[Option<Stored>; 2], SchemaError> {
    let [call, event] = runtime.outer();
    Ok([
        call.map(|id| {
            runtime
                .outer_tree(id)
                .map(|wire| store_outer(OuterEnum::Call, &wire, |_| Ok(Vec::new())))
        })
        .transpose()?,
        event
            .map(|id| {
                runtime
                    .outer_tree(id)
                    .map(|wire| store_outer(OuterEnum::Event, &wire, |_| Ok(Vec::new())))
            })
            .transpose()?,
    ])
}

/// One declared root from a runtime's metadata, ready to compile or encode.
#[derive(Debug)]
pub struct Declared {
    pub metadata: Arc<RuntimeMetadataPrefixed>,
    pub id: u32,
    pub wire: Arc<Wire<Tree>>,
    pub outer: [Option<Stored>; 2],
    pub declaration: Declaration,
    pub field: FieldRef,
}

impl Declared {
    pub fn try_new(metadata: Arc<RuntimeMetadataPrefixed>, id: u32) -> Result<Self, SchemaError> {
        let runtime = Runtime::read(&metadata.1)?;
        let outer = stored_outers(&runtime)?;
        let wire = Arc::new(runtime.tree(id)?);
        let binding = Binding {
            tree: &wire.root,
            definitions: &wire.definitions,
            outer: [outer[0].as_ref(), outer[1].as_ref()],
        };
        let mut charge = Charge::default();
        let declaration = Declaration::bound("value", &binding, &mut charge).unwrap();
        let domain = Domain::new_charged(core::slice::from_ref(&declaration), &mut charge).unwrap();
        let field = Arc::clone(domain.field());
        Ok(Self { metadata, id, wire, outer, declaration, field })
    }

    pub fn binding(&self) -> Binding<'_> {
        Binding {
            tree: &self.wire.root,
            definitions: &self.wire.definitions,
            outer: [self.outer[0].as_ref(), self.outer[1].as_ref()],
        }
    }

    pub fn registry(&self) -> &PortableRegistry {
        shukuzo_core::schema::registry(&self.metadata.1).unwrap()
    }

    pub fn program(&self) -> Program {
        let selection = Selection::new(Arc::clone(&self.field)).with_ss58(Format::bind(42));
        Program::declared(&self.binding(), &selection, &mut Charge::default()).unwrap()
    }

    pub fn selected(&self, paths: &[&[usize]]) -> Program {
        let selection = Selection::new(Arc::clone(&self.field))
            .with_ss58(Format::bind(42))
            .project(paths)
            .unwrap();
        Program::declared(&self.binding(), &selection, &mut Charge::default()).unwrap()
    }

    pub fn encode(&self, array: &dyn Array, row: usize) -> Result<Option<Vec<u8>>, AlignmentError> {
        self.declaration.native().native_literal(
            array,
            row,
            Format::bind(42),
            &mut Charge::default(),
        )
    }
}

pub fn scan_selection() -> Selection {
    Selection::new(Arc::new(Field::new("scan", DataType::Null, true)))
}

pub fn metadata(registry: PortableRegistry) -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(RuntimeMetadataV14 {
            types: registry,
            pallets: Vec::new(),
            extrinsic: ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    ))
}

pub fn registry<T: TypeInfo + 'static>() -> (PortableRegistry, u32) {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    (registry.into(), id)
}

pub fn schema<T: TypeInfo + 'static>() -> Declared {
    let (registry, id) = registry::<T>();
    from_registry(registry, id)
}

pub fn from_registry(registry: PortableRegistry, root: u32) -> Declared {
    Declared::try_new(metadata(registry), root).unwrap()
}
