use std::sync::Arc;

use arrow::array::{Array, ArrayRef};
use arrow::datatypes::{DataType, Field, FieldRef};
use frame_metadata::v14::{ExtrinsicMetadata, RuntimeMetadataV14};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, Registry, TypeInfo};
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::walk::{self, Stored};
use shukuzo_core::decode::program::{Decoder, Program};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{Runtime, Tree, Wire};
use shukuzo_core::ss58::Format;

const ROWS: usize = 4096;

pub(crate) fn stored_outers(runtime: &Runtime<'_>) -> [Option<Stored>; 2] {
    let [call, event] = runtime.outer();
    let pack = |kind, id| {
        let bytes = walk::encode(kind, &runtime.outer_tree(id).unwrap(), |site| {
            Ok(if matches!(site.tree, Tree::Account) {
                vec![(String::from("account"), 0)]
            } else {
                Vec::new()
            })
        })
        .unwrap();
        Stored::read(&bytes, &mut Charge::default()).unwrap()
    };
    [call.map(|id| pack(OuterEnum::Call, id)), event.map(|id| pack(OuterEnum::Event, id))]
}

pub(crate) struct Declared {
    pub metadata: Arc<RuntimeMetadataPrefixed>,
    pub id: u32,
    pub wire: Arc<Wire<Tree>>,
    pub outer: [Option<Stored>; 2],
    pub declaration: Declaration,
    pub field: FieldRef,
}

impl Declared {
    pub(crate) fn from_metadata(metadata: Arc<RuntimeMetadataPrefixed>, id: u32) -> Self {
        let runtime = Runtime::read(&metadata.1).unwrap();
        let outer = stored_outers(&runtime);
        let wire = Arc::new(runtime.tree(id).unwrap());
        let binding = Binding {
            tree: &wire.root,
            definitions: &wire.definitions,
            outer: [outer[0].as_ref(), outer[1].as_ref()],
        };
        let mut charge = Charge::default();
        let declaration = Declaration::bound("value", &binding, &mut charge).unwrap();
        let domain = Domain::new_charged(core::slice::from_ref(&declaration), &mut charge).unwrap();
        let field = Arc::clone(domain.field());
        Self { metadata, id, wire, outer, declaration, field }
    }

    pub(crate) fn binding(&self) -> Binding<'_> {
        Binding {
            tree: &self.wire.root,
            definitions: &self.wire.definitions,
            outer: [self.outer[0].as_ref(), self.outer[1].as_ref()],
        }
    }

    pub(crate) fn registry(&self) -> &PortableRegistry {
        shukuzo_core::schema::registry(&self.metadata.1).unwrap()
    }

    pub(crate) fn program(&self) -> Program {
        let selection = Selection::new(Arc::clone(&self.field)).with_ss58(Format::bind(42));
        Program::declared(&self.binding(), &selection, &mut Charge::default()).unwrap()
    }

    pub(crate) fn selected(&self, paths: &[&[usize]]) -> Program {
        let selection = Selection::new(Arc::clone(&self.field))
            .with_ss58(Format::bind(42))
            .project(paths)
            .unwrap();
        Program::declared(&self.binding(), &selection, &mut Charge::default()).unwrap()
    }

    pub(crate) fn encode(&self, array: &dyn Array, row: usize) -> Vec<u8> {
        self.declaration
            .native()
            .native_literal(array, row, Format::bind(42), &mut Charge::default())
            .unwrap()
            .unwrap()
    }
}

pub(crate) fn scan_selection() -> Selection {
    Selection::new(Arc::new(Field::new("scan", DataType::Null, true)))
}

pub(crate) fn schema<T: TypeInfo + 'static>() -> Declared {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    portable(registry.into(), id)
}

pub(crate) fn portable(types: PortableRegistry, id: u32) -> Declared {
    Declared::from_metadata(Arc::new(metadata(types)), id)
}

pub(crate) fn metadata(types: PortableRegistry) -> RuntimeMetadataPrefixed {
    RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(RuntimeMetadataV14 {
            types,
            pallets: Vec::new(),
            extrinsic: ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    )
}

pub(crate) fn fill<'p, 'i>(
    program: &'p Program,
    inputs: &[&'i [u8]],
    rest: &mut [&'i [u8]],
) -> (Decoder<'p, 'i>, Charge) {
    rest.copy_from_slice(inputs);
    let mut charge = Charge::default();
    let decoder = program
        .decoder(inputs.len(), &mut charge)
        .unwrap()
        .extend(&mut *rest, &mut charge)
        .unwrap();
    assert!(rest.iter().all(|rest| rest.is_empty()));
    (decoder, charge)
}

pub(crate) fn finish<'p>(
    (decoder, mut charge): (Decoder<'p, '_>, Charge),
) -> shukuzo_core::decode::Column<'p> {
    decoder.finish(&mut charge).unwrap()
}

pub(crate) fn measure<T: Encode + Decode>(
    declared: &Declared,
    shape: &str,
    values: &[T],
    array: impl Fn(&[T], &Field) -> ArrayRef,
) {
    let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
    let program = declared.program();
    let field = &declared.field;
    for count in [1, 16, values.len()] {
        let values = &values[..count];
        let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
        let mut rest = inputs.clone();
        let mut decode = || finish(fill(&program, &inputs, &mut rest));
        let column = Arc::clone(decode().value());
        assert_eq!(column.as_ref(), array(values, field).as_ref());
        let encode =
            || (0..count).map(|index| declared.encode(column.as_ref(), index)).collect::<Vec<_>>();
        assert_eq!(encode(), encoded[..count]);
        let name = format!("{count} {shape}");
        let iterations = (ROWS / count) as u32;
        shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
        shukuzo_test_utils::bench::bench(
            &format!("read {name} with parity-scale-codec into Arrow"),
            iterations,
            || {
                let values: Vec<_> =
                    inputs.iter().map(|input| T::decode_all(&mut &input[..]).unwrap()).collect();
                array(&values, field)
            },
        );
        shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
        shukuzo_test_utils::bench::bench(
            &format!("write {name} with parity-scale-codec"),
            iterations,
            || values.iter().map(Encode::encode).collect::<Vec<_>>(),
        );
        measure_pass(declared, &program, &inputs, &name, iterations);
    }
}

pub(crate) fn measure_pass(
    declared: &Declared,
    program: &Program,
    inputs: &[&[u8]],
    name: &str,
    iterations: u32,
) {
    let id = declared.id;
    let pass = || {
        let mut remaining = 0;
        for &input in inputs {
            let mut input = input;
            program.pass(&mut input, &mut Charge::default()).unwrap();
            remaining += core::hint::black_box(input).len();
        }
        remaining
    };
    let skip = || {
        let mut remaining = 0;
        for &input in inputs {
            let mut input = input;
            scale_decode::visitor::decode_with_visitor(
                &mut input,
                id,
                declared.registry(),
                IgnoreVisitor::<PortableRegistry>::new(),
            )
            .unwrap();
            remaining += core::hint::black_box(input).len();
        }
        remaining
    };
    assert_eq!(pass(), 0, "program consumed {name}");
    assert_eq!(skip(), 0, "scale-decode consumed {name}");
    shukuzo_test_utils::bench::bench(&format!("pass over {name}"), iterations, pass);
    shukuzo_test_utils::bench::bench(&format!("skip {name} with scale-decode"), iterations, skip);
}
