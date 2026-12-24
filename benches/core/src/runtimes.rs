//! Finney's recorded runtimes read, their extrinsic declarations beside frame-decode's, and the
//! declaration of every type and of the extrinsic body.

use frame_decode::extrinsics::ExtrinsicTypeInfo;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::DecodeAll as _;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::extrinsic::table;
use shukuzo_core::schema::declaration::Runtime;

use crate::support::extrinsic::Body;
use crate::support::schema;
use crate::{columns, finney};

const CALLS: u32 = 16;

pub(crate) fn run() {
    let recorded = shukuzo_test_utils::vectors::v14_bodies();
    for spec in [102, 137, 147] {
        let bytes =
            recorded.iter().find(|runtime| runtime.spec_version == spec).unwrap().metadata();
        let metadata = RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap();
        let RuntimeMetadata::V14(native) = &metadata.1 else { panic!("the metadata is V14") };
        measure(&format!("Finney spec {spec} V14"), &metadata.1, native, &[0]);
    }
    let metadata = finney::metadata();
    let native = finney::v16(&metadata);
    let versions: Vec<_> =
        native.extrinsic.transaction_extensions_by_version.keys().copied().collect();
    measure("Finney V16", &metadata.1, native, &versions);
}

fn measure(
    name: &str,
    metadata: &RuntimeMetadata,
    native: &impl ExtrinsicTypeInfo<TypeId = u32>,
    versions: &[u8],
) {
    let read = || Runtime::read(metadata).unwrap();
    shukuzo_test_utils::bench::bench(&format!("read the {name} runtime"), CALLS, read);

    let runtime = read();
    let envelope = || table::envelope(&runtime).unwrap();
    let library = || {
        let signature = native.extrinsic_signature_info().unwrap();
        let versions: Vec<_> = versions
            .iter()
            .map(|&version| {
                let extensions = native.extrinsic_extension_info(Some(version)).unwrap();
                let extensions = extensions.extension_ids.into_iter();
                let extensions: Vec<_> = extensions
                    .map(|extension| (extension.name.into_owned(), extension.id))
                    .collect();
                (version, extensions)
            })
            .collect();
        ([signature.address_id, signature.signature_id], versions)
    };
    let (components, versions) = library();
    assert_eq!(envelope().components[..2], components);
    assert_eq!(envelope().versions, versions);
    let declarations = format!("the {name} extrinsic declarations");
    shukuzo_test_utils::bench::bench(&format!("extract {declarations}"), CALLS, envelope);
    shukuzo_test_utils::bench::bench(
        &format!("extract {declarations} with frame-decode"),
        CALLS,
        library,
    );

    let [call, event] = schema::stored_outers(&runtime).unwrap();
    let types = &runtime.registry().types;
    shukuzo_test_utils::bench::bench(
        &format!("declare the {} types of the {name} runtime", types.len()),
        CALLS,
        || {
            types
                .iter()
                .map(|ty| {
                    let wire = runtime.tree(ty.id).unwrap();
                    columns::declare(
                        "value",
                        &Binding {
                            tree: &wire.root,
                            definitions: &wire.definitions,
                            outer: [call.as_ref(), event.as_ref()],
                        },
                    )
                })
                .collect::<Vec<_>>()
        },
    );
    let body = Body::try_new(metadata).unwrap();
    shukuzo_test_utils::bench::bench(&format!("compile the {name} extrinsic body"), CALLS, || {
        body.compile_selected(body.selected.clone())
    });
}
