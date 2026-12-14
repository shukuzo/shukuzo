//! Extrinsic tables from cold metadata and shared mappings beside their library components.

use crate::{envelope, view_cases};
use arrow::array::new_null_array;
use arrow::datatypes::DataType;
use frame_decode::extrinsics::{ExtrinsicExtensionInfo, ExtrinsicSignatureInfo, ExtrinsicTypeInfo};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, DecodeAll as _};
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::vectors::protected;
use std::collections::BTreeMap;
use std::io::Read as _;
use std::sync::Arc;

const CALLS: u32 = 16;

type Declarations<'a> = (ExtrinsicSignatureInfo<u32>, Vec<(u8, ExtrinsicExtensionInfo<'a, u32>)>);

pub(crate) fn run() {
    for spec in [102, 137, 147] {
        let mut bytes = Vec::new();
        let _ = flate2::read::GzDecoder::new(
            protected(format!("v14-bodies/metadata/{spec}.scale.gz")).as_slice(),
        )
        .read_to_end(&mut bytes)
        .unwrap();
        measure(
            Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap()),
            sp_crypto_hashing::blake2_256(&bytes),
            &format!("Finney spec {spec} V14"),
            &[0],
        );
    }
    let bytes = protected("shapes/finney/metadata.scale");
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap());
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("Finney V16 metadata") };
    let versions: Vec<_> =
        native.extrinsic.transaction_extensions_by_version.keys().copied().collect();
    measure(metadata, sp_crypto_hashing::blake2_256(&bytes), "Finney V16", &versions);
    for count in [0, 1, 16] {
        for versions in [1, 4] {
            let mut metadata = Arc::try_unwrap(envelope::metadata()).unwrap();
            let RuntimeMetadata::V16(native) = &mut metadata.1 else {
                panic!("generated V16 metadata")
            };
            let declaration = native.extrinsic.transaction_extensions[0].clone();
            native.extrinsic.transaction_extensions = (0..count)
                .map(|index| {
                    let mut declaration = declaration.clone();
                    declaration.identifier = format!("Extension{index}");
                    declaration
                })
                .collect();
            native.extrinsic.transaction_extensions_by_version = (0..versions)
                .map(|version| (version, (0..count).map(Compact).collect()))
                .collect::<BTreeMap<_, _>>();
            let versions: Vec<_> = (0..versions).collect();
            measure(
                Arc::new(metadata),
                [0xA5; 32],
                &format!("V16 with {count} extensions in {} versions", versions.len()),
                &versions,
            );
        }
    }
}

fn measure(
    metadata: Arc<RuntimeMetadataPrefixed>,
    identity: [u8; 32],
    name: &str,
    versions: &[u8],
) {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "the inputs contain V14 and V16 runtime metadata"
    )]
    let extract = || match &metadata.1 {
        RuntimeMetadata::V14(native) => declarations(native, versions),
        RuntimeMetadata::V16(native) => declarations(native, versions),
        _ => unreachable!("V14 and V16 extrinsic declarations"),
    };
    let source = Schema::try_new(Arc::clone(&metadata), &identity, &[]).unwrap();
    let (signature, extensions) = extract();
    let signer = source.address(signature.address_id).unwrap().1.signer();
    let expected = Table::try_from_schema(&source, signer).unwrap();
    let columns = expected.types().columns();
    assert_eq!(columns[0].0, signature.address_id);
    assert_eq!(columns[1].0, signature.signature_id);
    let declared: Vec<_> = extensions
        .iter()
        .flat_map(|(version, info)| {
            info.extension_ids
                .iter()
                .map(move |extension| (format!("{version}::{}", extension.name), extension.id))
        })
        .collect();
    assert_eq!(columns.len(), 3 + declared.len());
    for ((id, field), (name, declared)) in columns[3..].iter().zip(&declared) {
        assert_eq!(id, declared);
        assert_eq!(field.name(), name);
    }
    let DataType::Struct(fields) = expected.field().data_type() else {
        panic!("extrinsics have one struct field")
    };
    assert_eq!(fields.len(), 6);
    assert_eq!(fields[0].name(), "preamble");
    assert_eq!(fields[4].name(), "extensions");
    assert_eq!(fields[5].name(), "signed_account");
    assert_eq!(view_cases::construct(expected.field()), **expected.field());
    let cold = || Table::try_new(Arc::clone(&metadata), &identity).unwrap().unwrap();
    let shared = || Table::try_from_schema(&source, signer).unwrap();
    for table in [cold(), shared()] {
        assert_eq!(table.field(), expected.field());
        assert_eq!(table.types().columns(), columns);
        assert_eq!(table.types().identity(), identity);
        assert_eq!(table.account(), expected.account());
        assert!(table.compatible(&expected));
        for count in [0, 1, 16] {
            let inputs = vec![None; count];
            let decoded = table.rows(&inputs, &mut Charge::default()).unwrap();
            let expected = new_null_array(table.field().data_type(), count);
            assert_eq!(decoded.as_ref(), expected.as_ref());
        }
    }
    bench(&format!("prepare the {name} extrinsic table from metadata"), CALLS, cold);
    bench(&format!("prepare the {name} extrinsic table from a shared schema"), CALLS, shared);
    bench(
        &format!("extract the {name} signature and extension declarations with frame-decode"),
        CALLS,
        extract,
    );
    bench(&format!("assemble the {name} extrinsic field with arrow"), CALLS, || {
        view_cases::construct(expected.field())
    });
}

fn declarations<'a>(
    native: &'a impl ExtrinsicTypeInfo<TypeId = u32>,
    versions: &[u8],
) -> Declarations<'a> {
    (
        native.extrinsic_signature_info().unwrap(),
        versions
            .iter()
            .map(|&version| (version, native.extrinsic_extension_info(Some(version)).unwrap()))
            .collect(),
    )
}
