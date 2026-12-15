//! Extrinsic tables from cold metadata and shared mappings beside their library components.

use std::collections::BTreeMap;
use std::io::Read as _;
use std::sync::Arc;

use arrow::datatypes::DataType;
use frame_decode::extrinsics::{ExtrinsicExtensionInfo, ExtrinsicSignatureInfo, ExtrinsicTypeInfo};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, DecodeAll as _};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::Runtime;

use crate::envelope::{self, Extrinsics};
use crate::view_cases;

const CALLS: u32 = 16;

type Declarations<'a> = (ExtrinsicSignatureInfo<u32>, Vec<(u8, ExtrinsicExtensionInfo<'a, u32>)>);

pub(crate) fn run() {
    for spec in [102, 137, 147] {
        let mut bytes = Vec::new();
        let _ = flate2::read::GzDecoder::new(
            shukuzo_test_utils::vectors::protected(format!("v14-bodies/metadata/{spec}.scale.gz"))
                .as_slice(),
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
    let bytes = shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale");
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
    _identity: [u8; 32],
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
    let runtime = Runtime::read(&metadata.1).unwrap();
    let (_, extensions) = extract();
    let expected = Extrinsics::from_runtime(&runtime);
    assert_eq!(expected.wire.root.versions.len(), extensions.len());
    for ((version, members), (expected_version, info)) in
        expected.wire.root.versions.iter().zip(&extensions)
    {
        assert_eq!(version, expected_version);
        assert_eq!(members.len(), info.extension_ids.len());
        for ((name, _), extension) in members.iter().zip(&info.extension_ids) {
            assert_eq!(name.as_str(), extension.name.as_ref());
        }
    }
    let DataType::Struct(fields) = expected.body.field().data_type() else {
        panic!("extrinsics have one struct field")
    };
    assert_eq!(fields.len(), 5);
    assert_eq!(fields[0].name(), "preamble");
    assert_eq!(fields[4].name(), "extensions");
    assert_eq!(view_cases::construct(expected.body.field()), **expected.body.field());
    let cold = || Extrinsics::from_metadata(&metadata.1);
    let shared = || Extrinsics::from_runtime(&runtime);
    for table in [cold(), shared()] {
        assert_eq!(table.body.field(), expected.body.field());
        assert_eq!(table.wire, expected.wire);
        assert_eq!(table.signer.unique(), expected.signer.unique());
        for count in [0, 1, 16] {
            let inputs = vec![None; count];
            let decoded = table.body.decode(&inputs, &mut Charge::default()).unwrap();
            let expected = arrow::array::new_null_array(table.body.field().data_type(), count);
            assert_eq!(decoded.as_ref(), expected.as_ref());
        }
    }
    shukuzo_test_utils::bench::bench(
        &format!("prepare the {name} extrinsic table from metadata"),
        CALLS,
        cold,
    );
    shukuzo_test_utils::bench::bench(
        &format!("prepare the {name} extrinsic table from a shared runtime"),
        CALLS,
        shared,
    );
    shukuzo_test_utils::bench::bench(
        &format!("extract the {name} signature and extension declarations with frame-decode"),
        CALLS,
        extract,
    );
    shukuzo_test_utils::bench::bench(
        &format!("assemble the {name} extrinsic field with arrow"),
        CALLS,
        || view_cases::construct(expected.body.field()),
    );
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
