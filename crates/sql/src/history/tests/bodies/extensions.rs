use std::collections::BTreeMap;

use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use frame_metadata::v16;
use parity_scale_codec::{Compact, Encode};
use scale_info::{MetaType, TypeInfo};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};

use crate::history::tests;
use crate::history::tests::bodies::{Call, Ledger};

fn runtime(spec: u32, payload: MetaType) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let extension = |ty| v16::TransactionExtensionMetadata {
        identifier: "Probe",
        ty,
        implicit: scale_info::meta_type::<()>(),
    };
    let native = v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            call_ty: scale_info::meta_type::<Call>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            transaction_extensions_by_version: BTreeMap::from([
                (0, vec![Compact(0)]),
                (1, vec![Compact(1)]),
            ]),
            transaction_extensions: vec![
                extension(payload),
                extension(scale_info::meta_type::<bool>()),
            ],
        },
        Vec::new(),
        v16::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: scale_info::meta_type::<()>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v16::CustomMetadata { map: BTreeMap::new() },
    );
    BTreeMap::from([(
        sp_storage::well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(spec, 1, native.into()),
    )])
}

fn body<T: Encode>(payload: T) -> Vec<OpaqueExtrinsic> {
    let mut bytes = Preamble::<(), (), _>::General(0, payload).encode();
    bytes.extend(Call::Ledger(Ledger::Empty).encode());
    vec![OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()]
}

#[derive(Encode, TypeInfo)]
struct Before {
    amount: u16,
    unused: u16,
}

#[derive(Encode, TypeInfo)]
struct Wider {
    amount: u32,
    unused: bool,
}

#[derive(Encode, TypeInfo)]
struct Different {
    amount: bool,
    unused: bool,
}

#[tokio::test]
async fn extension_alignment_follows_the_version_and_projected_member() {
    let first = runtime(1, scale_info::meta_type::<Before>());
    let latest = runtime(3, scale_info::meta_type::<Different>());
    let (_directory, store, _, _) = tests::bootstrapped(
        first[sp_storage::well_known_keys::CODE].clone(),
        vec![first, runtime(2, scale_info::meta_type::<Wider>()), latest.clone(), latest],
        [
            Vec::new(),
            body(Before { amount: 11, unused: 7 }),
            body(Wider { amount: 70_000, unused: false }),
            body(Different { amount: true, unused: false }),
        ],
        &tests::Setup { format: None, snapshots: &[], close: false },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let read = |name: &str, last| {
        format!(
            "SELECT extensions['0']['Probe']['amount'] FROM {name} WHERE block BETWEEN 4094 AND {last} ORDER BY block"
        )
    };
    let rows = tests::rows(&mut session, &read("extrinsics", 4095)).await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[11, 70_000]);
    for name in ["extrinsics", "public.extrinsics"] {
        let error = session
            .prepare(&read(name, 4096), Vec::new(), false)
            .await
            .expect_err("the selected extension member changes incompatibly");
        let message = shukuzo_core::error::report(&error);
        let path = format!("cannot read {name}.extensions.0.Probe.amount");
        for expected in [path.as_str(), "block 4096", "spec 2", "spec 3"] {
            assert!(message.contains(expected), "{message}");
        }
    }
}
