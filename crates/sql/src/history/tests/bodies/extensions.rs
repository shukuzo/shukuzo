use crate::history::tests;
use crate::history::tests::bodies::{Call, Ledger};
use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use datafusion::common::ParamValues;
use frame_metadata::v16;
use parity_scale_codec::{Compact, Encode};
use scale_info::{MetaType, TypeInfo, meta_type};
use shukuzo_test_support::runtime::metadata_code;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;

fn runtime(spec: u32, payload: MetaType) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let extension = |ty| v16::TransactionExtensionMetadata {
        identifier: "Probe",
        ty,
        implicit: meta_type::<()>(),
    };
    let native = v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: meta_type::<MultiAddress<AccountId32, u32>>(),
            call_ty: meta_type::<Call>(),
            signature_ty: meta_type::<[u8; 64]>(),
            transaction_extensions_by_version: BTreeMap::from([
                (0, vec![Compact(0)]),
                (1, vec![Compact(1)]),
            ]),
            transaction_extensions: vec![extension(payload), extension(meta_type::<bool>())],
        },
        Vec::new(),
        v16::OuterEnums {
            call_enum_ty: meta_type::<Call>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        v16::CustomMetadata { map: BTreeMap::new() },
    );
    BTreeMap::from([(CODE.to_vec(), metadata_code(spec, 1, native.into()))])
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
    let first = runtime(1, meta_type::<Before>());
    let latest = runtime(3, meta_type::<Different>());
    let (_directory, store, _, _) = tests::bootstrapped(
        first[CODE].clone(),
        vec![first, runtime(2, meta_type::<Wider>()), latest.clone(), latest],
        [
            Vec::new(),
            body(Before { amount: 11, unused: 7 }),
            body(Wider { amount: 70_000, unused: false }),
            body(Different { amount: true, unused: false }),
        ],
        &tests::Setup { format: None, equal: true, snapshots: &[], aliases: &[], close: false },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let read = |last| {
        format!(
            "SELECT extensions['variants']['0']['Probe']['amount'] FROM extrinsics WHERE block BETWEEN 4094 AND {last} ORDER BY block"
        )
    };
    let rows = tests::rows(&mut session, &read(4095)).await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[11, 70_000]);
    let error = session
        .prepare(&read(4096), ParamValues::List(Vec::new()), false)
        .await
        .err()
        .expect("the selected extension member changes incompatibly");
    let message = shukuzo_core::error::report(&error);
    for expected in ["extensions.variants.0.Probe.amount", "block 4096", "spec 2", "spec 3"] {
        assert!(message.contains(expected), "{message}");
    }
}
