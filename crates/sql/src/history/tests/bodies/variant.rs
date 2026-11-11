use crate::history::tests::bodies;
use crate::history::{Scan, tests};
use crate::session::Session;
use crate::variant::Variant;
use arrow::array::{Array as _, AsArray as _};
use arrow::util::display::array_value_to_string;
use datafusion::common::ParamValues;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::physical_plan::collect;
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use shukuzo_test_support::runtime::metadata_code;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;

/// A session over one block of three extrinsics: `Ledger.Empty`, then `Ledger.Store(u64::MAX)`
/// twice.
async fn ledger() -> (impl Sized, Session) {
    let state = BTreeMap::from([(
        CODE.to_vec(),
        metadata_code(
            1,
            1,
            bodies::metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
        ),
    )]);
    let body = [
        (Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4), bodies::Ledger::Empty),
        (
            Preamble::Signed(MultiAddress::Id(AccountId32::new([3; 32])), [9; 64], ()),
            bodies::Ledger::Store(u64::MAX),
        ),
        (Preamble::Signed(MultiAddress::Index(3), [9; 64], ()), bodies::Ledger::Store(u64::MAX)),
    ]
    .into_iter()
    .map(|(preamble, call)| {
        let mut bytes = preamble.encode();
        bytes.extend(bodies::Call::Ledger(call).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    })
    .collect();
    let (directory, store, _, _) = tests::imported(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), body, Vec::new()],
        None,
        true,
        &[],
        &[],
        false,
    );
    let session = tests::session(&store, 64 << 20).await;
    (directory, session)
}

fn decodes(session: &Session) -> usize {
    session
        .state()
        .scalar_functions()
        .get("variant")
        .unwrap()
        .inner()
        .downcast_ref::<Variant>()
        .unwrap()
        .decodes()
}

async fn refusal(session: &Session, sql: &str) -> String {
    match session.prepare(sql, ParamValues::List(Vec::new()), false).await {
        Ok(_) => panic!("{sql} planned"),
        Err(error) => shukuzo_core::error::report(&error),
    }
}

#[tokio::test]
async fn types_one_call_variant_and_is_null_for_others() {
    let (_directory, mut session) = ledger().await;
    let rows = tests::rows(
        &mut session,
        "SELECT index, call.pallet AS pallet, call.name AS name FROM extrinsics WHERE block = 4094 ORDER BY index",
    )
    .await;
    assert_eq!(rows.num_rows(), 3);
    assert_eq!(decodes(&session), 0, "selecting pallet and name decodes no variant");
    let rows = tests::rows(
        &mut session,
        "SELECT index, variant(call, 'Ledger', 'Store') AS stored, variant(call, 'Ledger', 'Empty') AS empty \
         FROM extrinsics WHERE block = 4094 ORDER BY index",
    )
    .await;
    let (stored, empty) = (rows.column(1), rows.column(2));
    assert_eq!((0..3).map(|row| stored.is_null(row)).collect::<Vec<_>>(), [true, false, false]);
    assert_eq!((0..3).map(|row| empty.is_null(row)).collect::<Vec<_>>(), [false, true, true]);
    for row in 1..3 {
        assert!(array_value_to_string(stored, row).unwrap().contains(&u64::MAX.to_string()));
    }
    // One metadata identity in one batch: one decode for each of the two calls.
    assert_eq!(decodes(&session), 2);
}

#[tokio::test]
async fn refuses_what_planning_cannot_type() {
    let (_directory, session) = ledger().await;
    for (sql, message) in [
        (
            "SELECT variant(call, call.pallet, 'Store') FROM extrinsics",
            "variant: the pallet and the variant name are string literals",
        ),
        (
            "SELECT variant(signed_account, 'Ledger', 'Store') FROM extrinsics",
            "variant: the first argument is not a call or event value",
        ),
        (
            "SELECT variant(call, 'Ledger', 'Missing') FROM extrinsics",
            "variant: the head's runtime declares no call Ledger.Missing",
        ),
        (
            "SELECT variant(call, 'Staking', 'Store') FROM extrinsics",
            "variant: the head's runtime declares no call Staking.Store",
        ),
    ] {
        let report = refusal(&session, sql).await;
        assert!(report.contains(message), "{sql}: {report}");
    }
    assert_eq!(decodes(&session), 0);
}

/// Blocks 4094 and 4095 give `Ledger.Store` different SCALE indices, while its Arrow fields
/// stay alike: each run of one batch decodes under the metadata its rows name.
#[tokio::test]
async fn a_batch_spanning_two_metadata_decodes_each_run_under_its_own() {
    let first = bodies::metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let second = bodies::calling::<reindexed::Ledger, reindexed::Call>(
        meta_type::<MultiAddress<AccountId32, u32>>(),
        Vec::new(),
    );
    let expected_identities = [first.clone(), second.clone()].map(|metadata| {
        let metadata: frame_metadata::RuntimeMetadataPrefixed = metadata.into();
        sp_core::hashing::blake2_256(&metadata.encode())
    });
    assert_ne!(expected_identities[0], expected_identities[1]);
    let state = |spec, metadata: frame_metadata::v15::RuntimeMetadataV15| {
        BTreeMap::from([(CODE.to_vec(), metadata_code(spec, 1, metadata.into()))])
    };
    let extrinsic = |call: Vec<u8>| {
        let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4).encode();
        bytes.extend(call);
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let (_directory, store, _, _) = tests::imported(
        vec![state(1, first), state(2, second.clone()), state(2, second)],
        [
            Vec::new(),
            vec![extrinsic(bodies::Call::Ledger(bodies::Ledger::Store(17)).encode())],
            vec![extrinsic(reindexed::Call::Ledger(reindexed::Ledger::Store(29)).encode())],
        ],
        None,
        true,
        &[],
        &[],
        false,
    );
    let session = tests::session(&store, 64 << 20).await;
    let (logical, _) = session
        .prepare(
            "SELECT block, call.metadata_identity AS identity, variant(call, 'Ledger', 'Store') AS stored \
             FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    let mut runs = Vec::new();
    let _ = physical
        .apply(|plan| {
            if let Some(scan) = plan.downcast_ref::<Scan>() {
                for input in &scan.source.inputs {
                    let typed = &input.typed;
                    let typed = typed.as_ref().unwrap();
                    assert!(
                        typed.extrinsics.is_some(),
                        "the range is typed by its newest metadata"
                    );
                    runs.extend(typed.runs.iter().map(|run| run.blocks.clone()));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(
        runs,
        [4093..=4094, 4095..=4095],
        "one range holds both runs, the first from the state before it"
    );
    let batches = collect(physical, session.state().task_ctx()).await.unwrap();
    let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let identities = rows.column(1).as_fixed_size_binary();
    assert_eq!(rows.num_rows(), 2);
    assert_eq!(
        rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values().as_ref(),
        &[4094, 4095]
    );
    for (row, identity) in expected_identities.iter().enumerate() {
        assert_eq!(identities.value(row), identity);
    }
    assert_eq!(
        (0..2).map(|row| rows.column(2).is_valid(row)).collect::<Vec<_>>(),
        [true, true],
        "each row's variant decodes under its own metadata"
    );
    let stored = rows.column(2).as_struct();
    assert_eq!(stored.num_columns(), 1);
    assert_eq!(stored.fields()[0].name(), "_0");
    assert_eq!(stored.column(0).null_count(), 0);
    assert_eq!(
        stored.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values().as_ref(),
        &[17, 29]
    );
}

/// The ledger's calls after an upgrade that gave `Store` a second field.
#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod upgraded;

/// A store whose block 4094 holds `Ledger.Store(1)` under a runtime whose `Ledger.Store` has one
/// field and whose block 4095, the head, holds `Ledger.Store(2, true)` under the head's runtime,
/// which added a second; with the two calls' encodings.
fn upgraded_ledger() -> (impl Sized, std::sync::Arc<shukuzo_store::Store>, Vec<u8>, Vec<u8>) {
    let address = || meta_type::<MultiAddress<AccountId32, u32>>();
    let state = |spec, metadata: frame_metadata::v15::RuntimeMetadataV15| {
        BTreeMap::from([(CODE.to_vec(), metadata_code(spec, 1, metadata.into()))])
    };
    let preamble = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4).encode();
    let extrinsic = |call: Vec<u8>| {
        OpaqueExtrinsic::from_bytes(&[preamble.clone(), call].concat().encode()).unwrap()
    };
    let older = bodies::Call::Ledger(bodies::Ledger::Store(1)).encode();
    let newer = upgraded::Call::Ledger(upgraded::Ledger::Store(2, true)).encode();
    let (directory, store, _, _) = tests::imported(
        vec![
            state(1, bodies::metadata(address(), Vec::new())),
            state(2, bodies::calling::<upgraded::Ledger, upgraded::Call>(address(), Vec::new())),
            state(2, bodies::calling::<upgraded::Ledger, upgraded::Call>(address(), Vec::new())),
        ],
        [Vec::new(), vec![extrinsic(older.clone())], vec![extrinsic(newer.clone())]],
        None,
        true,
        &[],
        &[],
        false,
    );
    (directory, store, older, newer)
}

/// Block 4094 stores under a runtime whose `Ledger.Store` has one field and block 4095 under
/// the head's, which added a second: the head's fields type the result, the older row supplies
/// the field both declare alike and leaves the other NULL, and its encoded bytes stay readable.
#[tokio::test]
async fn types_by_the_heads_fields_and_leaves_fields_a_rows_runtime_lacks_null() {
    let (_directory, store, older, newer) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, call.encoded AS encoded, variant(call, 'Ledger', 'Store') AS stored \
         FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(rows.num_rows(), 2);
    let encoded =
        arrow::compute::cast(rows.column(1), &arrow::datatypes::DataType::Binary).unwrap();
    let encoded = encoded.as_binary::<i32>();
    assert_eq!(
        (encoded.value(0), encoded.value(1)),
        (&older[..], &newer[..]),
        "every row keeps its encoded bytes"
    );
    let stored = rows.column(2).as_struct();
    assert_eq!(stored.num_columns(), 2, "the head's fields type the result");
    assert_eq!(stored.null_count(), 0, "both rows declare Ledger.Store");
    let amount =
        arrow::compute::cast(stored.column(0), &arrow::datatypes::DataType::UInt64).unwrap();
    let amount = amount.as_primitive::<arrow::datatypes::UInt64Type>();
    assert_eq!((amount.value(0), amount.value(1)), (1, 2));
    let flag = stored.column(1);
    assert!(flag.is_null(0), "the older runtime declares no second field, so it is NULL");
    assert!(flag.is_valid(1));
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod reindexed;
