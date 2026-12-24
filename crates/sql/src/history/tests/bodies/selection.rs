use std::collections::BTreeMap;

use arrow::datatypes::DataType;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan as _;
use parity_scale_codec::Encode as _;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};

use crate::history::Scan;
use crate::history::tests::{self, bodies};

#[tokio::test]
async fn generated_extrinsic_selections_build_only_requested_fields() {
    let state = BTreeMap::from([(
        sp_storage::well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(
            1,
            1,
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new())
                .into(),
        ),
    )]);
    let encoded: Vec<_> = [
        Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4),
        Preamble::Signed(MultiAddress::Id(AccountId32::new([3; 32])), [9; 64], ()),
        Preamble::Signed(MultiAddress::Raw(vec![4; 33]), [9; 64], ()),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, preamble)| {
        let mut bytes = preamble.encode();
        let call = if index == 0 { bodies::Ledger::Empty } else { bodies::Ledger::Store(u64::MAX) };
        bytes.extend(bodies::Call::Ledger(call).encode());
        bytes.encode()
    })
    .collect();
    let encoded_refs: Vec<_> = encoded.iter().map(|bytes| Some(bytes.as_slice())).collect();
    let (_directory, store, _, _) = tests::imported(
        vec![state.clone(), state.clone(), state],
        [
            Vec::new(),
            encoded.iter().map(|bytes| OpaqueExtrinsic::from_bytes(bytes).unwrap()).collect(),
            Vec::new(),
        ],
        Some(42),
        &[],
        false,
    );
    let names = |data: &DataType| {
        let value = arrow::datatypes::Field::new("value", data.clone(), true);
        arrow::datatypes::Schema::new(vec![value])
            .flattened_fields()
            .into_iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    };
    for closed in [false, true] {
        if closed {
            let _ = tests::close(&store).unwrap();
        }
        let mut session = tests::session(&store, 64 << 20).await;
        let full = tests::rows(
            &mut session,
            "SELECT block, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic",
        )
        .await;
        let context = tests::context(&session);
        let _ = context.register_batch("complete", full).unwrap();
        for (columns, extensions) in [
            ("block, extrinsic, address.\"Id\" AS signer", false),
            ("extrinsic, block", false),
            ("extensions, extrinsic", true),
            ("block, extrinsic, address, extensions", true),
        ] {
            let suffix = "WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic";
            let sql = format!("SELECT {columns} FROM extrinsics {suffix}");
            let (logical, _) = session.prepare(&sql, Vec::new(), false).await.unwrap();
            let physical = session.state().create_physical_plan(&logical).await.unwrap();
            let mut scanned = false;
            let _ = physical
                .apply(|plan| {
                    let Some(scan) = plan.downcast_ref::<Scan>() else {
                        return Ok(TreeNodeRecursion::Continue);
                    };
                    scanned = true;
                    let schema = scan.schema();
                    let members: arrow::datatypes::Fields = schema
                        .fields()
                        .iter()
                        .filter(|field| matches!(field.name().as_str(), "address" | "extensions"))
                        .cloned()
                        .collect();
                    let has_extensions = members.find("extensions").is_some();
                    let value = &DataType::Struct(members);
                    assert_eq!(has_extensions, extensions, "{sql}");
                    if scan.source.inputs.iter().all(|input| input.typed.is_none()) {
                        assert_eq!(columns, "extrinsic, block");
                        assert!(scan.source.selection.is_none());
                    } else {
                        let recipe = tests::recipe(scan, &mut None, 4094);
                        let crate::history::decode::Recipe::Body { projection, blocks: _ } =
                            recipe.as_ref()
                        else {
                            panic!("an extrinsic scan compiles body projections");
                        };
                        let mut charge = shukuzo_core::memory::Charge::default();
                        if let Some(body) = crate::history::decode::tests::body(projection) {
                            let decoded = body.decode(&encoded_refs, &mut charge).unwrap();
                            assert_eq!(names(decoded.data_type()), names(value), "{sql}");
                        } else {
                            assert!(
                                matches!(value, DataType::Struct(fields) if fields.is_empty()),
                                "{sql}"
                            );
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            assert!(scanned, "{sql}");
            let batches =
                datafusion::physical_plan::collect(physical, context.task_ctx()).await.unwrap();
            let actual = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            let expected = tests::runtimes::collect(
                &context,
                &format!("SELECT {columns} FROM complete {suffix}"),
            )
            .await;
            assert_eq!(actual, expected, "{sql}");
        }
    }
}
