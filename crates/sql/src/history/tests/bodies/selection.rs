use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, UInt32Type};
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

/// A store whose blocks after its first each hold one signed extrinsic, under a runtime that an
/// upgrade replaces with another metadata at block index `upgrade` when given.
fn ledger<const N: usize>(
    upgrade: Option<usize>,
) -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let address = || scale_info::meta_type::<MultiAddress<AccountId32, u32>>();
    let code = |spec_version, storage| {
        BTreeMap::from([(
            sp_storage::well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(
                spec_version,
                1,
                bodies::metadata(address(), storage).into(),
            ),
        )])
    };
    let upgraded = vec![frame_metadata::v15::StorageEntryMetadata {
        name: "Upgraded",
        modifier: frame_metadata::v15::StorageEntryModifier::Default,
        ty: frame_metadata::v15::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
        default: 0_u32.encode(),
        docs: Vec::new(),
    }];
    let states = (0..N)
        .map(|block| {
            if upgrade.is_some_and(|upgrade| block >= upgrade) {
                code(2, upgraded.clone())
            } else {
                code(1, Vec::new())
            }
        })
        .collect();
    let bodies: [Vec<OpaqueExtrinsic>; N] = core::array::from_fn(|block| match block {
        0 => Vec::new(),
        block => {
            let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Signed(
                MultiAddress::Id(AccountId32::new([3; 32])),
                [9; 64],
                (),
            )
            .encode();
            bytes.extend(bodies::Call::Ledger(bodies::Ledger::Store(block as u64)).encode());
            vec![OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()]
        }
    });
    let parent = code(1, Vec::new())[sp_storage::well_known_keys::CODE].clone();
    let (directory, store, _, _) = tests::bootstrapped(
        parent,
        states,
        bodies,
        &tests::Setup { format: Some(42), snapshots: &[], close: false },
    );
    // reason: every complete file range closes, so the scans read closed files and open blocks.
    while tests::close(&store).is_some() {}
    (directory, store)
}

#[tokio::test]
async fn value_paths_compile_once_per_metadata_identity() {
    let check = async |count: usize, (_directory, store)| {
        let mut session = tests::session(&store, 64 << 20).await;
        let rows = tests::rows(
            &mut session,
            "SELECT block, extrinsic, address.tag AS tag FROM extrinsics WHERE block > 4093 ORDER BY block, extrinsic",
        ).await;
        assert_eq!(rows.num_rows(), count - 1);
        assert_eq!(rows.column(2).null_count(), 0);
        let blocks = rows.column(0).as_primitive::<UInt32Type>();
        assert!(blocks.values().iter().copied().eq(4094..4093 + u32::try_from(count).unwrap()));
    };
    check(33, ledger::<33>(Some(16))).await;
    check(129, ledger::<129>(Some(64))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wide_body_buffers_keep_their_statement_after_cancellation() {
    let (_directory, store) = ledger::<5>(None);
    let left = tests::session(&store, 64 << 20).await;
    let right = tests::session(&store, 64 << 20).await;
    let left_pool = Arc::clone(&left.state().runtime_env().memory_pool);
    let right_pool = Arc::clone(&right.state().runtime_env().memory_pool);
    let sql = "SELECT block, extrinsic, address, extensions
               FROM extrinsics WHERE block BETWEEN 4094 AND 4097 ORDER BY block";
    let one = tokio::task::spawn_blocking(move || {
        let mut reader = left.execute(sql, Vec::new()).unwrap();
        let fields = reader.schema();
        let first = reader.next().unwrap().unwrap();
        assert!(Arc::ptr_eq(&fields, &first.schema()));
        let address = first.column_by_name("address").unwrap().as_struct();
        let account = address.column_by_name("Id").unwrap().as_string_view();
        let expected = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
            &AccountId32::new([3; 32]),
            42_u16.into(),
        );
        assert_eq!(account.value(0), expected);
        let retained = account.views().inner().clone();
        (fields, retained)
    });
    let all = tokio::task::spawn_blocking(move || {
        let mut expected = 4094;
        for batch in right.execute(sql, Vec::new()).unwrap() {
            let batch = batch.unwrap();
            let blocks = batch.column(0).as_primitive::<UInt32Type>();
            for &block in blocks.values() {
                assert_eq!(block, expected);
                expected += 1;
            }
        }
        assert_eq!(expected, 4098);
    });
    let (schema, retained) = one.await.unwrap();
    all.await.unwrap();
    assert_eq!(right_pool.reserved(), 0);
    assert!(!retained.is_empty());
    assert!(left_pool.reserved() >= retained.len());
    drop(retained);
    assert_eq!(left_pool.reserved(), 0);
    assert!(matches!(schema.field_with_name("address").unwrap().data_type(), DataType::Struct(_)));
}
