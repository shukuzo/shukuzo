use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, UInt32Type};
use datafusion::common::ParamValues;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan as _;
use parity_scale_codec::Encode as _;
use shukuzo_store::schema::Selected;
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
        None,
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
            "SELECT block, index, preamble, address, signature, call, extensions, signed_account FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block, index",
        )
        .await;
        let context = tests::context(&session);
        let _ = context.register_batch("complete", full).unwrap();
        for (columns, calls) in [
            ("block, index, signed_account", false),
            ("index, block", false),
            ("call.name AS amount, signed_account, index", true),
            ("block, index, preamble, address, signature, call, extensions, signed_account", true),
        ] {
            let suffix = "WHERE block BETWEEN 4094 AND 4095 ORDER BY block, index";
            let sql = format!("SELECT {columns} FROM extrinsics {suffix}");
            let (logical, _) =
                session.prepare(&sql, ParamValues::List(Vec::new()), false).await.unwrap();
            let physical = session.state().create_physical_plan(&logical).await.unwrap();
            let mut scanned = false;
            let _ = physical
                .apply(|plan| {
                    let Some(scan) = plan.downcast_ref::<Scan>() else {
                        return Ok(TreeNodeRecursion::Continue);
                    };
                    scanned = true;
                    let schema = scan.schema();
                    let value = schema
                        .fields()
                        .find("value")
                        .map_or(&DataType::Null, |(_, field)| field.data_type());
                    let has_call =
                        matches!(value, DataType::Struct(fields) if fields.find("call").is_some());
                    assert_eq!(has_call, calls, "{sql}");
                    for input in &scan.source.inputs {
                        let Some(typed) = &input.typed else {
                            assert_eq!(columns, "index, block");
                            assert!(scan.source.selection.is_none());
                            continue;
                        };
                        let table = typed.declared.extrinsics.as_ref().unwrap();
                        let mut charge = shukuzo_core::memory::Charge::default();
                        let decoded = if typed
                            .columns
                            .as_ref()
                            .is_some_and(|columns| !columns.contains(&3))
                        {
                            table.rows_selection(
                                &encoded_refs,
                                &table.selection(&[]).unwrap(),
                                &mut charge,
                            )
                        } else if let Some(selection) = &scan.source.selection {
                            let held = crate::history::compiled(
                                &selection.programs,
                                &typed.declared.identity,
                            )
                            .unwrap();
                            let Selected::Extrinsics { selection } = &*held else {
                                panic!("an extrinsic scan selects extrinsic programs");
                            };
                            table.rows_selection(&encoded_refs, selection, &mut charge)
                        } else {
                            table.rows(&encoded_refs, &mut charge)
                        }
                        .unwrap();
                        assert_eq!(names(decoded.data_type()), names(value), "{sql}");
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
        &tests::Setup { format: None, snapshots: &[], close: false },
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
            "SELECT block, index, call.name AS name FROM extrinsics WHERE block > 4093 ORDER BY block, index",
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
    let sql = "SELECT block, index, preamble, address, signature, call, extensions, signed_account
               FROM extrinsics WHERE block BETWEEN 4094 AND 4097 ORDER BY block";
    let (left, right) = futures::try_join!(
        left.execute(sql, ParamValues::List(Vec::new())),
        right.execute(sql, ParamValues::List(Vec::new())),
    )
    .unwrap();
    let one = tokio::task::spawn_blocking(move || {
        let mut reader = left;
        let fields = reader.schema();
        let first = reader.next().unwrap().unwrap();
        assert!(Arc::ptr_eq(&fields, &first.schema()));
        let call = first.column_by_name("call").unwrap().as_struct();
        let bytes = call.column_by_name("encoded").unwrap().as_binary_view();
        let expected = bodies::Call::Ledger(bodies::Ledger::Store(1)).encode();
        assert_eq!(bytes.value(0), expected);
        let retained = bytes.views().inner().clone();
        (fields, retained)
    });
    let all = tokio::task::spawn_blocking(move || {
        let mut expected = 4094;
        for batch in right {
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
    assert!(matches!(schema.field_with_name("call").unwrap().data_type(), DataType::Struct(_)));
}
