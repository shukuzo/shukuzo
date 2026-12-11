use crate::history::tests::bodies;
use crate::history::{Scan, tests};
use arrow::array::AsArray as _;
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, UInt32Type};
use core::time::Duration;
use datafusion::common::ParamValues;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::physical_plan::{ExecutionPlan as _, collect};
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use shukuzo_store::schema::Selected;
use shukuzo_test_support::runtime::metadata_code;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

fn nodes(data: &DataType) -> usize {
    #[expect(clippy::wildcard_enum_match_arm, reason = "every Arrow primitive has one builder")]
    match data {
        DataType::Struct(fields) => {
            1 + fields.iter().map(|field| nodes(field.data_type())).sum::<usize>()
        }
        DataType::List(field) | DataType::FixedSizeList(field, _) => 1 + nodes(field.data_type()),
        _ => 1,
    }
}

#[tokio::test]
async fn generated_extrinsic_selections_build_only_requested_fields() {
    let state = BTreeMap::from([(
        CODE.to_vec(),
        metadata_code(
            1,
            1,
            bodies::metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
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
        true,
        &[],
        &[],
        false,
    );
    let mut observations = Vec::new();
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
        let _ = context
            .register_table(
                "complete",
                Arc::new(MemTable::try_new(full.schema(), vec![vec![full]]).unwrap()),
            )
            .unwrap();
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
            let mut scans = 0;
            let _ = physical.apply(|plan| {
                if let Some(scan) = plan.downcast_ref::<Scan>() {
                    scans += 1;
                    let value = scan.schema().fields().iter().find(|field| field.name() == "value").cloned();
                    let expected = value.as_ref().map_or(1, |field| nodes(field.data_type()));
                    let has_call = value.as_ref().is_some_and(|field| {
                        matches!(field.data_type(), DataType::Struct(fields) if fields.iter().any(|field| field.name() == "call"))
                    });
                    for input in &scan.source.inputs {
                        let Some(typed) = &input.typed else {
                            assert_eq!(columns, "index, block");
                            assert!(scan.source.selection.is_none());
                            observations.push((sql.clone(), !has_call && !calls));
                            continue;
                        };
                        let table = typed.declared.extrinsics.as_ref().unwrap();
                        let empty;
                        let held;
                        let selection = if typed.columns.as_ref().is_some_and(|columns| !columns.contains(&3)) {
                            empty = table.selection(&[]).unwrap();
                            Some(&empty)
                        } else if let Some(selection) = scan.source.selection.as_ref() {
                            held = crate::history::compiled(&selection.programs, &typed.declared.metadata).unwrap();
                            let Selected::Extrinsics { selection } = &*held else {
                                panic!("an extrinsic scan selects extrinsic programs");
                            };
                            Some(selection)
                        } else {
                            None
                        };
                        let decoded = match selection {
                            Some(selection) => table.rows_selection(&encoded_refs, selection, &mut shukuzo_core::memory::Charge::default()).unwrap(),
                            None => table.rows(&encoded_refs, &mut shukuzo_core::memory::Charge::default()).unwrap(),
                        };
                        let built = nodes(decoded.data_type());
                        println!("closed={closed} columns={columns} rows={} columns expected={expected} observed={built} call expected={calls} observed={has_call}", encoded.len());
                        observations.push((sql.clone(), built == expected && has_call == calls));
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            }).unwrap();
            let actual = collect(physical, context.task_ctx()).await.unwrap();
            let expected = context
                .sql(&format!("SELECT {columns} FROM complete {suffix}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let actual = concat_batches(&actual[0].schema(), &actual).unwrap();
            let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
            println!(
                "closed={closed} columns={columns} scans={scans} equality={}",
                actual == expected
            );
            observations.push((sql, scans > 0 && actual == expected));
        }
    }
    assert!(observations.iter().all(|(_, passed)| *passed), "{observations:#?}");
}

/// A store whose blocks after its first each hold one signed extrinsic, under a runtime that an
/// upgrade replaces with another metadata at block index `upgrade` when given.
fn ledger<const N: usize>(
    upgrade: Option<usize>,
) -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let address = || meta_type::<MultiAddress<AccountId32, u32>>();
    let code = |spec_version, storage| {
        BTreeMap::from([(
            CODE.to_vec(),
            metadata_code(spec_version, 1, bodies::metadata(address(), storage).into()),
        )])
    };
    let upgraded = vec![frame_metadata::v15::StorageEntryMetadata {
        name: "Upgraded",
        modifier: frame_metadata::v15::StorageEntryModifier::Default,
        ty: frame_metadata::v15::StorageEntryType::Plain(meta_type::<u32>()),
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
    let parent = code(1, Vec::new())[CODE].clone();
    let (directory, store, _, _) = tests::bootstrapped(
        parent,
        states,
        bodies,
        &tests::Setup { format: None, equal: true, snapshots: &[], aliases: &[], close: false },
    );
    // reason: every complete file range closes, so the scans read closed files and open blocks.
    while tests::close(&store).is_some() {}
    (directory, store)
}

/// A selection of extrinsic value paths is compiled once for each metadata identity its scans
/// read, whatever the number of blocks and files they read, and decodes every block with it.
#[tokio::test]
async fn value_paths_compile_once_per_metadata_identity() {
    async fn compiled<const N: usize>(upgrade: Option<usize>) -> usize {
        let (_directory, store) = ledger::<N>(upgrade);
        let mut session = tests::session(&store, 64 << 20).await;
        session.state_mut().config_mut().options_mut().execution.target_partitions = 8;
        let (logical, _) = session
            .prepare(
                "SELECT block, index, call.name AS name FROM extrinsics WHERE block > 4093 ORDER BY block, index",
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .unwrap();
        let physical = session.state().create_physical_plan(&logical).await.unwrap();
        let mut programs = 0;
        let _ = physical
            .apply(|plan| {
                if let Some(scan) = plan.downcast_ref::<Scan>() {
                    programs += scan.source.selection.as_ref().unwrap().programs.len();
                    let count = scan.properties().output_partitioning().partition_count();
                    assert_eq!(count, if N > 64 { 8 } else { 1 });
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        let batches = collect(physical, session.state().task_ctx()).await.unwrap();
        let rows = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(rows.num_rows(), N - 1);
        assert_eq!(rows.column(2).null_count(), 0);
        let blocks = rows.column(0).as_primitive::<UInt32Type>();
        assert!(blocks.values().iter().copied().eq(4094..4093 + u32::try_from(N).unwrap()));
        programs
    }
    assert_eq!(compiled::<2>(None).await, 1);
    assert_eq!(compiled::<17>(None).await, 1);
    assert_eq!(compiled::<33>(None).await, 1);
    assert_eq!(compiled::<33>(Some(16)).await, 2);
    assert_eq!(compiled::<129>(Some(64)).await, 2);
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
    tokio::time::timeout(Duration::from_secs(5), async {
        while left_pool.reserved() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(schema.field_with_name("call").unwrap().data_type(), DataType::Struct(_)));
}
