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
    let (plan, _statement) = session.prepare(
        "SELECT index, variant(call, 'Ledger', 'Store') AS stored, variant(call, 'Ledger', 'Empty') AS empty FROM extrinsics WHERE block = 4094 ORDER BY index",
        ParamValues::List(Vec::new()), false,
    ).await.unwrap();
    let mut implementation = None;
    let _ = plan
        .apply(|node| {
            node.apply_expressions(|expression| {
                expression.apply(|part| {
                    if let datafusion::logical_expr::Expr::ScalarFunction(call) = part
                        && call.func.inner().is::<Variant>()
                    {
                        implementation = Some(call.func.clone());
                        return Ok(TreeNodeRecursion::Stop);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })
        .unwrap();
    let implementation = implementation.unwrap();
    let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
        .collect()
        .await
        .unwrap();
    let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let (stored, empty) = (rows.column(1), rows.column(2));
    assert_eq!((0..3).map(|row| stored.is_null(row)).collect::<Vec<_>>(), [true, false, false]);
    assert_eq!((0..3).map(|row| empty.is_null(row)).collect::<Vec<_>>(), [false, true, true]);
    for row in 1..3 {
        assert!(array_value_to_string(stored, row).unwrap().contains(&u64::MAX.to_string()));
    }
    // One metadata identity in one batch: one decode for each of the two calls.
    let variant = implementation.inner().downcast_ref::<Variant>().unwrap();
    assert_eq!(variant.decodes(), 2);
}

#[tokio::test]
async fn refuses_what_planning_cannot_type() {
    let (_directory, session) = ledger().await;
    for (sql, message) in [
        (
            "SELECT variant(call, call.pallet, 'Store') FROM extrinsics WHERE block = 4094",
            "variant: the pallet and the variant name are string literals",
        ),
        (
            "SELECT variant(address, 'Ledger', 'Store') FROM extrinsics WHERE block = 4094",
            "variant: the first argument is not a call or event value",
        ),
        (
            "SELECT variant(call, 'Ledger', 'Missing') FROM extrinsics WHERE block = 4094",
            "variant: no runtime of the requested blocks declares Ledger.Missing",
        ),
        (
            "SELECT variant(call, 'Staking', 'Store') FROM extrinsics WHERE block = 4094",
            "variant: no runtime of the requested blocks declares Staking.Store",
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
        &[],
        false,
    );
    let session = tests::session(&store, 64 << 20).await;
    let (logical, _) = session
        .prepare(
            "SELECT block, variant(call, 'Ledger', 'Store') AS stored \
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
                        typed.declared.extrinsics.is_some(),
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
        [4094..=4094, 4095..=4095],
        "one range holds both execution declarations within the written bounds"
    );
    let batches = collect(physical, session.state().task_ctx()).await.unwrap();
    let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(rows.num_rows(), 2);
    assert_eq!(
        rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values().as_ref(),
        &[4094, 4095]
    );
    assert_eq!(
        (0..2).map(|row| rows.column(1).is_valid(row)).collect::<Vec<_>>(),
        [true, true],
        "each row's variant decodes under its own metadata"
    );
    let stored = rows.column(1).as_struct();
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
        &[],
        false,
    );
    (directory, store, older, newer)
}

/// Positional payloads of different arity refuse before a row is read.
#[tokio::test]
async fn refuses_a_change_of_positional_arity() {
    let (_directory, store, older, newer) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT variant(call, 'Ledger', 'Store') FROM extrinsics WHERE block BETWEEN 4094 AND 4095",
        "SELECT variant(CASE WHEN earlier.index = later.index THEN earlier.call ELSE later.call END, 'Ledger', 'Store') \
         FROM extrinsics earlier CROSS JOIN extrinsics later \
         WHERE earlier.block = 4094 AND later.block = 4095",
    ] {
        let report = refusal(&session, sql).await;
        for expected in ["Ledger.Store", "4095", "spec 1", "spec 2"] {
            assert!(report.contains(expected), "{report}");
        }
    }
    let rows = tests::rows(
        &mut session,
        "SELECT block, call.encoded AS encoded FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    ).await;
    assert_eq!(rows.num_rows(), 2);
    let encoded =
        arrow::compute::cast(rows.column(1), &arrow::datatypes::DataType::Binary).unwrap();
    let encoded = encoded.as_binary::<i32>();
    assert_eq!(
        (encoded.value(0), encoded.value(1)),
        (&older[..], &newer[..]),
        "every row keeps its encoded bytes"
    );
}

#[tokio::test]
async fn a_variant_uses_its_input_occurrence() {
    let (_directory, store, _, _) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT variant(earlier.payload, 'Ledger', 'Store') AS first_call, \
                variant(later.call, 'Ledger', 'Store') AS second_call \
         FROM (SELECT call AS payload FROM extrinsics WHERE block = 4094) earlier \
         CROSS JOIN (SELECT call FROM extrinsics WHERE block = 4095) later",
        "SELECT variant(earlier.call, 'Ledger', 'Store'), variant(later.call, 'Ledger', 'Store') \
         FROM extrinsics earlier CROSS JOIN extrinsics later \
         WHERE earlier.block = 4094 AND later.block = 4095",
        "SELECT variant(earlier.call, 'Ledger', 'Store'), variant(later.call, 'Ledger', 'Store') \
         FROM extrinsics earlier CROSS JOIN (extrinsics later CROSS JOIN (SELECT 1 AS padding) k) \
         WHERE earlier.block = 4094 AND later.block = 4095",
        "WITH earlier AS (SELECT call AS payload FROM extrinsics WHERE block = 4094), \
              later AS (SELECT call FROM extrinsics WHERE block = 4095) \
         SELECT variant(payload, 'Ledger', 'Store'), variant(later.call, 'Ledger', 'Store') \
         FROM earlier CROSS JOIN later",
        "SELECT variant((SELECT call FROM extrinsics WHERE block = 4094), 'Ledger', 'Store') AS first_call, \
                variant((SELECT call FROM extrinsics WHERE block = 4095), 'Ledger', 'Store') AS second_call",
        "SELECT variant(CASE WHEN later.block = 4095 THEN earlier.call ELSE NULL END, 'Ledger', 'Store'), \
                variant(later.call, 'Ledger', 'Store') \
         FROM extrinsics earlier CROSS JOIN extrinsics later \
         WHERE earlier.block = 4094 AND later.block = 4095",
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 1);
        let first = rows.column(0).as_struct();
        let second = rows.column(1).as_struct();
        assert_eq!(first.num_columns(), 1);
        assert_eq!(first.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 1);
        assert_eq!(second.num_columns(), 2);
        assert_eq!(second.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 2);
        assert!(second.column(1).as_boolean().value(0));
    }
    let rows = tests::rows(
        &mut session,
        "SELECT get_field(variant(earlier.call, 'Ledger', 'Store'), '_0') \
         FROM (SELECT call FROM extrinsics WHERE block = 4094) earlier \
         CROSS JOIN (SELECT index FROM extrinsics WHERE block = 4095) later",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 1);
}

#[tokio::test]
async fn binding_keeps_its_public_signature_and_name() {
    let (_directory, store, _, _) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let report = refusal(
        &session,
        "SELECT variant(call, 'Ledger', 'Store'), variant(call, 'Ledger', 'Store', 0) \
         FROM extrinsics WHERE block = 4094",
    )
    .await;
    assert!(report.contains("variant requires three positional arguments"), "{report}");
    let rows = tests::rows(
        &mut session,
        "SELECT variant(earlier.call, 'Ledger', 'Store') FROM extrinsics earlier WHERE block = 4094",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(
        rows.schema().field(0).name(),
        r#"variant(earlier.call,Utf8("Ledger"),Utf8("Store"))"#
    );
}

#[tokio::test]
async fn a_shadowing_cte_binds_each_scope_to_its_own_ranges() {
    let (_directory, store, _, _) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "WITH earlier AS (SELECT call FROM extrinsics WHERE block = 4094), \
              wrapped AS ( \
                  WITH calls AS (SELECT call FROM earlier) \
                  SELECT variant(call, 'Ledger', 'Store') AS first_call FROM calls \
              ), \
              later AS (SELECT call FROM extrinsics WHERE block = 4095) \
         SELECT wrapped.first_call, variant(later.call, 'Ledger', 'Store') AS second_call \
         FROM wrapped CROSS JOIN later",
        "WITH extrinsics AS ( \
             SELECT variant(call, 'Ledger', 'Store') AS first_call, \
                    (SELECT call FROM extrinsics WHERE block = 4095) AS call \
             FROM extrinsics WHERE block = 4094 \
         ) \
         SELECT first_call, variant(call, 'Ledger', 'Store') AS second_call FROM extrinsics",
        "WITH earlier AS ( \
             WITH calls AS (SELECT call FROM extrinsics WHERE block = 4094) \
             SELECT variant(call, 'Ledger', 'Store') AS first_call FROM calls \
         ), \
         calls AS (SELECT call FROM extrinsics WHERE block = 4095) \
         SELECT earlier.first_call, variant(calls.call, 'Ledger', 'Store') AS second_call \
         FROM earlier CROSS JOIN calls",
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 1, "{sql}");
        let first = rows.column(0).as_struct();
        let second = rows.column(1).as_struct();
        assert_eq!(first.num_columns(), 1, "{sql}");
        assert_eq!(first.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 1);
        assert_eq!(second.num_columns(), 2, "{sql}");
        assert_eq!(second.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 2);
        assert!(second.column(1).as_boolean().value(0));
    }
}

#[tokio::test]
async fn a_cte_referenced_twice_keeps_both_occurrences_ranges() {
    let (_directory, store, _, _) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "WITH earlier AS (SELECT call FROM extrinsics WHERE block = 4094), \
              later AS (SELECT call FROM extrinsics WHERE block = 4095) \
         SELECT variant(a.call, 'Ledger', 'Store'), variant(b.call, 'Ledger', 'Store'), \
                variant(c.call, 'Ledger', 'Store'), variant(d.call, 'Ledger', 'Store') \
         FROM earlier a CROSS JOIN earlier b CROSS JOIN later c CROSS JOIN later d",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    for column in [0, 1] {
        let value = rows.column(column).as_struct();
        assert_eq!(value.num_columns(), 1);
        assert_eq!(value.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 1);
    }
    for column in [2, 3] {
        let value = rows.column(column).as_struct();
        assert_eq!(value.num_columns(), 2);
        assert_eq!(value.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 2);
        assert!(value.column(1).as_boolean().value(0));
    }
    let report = refusal(
        &session,
        "WITH calls AS (SELECT block, call FROM extrinsics WHERE block BETWEEN 4094 AND 4095) \
         SELECT variant(earlier.call, 'Ledger', 'Store'), variant(later.call, 'Ledger', 'Store') \
         FROM calls earlier CROSS JOIN calls later \
         WHERE earlier.block = 4094 AND later.block = 4095",
    )
    .await;
    for expected in ["Ledger.Store", "4095", "spec 1", "spec 2"] {
        assert!(report.contains(expected), "{report}");
    }
}

#[tokio::test]
async fn variant_dispatches_storage_outers_and_nested_calls_by_block() {
    #[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
    mod wire {
        use parity_scale_codec::Encode;
        use scale_info::TypeInfo;

        #[derive(Encode, TypeInfo)]
        pub(super) enum OuterV1 {
            #[codec(index = 7)]
            Ledger(InnerV1),
        }

        #[derive(Encode, TypeInfo)]
        pub(super) enum InnerV1 {
            #[codec(index = 0)]
            Batch(Vec<OuterV1>),
            #[codec(index = 1)]
            Store(u64),
        }

        #[derive(Encode, TypeInfo)]
        pub(super) enum OuterV2 {
            #[codec(index = 7)]
            Ledger(InnerV2),
        }

        #[derive(Encode, TypeInfo)]
        pub(super) enum InnerV2 {
            #[codec(index = 0)]
            Batch(Vec<OuterV2>),
            #[codec(index = 1)]
            Other(u64),
            #[codec(index = 5)]
            Store(u64),
        }
    }

    let address = || meta_type::<MultiAddress<AccountId32, u32>>();
    let calls_entry = |ty| {
        vec![frame_metadata::v15::StorageEntryMetadata {
            name: "Calls",
            modifier: frame_metadata::v15::StorageEntryModifier::Optional,
            ty: frame_metadata::v15::StorageEntryType::Plain(ty),
            default: Vec::new(),
            docs: Vec::new(),
        }]
    };
    let v1_code = metadata_code(
        1,
        1,
        bodies::calling::<wire::InnerV1, wire::OuterV1>(
            address(),
            calls_entry(meta_type::<wire::OuterV1>()),
        )
        .into(),
    );
    let v2_code = metadata_code(
        2,
        1,
        bodies::calling::<wire::InnerV2, wire::OuterV2>(
            address(),
            calls_entry(meta_type::<wire::OuterV2>()),
        )
        .into(),
    );
    let key = frame_decode::storage::encode_storage_key_prefix("Storage", "Calls").to_vec();
    let extrinsic = |call: Vec<u8>| {
        let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4).encode();
        bytes.extend(call);
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let s1 = wire::OuterV1::Ledger(wire::InnerV1::Store(17));
    let s2 = wire::OuterV2::Ledger(wire::InnerV2::Store(29));
    let other2 = wire::OuterV2::Ledger(wire::InnerV2::Other(99));
    let b1 = wire::OuterV1::Ledger(wire::InnerV1::Batch(vec![wire::OuterV1::Ledger(
        wire::InnerV1::Store(17),
    )]));
    let b2_store = wire::OuterV2::Ledger(wire::InnerV2::Batch(vec![wire::OuterV2::Ledger(
        wire::InnerV2::Store(29),
    )]));
    let b2_other = wire::OuterV2::Ledger(wire::InnerV2::Batch(vec![other2]));
    let (_directory, store, _, _) = tests::imported(
        vec![
            BTreeMap::from([(CODE.to_vec(), v1_code)]),
            BTreeMap::from([(CODE.to_vec(), v2_code.clone()), (key.clone(), s1.encode())]),
            BTreeMap::from([(CODE.to_vec(), v2_code), (key, s2.encode())]),
        ],
        [
            Vec::new(),
            vec![extrinsic(b1.encode())],
            vec![extrinsic(b2_store.encode()), extrinsic(b2_other.encode())],
        ],
        None,
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;

    let nested = tests::rows(
        &mut session,
        "SELECT block, index, variant(variant(call, 'Ledger', 'Batch')['_0'][1], 'Ledger', 'Store')['_0'] AS amount \
         FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block, index",
    )
    .await;
    assert_eq!(
        nested.column(2).as_primitive::<arrow::datatypes::UInt64Type>().iter().collect::<Vec<_>>(),
        [Some(17), Some(29), None],
        "nested call variants must dispatch by their row's block"
    );

    let storage = tests::rows(
        &mut session,
        "SELECT block, variant(value, 'Ledger', 'Store')['_0'] AS amount \
         FROM table_changes('Ledger.Calls', 4094, 4095) ORDER BY block",
    )
    .await;
    assert_eq!(
        storage.column(1).as_primitive::<arrow::datatypes::UInt64Type>().iter().collect::<Vec<_>>(),
        [Some(17), Some(29)],
        "storage outer variants must dispatch by their row's block"
    );

    let point = tests::rows(
        &mut session,
        r#"SELECT variant(value, 'Ledger', 'Store')['_0'] AS amount FROM "Ledger"."Calls" VERSION AS OF 4095"#,
    )
    .await;
    assert_eq!(
        point.column(0).as_primitive::<arrow::datatypes::UInt64Type>().iter().collect::<Vec<_>>(),
        [Some(29)],
        "point storage outer variants must dispatch at the point block"
    );
}

#[tokio::test]
async fn aliased_variant_reads_multiple_fields_with_one_physical_call() {
    let (_directory, store, _, _) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT s['_0'] AS a, s['_1'] AS b, NOT s['_1'] AS c \
               FROM (SELECT variant(call, 'Ledger', 'Store') AS s \
                     FROM extrinsics WHERE block = 4095)";
    let explained = tests::rows(&mut session, &format!("EXPLAIN {sql}")).await;
    let types = explained.column(0).as_string::<i32>();
    let plans = explained.column(1).as_string::<i32>();
    let physical = (0..plans.len())
        .find(|&row| types.value(row) == "physical_plan")
        .map(|row| plans.value(row))
        .expect("EXPLAIN includes physical_plan");
    assert_eq!(physical.matches("variant(").count(), 1, "{physical}");
    let rows = tests::rows(&mut session, sql).await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 2);
    assert!(rows.column(1).as_boolean().value(0));
    assert!(!rows.column(2).as_boolean().value(0));
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod reindexed;
