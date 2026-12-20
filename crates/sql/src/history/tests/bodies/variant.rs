use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::physical_plan::SortOrderPushdownResult;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::history::tests;
use crate::history::tests::bodies::{self, wire};

#[tokio::test]
async fn nested_call_keeps_its_position() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::calling::<wire::InnerV1, wire::OuterV1>(
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            Vec::new(),
        )
        .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let batch = |values: &[u64]| {
        let calls = values
            .iter()
            .map(|&value| wire::OuterV1::Ledger(wire::InnerV1::Store(value)))
            .collect();
        let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
        wire::OuterV1::Ledger(wire::InnerV1::Batch(calls)).encode_to(&mut bytes);
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), vec![batch(&[]), batch(&[7, 13])], vec![batch(&[])]],
        None,
        &[],
    );
    for (table, filter) in
        [("calls", "AND pallet = 'Ledger' AND name = 'Store'"), ("calls.Ledger.Store", "")]
    {
        let mut session = tests::session(&store, 64 << 20).await;
        let sql = format!(
            "SELECT block, extrinsic, call FROM {table} WHERE block BETWEEN 4094 AND 4095 {filter} ORDER BY block DESC, extrinsic, call"
        );
        let rows = tests::rows(&mut session, &sql).await;
        let values = |at| rows.column(at).as_primitive::<arrow::datatypes::UInt32Type>().values();
        assert_eq!(values(0), &[4094, 4094]);
        assert_eq!(values(1), &[1, 1]);
        assert_eq!(values(2), &[1, 2]);
        assert_eq!(session.control().blocks_read(), 1, "{sql}");
    }
}

#[tokio::test]
async fn moved_pallet_matches_walk() {
    let first =
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let mut second = first.clone();
    second.pallets[0].index = 11;
    second.pallets[1].index = 7;
    for id in [second.outer_enums.event_enum_ty.id, second.outer_enums.call_enum_ty.id] {
        let scale_info::TypeDef::Variant(outer) = &mut second.types.types[id as usize].ty.type_def
        else {
            unreachable!()
        };
        for arm in &mut outer.variants {
            arm.index = if arm.name == "Ledger" { 11 } else { 7 };
        }
    }
    let state = |version, metadata: frame_metadata::v15::RuntimeMetadataV15, event| {
        let record =
            bodies::EventRecord { phase: wire::Phase::Initialization, event, topics: Vec::new() };
        BTreeMap::from([
            (
                well_known_keys::CODE.to_vec(),
                shukuzo_test_support::runtime::metadata_code(version, 1, metadata.into()),
            ),
            (
                frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec(),
                vec![record].encode(),
            ),
        ])
    };
    let tag_seven = |value| wire::Event::Ledger(wire::LedgerEvent::Stored(value));
    let tag_eleven = wire::Event::Other(wire::LedgerEvent::Stored(2));
    let (_directory, store, _, _) = tests::bootstrapped(
        shukuzo_test_support::runtime::metadata_code(1, 1, first.into()),
        vec![
            state(2, second.clone(), tag_seven(1)),
            state(2, second.clone(), tag_eleven),
            state(2, second, tag_seven(3)),
        ],
        [Vec::new(), Vec::new(), Vec::new()],
        &tests::Setup { format: None, snapshots: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let walk = tests::rows(&mut session, "SELECT block, pallet, name FROM events WHERE block BETWEEN 4093 AND 4095 ORDER BY block, event").await;
    let mut expected: Vec<_> = (0..walk.num_rows())
        .filter(|&at| {
            walk.column(1).as_string::<i32>().value(at) == "Ledger"
                && walk.column(2).as_string::<i32>().value(at) == "Stored"
        })
        .map(|at| walk.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(at))
        .collect();
    assert_eq!(expected, [4093, 4094]);
    for order in ["ASC", "DESC"] {
        for (table, filter) in
            [("events", "AND pallet = 'Ledger' AND name = 'Stored'"), ("events.Ledger.Stored", "")]
        {
            let mut session = tests::session(&store, 64 << 20).await;
            let sql = format!(
                "SELECT block FROM {table} WHERE block BETWEEN 4093 AND 4095 {filter} ORDER BY block {order}"
            );
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(
                rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values().as_ref(),
                expected,
                "{sql}"
            );
            assert_eq!(session.control().blocks_read(), 2, "{sql}");
        }
        expected.reverse();
    }
}

#[tokio::test]
async fn a_batch_spanning_two_metadata_decodes_each_run_under_its_own() {
    let first =
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let second = bodies::calling::<reindexed::Ledger, reindexed::Call>(
        scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
        Vec::new(),
    );
    let expected_identities = [first.clone(), second.clone()].map(|metadata| {
        let metadata: frame_metadata::RuntimeMetadataPrefixed = metadata.into();
        sp_core::hashing::blake2_256(&metadata.encode())
    });
    assert_ne!(expected_identities[0], expected_identities[1]);
    let state = |spec, metadata: frame_metadata::v15::RuntimeMetadataV15| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, metadata.into()),
        )])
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
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, value FROM calls.Ledger.Store WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic, call",
    ).await;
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

    for (block, order) in [(4095, ""), (4094, " ORDER BY c.block DESC")] {
        let sql = format!(
            "SELECT c.block FROM (SELECT block FROM blocks WHERE block = {block}) b \
            JOIN calls.Ledger.Store c ON c.block = b.block WHERE c.block BETWEEN 4094 AND 4095{order}"
        );
        let (plan, stream) = tests::executed(&session, &sql).await;
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let found = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
        assert_eq!(
            found.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(),
            &[block]
        );
        if order.is_empty() {
            continue;
        }
        // A join can supply its own order. Apply the same order to its filtered scan.
        let mut reversed = None;
        let _ = plan
            .apply(|node| {
                if node.downcast_ref::<crate::history::Scan>().is_some() {
                    let key = node.properties().output_ordering().unwrap().first().clone().desc();
                    reversed = Some(node.try_pushdown_sort(&[key])?);
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        let Some(SortOrderPushdownResult::Exact { inner }) = reversed else {
            panic!("the call scan orders by block")
        };
        let rows =
            datafusion::physical_plan::collect(inner, session.state().task_ctx()).await.unwrap();
        assert_eq!(rows, batches);
    }
}

/// The ledger's calls after an upgrade that gave `Store` a second field.
#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod upgraded;

/// A store whose block 4094 holds `Ledger.Store(1)` under a runtime whose `Ledger.Store` has one
/// field and whose block 4095, the head, holds `Ledger.Store(2, true)` under the head's runtime,
/// which added a second.
pub(crate) fn upgraded_ledger() -> (impl Sized, Arc<shukuzo_store::Store>) {
    let address = || scale_info::meta_type::<MultiAddress<AccountId32, u32>>();
    let state = |spec, metadata: frame_metadata::v15::RuntimeMetadataV15| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, metadata.into()),
        )])
    };
    let preamble = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4).encode();
    let extrinsic = |call: Vec<u8>| {
        OpaqueExtrinsic::from_bytes(&[preamble.clone(), call].concat().encode()).unwrap()
    };
    let older = bodies::Call::Ledger(bodies::Ledger::Store(1)).encode();
    let newer = upgraded::Call::Ledger(upgraded::Ledger::Store(2, true)).encode();
    let mut updated = bodies::calling::<upgraded::Ledger, upgraded::Call>(address(), Vec::new());
    let id = updated.pallets[0].event.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(events) = &mut updated.types.types[id as usize].ty.type_def
    else {
        unreachable!()
    };
    let stored = &mut events.variants[0].fields;
    stored.push(stored[0].clone());
    let (directory, store, _, _) = tests::imported(
        vec![
            state(1, bodies::metadata(address(), Vec::new())),
            state(2, updated.clone()),
            state(2, updated),
        ],
        [Vec::new(), vec![extrinsic(older)], vec![extrinsic(newer)]],
        None,
        &[],
        false,
    );
    (directory, store)
}

#[tokio::test]
async fn calls_preserve_block_order() {
    let (_directory, store) = upgraded_ledger();
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT block, call FROM calls WHERE block BETWEEN 4094 AND 4095 ORDER BY block DESC LIMIT 2";
    let (plan, stream) = tests::executed(&session, sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!display.contains("SortExec"), "{display}");
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let rows = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
    assert_eq!(
        rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(),
        &[4095, 4094]
    );
}

#[tokio::test]
async fn newest_calls_stop_at_the_declaration_change() {
    let (_directory, store) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT block, value FROM calls.Ledger.Store WHERE block BETWEEN 4094 AND 4095 ORDER BY block DESC";
    let newest = tests::rows(&mut session, &format!("{sql} LIMIT 1")).await;
    assert_eq!(newest.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[4095]);
    let mut stream = session.stream(sql, Vec::new()).await.unwrap();
    assert_eq!(stream.try_next().await.unwrap().unwrap().columns(), newest.columns());
    let error = stream.try_next().await.unwrap_err();
    let session = tests::session(&store, 64 << 20).await;
    let mut forward = session.stream(&sql.replace("DESC", "ASC"), Vec::new()).await.unwrap();
    let earlier = forward.try_next().await.unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        crate::error::wording(&earlier).to_string()
    );
    assert!(
        crate::error::wording(&error).to_string().contains("at block 4095 the declaration changes"),
        "{error}"
    );
}

#[tokio::test]
async fn refuses_a_change_of_positional_arity() {
    let (_directory, store) = upgraded_ledger();
    for (sql, relation, blocks) in [
        (
            "SELECT value FROM calls.Ledger.Store WHERE block BETWEEN 4094 AND 4095",
            "calls.Ledger.Store",
            "4094 to 4095",
        ),
        (
            "WITH both AS (SELECT block, value FROM calls.Ledger.Store WHERE block BETWEEN 4094 AND 4095) \
         SELECT earlier.value, later.value FROM both earlier CROSS JOIN both later \
         WHERE earlier.block = 4094 AND later.block = 4095",
            "calls.Ledger.Store",
            "4094 to 4094",
        ),
        (
            "SELECT value FROM events.Ledger.Stored WHERE block BETWEEN 4094 AND 4095",
            "events.Ledger.Stored",
            "4094 to 4095",
        ),
    ] {
        let session = tests::session(&store, 64 << 20).await;
        let mut stream = session.stream(sql, Vec::new()).await.unwrap();
        let error = stream.try_next().await.unwrap_err();
        let report = shukuzo_core::error::report(&error);
        let expected =
            format!("{relation} over blocks {blocks}: at block 4095 the declaration changes");
        for expected in [expected.as_str(), "up to 4094", "spec 1", "spec 2"] {
            assert!(report.contains(expected), "{report}");
        }
    }
}

#[tokio::test]
async fn a_cte_referenced_twice_keeps_both_occurrences_ranges() {
    let (_directory, store) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "WITH earlier AS (SELECT value FROM calls.Ledger.Store VERSION AS OF 4094 WHERE block = 4094), \
              later AS (SELECT value FROM calls.Ledger.Store WHERE block = 4095) \
         SELECT a.value, b.value, c.value, d.value \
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
}

#[tokio::test]
async fn call_positions_identify_the_written_call_at_every_depth() {
    let address = || scale_info::meta_type::<MultiAddress<AccountId32, u32>>();
    let calls_entry = |ty| {
        vec![frame_metadata::v15::StorageEntryMetadata {
            name: "Calls",
            modifier: frame_metadata::v15::StorageEntryModifier::Optional,
            ty: frame_metadata::v15::StorageEntryType::Plain(ty),
            default: Vec::new(),
            docs: Vec::new(),
        }]
    };
    let v1_code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::calling::<wire::InnerV1, wire::OuterV1>(
            address(),
            calls_entry(scale_info::meta_type::<wire::OuterV1>()),
        )
        .into(),
    );
    let v2_code = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        bodies::calling::<wire::InnerV2, wire::OuterV2>(
            address(),
            calls_entry(scale_info::meta_type::<wire::OuterV2>()),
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
    let child = || wire::OuterV2::Ledger(wire::InnerV2::Store(29));
    let group = |calls| wire::OuterV2::Ledger(wire::InnerV2::Batch(calls));
    let tree = group(vec![group(vec![child(), child()]), child()]);
    let mut signed = Preamble::<MultiAddress<AccountId32, u32>, _, _>::Signed(
        MultiAddress::Id(AccountId32::new([3; 32])),
        [9_u8; 64],
        (),
    )
    .encode();
    tree.encode_to(&mut signed);
    let (_directory, store, _, _) = tests::imported(
        vec![
            BTreeMap::from([(well_known_keys::CODE.to_vec(), v1_code)]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), v2_code.clone()),
                (key.clone(), s1.encode()),
            ]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), v2_code), (key, s2.encode())]),
        ],
        [
            Vec::new(),
            vec![extrinsic(b1.encode())],
            vec![
                extrinsic(b2_store.encode()),
                extrinsic(b2_other.encode()),
                OpaqueExtrinsic::from_bytes(&signed.encode()).unwrap(),
            ],
        ],
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;

    let nested = tests::rows(
        &mut session,
        "SELECT b.block, b.extrinsic, s.value._0 FROM (SELECT block, extrinsic, value._0[1]['call'] AS child FROM calls.Ledger.Batch WHERE block BETWEEN 4094 AND 4095) b \
         LEFT JOIN calls.Ledger.Store s ON b.block = s.block AND b.extrinsic = s.extrinsic \
         AND s.block BETWEEN 4094 AND 4095 AND b.child = s.call \
         WHERE b.block BETWEEN 4094 AND 4095 AND b.extrinsic < 2 ORDER BY b.block, b.extrinsic",
    )
    .await;
    assert_eq!(
        nested.column(2).as_primitive::<arrow::datatypes::UInt64Type>().iter().collect::<Vec<_>>(),
        [Some(17), Some(29), None],
    );

    let children = tests::rows(
        &mut session,
        "WITH members AS (SELECT block, extrinsic, unnest(value._0) AS child \
                        FROM calls.Ledger.Batch WHERE block = 4095 AND extrinsic = 2), \
         positions AS (SELECT block, extrinsic, child.call AS call, child.pallet AS pallet, child.name AS name \
                       FROM members) \
         SELECT c.call, c.name, c.address.Id = x.address.Id AS same_signer \
         FROM positions p JOIN calls c USING (block, extrinsic, call) \
         JOIN extrinsics x USING (block, extrinsic) \
         WHERE c.block = 4095 AND x.block = 4095 AND p.pallet = c.pallet AND p.name = c.name ORDER BY c.call",
    )
    .await;
    assert_eq!(
        children.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(),
        &[1, 2, 3, 4],
    );
    assert_eq!(
        (0..4).map(|index| children.column(1).as_string::<i32>().value(index)).collect::<Vec<_>>(),
        ["Batch", "Store", "Store", "Store"],
    );
    assert_eq!(children.column(2).as_boolean().true_count(), 4);

    let projection = tests::rows(
        &mut session,
        "SELECT value._0[2]['call'] FROM calls.Ledger.Batch \
         WHERE block = 4095 AND extrinsic = 2 ORDER BY call",
    )
    .await;
    assert_eq!(
        projection.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(),
        &[4, 3]
    );

    let storage = tests::rows(
        &mut session,
        "SELECT block, value.encoded FROM changes.Ledger.Calls \
         WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(
        storage.column(1).as_binary::<i32>().iter().collect::<Vec<_>>(),
        [Some(s1.encode().as_slice()), Some(s2.encode().as_slice())],
    );
    let point =
        tests::rows(&mut session, "SELECT value.encoded FROM Ledger.Calls VERSION AS OF 4095")
            .await;
    assert_eq!(point.column(0).as_binary::<i32>().value(0), s2.encode());
}

#[tokio::test]
async fn aliased_payload_reads_multiple_fields_with_one_scan() {
    let (_directory, store) = upgraded_ledger();
    let mut session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT s['_0'] AS a, s['_1'] AS b, NOT s['_1'] AS c \
               FROM (SELECT value AS s \
                     FROM calls.Ledger.Store WHERE block = 4095)";
    let explained = tests::rows(&mut session, &format!("EXPLAIN {sql}")).await;
    let types = explained.column(0).as_string::<i32>();
    let plans = explained.column(1).as_string::<i32>();
    let physical = (0..plans.len())
        .find(|&row| types.value(row) == "physical_plan")
        .map(|row| plans.value(row))
        .expect("EXPLAIN includes physical_plan");
    assert_eq!(physical.matches("History indexed inputs").count(), 1, "{physical}");
    let rows = tests::rows(&mut session, sql).await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 2);
    assert!(rows.column(1).as_boolean().value(0));
    assert!(!rows.column(2).as_boolean().value(0));
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod reindexed;

#[tokio::test]
async fn call_changes_only_consider_unread_runtimes_in_the_scan() {
    let address = scale_info::meta_type::<MultiAddress<AccountId32, u32>>();
    let runtime = |spec, meta: frame_metadata::v15::RuntimeMetadataV15| {
        shukuzo_test_support::runtime::metadata_code(spec, 1, meta.into())
    };
    let before = runtime(1, bodies::metadata(address, Vec::new()));
    let after =
        runtime(4, bodies::calling::<upgraded::Ledger, upgraded::Call>(address, Vec::new()));
    let mut absent = bodies::metadata(address, Vec::new());
    absent.pallets[0].name = String::from("Other");
    let unread = tests::runtimes::failing();
    for ([second, third], first, expected) in [
        ([runtime(2, absent), unread.clone()], 4094, ["4096", "runtime call failed"]),
        ([unread, before.clone()], 4096, ["4097", "spec 4"]),
    ] {
        let states = [before.clone(), second, third, after.clone(), after.clone()]
            .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
        let (_directory, store, _, _) = tests::bootstrapped::<5>(
            before.clone(),
            Vec::from(states),
            Default::default(),
            &tests::Setup { format: None, snapshots: &[], close: false },
        );
        let session = tests::session(&store, 64 << 20).await;
        let sql =
            format!("SELECT value FROM calls.Ledger.Store WHERE block BETWEEN {first} AND 4097");
        let error = tests::first_error(&session, &sql).await;
        let text = crate::error::wording(&error).to_string();
        for part in expected {
            assert!(text.contains(part), "{text}");
        }
    }
}
