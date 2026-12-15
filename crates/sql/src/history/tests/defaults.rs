use std::collections::BTreeMap;

use arrow::array::{Array as _, AsArray as _};
use datafusion::common::{ParamValues, ScalarValue};
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use sp_storage::well_known_keys;

use crate::history::tests::{self, Tree};

#[tokio::test]
async fn value_metadata_comes_from_the_version_read() {
    let runtime = |ty, default: Vec<u8>, modifier| {
        tests::code(vec![v14::PalletMetadata {
            name: "Visible",
            storage: Some(v14::PalletStorageMetadata {
                prefix: "Physical",
                entries: vec![v14::StorageEntryMetadata {
                    name: "Value",
                    modifier,
                    ty: v14::StorageEntryType::Plain(ty),
                    default,
                    docs: Vec::new(),
                }],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 8,
        }])
    };
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    // reason: each `:code` is written one block before the block it executes.
    let optional = runtime(
        scale_info::meta_type::<Option<u32>>(),
        Err::<Option<u32>, u16>(0x1234).encode(),
        v14::StorageEntryModifier::Optional,
    );
    let states = [
        BTreeMap::from([
            (
                well_known_keys::CODE.to_vec(),
                runtime(
                    scale_info::meta_type::<Option<u32>>(),
                    Some(2_u32).encode(),
                    v14::StorageEntryModifier::Default,
                ),
            ),
            (key.to_vec(), None::<u32>.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), optional.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), optional)]),
    ];
    let (_directory, store, _, _document) =
        tests::imported(states.into(), Default::default(), None, &[], true);
    let mut session = tests::session(&store, 64 << 20).await;
    // The key holds an empty option at 4093 and is absent after it, where the first runtime
    // declares the value of an absent key and the second declares none.
    for (block, rows, unwritten, expected) in [
        (4093, 1, 0, Some(("None", None))),
        (4094, 1, 1, Some(("Some", Some(2_u32)))),
        (4095, 0, 0, None),
    ] {
        let sql = format!("SELECT hashed, value FROM Visible.Value VERSION AS OF {block}");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), rows, "{sql}");
        if let Some((tag, some)) = expected {
            let value = batch.column(1).as_struct();
            assert_eq!(
                value.column_by_name("tag").unwrap().as_string_view().value(0),
                tag,
                "{sql}"
            );
            let payload = value
                .column_by_name("Some")
                .unwrap()
                .as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(payload.is_valid(0).then(|| payload.value(0)), some, "{sql}");
        }
        assert_eq!(batch.column(0).null_count(), unwritten, "{sql}");
        assert!(batch.schema().field(1).metadata().is_empty(), "{sql}");
    }

    let code = runtime(
        scale_info::meta_type::<u32>(),
        0xFE_u32.encode(),
        v14::StorageEntryModifier::Default,
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let (_directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for (suffix, rows) in [("", 1), (" LIMIT 0", 0)] {
        let sql =
            format!("SELECT block, hashed, value FROM Visible.Value VERSION AS OF 4094{suffix}");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), rows);
        let schema = batch.schema();
        let field = schema.field_with_name("value").unwrap();
        assert!(field.metadata().is_empty());
    }
}

#[tokio::test]
async fn keyed_reads_keep_whole_values_and_digests() {
    let runtime = tests::code(vec![v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![
                (
                    "Map",
                    vec![v14::StorageHasher::Twox64Concat, v14::StorageHasher::Blake2_128Concat],
                    scale_info::meta_type::<(u32, u16)>(),
                    scale_info::meta_type::<Option<u32>>(),
                ),
                (
                    "Recursive",
                    vec![v14::StorageHasher::Identity],
                    scale_info::meta_type::<Tree>(),
                    scale_info::meta_type::<Option<u32>>(),
                ),
                (
                    "Vector",
                    vec![v14::StorageHasher::Identity],
                    scale_info::meta_type::<u32>(),
                    scale_info::meta_type::<Vec<Option<u32>>>(),
                ),
                (
                    "Hash",
                    vec![v14::StorageHasher::Blake2_256],
                    scale_info::meta_type::<u32>(),
                    scale_info::meta_type::<Option<u32>>(),
                ),
            ]
            .into_iter()
            .map(|(name, hashers, key, value)| v14::StorageEntryMetadata {
                name,
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map { hashers, key, value },
                default: vec![0xFD, 7],
                docs: Vec::new(),
            })
            .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let prefix =
        |entry| frame_decode::storage::encode_storage_key_prefix("Physical", entry).to_vec();
    let map = |left: u32, right: u16| {
        [
            prefix("Map"),
            sp_crypto_hashing::twox_64(&left.encode()).to_vec(),
            left.encode(),
            sp_crypto_hashing::blake2_128(&right.encode()).to_vec(),
            right.encode(),
        ]
        .concat()
    };
    let recursive = Tree::Next(Box::new(Tree::Leaf(1)));
    let hash = sp_crypto_hashing::blake2_256(&9_u32.encode());
    let states = (0..3)
        .map(|block| {
            let mut state = BTreeMap::from([
                (well_known_keys::CODE.to_vec(), runtime.clone()),
                (map(1, 2), Some(17_u32).encode()),
                (map(9, 2), None::<u32>.encode()),
                ([prefix("Recursive"), recursive.encode()].concat(), Some(77_u32).encode()),
                ([prefix("Hash"), hash.to_vec()].concat(), Some(19_u32).encode()),
            ]);
            if block < 2 {
                let _ = state.insert(
                    [prefix("Vector"), 1_u32.encode()].concat(),
                    if block == 0 { vec![Some(7_u32), None] } else { Vec::new() }.encode(),
                );
            }
            state
        })
        .collect();
    let (_directory, store, _, _document) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for (left, right, expected, present) in
        [(1, 2, Some(17), true), (9, 2, None, true), (1, 3, None, false)]
    {
        let sql = format!(
            "SELECT key_0, key_1, hashed, value FROM Visible.Map WHERE key_1 = {right} AND key_0 = {left}"
        );
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), usize::from(present), "{sql}");
        for root in 0..2 {
            assert!(batch.schema().field(root).metadata().is_empty(), "{sql}");
        }
        assert!(batch.schema().field(3).metadata().is_empty(), "{sql}");
        if present {
            let value = batch.column(3).as_struct();
            let tag = value.column_by_name("tag").unwrap().as_string_view().value(0);
            let payload = value
                .column_by_name("Some")
                .unwrap()
                .as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(tag, if expected.is_some() { "Some" } else { "None" });
            assert_eq!(payload.is_valid(0).then(|| payload.value(0)), expected);
            assert!(batch.column(2).is_valid(0));
        }
    }
    for (block, expected) in [(4093, Some(2)), (4094, Some(0)), (4095, None)] {
        let sql = format!("SELECT value FROM Visible.Vector VERSION AS OF {block} WHERE key_0 = 1");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), usize::from(expected.is_some()));
        if let Some(expected) = expected {
            let value = batch.column(0).as_list::<i32>().value(0);
            assert_eq!(value.len(), expected);
            if expected == 2 {
                assert_eq!(value.null_count(), 1);
                assert_eq!(
                    value.as_primitive::<arrow::datatypes::UInt32Type>().iter().collect::<Vec<_>>(),
                    [Some(7), None]
                );
            }
        }
    }
    let sql =
        format!("SELECT key_0, value FROM Visible.Hash WHERE key_0 = X'{}'", hex::encode(hash));
    let batch = tests::rows(&mut session, &sql).await;
    assert_eq!(batch.column(0).as_fixed_size_binary().value(0), hash);
    assert_eq!(
        batch
            .column(1)
            .as_struct()
            .column_by_name("Some")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .value(0),
        19
    );
    let error = session
        .prepare(
            "SELECT value FROM Visible.Hash WHERE key_0 = 9",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert!(error.to_string().contains("Blake2_256 digest"), "{error}");

    for (suffix, present) in
        [(recursive.encode(), true), (Tree::Next(Box::new(Tree::Leaf(2))).encode(), false)]
    {
        let key = ScalarValue::BinaryView(Some(suffix));
        let plan = session
            .prepare(
                "SELECT value FROM Visible.Recursive WHERE key_0 = $1",
                vec![key].into(),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .unwrap();
        let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(),
            usize::from(present)
        );
        if present {
            assert_eq!(
                batches[0]
                    .column(0)
                    .as_struct()
                    .column_by_name("Some")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::UInt32Type>()
                    .value(0),
                77
            );
        }
    }
}
