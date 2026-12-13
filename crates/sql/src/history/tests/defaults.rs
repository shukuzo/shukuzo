use crate::history::tests;
use crate::history::tests::{Tree, closed, code};
use crate::session::Session;
use arrow::array::{Array as _, AsArray as _};
use datafusion::common::{ParamValues, ScalarValue};
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use scale_info::meta_type;

use shukuzo_core::merkle::Entry;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn value_metadata_comes_from_the_version_read() {
    let runtime = |default: Vec<u8>, modifier| {
        code(vec![v14::PalletMetadata {
            name: "Visible",
            storage: Some(v14::PalletStorageMetadata {
                prefix: "Physical",
                entries: vec![v14::StorageEntryMetadata {
                    name: "Value",
                    modifier,
                    ty: v14::StorageEntryType::Plain(meta_type::<Option<u32>>()),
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
    let optional =
        runtime(Err::<Option<u32>, u16>(0x1234).encode(), v14::StorageEntryModifier::Optional);
    let states = [
        BTreeMap::from([
            (CODE.to_vec(), runtime(Some(2_u32).encode(), v14::StorageEntryModifier::Default)),
            (key.to_vec(), None::<u32>.encode()),
        ]),
        BTreeMap::from([(CODE.to_vec(), optional.clone())]),
        BTreeMap::from([(CODE.to_vec(), optional)]),
    ];
    let (_directory, store, _, _document) =
        tests::imported(states.into(), Default::default(), None, &[], true);
    let mut session = tests::session(&store, 64 << 20).await;
    // The key holds an empty option at 4093 and is absent after it, where the first runtime
    // declares the value of an absent key and the second declares none.
    for (block, rows, unwritten, empty, modifier, default) in [
        (4093, 1, 0, 1, "Default", "0x0102000000"),
        (4094, 1, 1, 0, "Default", "0x0102000000"),
        (4095, 0, 0, 0, "Optional", "0x013412"),
    ] {
        let sql = format!("SELECT hashed, value FROM Visible.Value VERSION AS OF {block}");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), rows, "{sql}");
        assert_eq!(batch.column(1).null_count(), empty, "{sql}");
        assert_eq!(batch.column(0).null_count(), unwritten, "{sql}");
        assert_eq!(batch.schema().field(1).metadata()["modifier"], modifier, "{sql}");
        assert_eq!(batch.schema().field(1).metadata()["default"], default, "{sql}");
    }
}

fn mapping(session: &Session, entry: &str) -> Arc<shukuzo_store::schema::Storage> {
    let code = session
        .tables()
        .store
        .code_at(&session.tables().head, sp_core::traits::CallContext::Offchain)
        .unwrap();
    let metadata = code.code().metadata().unwrap();
    session
        .tables()
        .store
        .storage(
            &metadata,
            &Entry::Main(
                Entry::of(&frame_decode::storage::encode_storage_key_prefix("Physical", entry))
                    .into_owned(),
            ),
        )
        .unwrap()
        .unwrap()
}

fn argument(storage: &Arc<shukuzo_store::schema::Storage>, suffix: Vec<u8>) -> ScalarValue {
    let raw = arrow::array::RecordBatch::try_new(
        shukuzo_store::schema::raw("suffix", "value"),
        vec![
            Arc::new(arrow::array::BinaryArray::from_vec(vec![&suffix])),
            Arc::new(arrow::array::UInt32Array::from(vec![4095])),
            Arc::new(arrow::array::BooleanArray::from(vec![None])),
            Arc::new(arrow::array::BinaryArray::from(vec![None::<&[u8]>])),
        ],
    )
    .unwrap();
    let batch = storage
        .decode_batches(raw, shukuzo_core::memory::Charge::default())
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .unwrap()
        .remove(0);
    ScalarValue::try_from_array(batch.column(0), 0).unwrap()
}

#[tokio::test]
async fn keyed_reads_keep_whole_values_and_digests() {
    let runtime = code(vec![v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![
                (
                    "Map",
                    vec![v14::StorageHasher::Twox64Concat, v14::StorageHasher::Blake2_128Concat],
                    meta_type::<(u32, u16)>(),
                    meta_type::<Option<u32>>(),
                ),
                (
                    "Recursive",
                    vec![v14::StorageHasher::Identity],
                    meta_type::<Tree>(),
                    meta_type::<Option<u32>>(),
                ),
                (
                    "Vector",
                    vec![v14::StorageHasher::Identity],
                    meta_type::<u32>(),
                    meta_type::<Vec<Option<u32>>>(),
                ),
                (
                    "Hash",
                    vec![v14::StorageHasher::Blake2_256],
                    meta_type::<u32>(),
                    meta_type::<Option<u32>>(),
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
                (CODE.to_vec(), runtime.clone()),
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
    let (_directory, store, _, _document) = closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let fields = mapping(&session, "Map").fields();
    for (left, right, expected, present) in
        [(1, 2, Some(17), true), (9, 2, None, true), (1, 3, None, false)]
    {
        let sql = format!(
            "SELECT key_0, key_1, hashed, value FROM Visible.Map WHERE key_1 = {right} AND key_0 = {left}"
        );
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), usize::from(present), "{sql}");
        for root in 0..2 {
            assert_eq!(
                batch.schema().field(root).metadata(),
                fields.field(root).metadata(),
                "{sql}"
            );
        }
        assert_eq!(batch.schema().field(3).metadata()["default"], "0xfd07");
        if present {
            let values = batch.column(3).as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(values.is_valid(0).then(|| values.value(0)), expected);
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
                assert_eq!(value.null_count(), 0);
            }
        }
    }
    let sql =
        format!("SELECT key_0, value FROM Visible.Hash WHERE key_0 = X'{}'", hex::encode(hash));
    let batch = tests::rows(&mut session, &sql).await;
    assert_eq!(batch.column(0).as_fixed_size_binary().value(0), hash);
    assert_eq!(batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>().value(0), 19);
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

    let storage = mapping(&session, "Recursive");
    for (suffix, present) in
        [(recursive.encode(), true), (Tree::Next(Box::new(Tree::Leaf(2))).encode(), false)]
    {
        let key = argument(&storage, suffix);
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
                batches[0].column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0),
                77
            );
        }
    }
}

#[tokio::test]
async fn absent_values_keep_field_metadata_in_the_schema() {
    let runtime = code(vec![v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Empty",
                modifier: v14::StorageEntryModifier::Default,
                ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                default: 0xFE_u32.encode(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let state = BTreeMap::from([(CODE.to_vec(), runtime)]);
    let (_directory, store, _, _document) = closed(vec![state; 3], Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for (suffix, rows) in [("", 1), (" LIMIT 0", 0)] {
        let sql =
            format!("SELECT block, hashed, value FROM Visible.Empty VERSION AS OF 4094{suffix}");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), rows);
        let fields = batch.schema();
        let field = fields.field_with_name("value").unwrap();
        assert_eq!(field.metadata()["default"], "0xfe000000");
        assert_eq!(field.metadata()["modifier"], "Default");
    }
}
