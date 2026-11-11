use crate::history::tests;
use crate::history::tests::{Tree, closed, code};
use crate::session::Session;
use arrow::array::{Array as _, AsArray as _, StructArray};
use arrow::error::ArrowError;
use core::assert_matches;
use datafusion::common::{ParamValues, ScalarValue};
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use scale_info::meta_type;

use shukuzo_core::merkle::Entry;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn point_defaults_use_queried_metadata() {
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
            (CODE.to_vec(), runtime(vec![0xFB, 2], v14::StorageEntryModifier::Default)),
            (key.to_vec(), None::<u32>.encode()),
        ]),
        BTreeMap::from([(CODE.to_vec(), optional.clone())]),
        BTreeMap::from([(CODE.to_vec(), optional)]),
    ];
    let (_directory, store, _, _document) =
        tests::imported(states.into(), Default::default(), None, false, &[], &[], true);
    let mut session = tests::session(&store, 64 << 20).await;
    for (block, absent) in [(4093, false), (4094, true)] {
        let sql = format!(
            r#"SELECT block, hashed, value, "default", modifier FROM entry_at('"Visible"."Value"', {block}, NULL, true)"#
        );
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), 1, "{sql}");
        assert_eq!(batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0), block);
        assert_eq!(batch.column(1).is_null(0), absent);
        assert!(batch.column(2).is_null(0));
        assert_eq!(batch.column(3).is_null(0), !absent);
        assert_eq!(batch.column(4).as_string::<i32>().value(0), "Default");
        if absent {
            assert_eq!(batch.column(3).as_binary::<i32>().value(0), [0xFB, 2]);
        }
    }
    let batch = tests::rows(
        &mut session,
        r#"SELECT modifier, "default" FROM entry_at('"Visible"."Value"', 4095, NULL, true)"#,
    )
    .await;
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "Optional");
    assert_eq!(batch.column(1).as_binary::<i32>().value(0), [1, 0x34, 0x12]);
}

fn mapping(session: &Session, entry: &str) -> Arc<shukuzo_store::schema::Storage> {
    let code = session
        .tables()
        .store
        .code_at(session.head(), sp_core::traits::CallContext::Offchain)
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
    let batch = storage.decode(raw, shukuzo_core::memory::Charge::default()).unwrap().remove(0);
    let positions: Vec<_> = (0..storage.hashers().len()).collect();
    ScalarValue::Struct(Arc::new(StructArray::new(
        positions
            .iter()
            .map(|&index| Arc::clone(&batch.schema().fields()[index]))
            .collect::<Vec<_>>()
            .into(),
        positions.iter().map(|&index| Arc::clone(batch.column(index))).collect(),
        None,
    )))
}

#[tokio::test]
async fn point_defaults_follow_selected_keys() {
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
                modifier: v14::StorageEntryModifier::Default,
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
    let (_directory, store, _, _document) =
        closed(states, Default::default(), None, false, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let fields = mapping(&session, "Map").fields();
    for (left, right, expected, present) in
        [(1, 2, Some(17), true), (9, 2, None, true), (1, 3, None, false)]
    {
        let sql = format!(
            r#"SELECT key_0, key_1, hashed, value, "default" FROM entry_at('"Visible"."Map"', 4095, named_struct('key_0', {left}, 'key_1', {right}), true)"#
        );
        let batch = tests::rows(&mut session, &sql).await;
        for root in 0..2 {
            assert_eq!(
                batch.schema().field(root).metadata(),
                fields.field(root).metadata(),
                "{sql}"
            );
        }
        assert_eq!(batch.num_rows(), 1, "{sql}");
        assert_eq!(
            batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0),
            left as u32
        );
        assert_eq!(
            batch.column(1).as_primitive::<arrow::datatypes::UInt16Type>().value(0),
            right as u16
        );
        assert_eq!(batch.column(2).is_valid(0), present);
        let values = batch.column(3).as_primitive::<arrow::datatypes::UInt32Type>();
        assert_eq!(values.is_valid(0).then(|| values.value(0)), expected);
        assert_eq!(batch.column(4).is_null(0), present);
        if !present {
            assert_eq!(batch.column(4).as_binary::<i32>().value(0), [0xFD, 7]);
        }
    }
    for defaults in ["", ", false"] {
        let batch = tests::rows(&mut session, &format!(r#"SELECT * FROM entry_at('"Visible"."Map"', 4095, named_struct('key_0', 1, 'key_1', 3){defaults})"#)).await;
        assert_eq!(batch.num_rows(), 0);
        assert_matches!(batch.schema().index_of("default"), Err(ArrowError::SchemaError(_)));
    }
    for block in 4093..=4095 {
        let batch = tests::rows(&mut session, &format!(r#"SELECT index, block, hashed, value, "default" FROM entry_at('"Visible"."Vector"', {block}, named_struct('key_0', 1), true) ORDER BY index"#)).await;
        assert_eq!(batch.num_rows(), if block == 4093 { 2 } else { 1 });
        assert_eq!(batch.column(0).is_null(0), block != 4093);
        assert_eq!(batch.column(2).is_null(0), block == 4095);
        assert_eq!(batch.column(4).is_valid(0), block == 4095);
        if block == 4093 {
            assert_eq!(batch.column(3).as_primitive::<arrow::datatypes::UInt32Type>().value(0), 7);
            assert!(batch.column(3).is_null(1));
        }
        if block == 4095 {
            assert_eq!(batch.column(4).as_binary::<i32>().value(0), [0xFD, 7]);
        }
    }
    let batch = tests::rows(&mut session, &format!(r#"SELECT value, "default" FROM entry_at('"Visible"."Hash"', 4095, named_struct('key_0', decode('{}', 'hex')), true)"#, hex::encode(hash))).await;
    assert_eq!(batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0), 19);
    assert!(batch.column(1).is_null(0));
    let storage = mapping(&session, "Recursive");
    let first = argument(&storage, recursive.encode());
    let second = argument(&storage, Tree::Next(Box::new(Tree::Leaf(2))).encode());
    let ScalarValue::Struct(first_array) = &first else { panic!("key struct") };
    let ScalarValue::Struct(second_array) = &second else { panic!("key struct") };
    assert_ne!(first_array.column(0), second_array.column(0));
    for (key, present) in [(&first, true), (&second, false)] {
        let batch = tests::rows(&mut session, &format!(r#"SELECT key_0, hashed, value, "default" FROM entry_at('"Visible"."Recursive"', 4095, {}, true)"#, tests::constant(key))).await;
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.column(1).is_valid(0), present);
        assert_eq!(batch.column(3).is_null(0), present);
        let ScalarValue::Struct(key) = key else { panic!("key struct") };
        assert_eq!(tests::opaque(batch.column(0)), tests::opaque(key.column(0)));
        if present {
            assert_eq!(batch.column(2).as_primitive::<arrow::datatypes::UInt32Type>().value(0), 77);
        }
    }
    for input in [
        "NULL, true",
        "1, true",
        "named_struct('key_0', 1), true",
        "named_struct('key_1', 2, 'key_0', 1), true",
        "named_struct('key_0', -1, 'key_1', 2), true",
        "named_struct('key_0', 1, 'key_1', 65536), true",
        "named_struct('key_0', '1', 'key_1', 2), true",
        "named_struct('key_0', 1, 'key_1', 2, 'extra', 0), true",
        "named_struct('key_0', 1, 'key_1', 2), NULL",
    ] {
        let sql = format!(r#"SELECT * FROM entry_at('"Visible"."Map"', 4095, {input}) LIMIT 0"#);
        assert!(
            session
                .prepare(&sql, ParamValues::List(Vec::new()), false)
                .await
                .map(|(plan, _)| plan)
                .is_err(),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn point_defaults_preserve_absent_metadata() {
    let runtime = code(vec![v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Empty",
                modifier: v14::StorageEntryModifier::Default,
                ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                default: vec![0xFE],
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
    let (_directory, store, _, _document) =
        closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for suffix in ["", " LIMIT 0"] {
        let sql =
            format!(r#"SELECT * FROM entry_at('"Visible"."Empty"', 4094, NULL, true){suffix}"#);
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), usize::from(suffix.is_empty()));
        if suffix.is_empty() {
            assert_eq!(
                batch.column_by_name("default").unwrap().as_binary::<i32>().value(0),
                [0xFE]
            );
        }
    }
}
