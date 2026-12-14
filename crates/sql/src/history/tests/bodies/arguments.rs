use crate::arguments;
use crate::history::tests;
use crate::history::tests::{bodies, closed};
use arrow::array::{Array as _, AsArray as _};
use datafusion::common::ScalarValue;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v15;
use parity_scale_codec::Encode;
use scale_info::{TypeInfo, meta_type};
use shukuzo_test_support::runtime::metadata_code;

use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::Compiler;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Encode, TypeInfo)]
struct Key(u32);

#[derive(Encode, TypeInfo)]
struct Account(Box<MultiAddress<Self, u32>>);

fn account(value: u32) -> Account {
    Account(Box::new(MultiAddress::Index(value)))
}

#[tokio::test]
async fn query_arguments_reencode_exactly() {
    for recursive in [true, false] {
        let encoded = |value| {
            if recursive { account(value).encode() } else { Key(value).encode() }
        };
        let path = if recursive { Account::type_info().path } else { Key::type_info().path };
        let mut metadata = bodies::metadata(
            if recursive {
                meta_type::<MultiAddress<Account, u32>>()
            } else {
                meta_type::<MultiAddress<Key, u32>>()
            },
            ["Keys", "OtherKeys"]
                .into_iter()
                .map(|name| v15::StorageEntryMetadata {
                    name,
                    modifier: v15::StorageEntryModifier::Optional,
                    ty: v15::StorageEntryType::Map {
                        hashers: vec![v15::StorageHasher::Identity],
                        key: if recursive { meta_type::<Account>() } else { meta_type::<Key>() },
                        value: meta_type::<u32>(),
                    },
                    default: Vec::new(),
                    docs: Vec::new(),
                })
                .collect(),
        );
        if recursive {
            metadata.extrinsic.signature_ty = metadata.extrinsic.address_ty;
        }
        let registry = metadata.types.clone();
        let id = registry
            .types
            .iter()
            .find(|ty| {
                ty.ty.path.segments.iter().map(String::as_str).eq(path.segments.iter().copied())
            })
            .unwrap()
            .id;
        let code = metadata_code(1, 1, metadata.into());
        let identity =
            shukuzo_store::runtime::Code::new(&code, &shukuzo_test_support::runtime::executor())
                .unwrap()
                .metadata()
                .unwrap()
                .identity();
        let index_types = Schema::try_new(
            Arc::new(shukuzo_test_support::runtime::registry_metadata(registry)),
            &identity,
            &[("value", id)],
        )
        .unwrap();
        let mut compiler = Compiler::new(&index_types);
        let root = compiler.tree(id).unwrap();
        let wire = compiler.finish(root).unwrap();
        let mut charge = Charge::default();
        let index_decl = Declaration::bound("value", (&wire).into(), &mut charge).unwrap();
        let index_domain = Domain::new_charged(&[index_decl], &mut charge).unwrap();
        let prefix = encode_storage_key_prefix("Storage", "Keys").to_vec();
        let mut state = BTreeMap::from([(CODE.to_vec(), code)]);
        for value in [3, 5] {
            let _ = state.insert([prefix.clone(), encoded(value)].concat(), value.encode());
        }
        let _ = state.insert(
            [encode_storage_key_prefix("Storage", "OtherKeys").to_vec(), encoded(9)].concat(),
            9_u32.encode(),
        );
        let body = |value| {
            let mut bytes = vec![0x84, 0];
            bytes.extend(encoded(value));
            if recursive {
                bytes.extend(MultiAddress::<Account, u32>::Id(account(value + 100)).encode());
            } else {
                bytes.extend([9; 64]);
            }
            bytes.extend(bodies::Call::Ledger(bodies::Ledger::Empty).encode());
            OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
        };
        let (_genesis_directory, genesis, _, _, _) = tests::runtimes::setup(
            &[state.clone()],
            serde_json::json!({}),
            serde_json::json!({}),
            0,
        );
        genesis.close_all().unwrap();
        let mut index_session = tests::session(&genesis, 64 << 20).await;
        let (_directory, store, _, _document) = closed(
            vec![state.clone(), state.clone(), state],
            [Vec::new(), vec![body(3), body(5)], Vec::new()],
            None,
            &[],
        );
        let mut session = tests::session(&store, 64 << 20).await;
        let path = path.segments.join("::");
        {
            let aliased = if !recursive {
                let sql = "SELECT key_0 AS value, NULL, value AS expected FROM \"Ledger\".\"Keys\" ORDER BY expected";
                Some(tests::rows(&mut session, sql).await)
            } else {
                None
            };
            let query = "SELECT key_0, value FROM \"Ledger\".\"Keys\" ORDER BY value";
            let values = tests::rows(&mut session, query).await;
            assert_eq!(values.num_rows(), 2);
            let value = values.column_by_name("key_0").unwrap();
            if let Some(aliased) = aliased {
                let name = "key_0";
                assert_eq!(
                    aliased.schema().field(0).metadata(),
                    values.schema().field_with_name(name).unwrap().metadata()
                );
                for row in 0..2 {
                    assert_eq!(
                        ScalarValue::try_from_array(aliased.column(0), row).unwrap(),
                        ScalarValue::try_from_array(value, row).unwrap()
                    );
                }
            }
            assert_ne!(
                ScalarValue::try_from_array(value, 0).unwrap(),
                ScalarValue::try_from_array(value, 1).unwrap()
            );
            for row in 0..2 {
                let parameter = ScalarValue::try_from_array(value, row).unwrap();
                let query = format!(
                    "SELECT key FROM index('{path}', {}, 0, 0)",
                    tests::constant(&parameter)
                );
                let result = tests::rows(&mut index_session, &query).await;
                assert_eq!(result.num_rows(), 1, "index");
                assert_eq!(
                    result.column(0).as_binary_view().value(0),
                    [prefix.clone(), encoded([3, 5][row])].concat()
                );
                let field = index_domain.field();
                let array = arguments::array(&parameter, field).unwrap();
                let bytes = index_domain.literal(array.as_ref(), 0, &mut charge).unwrap().unwrap();
                assert_eq!(bytes, encoded([3, 5][row]), "index");
            }
        }
    }
}

#[tokio::test]
async fn a_fixed_width_key_accepts_only_values_in_its_domain() {
    use datafusion::dataframe::DataFrame;

    let metadata = bodies::metadata(
        meta_type::<MultiAddress<sp_core::crypto::AccountId32, u32>>(),
        vec![v15::StorageEntryMetadata {
            name: "Bytes",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: meta_type::<[u8; 32]>(),
                value: meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        }],
    );
    let key = [encode_storage_key_prefix("Storage", "Bytes").as_slice(), &[7; 32]].concat();
    let state = BTreeMap::from([
        (CODE.to_vec(), metadata_code(1, 1, metadata.into())),
        (key, 23_u32.encode()),
    ]);
    let (_directory, store, _, _) = closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
    );
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT value FROM Ledger.Bytes WHERE key_0 = $1";
    for (key, expected) in [
        (ScalarValue::Binary(Some(vec![7; 32])), 1),
        (ScalarValue::LargeBinary(Some(vec![7; 32])), 1),
        (ScalarValue::FixedSizeBinary(32, Some(vec![7; 32])), 1),
        (ScalarValue::Binary(Some(vec![7; 31])), 0),
        (ScalarValue::Null, 0),
    ] {
        let written = if matches!(key, ScalarValue::LargeBinary(_)) {
            "SELECT value FROM Ledger.Bytes WHERE key_0 = CAST($1 AS BYTEA)"
        } else {
            sql
        };
        let (plan, _) = session.prepare(written, vec![key].into(), false).await.unwrap();
        let data = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        assert_eq!(data.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(), expected);
        for batch in data.iter().filter(|batch| batch.num_rows() != 0) {
            let value = batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(value.null_count(), 0);
            assert_eq!(value.value(0), 23);
        }
    }
    let text = session
        .prepare(sql, vec![ScalarValue::Utf8(Some(String::from("text")))].into(), false)
        .await;
    let error = text.err().expect("a text value does not bind a binary key");
    assert!(error.to_string().contains("argument"), "{error}");
}
