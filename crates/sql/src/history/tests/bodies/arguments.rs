use std::collections::BTreeMap;

use arrow::array::{Array as _, AsArray as _};
use datafusion::common::ScalarValue;
use frame_decode::storage;
use frame_metadata::v15;
use parity_scale_codec::Encode;
use scale_info::{self, TypeInfo};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_test_support::runtime;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::history::tests::{self, bodies};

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
                scale_info::meta_type::<MultiAddress<Account, u32>>()
            } else {
                scale_info::meta_type::<MultiAddress<Key, u32>>()
            },
            ["Keys", "OtherKeys"]
                .into_iter()
                .map(|name| v15::StorageEntryMetadata {
                    name,
                    modifier: v15::StorageEntryModifier::Optional,
                    ty: v15::StorageEntryType::Map {
                        hashers: vec![v15::StorageHasher::Identity],
                        key: if recursive {
                            scale_info::meta_type::<Account>()
                        } else {
                            scale_info::meta_type::<Key>()
                        },
                        value: scale_info::meta_type::<u32>(),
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
        let code = runtime::metadata_code(1, 1, metadata.into());
        let metadata_prefixed = runtime::registry_metadata(registry);
        let runtime =
            shukuzo_core::schema::declaration::Runtime::read(&metadata_prefixed.1).unwrap();
        let wire = runtime.tree(id).unwrap();
        let mut charge = Charge::default();
        let index_decl = Declaration::bound("value", &(&wire).into(), &mut charge).unwrap();
        let index_domain = Domain::new_charged(&[index_decl], &mut charge).unwrap();
        let prefix = storage::encode_storage_key_prefix("Storage", "Keys").to_vec();
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
        for value in [3, 5] {
            let _ = state.insert([prefix.clone(), encoded(value)].concat(), value.encode());
        }
        let _ = state.insert(
            [storage::encode_storage_key_prefix("Storage", "OtherKeys").to_vec(), encoded(9)]
                .concat(),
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
        let (_directory, store, _, _document) = tests::closed(
            vec![state.clone(), state.clone(), state],
            [Vec::new(), vec![body(3), body(5)], Vec::new()],
            None,
            &[],
        );
        let mut session = tests::session(&store).await;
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
                let query = format!("SELECT Ledger.Keys({})", tests::constant(&parameter));
                let result = tests::rows(&mut session, &query).await;
                assert_eq!(result.column(0), &values.column(1).slice(row, 1));
                let field = index_domain.field();
                let array = crate::relation::array(&parameter, field).unwrap();
                let bytes = index_domain.literal(array.as_ref(), 0, None).unwrap().unwrap();
                assert_eq!(bytes, encoded([3, 5][row]), "index");
            }
        }
    }
}

#[tokio::test]
async fn a_fixed_width_key_accepts_only_values_in_its_domain() {
    let metadata = bodies::metadata(
        scale_info::meta_type::<MultiAddress<sp_core::crypto::AccountId32, u32>>(),
        vec![
            v15::StorageEntryMetadata {
                name: "Bytes",
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key: scale_info::meta_type::<[u8; 32]>(),
                    value: scale_info::meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            },
            v15::StorageEntryMetadata {
                name: "Accounts",
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key: scale_info::meta_type::<sp_core::crypto::AccountId32>(),
                    value: scale_info::meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            },
        ],
    );
    let key =
        [storage::encode_storage_key_prefix("Storage", "Bytes").as_slice(), &[7; 32]].concat();
    let account =
        [storage::encode_storage_key_prefix("Storage", "Accounts").as_slice(), &[9; 32]].concat();
    let state = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime::metadata_code(1, 1, metadata.into())),
        (key, 23_u32.encode()),
        (account, 29_u32.encode()),
    ]);
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), Vec::new(), Vec::new()],
        Some(42),
        &[],
    );
    let session = tests::session(&store).await;
    let sql = "SELECT value FROM Ledger.Bytes WHERE key_0 = $1";
    for (key, expected) in [
        (ScalarValue::Binary(Some(vec![7; 32])), 1),
        (ScalarValue::LargeBinary(Some(vec![7; 32])), 1),
        (ScalarValue::FixedSizeBinary(32, Some(vec![7; 32])), 1),
        (ScalarValue::Null, 0),
    ] {
        let written = if matches!(key, ScalarValue::LargeBinary(_)) {
            "SELECT value FROM Ledger.Bytes WHERE key_0 = CAST($1 AS BYTEA)"
        } else {
            sql
        };
        let (plan, _) = session.prepare(written, vec![key.into()]).await.unwrap();
        let data = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        assert_eq!(data.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(), expected);
        for batch in data.iter().filter(|batch| batch.num_rows() != 0) {
            let value = batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(value.null_count(), 0);
            assert_eq!(value.value(0), 23);
        }
    }
    let short = session.prepare(sql, vec![ScalarValue::Binary(Some(vec![7; 31])).into()]).await;
    let error = short.expect_err("a wrong-width binary key must be refused");
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "Byte slice does not have the same length as FixedSizeBinaryBuilder value lengths"
    );
    let account_binary = session
        .prepare("SELECT value FROM Ledger.Accounts WHERE key_0 = X'0707'", Vec::new())
        .await;
    let error = account_binary.expect_err("raw binary must not bind an account key");
    assert_eq!(crate::error::wording(&error).to_string(), "argument cannot convert Binary to Utf8");
    let hex = "09".repeat(32);
    for expression in [
        format!("ss58(X'{hex}')"),
        format!("ss58('0x{hex}')"),
        format!("X'{hex}'"),
        format!("from_ss58(ss58(X'{hex}'))"),
    ] {
        let sql = format!("SELECT Ledger.Accounts({expression})");
        let batch = session.execute(&sql, Vec::new()).await.unwrap();
        let value = batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
        assert_eq!(value.iter().collect::<Vec<_>>(), [Some(29)], "{sql}");
    }
    let short = session.execute("SELECT ss58('0x07')", Vec::new()).await;
    let error = short.expect_err("an account has 32 bytes");
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "fixed binary of 32 bytes requires 0x followed by 64 hex digits, got '0x07'"
    );
    let text =
        session.prepare(sql, vec![ScalarValue::Utf8(Some(String::from("text"))).into()]).await;
    let error = text.expect_err("a text value does not bind a binary key");
    assert!(error.to_string().contains("fixed binary of 32 bytes requires 0x"), "{error}");
}
