use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{UInt8Type, UInt16Type};
use serde_json::{Value, json};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::StoreError;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;

use crate::history::tests;
use crate::session::Session;
use crate::session::tests::Head;
use crate::table;

#[tokio::test]
async fn preserve_accepted_input() {
    let (_directory, _source, proven, input) = tests::store(0, None);
    let original: Value = serde_json::from_slice(&input).unwrap();
    for present in [false, true] {
        let mut document = original.clone();
        if present {
            document["name"] = json!("A quoted \"chain\" \u{d55c}\u{ae00}");
            document["forkId"] = json!("fork-1");
            document["id"] = json!("example");
            document["properties"] =
                json!({"ss58Format": 42, "tokenSymbol": "UNIT", "tokenDecimals": 9});
        }
        let (chain, storage) = Request::try_new(
            &serde_json::to_vec(&document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        assert_eq!(
            chain.name(),
            if present { "A quoted \"chain\" \u{d55c}\u{ae00}" } else { "generated" }
        );
        assert_eq!(chain.fork_id(), present.then_some("fork-1"));
        let directory = shukuzo_test_utils::directory::scratch();
        let store = shukuzo_store::testing::open(
            directory.path(),
            chain,
            Some(Pruning::default()),
            shukuzo_store::sync::testing::observed,
        );
        let head = proven.blocks()[0].clone();
        let rows = storage.top.iter().map(|(key, value)| shukuzo_store::Row {
            child: None,
            key: key.clone(),
            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
        });
        shukuzo_store::testing::bootstrap(&store, rows, &head);
        let session =
            Session::try_new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).unwrap();
        let context = tests::context(&session);
        let client = crate::boundary::tests::connect(store.read_view(), &head).unwrap();
        let _ = context
            .register_table("chains", Arc::new(table::chains(client.open()).unwrap()))
            .unwrap();
        let rows = context.sql("SELECT * FROM chains").await.unwrap().collect().await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.num_rows(), 1);
        assert_eq!(
            row.schema().fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
            ["id", "name", "ss58_format", "token_symbol", "token_decimals"]
        );
        for (index, property) in [(0, "id"), (1, "name")] {
            assert!(row.column(index).is_valid(0));
            assert_eq!(
                row.column(index).as_string::<i32>().value(0),
                document[property].as_str().unwrap()
            );
        }
        for column in 2..5 {
            assert_eq!(row.column(column).is_valid(0), present);
        }
        if present {
            assert_eq!(row.column(2).as_primitive::<UInt16Type>().value(0), 42);
            assert_eq!(row.column(3).as_string::<i32>().value(0), "UNIT");
            assert_eq!(row.column(4).as_primitive::<UInt8Type>().value(0), 9);
        }
    }
    for field in ["id", "name", "forkId"] {
        let mut document = original.clone();
        document[field] = json!(42);
        assert!(matches!(
            Request::try_new(
                &serde_json::to_vec(&document).unwrap(),
                &shukuzo_test_support::runtime::executor(),
                core::num::NonZeroU32::new(32), None,
            ),
            Err(StoreError::ParseChainSpec(source)) if source.to_string().contains("invalid type: integer `42`, expected a string")
        ));
    }
}
