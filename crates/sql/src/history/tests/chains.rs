use crate::history::tests;
use crate::history::tests::store;
use crate::session::{Head, Session};
use crate::table;
use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::UInt16Type;
use rayon::ThreadPoolBuilder;
use serde_json::{Value, json};
use shukuzo_core::merkle::StorageBytes;

use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, StoreError};
use std::sync::Arc;

#[tokio::test]
async fn preserve_accepted_input() {
    let (_directory, _source, proven, input) = store(0, None);
    let original: Value = serde_json::from_slice(&input).unwrap();
    for present in [false, true] {
        let mut document = original.clone();
        if present {
            document["name"] = json!("A quoted \"chain\" \u{d55c}\u{ae00}");
            document["forkId"] = json!("fork-1");
            document["properties"] = json!({"ss58Format": 42});
        }
        let (chain, storage) = Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &tests::executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap();
        assert_eq!(
            chain.name(),
            if present { "A quoted \"chain\" \u{d55c}\u{ae00}" } else { "generated" }
        );
        assert_eq!(chain.fork_id(), present.then_some("fork-1"));
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: shukuzo_store::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: shukuzo_store::sync::testing::observed,
                },
                budgets: shukuzo_store::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: tests::OPEN_FILES,
                },
            },
            None,
            &tests::RANDOMNESS,
        )
        .unwrap();
        let head = proven.blocks()[0].1.clone();
        {
            let rows = storage.top.iter().map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                })
            });
            let _import = store.import_lock().write();
            let _ = store.bootstrap(rows, &head, None).unwrap();
        }
        let session =
            Session::new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).await.unwrap();
        let context = tests::context(&session);
        let _ = context
            .register_table("chains", Arc::new(table::chains(session.tables()).unwrap()))
            .unwrap();
        let rows = context.sql("SELECT * FROM chains").await.unwrap().collect().await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.num_rows(), 1);
        assert_eq!(
            row.schema().fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
            ["genesis_hash", "name", "ss58_format", "fork_id"]
        );
        let genesis = store.chain().genesis().hash();
        assert_eq!(row.column(0).as_fixed_size_binary().value(0), genesis.as_bytes());
        assert!(row.column(1).is_valid(0));
        for column in 2..4 {
            assert_eq!(row.column(column).is_valid(0), present);
        }
        if present {
            assert_eq!(
                row.column(1).as_string::<i32>().value(0),
                "A quoted \"chain\" \u{d55c}\u{ae00}"
            );
            assert_eq!(row.column(2).as_primitive::<UInt16Type>().value(0), 42);
            assert_eq!(row.column(3).as_string::<i32>().value(0), "fork-1");
        }
    }
    for field in ["name", "forkId"] {
        let mut document = original.clone();
        document[field] = json!(42);
        assert!(matches!(
            Request::new(
                &serde_json::to_vec(&document).unwrap(),
                &tests::executor(),
                core::num::NonZeroU32::new(32),
            ),
            Err(StoreError::ParseChainSpec(source)) if source.to_string().contains("invalid type: integer `42`, expected a string")
        ));
    }
}
