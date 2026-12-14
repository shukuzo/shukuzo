//! Answers one storage value through SQL at the head, in the open range above the last closed
//! file range, in a closed range and at the oldest kept block: a plain value, `System.Number`, and
//! one key of a map, `System.Account`, beside `SELECT 1`, the cost of a statement that reads no
//! store. Each answer starts a session at the head from the one owner of its declarations, plans
//! the statement and reads every batch.
use std::sync::Arc;

use shukuzo_sql::session::Head;

use crate::{query, slice};

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    let last = head.header().number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    let oldest = shukuzo_test_support::slice::slice().first.0.number + 1;
    let closed = open - BLOCKS_PER_FILE / 2;
    // The slice's first account by key: an account its first state holds.
    let account = shukuzo_test_support::slice::slice().state[&None]
        .range(
            hex::decode("26aa394eea5630e07c48ae0c9558cef7b99d880ec681799c0cf30e8886371da9")
                .unwrap()..,
        )
        .next()
        .map(|(key, _)| hex::encode(&key[48..]))
        .unwrap();
    // reason: a session's stream runs the partitions DataFusion spawns on the runtime's worker
    // while the calling thread reads its batches, so the runtime keeps one worker of its own.
    let runtime = query::runtime();
    // reason: the node holds one owner of the head's declarations for every statement it serves.
    let owner = Head::new(Arc::clone(&store));
    let answer = |sql: &str| {
        let reader = query::plan(&runtime, &owner, &head, sql);
        let rows = query::rows(&runtime, reader);
        assert_eq!(rows, 1, "{sql}");
    };
    shukuzo_test_utils::bench::bench("answer SELECT 1", 50, || answer("SELECT 1"));
    for (tier, block) in [("head", last), ("open", open), ("closed", closed), ("oldest", oldest)] {
        let number = format!(r#"SELECT value FROM "System"."Number" VERSION AS OF {block}"#);
        shukuzo_test_utils::bench::bench(&format!("answer Number {tier}"), 50, || answer(&number));
        let account = format!(
            "SELECT value FROM System.Account VERSION AS OF {block} WHERE key_0 = X'{account}'"
        );
        shukuzo_test_utils::bench::bench(&format!("answer Account {tier}"), 50, || {
            answer(&account)
        });
    }
}
