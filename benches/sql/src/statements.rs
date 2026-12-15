//! Plans, then answers, each recorded example in the SQL guide over a store built from
//! the committed slice of recorded Finney blocks. `plan` starts a session at the head from the one
//! owner of its declarations and plans the statement to its stream; `answer` does that and reads
//! every batch. Statements prepare their tables and read history on the blocking pool and run
//! partitions as tokio tasks, so the first count, which covers every thread, is a statement's cost;
//! the calling thread's is the part its caller's own thread runs.
use std::sync::Arc;

use shukuzo_sql::session::Head;

use crate::{query, slice};

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    // reason: a session's stream runs the partitions DataFusion spawns on the runtime's worker
    // while the calling thread reads its batches, so the runtime keeps one worker of its own.
    let runtime = query::runtime();
    // reason: the node holds one owner of the head's declarations for every statement it serves.
    let owner = Head::new(Arc::clone(&store));
    let plan = |sql: &str| query::plan(&runtime, &owner, &head, sql);
    for (name, sql) in shukuzo_test_support::slice::examples() {
        shukuzo_test_utils::bench::bench(&format!("plan {name}"), 10, || plan(sql));
        shukuzo_test_utils::bench::bench(&format!("answer {name}"), 10, || {
            query::collect(&runtime, plan(sql))
        });
    }
}
