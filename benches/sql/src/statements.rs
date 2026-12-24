//! Plans, then answers, each recorded example in the SQL guide over a store built from
//! the committed slice of recorded Finney blocks. `plan` starts a session at the head from the one
//! owner of its declarations and plans the statement; `answer` does that, runs it and reads every
//! batch. Statements prepare their tables and read history on the blocking pool and run
//! partitions as tokio tasks, so the first count, which covers every thread, is a statement's cost;
//! the calling thread's is the part its caller's own thread runs.
use crate::{query, recorded};

pub(crate) fn run() {
    let (_built, head, owner) = recorded::whole();
    for (name, sql) in shukuzo_test_support::slice::examples() {
        shukuzo_test_utils::bench::bench(&format!("plan {name}"), 10, || {
            query::plan(&owner, &head, sql)
        });
        shukuzo_test_utils::bench::bench(&format!("answer {name}"), 10, || {
            query::answer(&owner, &head, sql)
        });
    }
}
