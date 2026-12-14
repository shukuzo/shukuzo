//! Plans, then answers, each saved Finney statement of `docs/types/finney` over a store built from
//! the committed slice of recorded Finney blocks. `plan` starts a session at the head from the one
//! owner of its declarations and plans the statement to its stream; `answer` does that and reads
//! every batch. Statements prepare their tables and read history on the blocking pool and run
//! partitions as tokio tasks, so the first count, which covers every thread, is a statement's cost;
//! the calling thread's is the part its caller's own thread runs.
use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::{Decode as _, Encode as _};
use shukuzo_sql::session::Head;

use crate::{query, slice};

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    // The statements name recorded Finney blocks and an account signing in them; over the
    // slice they read the slice's kept history, which begins at the block after its first, its
    // ten first blocks, its open blocks above the last closed range and its busiest signer.
    let slice = shukuzo_test_support::slice::slice();
    let first = slice.first.0.number + 1;
    let last = head.header().number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    let mut signed = BTreeMap::<Vec<u8>, usize>::new();
    for extrinsic in slice.blocks.iter().flat_map(|block| &block.body) {
        let bytes = Vec::<u8>::decode(&mut extrinsic.encode().as_slice()).unwrap();
        // A signed version 4 extrinsic names its signer as `MultiAddress::Id` and an account.
        if bytes[..2] == [0x84, 0x00] {
            *signed.entry(bytes[2..34].to_vec()).or_default() += 1;
        }
    }
    let (account, _) = signed.iter().max_by_key(|(_, count)| **count).unwrap();
    let over_slice = |sql: &str| {
        sql.replace("8867449", &first.to_string())
            .replace("8874496", &last.to_string())
            .replace("8870000", &first.to_string())
            .replace("8870009", &(first + 9).to_string())
            .replace("8871936", &open.to_string())
            .replace(
                "a6cc3fd00ad782e8ac65be7540cdc810809bba62451da1ec46186ed9e7213c37",
                &hex::encode(account),
            )
    };
    let statements = [
        ("account_activity", include_str!("../../../docs/types/finney/account_activity.sql")),
        ("account_events", include_str!("../../../docs/types/finney/account_events.sql")),
        ("extrinsic_outcome", include_str!("../../../docs/types/finney/extrinsic_outcome.sql")),
        ("metagraph", include_str!("../../../docs/types/finney/metagraph.sql")),
        ("open_events", include_str!("../../../docs/types/finney/open_events.sql")),
        ("storage_upgrades", include_str!("../../../docs/types/finney/storage_upgrades.sql")),
        ("subtensor_events", include_str!("../../../docs/types/finney/subtensor_events.sql")),
    ];
    // reason: a session's stream runs the partitions DataFusion spawns on the runtime's worker
    // while the calling thread reads its batches, so the runtime keeps one worker of its own.
    let runtime = query::runtime();
    // reason: the node holds one owner of the head's declarations for every statement it serves.
    let owner = Head::new(Arc::clone(&store));
    let plan = |sql: &str| query::plan(&runtime, &owner, &head, sql);
    for (name, sql) in statements {
        let sql = over_slice(sql);
        shukuzo_test_utils::bench::bench(&format!("plan {name}"), 10, || plan(&sql));
        shukuzo_test_utils::bench::bench(&format!("answer {name}"), 10, || {
            query::collect(&runtime, plan(&sql))
        });
    }
}
