//! Starts sessions and answers the statements a client writes against each relation, over a store
//! built from the committed slice of recorded Finney blocks, as series on one input: a session at
//! the head, at the other kept places and on a new head owner, whose first statement declares
//! the head's relations; a head table at 1, 100 and all its rows and by one key; history over 1,
//! 16 and 128 blocks and historical points; the newest and the filtered extrinsics and
//! event writes; an account's index; blocks; counts; and the shell's catalogue statements. Each answer
//! starts a session at the head from the one owner of its declarations, plans the statement and
//! reads every batch.
use crate::{memory, query, slice};

use parity_scale_codec::{Decode as _, Encode as _};
use shukuzo_sql::session::Head;
use shukuzo_test_utils::bench::bench;
use sp_runtime::generic::BlockId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE, &crate::RANDOMNESS);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    let slice = shukuzo_test_support::slice::slice();
    let first = slice.first.0.number;
    let last = head.header().number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    // System.Account's prefix: an account's key follows it with its hash and the account.
    let accounts =
        hex::decode("26aa394eea5630e07c48ae0c9558cef7b99d880ec681799c0cf30e8886371da9").unwrap();
    // The slice's first account by key: an account its first state holds.
    let account = slice.state[&None]
        .range(accounts.clone()..)
        .next()
        .map(|(key, _)| hex::encode(&key[48..]))
        .unwrap();
    let keys = shukuzo_store::import::keys_after(store.first_history_point().unwrap());
    // An account the slice creates from `keys` on: an index's keys are presence changes, so its
    // lookup answers the creation.
    let mut written = BTreeSet::new();
    let created = slice
        .blocks
        .iter()
        .zip(&slice.changes)
        .flat_map(|(block, changes)| {
            changes.get(&None).into_iter().flatten().map(|row| (block.header.number, row))
        })
        .filter(|(_, (key, value))| {
            key.starts_with(&accounts) && value.is_some() && !slice.state[&None].contains_key(key)
        })
        .find(|(number, (key, _))| written.insert(key.as_slice()) && *number >= keys)
        .map(|(_, (key, _))| hex::encode(&key[48..]))
        .unwrap();
    let mut signed = BTreeMap::<Vec<u8>, usize>::new();
    for extrinsic in slice.blocks.iter().flat_map(|block| &block.body) {
        let bytes = Vec::<u8>::decode(&mut extrinsic.encode().as_slice()).unwrap();
        // A signed version 4 extrinsic names its signer as `MultiAddress::Id` and an account.
        if bytes[..2] == [0x84, 0x00] {
            *signed.entry(bytes[2..34].to_vec()).or_default() += 1;
        }
    }
    let (signer, _) = signed.iter().max_by_key(|(_, count)| **count).unwrap();
    let signer = hex::encode(signer);
    // reason: a session's stream runs the partitions DataFusion spawns on the runtime's worker
    // while the calling thread reads its batches, so the runtime keeps one worker of its own.
    let runtime = query::runtime();
    // reason: the node holds one owner of the head's declarations for every statement it serves.
    let owner = query::head(Arc::clone(&store));
    let planning = query::planning();
    let new_owner = || Head::new(Arc::clone(&store)).with_planning_worker(planning.clone());
    let rows = |owner: &Head, sql: &str| -> usize {
        let reader = query::plan(&runtime, owner, &head, sql);
        query::rows(&runtime, reader)
    };

    bench("start a session", 200, || {
        runtime.block_on(query::session(&owner, head.clone())).unwrap()
    });
    bench("start a session on a new head owner", 10, || {
        runtime.block_on(query::session(&new_owner(), head.clone())).unwrap()
    });
    bench("answer SELECT 1 on a new head owner", 10, || {
        assert_eq!(rows(&new_owner(), "SELECT 1"), 1);
    });

    let start = first + 1;
    let statements = [
        (
            "answer System.Account LIMIT 1",
            r#"SELECT key_0, hashed, value FROM "System"."Account" LIMIT 1"#.to_owned(),
        ),
        (
            "answer System.Account LIMIT 100",
            r#"SELECT key_0, hashed, value FROM "System"."Account" LIMIT 100"#.to_owned(),
        ),
        (
            "answer System.Account",
            r#"SELECT key_0, hashed, value FROM "System"."Account""#.to_owned(),
        ),
        (
            "answer System.Account by key",
            format!(
                r#"SELECT key_0, hashed, value FROM "System"."Account" WHERE key_0 = X'{account}'"#
            ),
        ),
        (
            "answer System.Number changes of 1 block",
            format!("SELECT * FROM table_changes('System.Number', {last}, {last})"),
        ),
        (
            "answer System.Number changes of 16 blocks",
            format!("SELECT * FROM table_changes('System.Number', {}, {last})", last - 15),
        ),
        (
            "answer System.Number changes of 128 blocks",
            format!("SELECT * FROM table_changes('System.Number', {start}, {last})"),
        ),
        (
            "answer System.Events changes of 1 block",
            format!("SELECT * FROM table_changes('System.Events', {last}, {last})"),
        ),
        (
            "answer System.Events changes of 16 blocks",
            format!("SELECT * FROM table_changes('System.Events', {}, {last})", last - 15),
        ),
        (
            "answer System.Events changes of 128 blocks",
            format!("SELECT * FROM table_changes('System.Events', {start}, {last})"),
        ),
        (
            "answer System.Number version at last block",
            format!("SELECT * FROM System.Number VERSION AS OF {last}"),
        ),
        (
            "answer System.Number version 15 blocks before last",
            format!("SELECT * FROM System.Number VERSION AS OF {}", last - 15),
        ),
        (
            "answer System.Number version at start of the slice",
            format!("SELECT * FROM System.Number VERSION AS OF {start}"),
        ),
        (
            "answer extrinsics newest 200",
            format!(
                "SELECT block, index, preamble, address, signature, call, extensions, signed_account FROM extrinsics WHERE block BETWEEN {start} AND {last} ORDER BY block DESC, index DESC LIMIT 200"
            ),
        ),
        (
            "answer extrinsics of one signer",
            format!(
                "SELECT block, index, preamble, address, signature, call, extensions, signed_account FROM extrinsics WHERE block BETWEEN {start} AND {last} AND signed_account = X'{signer}'"
            ),
        ),
        (
            "answer newest event lists",
            format!(
                "SELECT * FROM table_changes('System.Events', {start}, {last}) WHERE hashed IS NOT NULL ORDER BY block DESC LIMIT 200"
            ),
        ),
        (
            "answer events of one kind",
            format!(
                "SELECT block, event FROM (SELECT block, unnest(value) AS event FROM table_changes('System.Events', {start}, {last})) WHERE event.event.pallet = 'TransactionPayment' AND event.event.name = 'TransactionFeePaid'"
            ),
        ),
        (
            "answer index of a created account",
            format!(
                "SELECT * FROM index('sp_core::crypto::AccountId32', X'{created}', {keys}, {last})"
            ),
        ),
        ("answer blocks", format!("SELECT * FROM blocks WHERE number BETWEEN {start} AND {last}")),
        (
            "answer blocks newest 1",
            format!(
                "SELECT * FROM blocks WHERE number BETWEEN {start} AND {last} ORDER BY number DESC LIMIT 1"
            ),
        ),
        (
            "count blocks",
            format!("SELECT count(*) FROM blocks WHERE number BETWEEN {start} AND {last}"),
        ),
        (
            "count extrinsics",
            format!("SELECT count(*) FROM extrinsics WHERE block BETWEEN {start} AND {last}"),
        ),
        ("count System.Account", r#"SELECT count(*) FROM "System"."Account""#.to_owned()),
        (
            "count System.Events changes",
            format!("SELECT count(*) FROM table_changes('System.Events', {start}, {last})"),
        ),
        ("answer SHOW TABLES", "SHOW TABLES".to_owned()),
        ("answer DESCRIBE System.Account", r#"DESCRIBE "System"."Account""#.to_owned()),
    ];
    // reason: the newest extrinsics take a third of a second, so each statement runs twice after
    // its first answer, which warms it.
    for (name, sql) in statements {
        let count = rows(&owner, &sql);
        assert!(count > 0, "{sql}");
        println!("{name} yielded {count} rows");
        bench(name, 2, || rows(&owner, &sql));
    }
    for (place, block) in [
        ("open", open),
        ("closed", open - BLOCKS_PER_FILE / 2),
        ("oldest", first + 1),
        ("first", first),
    ] {
        bench(&format!("start a session {place}"), 50, || {
            runtime
                .block_on(owner.session(Some(&BlockId::Number(block)), memory::QUERY_BYTES))
                .unwrap()
                .unwrap()
        });
    }
}
