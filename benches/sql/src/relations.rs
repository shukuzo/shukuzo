//! Answers the statements a client writes against each relation, over a store built from the
//! committed slice of recorded Finney blocks, as series on one input: a head table at 1, 100 and
//! all its rows and by one key; history over 1, 16 and 128 blocks and historical points; the
//! newest and the filtered extrinsics and event writes; an account's index; blocks; counts; and
//! the shell's catalogue statements. Each answer plans the statement at the head and reads every
//! batch.
use std::collections::{BTreeMap, BTreeSet};

use parity_scale_codec::{Decode as _, Encode as _};

use crate::{query, recorded};

pub(crate) fn run() {
    let (built, head, owner) = recorded::whole();
    let slice = shukuzo_test_support::slice::slice();
    let first = slice.first.0.number;
    let last = head.header().number;
    let accounts = hex::decode(recorded::ACCOUNT).unwrap();
    let account = recorded::account();
    let keys = shukuzo_store::import::keys_after(built.store.first_history_point().unwrap());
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

    let start = first + 1;
    let statements = [
        (
            "answer System.Account LIMIT 1",
            r#"SELECT key_0, value FROM "System"."Account" LIMIT 1"#.to_owned(),
        ),
        (
            "answer System.Account LIMIT 100",
            r#"SELECT key_0, value FROM "System"."Account" LIMIT 100"#.to_owned(),
        ),
        ("answer System.Account", r#"SELECT key_0, value FROM "System"."Account""#.to_owned()),
        (
            "answer System.Account by key",
            format!(r#"SELECT key_0, value FROM "System"."Account" WHERE key_0 = '{account}'"#),
        ),
        (
            "answer System.Number changes of 1 block",
            format!("SELECT * FROM changes.System.Number WHERE block = {last}"),
        ),
        (
            "answer System.Number changes of 16 blocks",
            format!(
                "SELECT * FROM changes.System.Number WHERE block BETWEEN {} AND {last}",
                last - 15
            ),
        ),
        (
            "answer System.Number changes of 128 blocks",
            format!("SELECT * FROM changes.System.Number WHERE block BETWEEN {start} AND {last}"),
        ),
        (
            "answer System.Events changes of 1 block",
            format!("SELECT * FROM changes.System.Events WHERE block = {last}"),
        ),
        (
            "answer System.Events changes of 16 blocks",
            format!(
                "SELECT * FROM changes.System.Events WHERE block BETWEEN {} AND {last}",
                last - 15
            ),
        ),
        (
            "answer System.Events changes of 128 blocks",
            format!("SELECT * FROM changes.System.Events WHERE block BETWEEN {start} AND {last}"),
        ),
        (
            "answer System.Number version at last block",
            format!("SELECT block, value FROM System.Number VERSION AS OF {last}"),
        ),
        (
            "answer System.Number version 15 blocks before last",
            format!("SELECT block, value FROM System.Number VERSION AS OF {}", last - 15),
        ),
        (
            "answer System.Number version at start of the slice",
            format!("SELECT block, value FROM System.Number VERSION AS OF {start}"),
        ),
        (
            "answer extrinsics newest 200",
            format!(
                "SELECT block, timestamp, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN {start} AND {last} ORDER BY block DESC, extrinsic DESC LIMIT 200"
            ),
        ),
        (
            "answer extrinsics of one signer",
            format!(
                "SELECT block, timestamp, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN {start} AND {last} AND address.\"Id\" = ss58(X'{signer}') ORDER BY block, extrinsic"
            ),
        ),
        (
            "answer newest event lists",
            format!(
                "SELECT * FROM changes.System.Events WHERE block BETWEEN {start} AND {last} AND value IS NOT NULL ORDER BY block DESC LIMIT 200"
            ),
        ),
        (
            "answer events of one kind",
            format!(
                "SELECT * FROM events.TransactionPayment.TransactionFeePaid WHERE block BETWEEN {start} AND {last} ORDER BY block, event"
            ),
        ),
        (
            "answer index of a created account",
            format!(
                "SELECT * FROM keys(X'{created}') WHERE block BETWEEN {keys} AND {last} ORDER BY block, pallet, name, key"
            ),
        ),
        ("answer blocks", format!("SELECT * FROM blocks WHERE block BETWEEN {start} AND {last}")),
        (
            "answer blocks newest 1",
            format!(
                "SELECT * FROM blocks WHERE block BETWEEN {start} AND {last} ORDER BY block DESC LIMIT 1"
            ),
        ),
        (
            "count blocks",
            format!("SELECT count(*) FROM blocks WHERE block BETWEEN {start} AND {last}"),
        ),
        (
            "count extrinsics",
            format!("SELECT count(*) FROM extrinsics WHERE block BETWEEN {start} AND {last}"),
        ),
        ("count System.Account", r#"SELECT count(*) FROM "System"."Account""#.to_owned()),
        (
            "count System.Events changes",
            format!(
                "SELECT count(*) FROM changes.System.Events WHERE block BETWEEN {start} AND {last}"
            ),
        ),
        ("answer SHOW TABLES", "SHOW TABLES".to_owned()),
        ("answer DESCRIBE System.Account", r#"DESCRIBE "System"."Account""#.to_owned()),
    ];
    // reason: the newest extrinsics take a third of a second, so each statement runs twice after
    // its first answer, which warms it.
    for (name, sql) in statements {
        assert!(query::rows(&owner, &head, &sql) > 0, "{sql}");
        shukuzo_test_utils::bench::bench(name, 2, || query::rows(&owner, &head, &sql));
    }
}
