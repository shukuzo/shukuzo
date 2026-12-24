//! Answers one storage value through SQL at the head, in the open range above the last closed
//! file range, in a closed range and at the oldest kept block: a plain value, `System.Number`, and
//! one key of a map, `System.Account`, beside `SELECT 1`, the cost of a statement that reads no
//! store. Each answer plans the statement at the head and reads every batch.
use crate::{query, recorded};

pub(crate) fn run() {
    let (_built, head, owner) = recorded::whole();
    let account = recorded::account();
    let answer = |sql: &str| assert_eq!(query::rows(&owner, &head, sql), 1, "{sql}");
    shukuzo_test_utils::bench::bench("answer SELECT 1", 50, || answer("SELECT 1"));
    for (place, block) in recorded::places(&head).into_iter().filter(|(place, _)| *place != "first")
    {
        let number = format!(r#"SELECT value FROM "System"."Number" VERSION AS OF {block}"#);
        shukuzo_test_utils::bench::bench(&format!("answer Number {place}"), 50, || answer(&number));
        let account = format!(
            "SELECT value FROM System.Account VERSION AS OF {block} WHERE key_0 = '{account}'"
        );
        shukuzo_test_utils::bench::bench(&format!("answer Account {place}"), 50, || {
            answer(&account)
        });
    }
}
