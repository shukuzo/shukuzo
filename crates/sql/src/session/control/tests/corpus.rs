//! Statements under the node's panic hook: a fixed-seed corpus of generated statements, mutations
//! of the documented ones, and question shapes that ended the process before, each answered with
//! rows or an error while the process lives.

use crate::history::tests::runtimes::{append, setup};
use crate::session::Head;
use crate::session::control::{contained, install_panic_handler, spawn_blocking};
use arrow::array::RecordBatch;
use core::time::Duration;
use datafusion::common::ParamValues;
use datafusion::common::runtime::SpawnedTask;
use frame_metadata::v14;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode;
use scale_info::{MetaType, TypeInfo, meta_type};
use shukuzo_store::Store;
use shukuzo_test_utils::directory::Scratch;
use std::collections::BTreeMap;
use std::sync::Arc;

const SEED: u64 = 61;
const GENERATED: usize = 1000;
const BYTE_MUTATIONS: usize = 500;
const TOKEN_MUTATIONS: usize = 500;

/// A statement still running at this bound is cancelled and counted apart.
const MAX_ANSWER_TIME: Duration = Duration::from_secs(10);
const CANCELLED: &str = "cancelled at the bound";

const QUERYING: &str = include_str!("../../../../../../docs/QUERYING.md");
const EXAMPLES: [&str; 7] = [
    include_str!("../../../../../../docs/types/finney/account_activity.sql"),
    include_str!("../../../../../../docs/types/finney/account_events.sql"),
    include_str!("../../../../../../docs/types/finney/extrinsic_outcome.sql"),
    include_str!("../../../../../../docs/types/finney/metagraph.sql"),
    include_str!("../../../../../../docs/types/finney/open_events.sql"),
    include_str!("../../../../../../docs/types/finney/storage_upgrades.sql"),
    include_str!("../../../../../../docs/types/finney/subtensor_events.sql"),
];

/// Statements a person wrote against Finney, each of which ended the process through `1e9`.
const QUESTIONS: [&str; 14] = [
    r#"SELECT value.data.free / 1e9 AS free_tao,
       value.data.reserved / 1e9 AS reserved_tao,
       value.nonce AS nonce
FROM System.Account
WHERE key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'"#,
    r#"SELECT block, value.data.free / 1e9 AS free_tao
FROM table_changes('System.Account', 0)
WHERE key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'
  AND block < (
      SELECT min(block)
      FROM table_changes('Timestamp.Now', 1)
      WHERE to_timestamp_millis(CAST(value AS BIGINT)) >= TIMESTAMP '2024-03-01 00:00:00'
  )
ORDER BY block DESC
LIMIT 1"#,
    r#"WITH changes AS (
    SELECT block, value.data.free AS free, lag(value.data.free) OVER (ORDER BY block) AS previous
    FROM table_changes('System.Account', 0)
    WHERE key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'
)
SELECT c.block,
       to_timestamp_millis(CAST(t.value AS BIGINT)) AS at,
       c.free / 1e9 AS free_tao,
       (CAST(c.free AS DOUBLE) - CAST(c.previous AS DOUBLE)) / 1e9 AS change_tao
FROM changes c
LEFT JOIN table_changes('Timestamp.Now', 1) t ON t.block = c.block
WHERE c.previous IS NULL OR c.free IS DISTINCT FROM c.previous
ORDER BY c.block"#,
    r#"SELECT date_trunc('month', to_timestamp_millis(CAST(t.value AS BIGINT))) AS month,
       last_value(c.value.data.free ORDER BY c.block) / 1e9 AS free_tao
FROM table_changes('System.Account', 0) c
JOIN table_changes('Timestamp.Now', 1) t ON t.block = c.block
WHERE c.key_0 = X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060'
GROUP BY 1
ORDER BY 1"#,
    r#"SELECT count(*) AS accounts,
       sum(value.data.free) / 1e9 AS free_tao,
       sum(value.data.reserved) / 1e9 AS reserved_tao
FROM System.Account"#,
    r#"SELECT encode(key_0, 'hex') AS account, value.data.free / 1e9 AS free_tao
FROM System.Account
ORDER BY value.data.free DESC
LIMIT 20"#,
    r#"SELECT date_trunc('month', to_timestamp_millis(CAST(t.value AS BIGINT))) AS month,
       last_value(i.value ORDER BY i.block) / 1e9 AS total_issuance_tao
FROM table_changes('SubtensorModule.TotalIssuance', 0) i
JOIN table_changes('Timestamp.Now', 1) t ON t.block = i.block
GROUP BY 1
ORDER BY 1"#,
    r#"SELECT block,
       encode(tr."from", 'hex') AS sender,
       encode(tr."to", 'hex') AS recipient,
       tr.amount / 1e9 AS tao
FROM (
    SELECT block, variant(value.event, 'Balances', 'Transfer') AS tr
    FROM (SELECT block, unnest(value) AS value FROM table_changes('System.Events', 1))
    WHERE value.event.pallet = 'Balances' AND value.event.name = 'Transfer'
)
ORDER BY tr.amount DESC
LIMIT 20"#,
    r#"SELECT block, burn / 1e9 AS burn_tao
FROM (
    SELECT block, value AS burn, lag(value) OVER (ORDER BY block) AS previous
    FROM table_changes('SubtensorModule.Burn', 0)
    WHERE key_0 = 13
)
WHERE previous IS NULL OR burn IS DISTINCT FROM previous
ORDER BY block"#,
    r#"SELECT key_0 AS netuid, block AS written_at, value / 1e9 AS subnet_tao
FROM SubtensorModule.SubnetTAO VERSION AS OF 8000000
ORDER BY subnet_tao DESC"#,
    r#"WITH t AS (
    SELECT block, to_timestamp_millis(CAST(value AS BIGINT)) AS at
    FROM table_changes('Timestamp.Now', 1)
)
SELECT date_trunc('month', t.at) AS month,
       s.key_0 AS netuid,
       last_value(s.value ORDER BY s.block) / 1e9 AS subnet_tao
FROM table_changes('SubtensorModule.SubnetTAO', 0) s
JOIN t ON t.block = s.block
WHERE t.at >= TIMESTAMP '2025-02-13 00:00:00'
GROUP BY 1, 2
ORDER BY 1, 2"#,
    r#"SELECT encode(s.hotkey, 'hex') AS hotkey, s.netuid, s.stake / 1e9 AS stake_alpha
FROM (
    SELECT unnest(value) AS s
    FROM runtime_call('StakeInfoRuntimeApi', 'get_stake_info_for_coldkey', X'8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060')
)"#,
    r#"SELECT block, value / 1e9 AS cost_tao
FROM runtime_call('SubnetRegistrationRuntimeApi', 'get_network_registration_cost')"#,
    r#"SELECT coalesce(b.key_0, a.key_0) AS netuid,
       a.value / 1e9 AS tao_before,
       b.value / 1e9 AS tao_after,
       (CAST(coalesce(b.value, 0) AS DOUBLE) - CAST(coalesce(a.value, 0) AS DOUBLE)) / 1e9 AS change_tao
FROM SubtensorModule.SubnetTAO VERSION AS OF 8000000 AS a
FULL OUTER JOIN SubtensorModule.SubnetTAO VERSION AS OF 8870000 AS b ON b.key_0 = a.key_0
ORDER BY change_tao DESC"#,
];

/// The account the questions ask about.
const ACCOUNT: &str = "8ed1bb538da3040845945432aabc503a5c1bdbbcbf45486e4a4251b1687a8060";

const RELATIONS: [(&str, &[&str]); 9] = [
    ("blocks", &["number"]),
    ("System.Number", &["value"]),
    (
        "System.Account",
        &["value.data.free", "value.data.reserved", "value.nonce", "key_0", "block"],
    ),
    ("table_changes('System.Account', 0)", &["value.data.free", "value.nonce", "block"]),
    ("SubtensorModule.SubnetTAO", &["value", "key_0", "block"]),
    ("SubtensorModule.SubnetTAO VERSION AS OF 4094", &["value", "key_0", "block"]),
    ("table_changes('SubtensorModule.Burn', 0)", &["value", "key_0", "block"]),
    ("table_changes('Timestamp.Now', 1)", &["value", "block"]),
    ("table_changes('SubtensorModule.TotalIssuance', 4093)", &["value", "block"]),
];
const NUMBERS: [&str; 18] = [
    "1e9",
    "1e-3",
    "1.5e3",
    "1e18",
    "1e38",
    "1e40",
    "1e75",
    "1e76",
    "0e5",
    "7",
    "0",
    "-1",
    "1000000000",
    "2.5",
    "0.000000001",
    "18446744073709551615",
    "4094",
    "NULL",
];
const TYPES: [&str; 12] = [
    "DECIMAL(5,-2)",
    "DECIMAL(1,-9)",
    "DECIMAL(38,0)",
    "DECIMAL(38,38)",
    "DECIMAL(76,10)",
    "DECIMAL(10,2)",
    "DOUBLE",
    "BIGINT",
    "BIGINT UNSIGNED",
    "INT",
    "SMALLINT",
    "VARCHAR",
];
const OPERATORS: [&str; 5] = ["+", "-", "*", "/", "%"];
const COMPARISONS: [&str; 7] = ["=", "<", ">", "<=", ">=", "<>", "IS DISTINCT FROM"];
const FUNCTIONS: [&str; 8] = ["abs", "round", "floor", "ceil", "sqrt", "ln", "signum", "trunc"];
const AGGREGATES: [&str; 8] =
    ["sum", "min", "max", "avg", "count", "last_value", "first_value", "median"];
const NAMES: [&str; 13] = [
    "System.Account",
    "SubtensorModule.SubnetTAO",
    "value",
    "value.data.free",
    "block",
    "key_0",
    "/ 1e9",
    "VERSION AS OF 4094",
    "table_changes('System.Account', 0)",
    "(SELECT 1)",
    "NULL",
    "DECIMAL(5,-2)",
    "1e9",
];
const SIGNIFICANT: &[u8] = b"()',.;-+*/0123456789eE\"xX []\n";

/// `SplitMix64`, so every run builds the same corpus.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30_u32)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27_u32)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31_u32;
        usize::try_from(mixed % u64::try_from(bound).unwrap()).unwrap()
    }

    fn pick<'text>(&mut self, items: &[&'text str]) -> &'text str {
        items[self.below(items.len())]
    }
}

fn expression(random: &mut Random, columns: &[&str], depth: usize) -> String {
    match random.below(if depth == 0 { 2 } else { 9 }) {
        0 => String::from(random.pick(columns)),
        1 => String::from(random.pick(&NUMBERS)),
        2 | 3 => {
            let left = expression(random, columns, depth - 1);
            let operator = random.pick(&OPERATORS);
            format!("({left} {operator} {})", expression(random, columns, depth - 1))
        }
        4 => {
            let value = expression(random, columns, depth - 1);
            format!("CAST({value} AS {})", random.pick(&TYPES))
        }
        5 => {
            let function = random.pick(&FUNCTIONS);
            format!("{function}({})", expression(random, columns, depth - 1))
        }
        6 => {
            let condition = predicate(random, columns, depth - 1);
            let then = expression(random, columns, depth - 1);
            format!("CASE WHEN {condition} THEN {then} ELSE {} END", random.pick(&NUMBERS))
        }
        7 => {
            let value = expression(random, columns, depth - 1);
            format!("coalesce({value}, {})", random.pick(&NUMBERS))
        }
        _ => {
            let (relation, inner) = RELATIONS[random.below(RELATIONS.len())];
            let aggregate = random.pick(&AGGREGATES);
            format!(
                "(SELECT {aggregate}({}) FROM {relation})",
                expression(random, inner, depth - 1)
            )
        }
    }
}

fn predicate(random: &mut Random, columns: &[&str], depth: usize) -> String {
    let left = expression(random, columns, depth);
    let comparison = random.pick(&COMPARISONS);
    format!("{left} {comparison} {}", expression(random, columns, depth))
}

fn generated(random: &mut Random) -> String {
    let (relation, columns) = RELATIONS[random.below(RELATIONS.len())];
    let depth = 1 + random.below(3);
    let value = expression(random, columns, depth);
    match random.below(8) {
        0 => {
            let condition = predicate(random, columns, depth);
            format!("SELECT {value}, {} FROM {relation} WHERE {condition}", random.pick(columns))
        }
        1 => {
            let aggregate = random.pick(&AGGREGATES);
            format!("SELECT {aggregate}({value}) / {} FROM {relation}", random.pick(&NUMBERS))
        }
        2 => format!(
            "SELECT {value} AS x FROM {relation} ORDER BY x DESC LIMIT {}",
            random.below(21)
        ),
        3 => {
            let (column, divisor) = (random.pick(columns), random.pick(&NUMBERS));
            format!(
                "SELECT {value} / {divisor} AS x, lag({column}) OVER (ORDER BY {column}) AS previous FROM {relation}"
            )
        }
        4 => format!("SELECT {value} AS x, count(*) FROM {relation} GROUP BY 1 ORDER BY 1"),
        5 => {
            let comparison = random.pick(&COMPARISONS);
            format!(
                "SELECT x FROM (SELECT {value} AS x FROM {relation}) WHERE x {comparison} {}",
                random.pick(&NUMBERS)
            )
        }
        6 => format!(
            "WITH t AS (SELECT {value} AS x FROM {relation}) SELECT coalesce(a.x, b.x) / {} FROM t a FULL OUTER JOIN t b ON a.x = b.x",
            random.pick(&NUMBERS)
        ),
        _ => format!(
            "SELECT {value} FROM {relation} UNION ALL SELECT {} FROM {relation}",
            expression(random, columns, depth)
        ),
    }
}

/// The statements of the query guide's SQL blocks and of the Finney examples, and the questions.
fn written() -> Vec<String> {
    let blocks = QUERYING.split("```sql").skip(1).filter_map(|block| block.split_once("```"));
    blocks
        .map(|(block, _)| block)
        .chain(EXAMPLES)
        .flat_map(|text| text.split(';'))
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
        .chain(QUESTIONS)
        .map(String::from)
        .collect()
}

/// Removes, repeats or replaces up to three ASCII bytes of `text`, which keeps it text.
fn byte_mutation(random: &mut Random, text: &str) -> String {
    let mut bytes = Vec::from(text.as_bytes());
    for _ in 0..1 + random.below(3) {
        let at = random.below(bytes.len().max(1));
        if !bytes.get(at).is_some_and(u8::is_ascii) {
            continue;
        }
        match random.below(3) {
            0 => {
                let _ = bytes.remove(at);
            }
            1 => bytes.insert(at, bytes[at]),
            _ => bytes[at] = SIGNIFICANT[random.below(SIGNIFICANT.len())],
        }
    }
    String::from_utf8(bytes).unwrap()
}

fn token_mutation(random: &mut Random, text: &str) -> String {
    let mut pieces = Vec::new();
    let mut start = 0;
    for (index, character) in text.char_indices() {
        if !(character.is_ascii_alphanumeric() || matches!(character, '_' | '.')) {
            if start < index {
                pieces.push(&text[start..index]);
            }
            start = index + character.len_utf8();
            pieces.push(&text[index..start]);
        }
    }
    if start < text.len() {
        pieces.push(&text[start..]);
    }
    for _ in 0..1 + random.below(3) {
        if pieces.is_empty() {
            break;
        }
        let at = random.below(pieces.len());
        match random.below(5) {
            0 => pieces[at] = random.pick(&NUMBERS),
            1 => pieces[at] = random.pick(&NAMES),
            2 => {
                let _ = pieces.remove(at);
            }
            3 => {
                let piece = pieces[at];
                pieces.insert(at, piece);
            }
            _ => {
                let other = random.below(pieces.len());
                pieces.swap(at, other);
            }
        }
    }
    pieces.concat()
}

/// The generated statements, the written ones, and mutations of the written ones.
fn corpus() -> Vec<String> {
    let mut random = Random(SEED);
    let written = written();
    let mut corpus: Vec<String> = (0..GENERATED).map(|_| generated(&mut random)).collect();
    for _ in 0..BYTE_MUTATIONS {
        let source = &written[random.below(written.len())];
        corpus.push(byte_mutation(&mut random, source));
    }
    for _ in 0..TOKEN_MUTATIONS {
        let source = &written[random.below(written.len())];
        corpus.push(token_mutation(&mut random, source));
    }
    corpus.extend(written);
    corpus
}

#[derive(Encode, TypeInfo)]
struct Balance {
    free: u64,
    reserved: u64,
}

#[derive(Encode, TypeInfo)]
struct Account {
    nonce: u32,
    data: Balance,
}

fn plain(name: &'static str, ty: MetaType) -> v14::StorageEntryMetadata {
    v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Optional,
        ty: v14::StorageEntryType::Plain(ty),
        default: Vec::new(),
        docs: Vec::new(),
    }
}

fn map(name: &'static str, key: MetaType, value: MetaType) -> v14::StorageEntryMetadata {
    v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Optional,
        ty: v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key,
            value,
        },
        default: Vec::new(),
        docs: Vec::new(),
    }
}

fn entry(pallet: &str, name: &str, key: &[u8]) -> Vec<u8> {
    let prefix = frame_decode::storage::encode_storage_key_prefix(pallet, name);
    let hashed =
        if key.is_empty() { Vec::new() } else { sp_core::hashing::blake2_128(key).to_vec() };
    [&prefix[..], &hashed, key].concat()
}

/// A runtime declaring the tables the questions read.
fn surface_code() -> Vec<u8> {
    let pallets = [
        (
            "System",
            vec![
                plain("Number", meta_type::<u32>()),
                map("Account", meta_type::<[u8; 32]>(), meta_type::<Account>()),
            ],
        ),
        ("Timestamp", vec![plain("Now", meta_type::<u64>())]),
        (
            "SubtensorModule",
            vec![
                map("SubnetTAO", meta_type::<u16>(), meta_type::<u64>()),
                map("Burn", meta_type::<u16>(), meta_type::<u64>()),
                plain("TotalIssuance", meta_type::<u64>()),
            ],
        ),
    ];
    let metadata = shukuzo_test_support::runtime::pallets_metadata(
        pallets
            .into_iter()
            .zip(0_u8..)
            .map(|((name, entries), index)| v14::PalletMetadata {
                name,
                storage: Some(v14::PalletStorageMetadata { prefix: name, entries }),
                calls: None,
                event: None,
                constants: Vec::new(),
                error: None,
                index,
            })
            .collect(),
    );
    shukuzo_test_support::runtime::metadata_code(1, 1, metadata)
}

/// Four states of [`surface_code`] in which every table changes at every block.
fn surface_states() -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    let code = surface_code();
    let account = <[u8; 32]>::try_from(hex::decode(ACCOUNT).unwrap()).unwrap();
    (0..4_u32)
        .map(|step| {
            let later = u64::from(step);
            let mut state = BTreeMap::from([
                (sp_storage::well_known_keys::CODE.to_vec(), code.clone()),
                (entry("System", "Number", &[]), (42 + step).encode()),
                (entry("Timestamp", "Now", &[]), (1_709_251_200_000 + later * 12_000).encode()),
                (
                    entry("SubtensorModule", "TotalIssuance", &[]),
                    (7_000_000_000_000_000 + later).encode(),
                ),
            ]);
            for (owner, index) in [account, [1; 32], [2; 32], [3; 32]].into_iter().zip(1_u64..) {
                let data = Balance { free: 218_454_609_813 * index + later, reserved: 5 * index };
                let _ = state.insert(
                    entry("System", "Account", &owner.encode()),
                    Account { nonce: step, data }.encode(),
                );
            }
            for netuid in [0_u16, 1, 13] {
                let tao = 1_000_000_007 * u64::from(netuid + 1) + later;
                let _ = state
                    .insert(entry("SubtensorModule", "SubnetTAO", &netuid.encode()), tao.encode());
                let burn = 500_000_000 * (later + 1);
                let _ =
                    state.insert(entry("SubtensorModule", "Burn", &netuid.encode()), burn.encode());
            }
            state
        })
        .collect()
}

/// A closed store of blocks 4093 to 4096 over [`surface_states`].
fn surface() -> (Scratch, Arc<Store>) {
    let states = surface_states();
    let (directory, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let _ = store.close().unwrap();
    (directory, store)
}

/// How the corpus was answered.
#[derive(Default)]
struct Outcome {
    answered: usize,
    errors: usize,
    cancelled: usize,
    panicked: Vec<String>,
}

/// The rows `sql` answers, or its error's text; a statement still running at [`MAX_ANSWER_TIME`] is dropped,
/// which cancels it.
async fn answer(head: &Head, sql: &str) -> Result<usize, String> {
    let session = head.session(None, 64 << 20).await.map_err(|error| format!("{error}"))?.unwrap();
    let rows = session
        .stream(sql, ParamValues::List(Vec::new()))
        .await
        .map_err(|error| format!("{error}"))?;
    let Ok(batches) = tokio::time::timeout(MAX_ANSWER_TIME, rows.try_collect::<Vec<_>>()).await
    else {
        return Err(String::from(CANCELLED));
    };
    batches
        .map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
        .map_err(|error| format!("{error}"))
}

/// Answers the statements that panic by construction, the questions, then the corpus.
async fn answered(head: &Head, corpus: &[String]) -> Outcome {
    for (sql, message) in [
        (
            "SELECT CAST(value AS DECIMAL(5,-2)) = 100 FROM System.Number",
            "the statement panicked: ",
        ),
        ("SELECT panics_typing(7)", "the statement panicked: typed"),
        (
            "SELECT panics(CAST(value AS BIGINT)) FROM System.Number",
            "the statement panicked: invoked",
        ),
    ] {
        let refused = answer(head, sql).await;
        assert!(matches!(&refused, Err(error) if error.contains(message)), "{sql}: {refused:?}");
    }
    for sql in QUESTIONS {
        let asked = answer(head, sql).await;
        assert!(
            !matches!(&asked, Err(error) if error.contains("the statement panicked")),
            "{sql}: {asked:?}"
        );
    }
    let mut outcome = Outcome::default();
    for sql in corpus {
        match answer(head, sql).await {
            Ok(_) => outcome.answered += 1,
            Err(error) if error.contains("the statement panicked") => {
                outcome.panicked.push(format!("{sql}\n  {error}"));
            }
            Err(error) if error == CANCELLED => outcome.cancelled += 1,
            Err(_) => outcome.errors += 1,
        }
    }
    outcome
}

/// A panic in a task `DataFusion` spawns, in its blocking work, or in the crate's own blocking job
/// leaves the process running.
fn spawned_panics_unwind(runtime: &tokio::runtime::Runtime) {
    let _entered = runtime.enter();
    let spawned = SpawnedTask::<()>::spawn(async { panic!("spawned") });
    let joined = contained(|| runtime.block_on(spawned.join_unwind())).unwrap_err();
    assert!(format!("{joined}").contains("the statement panicked: spawned"), "{joined}");
    let blocked = SpawnedTask::<()>::spawn_blocking(|| panic!("blocked"));
    let unblocked = contained(|| runtime.block_on(blocked.join_unwind())).unwrap_err();
    assert!(format!("{unblocked}").contains("the statement panicked: blocked"), "{unblocked}");
    let (sent, received) = std::sync::mpsc::channel::<()>();
    spawn_blocking(move || {
        let _sent = sent;
        panic!("detached");
    });
    assert!(received.recv().is_err());
}

/// Under the node's panic hook, installed as the node installs it, a panic in spawned work, in a
/// statement's planning or in its rows ends the statement with an error, the questions end without
/// one, and every case of the corpus is answered with rows or an error. The test runs in its own
/// process, which the hook ends on a panic that escapes.
///
/// Handed a directory (`SHUKUZO_TEST_DIRECTORY`), it writes the corpus there as `corpus.sql0`,
/// statements ended by NUL, and the outcome as `outcome.txt`, the panics last.
#[test]
fn panics_end_their_statements_under_the_node_hook() {
    shukuzo_test_utils::process::alone(|| {
        install_panic_handler("test");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        spawned_panics_unwind(&runtime);
        let (_directory, store) = surface();
        let mut head =
            Head::new(store).with_planning_worker(crate::session::tests::planning_worker());
        super::panicking(&mut head);
        let corpus = corpus();
        let handed = shukuzo_test_utils::process::handed_directory();
        if let Some(directory) = &handed {
            let file: Vec<u8> = corpus.iter().flat_map(|sql| sql.bytes().chain([0])).collect();
            std::fs::write(directory.join("corpus.sql0"), file).unwrap();
        }
        let outcome = runtime.block_on(answered(&head, &corpus));
        if let Some(directory) = &handed {
            let Outcome { answered, errors, cancelled, panicked } = &outcome;
            let report = format!(
                "cases {}\nanswered {answered}\nerrors {errors}\ncancelled {cancelled}\npanicked {}\n{}\n",
                corpus.len(),
                panicked.len(),
                panicked.join("\n")
            );
            std::fs::write(directory.join("outcome.txt"), report).unwrap();
        }
        assert!(outcome.answered > 0);
    });
}
