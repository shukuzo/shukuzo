//! SS58 statements over 1/16/128 account values beside the SDK codec building the same Arrow
//! output. A `DataFusion` identity query over the identical VALUES input isolates literal parsing,
//! planning and row production as an intermediate reference. SDK inputs, SQL and one generated
//! three-key store are prepared once. SQL sessions use fresh 64 MiB pools and one Tokio worker;
//! the codec-only reference has no session or pool. Nullable inputs include all-null single rows.
//! These scalar inputs have no storage placement.
use std::sync::Arc;

use arrow::array::{ArrayRef, FixedSizeBinaryBuilder, RecordBatch, StringArray};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionConfig;
use shukuzo_sql::session::Head;
use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};

use crate::{functions, query, small};

const ITERATIONS: u32 = 16;

fn encode(accounts: &[Option<[u8; 32]>], format: Ss58AddressFormat) -> ArrayRef {
    Arc::new(StringArray::from_iter(accounts.iter().map(|account| {
        account.map(|account| AccountId32::new(account).to_ss58check_with_version(format))
    })))
}

fn decode(text: &[Option<String>]) -> ArrayRef {
    let mut output = FixedSizeBinaryBuilder::with_capacity(text.len(), 32);
    for text in text {
        match text {
            Some(text) => {
                let (account, _) = AccountId32::from_ss58check_with_version(text).unwrap();
                output.append_value(AsRef::<[u8]>::as_ref(&account)).unwrap();
            }
            None => output.append_null(),
        }
    }
    Arc::new(output.finish())
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let format = store.chain().ss58_format().unwrap();
    let owner = Head::new(store);
    let runtime = query::runtime();
    let answer = |sql: &str| query::batch(&runtime, &owner, &head, sql);
    let enabled = functions::names(&[answer(functions::SQL)]);
    let mut config = SessionConfig::new()
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    let mut template = SessionStateBuilder::new_with_default_features().with_config(config);
    functions::retain(&mut template, &enabled);
    let engine = || functions::context(|| template.clone());
    functions::assert_matching(&engine(), &enabled);
    let identity = |sql: &str| {
        let batches: Vec<RecordBatch> =
            runtime.block_on(async { engine().sql(sql).await.unwrap().collect().await.unwrap() });
        arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
    };
    for count in [1, 16, 128] {
        for nullable in [false, true] {
            let accounts = (0..count)
                .map(|index| {
                    if nullable && index % 7 == 0 {
                        None
                    } else {
                        let mut account = [11; 32];
                        account[..4].copy_from_slice(&u32::try_from(index).unwrap().to_le_bytes());
                        Some(account)
                    }
                })
                .collect::<Vec<_>>();
            let text = accounts
                .iter()
                .map(|account| {
                    account
                        .map(|account| AccountId32::new(account).to_ss58check_with_version(format))
                })
                .collect::<Vec<_>>();
            let shape = if nullable { "nullable" } else { "present" };
            for encoding in [true, false] {
                let literals = if encoding {
                    accounts
                        .iter()
                        .map(|account| match account {
                            Some(account) => format!("(X'{}')", hex::encode(account)),
                            None => "(NULL)".to_owned(),
                        })
                        .collect::<Vec<_>>()
                } else {
                    text.iter()
                        .map(|text| match text {
                            Some(text) => format!("('{text}')"),
                            None => "(NULL)".to_owned(),
                        })
                        .collect::<Vec<_>>()
                };
                let input = format!("FROM (VALUES {}) AS input(account)", literals.join(", "));
                let function = if encoding { "ss58" } else { "from_ss58" };
                let sql = format!("SELECT {function}(account) AS value {input}");
                let plain = format!("SELECT account AS value {input}");
                let direct = || {
                    if encoding { encode(&accounts, format) } else { decode(&text) }
                };
                let expected = direct();
                let actual = answer(&sql);
                assert_eq!(actual.num_rows(), count);
                assert_eq!(actual.num_columns(), 1);
                assert_eq!(actual.column(0).as_ref(), expected.as_ref());
                let plain_sql = answer(&plain);
                assert_eq!(plain_sql.columns(), identity(&plain).columns());
                let operation = if encoding { "encode" } else { "decode" };
                shukuzo_test_utils::bench::bench(
                    &format!("{operation} {count} {shape} SS58 accounts through SQL"),
                    ITERATIONS,
                    || answer(&sql),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("produce {count} {shape} {operation} inputs with DataFusion"),
                    ITERATIONS,
                    || identity(&plain),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("{operation} {count} {shape} accounts with the SDK and Arrow"),
                    ITERATIONS,
                    direct,
                );
            }
        }
    }
}
