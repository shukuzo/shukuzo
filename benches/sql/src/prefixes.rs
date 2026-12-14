//! Compound map predicates beside native leading-prefix encoding, point/scan reads and typed
//! decoding, plus decoding the whole map before filtering and sorting. Identity and concatenating
//! hashers use square maps of 1/16/256 rows. A second-key-only predicate leaves the source prefix
//! unbounded; both key parts select an exact point. The selected point is changed after the
//! queried block, so a latest-value shortcut cannot supply its historical answer.
//! SDK-authenticated states and complete native rows stay equal across closing the same range
//! at the same head. Each operation has a fresh 64 MiB query pool. Importing, declarations, SQL
//! and one Tokio worker are shared; binding and SQL planning are additional to the native paths.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{BooleanArray, UInt32Array};
use arrow::compute::SortColumn;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionConfig;
use parity_scale_codec::{Decode as _, DecodeAll as _};
use shukuzo_core::merkle::Entry;
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_store::availability::Provenance;
use shukuzo_store::file::Row;
use shukuzo_store::finality::Finalized;
use shukuzo_store::runtime::Metadata;
use shukuzo_store::schema::Storage;
use sp_core::traits::CallContext;

use crate::{maps, memory, query, small};

const AT: u32 = 47;
const WIDTH: u32 = 32;
const ITERATIONS: u32 = 8;

fn fields(storage: &Storage) -> SchemaRef {
    let fields = storage.fields();
    Arc::new(Schema::new(
        ["key_0", "key_1", "value"]
            .map(|name| shukuzo_core::schema::view(fields.field(fields.index_of(name).unwrap())))
            .to_vec(),
    ))
}

/// The values a case selects for the two key parts, `None` where it leaves a part unbounded.
#[derive(Clone, Copy)]
struct Selected {
    /// The value of `key_0`.
    left: Option<u32>,
    /// The value of `key_1`.
    right: Option<u32>,
}

impl Selected {
    /// Returns whether the row with key parts `left` and `right` is selected.
    fn matches(self, left: u32, right: u32) -> bool {
        self.left.is_none_or(|value| value == left) && self.right.is_none_or(|value| value == right)
    }
}

fn expected(
    storage: &Storage,
    input: &BTreeMap<Vec<u8>, Vec<u8>>,
    concat: bool,
    selected: Selected,
) -> RecordBatch {
    let mut rows = input
        .iter()
        .map(|(key, value)| {
            let mut suffix = &key[32..];
            if concat {
                suffix = &suffix[8..];
            }
            let left = u32::decode(&mut suffix).unwrap();
            if concat {
                suffix = &suffix[16..];
            }
            let right = u32::decode_all(&mut suffix).unwrap();
            (left, right, u32::decode_all(&mut value.as_slice()).unwrap())
        })
        .filter(|(left, right, _)| selected.matches(*left, *right))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    RecordBatch::try_new(
        fields(storage),
        vec![
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap()
}

fn verify(store: &Arc<Store>, head: &Finalized, input: &BTreeMap<Vec<u8>, Vec<u8>>) -> Vec<Row> {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Map");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let captured = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([entry.clone()]),
                blocks: AT..=AT,
            }],
            None,
        )
        .unwrap();
    let mut rows = Vec::new();
    for (batch, _) in captured
        .point_rows(
            entry,
            AT,
            prefix.to_vec(),
            SessionConfig::new().batch_size(),
            shukuzo_store::import::BATCH_BYTES,
            Provenance::Reported,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
    {
        rows.extend(batch.unwrap().into_iter().filter(|row| row.payload() != [0]));
    }
    rows.sort_by(|left, right| left.key().cmp(right.key()));
    assert_eq!(rows.len(), input.len());
    for (row, (key, value)) in rows.iter().zip(input) {
        assert_eq!(row.key(), key);
        let shukuzo_core::merkle::StorageBytes { hashed, bytes } =
            shukuzo_store::file::storage(row.payload()).unwrap().unwrap();
        assert!(!hashed);
        assert_eq!(bytes, value);
    }
    rows
}

fn direct(
    store: &Arc<Store>,
    head: &Finalized,
    storage: &Arc<Storage>,
    metadata: &Metadata,
    selected: Selected,
    full: bool,
) -> RecordBatch {
    let pool = memory::pool();
    let mut admit = memory::admission("prefix input rows", &pool);
    let base = frame_decode::storage::encode_storage_key_prefix("Measure", "Map");
    let entry = Entry::Main(Entry::of(&base).into_owned());
    let captured = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([entry.clone()]),
                blocks: AT..=AT,
            }],
            Some(&memory::budget(&pool)),
        )
        .unwrap();
    let _ = captured.declaration(&entry, &metadata.identity(), &(AT..=AT)).unwrap();
    admit.grow(base.len() + 128).unwrap();
    let mut prefix = base.to_vec();
    if !full {
        for (root, value) in [selected.left, selected.right].into_iter().enumerate() {
            let Some(value) = value else { break };
            let value = UInt32Array::from(vec![value]);
            let suffix =
                shukuzo_core::storage::key(storage.hashers()[root], storage.types(), root, &value)
                    .unwrap()
                    .row(0)
                    .unwrap();
            prefix.extend_from_slice(&suffix);
        }
    }
    let mut rows = Vec::new();
    if !full && selected.left.is_some() && selected.right.is_some() {
        let (row, _) = captured.point_row(&entry, AT, &prefix, Provenance::Applied, &mut admit);
        if let Some(row) = row.unwrap().filter(|row| row.payload() != [0]) {
            admit.grow(size_of::<Row>()).unwrap();
            rows.push(row);
        }
    } else {
        for (batch, _) in captured
            .point_rows(
                entry.clone(),
                AT,
                prefix,
                SessionConfig::new().batch_size(),
                shukuzo_store::import::BATCH_BYTES,
                Provenance::Applied,
                admit.split(0),
            )
            .unwrap()
        {
            let batch = batch.unwrap();
            admit.grow(batch.len() * size_of::<Row>() * 2).unwrap();
            rows.extend(batch.into_iter().filter(|row| row.payload() != [0]));
        }
    }
    let mut decoding = memory::admission("prefix output columns", &pool);
    let native = storage.fields();
    let columns = ["key_0", "key_1", "value"].map(|name| native.index_of(name).unwrap());
    let schema = fields(storage);
    let versions: Vec<_> = rows.iter().map(|row| row.version().unwrap()).collect();
    let batches = storage
        .decode_versions(&versions, &entry, Some(&columns[..]), None, None, decoding.split(0))
        .unwrap()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
    let combined = arrow::compute::concat_batches(&schema, &batches).unwrap();
    decoding.grow(combined.get_array_memory_size() * 4 + combined.num_rows() * 8 + 1024).unwrap();
    let left = combined.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
    let right = combined.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
    let keep = BooleanArray::from_iter(
        (0..combined.num_rows()).map(|row| selected.matches(left.value(row), right.value(row))),
    );
    let filtered = arrow::compute::filter_record_batch(&combined, &keep).unwrap();
    let indices = arrow::compute::lexsort_to_indices(
        &[
            SortColumn { values: Arc::clone(filtered.column(0)), options: None },
            SortColumn { values: Arc::clone(filtered.column(1)), options: None },
        ],
        None,
    )
    .unwrap();
    let columns = filtered
        .columns()
        .iter()
        .map(|column| arrow::compute::take(column.as_ref(), &indices, None).unwrap())
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}

pub(crate) fn run() {
    let runtime = query::runtime();
    for concat in [false, true] {
        let layout = if concat { "concat" } else { "identity" };
        for side in [1, 4, 16] {
            let (_directory, store, input) = maps::grid(side, concat);
            let head = store.finalized(None).unwrap().unwrap();
            let last = head.header().number;
            assert_eq!(last, 2 * WIDTH - 1);
            let range = store.unclosed().unwrap().unwrap();
            assert_eq!(range, WIDTH..=last);
            let metadata = small::metadata(&store, &head, CallContext::Offchain);
            let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Map");
            let storage = store
                .storage(&metadata, &Entry::Main(Entry::of(&prefix).into_owned()))
                .unwrap()
                .unwrap();
            assert_eq!(storage.hashers().len(), 2);
            let complete = verify(&store, &head, &input);
            let anchor = AT % (side * side);
            let left = anchor / side;
            let right = anchor % side;
            let mut cases = Vec::new();
            for (name, selected) in [
                ("no key parts", Selected { left: None, right: None }),
                ("leading key", Selected { left: Some(left), right: None }),
                ("second key", Selected { left: None, right: Some(right) }),
                ("both keys", Selected { left: Some(left), right: Some(right) }),
                ("missing prefix", Selected { left: Some(side), right: None }),
            ] {
                let predicate = match selected {
                    Selected { left: None, right: None } => String::new(),
                    Selected { left: Some(left), right: None } => format!(" WHERE key_0 = {left}"),
                    Selected { left: None, right: Some(right) } => {
                        format!(" WHERE key_1 = {right}")
                    }
                    Selected { left: Some(left), right: Some(right) } => {
                        format!(" WHERE key_0 = {left} AND key_1 = {right}")
                    }
                };
                let sql = format!(
                    "SELECT key_0, key_1, value FROM \"Measure\".\"Map\" VERSION AS OF {AT}{predicate} ORDER BY key_0, key_1"
                );
                cases.push((name, selected, sql, expected(&storage, &input, concat, selected)));
            }
            let owner = Head::new(Arc::clone(&store));
            let answer = |sql: &str| query::batch(&runtime, &owner, &head, sql);
            let run = |place: &str| {
                assert_eq!(store.head(), Some((last, head.hash())));
                assert_eq!(verify(&store, &head, &input), complete);
                for (name, selected, sql, expected) in &cases {
                    let prefixed = || direct(&store, &head, &storage, &metadata, *selected, false);
                    let scanned = || direct(&store, &head, &storage, &metadata, *selected, true);
                    for actual in [answer(sql), prefixed(), scanned()] {
                        assert_eq!(actual.num_rows(), expected.num_rows());
                        assert_eq!(actual.columns(), expected.columns());
                        for (actual, expected) in
                            actual.schema().fields().iter().zip(expected.schema().fields())
                        {
                            assert_eq!(actual.name(), expected.name());
                            assert_eq!(actual.data_type(), expected.data_type());
                        }
                    }
                    let rows = expected.num_rows();
                    let total = side * side;
                    shukuzo_test_utils::bench::bench(
                        &format!(
                            "answer {rows} rows from {total} {layout} map rows with {name} {place}"
                        ),
                        ITERATIONS,
                        || answer(sql),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!(
                            "read {rows} native {layout} rows from {total} using {name} {place}"
                        ),
                        ITERATIONS,
                        prefixed,
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!(
                            "decode all {total} {layout} rows and filter {rows} by {name} {place}"
                        ),
                        ITERATIONS,
                        scanned,
                    );
                }
            };
            small::places(&store, range, run);
        }
    }
}
