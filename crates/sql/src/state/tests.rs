#[cfg(target_os = "linux")]
use crate::state::intervals::{Intervals, Ranges};
use crate::state::{Keys, Output, child_spans, key_prefix, payload_len, pushdown, reserve};
use core::hash::BuildHasherDefault;
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::logical_expr::{TableProviderFilterPushDown, col, lit};
#[cfg(target_os = "linux")]
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use sp_core::H256;
use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::sync::Arc;

type Map<V> = HashMap<Box<[u8]>, V, BuildHasherDefault<DefaultHasher>>;

fn reservation(bytes: usize) -> (Arc<dyn MemoryPool>, MemoryReservation) {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
    let working = MemoryConsumer::new("state test").register(&pool);
    (pool, working)
}

#[test]
fn output_refuses_before_constructing_binary_builders() {
    let (pool, memory) = reservation(128);
    let output = Output::Diff;
    let schema = Arc::new(arrow::datatypes::Schema::empty());
    let mut batches = crate::state::Batches {
        output: &output,
        schema: &schema,
        columns: &output.columns(),
        rows: 1,
        open: None,
        memory: &memory,
        used: 0,
        capacity: 0,
    };
    let error = batches.change(b"", b"key", None, Some(b"value")).unwrap_err();
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert!(batches.open.is_none());
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn table_growth_is_admitted_before_native_reserve() {
    let (pool, working) = reservation(128);
    let mut map = Map::<()>::default();
    let error = reserve(&mut map, 1, &working).unwrap_err();
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert_eq!(map.capacity(), 0);
    assert_eq!(working.size(), 0);
    drop(map);
    drop(working);
    assert_eq!(pool.reserved(), 0);
}
#[test]
fn reconstruction_refuses_before_the_first_owned_copy() {
    let input = vec![1_u8; 8192];
    let (pool, working) = reservation(input.len() / 2);
    let payload = working.new_empty();
    let mut keys = Keys {
        latest: HashMap::with_hasher(shukuzo_store::SeedableRandomState::fixed()),
        absent: Vec::new(),
    };
    let error = keys.admit(1, 1 + input.len(), &payload, &working).unwrap_err();
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert!(keys.latest.is_empty());
    assert_eq!(keys.latest.capacity(), 0);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn replacements_release_the_previous_owned_value_after_each_batch() {
    let first = [1; 512];
    let later = [2; 256];
    let (pool, working) = reservation(16 << 10);
    let payload = working.new_empty();
    let mut keys = Keys {
        latest: HashMap::with_hasher(shukuzo_store::SeedableRandomState::fixed()),
        absent: Vec::new(),
    };
    keys.admit(1, 1 + first.len(), &payload, &working).unwrap();
    assert_eq!(keys.step(b"k", 0, Some(&first), |_, _, _, _| unreachable!()), 0);
    for blocks in [1..=4, 5..=8, 9..=12, 13..=16] {
        keys.admit(4, 4 * (1 + later.len()), &payload, &working).unwrap();
        let mut released = 0;
        for block in blocks {
            let unused = keys.step(b"k", block, Some(&later), |_, _, _, previous| {
                released += payload_len(previous.as_deref());
            });
            released += unused;
        }
        payload.shrink(released);
        assert_eq!(payload.size(), 1 + later.len());
        assert_eq!(keys.latest.len(), 1);
    }
    keys.admit(2, 2, &payload, &working).unwrap();
    let mut released = 0;
    for (block, value) in [(17, None), (18, Some(&[][..]))] {
        let unused = keys.step(b"k", block, value, |_, _, _, previous| {
            released += payload_len(previous.as_deref());
        });
        released += unused;
    }
    payload.shrink(released);
    assert_eq!(keys.latest[b"k".as_slice()].value.as_deref(), Some(&[][..]));
    assert_eq!(payload.size(), 1);
    drop(keys);
    drop(payload);
    drop(working);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn key_in_list_narrows_prefix_and_child_trie_hull_stays_unsupported() {
    let binary = |bytes: &[u8]| lit(ScalarValue::Binary(Some(bytes.to_vec())));
    let key_in = col("key").in_list(vec![binary(b"prefix\x01"), binary(b"prefix\x09")], false);
    let key_or = col("key").eq(binary(b"prefix\x01")).or(col("key").eq(binary(b"prefix\x09")));
    for filter in [&key_in, &key_or] {
        assert_eq!(key_prefix(core::slice::from_ref(filter)), b"prefix", "{filter}");
        assert_eq!(pushdown(&Output::Diff, filter), TableProviderFilterPushDown::Inexact);
        assert_eq!(
            pushdown(&Output::Intervals(H256::zero()), filter),
            TableProviderFilterPushDown::Inexact
        );
    }
    let child_in =
        col("child_trie_key").in_list(vec![binary(b"child_a"), binary(b"child_c")], false);
    let child_or = col("child_trie_key")
        .eq(binary(b"child_a"))
        .or(col("child_trie_key").eq(binary(b"child_c")));
    for filter in [&child_in, &child_or] {
        assert_eq!(pushdown(&Output::Diff, filter), TableProviderFilterPushDown::Unsupported);
        assert_eq!(
            pushdown(&Output::Intervals(H256::zero()), filter),
            TableProviderFilterPushDown::Unsupported
        );
    }
    let (_pool, working) = reservation(1024);
    assert!(child_spans(&[child_in, child_or], 0, &working).unwrap().is_empty());
}

#[cfg(target_os = "linux")]
fn thread_read_calls() -> u64 {
    use std::io::Read as _;

    let mut bytes = [0; 512];
    let length = std::fs::File::open("/proc/thread-self/io").unwrap().read(&mut bytes).unwrap();
    assert!(length < bytes.len());
    core::str::from_utf8(&bytes[..length])
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("syscr: "))
        .unwrap()
        .parse()
        .unwrap()
}

#[cfg(target_os = "linux")]
fn close_difference_fixture(
    prefix: &[u8; 32],
    keys: u32,
) -> (shukuzo_test_utils::directory::Scratch, Vec<u8>) {
    use crate::history::tests::runtimes;

    let runtime = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let states: Vec<_> = (0..64_u32)
        .map(|block| {
            let mut state = std::collections::BTreeMap::from([(
                Vec::from(sp_storage::well_known_keys::CODE),
                runtime.clone(),
            )]);
            for key in 0..keys {
                let _ = state.insert(
                    [prefix.as_slice(), &key.to_be_bytes()].concat(),
                    Vec::from((block * keys + key).to_le_bytes()),
                );
            }
            state
        })
        .collect();
    let (directory, store, headers, mut authority, document) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    assert_eq!(store.close().unwrap(), Some(32..=63));
    drop(store);
    (directory, document)
}

#[cfg(target_os = "linux")]
#[test]
fn closed_difference_repeats_its_read_count() {
    use crate::history::tests;
    use crate::state::differences::Changes;
    use shukuzo_core::merkle::{Entry, Key};
    use shukuzo_store::chain::Request;
    use shukuzo_store::import::Requested;
    use shukuzo_store::{Budgets, Resources, Store};

    const KEYS: u32 = 256;
    let prefix = [7; 32];
    let (directory, document) = close_difference_fixture(&prefix, KEYS);
    let entry = Entry::Main(Key::Prefix(prefix));
    let blocks = 62..=63;
    let prefix: Arc<[u8]> = Arc::from(prefix);
    let active: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(|| true);
    let mut reads = [0; 2];
    for calls in &mut reads {
        let chain = Request::new(
            &document,
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap()
        .0;
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            None,
            Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: tests::pools(),
                budgets: Budgets { cache_bytes: 8 << 20 },
            },
            None,
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let head = store.finalized(None).unwrap().unwrap();
        let (_pool, working) = reservation(64 << 20);
        let budget = crate::table::budget(Arc::new(working.new_empty())).unwrap();
        let history = Arc::new(
            store
                .history(
                    &head,
                    &[Requested { entries: None, blocks: blocks.clone() }],
                    Some(&budget),
                )
                .unwrap(),
        );
        let ranges = Ranges {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            blocks: blocks.clone(),
            read: blocks.clone(),
            counters: Arc::new(crate::state::Counters::new(&ExecutionPlanMetricsSet::new(), 0)),
        };
        let before = thread_read_calls();
        let changes = Changes::new(&history, &entry, ranges, &prefix, working, &active).unwrap();
        // reason: the first /proc sample itself is the one extra read between snapshots.
        *calls = thread_read_calls() - before - 1;
        assert_eq!(u32::try_from(changes.map(Result::unwrap).count()).unwrap(), KEYS);
        assert_window_refund(&history, &entry, &prefix, blocks.clone(), &active);
    }
    assert!(reads[0] > 0);
    assert_eq!(reads[0], reads[1], "two cold reads of the same difference");
}

#[cfg(target_os = "linux")]
fn assert_window_refund(
    history: &Arc<shukuzo_store::import::History>,
    entry: &shukuzo_core::merkle::Entry,
    prefix: &Arc<[u8]>,
    blocks: core::ops::RangeInclusive<u32>,
    active: &Arc<dyn Fn() -> bool + Send + Sync>,
) {
    const BYTES: usize = 64 << 20;
    let (pool, reserve) = reservation(BYTES);
    let open = || {
        Intervals::new(
            Arc::clone(history),
            entry.clone(),
            Ranges {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                blocks: blocks.clone(),
                read: blocks.clone(),
                counters: Arc::new(crate::state::Counters::new(&ExecutionPlanMetricsSet::new(), 0)),
            },
            Arc::clone(prefix),
            &[crate::state::Column::Value],
            reserve.new_empty(),
            Arc::clone(active),
        )
        .unwrap()
    };
    let mut intervals = open();
    reserve.try_grow(BYTES - pool.reserved()).unwrap();
    let Some(Err(error)) = intervals.next(1) else {
        panic!("the checked interval window must refuse a full pool");
    };
    assert!(shukuzo_core::error::report(&error).contains("Failed to allocate additional"));
    drop(intervals);
    assert_eq!(pool.reserved(), reserve.size());
    let _ = reserve.free();

    let mut retried = open();
    let row = retried.next(1).unwrap().unwrap();
    assert_eq!(row.from(), *blocks.start());
    drop(row);
    drop(retried);
    assert_eq!(pool.reserved(), 0);
}
