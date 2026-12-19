//! The committed slice of recorded Finney blocks (`vectors/slice/`), built in
//! each test through the store's own bootstrap, GRANDPA verification, commit and closing: every
//! root, closing at 32 and 64 blocks per file, history at closed and open ranges against the
//! slice replayed, real values typed by the real metadata, the Index, and the justifications the
//! declared test authority signs.
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{UInt32Type, UInt64Type};
use arrow::record_batch::RecordBatch;
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use sc_client_api::backend::{Backend, TrieCacheContext};
use sc_consensus_grandpa::GrandpaJustification;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::{BlockTrie, Store};
use shukuzo_test_support::recorded::{Changes, Tries};
use shukuzo_test_support::slice;
use sp_core::Pair as _;
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::{ChildInfo, StateVersion};

use crate::setup;

/// A store built from the slice, the slice's headers from its first block on, and the complete
/// file ranges that awaited closing, in order.
pub(crate) struct Built {
    store: Arc<Store>,
    headers: Vec<Header>,
    closed: Vec<RangeInclusive<u32>>,
    directory: shukuzo_test_utils::directory::Scratch,
}

impl Built {
    pub(crate) fn into_store(self) -> (Arc<Store>, shukuzo_test_utils::directory::Scratch) {
        (self.store, self.directory)
    }
}

static CHAINS: std::sync::LazyLock<
    BTreeMap<u32, (shukuzo_store::chain::Request, shukuzo_store::genesis::Rooted)>,
> = std::sync::LazyLock::new(|| {
    [32, 64]
        .map(|blocks| {
            let chain = shukuzo_store::chain::Request::try_from_input(
                shukuzo_store::chain::input::Input::parse(&slice::document()).unwrap(),
                &shukuzo_test_support::runtime::executor(),
                Some(core::num::NonZeroU32::new(blocks).unwrap()),
                None,
            )
            .unwrap();
            (blocks, chain)
        })
        .into()
});

pub(crate) fn chain(
    blocks_per_file: u32,
) -> &'static (shukuzo_store::chain::Request, shukuzo_store::genesis::Rooted) {
    &CHAINS[&blocks_per_file]
}

static VERSION: std::sync::LazyLock<StateVersion> = std::sync::LazyLock::new(|| {
    shukuzo_store::runtime::Code::try_new(
        &slice::slice().state[&None][sp_storage::well_known_keys::CODE],
        &shukuzo_test_support::runtime::executor(),
    )
    .unwrap()
    .version()
    .state_version()
});

/// The slice's runtime state version, prepared once with its immutable recorded code.
pub(crate) fn state_version() -> StateVersion {
    *VERSION
}

/// The slice's first state as the store's bootstrap rows.
fn rows(tries: &Tries) -> impl Iterator<Item = shukuzo_store::Row> {
    let threshold = state_version().state_value_threshold();
    tries.iter().flat_map(move |(child, trie)| {
        trie.iter().map(move |(key, value)| shukuzo_store::Row {
            child: child.as_deref().map(ChildInfo::new_default),
            key: key.clone(),
            value: StorageBytes {
                hashed: threshold.is_some_and(|threshold| value.len() >= threshold as usize),
                bytes: value.clone(),
            },
        })
    })
}

/// Closes every complete file range, recording it.
fn close(store: &Arc<Store>, closed: &mut Vec<RangeInclusive<u32>>) {
    closed.extend(store.unclosed().unwrap());
    store.close_all().unwrap();
}

/// Commits `header` with its recorded `body` and `changes` as `finalized`.
fn commit(
    store: &Store,
    finalized: &shukuzo_store::finality::Finalized,
    body: &[sp_runtime::OpaqueExtrinsic],
    mut changes: Changes,
) -> Result<(), shukuzo_store::StoreError> {
    let _import = store.import_lock().write();
    let main = changes.remove(&None).into_iter().flatten().collect();
    let children = changes
        .into_iter()
        // reason: the main trie's rows were removed, so every remaining trie is a child.
        .map(|(child, rows)| (child.expect("child trie"), rows))
        .collect();
    let state = store.state()?;
    let block =
        shukuzo_store::Materialized::received(&state, finalized.header().clone(), main, children)?;
    store.commit(block, body.encode(), finalized.justification())
}

/// The slice built at `blocks_per_file`: its first state bootstrapped under the declared test
/// authority's justification and closed, then each block committed once a justification
/// finalizes it, closing before each commit and at the end.
pub(crate) fn build(blocks_per_file: u32) -> Built {
    let slice = slice::slice();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = setup::store_chain(directory.path(), chain(blocks_per_file).0.clone());
    let mut authorities = store.authority_set();
    let (first, proof) = &slice.first;
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(proof)).unwrap().unwrap();
    shukuzo_store::testing::bootstrap(&store, rows(&slice.state), &finalized);
    let mut closed = Vec::new();
    close(&store, &mut closed);
    let (mut unjustified, mut pending) = (Vec::new(), Vec::new());
    for (block, changes) in slice.blocks.iter().zip(&slice.changes) {
        unjustified.push(block.header.clone());
        pending.push((block.body.clone(), changes.clone()));
        let Some(last) = authorities.advance(&unjustified, block.justification.as_deref()).unwrap()
        else {
            continue;
        };
        let mut finalized = last.clone();
        let mut verified = vec![last];
        for header in unjustified.drain(..).rev().skip(1) {
            finalized = finalized.parent(header).unwrap();
            verified.push(finalized.clone());
        }
        for (finalized, (body, changes)) in verified.into_iter().rev().zip(pending.drain(..)) {
            // A commit waits while a second segment's generation awaits the drain closing runs,
            // and refuses a file range's end while the range before it awaits closing, so closing
            // runs before each commit, as the node's closing task, woken by each commit, does.
            close(&store, &mut closed);
            commit(&store, &finalized, &body, changes).unwrap();
        }
    }
    assert!(unjustified.is_empty(), "the slice's last block is justified");
    close(&store, &mut closed);
    let headers = core::iter::once(first.clone())
        .chain(slice.blocks.iter().map(|block| block.header.clone()))
        .collect();
    Built { store, headers, closed, directory }
}

/// The complete file ranges of `blocks_per_file` through the slice's last block. Typed history
/// begins at the block after the bootstrap state, whose snapshots are its first history point,
/// so the first range's changes begin at the block after that (SHUKUZO 3.12).
fn complete(headers: &[Header], blocks_per_file: u32) -> Vec<RangeInclusive<u32>> {
    let (point, last) = (headers[1].number, headers.last().unwrap().number);
    (point + 1..=last)
        .filter(|number| (number + 1).is_multiple_of(blocks_per_file))
        .map(|end| (end + 1 - blocks_per_file).max(point + 1)..=end)
        .collect()
}

fn state_at(store: &Store, header: &Header) -> BlockTrie {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap()
}

/// Every pair of `state`'s trie `child` in key order.
fn pairs(state: &BlockTrie, child: Option<&[u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut args = IterArgs::default();
    args.child_info = child.map(ChildInfo::new_default);
    state.pairs(args).unwrap().map(Result::unwrap).collect()
}

fn read<State: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    state: &State,
    child: Option<&[u8]>,
    key: &[u8],
) -> Option<Vec<u8>> {
    match child {
        Some(child) => state.child_storage(&ChildInfo::new_default(child), key),
        None => state.storage(key),
    }
    .unwrap()
}

/// The state the store serves at every block of the slice, the first and those of closed and
/// open file ranges, equals the slice replayed: every trie's whole iteration, each key the block
/// writes, the block's root rebuilt from its parent's kept state with its changes, and, at each
/// file range's end, each key the next block writes, absent ones included. At the first block, a
/// closed range's middle and the head, every SDK backend read of each key and of the absent key
/// after it equals the SDK's in-memory backend's.
fn history(built: &Built) {
    let slice = slice::slice();
    let store = &*built.store;
    let mut tries = slice.state.clone();
    let blocks_per_file = store.chain().blocks_per_file();
    let middle = built.closed.last().unwrap().start() + blocks_per_file / 2;
    let head = built.headers.last().unwrap().number;
    let version = state_version();
    for (index, header) in built.headers.iter().enumerate() {
        let number = header.number;
        if index > 0 {
            let changes = &slice.changes[index - 1];
            let parent = state_at(store, &built.headers[index - 1]);
            let main = changes.get(&None).into_iter().flatten().filter(|(key, _)| {
                !key.starts_with(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            });
            let children: Vec<_> = changes
                .iter()
                .filter_map(|(child, rows)| Some((ChildInfo::new_default(child.as_deref()?), rows)))
                .collect();
            let (root, _) = parent.full_storage_root(
                main.map(|(key, value)| (key.as_slice(), value.as_deref())),
                children.iter().map(|(child, rows)| {
                    (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
                version,
            );
            assert_eq!(root, header.state_root, "block {number} from its parent's state");
            shukuzo_test_support::recorded::apply(&mut tries, changes.clone());
        }
        let state = state_at(store, header);
        assert!(tries.contains_key(&None));
        for (child, trie) in &tries {
            let expected: Vec<_> =
                trie.iter().map(|(key, value)| (key.clone(), value.clone())).collect();
            assert!(pairs(&state, child.as_deref()) == expected, "block {number} {child:?}");
        }
        let next = (if index == 0 || store.chain().is_file_range_end(number) {
            Some(slice.changes.get(index))
        } else {
            None
        })
        .flatten();
        let own = index.checked_sub(1).map(|index| &slice.changes[index]);
        for changes in own.into_iter().chain(next) {
            for (child, rows) in changes {
                let trie = tries.get(child);
                for (key, _) in rows {
                    assert_eq!(
                        read(&state, child.as_deref(), key),
                        trie.and_then(|trie| trie.get(key)).cloned(),
                        "block {number} {child:?} {key:?}"
                    );
                }
            }
        }
        if [built.headers[0].number, middle, head].contains(&number) {
            sdk_reads(&state, &tries, version, number);
        }
    }
}

/// Each SDK backend read of `state` equals the SDK's in-memory backend's over `tries`, for every
/// key and for the absent key after each.
fn sdk_reads(state: &BlockTrie, tries: &Tries, version: StateVersion, number: u32) {
    let mut sdk = sp_state_machine::new_in_mem::<sp_runtime::traits::BlakeTwo256>();
    sdk.insert(
        tries.iter().map(|(child, trie)| {
            (
                child.as_deref().map(ChildInfo::new_default),
                trie.iter()
                    .filter(|(key, _)| {
                        child.is_some()
                            || !key.starts_with(
                                sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX,
                            )
                    })
                    .map(|(key, value)| (key.clone(), Some(value.clone())))
                    .collect(),
            )
        }),
        version,
    );
    assert_eq!(sdk.root(), state.root(), "block {number}");
    for (child, trie) in tries {
        let info = child.as_deref().map(ChildInfo::new_default);
        for key in trie.keys().flat_map(|key| [key.clone(), [key.as_slice(), &[0]].concat()]) {
            let context = || format!("block {number} {child:?} {key:?}");
            match &info {
                None => {
                    assert_eq!(
                        state.storage(&key).unwrap(),
                        sdk.storage(&key).unwrap(),
                        "{}",
                        context()
                    );
                    assert_eq!(
                        state.storage_hash(&key).unwrap(),
                        sdk.storage_hash(&key).unwrap(),
                        "{}",
                        context()
                    );
                    assert_eq!(
                        state.exists_storage(&key).unwrap(),
                        sdk.exists_storage(&key).unwrap(),
                        "{}",
                        context()
                    );
                    assert_eq!(
                        state.next_storage_key(&key).unwrap(),
                        sdk.next_storage_key(&key).unwrap(),
                        "{}",
                        context()
                    );
                }
                Some(info) => {
                    assert_eq!(
                        state.child_storage(info, &key).unwrap(),
                        sdk.child_storage(info, &key).unwrap(),
                        "{}",
                        context()
                    );
                    assert_eq!(
                        state.child_storage_hash(info, &key).unwrap(),
                        sdk.child_storage_hash(info, &key).unwrap(),
                        "{}",
                        context()
                    );
                    assert_eq!(
                        state.next_child_storage_key(info, &key).unwrap(),
                        sdk.next_child_storage_key(info, &key).unwrap(),
                        "{}",
                        context()
                    );
                }
            }
        }
    }
}

/// The values the store's history read of `key` at the head names over the slice's blocks above
/// its first, each block where the value changed, equal the slice replayed.
fn changes(built: &Built, key: &[u8]) -> usize {
    let slice = slice::slice();
    let (first, head) = (&built.headers[0], built.headers.last().unwrap());
    let mut tries = slice.state.clone();
    let mut previous = tries[&None].get(key).cloned();
    let initial = previous.clone();
    let mut expected = Vec::new();
    for (changes, header) in slice.changes.iter().zip(&built.headers[1..]) {
        shukuzo_test_support::recorded::apply(&mut tries, changes.clone());
        let value = tries[&None].get(key).cloned();
        if value != previous {
            expected.push((header.number, value.clone()));
        }
        previous = value;
    }
    let state = state_at(&built.store, head);
    let mut previous = initial;
    let mut actual = Vec::new();
    for candidate in state
        .storage_changes(None, key, first.number + 1..=head.number, || false)
        .unwrap()
        .continue_value()
        .unwrap()
        .into_iter()
        .flatten()
    {
        let (number, value) = candidate.unwrap();
        if value != previous {
            actual.push((number, value.clone()));
        }
        previous = value;
    }
    assert_eq!(actual, expected, "{key:?}");
    expected.len()
}

/// The justifications the store keeps are the test authority's: each verifies under the set the
/// slice's chain document declares, a block without one keeps none, and an empty store with the
/// same document accepts a warp proof of them and refuses one whose justification signs
/// another block.
fn finality(built: &Built, blocks_per_file: u32) {
    let slice = slice::slice();
    let store = &*built.store;
    let fork = &store.chain().extension().hard_forks()[0];
    assert_eq!(fork.block, (slice.first.0.hash(), slice.first.0.number));
    let justified = core::iter::once((&slice.first.0, Some(&slice.first.1)))
        .chain(slice.blocks.iter().map(|block| (&block.header, block.justification.as_ref())));
    let mut fragments = Vec::new();
    for (header, recorded) in justified {
        let kept = sp_blockchain::Backend::justifications(store, header.hash()).unwrap().and_then(
            |justifications| {
                justifications.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID)
            },
        );
        assert_eq!(kept.as_ref(), recorded, "block {}", header.number);
        let Some(kept) = kept else { continue };
        let justification = GrandpaJustification::<Block>::decode_with_legacy(&kept).unwrap();
        justification.verify(fork.set_id, &fork.authorities).unwrap();
        assert_eq!(
            (
                justification.justification.commit.target_hash,
                justification.justification.commit.target_number
            ),
            (header.hash(), header.number)
        );
        fragments.push((header.clone(), kept));
    }
    assert!(fragments.len() > 2);
    let fragment =
        |(header, justification): &(Header, Vec<u8>)| shukuzo_store::finality::WarpSyncFragment {
            header: header.clone(),
            justification: GrandpaJustification::<Block>::decode_with_legacy(justification)
                .unwrap()
                .justification,
        };
    let warped = |fragments: &[_]| {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = setup::store_chain(directory.path(), chain(blocks_per_file).0.clone());
        store.warp(fragments)
    };
    let (first, last) = (&fragments[0], fragments.last().unwrap());
    warped(&[fragment(first), fragment(last)]).unwrap();
    let tampered = (last.0.clone(), fragments[1].1.clone());
    let _ = warped(&[fragment(first), fragment(&tampered)]).unwrap_err();
}

async fn query(store: &Arc<Store>, sql: String) -> Vec<RecordBatch> {
    query_at(store, None, sql).await
}

/// The rows of `sql` at block `at`, the finalized head where `None`, within the 64 MB pool.
async fn query_at(store: &Arc<Store>, at: Option<u32>, sql: String) -> Vec<RecordBatch> {
    shukuzo_test_utils::wait::completed(&format!("the query {sql:?} returns its rows"), async {
        let block = at.map(sp_runtime::generic::BlockId::Number);
        let head = store.finalized(block.as_ref()).unwrap().unwrap();
        let session = Session::try_new(&Head::new(Arc::clone(store)), head, 64 << 20).unwrap();
        tokio::task::spawn_blocking(move || {
            session.execute(&sql, Vec::new()).unwrap().map(Result::unwrap).collect()
        })
        .await
        .unwrap()
    })
    .await
}

/// `(block, value)` rows of a query whose second column is an unsigned or count column.
fn numbers(batches: &[RecordBatch]) -> Vec<(u32, u64)> {
    batches
        .iter()
        .flat_map(|batch| {
            let blocks = batch.column(0).as_primitive::<UInt32Type>().clone();
            let values = arrow::compute::cast(batch.column(1), &arrow::datatypes::DataType::UInt64)
                .unwrap()
                .as_primitive::<UInt64Type>()
                .values()
                .to_vec();
            blocks.values().to_vec().into_iter().zip(values)
        })
        .collect()
}

/// Real values typed by the real metadata through SQL equal their SCALE decoding from the slice
/// replayed: `System.Number` and `Timestamp.Now` at every block, and the number of events
/// `System.Events` holds at each. The Index of an account that signs extrinsics in the slice names
/// every block signed by that account and none signed only by others.
async fn sql(built: &Built) {
    let slice = slice::slice();
    let first = built.headers[0].number;
    let key = |pallet: &str, entry: &str| {
        [
            sp_crypto_hashing::twox_128(pallet.as_bytes()),
            sp_crypto_hashing::twox_128(entry.as_bytes()),
        ]
        .concat()
    };
    let mut tries = slice.state.clone();
    let (mut number, mut now, mut events) = (Vec::new(), Vec::new(), Vec::new());
    for (changes, header) in slice.changes.iter().zip(&built.headers[1..]) {
        shukuzo_test_support::recorded::apply(&mut tries, changes.clone());
        let value = |key: Vec<u8>| tries[&None][&key].clone();
        number.push((
            header.number,
            u64::from(u32::decode(&mut value(key("System", "Number")).as_slice()).unwrap()),
        ));
        now.push((
            header.number,
            u64::decode(&mut value(key("Timestamp", "Now")).as_slice()).unwrap(),
        ));
        events.push((
            header.number,
            u64::from(
                Compact::<u32>::decode(&mut value(key("System", "Events")).as_slice()).unwrap().0,
            ),
        ));
    }
    assert!(number.iter().all(|(block, value)| u64::from(*block) == *value));
    let store = &built.store;
    let head = built.headers.last().unwrap().number;
    let from = first + 1;
    let mut failed = Vec::new();
    for (sql, expected) in [
        (
            format!(
                "SELECT block, value FROM changes.System.Number WHERE block BETWEEN {from} AND {head} ORDER BY block"
            ),
            number,
        ),
        (
            format!(
                "SELECT block, value FROM changes.Timestamp.Now WHERE block BETWEEN {from} AND {head} ORDER BY block"
            ),
            now,
        ),
        (
            format!(
                "SELECT block, array_length(value) FROM changes.System.Events WHERE block BETWEEN {from} AND {head} ORDER BY block"
            ),
            events,
        ),
    ] {
        let found = numbers(&query(store, sql.clone()).await);
        if found != expected {
            let mut repeated = BTreeSet::new();
            for pair in found.windows(2).filter(|pair| pair[0].0 == pair[1].0) {
                let _ = repeated.insert(pair[0].0);
            }
            failed.push(format!(
                "{sql}: {} rows for {} blocks; blocks repeated {:?}; first difference {:?}",
                found.len(),
                expected.len(),
                repeated,
                found.iter().zip(&expected).find(|(found, expected)| found != expected),
            ));
        }
    }

    let format = shukuzo_core::ss58::Format::bind(
        store.chain().ss58_format().expect("Finney declares ss58Format").prefix(),
    )
    .expect("Finney declares a valid ss58Format");
    let signed = query(
        store,
        format!(
            "SELECT block, address.\"Id\" FROM extrinsics WHERE block > {first} AND address.\"Id\" IS NOT NULL"
        ),
    )
    .await;
    let mut found = BTreeSet::new();
    for batch in &signed {
        let blocks = batch.column(0).as_primitive::<UInt32Type>();
        let signers = batch.column(1).as_string::<i32>();
        for row in 0..batch.num_rows() {
            let decoded = format.decode(signers.value(row)).unwrap();
            let _ = found.insert((blocks.value(row), decoded.to_vec()));
        }
    }
    // A signed version 4 extrinsic, `0x84`, names its signer as `MultiAddress::Id`, `0x00`, and
    // a 32-byte account, which is how every Finney signer addresses itself.
    let mut accounts = BTreeMap::<Vec<u8>, BTreeSet<u32>>::new();
    let mut decoded = BTreeSet::new();
    for block in &slice.blocks {
        for extrinsic in &block.body {
            let bytes = Vec::<u8>::decode(&mut extrinsic.encode().as_slice()).unwrap();
            if bytes[0] == 0x84 {
                assert_eq!(bytes[1], 0x00, "a signer addressed by its account");
                let account = bytes[2..34].to_vec();
                let _ = decoded.insert((block.header.number, account.clone()));
                let _ = accounts.entry(account).or_default().insert(block.header.number);
            }
        }
    }
    if found != decoded {
        failed.push(format!(
            "signed accounts differ from the bodies' signers: {} rows, {} decoded",
            found.len(),
            decoded.len()
        ));
    }
    let (account_bytes, signing) = accounts
        .iter()
        .filter(|(_, blocks)| blocks.len() > 1)
        .min_by_key(|(_, blocks)| blocks.len())
        .expect("an account signing in more than one block");
    let mut ss58_buf = [0_u8; shukuzo_core::ss58::MAX_TEXT];
    let account_ss58 =
        format.encode(account_bytes.as_slice().try_into().unwrap(), &mut ss58_buf).to_owned();
    let account = hex::encode(account_bytes);
    let indexed: BTreeSet<u32> = query(
        store,
        format!(
            "SELECT block FROM extrinsics WHERE block BETWEEN {from} AND {head} AND address.\"Id\" = '{account_ss58}'"
        ),
    )
    .await
    .iter()
    .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
    .collect();
    if indexed != *signing {
        failed.push(format!(
            "the signer lookup for {account} disagrees with the recorded bodies: signing {signing:?}, indexed {indexed:?}"
        ));
    }
    assert!(signing.len() < slice.blocks.len());

    let owner = Head::new(Arc::clone(store));
    let finalized = store.finalized(None).unwrap().unwrap();
    let session = Session::try_new(&owner, finalized, 64 << 20).unwrap();
    let sql = format!("SELECT block FROM keys(X'{account}') WHERE block BETWEEN {from} AND {head}");
    let refused =
        tokio::task::spawn_blocking(move || session.execute(&sql, Vec::new()).unwrap().next())
            .await
            .unwrap()
            .expect("key changes cannot be inferred from a bootstrap snapshot")
            .unwrap_err();
    let start = shukuzo_store::import::keys_after(from);
    assert!(
        shukuzo_core::error::report(&refused).contains(&format!(
            "keys at block {from} have no typed parent state; lookup can start at block {start}"
        )),
        "{refused}"
    );
    assert!(failed.is_empty(), "{failed:#?}");
}

/// Decoded reads at an older block answer the slice replayed there: a plain value and a map of
/// over half a million accounts counted whole. Their capture holds `:code`, whose latest snapshot is
/// the first history point, so it starts there while each read resolves absence for its own block.
async fn older_reads(built: &Built) {
    let slice = slice::slice();
    let at = *built.closed[1].start() + 8;
    let replayed = usize::try_from(at - built.headers[0].number).unwrap();
    let mut tries = slice.state.clone();
    for changes in &slice.changes[..replayed] {
        shukuzo_test_support::recorded::apply(&mut tries, changes.clone());
    }
    let prefix =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Account")].concat();
    let accounts = tries[&None]
        .range(prefix.clone()..)
        .take_while(|(key, _)| key.starts_with(&prefix))
        .count();
    for (sql, expected) in [
        ("SELECT value FROM \"System\".\"Number\"", at.to_string()),
        ("SELECT count(*) FROM \"System\".\"Account\"", accounts.to_string()),
    ] {
        let batches = query_at(&built.store, Some(at), sql.into()).await;
        let [batch] = &batches[..] else { panic!("{sql}: {} batches", batches.len()) };
        let found = arrow::util::display::array_value_to_string(batch.column(0), 0).unwrap();
        assert_eq!(found, expected, "{sql} at {at}");
    }
}

/// The slice at 32 blocks per file, then over the same build: decoded reads at an older block, the
/// documented queries and the Index. One build serves every check, which only reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice_at_32_blocks_per_file() {
    for blocks_per_file in [64, 32] {
        let built = build(blocks_per_file);
        assert_eq!(built.closed, complete(&built.headers, blocks_per_file));
        assert!(
            built.closed.last().unwrap().end() < &built.headers.last().unwrap().number,
            "an open range holds the head"
        );
        history(&built);
        let system = |entry: &str| {
            [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(entry.as_bytes())]
                .concat()
        };
        assert_eq!(changes(&built, &system("Number")), built.headers.len() - 1);
        assert_eq!(changes(&built, &[system("Number"), vec![0]].concat()), 0);
        finality(&built, blocks_per_file);
        sql(&built).await;
        if blocks_per_file == 32 {
            older_reads(&built).await;
            documented_queries_answer_over_the_slice(&built.store).await;
            // The bootstrap point has no held parent for key-membership changes.
            let first = built.headers[1].number + 1;
            let head = built.headers.last().unwrap().number;
            // The recorded System.Account key is absent before 8,870,584 and inserted there.
            let account = "fe72cf3000ee3e66c6d592a76ad140e80996406d30e64b3bdc540e401884f3a2";
            let key = hex::decode(format!(
                "26aa394eea5630e07c48ae0c9558cef7b99d880ec681799c0cf30e8886371da9400de092688939fca13665eba784507d{account}"
            ))
            .unwrap();
            let sql = format!(
                "SELECT * FROM keys(X'{account}') WHERE block BETWEEN {first} AND {head} ORDER BY pallet, name, key, block"
            );
            let answer = query(&built.store, sql).await;
            assert!(
                answer.iter().any(|batch| {
                    let blocks = batch.column(0).as_primitive::<UInt32Type>();
                    let pallets = batch.column(2).as_string::<i32>();
                    let entries = batch.column(3).as_string::<i32>();
                    let keys = batch.column(4).as_binary::<i32>();
                    let present = batch.column(5).as_boolean();
                    (0..batch.num_rows()).any(|row| {
                        blocks.value(row) == 8_870_584
                            && pallets.value(row) == "System"
                            && entries.value(row) == "Account"
                            && keys.value(row) == key.as_slice()
                            && present.value(row)
                    })
                }),
                "the account insertion from the recorded slice was absent"
            );
        }
    }
}

/// Every documented Finney SQL example answers rows over the slice, and the public runtime
/// catalog gives the recorded code's specification version.
async fn documented_queries_answer_over_the_slice(store: &Arc<Store>) {
    let code = store.state().unwrap().storage(sp_storage::well_known_keys::CODE).unwrap().unwrap();
    let version = store.runtime(&code).unwrap().version().clone();
    let guide = include_str!("../../../../docs/QUERYING.md");
    let first = guide.split_once("```sql\n").unwrap().1.split_once("\n```").unwrap().0;
    let headers = query(store, first.to_owned()).await;
    let printed = guide.split_once("The answer is ").unwrap().1.split_once('.').unwrap().0;
    assert_eq!(
        arrow::util::display::array_value_to_string(headers[0].column(0), 0).unwrap(),
        printed
    );
    for (heading, sql) in slice::examples() {
        let rows: usize =
            query(store, sql.to_owned()).await.iter().map(RecordBatch::num_rows).sum();
        assert_ne!(rows, 0, "{heading}");
    }
    let versions = query(
        store,
        format!(
            "SELECT spec_version FROM runtimes WHERE code_hash = X'{}'",
            hex::encode(sp_crypto_hashing::blake2_256(&code))
        ),
    )
    .await;
    let matched: Vec<_> = versions
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().iter())
        .collect();
    assert_eq!(matched, [Some(version.spec_version)]);
}

/// The slice's trust is its declared authority and every root: the slice under another
/// authority, a first state with one value changed, and a block with one changed value are each
/// refused, as is finality without a justification.
#[test]
fn slice_refuses_tampering() {
    let slice = slice::slice();
    let (first, proof) = &slice.first;
    let directory = shukuzo_test_utils::directory::scratch();
    let mut declared = slice::slice().declaration.clone();
    declared["shukuzo"]["hardForks"][0]["authorities"][0][0] = serde_json::to_value(
        <sp_consensus_grandpa::AuthorityPair as sp_core::Pair>::from_string("//Bob", None)
            .unwrap()
            .public(),
    )
    .unwrap();
    let mut document: serde_json::Value = serde_json::from_slice(&slice::document()).unwrap();
    document["shukuzo"] = declared["shukuzo"].clone();
    let other = setup::store(directory.path(), &serde_json::to_vec(&document).unwrap(), 64);
    let _ = other.authority_set().advance(core::slice::from_ref(first), Some(proof)).unwrap_err();
    drop(other);

    let directory = shukuzo_test_utils::directory::scratch();
    let store = setup::store_chain(directory.path(), chain(64).0.clone());
    let mut authorities = store.authority_set();
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(proof)).unwrap().unwrap();
    let mut changed = slice.state.clone();
    let (_, value) =
        changed.get_mut(&None).unwrap().iter_mut().find(|(key, _)| key.len() >= 32).unwrap();
    value.push(0);
    let justification =
        GrandpaJustification::<Block>::decode_with_legacy(proof).unwrap().justification;
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: finalized.header().clone(),
            justification,
        }])
        .unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows(&changed).map(Ok), finalized.header(), None).unwrap_err();
    }
    drop(store);

    let directory = shukuzo_test_utils::directory::scratch();
    let store = setup::store_chain(directory.path(), chain(64).0.clone());
    let mut authorities = store.authority_set();
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(proof)).unwrap().unwrap();
    shukuzo_store::testing::bootstrap(&store, rows(&slice.state), &finalized);
    store.close_all().unwrap();
    let block = &slice.blocks[0];
    assert!(
        authorities.advance(core::slice::from_ref(&block.header), None).unwrap().is_none(),
        "a block without a justification is not final"
    );
    let justified = slice.blocks.iter().position(|block| block.justification.is_some()).unwrap();
    let headers: Vec<_> =
        slice.blocks[..=justified].iter().map(|block| block.header.clone()).collect();
    let last = authorities
        .advance(&headers, slice.blocks[justified].justification.as_deref())
        .unwrap()
        .unwrap();
    let mut finalized = last;
    for header in headers.into_iter().rev().skip(1) {
        finalized = finalized.parent(header).unwrap();
    }
    let mut changes = slice.changes[0].clone();
    let rows = changes.get_mut(&None).unwrap();
    let written = rows.iter_mut().find(|(key, value)| key.len() >= 32 && value.is_some()).unwrap();
    written.1.as_mut().unwrap().push(0);
    let _ = commit(&store, &finalized, &block.body, changes).unwrap_err();
    commit(&store, &finalized, &block.body, slice.changes[0].clone()).unwrap();
}
