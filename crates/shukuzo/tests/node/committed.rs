//! The committed slice of recorded Finney blocks (`vectors/slice/`), built in
//! each test through the store's own bootstrap, GRANDPA verification, commit and closing: every
//! root, closing at 32 and 64 blocks per file, history at closed and open ranges against the
//! slice replayed, real values typed by the real metadata, the Index, and the justifications the
//! declared test authority signs.
use crate::setup;
use arrow::array::AsArray as _;
use arrow::datatypes::{UInt32Type, UInt64Type};
use arrow::record_batch::RecordBatch;
use core::ops::RangeInclusive;
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use sc_client_api::backend::{Backend, TrieCacheContext};
use sc_consensus_grandpa::GrandpaJustification;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::{BlockTrie, FlatStorage, Store, Unfinalized};
use shukuzo_test_support::recorded::{Changes, Tries};
use shukuzo_test_support::slice;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::Pair as _;
use sp_core::traits::CallContext;
use sp_state_machine::{Backend as _, IterArgs};
use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX};
use sp_storage::{ChildInfo, StateVersion};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// A store built from the slice, the slice's headers from its first block on, and the complete
/// file ranges that awaited closing, in order.
pub(crate) struct Built {
    store: Arc<Store>,
    headers: Vec<Header>,
    closed: Vec<RangeInclusive<u32>>,
    directory: shukuzo_test_utils::directory::Scratch,
}

impl Built {
    pub(crate) const fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub(crate) fn into_store(self) -> (Arc<Store>, shukuzo_test_utils::directory::Scratch) {
        (self.store, self.directory)
    }

    pub(crate) fn headers(&self) -> &[Header] {
        &self.headers
    }
}

pub(crate) fn chain(
    blocks_per_file: u32,
) -> &'static (shukuzo_store::chain::Request, sp_storage::Storage) {
    static CHAINS: std::sync::LazyLock<
        BTreeMap<u32, (shukuzo_store::chain::Request, sp_storage::Storage)>,
    > = std::sync::LazyLock::new(|| {
        [32, 64]
            .map(|blocks| {
                let chain = shukuzo_store::chain::Request::new(
                    &slice::document(),
                    &crate::support::executor(),
                    Some(core::num::NonZeroU32::new(blocks).unwrap()),
                )
                .unwrap();
                (blocks, chain)
            })
            .into()
    });
    &CHAINS[&blocks_per_file]
}

/// The slice's runtime state version, prepared once with its immutable recorded code.
pub(crate) fn state_version() -> StateVersion {
    static VERSION: std::sync::LazyLock<StateVersion> = std::sync::LazyLock::new(|| {
        shukuzo_store::runtime::Code::new(
            &slice::slice().state[&None][CODE],
            &crate::support::executor(),
        )
        .unwrap()
        .version()
        .state_version()
    });
    *VERSION
}

/// The slice's first state as the store's bootstrap rows.
fn rows(
    tries: &Tries,
) -> impl Iterator<Item = Result<shukuzo_store::Row, shukuzo_store::StoreError>> {
    let threshold = state_version().state_value_threshold();
    tries.iter().flat_map(move |(child, trie)| {
        trie.iter().map(move |(key, value)| {
            Ok(shukuzo_store::Row {
                child: child.as_deref().map(ChildInfo::new_default),
                key: key.clone(),
                value: StorageBytes {
                    hashed: threshold.is_some_and(|threshold| value.len() >= threshold as usize),
                    bytes: value.clone(),
                },
            })
        })
    })
}

/// Closes every complete file range, recording it.
fn close(store: &Store, closed: &mut Vec<RangeInclusive<u32>>) {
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
    let (state_version, extrinsics_version) = {
        let selected = store.state()?.code(CallContext::Onchain)?;
        let version = selected.code().version();
        (version.state_version(), version.extrinsics_root_state_version())
    };
    let main = changes.remove(&None).into_iter().flatten().collect();
    let children = changes
        .into_iter()
        // reason: the main trie's rows were removed, so every remaining trie is a child.
        .map(|(child, rows)| (child.expect("child trie"), rows))
        .collect();
    store
        .commit(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    finalized.header().clone(),
                    main,
                    children,
                    state_version,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: body.encode(),
                version: extrinsics_version,
            },
            finalized,
        )
        .map(drop)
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
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows(&slice.state), &finalized, None).unwrap();
    }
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

fn state_at(store: &Store, header: &Header) -> BlockTrie<FlatStorage> {
    Backend::state_at(store, header.hash(), TrieCacheContext::Untrusted).unwrap()
}

/// Every pair of `state`'s trie `child` in key order.
fn pairs(state: &BlockTrie<FlatStorage>, child: Option<&[u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut args = IterArgs::default();
    args.child_info = child.map(ChildInfo::new_default);
    state.pairs(args).unwrap().map(Result::unwrap).collect()
}

fn read(
    state: &impl sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>,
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
            let main = changes
                .get(&None)
                .into_iter()
                .flatten()
                .filter(|(key, _)| !key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX));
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
fn sdk_reads(state: &BlockTrie<FlatStorage>, tries: &Tries, version: StateVersion, number: u32) {
    let mut sdk = sp_state_machine::new_in_mem::<sp_runtime::traits::BlakeTwo256>();
    sdk.insert(
        tries.iter().map(|(child, trie)| {
            (
                child.as_deref().map(ChildInfo::new_default),
                trie.iter()
                    .filter(|(key, _)| {
                        child.is_some() || !key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX)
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
        let kept = sp_blockchain::Backend::justifications(store, header.hash())
            .unwrap()
            .and_then(|justifications| justifications.into_justification(GRANDPA_ENGINE_ID));
        assert_eq!(kept.as_ref(), recorded, "block {}", header.number);
        let Some(kept) = kept else { continue };
        let justification = GrandpaJustification::<Block>::decode(&mut kept.as_slice()).unwrap();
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
            justification: sp_consensus_grandpa::GrandpaJustification::decode(
                &mut justification.as_slice(),
            )
            .unwrap(),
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

pub(crate) async fn query(store: &Arc<Store>, sql: String) -> Vec<RecordBatch> {
    shukuzo_test_utils::wait::completed(&format!("the query {sql:?} returns its rows"), async {
        let head = store.finalized(None).unwrap().unwrap();
        let reader = Session::new(&Head::new(Arc::clone(store)), head, 64 << 20)
            .await
            .unwrap()
            .execute(&sql, HashMap::<String, _>::new().into())
            .await
            .unwrap();
        tokio::task::spawn_blocking(move || reader.map(Result::unwrap).collect()).await.unwrap()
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
/// every block holding one, and only blocks whose body or changes hold the account's bytes.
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
    let mut failed = Vec::new();
    for (sql, expected) in [
        (
            format!(
                r#"SELECT block, value FROM "System"."Number_history" WHERE block > {first} ORDER BY block"#
            ),
            number,
        ),
        (
            format!(
                r#"SELECT block, value FROM "Timestamp"."Now_history" WHERE block > {first} ORDER BY block"#
            ),
            now,
        ),
        (
            format!(
                r#"SELECT block, count(*) FROM "System"."Events_history" WHERE block > {first} AND index IS NOT NULL GROUP BY block ORDER BY block"#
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

    let head = built.headers.last().unwrap().number;
    let signed = query(
        store,
        format!("SELECT block, signed_account FROM extrinsics WHERE block > {first} AND signed_account IS NOT NULL"),
    )
    .await;
    let mut found = BTreeSet::new();
    for batch in &signed {
        let blocks = batch.column(0).as_primitive::<UInt32Type>();
        let signers =
            arrow::compute::cast(batch.column(1), &arrow::datatypes::DataType::Binary).unwrap();
        for row in 0..batch.num_rows() {
            let _ =
                found.insert((blocks.value(row), signers.as_binary::<i32>().value(row).to_vec()));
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
    let (account, signing) = accounts
        .iter()
        .filter(|(_, blocks)| blocks.len() > 1)
        .min_by_key(|(_, blocks)| blocks.len())
        .expect("an account signing in more than one block");
    let holds =
        |bytes: &[u8]| bytes.windows(account.len()).any(|window| window == account.as_slice());
    // The first history point, the block after the bootstrap state, is a point Index snapshot
    // of the complete membership there (SHUKUZO 3.12, 7.4), so the bootstrap state's bytes count.
    let first_state = slice.state.values().flatten().any(|(key, value)| holds(key) || holds(value));
    let holding: BTreeSet<u32> = slice
        .blocks
        .iter()
        .zip(&slice.changes)
        .enumerate()
        .filter(|(index, (block, changes))| {
            (*index == 0 && first_state)
                || block.body.iter().any(|extrinsic| holds(&extrinsic.encode()))
                || changes
                    .values()
                    .flatten()
                    .any(|(key, value)| holds(key) || value.as_deref().is_some_and(holds))
        })
        .map(|(_, (block, _))| block.header.number)
        .collect();
    let indexed: BTreeSet<u32> = query(
        store,
        format!(
            "SELECT block FROM index('sp_core::crypto::AccountId32', X'{}', {}, {head})",
            hex::encode(account),
            first + 1
        ),
    )
    .await
    .iter()
    .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
    .collect();
    if !signing.is_subset(&indexed) {
        failed.push(format!(
            "the Index of {} misses signing blocks: signing {signing:?}, indexed {indexed:?}",
            hex::encode(account)
        ));
    }
    if !indexed.is_subset(&holding) {
        failed.push(format!(
            "the Index of {} names blocks holding none of its bytes: indexed {indexed:?}, holding {holding:?}, signing {signing:?}",
            hex::encode(account)
        ));
    }
    assert!(holding.len() < slice.blocks.len());
    assert!(failed.is_empty(), "{failed:#?}");
}

async fn exercise(blocks_per_file: u32) -> Built {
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
    built
}

/// The slice at 32 blocks per file, then over the same build: the documented queries, the archive
/// import of the slice into a second store and the Index derived alike over both. One build
/// serves every check, which only reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice_at_32_blocks_per_file() {
    let built = exercise(32).await;
    documented_queries_answer_over_the_slice(&built.store).await;
    let (imported, directory) =
        crate::archive::slice_archive_imports_as_its_commits_build(&built).await;
    let first = built.headers[0].number + 1;
    let head = built.headers.last().unwrap().number;
    crate::index::index_derives_alike(
        [(built.store, built.directory.path()), (imported, &directory.path().join("store"))],
        first,
        head,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice_at_64_blocks_per_file() {
    let _ = exercise(64).await;
}

/// Every documented Finney SQL example answers rows over the slice, whose blocks each names, and
/// the `storage()` example names the metadata identity of the slice's runtime.
async fn documented_queries_answer_over_the_slice(store: &Arc<Store>) {
    let code = store.state().unwrap().storage(CODE).unwrap().unwrap();
    let identity = store.runtime(&code).unwrap().metadata().unwrap().identity();
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/types/finney");
    let mut paths: Vec<_> =
        std::fs::read_dir(&examples).unwrap().map(|entry| entry.unwrap().path()).collect();
    paths.sort();
    assert_eq!(paths.len(), 7);
    let mut empty = Vec::new();
    for path in &paths {
        let sql = std::fs::read_to_string(path).unwrap();
        let rows: usize = query(store, sql).await.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            empty.push(path.file_name().unwrap().to_owned());
        }
    }
    assert!(empty.is_empty(), "examples answering no rows: {empty:?}");
    // reason: table-function arguments bind as constants before parameters, so the storage()
    // example names the runtime's metadata identity literally.
    assert!(
        std::fs::read_to_string(examples.join("storage_upgrades.sql"))
            .unwrap()
            .contains(&format!("X'{}'", hex::encode(identity)))
    );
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
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows(&changed), &finalized, None).unwrap_err();
    }
    drop(store);

    let directory = shukuzo_test_utils::directory::scratch();
    let store = setup::store_chain(directory.path(), chain(64).0.clone());
    let mut authorities = store.authority_set();
    let finalized =
        authorities.advance(core::slice::from_ref(first), Some(proof)).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows(&slice.state), &finalized, None).unwrap();
    }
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
