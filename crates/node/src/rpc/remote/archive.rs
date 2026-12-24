//! `archive_v1_storage`, and the stepped reads it shares with `archive_v1_storageDiff`.

use core::ops::ControlFlow;
use std::sync::Arc;

use futures::FutureExt as _;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::{Extensions, PendingSubscriptionSink, RpcModule, SubscriptionCloseResponse};
use sc_client_api::Backend as _;
use sc_client_api::backend::TrieCacheContext;
use sc_rpc::utils::Subscription;
use sc_service::SpawnTaskHandle;
use serde::{Deserialize, Serialize};
use sp_core::H256;
use sp_state_machine::{Backend as _, StorageIterator as _};
use sp_storage::ChildInfo;
use sp_trie::MerkleValue;
use tokio::sync::mpsc;

use crate::rpc::remote::backend::{RemoteStorageIter, RemoteTrie};
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::{self, ArchiveStorageMethodErr, StorageResultType, concurrency};

/// The reads of one storage subscription.
pub(crate) trait Reads: Send + Sized + 'static {
    /// One notification.
    type Event: Send + 'static;
    /// The notification after the last read.
    const DONE: Self::Event;

    /// The notification that ends the subscription with `error`.
    fn failed(error: ArchiveStorageMethodErr) -> Self::Event;

    /// Reads at most [`rpc::KEYS_PER_STEP`] keys into `batch`, which it fills to about
    /// [`rpc::STORAGE_QUERY_BUF`], and breaks after the last key or once `tx` is closed.
    fn step(
        &mut self,
        tx: &mpsc::Sender<Self::Event>,
        batch: &mut Vec<Self::Event>,
    ) -> Result<ControlFlow<()>, Box<sp_blockchain::Error>>;
}

/// Accepts `pending` and forwards what the worker `run` starts sends, until either ends.
pub(crate) fn serve<
    Event: Serialize + Send + Sync + 'static,
    Work: Future<Output = ()> + Send + 'static,
    Run: FnOnce(mpsc::Sender<Event>, Option<concurrency::Subscription>) -> Work,
>(
    executor: &SpawnTaskHandle,
    pending: PendingSubscriptionSink,
    ext: &Extensions,
    run: Run,
) {
    let admission =
        ext.get::<concurrency::Connection>().cloned().map(concurrency::Connection::subscription);
    let (tx, rx) = mpsc::channel(rpc::STORAGE_QUERY_BUF);
    let worker = run(tx, admission);
    let served = async move {
        let Ok(sink) = pending.accept().await.map(Subscription::from) else { return };
        let ((), ()) = futures::future::join(worker, rpc::storage_diff_forward(sink, rx)).await;
    };
    executor.spawn("substrate-rpc-subscription", Some("rpc"), served.boxed());
}

/// Runs `read` on the blocking pool under the connection's permits, or returns `None` once `tx` is
/// closed.
async fn admitted<
    Event: Send + 'static,
    T: Send + 'static,
    F: FnOnce(&mpsc::Sender<Event>) -> T + Send + 'static,
>(
    tx: &mpsc::Sender<Event>,
    admission: Option<&concurrency::Subscription>,
    read: F,
) -> Option<T> {
    let permits = match admission {
        Some(admission) => tokio::select! {
            work = admission.admit() => Some(work),
            () = tx.closed() => return None,
        },
        None => None,
    };
    let sender = tx.clone();
    let Ok(result) = crate::blocking::run(move || {
        let _permits_guard = permits;
        if sender.is_closed() {
            return None;
        }
        Some(read(&sender))
    })
    .await
    else {
        return None;
    };
    result
}

/// Sends the reads `open` starts to `tx`, releasing blocking capacity before waiting for a slow
/// subscriber.
pub(crate) async fn run<
    Cursor: Reads,
    Open: FnOnce(&mpsc::Sender<Cursor::Event>) -> Result<Option<Box<Cursor>>, ArchiveStorageMethodErr>
        + Send
        + 'static,
>(
    open: Open,
    tx: mpsc::Sender<Cursor::Event>,
    admission: Option<concurrency::Subscription>,
) {
    let mut cursor = match admitted(&tx, admission.as_ref(), open).await {
        Some(Ok(Some(cursor))) => cursor,
        Some(Err(error)) => {
            drop(tx.send(Cursor::failed(error)).await);
            return;
        }
        Some(Ok(None)) | None => return,
    };
    // Bound: each step advances the scan or sends its terminal event.
    loop {
        let Ok(slot) = tx.reserve().await else { return };
        let Some((next, batch)) = admitted(&tx, admission.as_ref(), move |tx| {
            // One key may emit both a value and a hash, followed by a terminal event.
            let mut batch = Vec::with_capacity(rpc::STORAGE_QUERY_BUF + 2);
            match cursor.step(tx, &mut batch) {
                Ok(ControlFlow::Continue(())) => return (Some(cursor), batch),
                Ok(ControlFlow::Break(())) => batch.push(Cursor::DONE),
                Err(error) => batch.push(Cursor::failed(ArchiveStorageMethodErr::new(error))),
            }
            (None, batch)
        })
        .await
        else {
            return;
        };
        let mut events = batch.into_iter();
        if let Some(first) = events.next() {
            slot.send(first);
        }
        for event in events {
            if tx.send(event).await.is_err() {
                return;
            }
        }
        let Some(next) = next else { return };
        cursor = next;
    }
}

/// The SDK's `StorageQuery` (`events.rs:22-31`).
#[derive(Deserialize)]
pub(crate) struct StorageQuery<Key> {
    /// The key it reads, or reads below.
    pub key: Key,
    /// What the query asks of `key`.
    #[serde(rename = "type")]
    pub query_type: StorageQueryType,
}

/// The SDK's `StorageQueryType` (`events.rs:49-63`).
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum StorageQueryType {
    Value,
    Hash,
    ClosestDescendantMerkleValue,
    DescendantsValues,
    DescendantsHashes,
}

const _: () = assert!(
    size_of::<StorageQuery<String>>() <= size_of::<String>() + size_of::<usize>(),
    "a query is its key and a tag"
);

impl StorageQueryType {
    /// Whether the query reads the keys below its own.
    pub(crate) const fn descends(self) -> bool {
        matches!(self, Self::DescendantsValues | Self::DescendantsHashes)
    }
}

#[derive(Deserialize)]
struct StorageParams {
    hash: H256,
    items: Vec<StorageQuery<String>>,
    #[serde(alias = "childTrie")]
    child_trie: Option<String>,
}

/// The SDK's `ArchiveStorageEvent` (`events.rs:110-121`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(tag = "event")]
enum ArchiveStorageEvent {
    Storage(StorageResult),
    StorageError(ArchiveStorageMethodErr),
    StorageDone,
}

const _: () = assert!(
    size_of::<ArchiveStorageEvent>() <= 128,
    "ArchiveStorageEvent stays bounded in storage queues"
);

/// The SDK's `StorageResult` (`events.rs:72-85`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StorageResult {
    key: String,
    #[serde(flatten)]
    result: StorageResultType,
    #[serde(skip_serializing_if = "Option::is_none")]
    child_trie_key: Option<String>,
}

/// The SDK's `archive_v1_storage` declaration.
pub(crate) fn module(
    client: Arc<RemoteClient>,
    executor: SpawnTaskHandle,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(());
    let _ = module.register_subscription_raw(
        "archive_v1_storage",
        "archive_v1_storageEvent",
        "archive_v1_stopStorage",
        move |params, pending, _, ext| {
            let parsed = rpc::parameters(&params, |sequence| {
                Ok(StorageParams {
                    hash: sequence.next().map_err(Box::new)?,
                    items: sequence.next().map_err(Box::new)?,
                    child_trie: sequence.optional_next().map_err(Box::new)?,
                })
            });
            let client = Arc::clone(&client);
            match parsed {
                Ok(named) => serve(&executor, pending, ext, |tx, admission| {
                    run(move |_| StorageCursor::open(&client, named).map(Some), tx, admission)
                }),
                // reason: the refusal is sent from a task of its own, as jsonrpsee's subscription
                // registration sends it, since this registration answers synchronously.
                Err(error) => drop(tokio::spawn(pending.reject(*error))),
            }
            SubscriptionCloseResponse::None
        },
    )?;
    Ok(module)
}

/// The keys below a queried one that are still to be read.
struct Descendants {
    keys: RemoteStorageIter,
    query_type: StorageQueryType,
}

struct StorageCursor {
    state: RemoteTrie,
    child: Option<ChildInfo>,
    items: std::vec::IntoIter<StorageQuery<Vec<u8>>>,
    descendants: Option<Descendants>,
}

const _: () = assert!(
    size_of::<StorageCursor>() <= size_of::<RemoteTrie>() + 512,
    "StorageCursor stays bounded between blocking steps"
);

impl StorageCursor {
    fn open(
        client: &RemoteClient,
        params: StorageParams,
    ) -> Result<Box<Self>, ArchiveStorageMethodErr> {
        let mut items = Vec::with_capacity(params.items.len());
        for StorageQuery { key, query_type } in params.items {
            let key = rpc::parse_hex_param(&key).map_err(ArchiveStorageMethodErr::new)?;
            items.push(StorageQuery { key, query_type });
        }
        let child = match params.child_trie {
            Some(raw) => Some(ChildInfo::new_default_from_vec(
                rpc::parse_hex_param(&raw).map_err(ArchiveStorageMethodErr::new)?,
            )),
            None => None,
        };
        let state = client
            .backend()
            .state_at(params.hash, TrieCacheContext::Untrusted)
            .map_err(ArchiveStorageMethodErr::new)?;
        Ok(Box::new(Self { state, child, items: items.into_iter(), descendants: None }))
    }

    fn read(
        &self,
        key: &[u8],
        query_type: StorageQueryType,
    ) -> Result<Option<StorageResultType>, Box<sp_blockchain::Error>> {
        let child = self.child.as_ref();
        Ok(match query_type {
            StorageQueryType::Value | StorageQueryType::DescendantsValues => {
                rpc::raw_value(&self.state, key, child)?
                    .map(|value| StorageResultType::Value(sc_rpc_spec_v2::hex_string(&value)))
            }
            StorageQueryType::Hash | StorageQueryType::DescendantsHashes => {
                rpc::raw_hash(&self.state, key, child)?
                    .map(|hash| StorageResultType::Hash(sc_rpc_spec_v2::hex_string(&hash.as_ref())))
            }
            StorageQueryType::ClosestDescendantMerkleValue => match child {
                Some(child) => self.state.child_closest_merkle_value(child, key),
                None => self.state.closest_merkle_value(key),
            }
            .map_err(Box::new)?
            .map(|value| {
                StorageResultType::ClosestDescendantMerkleValue(match value {
                    MerkleValue::Node(node) => sc_rpc_spec_v2::hex_string(&node.as_slice()),
                    MerkleValue::Hash(hash) => sc_rpc_spec_v2::hex_string(&hash.as_ref()),
                })
            }),
        })
    }
}

impl Reads for StorageCursor {
    type Event = ArchiveStorageEvent;

    const DONE: Self::Event = ArchiveStorageEvent::StorageDone;

    fn failed(error: ArchiveStorageMethodErr) -> Self::Event {
        ArchiveStorageEvent::StorageError(error)
    }

    fn step(
        &mut self,
        tx: &mpsc::Sender<Self::Event>,
        batch: &mut Vec<Self::Event>,
    ) -> Result<ControlFlow<()>, Box<sp_blockchain::Error>> {
        for _ in 0..rpc::KEYS_PER_STEP {
            if tx.is_closed() {
                return Ok(ControlFlow::Break(()));
            }
            if batch.len() >= rpc::STORAGE_QUERY_BUF {
                break;
            }
            let (StorageQuery { key, query_type }, value) =
                if let Some(scan) = &mut self.descendants {
                    let next = if matches!(scan.query_type, StorageQueryType::DescendantsValues) {
                        let pair = scan.keys.next_pair(&self.state).transpose();
                        pair.map_err(Box::new)?.map(|(key, value)| (key, Some(value)))
                    } else {
                        let key = scan.keys.next_key(&self.state).transpose();
                        key.map_err(Box::new)?.map(|key| (key, None))
                    };
                    let Some((key, value)) = next else {
                        self.descendants = None;
                        continue;
                    };
                    (StorageQuery { key, query_type: scan.query_type }, value)
                } else {
                    let Some(item) = self.items.next() else { return Ok(ControlFlow::Break(())) };
                    if item.query_type.descends() {
                        let keys = rpc::open_iter(&self.state, &item.key, self.child.clone())?;
                        self.descendants = Some(Descendants { keys, query_type: item.query_type });
                        continue;
                    }
                    (item, None)
                };
            let result = match value {
                Some(value) => StorageResultType::Value(sc_rpc_spec_v2::hex_string(&value)),
                None => match self.read(&key, query_type)? {
                    Some(result) => result,
                    None => continue,
                },
            };
            batch.push(ArchiveStorageEvent::Storage(StorageResult {
                key: sc_rpc_spec_v2::hex_string(&key),
                result,
                child_trie_key: self
                    .child
                    .as_ref()
                    .map(|child| sc_rpc_spec_v2::hex_string(&child.storage_key())),
            }));
        }
        Ok(ControlFlow::Continue(()))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use sc_client_api::backend::{BlockImportOperation as _, NewBlockState};
    use sc_rpc_spec_v2::archive::ArchiveApiServer as _;
    use serde_json::{Value, json};
    use shukuzo_core::block::Header;
    use shukuzo_test_utils::wait;

    use super::*;
    use crate::rpc::tests::{self, RemoteFixture};

    /// A block with forty keys below `0xcc` and one in the child trie `c1`.
    pub(crate) fn commit(store: &Arc<shukuzo_store::Store>, parent: &Header) -> H256 {
        let changes: Vec<_> =
            (0..40_u8).map(|index| (vec![0xCC, index], Some(vec![index; 64]))).collect();
        let below = vec![(vec![0x10], Some(vec![0xAA]))];
        let child = ChildInfo::new_default(b"c1");
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            core::iter::once((
                &child,
                below.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            )),
            sp_storage::StateVersion::V1,
        );
        let header = shukuzo_test_support::history::child(parent, root);
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(changes, vec![(b"c1".to_vec(), below)]).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        header.hash()
    }

    async fn events(module: &RpcModule<()>, params: &Value) -> Vec<Value> {
        let request = json!(
            {"jsonrpc": "2.0", "id": 1, "method": "archive_v1_storage", "params": params}
        );
        let (_, mut sent) = module.raw_json_request(&request.to_string(), 1).await.unwrap();
        let mut events = Vec::new();
        while let Some(event) = wait::completed("the next event arrives", sent.recv()).await {
            let event: Value = serde_json::from_str(&event).unwrap();
            events.push(event["params"]["result"].clone());
        }
        events
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn storage_events_match_the_sdk() {
        let (_directory, store, client, fork) = tests::runtime_client_at_fork();
        shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
        let hash = commit(&store, fork.header());
        let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let served = module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
        let genesis = store.chain().genesis_hash();
        let executor = Arc::new(tasks.spawn_handle());
        let mut sdk = sc_rpc_spec_v2::archive::Archive::<
            shukuzo_store::Store,
            shukuzo_core::block::Block,
            _,
        >::new(client, store, genesis, executor)
        .into_rpc();
        let _ = sdk.extensions_mut().insert(sc_rpc_api::DenyUnsafe::No);
        let sdk = sdk.remove_context();

        let query = |key: &str, kind: &str| json!({"key": key, "type": kind});
        let main = [
            query("0xcc01", "value"),
            query("0xcc02", "hash"),
            query("0xcd", "value"),
            query("0xcc", "descendantsValues"),
            query("0xcc", "closestDescendantMerkleValue"),
            query("0xcc", "descendantsHashes"),
        ];
        let below = [
            query("0x10", "value"),
            query("", "descendantsHashes"),
            query("0x10", "closestDescendantMerkleValue"),
        ];
        for (params, count) in [
            (json!([hash, main]), 84),
            (json!({"hash": hash, "items": below, "childTrie": "0x6331"}), 4),
            (json!([H256::repeat_byte(9), main]), 1),
        ] {
            let expected = events(&sdk, &params).await;
            assert_eq!(expected.len(), count);
            assert_eq!(events(&served, &params).await, expected);
        }
        let refused = events(&served, &json!([hash, [query("0xzz", "value")]])).await;
        assert_eq!(refused[0]["event"], "storageError");
    }

    #[test]
    fn slow_readers_hold_no_blocking_thread() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (_directory, store, client, fork) = tests::runtime_client_at_fork();
            shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
            let hash = commit(&store, fork.header());
            let remote = RemoteFixture::new(store, client);
            let handle = tokio::runtime::Handle::current();
            let tasks = sc_service::TaskManager::new(handle, None).unwrap();
            let module = module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
            let items = [json!({"key": "0xcc", "type": "descendantsValues"})];
            let mut readers = Vec::new();
            for _ in 0..4 {
                let request = json!({
                    "jsonrpc": "2.0", "id": 1, "method": "archive_v1_storage",
                    "params": [hash, items]
                });
                let (_, reader) = module.raw_json_request(&request.to_string(), 1).await.unwrap();
                wait::completed("the reader's queue fills", async {
                    while reader.is_empty() {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                readers.push(reader);
            }
            wait::completed("another call reads", crate::blocking::run(|| ())).await.unwrap();
            for reader in &mut readers {
                let mut count = 0;
                while wait::completed("the next event arrives", reader.recv()).await.is_some() {
                    count += 1;
                }
                assert_eq!(count, 41);
            }
        });
    }
}
