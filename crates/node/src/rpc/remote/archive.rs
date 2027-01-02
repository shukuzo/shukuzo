//! `archive_v1_storage`, and the stepped reads it shares with `archive_v1_storageDiff`.

use core::ops::ControlFlow;
use std::sync::Arc;

use futures::FutureExt as _;
use jsonrpsee::core::RegisterMethodError;
use jsonrpsee::types::{ErrorObjectOwned, Params, ParamsSequence, SubscriptionId};
use jsonrpsee::{Extensions, PendingSubscriptionSink, RpcModule, SubscriptionCloseResponse};
use sc_client_api::Backend as _;
use sc_client_api::backend::TrieCacheContext;
use sc_service::SpawnTaskHandle;
use serde::{Deserialize, Serialize};
use sp_core::H256;
use sp_state_machine::{Backend as _, StorageIterator as _};
use sp_storage::ChildInfo;
use sp_trie::MerkleValue;
use tokio::sync::oneshot;

use crate::rpc::remote::backend::{RemoteStorageIter, RemoteTrie};
use crate::rpc::remote::chain_head::Operation;
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::server::outlet::{self, Outlet, Place, TooLong};
use crate::rpc::{
    self, ArchiveStorageMethodErr, Hex, RpcError, StorageResultType, concurrency, server,
};

/// The bytes of events that one step of a subscription's reads writes, unless one is longer.
const STEP_BYTES: usize = 64 << 10;

/// The reads whose events one subscriber gets.
pub(crate) trait Reads: Send + Sized + 'static {
    /// Reads at most [`rpc::KEYS_PER_STEP`] keys and writes their events to `page` until one does
    /// not fit, which the next step reads again. Breaks after the last key or once the subscriber
    /// is gone.
    fn step(&mut self, page: &mut Page) -> Result<ControlFlow<()>, Box<sp_blockchain::Error>>;
}

/// The subscriber that the events of some reads go to.
pub(crate) struct Reader {
    method: Box<str>,
    id: SubscriptionId<'static>,
    gone: oneshot::Sender<()>,
}

impl Reader {
    /// The subscriber `id` to the events named `method`, and what it drops when it is gone.
    pub(crate) fn new(
        method: &str,
        id: SubscriptionId<'static>,
    ) -> (Arc<Self>, oneshot::Receiver<()>) {
        let (gone, taken) = oneshot::channel();
        (Arc::new(Self { method: Box::from(method), id, gone }), taken)
    }

    /// Whether nobody takes the events any more.
    pub(crate) fn is_gone(&self) -> bool {
        self.gone.is_closed()
    }
}

/// The events of one step.
pub(crate) struct Page {
    reader: Arc<Reader>,
    place: Place,
    /// The bytes to reserve for the next step.
    next: usize,
}

impl Page {
    pub(crate) fn reader(&self) -> &Reader {
        &self.reader
    }

    /// Writes all of `events`, or none where they do not fit.
    pub(crate) fn write<Event: Serialize>(&mut self, events: &[Event]) -> bool {
        match self.place.write(&self.reader.method, &self.reader.id, events) {
            Ok(()) => true,
            Err(TooLong(bytes)) => {
                self.next = bytes.max(STEP_BYTES);
                false
            }
        }
    }
}

enum Reading<Cursor> {
    Open(Box<Cursor>),
    Ended(Result<(), ArchiveStorageMethodErr>),
}

/// Charges `params`, parses them with `parse`, accepts `pending`, and sends the events of the reads
/// that `open` starts and what `end` writes, until the subscriber is gone.
pub(crate) fn serve<
    Named: for<'params> Deserialize<'params> + Send + 'static,
    Cursor: Reads,
    Parse: FnOnce(&mut ParamsSequence<'_>) -> Result<Named, Box<ErrorObjectOwned>> + Send + 'static,
    Open: FnOnce(Named, &Reader) -> Result<Option<Box<Cursor>>, ArchiveStorageMethodErr> + Send + 'static,
>(
    executor: &SpawnTaskHandle,
    pending: PendingSubscriptionSink,
    ext: &Extensions,
    params: Params<'static>,
    parse: Parse,
    open: Open,
    end: fn(&mut Page, &Result<(), ArchiveStorageMethodErr>) -> bool,
) {
    let admission = admission(ext);
    let outlet = outlet::of(ext);
    let served = async move {
        let bytes = 2 * params.len_bytes();
        let Ok(held) = outlet.root().charge_async_for(server::LASTING, bytes).await else {
            pending.reject(ErrorObjectOwned::from(RpcError::Busy)).await;
            return;
        };
        let named = match rpc::parameters(&params, parse) {
            Ok(named) => named,
            Err(error) => {
                pending.reject(*error).await;
                return;
            }
        };
        drop(params);
        let _held_guard = held;
        let Ok(sink) = pending.accept().await else { return };
        let (reader, _taken) = Reader::new(sink.method_name(), sink.subscription_id());
        tokio::select! {
            () = sink.closed() => (),
            () = run(&outlet, reader, admission.as_ref(), move |reader| open(named, reader), end) => (),
        }
    };
    executor.spawn("substrate-rpc-subscription", Some("rpc"), served.boxed());
}

/// The permits that the reads for the caller of `ext` take in turn.
pub(crate) fn admission(ext: &Extensions) -> Option<concurrency::Subscription> {
    ext.get::<concurrency::Connection>().cloned().map(concurrency::Connection::subscription)
}

/// Runs `read` on the blocking pool under the connection's permits.
pub(crate) async fn admitted<T: Send + 'static, F: FnOnce() -> T + Send + 'static>(
    admission: Option<&concurrency::Subscription>,
    read: F,
) -> Option<T> {
    let permits = match admission {
        Some(admission) => Some(admission.admit().await),
        None => None,
    };
    let result = crate::blocking::run(move || {
        let _permits_guard = permits;
        read()
    });
    // The runtime cancels a read only when it shuts down.
    result.await.ok()
}

/// Sends `reader` the events of the reads that `open` starts and then what `end` writes, which is
/// false where it does not fit. It holds no thread while it waits for the subscriber.
pub(crate) async fn run<
    Cursor: Reads,
    End: Fn(&mut Page, &Result<(), ArchiveStorageMethodErr>) -> bool,
    Open: FnOnce(&Reader) -> Result<Option<Box<Cursor>>, ArchiveStorageMethodErr> + Send + 'static,
>(
    outlet: &Arc<Outlet>,
    reader: Arc<Reader>,
    admission: Option<&concurrency::Subscription>,
    open: Open,
    end: End,
) {
    let named = Arc::clone(&reader);
    let mut reading = match admitted(admission, move || open(&named)).await {
        Some(Ok(Some(cursor))) => Reading::Open(cursor),
        Some(Err(error)) => Reading::Ended(Err(error)),
        Some(Ok(None)) | None => return,
    };
    let mut bytes = STEP_BYTES;
    // Bound: each step advances the reads or makes room for the event that did not fit.
    loop {
        // A value takes half the bytes of its digits while it is written.
        let Some(place) = outlet.reserve(bytes, bytes / 2).await else { return };
        let mut page = Page { reader: Arc::clone(&reader), place, next: STEP_BYTES };
        if let Reading::Open(mut cursor) = reading {
            let step = admitted(admission, move || (cursor.step(&mut page), cursor, page));
            let Some((stepped, advanced, written)) = step.await else { return };
            page = written;
            reading = match stepped {
                Ok(ControlFlow::Continue(())) => Reading::Open(advanced),
                Ok(ControlFlow::Break(())) => Reading::Ended(Ok(())),
                Err(error) => Reading::Ended(Err(ArchiveStorageMethodErr::new(error))),
            };
        }
        let ended = match &reading {
            Reading::Open(_) => false,
            Reading::Ended(result) => end(&mut page, result),
        };
        bytes = page.next;
        if !page.place.send() || ended {
            return;
        }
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
pub(crate) struct StorageParams {
    hash: H256,
    items: Vec<StorageQuery<String>>,
    #[serde(alias = "childTrie")]
    child_trie: Option<String>,
}

impl StorageParams {
    pub(crate) fn positional(
        sequence: &mut ParamsSequence<'_>,
    ) -> Result<Self, Box<ErrorObjectOwned>> {
        Ok(Self {
            hash: sequence.next().map_err(Box::new)?,
            items: sequence.next().map_err(Box::new)?,
            child_trie: sequence.optional_next().map_err(Box::new)?,
        })
    }
}

/// The SDK's `ArchiveStorageEvent` (`events.rs:110-121`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(tag = "event")]
enum ArchiveStorageEvent<'read> {
    Storage(StorageResult<'read>),
    StorageError(&'read ArchiveStorageMethodErr),
    StorageDone,
}

impl ArchiveStorageEvent<'_> {
    fn end(page: &mut Page, result: &Result<(), ArchiveStorageMethodErr>) -> bool {
        page.write(&[match result {
            Ok(()) => ArchiveStorageEvent::StorageDone,
            Err(error) => ArchiveStorageEvent::StorageError(error),
        }])
    }
}

/// The SDK's `StorageResult` (`events.rs:72-85`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StorageResult<'read> {
    key: Hex<&'read [u8]>,
    #[serde(flatten)]
    result: StorageResultType,
    #[serde(skip_serializing_if = "Option::is_none")]
    child_trie_key: Option<Hex<&'read [u8]>>,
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
            let client = Arc::clone(&client);
            serve(
                &executor,
                pending,
                ext,
                params.into_owned(),
                StorageParams::positional,
                move |named, _| StorageCursor::open(&client, named, None).map(Some),
                ArchiveStorageEvent::end,
            );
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

pub(crate) struct StorageCursor {
    /// What it reads for where that is not a subscription of its own.
    operation: Option<Operation>,
    state: RemoteTrie,
    child: Option<ChildInfo>,
    items: std::vec::IntoIter<StorageQuery<Vec<u8>>>,
    descendants: Option<Descendants>,
    /// A read whose event had no place.
    again: Option<StorageQuery<Vec<u8>>>,
}

const _: () = assert!(
    size_of::<StorageCursor>() <= size_of::<RemoteTrie>() + 512,
    "StorageCursor stays bounded between blocking steps"
);

impl StorageCursor {
    pub(crate) fn open(
        client: &RemoteClient,
        params: StorageParams,
        operation: Option<Operation>,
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
        Ok(Box::new(Self {
            operation,
            state,
            child,
            items: items.into_iter(),
            descendants: None,
            again: None,
        }))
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
                    .map(|value| StorageResultType::Value(Hex(value)))
            }
            StorageQueryType::Hash | StorageQueryType::DescendantsHashes => {
                rpc::raw_hash(&self.state, key, child)?.map(StorageResultType::Hash)
            }
            StorageQueryType::ClosestDescendantMerkleValue => match child {
                Some(child) => self.state.child_closest_merkle_value(child, key),
                None => self.state.closest_merkle_value(key),
            }
            .map_err(Box::new)?
            .map(|value| {
                StorageResultType::ClosestDescendantMerkleValue(Hex(match value {
                    MerkleValue::Node(node) => node,
                    MerkleValue::Hash(hash) => Vec::from(hash.0),
                }))
            }),
        })
    }
}

impl Reads for StorageCursor {
    fn step(&mut self, page: &mut Page) -> Result<ControlFlow<()>, Box<sp_blockchain::Error>> {
        if self.operation.as_ref().is_some_and(Operation::is_stopped) {
            return Ok(ControlFlow::Break(()));
        }
        for _ in 0..rpc::KEYS_PER_STEP {
            if page.reader().is_gone() {
                return Ok(ControlFlow::Break(()));
            }
            let (query, value) = if let Some(query) = self.again.take() {
                (query, None)
            } else if let Some(scan) = &mut self.descendants {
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
                Some(value) => StorageResultType::Value(Hex(value)),
                None => match self.read(&query.key, query.query_type)? {
                    Some(result) => result,
                    None => continue,
                },
            };
            let result = StorageResult {
                key: Hex(&query.key),
                result,
                child_trie_key: self.child.as_ref().map(|child| Hex(child.storage_key())),
            };
            let written = match &self.operation {
                Some(operation) => operation.write(page, result),
                None => page.write(&[ArchiveStorageEvent::Storage(result)]),
            };
            if !written {
                self.again = Some(query);
                break;
            }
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

    /// A block with an extrinsic, forty keys below `0xcc`, a long value and one key in the child
    /// trie `c1`.
    pub(crate) fn commit(store: &Arc<shukuzo_store::Store>, parent: &Header) -> H256 {
        let mut changes: Vec<_> =
            (0..40_u8).map(|index| (vec![0xCC, index], Some(vec![index; 64]))).collect();
        changes.push((vec![0xCE], Some(vec![7; STEP_BYTES])));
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
        let extrinsic = sp_runtime::OpaqueExtrinsic::from_bytes(&[8, 1, 2]).unwrap();
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(changes, vec![(b"c1".to_vec(), below)]).unwrap();
        operation
            .set_block_data(header.clone(), Some(vec![extrinsic]), None, None, NewBlockState::Final)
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
        let mut served = module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
        outlet::tests::serve(&mut served, "archive_v1_storage");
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
            query("0xce", "value"),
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
            (json!([hash, main]), 85),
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
            let mut module = module(Arc::clone(&remote.client), tasks.spawn_handle()).unwrap();
            outlet::tests::serve(&mut module, "archive_v1_storage");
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
