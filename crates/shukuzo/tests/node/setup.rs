use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_flight::FlightDescriptor;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _};
use frame_metadata::v14;
use futures::TryStreamExt as _;
use prost::Message as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_node::service;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_test_support::{generated, history, justification, runtime, spec};
use sp_core::Pair as _;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::{LayoutV0, PrefixedMemoryDB};
use substrate_prometheus_endpoint::Registry;
use substrate_prometheus_endpoint::prometheus::proto::Metric;

pub(crate) fn chain(document: &[u8], blocks_per_file: u32) -> Request {
    Request::try_new(
        document,
        &runtime::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
        None,
    )
    .unwrap()
    .0
}

pub(crate) fn store(path: &Path, document: &[u8], blocks_per_file: u32) -> Arc<Store> {
    store_chain(path, chain(document, blocks_per_file))
}

pub(crate) fn store_chain(path: &Path, chain: Request) -> Arc<Store> {
    fs::create_dir_all(Path::new(path).parent().unwrap()).unwrap();
    shukuzo_store::testing::open(path, chain, None, shukuzo_store::sync::testing::observed)
}

/// `base`'s store directory, sc-cli's configuration directory of `document`'s chain id under it.
pub(crate) fn store_directory(base: &Path, document: &[u8]) -> PathBuf {
    let document: serde_json::Value = serde_json::from_slice(document).unwrap();
    base.join("chains").join(document["id"].as_str().unwrap()).join("store")
}

pub(crate) fn store_files(root: &Path, directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files.extend(store_files(root, &entry.path()));
        } else {
            files.push((
                entry.path().strip_prefix(root).unwrap().to_owned(),
                fs::read(entry.path()).unwrap(),
            ));
        }
    }
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

pub(crate) fn copy_store(path: &Path, files: &[(PathBuf, Vec<u8>)]) {
    for (name, bytes) in files {
        let file = path.join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, bytes).unwrap();
    }
}

/// A generated chain's specification and authenticated headers.
pub(crate) struct Generated {
    pub document: Vec<u8>,
    pub headers: Vec<Header>,
}

fn value(first: u32, number: u32) -> Vec<u8> {
    parity_scale_codec::Encode::encode(&((number - (first - 1)) * 10))
}

/// Generated headers and chain input, each block a hard fork.
pub(crate) fn blocks(first: u32, last: u32) -> Generated {
    let metadata = runtime::storage_metadata(
        ("Public", 0),
        "Physical",
        "Item",
        v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
    let top = [
        (sp_storage::well_known_keys::CODE.to_vec(), runtime::metadata_code(1, 0, metadata)),
        (prefix.to_vec(), value(first, first)),
    ];
    let mut document =
        spec::document("generated", top, &[spec::fork(0, (sp_core::H256::zero(), first))]);
    let (initial, storage) = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        shukuzo_core::merkle::EMPTY_TRIE_ROOT,
        storage.top.iter().map(|(key, value)| (key.as_slice(), Some(value.as_slice()))),
        None,
        None,
    )
    .unwrap();
    assert_eq!(root, initial.genesis().state_root);
    // reason: the bootstrap reads `:code` at its parent post-state.
    let parent = history::header(first - 1, initial.genesis().hash(), root);
    let mut roots = vec![root];
    for number in first + 1..=last {
        let value = value(first, number);
        let previous = *roots.last().unwrap();
        let root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
            &mut memory,
            previous,
            [(prefix.as_slice(), Some(value.as_slice()))],
            None,
            None,
        )
        .unwrap();
        roots.push(root);
    }
    let headers = history::chain(first, parent.hash(), roots);
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| {
            // reason: the authority from `SEED` signs each fork's justification in a warp proof.
            let mut fork = spec::fork(index as u64, (header.hash(), header.number));
            fork.authorities = vec![(
                sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public().into(),
                1,
            )];
            fork
        })
        .collect();
    spec::extension(&mut document, &forks);
    Generated { document: serde_json::to_vec(&document).unwrap(), headers }
}

/// Generated history built at `path` through verified commits with `open`'s pruning, reopened.
pub(crate) fn native<F: Fn(&Path, &[u8]) -> Arc<Store>>(
    path: &Path,
    first: u32,
    last: u32,
    open: F,
) -> (Arc<Store>, Generated) {
    let generated = blocks(first, last);
    {
        let store = open(path, &generated.document);
        let (_, storage) = Request::try_new(
            &generated.document,
            store.chain().executor(),
            Some(core::num::NonZeroU32::new(store.chain().blocks_per_file()).unwrap()),
            None,
        )
        .unwrap();
        assert!(storage.children_default.is_empty());
        let mut authorities = store.authority_set();
        let finalized = authorities.advance(&generated.headers[..1], None).unwrap().unwrap();
        let rows = storage.top.into_iter().map(|(key, value)| shukuzo_store::Row {
            child: None,
            key,
            value: StorageBytes::inline(value),
        });
        shukuzo_store::testing::bootstrap(&store, rows, &finalized);
        store.close_all().unwrap();
        let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
        let mut state =
            BTreeMap::from([(prefix.to_vec(), value(first, generated.headers[0].number))]);
        for header in &generated.headers[1..] {
            let mut next = state.clone();
            let _ = next.insert(prefix.to_vec(), value(generated.headers[0].number, header.number));
            let changes = history::changes(&state, &next);
            let finalized =
                authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap();
            {
                let _import = store.import_lock().write();
                store
                    .commit(
                        shukuzo_store::Materialized::received(
                            &store.state().unwrap(),
                            header.clone(),
                            changes,
                            Vec::new(),
                        )
                        .unwrap(),
                        history::empty_body(),
                        finalized.justification(),
                    )
                    .unwrap();
            }
            store.close_all().unwrap();
            state = next;
        }
        let last = generated.headers.last().unwrap();
        assert_eq!(store.head(), Some((last.number, last.hash())));
        assert!(store.boundary().unwrap().is_none());
    }
    (open(path, &generated.document), generated)
}

/// A real Flight SQL server backed by a forked `shukuzo` worker pool for node integration tests.
pub(crate) struct SqlServer {
    serving: (shukuzo_sql::flight::Server, shukuzo_flight::flight::LocalFlight),
    supervisor: tokio::task::JoinHandle<()>,
}

impl SqlServer {
    pub(crate) async fn start(
        store: Arc<Store>,
        metrics: Option<shukuzo_sql::flight::Metrics>,
    ) -> Self {
        let cpus = core::num::NonZero::new(2).unwrap();
        let limits = shukuzo_workers::pool::Limits {
            query_memory: 1 << 30,
            query_bytes: shukuzo_sql::flight::QUERY_BYTES,
            stack_bytes: shukuzo_sql::flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 1,
        };
        let key = shukuzo_sql::flight::declaration_key(&store).unwrap();
        let (pool, supervisor) = shukuzo_workers::pool::channel(&limits, key).unwrap();
        let supervisor = supervisor.with_binary(PathBuf::from(env!("CARGO_BIN_EXE_shukuzo")));
        let gate = shukuzo_sql::boundary::ReadGate::new(cpus);
        let handle = tokio::runtime::Handle::current();
        let loader = shukuzo_sql::flight::DeclarationLoader::new(
            Arc::clone(&store),
            gate.clone(),
            handle.clone(),
        );
        let (_, running) = supervisor.start(|key| loader.load(key)).await.unwrap();
        let supervisor = tokio::spawn(async move {
            let mut stderr = std::io::stderr();
            let _ = running.run(|key| loader.load(key), |_| {}, &mut stderr).await;
        });
        let serving = shukuzo_flight::flight::loopback_server(
            store,
            pool,
            gate,
            handle,
            limits.max_workers().unwrap_or(4),
            metrics,
        );
        Self { serving, supervisor }
    }

    pub(crate) fn server(&self) -> shukuzo_sql::flight::Server {
        self.serving.0.clone()
    }

    pub(crate) async fn open_stream(
        &self,
        at: Option<&sp_runtime::generic::BlockId<shukuzo_core::block::Block>>,
        sql: &str,
    ) -> Result<
        futures::stream::BoxStream<'static, Result<arrow_flight::FlightData, tonic::Status>>,
        tonic::Status,
    > {
        let descriptor = FlightDescriptor::new_cmd(
            CommandStatementQuery { query: sql.to_owned(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        );
        let mut request = tonic::Request::new(descriptor);
        if let Some(at) = at {
            let header = match at {
                sp_runtime::generic::BlockId::Number(number) => format!("{number}"),
                sp_runtime::generic::BlockId::Hash(hash) => format!("{hash:#x}"),
            };
            let _ = request.metadata_mut().insert("shukuzo-at", header.parse().unwrap());
        }
        let server = self.server();
        let info = server.get_flight_info(request).await?.into_inner();
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let stream = server.do_get(tonic::Request::new(ticket)).await?.into_inner();
        Ok(stream)
    }

    pub(crate) async fn execute(
        &self,
        at: Option<&sp_runtime::generic::BlockId<shukuzo_core::block::Block>>,
        sql: &str,
    ) -> Result<(arrow::datatypes::SchemaRef, Vec<arrow::array::RecordBatch>), tonic::Status> {
        let stream = self.open_stream(at, sql).await?;
        let mut decoder = FlightDataDecoder::new(
            stream.map_err(|status| arrow_flight::error::FlightError::Tonic(Box::new(status))),
        );
        let mut schema = None;
        let mut batches = Vec::new();
        loop {
            match decoder.try_next().await {
                Ok(Some(item)) => match item.payload {
                    DecodedPayload::Schema(found) => schema = Some(found),
                    DecodedPayload::RecordBatch(batch) => batches.push(batch),
                    DecodedPayload::None => {}
                },
                Ok(None) => break,
                Err(error) => {
                    let status = tonic::Status::from(error);
                    if status.code() == tonic::Code::Ok {
                        break;
                    }
                    return Err(status);
                }
            }
        }
        Ok((schema.expect("Flight stream yields a schema"), batches))
    }
}

impl Drop for SqlServer {
    fn drop(&mut self) {
        self.supervisor.abort();
    }
}

/// An empty store at `path` over the chain `document` declares and the node's service over it,
/// opened as the binary opens them under its configuration from `args`.
pub(crate) fn service(
    path: &Path,
    document: &[u8],
    args: &[&str],
) -> (sc_service::Configuration, service::Service) {
    let (config, command) = crate::node::configuration(document, path, args, 32);
    let (store, genesis) = crate::node::store(&config, &command, document).unwrap();
    let service = service::new_partial(&config, store, genesis).unwrap();
    (config, service)
}

pub(crate) async fn close(partial: service::Service) {
    let service::Service { task_manager, parts } = partial;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
}

pub(crate) fn full(path: &Path, document: &[u8]) -> (Arc<Store>, service::Service) {
    let (_, partial) = service(path, document, &["--sync=full"]);
    (Arc::clone(&partial.parts.backend), partial)
}

/// A warp proof fragment for `head`, signed by the generated test authority in set 0, round 1.
pub(crate) fn warp_fragment(head: &Header) -> shukuzo_store::finality::WarpSyncFragment {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    shukuzo_store::finality::WarpSyncFragment {
        header: head.clone(),
        justification: justification::justification(head, &[key], 1, 0),
    }
}

/// Installs `fragments` and `head`'s finalized warp state into `store`, returning the computed
/// state root.
pub(crate) fn warp_state(
    store: &Store,
    fragments: &[shukuzo_store::finality::WarpSyncFragment],
    head: &Header,
    storage: sp_storage::Storage,
    body: Vec<sp_runtime::OpaqueExtrinsic>,
    justifications: Option<sp_runtime::Justifications>,
) -> sp_core::H256 {
    store.warp(fragments).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let root = operation.reset_storage(storage, sp_storage::StateVersion::V1).unwrap();
    operation
        .set_block_data(head.clone(), Some(body), None, justifications, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    root
}

/// Every Prometheus metric sample recorded under family `name`.
pub(crate) fn metric_samples(registry: &Registry, name: &str) -> Vec<Metric> {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == name)
        .flat_map(|family| family.get_metric().to_vec())
        .collect()
}

/// The total histogram sample count of family `name` across samples matching `selected`.
pub(crate) fn histogram_count(
    registry: &Registry,
    name: &str,
    selected: impl Fn(&Metric) -> bool,
) -> u64 {
    metric_samples(registry, name)
        .iter()
        .filter(|metric| selected(metric))
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}
