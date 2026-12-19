use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::HeaderBackend as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_service::Role;
use shukuzo_test_support::generated::development;
use shukuzo_test_support::{history, runtime};
use sp_api::{ApiError, ProvideRuntimeApi as _};
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::ExtrinsicInclusionMode;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidity, UnknownTransaction,
    ValidTransaction,
};
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;
use sp_transaction_pool::runtime_api::TaggedTransactionQueue as _;
use substrate_prometheus_endpoint::Registry;
use tokio::sync::oneshot;

use crate::pool::Limits;
use crate::pool::tests::transaction;
use crate::pool::validation::{self, At, Completed, Queue, Validation};
use crate::pool::worker::Worker;
use crate::service;

pub(crate) fn valid(
    transaction: Arc<crate::pool::Transaction>,
    at: sp_blockchain::HashAndNumber<shukuzo_core::block::Block>,
    validity: ValidTransaction,
    budget: &Arc<shukuzo_core::memory::Budget>,
) -> Result<Arc<validation::Valid>, sc_transaction_pool_api::error::Error> {
    let bytes = [&validity.requires, &validity.provides]
        .into_iter()
        .map(|tags| {
            tags.capacity() * size_of::<Vec<u8>>() + tags.iter().map(Vec::capacity).sum::<usize>()
        })
        .sum::<usize>();
    let charge = budget
        .charge(validation::COMPLETION_BYTES + bytes)
        .map_err(|_| sc_transaction_pool_api::error::Error::ImmediatelyDropped)?;
    Ok(Arc::new(validation::Valid {
        transaction,
        valid_till: u64::from(at.number).saturating_add(validity.longevity),
        at,
        source: TransactionSource::External,
        validity,
        charge: Arc::new(parking_lot::Mutex::new(charge)),
    }))
}

pub(crate) struct Before {
    entered: oneshot::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

impl Completed {
    fn hash(&self) -> H256 {
        self.0.key.hash
    }

    fn data(&self) -> &Arc<sp_runtime::OpaqueExtrinsic> {
        &self.0.transaction.data
    }

    fn validity(&self) -> TransactionValidity {
        match self.result().as_ref().unwrap() {
            Ok(valid) => Ok(valid.validity.clone()),
            Err(error) => Err(*error),
        }
    }
}

impl Queue {
    pub(crate) fn calls(&self) -> usize {
        self.counts.counted(crate::probe::Site::ValidationCall)
    }

    pub(crate) fn workspace_used(&self) -> usize {
        self.workspace.limit() - self.workspace.remaining()
    }

    pub(crate) fn available_jobs(&self) -> usize {
        self.jobs.available_permits()
    }

    pub(crate) fn available_work(&self) -> usize {
        self.work.available_permits()
    }

    pub(crate) fn hold_validating(
        &self,
    ) -> (oneshot::Receiver<()>, std::sync::mpsc::SyncSender<()>) {
        let (entered, entering) = oneshot::channel();
        let (resume, resumed) = std::sync::mpsc::sync_channel(1);
        self.counts
            .once(crate::probe::Site::Validating, || Before { entered, resume: resumed }.wait());
        (entering, resume)
    }
}

impl Before {
    pub(crate) fn wait(self) {
        assert!(self.entered.send(()).is_ok());
        self.resume.recv_timeout(shukuzo_test_utils::wait::ANSWER).unwrap();
    }
}

pub(crate) struct Node {
    partial: service::Service,
    directory: shukuzo_test_utils::directory::Scratch,
    role: Role,
}

impl Node {
    pub(crate) fn new() -> Self {
        Self::with(&[])
    }

    /// A node whose command line also holds `args`.
    pub(crate) fn with(args: &[&str]) -> Self {
        Self::with_role(args, Role::Full)
    }

    pub(crate) fn with_role(args: &[&str], role: Role) -> Self {
        Self::start(args, role, None)
    }

    pub(crate) fn with_metrics(registry: Registry) -> Self {
        Self::start(&[], Role::Full, Some(registry))
    }

    pub(crate) fn at(&self, hash: H256) -> Arc<At> {
        At::try_new(
            Arc::clone(&self.partial.parts.client),
            Arc::clone(&self.partial.parts.backend),
            &hash,
        )
        .unwrap()
    }

    pub(crate) fn queue(&self) -> Queue {
        let spawn: Arc<dyn SpawnNamed> = Arc::new(self.partial.task_manager.spawn_handle());
        let validators = validation::threads().unwrap();
        Queue::try_new(spawn, validators, 1024, shukuzo_store::SeedableRandomState::fixed())
            .unwrap()
    }

    pub(crate) fn runtime(&self, result: Option<TransactionValidity>, version: u32) -> H256 {
        self.runtime_at(self.partial.parts.backend.chain().genesis().hash(), result, version)
    }

    pub(crate) fn runtime_at(
        &self,
        parent: H256,
        result: Option<TransactionValidity>,
        version: u32,
    ) -> H256 {
        let exports = vec![
            (
                "Core_version",
                runtime::version(
                    "development",
                    version + 1,
                    1,
                    &[("Core", 5), ("Metadata", 1), ("TaggedTransactionQueue", version)],
                )
                .encode(),
            ),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ];
        let code = match result {
            Some(result) => {
                let first = if version == 1 {
                    development::extrinsic(37).encode()[0]
                } else {
                    TransactionSource::External.encode()[0]
                };
                validation_code(&exports, Some(first), &result.encode(), version < 3, &[])
            }
            None => runtime::module(&exports),
        };
        self.code_at(parent, code)
    }

    pub(crate) fn runtime_table(&self, rows: &[(u32, TransactionValidity)]) -> H256 {
        self.runtime_table_at(self.partial.parts.backend.chain().genesis().hash(), rows)
    }

    pub(crate) fn runtime_table_at(
        &self,
        parent: H256,
        rows: &[(u32, TransactionValidity)],
    ) -> H256 {
        self.table(parent, Some(TransactionSource::External), rows)
    }

    /// A child of genesis whose runtime answers for transactions of `source` alone.
    pub(crate) fn runtime_table_for(
        &self,
        source: TransactionSource,
        rows: &[(u32, TransactionValidity)],
    ) -> H256 {
        self.table(self.partial.parts.backend.chain().genesis().hash(), Some(source), rows)
    }

    pub(crate) fn runtime_table_with_block_validation(
        &self,
        rows: &[(u32, TransactionValidity)],
    ) -> H256 {
        self.table(self.partial.parts.backend.chain().genesis().hash(), None, rows)
    }

    pub(crate) fn sdk(
        &self,
        options: sc_transaction_pool::Options,
    ) -> Arc<
        sc_transaction_pool::ForkAwareTxPool<
            sc_transaction_pool::FullChainApi<service::Client, shukuzo_core::block::Block>,
            shukuzo_core::block::Block,
        >,
    > {
        Arc::new(sc_transaction_pool::ForkAwareTxPool::new_full(
            options,
            self.role.is_authority().into(),
            None,
            self.partial.task_manager.spawn_essential_handle(),
            Arc::clone(&self.partial.parts.client),
        ))
    }

    pub(crate) fn sdk_revalidation(
        &self,
    ) -> Arc<
        sc_transaction_pool::ForkAwareTxPool<
            sc_transaction_pool::FullChainApi<service::Client, shukuzo_core::block::Block>,
            shukuzo_core::block::Block,
        >,
    > {
        let spawn = self.partial.task_manager.spawn_essential_handle();
        let api = Arc::new(sc_transaction_pool::FullChainApi::new(
            Arc::clone(&self.partial.parts.client),
            None,
            &spawn,
        ));
        let info = self.partial.parts.client.info();
        let (pool, [notifications, blocking]) = sc_transaction_pool::ForkAwareTxPool::new_test(
            api,
            info.best_hash,
            info.finalized_hash,
            None,
        );
        spawn.spawn("transaction-revalidation", Some("transaction-pool"), notifications);
        spawn.spawn_blocking("transaction-revalidation", Some("transaction-pool"), blocking);
        Arc::new(pool)
    }

    pub(crate) fn pool(&self) -> Arc<service::TransactionPool> {
        Arc::clone(&self.partial.parts.transaction_pool)
    }

    pub(crate) fn pool_with_spawn(
        &self,
        spawn: Arc<dyn SpawnNamed>,
    ) -> Result<(service::TransactionPool, Worker), crate::pool::PoolError> {
        self.pool_within(spawn, Limits::sdk())
    }

    /// A pool within `limits` whose validations `spawn` runs, beside the service's own.
    pub(crate) fn pool_within(
        &self,
        spawn: Arc<dyn SpawnNamed>,
        limits: Limits,
    ) -> Result<(service::TransactionPool, Worker), crate::pool::PoolError> {
        service::TransactionPool::try_new(
            Arc::clone(&self.partial.parts.client),
            Arc::clone(&self.partial.parts.backend),
            spawn,
            None,
            limits,
            self.role,
        )
    }

    pub(crate) fn spawn(&self) -> Arc<dyn SpawnNamed> {
        Arc::new(self.partial.task_manager.spawn_handle())
    }

    pub(crate) fn child(&self, parent: H256) -> H256 {
        self.block(parent, Vec::new())
    }

    /// A best child of `parent` with its state and the given body.
    pub(crate) fn block(&self, parent: H256, body: Vec<sp_runtime::OpaqueExtrinsic>) -> H256 {
        let parent = self.partial.parts.client.header(parent).unwrap().unwrap();
        let store = &self.partial.parts.backend;
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        let (root, transaction) =
            operation.state().unwrap().unwrap().storage_root(core::iter::empty(), StateVersion::V1);
        assert_eq!(root, parent.state_root);
        let header = history::child(&parent, root);
        let hash = header.hash();
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation.set_block_data(header, Some(body), None, None, NewBlockState::Best).unwrap();
        store.commit_operation(operation).unwrap();
        hash
    }

    pub(crate) async fn died(&mut self) -> String {
        tokio::select! {
            biased;
            failed = shukuzo_store::testing::failed(&self.partial.parts.backend) => failed,
            ended = self.partial.task_manager.future() => format!("the validation node ended: {ended:?}"),
        }
    }

    pub(crate) async fn shutdown(self) {
        let Self { partial, directory, role: _ } = self;
        let closing = partial.parts.backend.closed();
        drop(partial);
        shukuzo_test_support::service::closed(move |timeout| closing.wait(timeout)).await;
        drop(directory);
    }

    fn start(args: &[&str], role: Role, registry: Option<Registry>) -> Self {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = development::document();
        let path = directory.path().join("chain.json");
        std::fs::write(&path, &document).unwrap();
        let mut line = vec![
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
        ];
        line.push("--no-prometheus");
        line.extend(args.iter().copied());
        let (_, mut config) = crate::tests::configured(&document, &line);
        config.network.sync_mode = sc_network::config::SyncMode::Full;
        config.role = role;
        config.prometheus_config = registry.map(|registry| sc_service::config::PrometheusConfig {
            port: "127.0.0.1:0".parse().unwrap(),
            registry,
        });
        let (chain, genesis) = service::chain(
            &config,
            shukuzo_store::chain::input::Input::parse(&document).unwrap(),
            Some(&config.data_path.join("executor")),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let (store, _) = service::open(
            &config,
            chain,
            shukuzo_store::pruning::Request::default(),
            service::resources(
                shukuzo_store::sync::testing::observed,
                shukuzo_store::SeedableRandomState::fixed(),
            ),
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap();
        let partial = service::new_partial(&config, store, genesis).unwrap();
        Self { partial, directory, role }
    }

    fn table(
        &self,
        parent: H256,
        source: Option<TransactionSource>,
        rows: &[(u32, TransactionValidity)],
    ) -> H256 {
        let exports = vec![
            (
                "Core_version",
                runtime::version(
                    "development",
                    4,
                    1,
                    &[("Core", 5), ("Metadata", 1), ("TaggedTransactionQueue", 3)],
                )
                .encode(),
            ),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ];
        let invalid: TransactionValidity = Err(InvalidTransaction::Call.into());
        let rows: Vec<_> = rows.iter().map(|(id, validity)| (*id, validity.encode())).collect();
        let first = source.map(|source| source.encode()[0]);
        let code = validation_code(&exports, first, &invalid.encode(), false, &rows);
        self.code_at(parent, code)
    }

    fn code_at(&self, parent: H256, code: Vec<u8>) -> H256 {
        let parent = self.partial.parts.client.header(parent).unwrap().unwrap();
        let store = &self.partial.parts.backend;
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        let (root, transaction) = operation.state().unwrap().unwrap().storage_root(
            [(sp_storage::well_known_keys::CODE, Some(code.as_slice()))].into_iter(),
            StateVersion::V1,
        );
        let header = history::child(&parent, root);
        let hash = header.hash();
        operation.update_db_storage(transaction).unwrap();
        operation
            .update_storage(
                vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code))],
                Vec::new(),
            )
            .unwrap();
        operation
            .set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        hash
    }
}

fn validation_code(
    exports: &[(&str, Vec<u8>)],
    first: Option<u8>,
    answer: &[u8],
    initialized: bool,
    rows: &[(u32, Vec<u8>)],
) -> Vec<u8> {
    let mut data = runtime::Segment::default();
    let key = data.put(b"pool:initialized");
    let value = data.put(&[1]);
    let initialize = data.put(&ExtrinsicInclusionMode::AllExtrinsics.encode());
    let answer = data.put(answer);
    let wrong_source = if rows.is_empty() {
        String::from("unreachable")
    } else {
        format!("(return (i64.const {answer}))")
    };
    let source_check = first.map_or_else(String::new, |first| {
        format!("(if (i32.ne (i32.load8_u (local.get $input)) (i32.const {first})) (then {wrong_source}))")
    });
    let mut cases = String::new();
    for (id, bytes) in rows {
        let packed = data.put(bytes);
        cases.push_str(&format!("(if (i32.eq (i32.load offset=3 (local.get $input)) (i32.const {id})) (then (return (i64.const {packed}))))"));
    }
    let functions = data.exports(exports);
    data.module(
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_exists_version_1" (func $exists (param i64) (result i32)))"#,
        &format!(
            r#"{functions}
        (func (export "Core_initialize_block") (param i32 i32) (result i64)
            (call $set (i64.const {key}) (i64.const {value}))
            i64.const {initialize})
        (func (export "TaggedTransactionQueue_validate_transaction")
              (param $input i32) (param i32) (result i64)
            (if (i32.ne (call $exists (i64.const {key})) (i32.const {initialized}))
                (then unreachable))
            {source_check}
            {cases}
            i64.const {answer})"#,
            initialized = u8::from(initialized),
        ),
    )
}

fn validity() -> TransactionValidity {
    Ok(ValidTransaction {
        priority: 7,
        requires: vec![vec![1]],
        provides: vec![vec![2]],
        longevity: 64,
        propagate: true,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_validation_shares_one_runtime_call_per_source_and_state() {
    let mut node = Node::new();
    let queue = node.queue();
    let transaction = transaction(development::extrinsic(37));
    let genesis = node.partial.parts.client.info().best_hash;
    let at = node.at(genesis);
    let expected = node
        .partial
        .parts
        .client
        .runtime_api()
        .validate_transaction(
            genesis,
            TransactionSource::External,
            transaction.data.as_ref().clone(),
            genesis,
        )
        .unwrap();
    let pending =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    let duplicate =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    assert!(Arc::ptr_eq(&pending, &duplicate));
    let validated =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(pending))
            .await
            .unwrap()
            .unwrap();
    drop(duplicate);
    assert_eq!(queue.jobs.available_permits(), validation::JOBS);
    assert_eq!(queue.work.available_permits(), validation::WORKERS);
    assert_eq!(validated.validity(), expected);
    assert_eq!(validated.hash(), transaction.hash);
    assert_eq!(validated.at(), genesis);
    assert_eq!(validated.source(), TransactionSource::External);
    assert_eq!(
        validated.result().as_ref().unwrap().as_ref().unwrap().source(),
        TransactionSource::External
    );
    assert!(Arc::ptr_eq(validated.data(), &transaction.data));
    for _ in 0..64 {
        let reused = queue
            .validate(&transaction, TransactionSource::External, Arc::clone(&at))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&validated.0, &reused));
    }
    assert_eq!(queue.calls(), 1);
    let local_pending =
        queue.validate(&transaction, TransactionSource::Local, Arc::clone(&at)).await.unwrap();
    let local =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(local_pending))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(local.source(), TransactionSource::Local);
    assert_eq!(
        local.result().as_ref().unwrap().as_ref().unwrap().source(),
        TransactionSource::Local
    );
    assert_eq!(queue.calls(), 2);
    let next = node.runtime(Some(validity()), 3);
    let other_pending =
        queue.validate(&transaction, TransactionSource::External, node.at(next)).await.unwrap();
    let other =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(other_pending))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(other.at(), next);
    assert_eq!(other.validity(), validity());
    assert_eq!(queue.calls(), 3);
    drop((validated, local, other, at, transaction));
    let cache_bytes = queue.cache.lock().charge.bytes();
    assert_ne!(cache_bytes, 0);
    shukuzo_test_utils::wait::eventually(
        "only cache allocations remain charged",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "{} metadata bytes charged; expected {cache_bytes}",
                queue.metadata.limit() - queue.metadata.remaining()
            )
        },
        node.died(),
        async || queue.metadata.limit() - queue.metadata.remaining() == cache_bytes,
    )
    .await;
    let metadata = Arc::clone(&queue.metadata);
    drop(queue);
    assert_eq!(metadata.remaining(), metadata.limit());
    drop(metadata);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validity_results_keep_unknown_invalid_and_success_at_each_api_version() {
    let node = Node::new();
    let queue = node.queue();
    let transaction = transaction(development::extrinsic(37));
    for version in 1..=3 {
        for expected in [
            validity(),
            Err(UnknownTransaction::CannotLookup.into()),
            Err(InvalidTransaction::BadProof.into()),
        ] {
            let hash = node.runtime(Some(expected.clone()), version);
            let api = node.partial.parts.client.runtime_api();
            #[expect(deprecated, reason = "each older API is called without initialization first")]
            let uninitialized = match version {
                1 => api
                    .validate_transaction_before_version_2(hash, transaction.data.as_ref().clone()),
                2 => api.validate_transaction_before_version_3(
                    hash,
                    TransactionSource::External,
                    transaction.data.as_ref().clone(),
                ),
                _ => api.validate_transaction(
                    hash,
                    TransactionSource::External,
                    transaction.data.as_ref().clone(),
                    hash,
                ),
            };
            assert_eq!(uninitialized.is_err(), version < 3);
            let validation = queue
                .validate(&transaction, TransactionSource::External, node.at(hash))
                .await
                .unwrap();
            let result = tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                Validation::wait(validation),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.validity(), expected);
            assert_eq!(result.at(), hash);
        }
    }
    assert_eq!(queue.calls(), 9);
    drop((transaction, queue));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_runtime_completions_can_retry_while_the_old_result_is_retained() {
    let node = Node::new();
    let queue = node.queue();
    let transaction = transaction(development::extrinsic(37));
    let at = node.at(node.runtime(None, 3));
    let first_pending =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    let first =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(first_pending))
            .await
            .unwrap()
            .unwrap();
    assert!(first.result().is_err());
    let second_pending =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    let second =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(second_pending))
            .await
            .unwrap()
            .unwrap();
    assert!(second.result().is_err());
    assert!(!Arc::ptr_eq(&first.0, &second.0));
    assert_eq!(queue.calls(), 2);
    drop((first, second, at, transaction, queue));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_waiter_keeps_running_validation_owned_until_completion() {
    let mut node = Node::new();
    let queue = node.queue();
    let transaction = transaction(development::extrinsic(37));
    let bytes = Arc::clone(transaction.bytes.budget().unwrap());
    let retained = Arc::downgrade(&transaction);
    let at = node.at(node.partial.parts.client.info().best_hash);
    let (entering, resume) = queue.hold_validating();
    let validation =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, entering).await.unwrap().unwrap();
    let held = Arc::downgrade(&validation);
    let cache_bytes = queue.cache.lock().charge.bytes();
    drop((transaction, validation));
    assert!(held.upgrade().is_some());
    assert!(retained.upgrade().is_some());
    assert!(bytes.remaining() < bytes.limit());
    assert_eq!(queue.jobs.available_permits(), validation::JOBS - 1);
    assert_eq!(queue.work.available_permits(), validation::WORKERS - 1);
    assert!(queue.workspace.remaining() < queue.workspace.limit());
    resume.send(()).unwrap();
    shukuzo_test_utils::wait::eventually(
        "validation released its owners",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "jobs {}/{}; workers {}/{}; workspace {}/{}; metadata {}/{}; {} validation references; {} transaction references; input bytes {}/{}",
                queue.jobs.available_permits(),
                validation::JOBS,
                queue.work.available_permits(),
                validation::WORKERS,
                queue.workspace.remaining(),
                queue.workspace.limit(),
                queue.metadata.remaining(),
                queue.metadata.limit(),
                held.strong_count(),
                retained.strong_count(),
                bytes.remaining(),
                bytes.limit(),
            )
        },
        node.died(),
        async || {
            queue.jobs.available_permits() == validation::JOBS
                && queue.work.available_permits() == validation::WORKERS
                && queue.workspace.remaining() == queue.workspace.limit()
                && queue.metadata.remaining() == queue.metadata.limit() - cache_bytes
                && held.upgrade().is_none()
                && retained.upgrade().is_none()
                && bytes.remaining() == bytes.limit()
        },
    )
    .await;
    assert_eq!(queue.calls(), 1);
    assert_eq!(queue.work.available_permits(), validation::WORKERS);
    assert_eq!(queue.workspace.remaining(), queue.workspace.limit());
    assert_eq!(queue.metadata.remaining(), queue.metadata.limit() - cache_bytes);
    drop((at, queue));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_validity_tags_are_accepted_and_charged_while_valid() {
    let mut node = Node::new();
    let queue = node.queue();
    let transaction = transaction(development::extrinsic(37));
    let mut expected = validity().unwrap();
    expected.provides = vec![vec![9; 128 << 10]];
    let at = node.at(node.runtime(Some(Ok(expected.clone())), 3));
    let pending =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    let result = tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(pending))
        .await
        .unwrap()
        .unwrap();
    let Ok(Ok(valid)) = result.result() else {
        panic!("the runtime's validity is kept whatever the size of its tags");
    };
    assert_eq!(valid.validity, expected);
    let tags = [&expected.requires, &expected.provides]
        .into_iter()
        .flatten()
        .map(|tag| size_of::<Vec<u8>>() + tag.len())
        .sum::<usize>();
    assert_eq!(
        queue.metadata.limit() - queue.metadata.remaining(),
        validation::COMPLETION_BYTES + tags + queue.cache.lock().charge.bytes()
    );
    drop(result);
    shukuzo_test_utils::wait::eventually(
        "validation metadata released",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "{} metadata bytes charged",
                queue.metadata.limit() - queue.metadata.remaining()
            )
        },
        node.died(),
        async || {
            queue.metadata.remaining() == queue.metadata.limit() - queue.cache.lock().charge.bytes()
        },
    )
    .await;
    drop((transaction, at, queue));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validity_beyond_the_metadata_budget_is_an_operational_failure_and_releases_its_tag_charge()
{
    let mut node = Node::new();
    let queue = node.queue();
    let transaction = transaction(development::extrinsic(37));
    let mut expected = validity().unwrap();
    expected.provides = vec![vec![9; 128 << 10]];
    let at = node.at(node.runtime(Some(Ok(expected)), 3));
    let held = queue
        .metadata
        .charge(queue.metadata.remaining() - validation::COMPLETION_BYTES - (64 << 10))
        .unwrap();
    let pending =
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    let result = tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(pending))
        .await
        .unwrap()
        .unwrap();
    let Err(ApiError::Application(error)) = result.result() else {
        panic!("decoded tag admission refuses before constructing a validity result");
    };
    assert!(
        matches!(
            error.downcast_ref::<crate::pool::PoolError>(),
            Some(crate::pool::PoolError::Store(_))
        ),
        "{error}"
    );
    assert_eq!(
        queue.metadata.limit() - queue.metadata.remaining(),
        held.bytes() + validation::COMPLETION_BYTES + queue.cache.lock().charge.bytes()
    );
    drop((result, held));
    shukuzo_test_utils::wait::eventually(
        "validation workspace released",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "{} of {} workspace bytes available",
                queue.workspace.remaining(),
                queue.workspace.limit()
            )
        },
        node.died(),
        async || queue.workspace.remaining() == queue.workspace.limit(),
    )
    .await;
    assert_eq!(
        queue.metadata.remaining(),
        queue.metadata.limit() - queue.cache.lock().charge.bytes()
    );
    drop((transaction, at, queue));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_capacity_and_queue_shutdown_preserve_running_owners() {
    let mut node = Node::new();
    let queue = node.queue();
    let at = node.at(node.partial.parts.client.info().best_hash);
    let transactions = (0..=validation::JOBS)
        .map(|value| transaction(development::extrinsic(value as u32)))
        .collect::<Vec<_>>();
    let mut pending = Vec::new();
    let mut resumes = Vec::new();
    for transaction in transactions.iter().take(validation::WORKERS) {
        let (entering, resume) = queue.hold_validating();
        pending.push(
            queue
                .validate(transaction, TransactionSource::External, Arc::clone(&at))
                .await
                .unwrap(),
        );
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, entering).await.unwrap().unwrap();
        resumes.push(resume);
    }
    for transaction in transactions.iter().take(validation::JOBS).skip(validation::WORKERS) {
        pending.push(
            queue
                .validate(transaction, TransactionSource::External, Arc::clone(&at))
                .await
                .unwrap(),
        );
    }
    assert!(matches!(
        queue.try_validate(
            &transactions[validation::JOBS],
            TransactionSource::External,
            Arc::clone(&at)
        ),
        Err(sc_transaction_pool_api::error::Error::ImmediatelyDropped)
    ));
    let duplicate = queue
        .validate(&transactions[0], TransactionSource::External, Arc::clone(&at))
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&pending[0], &duplicate));
    drop(duplicate);
    assert_eq!(queue.cache.lock().values.len(), validation::JOBS);
    assert_eq!(queue.jobs.available_permits(), 0);
    assert_eq!(queue.work.available_permits(), 0);
    let (jobs, work) = (Arc::clone(&queue.jobs), Arc::clone(&queue.work));
    let (metadata, workspace) = (Arc::clone(&queue.metadata), Arc::clone(&queue.workspace));
    let calls = queue.counts.clone();
    drop(queue);
    for validation in pending.drain(validation::WORKERS..) {
        assert!(
            tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(validation))
                .await
                .unwrap()
                .is_err()
        );
    }
    shukuzo_test_utils::wait::eventually(
        "queued validation owners released",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "{} job permits available; {} metadata bytes charged",
                jobs.available_permits(),
                metadata.limit() - metadata.remaining()
            )
        },
        node.died(),
        async || {
            jobs.available_permits() == validation::JOBS - validation::WORKERS
                && metadata.limit() - metadata.remaining()
                    == validation::WORKERS * validation::COMPLETION_BYTES
        },
    )
    .await;
    assert_eq!(work.available_permits(), 0);
    assert!(workspace.remaining() < workspace.limit());
    for resume in resumes {
        resume.send(()).unwrap();
    }
    let mut results = Vec::new();
    for validation in pending {
        results.push(
            tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(validation))
                .await
                .unwrap()
                .unwrap(),
        );
    }
    shukuzo_test_utils::wait::eventually(
        "all validation workers released their permits",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "jobs {}/{}; workers {}/{}",
                jobs.available_permits(),
                validation::JOBS,
                work.available_permits(),
                validation::WORKERS
            )
        },
        node.died(),
        async || {
            jobs.available_permits() == validation::JOBS
                && work.available_permits() == validation::WORKERS
        },
    )
    .await;
    assert_eq!(calls.counted(crate::probe::Site::ValidationCall), validation::WORKERS);
    assert_eq!(work.available_permits(), validation::WORKERS);
    assert_eq!(workspace.remaining(), workspace.limit());
    drop(results);
    shukuzo_test_utils::wait::eventually(
        "completed validation facts released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} of {} metadata bytes available", metadata.remaining(), metadata.limit()),
        node.died(),
        async || metadata.remaining() == metadata.limit(),
    )
    .await;
    drop((transactions, at));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_input_bytes_refuse_work_before_validation_admission() {
    let node = Node::new();
    let spawn: Arc<dyn SpawnNamed> = Arc::new(node.partial.task_manager.spawn_handle());
    let validators = validation::threads().unwrap();
    let queue =
        Queue::try_new(spawn, validators, 0, shukuzo_store::SeedableRandomState::fixed()).unwrap();
    let transaction = transaction(development::extrinsic(37));
    let at = node.at(node.partial.parts.client.info().best_hash);
    assert!(matches!(
        queue.validate(&transaction, TransactionSource::External, Arc::clone(&at)).await,
        Err(sc_transaction_pool_api::error::Error::ImmediatelyDropped)
    ));
    assert_eq!(queue.jobs.available_permits(), validation::JOBS);
    assert_eq!(queue.work.available_permits(), validation::WORKERS);
    assert_eq!(queue.metadata.remaining(), queue.metadata.limit());
    assert_eq!(queue.calls(), 0);
    drop((at, transaction, queue));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_context_allocation_is_independent_of_header_digest_bytes() {
    let node = Node::new();
    let store = &node.partial.parts.backend;
    let parent = store.chain().genesis();
    let mut blocks = Vec::new();
    for length in [1024, 64 << 10, 1 << 20] {
        let mut header = history::child(parent, parent.state_root);
        header.digest.logs.push(sp_runtime::DigestItem::Other(vec![37; length]));
        let hash = header.hash();
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        let (root, transaction) =
            operation.state().unwrap().unwrap().storage_root(core::iter::empty(), StateVersion::V1);
        assert_eq!(root, parent.state_root);
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        store.pin_block(hash).unwrap();
        blocks.push((length, hash));
    }
    let mut counts = Vec::new();
    for (length, hash) in blocks {
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let number = node.partial.parts.client.number(hash).unwrap().unwrap();
        store.pin_block(hash).unwrap();
        let floor = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        store.unpin_block(hash);
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let at = node.at(hash);
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(at.block(), sp_blockchain::HashAndNumber { hash, number });
        counts.push((length, allocated, floor));
        drop(at);
        store.unpin_block(hash);
    }
    assert!(
        counts.iter().all(|(_, allocated, floor)| allocated.allocations == floor.allocations + 1
            && allocated.bytes == floor.bytes + (size_of::<At>() + 2 * size_of::<usize>()) as u64),
        "validation context counts (digest bytes, context, SDK number and pin): {counts:?}"
    );
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submission_waits_for_a_validation_permit_instead_of_dropping() {
    let mut node = Node::new();
    let queue = node.queue();
    let at = node.at(node.runtime(Some(validity()), 3));
    let transactions = (0..=validation::JOBS)
        .map(|value| transaction(development::extrinsic(value as u32)))
        .collect::<Vec<_>>();
    let mut pending = Vec::new();
    let mut resumes = Vec::new();
    for tx in transactions.iter().take(validation::WORKERS) {
        let (entering, resume) = queue.hold_validating();
        pending
            .push(queue.validate(tx, TransactionSource::External, Arc::clone(&at)).await.unwrap());
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, entering).await.unwrap().unwrap();
        resumes.push(resume);
    }
    for tx in transactions.iter().take(validation::JOBS).skip(validation::WORKERS) {
        pending
            .push(queue.validate(tx, TransactionSource::External, Arc::clone(&at)).await.unwrap());
    }
    assert_eq!(queue.available_jobs(), 0);
    let mut waiting = Box::pin(queue.validate(
        &transactions[validation::JOBS],
        TransactionSource::External,
        Arc::clone(&at),
    ));
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(pending.pop());
    let admitted =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, waiting).await.unwrap().unwrap();
    for resume in resumes {
        resume.send(()).unwrap();
    }
    let completed =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(admitted))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(completed.validity(), validity());
    for validation in pending {
        let _ =
            tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(validation))
                .await
                .unwrap()
                .unwrap();
    }
    shukuzo_test_utils::wait::eventually(
        "all validation permits released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("jobs {}; work {}", queue.available_jobs(), queue.available_work()),
        node.died(),
        async || {
            queue.available_jobs() == validation::JOBS
                && queue.available_work() == validation::WORKERS
        },
    )
    .await;
    drop((completed, transactions, at, queue));
    node.shutdown().await;
}

#[cfg(target_os = "linux")]
fn thread_nice() -> Option<i32> {
    Some(rustix::process::getpriority_process(None).unwrap())
}

#[cfg(not(target_os = "linux"))]
fn thread_nice() -> Option<i32> {
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_threads_run_on_dedicated_workers_at_peers_weight() {
    let node = Node::new();
    let queue = node.queue();
    let at = node.at(node.runtime(Some(validity()), 3));
    let tx = transaction(development::extrinsic(37));
    let parent_nice = thread_nice();
    let (observed_tx, observed_rx) = oneshot::channel();
    queue.counts.once(crate::probe::Site::Validating, move || {
        let name = String::from(std::thread::current().name().unwrap_or(""));
        let _ = observed_tx.send((name, thread_nice()));
    });
    let pending = queue.validate(&tx, TransactionSource::External, Arc::clone(&at)).await.unwrap();
    let completed =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, Validation::wait(pending))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(completed.validity(), validity());
    let (name, nice) =
        tokio::time::timeout(shukuzo_test_utils::wait::ANSWER, observed_rx).await.unwrap().unwrap();
    assert!(name.starts_with("shukuzo-val-"), "unexpected validation thread name: {name}");
    if let Some(parent) = parent_nice {
        let expected = parent.saturating_add(10).min(19);
        assert_eq!(nice, Some(expected));
        assert_eq!(thread_nice(), Some(parent));
    }
    drop((completed, tx, at, queue));
    node.shutdown().await;
}
