//! The product's operations timed through the SDK's Prometheus registry.
//!
//! The registry is the one the node's configuration holds (`Configuration::prometheus_registry`),
//! registered as `sc-consensus` registers its import queue's (`consensus/common/src/metrics.rs`):
//! one histogram per operation, named by it, each observation one operation's seconds from one
//! start to one end. The store's writes are counted where its files are written and synchronized.
//! Occupancy is sampled as each gather reads it; a reader derives per-block rates from these and
//! the block heights.

use core::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Weak};

use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::prometheus::core::{Collector, Desc};
use substrate_prometheus_endpoint::prometheus::proto::MetricFamily;
use substrate_prometheus_endpoint::{
    Counter, CounterVec, Gauge, Histogram, HistogramOpts, HistogramVec, Opts, PrometheusError,
    Registry, U64, exponential_buckets, register,
};

/// Copied chain and history facts from one tree guard and one committed publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// The SDK chain information at capture.
    pub info: sp_blockchain::Info<shukuzo_core::block::Block>,
    /// The captured publication's commit identifier.
    pub commit: u64,
    /// The committed history window, including the SDK pin floor at capture.
    pub window: crate::store::gap::Window,
    /// The first block whose state the captured publication serves, if any.
    pub first_state: Option<u32>,
    /// The first block whose state is kept in full.
    pub first_complete_block: Option<u32>,
    /// The lowest authenticated block, without reading its header.
    pub lowest_block: Option<u32>,
    /// The block through which finalized changes have drained into kept segments.
    pub drained: u32,
    /// The block through which closing has applied flat rows.
    pub applied: u32,
    /// The store's hold on import, none while import admits blocks.
    pub held: Option<crate::ImportHold>,
    /// The states the history keeps, none before the store's first finalized head.
    pub history: Option<History>,
}

/// The blocks whose states the history keeps, and the first of them it does not hold yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct History {
    /// The first block of the pruning window, genesis where every state is kept.
    pub from: u32,
    /// The committed head.
    pub to: u32,
    /// The first block from `from` whose state is not held, none when the history is complete.
    pub gap: Option<u32>,
}

impl Status {
    /// Captures only copied facts, without opening files or retaining store resources.
    pub fn capture(store: &crate::Store) -> Self {
        Self::capture_with(store, || {})
    }

    /// Captures as `capture` does, and runs `loaded` once the publication is loaded and before
    /// any field is copied from it.
    fn capture_with(store: &crate::Store, loaded: impl FnOnce()) -> Self {
        let tree = store.tree().read();
        let published = store.core().published.load();
        loaded();
        Self {
            info: store.info_in(&tree, &published),
            commit: published.commit,
            window: published.published.window(store),
            first_state: published.published.committed.and_then(|head| {
                published.published.states(head.number()).map(|range| *range.start())
            }),
            first_complete_block: published.published.complete,
            lowest_block: published.published.lowest,
            drained: published.published.drained(),
            applied: published.published.view.applied,
            held: store.holding().watch().borrow().clone(),
            history: crate::prune::committed(&published.published, store.pruning().states).map(
                |kept| History {
                    from: *kept.start(),
                    to: *kept.end(),
                    gap: crate::availability::unkept_in(
                        published.published.states(*kept.end()).as_slice(),
                        &kept,
                    ),
                },
            ),
        }
    }
}

/// Bucket bounds in seconds, 1 us to 1,074 s in powers of four, so a state read and a migration
/// block's execution each fall inside the bounds.
fn options(name: &str, help: &str) -> Result<HistogramOpts, PrometheusError> {
    Ok(HistogramOpts::new(name, help).buckets(exponential_buckets(1e-6, 4.0, 16)?))
}

/// The histogram `name` in `registry`, in seconds.
pub fn histogram(
    registry: &Registry,
    name: &str,
    help: &str,
) -> Result<Histogram, PrometheusError> {
    register(Histogram::with_opts(options(name, help)?)?, registry)
}

/// The histogram `name`, in seconds, for the store to register once its open succeeds.
fn unregistered(name: &str, help: &str) -> Result<Histogram, PrometheusError> {
    Histogram::with_opts(options(name, help)?)
}

/// The histograms `name` in `registry`, in seconds, one per value of `label`.
pub fn histograms(
    registry: &Registry,
    name: &str,
    help: &str,
    label: &str,
) -> Result<HistogramVec, PrometheusError> {
    register(HistogramVec::new(options(name, help)?, &[label])?, registry)
}

const TIMING_DISABLED: u8 = 0;
const TIMING_EVERY: u8 = 1;
const TIMING_ONCE_PENDING: u8 = 2;
const TIMING_ONCE_DONE: u8 = 3;

/// Per-state read timer mode: every read for untrusted/RPC states, one sampled read per block for
/// trusted block execution, or disabled when no registry is attached.
pub(crate) struct ReadTiming {
    histogram: Option<Histogram>,
    #[expect(
        clippy::disallowed_types,
        reason = "BlockTrie is Sync and tracks whether a trusted block already sampled one read"
    )]
    mode: AtomicU8,
}

impl ReadTiming {
    pub(crate) fn new(histogram: Option<Histogram>) -> Self {
        let mode = match histogram {
            Some(_) => TIMING_EVERY,
            None => TIMING_DISABLED,
        };
        #[expect(
            clippy::disallowed_types,
            reason = "BlockTrie is Sync and tracks whether a trusted block already sampled one read"
        )]
        let mode = AtomicU8::new(mode);
        Self { histogram, mode }
    }

    /// Switches an enabled timer to record one sampled read for this state rather than every read.
    pub(crate) fn sample_per_block(&self) {
        if self.histogram.is_some() {
            // reason: called once on the single owner before execution reads begin; the mode flag
            // governs no other memory.
            self.mode.store(TIMING_ONCE_PENDING, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn start(&self) -> Option<HistogramTimer> {
        // reason: the mode flag synchronizes no other memory; each trusted block needs at most one
        // timing sample.
        match self.mode.load(Ordering::Relaxed) {
            TIMING_EVERY => self.histogram.as_ref().map(Histogram::start_timer),
            TIMING_ONCE_PENDING => {
                // reason: at most one thread wins the single sample per block; no other memory
                // depends on the transition.
                if self
                    .mode
                    .compare_exchange(
                        TIMING_ONCE_PENDING,
                        TIMING_ONCE_DONE,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    self.histogram.as_ref().map(Histogram::start_timer)
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

/// The store's operations, timed from before its open's first phase and registered once the open
/// succeeds; a store opened without a registry holds none and times nothing.
pub(crate) struct Metrics {
    pub execution: Histogram,
    pub commit: Histogram,
    pub finality: Histogram,
    pub closing: Histogram,
    pub backfill: Histogram,
    pub gap: Histogram,
    pub head: Histogram,
    pub historical: Histogram,
    pub recovery: Histogram,
    pub prune: Histogram,
    pub reads: HistogramVec,
}

impl Metrics {
    /// Builds the unregistered histograms; building one fails when its name or help is refused.
    pub(crate) fn build() -> Result<Self, PrometheusError> {
        let reads = HistogramVec::new(
            options(
                "shukuzo_state_read_seconds",
                "Time of each value read from a block's state, at the finalized head or above it, or at a historical block the store keeps",
            )?,
            &["block"],
        )?;
        Ok(Self {
            execution: unregistered(
                "shukuzo_block_execution_seconds",
                "Time of each Trusted state the client executes a block over, from `state_at` to its drop: the block's execution, then the root of its changes",
            )?,
            commit: unregistered(
                "shukuzo_block_commit_seconds",
                "Time of each committed block import operation or archive block",
            )?,
            finality: unregistered(
                "shukuzo_block_finality_seconds",
                "Time of each committed operation finalizing blocks the store holds",
            )?,
            closing: unregistered(
                "shukuzo_closing_seconds",
                "Time of each closing of a file range or snapshot",
            )?,
            backfill: unregistered(
                "shukuzo_backfill_range_seconds",
                "Time of each backfilled file range's closing",
            )?,
            gap: unregistered(
                "shukuzo_gap_batch_seconds",
                "Time of each committed batch of authenticated gap blocks",
            )?,
            head: reads.with_label_values(&["head"]),
            historical: reads.with_label_values(&["historical"]),
            recovery: phase("recovery")?,
            prune: phase("prune")?,
            reads,
        })
    }

    /// Exports the histograms through `registry`, with every observation since they began.
    // claim(recursion-budget): the calls below name the free function `register`, not this method.
    pub(crate) fn register(&self, registry: &Registry) -> Result<(), PrometheusError> {
        let Self {
            execution,
            commit,
            finality,
            closing,
            backfill,
            gap,
            head: _,
            historical: _,
            recovery,
            prune,
            reads,
        } = self;
        let _ = register(reads.clone(), registry)?;
        for histogram in [execution, commit, finality, closing, backfill, gap, recovery, prune] {
            let _ = register(histogram.clone(), registry)?;
        }
        Ok(())
    }
}

/// The gauge of kept and spilled files whose identity holds an open descriptor, which each
/// identity raises when its first read opens the file and lowers when it drops.
pub(crate) fn open_files() -> Result<Gauge<U64>, PrometheusError> {
    Gauge::new(
        "shukuzo_open_files",
        "History files the store holds a descriptor for, one per file whatever its readers",
    )
}

/// The counter of held imports' waits for the drain, one for each check that found the backlog full.
pub(crate) fn import_waits() -> Result<Counter<U64>, PrometheusError> {
    Counter::new(
        "shukuzo_import_waits_total",
        "Checks at which a held import found the backlog full and waited for the drain",
    )
}

/// Registers `open`, the store's open history files, beside the open-file limit the process runs
/// under, which bounds them with every other descriptor of the node.
pub(crate) fn descriptors(registry: &Registry, open: &Gauge<U64>) -> Result<(), PrometheusError> {
    let limit = Gauge::<U64>::new(
        "shukuzo_open_files_limit",
        "The process's open-file limit, which history files share with every other descriptor",
    )?;
    if let Some(current) = rustix::process::getrlimit(rustix::process::Resource::Nofile).current {
        limit.set(current);
    }
    let _ = register(open.clone(), registry)?;
    let _ = register(limit, registry)?;
    Ok(())
}

/// The store's writes to stable storage: how the writer of each file synchronizes it, and the
/// counts of what it writes or synchronizes: redb's pages to the database through `FileBackend`,
/// each history file's bytes through `close::persist`, and each directory synchronization naming
/// or removing files. The counts begin before the store's first write and are registered once its
/// open succeeds.
#[derive(Debug, Clone)]
pub(crate) struct Writes {
    /// How every file and directory of the store is synchronized, as the opener gave it.
    pub effects: crate::sync::Effects,
    pub reads: CounterVec<U64>,
    pub bytes: CounterVec<U64>,
    pub syncs: CounterVec<U64>,
    pub commits: CounterVec<U64>,
    pub flushes: HistogramVec,
    pub flushed: Counter<U64>,
    pub unflushed: Counter<U64>,
    pub flush: Histogram,
    pub database_reads: Counter<U64>,
    pub database_bytes: Counter<U64>,
    pub database_syncs: Counter<U64>,
    pub history_bytes: Counter<U64>,
    pub history_syncs: Counter<U64>,
    pub slot_bytes: Counter<U64>,
    pub slot_syncs: Counter<U64>,
    pub directory_syncs: Counter<U64>,
}

impl Writes {
    /// Builds the unregistered counter families of writes synchronized through `sync`; building
    /// one fails when its name or help is refused.
    #[expect(
        clippy::inconsistent_struct_constructor,
        reason = "the series are labelled from the families before the literal moves the families into their fields"
    )]
    pub(crate) fn build(effects: crate::sync::Effects) -> Result<Self, PrometheusError> {
        let reads = CounterVec::new(
            Opts::new("shukuzo_read_bytes_total", "Bytes read from redb files, by file"),
            &["file"],
        )?;
        let bytes = CounterVec::new(
            Opts::new(
                "shukuzo_written_bytes_total",
                "Logical bytes [B] the store writes, by file: redb's page writes to its database, slot writes and each history file's bytes as it is synchronized",
            ),
            &["file"],
        )?;
        let syncs = CounterVec::new(
            Opts::new(
                "shukuzo_syncs_total",
                "Synchronizations to stable storage, by file: the database, the slot file, each history file, and each directory naming or removing files",
            ),
            &["file"],
        )?;
        let commits = CounterVec::new(
            Opts::new("shukuzo_commits_total", "Completed store data commits, by file and flush"),
            &["file", "flush"],
        )?;
        let flushes = HistogramVec::new(
            options("shukuzo_flush_seconds", "Time of each flushed commit, by file")?,
            &["file"],
        )?;
        Ok(Self {
            effects,
            flushed: commits.with_label_values(&["database", "true"]),
            unflushed: commits.with_label_values(&["database", "false"]),
            commits,
            flush: flushes.with_label_values(&["database"]),
            flushes,
            database_reads: reads.with_label_values(&["database"]),
            database_bytes: bytes.with_label_values(&["database"]),
            database_syncs: syncs.with_label_values(&["database"]),
            history_bytes: bytes.with_label_values(&["history"]),
            history_syncs: syncs.with_label_values(&["history"]),
            slot_bytes: bytes.with_label_values(&["block-times"]),
            slot_syncs: syncs.with_label_values(&["block-times"]),
            directory_syncs: syncs.with_label_values(&["directory"]),
            reads,
            bytes,
            syncs,
        })
    }

    /// The same native file writer, counted separately for an execution or request database.
    pub(crate) fn database(&self, name: &str) -> Self {
        let mut writes = self.clone();
        writes.database_reads = self.reads.with_label_values(&[name]);
        writes.database_bytes = self.bytes.with_label_values(&[name]);
        writes.database_syncs = self.syncs.with_label_values(&[name]);
        writes.flush = self.flushes.with_label_values(&[name]);
        writes.flushed = self.commits.with_label_values(&[name, "true"]);
        writes.unflushed = self.commits.with_label_values(&[name, "false"]);
        writes
    }

    /// Exports the counts through `registry`, with every write counted since the store began.
    // claim(recursion-budget): the calls below name the free function `register`, not this method.
    pub(crate) fn register(&self, registry: &Registry) -> Result<(), PrometheusError> {
        let _ = register(self.reads.clone(), registry)?;
        let _ = register(self.bytes.clone(), registry)?;
        let _ = register(self.syncs.clone(), registry)?;
        let _ = register(self.commits.clone(), registry)?;
        let _ = register(self.flushes.clone(), registry)?;
        Ok(())
    }
}

/// The help of `shukuzo_start_seconds`, which every start phase's histogram shares.
const START: &str =
    "Seconds of each phase of the node's start and its store's open, observed once per process";

/// The histogram of start phase `phase`.
///
/// It has only the implicit `+Inf` bucket, so its sum is the phase's seconds. The node's start and
/// the store's open each register theirs, so the family holds every phase.
pub fn phase(phase: &str) -> Result<Histogram, PrometheusError> {
    Histogram::with_opts(
        HistogramOpts::new("shukuzo_start_seconds", START)
            .const_label("phase", phase)
            .buckets(vec![f64::INFINITY]),
    )
}

/// The help of `shukuzo_cache_bytes`, which every cache owner's gauge shares.
const CACHE_BYTES: &str = "Payload bytes [B] each cache's eviction counts, as its owner estimates them; not allocator bytes";

/// The gauge of `cache`'s payload bytes, the figure its eviction counts. The store's caches and
/// the node's call memo each register one, so the family holds every cache.
pub fn cache_bytes(cache: &str) -> Result<Gauge<U64>, PrometheusError> {
    Gauge::with_opts(Opts::new("shukuzo_cache_bytes", CACHE_BYTES).const_label("cache", cache))
}

/// What the store holds that no account charges, sampled at each gather without keeping the store
/// between gathers: its live publications, each holding one catalogue root and one read
/// transaction; its generations by status, the counts commits wait on; and each cache in the unit
/// its eviction counts, payload bytes or, for the runtime maps, entries.
/// The statuses a generation has, each with its own gauge: active, frozen and borrowed.
const GENERATION_STATUSES: usize = 3;

struct Occupancy {
    #[expect(
        clippy::disallowed_types,
        reason = "the registry holds the collector for the process's life and must not keep the store open"
    )]
    store: Weak<crate::Store>,
    publications: Gauge<U64>,
    generations: [Gauge<U64>; GENERATION_STATUSES],
    bytes: [Gauge<U64>; 2],
    entries: Vec<Gauge<U64>>,
}

pub(crate) fn occupancy(
    registry: &Registry,
    store: &Arc<crate::Store>,
) -> Result<(), PrometheusError> {
    registry.register(Box::new(Occupancy {
        store: Arc::downgrade(store),
        publications: Gauge::new(
            "shukuzo_publications",
            "Live store publications, each holding one catalogue root and one database read transaction",
        )?,
        generations: [
            generation("active")?,
            generation("frozen")?,
            generation("borrowed")?,
        ],
        bytes: [cache_bytes("nodes")?, cache_bytes("files")?],
        entries: crate::runtime::MAPS
            .iter()
            .map(|map| {
                Gauge::with_opts(
                    Opts::new(
                        "shukuzo_cache_entries",
                        "Entries each runtime cache map holds, the count it evicts or trims by",
                    )
                    .const_label("cache", *map),
                )
            })
            .collect::<Result<_, _>>()?,
    }))
}

fn generation(status: &str) -> Result<Gauge<U64>, PrometheusError> {
    Gauge::with_opts(
        Opts::new(
            "shukuzo_generations",
            "Generations the store holds, by status: the active one taking finalized blocks, frozen ones awaiting their drain, and drained ones a live root borrows",
        )
        .const_label("status", status),
    )
}

impl Occupancy {
    fn gauges(&self) -> impl Iterator<Item = &Gauge<U64>> {
        core::iter::once(&self.publications)
            .chain(&self.generations)
            .chain(&self.bytes)
            .chain(&self.entries)
    }
}

impl Collector for Occupancy {
    fn desc(&self) -> Vec<&Desc> {
        self.gauges().flat_map(|gauge| gauge.desc()).collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let Some(store) = self.store.upgrade() else { return Vec::new() };
        // reason: the count is a standalone statistic; no other memory is published through it.
        self.publications.set(store.core().publications.load(Ordering::Relaxed));
        let (active, frozen, borrowed) = store.overlay().read().statuses();
        // reason: both sides are three-element arrays.
        for (gauge, count) in self.generations.iter().zip([active, frozen, borrowed]) {
            gauge.set(u64::try_from(count).expect("a generation count fits in 64 bits"));
        }
        // reason: both sides are two-element arrays.
        for (gauge, bytes) in
            self.bytes.iter().zip([store.nodes().payload(), store.core().cache.payload()])
        {
            gauge.set(bytes);
        }
        // reason: `entries` holds one gauge per runtime map, and the store reports one count per map.
        for (gauge, count) in self.entries.iter().zip(store.runtimes().entries()) {
            gauge.set(u64::try_from(count).expect("an entry count fits in 64 bits"));
        }
        self.gauges().flat_map(Collector::collect).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
    use sp_state_machine::Backend as _;
    use substrate_prometheus_endpoint::Registry;

    use crate::store::tests::{Signed, finalize, import};

    /// Bytes of each value of the eviction test, large enough that 32 of them exceed a shard.
    const LARGE: usize = 64 << 10;

    #[test]
    fn status_fields_read_no_kept_payloads() {
        let chain = Signed::new();
        let directory = tempfile::tempdir().unwrap();
        drop(chain.open(directory.path(), None));
        // Opened again, the store holds no kept file open, so a read of one counts its open.
        let store = chain.reopen_pruned(
            directory.path(),
            crate::pruning::Pruning { states: None, blocks: None },
        );
        crate::probe::tests::clear(crate::probe::Site::FinalityPointRead);
        crate::probe::tests::clear(crate::probe::Site::LengthChecked);

        let status = crate::metrics::Status::capture(&store);

        assert_eq!(status.info.best_hash, chain.headers[0].hash());
        assert_eq!(status.info.finalized_hash, chain.headers[0].hash());
        assert_eq!(status.first_complete_block, Some(chain.headers[0].number));
        assert_eq!(status.first_state, Some(chain.headers[0].number));
        assert_eq!(status.lowest_block, Some(chain.headers[0].number));
        assert_eq!(status.window.head, Some(status.info.finalized_number));
        assert_eq!(
            (
                crate::probe::tests::counted(crate::probe::Site::FinalityPointRead),
                crate::probe::tests::counted(crate::probe::Site::LengthChecked),
            ),
            (0, 0)
        );
    }

    #[test]
    fn status_keeps_copied_facts_after_a_later_commit() {
        use core::sync::atomic::Ordering;
        use sc_client_api::HeaderBackend as _;

        let chain = Signed::new();
        let directory = tempfile::tempdir().unwrap();
        let store = chain.open(directory.path(), None);
        let before = crate::metrics::Status::capture(&store);
        assert_eq!(&before.info, &store.info());
        let publications = store.core().publications.load(Ordering::Relaxed);
        let (header, changes) =
            chain.child(&store, &chain.headers[0], (&b"k"[..], vec![1; 40]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        {
            let _import = store.import_lock().write();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        }
        let after = crate::metrics::Status::capture(&store);
        assert_eq!(&after.info, &store.info());
        assert!(after.commit > before.commit);
        assert_eq!(before.info.best_hash, chain.headers[0].hash());
        assert_eq!(before.info.finalized_hash, chain.headers[0].hash());
        assert_eq!(before.window.head, Some(chain.headers[0].number));
        assert_eq!(after.info.best_hash, header.hash());
        assert_eq!(after.info.finalized_hash, header.hash());
        assert_eq!(after.window.head, Some(header.number));
        assert_eq!(store.core().publications.load(Ordering::Relaxed), publications);
    }

    #[test]
    fn status_capture_stays_on_one_publication_during_drain_and_pruning() {
        let chain = Signed::new();
        let directory = tempfile::tempdir().unwrap();
        let store = chain.open(directory.path(), None);
        let (header, changes) =
            chain.child(&store, &chain.headers[0], (&b"k"[..], vec![1; 40]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        {
            let _import = store.import_lock().write();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        }
        let before = crate::metrics::Status::capture(&store);
        let previous = store.core().published.load_full();
        crate::store::tests::drain(&store);
        store.record_first_kept_test(header.number).unwrap();
        let after = crate::metrics::Status::capture(&store);
        assert_eq!(after.info, before.info);
        assert_eq!(after.drained, header.number);
        assert!(after.drained > before.drained);
        assert_eq!(before.first_state, Some(chain.headers[0].number));
        assert_eq!(after.first_state, Some(header.number));
        assert!(after.commit > before.commit);

        // Draining and the new floor install after capture's load, before any field is copied.
        let next = store.core().published.swap(previous);
        let during =
            crate::metrics::Status::capture_with(&store, || store.core().published.store(next));

        assert_eq!(during, before);
        assert_eq!(crate::metrics::Status::capture(&store), after);
    }

    #[test]
    fn execution_time_counts_only_trusted_state_lifetimes() {
        let directory = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let (chain, storage) = crate::chain::Request::new(
            &shukuzo_test_support::spec::small(&[shukuzo_test_support::spec::small_genesis()]),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let store = crate::Store::open(
            directory.path(),
            chain,
            None,
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            Some(&registry),
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(store.chain().genesis()), None)
            .unwrap()
            .unwrap();
        let _ = store
            .bootstrap(
                crate::genesis::rows(storage, sp_storage::StateVersion::V1).map(Ok),
                finalized.header(),
                finalized.justification(),
                None,
            )
            .unwrap();
        let count = || {
            registry
                .gather()
                .iter()
                .find(|family| family.get_name() == "shukuzo_block_execution_seconds")
                .unwrap()
                .get_metric()[0]
                .get_histogram()
                .get_sample_count()
        };
        let hash = store.chain().genesis_hash();
        let initial = count();
        let state = store.state_at(hash, TrieCacheContext::Trusted).unwrap();
        let (root, _) = state.storage_root(core::iter::empty(), sp_storage::StateVersion::V1);
        assert_eq!(root, *state.root());
        assert_eq!(count(), initial);
        drop(state);
        assert_eq!(count(), initial + 1);

        let state = store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
        drop(state);
        assert_eq!(count(), initial + 1);

        let state = store.state_at(hash, TrieCacheContext::Trusted).unwrap();
        assert_eq!(count(), initial + 1);
        drop(state);
        assert_eq!(count(), initial + 2);
    }

    /// The occupancy series one gather of `registry` reads, by series.
    fn occupancy(registry: &Registry) -> BTreeMap<String, u64> {
        let mut series = BTreeMap::new();
        for family in registry.gather() {
            let name = family.get_name();
            if ![
                "shukuzo_publications",
                "shukuzo_generations",
                "shukuzo_cache_bytes",
                "shukuzo_cache_entries",
            ]
            .contains(&name)
            {
                continue;
            }
            for metric in family.get_metric() {
                let key = match metric.get_label() {
                    [] => name.to_owned(),
                    [label] => format!("{name}{{{}={}}}", label.get_name(), label.get_value()),
                    labels => panic!("{name} carries {} labels", labels.len()),
                };
                let _ = series.insert(key, metric.get_gauge().get_value() as u64);
            }
        }
        series
    }

    /// Asserts that one gather of `registry` reads `expected` for each series it names, so each
    /// step states only what it moves.
    #[track_caller]
    fn reads(registry: &Registry, expected: &[(&str, u64)]) {
        let gathered = occupancy(registry);
        let expected: BTreeMap<_, _> =
            expected.iter().map(|&(series, value)| (series, Some(value))).collect();
        let read: BTreeMap<_, _> =
            expected.keys().map(|series| (*series, gathered.get(*series).copied())).collect();
        assert_eq!(read, expected);
    }

    /// Each gather reads what the store then holds. A State keeps the publication it captured
    /// live beside the current one until it drops. A generation is active while it takes finalized
    /// blocks, frozen once it stops, and borrowed after its drain while a call still holds its
    /// root. Each byte cache reports the payload its eviction counts, an `Arc<[u8]>` file block
    /// charging its length and three words less one, a node its vector's capacity, through
    /// insertion and eviction; each runtime map reports its entries through insertion and removal.
    /// A dropped store reports nothing.
    #[test]
    fn occupancy_is_read_at_each_gather() {
        let chain = Signed::new();
        let directory = tempfile::tempdir().unwrap();
        let registry = Registry::new();
        let store = crate::Store::open(
            directory.path(),
            chain.chain(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            Some(&registry),
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        chain.bootstrap(&store);
        let generations = |active, frozen, borrowed| {
            [
                ("shukuzo_generations{status=active}", active),
                ("shukuzo_generations{status=frozen}", frozen),
                ("shukuzo_generations{status=borrowed}", borrowed),
            ]
        };
        reads(&registry, &[("shukuzo_publications", 1)]);
        reads(&registry, &generations(0, 0, 0));

        let state = store.state().unwrap();
        let (header, changes) =
            chain.child(&store, &chain.headers[0], (&b"k"[..], vec![1; 40]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        {
            let _import = store.import_lock().write();
            finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        }
        reads(&registry, &[("shukuzo_publications", 2)]);
        reads(&registry, &generations(1, 0, 0));
        crate::store::tests::freeze(&store);
        reads(&registry, &generations(0, 1, 0));
        let root = store.overlay().read().generations[0].generation.root().unwrap();
        crate::store::tests::drain(&store);
        reads(&registry, &generations(0, 0, 1));
        drop(root);
        reads(&registry, &generations(0, 0, 0));
        drop(state);
        reads(&registry, &[("shukuzo_publications", 1)]);

        crate::nodes::tests::clear(store.nodes());
        store.core().cache.clear();
        reads(
            &registry,
            &[("shukuzo_cache_bytes{cache=nodes}", 0), ("shukuzo_cache_bytes{cache=files}", 0)],
        );
        // reason: a node's shard is its hash's first byte, and a file block's its identity's
        // first eight bytes xor its offset, so offsets 0 and 1 and first bytes 1 and 2 each name
        // two shards.
        let file = crate::File::import(&mut b"occupancy".as_slice()).unwrap();
        let role = crate::cache::Role::Payload;
        store.nodes().insert(&sp_core::H256::repeat_byte(2), Vec::with_capacity(100));
        store.core().cache.insert(&file, role, 1, 100, 0, &[7; 100]);
        reads(
            &registry,
            &[
                ("shukuzo_cache_bytes{cache=nodes}", 100),
                ("shukuzo_cache_bytes{cache=files}", 100 + 23),
            ],
        );
        // reason: 128 entries of 64 KiB exceed one shard of the 64 MiB budget, so each shard
        // evicts; what remains is counted by reading it back.
        let node = |index: u8| {
            let mut hash = sp_core::H256::repeat_byte(1);
            hash.0[1] = index;
            hash
        };
        for index in 0..128u8 {
            store.nodes().insert(&node(index), vec![7; LARGE]);
            store.core().cache.insert(&file, role, 0, LARGE as u32, u32::from(index), &[7; LARGE]);
        }
        let nodes =
            (0..128u8).filter(|index| store.nodes().get(&node(*index)).is_some()).count() as u64;
        let files = (0..128u32)
            .filter(|crc| store.core().cache.get(&file, role, 0, LARGE as u32, *crc).is_some())
            .count() as u64;
        assert!((1..128).contains(&nodes) && (1..128).contains(&files), "{nodes} {files}");
        reads(
            &registry,
            &[
                ("shukuzo_cache_bytes{cache=nodes}", 100 + nodes * LARGE as u64),
                ("shukuzo_cache_bytes{cache=files}", 100 + 23 + files * (LARGE as u64 + 23)),
            ],
        );

        // reason: bootstrap derived the chain's one code and, recording it, prepared it and read
        // its facts for what it declares. The facts, table and schema maps keep one entry for
        // each identity they are asked for, `None` where it has no metadata; a table or schema
        // derives from the facts its caller supplies, and one without metadata asks for none.
        // The code's identity is kept once it is asked for.
        let entries = |codes, preparations, facts, tables, schemas, identities| {
            [
                ("shukuzo_cache_entries{cache=codes}", codes),
                ("shukuzo_cache_entries{cache=preparations}", preparations),
                ("shukuzo_cache_entries{cache=facts}", facts),
                ("shukuzo_cache_entries{cache=tables}", tables),
                ("shukuzo_cache_entries{cache=schemas}", schemas),
                ("shukuzo_cache_entries{cache=identities}", identities),
            ]
        };
        reads(&registry, &entries(1, 1, 0, 0, 0, 0));
        let code = sp_crypto_hashing::blake2_256(
            &store.state().unwrap().storage(sp_storage::well_known_keys::CODE).unwrap().unwrap(),
        );
        let _ = store.metadata_identity(&code).unwrap();
        let _ = store.runtimes().facts(&[1; 32], || Ok(None)).unwrap();
        for identity in [[2; 32], [3; 32]] {
            let _ = store.runtimes().table(&identity, || Ok(None)).unwrap();
        }
        for identity in [[4; 32], [5; 32], [6; 32], [7; 32]] {
            let _ = store
                .runtimes()
                .storage(&identity, &shukuzo_core::merkle::Entry::Extrinsics, || Ok(None))
                .unwrap();
        }
        reads(&registry, &entries(1, 1, 1, 2, 4, 1));
        let metadata = store
            .runtime(
                &store
                    .state()
                    .unwrap()
                    .storage(sp_storage::well_known_keys::CODE)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap()
            .metadata()
            .unwrap();
        let identity = metadata.identity();
        let facts = store.facts(&metadata).unwrap().unwrap();
        // reason: a schema the code declares is found by the code's identity, kept once.
        for _ in 0..2 {
            let _ = store
                .runtimes()
                .storage(&identity, &shukuzo_core::merkle::Entry::Extrinsics, || {
                    Ok(Some(std::sync::Arc::clone(&facts)))
                })
                .unwrap();
        }
        reads(&registry, &entries(1, 1, 2, 2, 5, 1));
        store.runtimes().forget_code(code);
        reads(&registry, &entries(0, 1, 2, 2, 5, 1));
        drop(store);
        assert!(occupancy(&registry).is_empty());
    }

    /// Opening a store with a registry registers its start phases as bucketless histograms under
    /// `shukuzo_start_seconds`, registers `shukuzo_import_waits_total` as a counter, and leaves no
    /// `shukuzo_*_time` family.
    #[test]
    fn open_registers_start_phases_and_waits_counter() {
        use substrate_prometheus_endpoint::prometheus::proto::MetricType;

        let directory = shukuzo_test_utils::directory::scratch();
        let registry = Registry::new();
        let store = crate::Store::open(
            directory.path(),
            crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            Some(&registry),
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let families = registry.gather();

        let start = families
            .iter()
            .find(|family| family.get_name() == "shukuzo_start_seconds")
            .expect("shukuzo_start_seconds must be registered");
        assert_eq!(start.get_field_type(), MetricType::HISTOGRAM);
        let phases: BTreeMap<_, _> = start
            .get_metric()
            .iter()
            .map(|metric| {
                let [label] = metric.get_label() else {
                    panic!("expected one phase label, found {:?}", metric.get_label());
                };
                assert_eq!(label.get_name(), "phase");
                let histogram = metric.get_histogram();
                (label.get_value(), (histogram.get_bucket().len(), histogram.get_sample_count()))
            })
            .collect();
        assert_eq!(phases, BTreeMap::from([("prune", (0, 1)), ("recovery", (0, 1))]));

        let waits = families
            .iter()
            .find(|family| family.get_name() == "shukuzo_import_waits_total")
            .expect("shukuzo_import_waits_total must be registered");
        assert_eq!(waits.get_field_type(), MetricType::COUNTER);
        assert_eq!(waits.get_metric().len(), 1);
        assert_eq!(waits.get_metric()[0].get_counter().get_value(), 0.0);

        let legacy: Vec<_> = families
            .iter()
            .map(super::MetricFamily::get_name)
            .filter(|name| name.starts_with("shukuzo_") && name.ends_with("_time"))
            .collect();
        assert!(legacy.is_empty(), "{legacy:?}");
        drop(store);
    }
    #[test]
    fn flush_times_follow_database_files() {
        let (_directory, store) = crate::store::tests::history::starting();
        let writes = store.core().writes.clone();
        let registry = Registry::new();
        writes.register(&registry).unwrap();
        let head = writes.flush.get_sample_count();
        let requests =
            crate::execution::Requests::open(std::sync::Arc::clone(&store), 1 << 20).unwrap();
        let samples = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_flush_seconds")
            .unwrap()
            .get_metric()
            .iter()
            .map(|metric| {
                let file = metric
                    .get_label()
                    .iter()
                    .find(|label| label.get_name() == "file")
                    .expect("flush histogram must name its database");
                (file.get_value().to_owned(), metric.get_histogram().get_sample_count())
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(samples["database"], head);
        assert_eq!(samples["state_requests"], 1);
        assert!(!samples.contains_key("execution"));
        drop(requests);
    }
}
