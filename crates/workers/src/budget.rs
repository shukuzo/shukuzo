//! The node's memory plan, derived from machine memory, cgroup limits and the open-file limit.

use core::fmt;
use core::num::NonZero;
use std::fs::File;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};

use crate::pool;

/// Connections the node serves by default on a host with room for them.
pub const MOST_CONNECTIONS: u32 = 10_000;

/// Stack of each thread in the serving process.
pub const THREAD_STACK_BYTES: usize = 2 << 20;

/// What each of these threads maps.
pub const THREAD_BYTES: usize = shukuzo_platform::process::thread_bytes(THREAD_STACK_BYTES);

/// Request memory only small requests may take, so slow readers of large answers cannot make a
/// health check wait.
pub const SMALL_RESERVE_BYTES: usize = 16 << 20;

/// Minimum available memory for keeping every inner branch of the head trie in memory (`3.5 GiB`,
/// so nominal 4 GiB Linux hosts whose `MemTotal` excludes kernel-reserved RAM stay full while
/// 2-3 GiB boards and containers collapse small subtrees).
const FULL_HEAD_MIN_BYTES: usize = 3_584 << 20;

/// The node's private memory outside the store cache, measured with the full head trie.
const NODE_HEAP_FULL_BYTES: usize = 692 << 20;

/// The node's private memory outside the store cache, measured with the collapsed head trie.
const NODE_HEAP_COMPACT_BYTES: usize = 320 << 20;

/// Minimum and maximum store cache (redb pages, native files, values and rebuilt nodes).
const STORE_CACHE_MIN_BYTES: usize = 64 << 20;
const STORE_CACHE_MAX_BYTES: usize = 256 << 20;

/// Private memory of the runtime the node keeps beside the head's, measured.
const RUNTIME_BYTES: usize = 30 << 20;

/// Sixteen concurrent 2 MiB history answers (`history::MAX_IN_FLIGHT`).
const HISTORY_BYTES: usize = 16 * (2 << 20);

/// The transaction pool's ready and future limits, its incoming and leaving buffers, and its
/// validation metadata.
const TRANSACTIONS_BYTES: usize = 108 << 20;

/// Two whole frames between the node and its serving process.
pub const BOUNDARY_BYTES: usize = 64 << 20;

/// Page tables, kernel stacks and slabs, measured at no more than 10 MiB.
const KERNEL_BYTES: usize = 16 << 20;

/// Page cache left to the node: resident executable pages and hot store pages, scaled with RAM.
const PAGE_CACHE_MIN_BYTES: usize = 128 << 20;
const PAGE_CACHE_MAX_BYTES: usize = 256 << 20;

/// Kernel memory a stalled connection holds: 128 KiB of answer, and the 69,632 bytes the kernel
/// accepts on an empty receive queue whatever its limit.
const SOCKET_BYTES: usize = 131_072 + 69_632;

/// Sockets take at most this part of the memory the node leaves, the query memory the others.
const SOCKET_SHARE: usize = 3;

/// A zygote's image, measured at 15.1 MiB. A new zygote loads while the old one still runs.
const IMAGE_BYTES: usize = 16 << 20;

/// The serving process's heap at rest, measured at 10 MiB, with its slabs and allocator metadata.
const SERVING_HEAP_BYTES: usize = 32 << 20;

/// Memory one statement costs the pool at least (`QUERY_BYTES + STACK_BYTES + CALL_BYTES`), which
/// bounds how many run at once.
const STATEMENT_BYTES: usize = 96 << 20;

/// The largest answer while a native method completes it.
const ANSWER_BYTES: usize = 112 << 20;

/// The largest WebSocket request while it is decoded, the largest answer, the small requests' own
/// parts in both budgets, and what calls and subscriptions hold beside it.
const LEAST_REQUEST_BYTES: usize = 65_454_080 + ANSWER_BYTES + 3 * SMALL_RESERVE_BYTES;

/// Threads for the metrics listeners, one per address family.
const METRICS_THREADS: usize = 2;

/// Descriptors the node holds for one statement, beside its lane.
const STATEMENT_DESCRIPTORS: usize = 6;

/// Listeners, event queues, logs and the grant socket.
const PROCESS_DESCRIPTORS: usize = 1024;

/// Owners of memory beside the connections and the query memory.
const NODE_TERMS: usize = 8;

/// Owners of the memory serving cannot do without.
const SERVING_TERMS: usize = 7;

/// The most memory kept runtime call results take from a large pool.
const CALL_MEMO_BYTES: usize = 2 << 30;

/// The most memory kept store reads take from a large pool.
const READ_CACHE_BYTES: usize = 512 << 20;

/// Maximum bytes read from small cgroup control files.
const CONTROL_READ_BYTES: u64 = 16 << 10;

/// Failure to plan the node's memory from host limits and the operator's options.
#[derive(Debug)]
pub enum BudgetError {
    /// A cgroup limit file contained an unparseable byte count.
    CgroupLimitInvalid {
        /// Path of the malformed control file.
        path: PathBuf,
    },
    /// The open-file limit does not hold the connections beside the descriptors the node needs.
    DescriptorsExceeded {
        /// The hard `RLIMIT_NOFILE`.
        limit: usize,
        /// Descriptors reserved for what the node opens itself.
        reserved: Descriptors,
        /// Connections asked for, or one where none was.
        connections: u32,
    },
    /// Reading the machine's memory, its open-file limit or a cgroup control file failed.
    Io(io::Error),
    /// The plan needs more memory than there is, or gives serving less than it needs.
    MemoryExceeded(Box<MemoryPlan>),
}

impl fmt::Display for BudgetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::CgroupLimitInvalid { path } => {
                write!(f, "invalid cgroup memory limit in {}", path.display())
            }
            Self::DescriptorsExceeded { limit, reserved, connections } => write!(
                f,
                "{connections} connections do not fit the open-file limit of {limit} beside {} \
                 store files, {} boundary lanes, {} for statements and {PROCESS_DESCRIPTORS} for \
                 the process; raise LimitNOFILE or lower --rpc-max-connections",
                reserved.store_files, reserved.lanes, reserved.statements
            ),
            Self::MemoryExceeded(plan) => write!(
                f,
                "the node does not fit its memory, {plan}; raise the memory limit, or change \
                 --query-memory or --rpc-max-connections"
            ),
        }
    }
}

impl core::error::Error for BudgetError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::CgroupLimitInvalid { path: _ }
            | Self::DescriptorsExceeded { limit: _, reserved: _, connections: _ }
            | Self::MemoryExceeded(_) => None,
        }
    }
}

impl From<io::Error> for BudgetError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Where a memory figure comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// Explicitly supplied via `--query-memory`.
    Option,
    /// Machine memory.
    Machine {
        /// Total machine memory in bytes.
        total: usize,
    },
    /// A cgroup's limit file.
    Cgroup {
        /// Its name.
        file: &'static str,
        /// The smallest limit in bytes.
        limit: usize,
    },
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Option => f.write_str("--query-memory"),
            Self::Machine { total } => write!(f, "machine memory ({total} bytes)"),
            Self::Cgroup { file, limit } => write!(f, "cgroup {file} ({limit} bytes)"),
        }
    }
}

/// What the host and the operator decide, known before the store opens or a listener binds.
#[derive(Debug, Clone, Copy)]
pub struct Needs {
    /// CPUs available to the node.
    pub cpus: NonZero<usize>,
    /// Files the store keeps open.
    pub store_files: usize,
    /// `--query-memory`.
    pub query_memory: Option<usize>,
    /// `--rpc-max-connections`.
    pub connections: Option<NonZero<u32>>,
}

/// Descriptors the node opens beside its connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Descriptors {
    /// Files the store keeps open.
    pub store_files: usize,
    /// Sockets between the node and its serving process.
    pub lanes: usize,
    /// Descriptors of the statements that can run at once.
    pub statements: usize,
}

impl Descriptors {
    /// The most any query memory within `available` bytes can need.
    fn most(needs: &Needs, available: usize) -> Self {
        let statements = statements(needs.cpus, available);
        let cpus = needs.cpus.get();
        Self {
            store_files: needs.store_files,
            lanes: cpus.saturating_add(cpus.max(2)).saturating_add(statements),
            statements: STATEMENT_DESCRIPTORS * statements,
        }
    }

    const fn total(self) -> usize {
        self.store_files
            .saturating_add(self.lanes)
            .saturating_add(self.statements)
            .saturating_add(PROCESS_DESCRIPTORS)
    }
}

/// One named part of a plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Term {
    /// The owner of the bytes.
    pub name: &'static str,
    /// The most it holds.
    pub bytes: usize,
}

impl fmt::Display for Term {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.name, self.bytes)
    }
}

/// Internal choice of head-trie layout when planning node memory.
#[derive(Clone, Copy)]
enum HeadLayout {
    Full,
    Compact,
}

/// Every byte the node may use, by owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryPlan {
    /// The least of machine memory and the cgroup limits.
    pub available: usize,
    /// Where `available` comes from.
    pub source: Source,
    /// The node process and the kernel memory of everything but connections.
    pub node: [Term; NODE_TERMS],
    /// Whether the plan collapses small inner subtrees of the head trie to stay within memory.
    pub compact_head: bool,
    /// Connections all JSON-RPC and Flight SQL listeners share.
    pub connections: u32,
    /// The pool the serving process and the query workers share.
    pub query_memory: usize,
    /// How the serving process divides its part of the pool.
    pub serving: Serving,
}

impl MemoryPlan {
    /// Plans the memory of this host or cgroup for `needs`.
    pub fn resolve(needs: &Needs) -> Result<Self, BudgetError> {
        let (available, source) = available_memory(
            shukuzo_platform::limits::machine_bytes()?,
            Path::new("/proc/self/cgroup"),
            Path::new("/sys/fs/cgroup"),
        )?;
        Self::of(needs, available, &source, shukuzo_platform::limits::most_descriptors()?)
    }

    /// Kernel memory the connections can hold.
    #[must_use]
    pub fn socket_bytes(&self) -> usize {
        kernel_bytes(self.connections)
    }

    /// Store cache budget derived from available memory.
    #[must_use]
    pub fn store_cache(&self) -> u64 {
        let [_, store_cache, ..] = self.node;
        u64::try_from(store_cache.bytes).unwrap_or(u64::MAX)
    }

    fn of(
        needs: &Needs,
        available: usize,
        source: &Source,
        descriptors: usize,
    ) -> Result<Self, BudgetError> {
        if available < FULL_HEAD_MIN_BYTES {
            return Self::plan_with(needs, available, source, descriptors, HeadLayout::Compact);
        }
        match Self::plan_with(needs, available, source, descriptors, HeadLayout::Full) {
            Err(BudgetError::MemoryExceeded(_))
                if needs.query_memory.is_some() || needs.connections.is_some() =>
            {
                Self::plan_with(needs, available, source, descriptors, HeadLayout::Compact)
            }
            outcome => outcome,
        }
    }

    fn plan_with(
        needs: &Needs,
        available: usize,
        source: &Source,
        descriptors: usize,
        layout: HeadLayout,
    ) -> Result<Self, BudgetError> {
        let compact_head = matches!(layout, HeadLayout::Compact);
        let node_heap = if compact_head { NODE_HEAP_COMPACT_BYTES } else { NODE_HEAP_FULL_BYTES };
        let store_cache = (available / 32).clamp(STORE_CACHE_MIN_BYTES, STORE_CACHE_MAX_BYTES);
        let page_cache = (available / 16).clamp(PAGE_CACHE_MIN_BYTES, PAGE_CACHE_MAX_BYTES);
        let node = [
            Term { name: "node heap", bytes: node_heap },
            Term { name: "store cache", bytes: store_cache },
            Term { name: "cached runtimes", bytes: RUNTIME_BYTES },
            Term { name: "history answers", bytes: HISTORY_BYTES },
            Term { name: "transaction pool", bytes: TRANSACTIONS_BYTES },
            Term { name: "boundary frames", bytes: BOUNDARY_BYTES },
            Term { name: "kernel", bytes: KERNEL_BYTES },
            Term { name: "page cache", bytes: page_cache },
        ];
        // A plan that leaves nothing is refused below with these terms.
        let room = available.saturating_sub(total(&node));
        let reserved = Descriptors::most(needs, available);
        let held = u32::try_from(descriptors.saturating_sub(reserved.total())).unwrap_or(u32::MAX);
        let connections = match needs.connections {
            Some(asked) => asked.get(),
            None => {
                let sockets = match needs.query_memory {
                    Some(query) => room.saturating_sub(query),
                    None => room
                        .saturating_sub(Serving::least_query(needs.cpus))
                        .min(room / SOCKET_SHARE),
                };
                let fit = u32::try_from(sockets / SOCKET_BYTES).unwrap_or(u32::MAX);
                fit.min(held).clamp(1, MOST_CONNECTIONS)
            }
        };
        if connections > held {
            return Err(BudgetError::DescriptorsExceeded {
                limit: descriptors,
                reserved,
                connections,
            });
        }
        let left = room.saturating_sub(kernel_bytes(connections));
        let query_memory = needs.query_memory.unwrap_or(left);
        let serving = Serving::of(needs.cpus, query_memory);
        let plan = Self {
            available,
            source: *source,
            node,
            compact_head,
            connections,
            query_memory,
            serving,
        };
        if query_memory > left || total(&serving.least) > query_memory {
            return Err(BudgetError::MemoryExceeded(Box::new(plan)));
        }
        Ok(plan)
    }
}

impl fmt::Display for MemoryPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: ", self.source)?;
        for term in self.node {
            write!(f, "{term}, ")?;
        }
        write!(
            f,
            "{} connections {}, query memory {}, of which serving needs {} (",
            self.connections,
            self.socket_bytes(),
            self.query_memory,
            total(&self.serving.least)
        )?;
        for (index, term) in self.serving.least.into_iter().enumerate() {
            let separator = if index == 0 { "" } else { ", " };
            write!(f, "{separator}{term}")?;
        }
        f.write_str(")")
    }
}

/// The serving process's part of the query memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Serving {
    /// What the process needs to answer the largest request.
    pub least: [Term; SERVING_TERMS],
    /// Runtime workers, RPC threads and fast lanes.
    pub width: NonZero<usize>,
    /// Threads the process can run at once.
    pub threads: usize,
    /// Most bytes requests, answers and connections hold at once.
    pub working: usize,
    /// Most bytes of kept runtime call results.
    pub call_memo: usize,
    /// Most bytes of kept store reads.
    pub read_cache: usize,
}

impl Serving {
    /// Computes the serving child's sub-budgets and width for `cpus` and `query_memory`.
    #[must_use]
    pub fn of(cpus: NonZero<usize>, query_memory: usize) -> Self {
        let headroom = shukuzo_allocator::HEAD_BYTES
            .max(query_memory / shukuzo_allocator::HEAD_DIVISOR)
            .next_multiple_of(shukuzo_allocator::GRANT_BYTES);
        let fixed = [
            Term { name: "zygote images", bytes: 2 * IMAGE_BYTES },
            Term { name: "page tables", bytes: query_memory / pool::PAGE_ENTRIES },
            Term { name: "grant headroom", bytes: headroom },
            Term { name: "serving heap", bytes: SERVING_HEAP_BYTES },
            Term { name: "requests", bytes: shukuzo_allocator::mapped_bytes(LEAST_REQUEST_BYTES) },
        ];
        // Each unit of width needs a runtime worker, an RPC thread and two blocking threads. Three
        // auxiliary threads beside them wake remote calls, request memory grants asynchronously and
        // compute the BLS host functions.
        let services = METRICS_THREADS + 3;
        let stacks = query_memory.saturating_sub(total(&fixed)).min(query_memory / 4);
        let most = NonZero::new((stacks / THREAD_BYTES).saturating_sub(services) / 4)
            .unwrap_or(NonZero::<usize>::MIN);
        let width = cpus.min(most);
        let threads = width.get() + 3 * width.get().max(2) + services;
        let threaded = Term { name: "thread stacks", bytes: threads * THREAD_BYTES };
        // Optional caches draw from the room above the fixed floor, so tight hosts still start.
        let room = query_memory.saturating_sub(total(&fixed).saturating_add(threaded.bytes));
        let cache_budget = room / 5 * 2;
        let call_memo = (query_memory / 8).min(CALL_MEMO_BYTES).min(cache_budget / 3 * 2);
        let read_cache = (query_memory / 16).min(READ_CACHE_BYTES).min(cache_budget / 3);
        let caches =
            Term { name: "caches", bytes: shukuzo_allocator::mapped_bytes(call_memo + read_cache) };
        let [images, tables, free, heap, requests] = fixed;
        let least = [images, tables, free, heap, threaded, caches, requests];
        // Statements keep half of a pool that holds more than the least.
        let spare = query_memory.saturating_sub(total(&least)) / 5 * 4;
        let share = (query_memory / 2).saturating_sub(LEAST_REQUEST_BYTES);
        let working = LEAST_REQUEST_BYTES + spare.min(share);
        Self { least, width, threads, working, call_memo, read_cache }
    }

    /// The limit of the process's one budget: its requests, and caches that never take their part.
    #[must_use]
    pub const fn budget_bytes(&self) -> usize {
        self.working + self.call_memo + self.read_cache
    }

    /// The part of the budget that requests may hold: a client that sends one slowly leaves the
    /// others room for the largest answer, the small requests' own part and as much for what calls
    /// and subscriptions hold beside it.
    #[must_use]
    pub const fn input_bytes(&self) -> usize {
        self.working - (ANSWER_BYTES + 2 * SMALL_RESERVE_BYTES)
    }

    /// Bytes reserved for all serving process thread stacks.
    #[must_use]
    pub const fn stack_bytes(&self) -> usize {
        self.threads * THREAD_BYTES
    }

    /// Bytes the process maps whatever it serves.
    #[must_use]
    pub const fn fixed_bytes(&self) -> usize {
        SERVING_HEAP_BYTES + self.stack_bytes()
    }

    /// The least query memory that holds what it makes the process need.
    fn least_query(cpus: NonZero<usize>) -> usize {
        let mut query = 0;
        // Bound: each byte adds less than half a byte of need, so the shortfall halves until none is left.
        loop {
            let least = total(&Self::of(cpus, query).least);
            if least <= query {
                return query;
            }
            query = least;
        }
    }
}

/// Statements a pool of `query_memory` bytes can run at once.
fn statements(cpus: NonZero<usize>, query_memory: usize) -> usize {
    pool::max_workers(cpus).min((query_memory / STATEMENT_BYTES).max(1))
}

fn kernel_bytes(connections: u32) -> usize {
    usize::try_from(connections).unwrap_or(usize::MAX).saturating_mul(SOCKET_BYTES)
}

fn total(terms: &[Term]) -> usize {
    terms.iter().fold(0, |sum, term| sum.saturating_add(term.bytes))
}

fn read_bounded(path: &Path) -> io::Result<String> {
    let file = File::open(path)?;
    let mut text = String::new();
    let _ = file.take(CONTROL_READ_BYTES).read_to_string(&mut text)?;
    Ok(text)
}

/// The process's cgroup in the hierarchy whose controllers are `named`.
fn parse_cgroup_path<F: Fn(&str) -> bool>(text: &str, named: F) -> Option<&str> {
    for line in text.lines() {
        if let Some((_, entry)) = line.split_once(':')
            && let Some((controllers, path)) = entry.split_once(':')
            && named(controllers)
        {
            return Some(path.trim_ascii());
        }
    }
    None
}

fn read_cgroup_limit(path: &Path) -> Result<Option<usize>, BudgetError> {
    let text = match read_bounded(path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(BudgetError::Io(error)),
    };
    let trimmed = if path.ends_with("memory.stat") {
        let mut limits =
            text.lines().filter_map(|line| line.strip_prefix("hierarchical_memory_limit "));
        limits.next().unwrap_or("")
    } else {
        text.trim_ascii()
    };
    if trimmed.is_empty() || trimmed == "max" {
        return Ok(None);
    }
    let Ok(parsed) = trimmed.parse::<u64>() else {
        return Err(BudgetError::CgroupLimitInvalid { path: path.to_path_buf() });
    };
    Ok(Some(usize::try_from(parsed).unwrap_or(usize::MAX)))
}

fn apply_cgroup_limits(
    cgroup_file: &Path,
    cgroup_root: &Path,
    best: &mut usize,
    source: &mut Source,
) -> Result<(), BudgetError> {
    let Ok(cgroup_text) = read_bounded(cgroup_file) else { return Ok(()) };
    let (root, relative, files) = if cgroup_root.join("cgroup.controllers").exists() {
        let relative = parse_cgroup_path(&cgroup_text, str::is_empty);
        (cgroup_root.to_path_buf(), relative, &["memory.max", "memory.high"][..])
    } else {
        // Version 1, which RHEL 8 mounts, has a hierarchy of its own for memory. A container sees
        // the limits above its own cgroup only in the statistics.
        let relative =
            parse_cgroup_path(&cgroup_text, |names| names.split(',').any(|name| name == "memory"));
        (cgroup_root.join("memory"), relative, &["memory.limit_in_bytes", "memory.stat"][..])
    };
    let Some(relative) = relative else { return Ok(()) };
    let mut current = root.clone();
    let trimmed = relative.trim_start_matches('/');
    if !trimmed.is_empty() {
        current.push(trimmed);
    }
    // Bound: walks from the process's cgroup directory up to the root of the hierarchy.
    loop {
        for &file in files {
            if let Some(limit) = read_cgroup_limit(&current.join(file))?
                && limit < *best
            {
                *best = limit;
                *source = Source::Cgroup { file, limit };
            }
        }
        if current == root {
            break;
        }
        let Some(parent) = current.parent() else { break };
        current = parent.to_path_buf();
    }
    Ok(())
}

/// The least of machine memory and the cgroup limits.
fn available_memory(
    machine: usize,
    cgroup_file: &Path,
    cgroup_root: &Path,
) -> Result<(usize, Source), BudgetError> {
    let mut best = machine;
    let mut source = Source::Machine { total: machine };
    apply_cgroup_limits(cgroup_file, cgroup_root, &mut best, &mut source)?;
    Ok((best, source))
}

#[cfg(test)]
mod tests {
    use core::num::NonZero;
    use std::fs;

    use crate::budget::{self, BudgetError, MemoryPlan, Needs, Serving, Source};

    #[test]
    fn picks_smallest_of_machine_and_cgroup_v2_ancestors() {
        let dir = tempfile::tempdir().unwrap();
        let cgroup_file = dir.path().join("cgroup");
        let root = dir.path().join("sys_cgroup");
        let parent = root.join("user.slice");
        let leaf = parent.join("shukuzo.service");
        fs::create_dir_all(&leaf).unwrap();
        fs::write(root.join("cgroup.controllers"), "cpu memory\n").unwrap();
        fs::write(&cgroup_file, "0::/user.slice/shukuzo.service\n").unwrap();

        // No cgroup limits -> machine memory.
        let (limit, source) = budget::available_memory(32 << 30, &cgroup_file, &root).unwrap();
        assert_eq!(limit, 32 << 30);
        assert_eq!(source, Source::Machine { total: 32 << 30 });

        // Parent memory.max = 16 GiB, leaf memory.max = max -> picks parent 16 GiB.
        fs::write(parent.join("memory.max"), format!("{}\n", 16_u64 << 30)).unwrap();
        fs::write(leaf.join("memory.max"), "max\n").unwrap();
        let (limit, source) = budget::available_memory(32 << 30, &cgroup_file, &root).unwrap();
        assert_eq!(limit, 16 << 30);
        assert_eq!(source, Source::Cgroup { file: "memory.max", limit: 16 << 30 });

        // Leaf memory.high = 10 GiB -> picks leaf memory.high.
        fs::write(leaf.join("memory.high"), format!("{}\n", 10_u64 << 30)).unwrap();
        let (limit, source) = budget::available_memory(32 << 30, &cgroup_file, &root).unwrap();
        assert_eq!(limit, 10 << 30);
        assert_eq!(source, Source::Cgroup { file: "memory.high", limit: 10 << 30 });

        // Machine smaller than cgroup -> picks machine.
        let (limit, source) = budget::available_memory(8 << 30, &cgroup_file, &root).unwrap();
        assert_eq!(limit, 8 << 30);
        assert_eq!(source, Source::Machine { total: 8 << 30 });
    }

    /// A container sees its own cgroup at the root of the hierarchy and its path on the host.
    #[test]
    fn picks_the_memory_limit_of_a_cgroup_v1_container() {
        let dir = tempfile::tempdir().unwrap();
        let cgroup_file = dir.path().join("cgroup");
        let memory = dir.path().join("memory");
        fs::create_dir(&memory).unwrap();
        fs::write(&cgroup_file, "5:cpu,cpuacct:/\n4:memory:/docker/abc\n0::/\n").unwrap();
        let read = || budget::available_memory(32 << 30, &cgroup_file, dir.path()).unwrap();

        // The kernel's word for no limit.
        fs::write(memory.join("memory.limit_in_bytes"), "9223372036854771712\n").unwrap();
        assert_eq!(read(), (32 << 30, Source::Machine { total: 32 << 30 }));

        fs::write(memory.join("memory.limit_in_bytes"), format!("{}\n", 4_u64 << 30)).unwrap();
        let file = "memory.limit_in_bytes";
        assert_eq!(read(), (4 << 30, Source::Cgroup { file, limit: 4 << 30 }));

        let stat = format!("cache 1\nhierarchical_memory_limit {}\nswap 0\n", 2_u64 << 30);
        fs::write(memory.join("memory.stat"), stat).unwrap();
        let file = "memory.stat";
        assert_eq!(read(), (2 << 30, Source::Cgroup { file, limit: 2 << 30 }));
    }

    const GIB: usize = 1 << 30;

    fn needs(cpus: usize) -> Needs {
        Needs {
            cpus: NonZero::new(cpus).unwrap(),
            store_files: 500,
            query_memory: None,
            connections: None,
        }
    }

    fn plan(needs: &Needs, available: usize) -> Result<MemoryPlan, BudgetError> {
        MemoryPlan::of(needs, available, &Source::Machine { total: available }, 1 << 20)
    }

    #[test]
    fn hosts_get_the_connections_and_query_memory_they_have_room_for() {
        let sbc = plan(&needs(6), 1947 << 20).unwrap();
        assert!(sbc.compact_head);
        assert_eq!(sbc.store_cache(), 64 << 20);
        assert!(sbc.connections >= 2000);
        assert!(sbc.query_memory > 750 << 20);
        let below = plan(&needs(4), budget::FULL_HEAD_MIN_BYTES - 1).unwrap();
        assert!(below.compact_head);
        assert_eq!(below.node[0].bytes, budget::NODE_HEAP_COMPACT_BYTES);
        let nominal_4g = plan(&needs(4), 3850 << 20).unwrap();
        assert!(!nominal_4g.compact_head);
        assert_eq!(nominal_4g.node[0].bytes, budget::NODE_HEAP_FULL_BYTES);
        for cpus in [1, 4, 8, 16, 32, 64] {
            let small = plan(&needs(cpus), 4 * GIB).unwrap();
            assert!(!small.compact_head);
            assert_eq!(small.node[0].bytes, budget::NODE_HEAP_FULL_BYTES);
            assert_eq!(small.store_cache(), 128 << 20);
            assert!(small.connections > 4500);
            assert!(small.query_memory > 1800 << 20);
            for gib in [8, 16, 64] {
                let large = plan(&needs(cpus), gib * GIB).unwrap();
                assert!(!large.compact_head);
                assert_eq!(large.store_cache(), 256 << 20);
                assert_eq!(large.connections, 10_000);
            }
        }
        let refused = plan(&needs(4), GIB).unwrap_err().to_string();
        assert!(refused.contains("cached runtimes 31457280, "), "{refused}");
        assert!(refused.contains("of which serving needs "), "{refused}");
    }

    #[test]
    fn every_byte_has_one_owner() {
        let base_node = budget::total(&plan(&needs(1), 2 * GIB).unwrap().node);
        for cpus in 1..=64 {
            let least = Serving::least_query(NonZero::new(cpus).unwrap());
            let smallest = base_node + budget::SOCKET_BYTES + least;
            let _ = plan(&needs(cpus), smallest - 1).unwrap_err();
            for available in (smallest..=64 * GIB).step_by(100 << 20) {
                let plan = plan(&needs(cpus), available).unwrap();
                assert_eq!(
                    budget::total(&plan.node) + plan.socket_bytes() + plan.query_memory,
                    available
                );
            }
            for query in (least..=64 * GIB).step_by(64 << 20) {
                let serving = Serving::of(NonZero::new(cpus).unwrap(), query);
                let [images, tables, headroom, .., _, _] = serving.least;
                let used = budget::total(&[images, tables, headroom])
                    + serving.fixed_bytes()
                    + shukuzo_allocator::mapped_bytes(serving.budget_bytes());
                assert!(used <= query, "{cpus} CPUs, {query} bytes: {used}");
                assert!(serving.working >= budget::LEAST_REQUEST_BYTES);
                assert!(serving.input_bytes() >= 65_454_080 + budget::SMALL_RESERVE_BYTES);
            }
        }
    }

    #[test]
    fn explicit_values_trade_with_each_other_and_never_exceed_the_host() {
        let host = 8 * GIB;
        let asked = |query_memory, connections: Option<u32>| Needs {
            query_memory,
            connections: connections.map(|count| NonZero::new(count).unwrap()),
            ..needs(4)
        };
        let room = host - budget::total(&plan(&needs(4), host).unwrap().node);

        let query = plan(&asked(Some(GIB), None), host).unwrap();
        assert_eq!((query.query_memory, query.connections), (GIB, 10_000));
        let query = plan(&asked(Some(room - (200 << 20)), None), host).unwrap();
        assert_eq!(query.connections, 1044);
        let few = plan(&asked(None, Some(100)), host).unwrap();
        assert_eq!(few.query_memory, room - few.socket_bytes());

        // Explicit options that only fit with the compact head trie fall back across the threshold
        // instead of failing monotonically when a host has more RAM.
        for (available, explicit) in [
            (budget::FULL_HEAD_MIN_BYTES, asked(Some(2400 << 20), None)),
            (4 * GIB, asked(Some(2800 << 20), None)),
            (4 * GIB, asked(Some(GIB), Some(10_000))),
        ] {
            let fitted = plan(&explicit, available).unwrap();
            assert!(fitted.compact_head);
            assert_eq!(fitted.node[0].bytes, budget::NODE_HEAP_COMPACT_BYTES);
            let with_files = plan(&Needs { store_files: 5000, ..explicit }, available).unwrap();
            assert_eq!(with_files.compact_head, fitted.compact_head);
        }

        let compact_room = host
            - (budget::total(&plan(&needs(4), host).unwrap().node)
                - (budget::NODE_HEAP_FULL_BYTES - budget::NODE_HEAP_COMPACT_BYTES));
        for needs in [
            asked(Some(compact_room), None),
            asked(Some(64 << 20), None),
            asked(None, Some(40_000)),
            asked(Some(5 * GIB), Some(13_000)),
        ] {
            assert!(matches!(plan(&needs, host), Err(BudgetError::MemoryExceeded(_))));
        }
    }

    #[test]
    fn connections_fit_the_open_file_limit() {
        let host = &Source::Machine { total: 8 * GIB };
        let plan = |needs: &Needs, limit| MemoryPlan::of(needs, 8 * GIB, host, limit);
        // 500 store files, 4 + 4 + 85 lanes, 6 * 85 statement descriptors, 1,024 for the process.
        assert_eq!(plan(&needs(4), 4096).unwrap().connections, 4096 - 2127);
        let asked = Needs { connections: NonZero::new(5000), ..needs(4) };
        for (needs, limit) in [(asked, 4096), (needs(4), 1024)] {
            let refused = plan(&needs, limit).unwrap_err();
            assert!(matches!(refused, BudgetError::DescriptorsExceeded { .. }), "{refused}");
        }
    }

    #[test]
    fn extreme_needs_are_refused() {
        let extreme = Needs {
            query_memory: Some(usize::MAX),
            connections: NonZero::new(u32::MAX),
            ..needs(64)
        };
        let source = &Source::Machine { total: usize::MAX };
        let plan = |needs: &Needs| MemoryPlan::of(needs, usize::MAX, source, usize::MAX);
        assert!(matches!(plan(&extreme), Err(BudgetError::MemoryExceeded(_))));
        for needs in [
            Needs { store_files: usize::MAX, ..extreme },
            Needs { cpus: NonZero::<usize>::MAX, ..extreme },
        ] {
            assert!(matches!(plan(&needs), Err(BudgetError::DescriptorsExceeded { .. })));
        }
    }
}
