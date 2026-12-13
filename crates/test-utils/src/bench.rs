//! Whole-window counts for one hot-path operation and the workers it starts.
//!
//! Each benchmark group runs alone in a fresh process. The benchmark opens its
//! inherited instruction counter before starting the group's workers and warms
//! each operation once before measuring it.

use crate::allocations;
use core::cell::Cell;
use core::hint::black_box;
use std::io;

pub mod counts;

/// A scratch store directory with a staging area for history files.
pub fn store_directory() -> crate::directory::Scratch {
    let directory = crate::directory::scratch();
    std::fs::create_dir(directory.path().join("pending"))
        .expect("the pending directory is created");
    directory
}

/// Which measurements can be checked for one subject.
///
/// * `Direct` checks all four resource counters because only the subject can change them.
/// * `SharedProcess` checks no counters because independent work can change them.
///
/// Both scopes report retired instructions and resources. `Direct` is the default.
/// The three fresh confirming runs check that Direct subjects reproduce all four resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Only the subject's work is visible.
    Direct,
    /// A client, assembled service, cache worker or other independent actor can do work.
    SharedProcess,
}

thread_local! {
    static SCOPE: Cell<Scope> = const { Cell::new(Scope::Direct) };
}

/// A group may join a one-thread rayon pool, which a thread can do only once.
pub fn subject(subject: &str, measurement: Scope, benchmarks: impl FnOnce() + Send) {
    #[expect(
        clippy::disallowed_methods,
        reason = "a benchmark subject runs on a thread it owns until it returns"
    )]
    std::thread::scope(|scope| {
        let _ = std::thread::Builder::new()
            .name(subject.to_owned())
            .spawn_scoped(scope, || {
                let _ = counter::subject().expect("the subject instruction counter");
                SCOPE.set(measurement);
                benchmarks();
            })
            .expect("a thread for the subject");
    });
}

/// Warms `operation` once, runs it `iterations` times, and reports the retired
/// instructions, allocation calls, allocated bytes, read calls and write calls.
pub fn bench<T>(name: &str, iterations: u32, operation: impl FnMut() -> T) {
    SCOPE.get().measure(name, iterations, operation);
}

impl Scope {
    /// The scope label in the benchmark output.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::SharedProcess => "shared-process",
        }
    }

    /// Measures a subject with the scope its fixture imposes.
    pub fn measure<T>(self, name: &str, iterations: u32, mut operation: impl FnMut() -> T) {
        assert!(!name.contains(['\t', '\n', '\r']), "operation name must fit one field");
        let _ = black_box(operation());

        let (reads_before, writes_before) = io_counts().expect("the process I/O counters");
        let calls_before = allocations::process().expect("the counting allocator");
        let (instructions_before, start_reads) =
            counter::subject().expect("the subject instruction counter");
        for _ in 0..iterations {
            let _ = black_box(operation());
        }
        let (instructions, end_reads) =
            counter::subject().expect("the subject instruction counter");
        let calls = allocations::process().expect("the counting allocator").since(calls_before);
        let (reads, writes) = io_counts().expect("the process I/O counters");
        let instructions = instructions - instructions_before;
        // The first /proc read and both instruction samples belong to this window.
        let reads = (reads - reads_before)
            .checked_sub(1 + start_reads + end_reads)
            .expect("the process counters include the measurement reads");
        let writes = writes - writes_before;
        let allocations = calls.allocations;
        let bytes = calls.bytes;
        println!(
            "counts\t{name}\t{instructions}\t{iterations}\t{allocations}\t{bytes}\t{reads}\t{writes}\t{}",
            self.name(),
        );
    }
}

/// The read and write calls of every thread of the process from `/proc/self/io`.
/// Mapped pages do not count. Child processes' counts join when they are waited for.
fn io_counts() -> io::Result<(u64, u64)> {
    use std::io::Read as _;
    let mut content = [0; 512];
    let length = std::fs::File::open("/proc/self/io")
        .and_then(|mut file| file.read(&mut content))
        .map_err(|error| io::Error::new(error.kind(), format!("/proc/self/io: {error}")))?;
    let Some(content) = content.get(..length).filter(|content| content.len() < 512) else {
        return Err(io::Error::other("/proc/self/io is longer than one read"));
    };
    let text = core::str::from_utf8(content).map_err(io::Error::other)?;
    let field = |name: &str| -> io::Result<u64> {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(": "))
            .ok_or_else(|| io::Error::other(format!("/proc/self/io has no {name}")))?
            .parse()
            .map_err(io::Error::other)
    };
    Ok((field("syscr")?, field("syscw")?))
}

mod counter;
