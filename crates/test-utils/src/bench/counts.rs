//! Exact resource counts of one benchmark package's groups, each sampled in three fresh processes.

use core::fmt;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};

use crate::bench::{self, Scope};

type Group = (&'static str, fn());

/// Benchmark groups by measurement scope.
pub struct Catalogue<'groups> {
    direct: &'groups [Group],
    shared: &'groups [Group],
}

impl<'groups> Catalogue<'groups> {
    /// Lists direct groups before those that share the process.
    pub const fn new(direct: &'groups [Group], shared: &'groups [Group]) -> Self {
        Self { direct, shared }
    }

    fn groups(&self) -> impl Iterator<Item = (Scope, Group)> {
        self.direct
            .iter()
            .copied()
            .map(|group| (Scope::Direct, group))
            .chain(self.shared.iter().copied().map(|group| (Scope::SharedProcess, group)))
    }
}

/// Prints the counts of the groups whose names contain the argument, or of every group.
pub fn main(
    arguments: &[OsString],
    program: io::Result<PathBuf>,
    mut stdout: io::StdoutLock<'_>,
    mut stderr: io::StderrLock<'_>,
    catalogue: &Catalogue<'_>,
) -> ExitCode {
    let result = match program {
        Ok(program) => {
            if let [flag, name] = arguments
                && flag == "--measure"
            {
                if let Some(name) = name.to_str() {
                    if let Some((scope, (group, measure))) =
                        catalogue.groups().find(|(_, (group, _))| name == *group)
                    {
                        // The subject thread writes to its own output and may report a panic.
                        drop(stdout);
                        drop(stderr);
                        bench::subject(group, scope, measure);
                        return ExitCode::SUCCESS;
                    }
                    Err(io::Error::other(format!("unknown benchmark group: {name}")))
                } else {
                    Err(io::Error::other("argument 2 is not valid UTF-8"))
                }
            } else {
                run(&program, arguments, catalogue, &mut stdout, &mut stderr)
            }
        }
        Err(error) => Err(error),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // reason: standard error is the last channel; a failed write has nowhere to be reported.
            writeln!(stderr, "{error}").unwrap_or(());
            ExitCode::FAILURE
        }
    }
}

/// The refusal of a group selection that is not text.
const NOT_TEXT: &str = "argument 1 is not valid UTF-8";

fn run(
    program: &Path,
    arguments: &[OsString],
    catalogue: &Catalogue<'_>,
    output: &mut dyn Write,
    errors: &mut dyn Write,
) -> io::Result<()> {
    let selection = match arguments {
        [] => "",
        [selection] => {
            let Some(text) = selection.to_str() else { return Err(io::Error::other(NOT_TEXT)) };
            text
        }
        _ => return Err(io::Error::other("expected at most one group substring")),
    };
    let mut matched = false;
    let mut exact = true;
    for (_, (group, _)) in catalogue.groups().filter(|(_, (name, _))| name.contains(selection)) {
        matched = true;
        for (name, observation) in observe(program, group, output)? {
            for (field, samples) in observation.varied(&allowed(group, &name)) {
                writeln!(errors, "{group}/{name}\t{field}\t{samples}\tdirect counts vary")?;
                exact = false;
            }
        }
    }
    if !matched {
        return Err(io::Error::other(format!("no matching benchmark group: {selection}")));
    }
    if exact { Ok(()) } else { Err(io::Error::other("direct benchmark counts varied")) }
}

const COUNTERS: [&str; 4] = ["allocations", "allocated_bytes", "reads", "writes"];

type Sample = [u64; COUNTERS.len()];

/// A direct operation whose allocation counters may differ across its samples by at most a
/// measured spread, for a cause outside this repository; every other direct counter repeats.
struct Spread {
    group: &'static str,
    operation: &'static str,
    allocations: u64,
    bytes: u64,
}

// DataFusion's common subexpression elimination keys its candidates by a seeded hash, and some
// seeds add a projection whose 2-byte field metadata is derived again; 39 samples spread at most
// 10 allocations and 20 bytes over 10 iterations.
const SPREADS: [Spread; 2] = [
    Spread { group: "statements", operation: "plan metagraph", allocations: 10, bytes: 20 },
    Spread { group: "statements", operation: "answer metagraph", allocations: 10, bytes: 20 },
];

/// How far each counter of `operation` in `group` may differ across its samples.
fn allowed(group: &str, operation: &str) -> Sample {
    SPREADS
        .iter()
        .find(|spread| spread.group == group && spread.operation == operation)
        .map(|spread| [spread.allocations, spread.bytes, 0, 0])
        .unwrap_or([0; COUNTERS.len()])
}

struct Measurement {
    instructions: u64,
    iterations: u64,
    scope: Scope,
    counts: Sample,
}

struct Observation {
    scope: Scope,
    samples: [Sample; 3],
}

impl Observation {
    /// The counters of a direct operation that differ across its samples by more than `allowed`:
    /// only the operation changes them, so they must repeat exactly unless a spread is named.
    fn varied(&self, allowed: &Sample) -> impl Iterator<Item = (&'static str, Triplet)> {
        COUNTERS
            .into_iter()
            .zip(*allowed)
            .enumerate()
            .filter(|_| self.scope == Scope::Direct)
            .map(|(column, (field, spread))| {
                let samples = self
                    .samples
                    .each_ref()
                    .map(|sample| *sample.get(column).expect("column from the counter table"));
                (field, Triplet(samples), spread)
            })
            .filter(|(_, samples, spread)| samples.spread() > *spread)
            .map(|(field, samples, _)| (field, samples))
    }
}

struct Triplet([u64; 3]);

impl Triplet {
    fn spread(&self) -> u64 {
        let [first, second, third] = self.0;
        first.max(second).max(third) - first.min(second).min(third)
    }
}

impl fmt::Display for Triplet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [first, second, third] = self.0;
        write!(f, "[{first}, {second}, {third}]")
    }
}

/// The scope, iteration count and five counters for each operation in one fresh process.
fn sample(
    program: &Path,
    group: &str,
    report: &mut dyn Write,
) -> io::Result<BTreeMap<String, Measurement>> {
    let output =
        Command::new(program).args(["--measure", group]).stderr(Stdio::inherit()).output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!("{group}: {}", output.status)));
    }
    let mut rows = BTreeMap::new();
    for line in core::str::from_utf8(&output.stdout).map_err(io::Error::other)?.lines() {
        let Some(row) = line.strip_prefix("counts\t") else {
            writeln!(report, "{line}")?;
            continue;
        };
        let (name, fields) = row.split_once('\t').expect("operation and counts");
        let (fields, scope) = fields.rsplit_once('\t').expect("counts and scope");
        let Some(scope) = [Scope::Direct, Scope::SharedProcess]
            .into_iter()
            .find(|candidate| candidate.name() == scope)
        else {
            return Err(io::Error::other(format!("{group}/{name}: unknown scope {scope}")));
        };
        let values = fields
            .split('\t')
            .map(str::parse)
            .collect::<Result<Vec<u64>, _>>()
            .map_err(io::Error::other)?;
        let [instructions, iterations, allocations, bytes, reads, writes] = values.as_slice()
        else {
            return Err(io::Error::other(format!("{group}/{name}: expected six values")));
        };
        let measurement = Measurement {
            instructions: *instructions,
            iterations: *iterations,
            scope,
            counts: [*allocations, *bytes, *reads, *writes],
        };
        if rows.insert(String::from(name), measurement).is_some() {
            return Err(io::Error::other(format!("{group}: duplicate operation {name}")));
        }
    }
    if rows.is_empty() {
        return Err(io::Error::other(format!("{group}: no counts")));
    }
    Ok(rows)
}

/// Samples `group` in three fresh processes and reports each operation's row with the fewest
/// instructions.
fn observe(
    program: &Path,
    group: &str,
    report: &mut dyn Write,
) -> io::Result<BTreeMap<String, Observation>> {
    let first = sample(program, group, report)?;
    let second = sample(program, group, report)?;
    let third = sample(program, group, report)?;
    if first.keys().ne(second.keys()) || first.keys().ne(third.keys()) {
        return Err(io::Error::other(format!("{group}: operations differ across runs")));
    }
    let mut observed = BTreeMap::new();
    for ((name, initial), (middle, last)) in
        first.into_iter().zip(second.into_values().zip(third.into_values()))
    {
        let (iterations, scope) = (initial.iterations, initial.scope);
        if iterations != middle.iterations || iterations != last.iterations {
            return Err(io::Error::other(format!("{group}/{name}: iterations differ across runs")));
        }
        if scope != middle.scope || scope != last.scope {
            return Err(io::Error::other(format!("{group}/{name}: scope differs across runs")));
        }
        let samples = [initial, middle, last];
        let minimum =
            samples.iter().min_by_key(|sample| sample.instructions).expect("three samples");
        let [allocations, bytes, reads, writes] = minimum.counts;
        writeln!(
            report,
            "{group}\tcounts\t{name}\t{}\t{iterations}\t{allocations}\t{bytes}\t{reads}\t{writes}\t{}",
            minimum.instructions,
            scope.name(),
        )?;
        let _ = observed
            .insert(name, Observation { scope, samples: samples.map(|sample| sample.counts) });
    }
    Ok(observed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_direct_counter_that_varies_is_reported() {
        let mut observation = Observation { scope: Scope::Direct, samples: [[1, 2, 3, 4]; 3] };
        assert_eq!(observation.varied(&[0; COUNTERS.len()]).count(), 0);
        observation.samples[2][1] += 1;
        let varied = observation
            .varied(&[0; COUNTERS.len()])
            .map(|(field, samples)| (field, samples.0))
            .collect::<Vec<_>>();
        assert_eq!(varied, [("allocated_bytes", [2, 2, 3])]);
    }

    #[test]
    fn a_named_spread_bounds_only_its_operation_allocations() {
        assert_eq!(allowed("statements", "plan blocks"), [0; COUNTERS.len()]);
        assert_eq!(allowed("history", "plan metagraph"), [0; COUNTERS.len()]);
        let [allocations, bytes, reads, writes] = allowed("statements", "plan metagraph");
        assert!(allocations > 0 && bytes > 0);
        assert_eq!((reads, writes), (0, 0));
        let mut observation = Observation { scope: Scope::Direct, samples: [[100, 1000, 3, 4]; 3] };
        observation.samples[1][0] += allocations;
        observation.samples[2][1] += bytes;
        let spread = [allocations, bytes, reads, writes];
        assert_eq!(observation.varied(&spread).count(), 0);
        observation.samples[0][0] -= 1;
        observation.samples[2][2] += 1;
        let varied = observation.varied(&spread).map(|(field, _)| field).collect::<Vec<_>>();
        assert_eq!(varied, ["allocations", "reads"]);
    }

    #[test]
    fn shared_process_counters_are_not_compared() {
        let mut observation =
            Observation { scope: Scope::SharedProcess, samples: [[1, 2, 3, 4]; 3] };
        observation.samples[0][0] += 1;
        assert_eq!(observation.varied(&[0; COUNTERS.len()]).count(), 0);
    }
}
