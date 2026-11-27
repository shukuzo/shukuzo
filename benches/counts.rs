//! Exact resource counts of one benchmark package on the same build target and processor.

use core::fmt;
use shukuzo_test_utils::bench::{self, Scope};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read as _, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};

type Group = (&'static str, fn());

pub(crate) struct Catalogue<'groups> {
    direct: &'groups [Group],
    shared: &'groups [Group],
}

impl<'groups> Catalogue<'groups> {
    pub(crate) const fn new(direct: &'groups [Group], shared: &'groups [Group]) -> Self {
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

struct Reports<'streams> {
    output: &'streams mut dyn Write,
    errors: &'streams mut dyn Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Check,
    Update,
}

/// Checks the package's counts. A substring prints the measurements of matching groups.
pub(crate) fn main(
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
                let mut reports = Reports { output: &mut stdout, errors: &mut stderr };
                run(&program, arguments, catalogue, &mut reports)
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

fn run(
    program: &Path,
    arguments: &[OsString],
    catalogue: &Catalogue<'_>,
    reports: &mut Reports<'_>,
) -> io::Result<()> {
    match arguments {
        [] => compare(program, catalogue, Mode::Check, reports),
        [flag] if flag == "--update-counts" => compare(program, catalogue, Mode::Update, reports),
        [selection] => {
            let Some(selection) = selection.to_str() else {
                return Err(io::Error::other("argument 1 is not valid UTF-8"));
            };
            let mut matched = false;
            for (_, (name, _)) in catalogue.groups() {
                if name.contains(selection) {
                    matched = true;
                    let status = Command::new(program).args(["--measure", name]).status()?;
                    if !status.success() {
                        return Err(io::Error::other(format!("{name}: {status}")));
                    }
                }
            }
            if !matched {
                return Err(io::Error::other(format!("no matching benchmark group: {selection}")));
            }
            Ok(())
        }
        _ => Err(io::Error::other("expected a group substring or --update-counts")),
    }
}

const COUNTERS: [&str; 4] = ["allocations", "allocated_bytes", "reads", "writes"];

type Sample = [u64; COUNTERS.len()];
type Counts = [Option<u64>; COUNTERS.len()];

struct Measurement {
    instructions: u64,
    iterations: u64,
    scope: Scope,
    counts: Sample,
}
type Rows = BTreeMap<String, Counts>;

struct Observation {
    iterations: u64,
    scope: Scope,
    samples: [Sample; 3],
}

impl Observation {
    fn counter(&self, column: usize) -> Triplet {
        Triplet(
            self.samples
                .each_ref()
                .map(|sample| *sample.get(column).expect("column from the counter table")),
        )
    }
}

struct Triplet([u64; 3]);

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

// The generated table is under four MiB. Leave room for the catalogue to grow.
const MAX_TABLE_BYTES: u64 = 64 << 20;
const MAX_STAMP_BYTES: u64 = 1 << 20;

fn read_text(path: &Path, limit: u64) -> io::Result<String> {
    let mut source = File::open(path)?.take(limit + 1);
    let mut bytes = Vec::new();
    let _ = source.read_to_end(&mut bytes)?;
    if source.limit() == 0 {
        return Err(io::Error::other(format!("{} exceeds {limit} bytes", path.display())));
    }
    String::from_utf8(bytes).map_err(io::Error::other)
}

/// A line the kernel exposes for the processor or the current process.
fn field(path: &str, name: &str) -> io::Result<String> {
    let text = read_text(Path::new(path), MAX_STAMP_BYTES)?;
    let found = text.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        if key.trim_ascii() == name { Some(value.trim_ascii()) } else { None }
    });
    let Some(found) = found else {
        return Err(io::Error::other(format!("{path} has no {name}")));
    };
    Ok(String::from(found))
}

/// The running executable supplies its compiler stamp and panic policy.
fn header(program: &Path) -> io::Result<String> {
    if !cfg!(all(
        target_arch = "x86_64",
        target_os = "linux",
        target_env = "gnu",
        panic = "unwind",
        not(debug_assertions)
    )) || !program.parent().is_some_and(|dir| dir.ends_with("production"))
    {
        return Err(io::Error::other("use the x86_64-unknown-linux-gnu production build"));
    }
    let output = Command::new("readelf").args(["-p", ".comment"]).arg(program).output()?;
    let Some(compiler) = core::str::from_utf8(&output.stdout)
        .map_err(io::Error::other)?
        .lines()
        .find_map(|line| line.split_once("rustc version ").map(|(_, version)| version))
    else {
        return Err(io::Error::other("executable has no rustc version stamp"));
    };
    let cpu = field("/proc/cpuinfo", "model name")?;
    let cpus = field("/proc/self/status", "Cpus_allowed_list")?;
    Ok(format!(
        "# x86_64-unknown-linux-gnu production unwind; rustc {compiler}; {cpu}; CPUs {cpus}\n{}\tpackage\tgroup\toperation\n",
        COUNTERS.join("\t")
    ))
}

/// Samples each group in three fresh processes and reports the row with the fewest instructions.
fn observe(
    program: &Path,
    catalogue: &Catalogue<'_>,
    prefix: &str,
    report: &mut dyn Write,
) -> io::Result<BTreeMap<String, Observation>> {
    let mut current = BTreeMap::new();
    for (_, (group, _)) in catalogue.groups() {
        let first = sample(program, group, report)?;
        let second = sample(program, group, report)?;
        let third = sample(program, group, report)?;
        if first.keys().ne(second.keys()) || first.keys().ne(third.keys()) {
            return Err(io::Error::other(format!("{group}: operations differ across runs")));
        }
        for ((name, initial), (middle, last)) in
            first.into_iter().zip(second.into_values().zip(third.into_values()))
        {
            let (iterations, scope) = (initial.iterations, initial.scope);
            if iterations != middle.iterations || iterations != last.iterations {
                return Err(io::Error::other(format!(
                    "{group}/{name}: iterations differ across runs"
                )));
            }
            if scope != middle.scope || scope != last.scope {
                return Err(io::Error::other(format!("{group}/{name}: scope differs across runs")));
            }
            let key = format!("{prefix}{group}\t{name}");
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
            let observation =
                Observation { iterations, scope, samples: samples.map(|sample| sample.counts) };
            if current.insert(key, observation).is_some() {
                return Err(io::Error::other(format!("{group}/{name}: duplicate benchmark")));
            }
        }
    }
    Ok(current)
}

impl Triplet {
    /// A resource count must repeat within the triplet.
    fn count(&self) -> Option<u64> {
        let [first, second, third] = self.0;
        if first == second && first == third { Some(first) } else { None }
    }
}

fn qualify(
    first: BTreeMap<String, Observation>,
    second: BTreeMap<String, Observation>,
    errors: &mut dyn Write,
) -> io::Result<Rows> {
    if first.keys().ne(second.keys()) {
        return Err(io::Error::other("benchmark rows differ across the two triplets"));
    }
    let mut rows = BTreeMap::new();
    let mut repeatable = true;
    for ((key, initial), replay) in first.into_iter().zip(second.into_values()) {
        if initial.iterations != replay.iterations {
            return Err(io::Error::other(format!("{key}: iterations differ across triplets")));
        }
        if initial.scope != replay.scope {
            return Err(io::Error::other(format!("{key}: scope differs across triplets")));
        }
        let mut counts = [None; COUNTERS.len()];
        if initial.scope == Scope::Direct {
            for (column, (field, destination)) in COUNTERS.into_iter().zip(&mut counts).enumerate()
            {
                let initial = initial.counter(column);
                let replay = replay.counter(column);
                let value = initial.count().filter(|value| Some(*value) == replay.count());
                if value.is_none() {
                    writeln!(errors, "{key}\t{field}\t{initial}\t{replay}\tdirect counts vary")?;
                    repeatable = false;
                }
                *destination = value;
            }
        }
        let _ = rows.insert(key, counts);
    }
    if repeatable { Ok(rows) } else { Err(io::Error::other("direct benchmark counts varied")) }
}

fn read_rows(contents: &str) -> io::Result<Rows> {
    let mut rows = BTreeMap::new();
    for line in contents.lines() {
        let mut identity = line.rsplitn(4, '\t');
        let (Some(operation), Some(group), Some(package), Some(record)) =
            (identity.next(), identity.next(), identity.next(), identity.next())
        else {
            return Err(io::Error::other(format!("invalid counts row: {line}")));
        };
        let key = format!("{package}\t{group}\t{operation}");
        let mut fields = record.split('\t');
        let mut counts = [None; COUNTERS.len()];
        for count in &mut counts {
            let Some(field) = fields.next() else {
                return Err(io::Error::other(format!("expected four counters: {line}")));
            };
            if !field.is_empty() {
                *count = Some(field.parse().map_err(io::Error::other)?);
            }
        }
        if fields.next().is_some() {
            return Err(io::Error::other(format!("expected four counters: {line}")));
        }
        if rows.insert(key, counts).is_some() {
            return Err(io::Error::other(format!("duplicate counts row: {line}")));
        }
    }
    Ok(rows)
}

fn write_row(output: &mut dyn Write, key: &str, counts: &Counts) -> io::Result<()> {
    for field in counts {
        if let Some(value) = field {
            write!(output, "{value}")?;
        }
        output.write_all(b"\t")?;
    }
    writeln!(output, "{key}")
}

fn check(
    previous: &Rows,
    current: &BTreeMap<String, Observation>,
    reports: &mut Reports<'_>,
) -> io::Result<()> {
    let mut matches = true;
    let mut skipped = 0_usize;
    for (key, observation) in current {
        let Some(expected_row) = previous.get(key) else {
            let counts = match observation.scope {
                Scope::Direct => core::array::from_fn(|column| observation.counter(column).count()),
                Scope::SharedProcess => [None; COUNTERS.len()],
            };
            write!(reports.errors, "+ ")?;
            write_row(reports.errors, key, &counts)?;
            matches = false;
            continue;
        };
        for (column, (field, expected)) in COUNTERS.into_iter().zip(expected_row).enumerate() {
            match (observation.scope, *expected) {
                (Scope::SharedProcess, None) => skipped += 1,
                (Scope::SharedProcess, Some(value)) => {
                    writeln!(reports.errors, "{key}\t{field}\tshared-process row forbids {value}")?;
                    matches = false;
                }
                (Scope::Direct, None) => {
                    writeln!(reports.errors, "{key}\t{field}\tdirect row requires a count")?;
                    matches = false;
                }
                (Scope::Direct, Some(value)) => {
                    let samples = observation.counter(column);
                    if samples.count() != Some(value) {
                        writeln!(
                            reports.errors,
                            "{key}\t{field}\texpected {value}\tmeasured {samples}"
                        )?;
                        matches = false;
                    }
                }
            }
        }
    }
    for (key, counts) in previous {
        if !current.contains_key(key) {
            write!(reports.errors, "- ")?;
            write_row(reports.errors, key, counts)?;
            matches = false;
        }
    }
    writeln!(reports.output, "{skipped} empty counter fields were not compared")?;
    if matches { Ok(()) } else { Err(io::Error::other("benchmark counts differ")) }
}

fn compare(
    program: &Path,
    catalogue: &Catalogue<'_>,
    mode: Mode,
    reports: &mut Reports<'_>,
) -> io::Result<()> {
    let header = header(program)?;
    let package =
        program.file_name().and_then(|name| name.to_str()).expect("benchmark binary name");
    let prefix = format!("{package}\t");
    let directory = Path::new("benches");
    let table = directory.join("counts.tsv");
    let lock = File::open(directory)?;
    lock.lock()?;
    let old = match read_text(&table, MAX_TABLE_BYTES) {
        Ok(text) => text,
        Err(error) if mode == Mode::Update && error.kind() == io::ErrorKind::NotFound => {
            header.clone()
        }
        Err(error) => return Err(error),
    };
    let Some(old) = old.strip_prefix(&header) else {
        return Err(io::Error::other(
            "counts target, toolchain, processor, CPU selection or columns differ",
        ));
    };
    let (previous, mut others): (Rows, Rows) =
        read_rows(old)?.into_iter().partition(|(key, _)| key.starts_with(&prefix));
    let current = observe(program, catalogue, &prefix, reports.output)?;
    if mode == Mode::Update {
        let replay = observe(program, catalogue, &prefix, reports.output)?;
        others.extend(qualify(current, replay, reports.errors)?);
        // The directory lock also owns a previous interrupted replacement.
        let pending = directory.join(".counts.tsv.new");
        match fs::remove_file(&pending) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        let mut file = File::create_new(&pending)?;
        file.write_all(header.as_bytes())?;
        for (key, counts) in others {
            write_row(&mut file, &key, &counts)?;
        }
        file.sync_all()?;
        fs::rename(pending, table)?;
        lock.sync_all()?;
    } else {
        check(&previous, &current, reports)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Counts, Observation, Reports, Scope, check, qualify};
    use std::collections::BTreeMap;
    use std::io;

    const KEY: &str = "package\tgroup\toperation";
    const EXACT: Counts = [Some(1), Some(2), Some(3), Some(4)];
    const EMPTY: Counts = [None; 4];

    fn observed(scope: Scope) -> BTreeMap<String, Observation> {
        BTreeMap::from([(
            String::from(KEY),
            Observation { iterations: 2, scope, samples: [[1, 2, 3, 4]; 3] },
        )])
    }

    fn check_rows(
        previous: &BTreeMap<String, Counts>,
        current: &BTreeMap<String, Observation>,
    ) -> io::Result<()> {
        let mut reports = Reports { output: &mut io::sink(), errors: &mut io::sink() };
        check(previous, current, &mut reports)
    }

    #[test]
    fn shared_process_row_rejects_a_populated_field() {
        let row = [None, Some(2), None, None];
        let previous = BTreeMap::from([(String::from(KEY), row)]);
        assert!(check_rows(&previous, &observed(Scope::SharedProcess)).is_err());
    }

    #[test]
    fn direct_row_rejects_a_missing_field() {
        let row = [None, Some(2), Some(3), Some(4)];
        let previous = BTreeMap::from([(String::from(KEY), row)]);
        assert!(check_rows(&previous, &observed(Scope::Direct)).is_err());
    }

    #[test]
    fn check_rejects_a_missing_row() {
        assert!(check_rows(&BTreeMap::new(), &observed(Scope::Direct)).is_err());
    }

    #[test]
    fn check_rejects_a_stale_row() {
        let previous = BTreeMap::from([(String::from(KEY), EXACT)]);
        assert!(check_rows(&previous, &BTreeMap::new()).is_err());
    }

    #[test]
    fn direct_row_compares_resources_exactly() {
        let previous = BTreeMap::from([(String::from(KEY), EXACT)]);
        check_rows(&previous, &observed(Scope::Direct)).unwrap();
        let row = [Some(2), Some(2), Some(3), Some(4)];
        let different = BTreeMap::from([(String::from(KEY), row)]);
        assert!(check_rows(&different, &observed(Scope::Direct)).is_err());
    }

    #[test]
    fn shared_process_row_accepts_all_fields_empty() {
        let previous = BTreeMap::from([(String::from(KEY), EMPTY)]);
        check_rows(&previous, &observed(Scope::SharedProcess)).unwrap();
    }

    #[test]
    fn update_rejects_a_direct_counter_that_varies() {
        let mut later = observed(Scope::Direct);
        later.get_mut(KEY).unwrap().samples[0][0] += 1;
        let error = qualify(observed(Scope::Direct), later, &mut io::sink()).unwrap_err();
        assert_eq!(format!("{error}"), "direct benchmark counts varied");
    }
}
