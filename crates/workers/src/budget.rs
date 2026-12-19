//! Default query memory budget derived from machine memory and cgroup v2 limits.

use core::fmt;
use std::fs::File;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};

/// Memory reserved for the node process outside the query worker pool.
pub const NODE_BYTES: usize = 2 << 30;

/// Maximum bytes read from small procfs and cgroup control files.
const CONTROL_READ_BYTES: usize = 16 << 10;

/// Failure to determine the query memory budget from host limits or `--query-memory`.
#[derive(Debug)]
pub enum BudgetError {
    /// A cgroup v2 limit file contained an unparseable byte count.
    CgroupLimitInvalid {
        /// Path of the malformed control file.
        path: PathBuf,
    },
    /// Explicit `--query-memory` exceeded the memory available after [`NODE_BYTES`].
    ExceedsAvailable {
        /// Byte count requested by `--query-memory`.
        requested: usize,
        /// Maximum query memory available from host or cgroup limits less [`NODE_BYTES`].
        available: usize,
        /// Source of `available`.
        source: Source,
    },
    /// Reading a procfs or cgroup control file failed.
    Io(io::Error),
    /// `/proc/meminfo` contained an unparseable or overflowing `MemTotal:` value.
    MemTotalInvalid,
    /// `/proc/meminfo` did not contain a `MemTotal:` entry.
    MemTotalMissing,
    /// `--query-memory` was passed on a platform where query memory is not bounded.
    UnsupportedPlatform,
}

impl fmt::Display for BudgetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::MemTotalMissing => f.write_str("MemTotal not found in /proc/meminfo"),
            Self::MemTotalInvalid => f.write_str("invalid MemTotal in /proc/meminfo"),
            Self::CgroupLimitInvalid { path } => {
                write!(f, "invalid cgroup memory limit in {}", path.display())
            }
            Self::ExceedsAvailable { requested, available, source } => write!(
                f,
                "--query-memory ({requested} bytes) exceeds available query memory \
                 ({available} bytes from {source})"
            ),
            Self::UnsupportedPlatform => f.write_str(
                "--query-memory is only supported on Linux; query memory is not bounded on this platform",
            ),
        }
    }
}

impl core::error::Error for BudgetError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::MemTotalMissing
            | Self::MemTotalInvalid
            | Self::CgroupLimitInvalid { path: _ }
            | Self::ExceedsAvailable { requested: _, available: _, source: _ }
            | Self::UnsupportedPlatform => None,
        }
    }
}

impl From<io::Error> for BudgetError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// How the node's query memory budget was determined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// Explicitly supplied via `--query-memory`.
    Option,
    /// Derived from machine memory (`/proc/meminfo`) less [`NODE_BYTES`].
    Machine {
        /// Total machine memory in bytes.
        total: usize,
    },
    /// Derived from a cgroup v2 `memory.max` limit less [`NODE_BYTES`].
    CgroupMax {
        /// Smallest cgroup v2 `memory.max` in bytes.
        limit: usize,
    },
    /// Derived from a cgroup v2 `memory.high` limit less [`NODE_BYTES`].
    CgroupHigh {
        /// Smallest cgroup v2 `memory.high` in bytes.
        limit: usize,
    },
    /// Query memory is not bounded on this platform.
    Unbounded,
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Option => f.write_str("--query-memory"),
            Self::Machine { total } => {
                write!(f, "machine memory ({total} bytes) less {NODE_BYTES}-byte node reserve")
            }
            Self::CgroupMax { limit } => {
                write!(f, "cgroup memory.max ({limit} bytes) less {NODE_BYTES}-byte node reserve")
            }
            Self::CgroupHigh { limit } => {
                write!(f, "cgroup memory.high ({limit} bytes) less {NODE_BYTES}-byte node reserve")
            }
            Self::Unbounded => f.write_str("unbounded on this platform"),
        }
    }
}

#[derive(Clone, Copy)]
enum Enforcement {
    Bounded,
    Unbounded,
}

/// Resolves the query memory budget and its source on this platform.
pub fn resolve(explicit: Option<usize>) -> Result<(usize, Source), BudgetError> {
    let enforcement =
        if cfg!(target_os = "linux") { Enforcement::Bounded } else { Enforcement::Unbounded };
    resolve_with(
        enforcement,
        explicit,
        Path::new("/proc/meminfo"),
        Path::new("/proc/self/cgroup"),
        Path::new("/sys/fs/cgroup"),
    )
}

fn resolve_with(
    enforcement: Enforcement,
    explicit: Option<usize>,
    meminfo: &Path,
    cgroup_file: &Path,
    cgroup_root: &Path,
) -> Result<(usize, Source), BudgetError> {
    if matches!(enforcement, Enforcement::Unbounded) {
        if explicit.is_some() {
            return Err(BudgetError::UnsupportedPlatform);
        }
        return Ok((0, Source::Unbounded));
    }
    let (derived, source) = resolve_from(meminfo, cgroup_file, cgroup_root)?;
    match explicit {
        Some(requested) if requested > derived => {
            Err(BudgetError::ExceedsAvailable { requested, available: derived, source })
        }
        Some(requested) => Ok((requested, Source::Option)),
        None => Ok((derived, source)),
    }
}

fn read_bounded(path: &Path) -> io::Result<String> {
    let file = File::open(path)?;
    let mut text = String::new();
    let mut limited = file.take(u64::try_from(CONTROL_READ_BYTES).unwrap_or(u64::MAX));
    let _ = limited.read_to_string(&mut text)?;
    Ok(text)
}

fn parse_meminfo(text: &str) -> Result<usize, BudgetError> {
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let Some(token) = rest.split_ascii_whitespace().next() else {
                return Err(BudgetError::MemTotalInvalid);
            };
            let Ok(kib) = token.parse::<u64>() else { return Err(BudgetError::MemTotalInvalid) };
            let Some(bytes) = kib.checked_mul(1024) else {
                return Err(BudgetError::MemTotalInvalid);
            };
            let Ok(bytes) = usize::try_from(bytes) else {
                return Err(BudgetError::MemTotalInvalid);
            };
            return Ok(bytes);
        }
    }
    Err(BudgetError::MemTotalMissing)
}

fn parse_cgroup_v2_path(text: &str) -> Option<&str> {
    for line in text.lines() {
        if let Some(path) = line.strip_prefix("0::") {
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
    let trimmed = text.trim_ascii();
    if trimmed.is_empty() || trimmed == "max" {
        return Ok(None);
    }
    let Ok(parsed) = trimmed.parse::<u64>() else {
        return Err(BudgetError::CgroupLimitInvalid { path: path.to_path_buf() });
    };
    Ok(Some(usize::try_from(parsed).unwrap_or(usize::MAX)))
}

fn resolve_from(
    meminfo: &Path,
    cgroup_file: &Path,
    cgroup_root: &Path,
) -> Result<(usize, Source), BudgetError> {
    let machine = parse_meminfo(&read_bounded(meminfo)?)?;
    let mut best = machine;
    let mut source = Source::Machine { total: machine };
    if cgroup_root.join("cgroup.controllers").exists()
        && let Ok(cgroup_text) = read_bounded(cgroup_file)
        && let Some(relative) = parse_cgroup_v2_path(&cgroup_text)
    {
        let mut current = PathBuf::from(cgroup_root);
        let trimmed = relative.trim_start_matches('/');
        if !trimmed.is_empty() {
            current.push(trimmed);
        }
        // Bound: walks from the process's cgroup directory up to cgroup_root.
        loop {
            if let Some(limit) = read_cgroup_limit(&current.join("memory.max"))?
                && limit < best
            {
                best = limit;
                source = Source::CgroupMax { limit };
            }
            if let Some(limit) = read_cgroup_limit(&current.join("memory.high"))?
                && limit < best
            {
                best = limit;
                source = Source::CgroupHigh { limit };
            }
            if current == cgroup_root {
                break;
            }
            let Some(parent) = current.parent() else { break };
            current = parent.to_path_buf();
        }
    }
    Ok((best.saturating_sub(NODE_BYTES), source))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use crate::budget::{self, Source};

    #[test]
    fn picks_smallest_of_machine_and_cgroup_v2_ancestors() {
        let dir = tempfile::tempdir().unwrap();
        let meminfo = dir.path().join("meminfo");
        let cgroup_file = dir.path().join("cgroup");
        let root = dir.path().join("sys_cgroup");
        let parent = root.join("user.slice");
        let leaf = parent.join("shukuzo.service");
        fs::create_dir_all(&leaf).unwrap();
        fs::write(root.join("cgroup.controllers"), "cpu memory\n").unwrap();
        // 32 GiB machine memory.
        fs::write(&meminfo, "MemTotal:       33554432 kB\nMemFree:        1000 kB\n").unwrap();
        fs::write(&cgroup_file, "0::/user.slice/shukuzo.service\n").unwrap();

        // No cgroup limits -> machine memory.
        let (limit, source) = budget::resolve_from(&meminfo, &cgroup_file, &root).unwrap();
        assert_eq!(limit, (32 << 30) - budget::NODE_BYTES);
        assert_eq!(source, Source::Machine { total: 32 << 30 });

        // Parent memory.max = 16 GiB, leaf memory.max = max -> picks parent 16 GiB.
        fs::write(parent.join("memory.max"), format!("{}\n", 16_u64 << 30)).unwrap();
        fs::write(leaf.join("memory.max"), "max\n").unwrap();
        let (limit, source) = budget::resolve_from(&meminfo, &cgroup_file, &root).unwrap();
        assert_eq!(limit, (16 << 30) - budget::NODE_BYTES);
        assert_eq!(source, Source::CgroupMax { limit: 16 << 30 });

        // Leaf memory.high = 10 GiB -> picks leaf memory.high.
        fs::write(leaf.join("memory.high"), format!("{}\n", 10_u64 << 30)).unwrap();
        let (limit, source) = budget::resolve_from(&meminfo, &cgroup_file, &root).unwrap();
        assert_eq!(limit, (10 << 30) - budget::NODE_BYTES);
        assert_eq!(source, Source::CgroupHigh { limit: 10 << 30 });

        // Machine smaller than cgroup -> picks machine.
        fs::write(&meminfo, "MemTotal:        8388608 kB\n").unwrap();
        let (limit, source) = budget::resolve_from(&meminfo, &cgroup_file, &root).unwrap();
        assert_eq!(limit, (8 << 30) - budget::NODE_BYTES);
        assert_eq!(source, Source::Machine { total: 8 << 30 });

        // cgroup v1 line only -> ignores cgroup, uses machine.
        fs::write(&cgroup_file, "1:memory:/docker/abc\n").unwrap();
        fs::write(&meminfo, "MemTotal:       33554432 kB\n").unwrap();
        let (limit, source) = budget::resolve_from(&meminfo, &cgroup_file, &root).unwrap();
        assert_eq!(limit, (32 << 30) - budget::NODE_BYTES);
        assert_eq!(source, Source::Machine { total: 32 << 30 });
    }

    #[test]
    fn explicit_budget_cannot_exceed_available_or_run_off_linux() {
        let dir = tempfile::tempdir().unwrap();
        let meminfo = dir.path().join("meminfo");
        let cgroup_file = dir.path().join("cgroup");
        let root = dir.path().join("sys_cgroup");
        fs::create_dir_all(&root).unwrap();
        // 8 GiB machine memory -> 6 GiB available after NODE_BYTES.
        fs::write(&meminfo, "MemTotal:        8388608 kB\n").unwrap();
        fs::write(&cgroup_file, "0::/\n").unwrap();

        let available = (8 << 30) - budget::NODE_BYTES;
        assert_eq!(
            budget::resolve_with(
                budget::Enforcement::Bounded,
                Some(available),
                &meminfo,
                &cgroup_file,
                &root
            )
            .unwrap(),
            (available, Source::Option)
        );
        assert_eq!(
            budget::resolve_with(
                budget::Enforcement::Bounded,
                Some(1 << 30),
                &meminfo,
                &cgroup_file,
                &root
            )
            .unwrap(),
            (1 << 30, Source::Option)
        );
        let too_large = budget::resolve_with(
            budget::Enforcement::Bounded,
            Some(available + 1),
            &meminfo,
            &cgroup_file,
            &root,
        )
        .unwrap_err();
        assert!(
            matches!(
                too_large,
                budget::BudgetError::ExceedsAvailable { requested, available: avail, .. }
                    if requested == available + 1 && avail == available
            ),
            "{too_large}"
        );

        assert_eq!(
            budget::resolve_with(
                budget::Enforcement::Unbounded,
                None,
                &meminfo,
                &cgroup_file,
                &root
            )
            .unwrap(),
            (0, Source::Unbounded)
        );
        let off_linux = budget::resolve_with(
            budget::Enforcement::Unbounded,
            Some(1 << 30),
            &meminfo,
            &cgroup_file,
            &root,
        )
        .unwrap_err();
        assert!(matches!(off_linux, budget::BudgetError::UnsupportedPlatform), "{off_linux}");
    }
}
