//! Persisting proof bytes and completed query output.

use core::{error, fmt};
use std::fs::File;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use tokio::task::JoinError;

/// Reasons an output is not written.
#[derive(Debug)]
pub enum OutputError {
    /// The output directory refused the temporary file.
    Create {
        /// The output directory.
        directory: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
    /// The operating system refused the output file.
    Io(io::Error),
    /// The blocking task that wrote the output did not complete.
    Join(JoinError),
    /// The output path ends in no file name.
    MissingFileName {
        /// The output path.
        path: PathBuf,
    },
    /// The written file was not moved to its name.
    Persist {
        /// The output path.
        path: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
}

impl fmt::Display for OutputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create { directory, source: _ } => {
                write!(f, "cannot create output in output directory {}", directory.display())
            }
            Self::Io(source) => fmt::Display::fmt(source, f),
            Self::Join(source) => fmt::Display::fmt(source, f),
            Self::MissingFileName { path } => write!(f, "output {} names no file", path.display()),
            Self::Persist { path, source: _ } => {
                write!(f, "cannot persist output {}", path.display())
            }
        }
    }
}

impl error::Error for OutputError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Create { directory: _, source } | Self::Persist { path: _, source } => {
                Some(source)
            }
            Self::Io(source) => error::Error::source(source),
            Self::Join(source) => error::Error::source(source),
            Self::MissingFileName { path: _ } => None,
        }
    }
}

impl From<io::Error> for OutputError {
    fn from(source: io::Error) -> Self {
        Self::Io(source)
    }
}

impl From<JoinError> for OutputError {
    fn from(source: JoinError) -> Self {
        Self::Join(source)
    }
}

pub async fn bytes(path: PathBuf, bytes: Vec<u8>) -> Result<(), OutputError> {
    persist(path, async |mut file| {
        crate::blocking::run(move || file.write_all(&bytes)).await??;
        Ok(())
    })
    .await
}

/// Persists the temporary file only when the operation and its owning future complete.
///
/// # Errors
///
/// Returns the operation's error or the failure to create or persist the file.
pub async fn persist<T, E: From<OutputError>, F: AsyncFnOnce(File) -> Result<T, E>>(
    path: PathBuf,
    operation: F,
) -> Result<T, E> {
    let parent = match path.parent() {
        // reason: `Path::parent` states a bare file name's directory, the current one, as empty.
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        None => return Err(E::from(OutputError::MissingFileName { path })),
    };
    let temporary = tempfile::NamedTempFile::new_in(parent)
        .map_err(|source| OutputError::Create { directory: parent.to_path_buf(), source })?;
    let result = operation(temporary.as_file().try_clone().map_err(OutputError::Io)?).await?;
    shukuzo_store::sync::file(shukuzo_store::sync::issue, temporary.as_file(), temporary.path());
    let _ = temporary
        .persist(&path)
        .map_err(|error| OutputError::Persist { path: path.clone(), source: error.error })?;
    shukuzo_store::sync::directory(shukuzo_store::sync::issue, parent);
    Ok(result)
}
