//! What a process is made of.

use std::io;
#[cfg(target_os = "macos")]
use std::os::unix::fs::MetadataExt as _;
use std::path::PathBuf;

/// The file of the running program, to take at its start: it never names one that replaced it.
pub fn own_image() -> io::Result<PathBuf> {
    cfg_select! {
        target_os = "linux" => Ok(PathBuf::from("/proc/self/exe")),
        target_os = "macos" => {
            #[expect(
                clippy::disallowed_methods,
                reason = "macOS names the file of a program nowhere else"
            )]
            let file = std::env::current_exe()?.metadata()?;
            Ok(PathBuf::from(format!("/.vol/{}/{}", file.dev(), file.ino())))
        }
    }
}
