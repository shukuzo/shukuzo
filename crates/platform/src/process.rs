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

#[cfg(target_os = "macos")]
unsafe extern "C" {
    // In the `libc` crate it returns no null, which it does when no hook was there.
    fn pthread_introspection_hook_install(
        hook: libc::pthread_introspection_hook_t,
    ) -> Option<libc::pthread_introspection_hook_t>;
}

/// What a thread does before its own code.
pub trait Begin {
    /// Does it on the calling thread.
    fn begin();
}

/// Has every thread begin with `B` from now on, and returns whether the system does that. Only
/// macOS can.
pub fn begin_threads<B: Begin>() -> bool {
    cfg_select! {
        target_os = "linux" => false,
        target_os = "macos" => {
            // SAFETY: `observe` takes all that the system tells of a thread, at any time.
            let _ = unsafe { pthread_introspection_hook_install(observe::<B>) };
            true
        }
    }
}

#[cfg(target_os = "macos")]
extern "C" fn observe<B: Begin>(
    event: libc::c_uint,
    _thread: libc::pthread_t,
    _stack: *mut libc::c_void,
    _bytes: usize,
) {
    if event == libc::PTHREAD_INTROSPECTION_THREAD_START {
        B::begin();
    }
}
