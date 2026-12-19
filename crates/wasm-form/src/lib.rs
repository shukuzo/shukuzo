//! Native modules compiled by the node and mapped from its private directory.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entry 1: link Wasmtime native code and set the compiler thread scheduling class"
)]

use std::fs::{self, File};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use wasmtime::{Engine, Module};

/// A private directory of modules for compatible engines.
pub enum Directory {
    /// The store's engine directory.
    Persistent(PathBuf),
    /// Private to an executor without a persistent cache.
    Temporary(tempfile::TempDir),
}

impl Directory {
    /// Names the engine directory without creating it.
    pub fn new(path: PathBuf) -> Self {
        Self::Persistent(path)
    }

    /// A private directory for an executor without a persistent cache.
    pub fn temporary() -> io::Result<Self> {
        tempfile::tempdir().map(Self::Temporary)
    }

    /// The directory containing the modules and their versions.
    pub fn path(&self) -> &Path {
        match self {
            Self::Persistent(path) => path,
            Self::Temporary(directory) => directory.path(),
        }
    }

    /// Installs a compiled module without changing an existing mapping.
    pub fn compile(&self, engine: &Engine, name: &str, wasm: &[u8]) -> wasmtime::Result<Module> {
        self.install(engine, name, wasm)?;
        self.link(engine, name)
    }

    /// Installs a worker module without linking it in the node.
    pub fn install(&self, engine: &Engine, name: &str, wasm: &[u8]) -> wasmtime::Result<()> {
        let bytes = engine.precompile_module(wasm)?;
        fs::create_dir_all(self.path())?;
        self.write(&self.module(name)?, &bytes)?;
        Ok(())
    }

    /// Publishes the version once the module has linked.
    pub fn complete(&self, name: &str, version: &[u8]) -> io::Result<()> {
        self.write(&self.module(name)?.with_extension("version"), version)
    }

    /// Maps a previously compiled module.
    pub fn link(&self, engine: &Engine, name: &str) -> wasmtime::Result<Module> {
        let path = self.module(name)?;
        File::open(&path)
            .map_err(wasmtime::Error::from)
            .and_then(|file| FormFile(file).link(engine))
            .map_err(|error| {
                error.context(format!("failed deserialization for: {}", path.display()))
            })
    }

    /// Opens a compiled form for read-only transfer.
    pub fn open(&self, name: &str) -> io::Result<FormFile> {
        File::open(self.module(name)?).map(FormFile)
    }

    fn module(&self, name: &str) -> io::Result<PathBuf> {
        let file = Path::new(name).file_name().ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.path().join(file).with_extension("cwasm"))
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(self.path())?;
        file.write_all(bytes)?;
        file.as_file().sync_all()?;
        drop(file.persist(path).map_err(|error| error.error)?);
        File::open(self.path())?.sync_all()
    }
}

/// A read-only native module installed by the node.
pub struct FormFile(File);

impl From<FormFile> for File {
    fn from(form: FormFile) -> Self {
        form.0
    }
}

impl FormFile {
    /// Takes a form received on the worker's private socket.
    ///
    /// # Safety
    ///
    /// The file must come from the node's trusted directory and remain immutable for
    /// the lifetime of any module linked from it.
    pub unsafe fn received(file: File) -> Self {
        Self(file)
    }

    /// The descriptor to pass to a worker.
    pub const fn file(&self) -> &File {
        &self.0
    }

    /// Maps the form, retaining its file for copy-on-write initialization.
    pub fn link(self, engine: &Engine) -> wasmtime::Result<Module> {
        // SAFETY: install writes precompile_module's bytes by rename, never modifying
        // an existing mapping. Received files carry the same guarantee.
        unsafe { Module::deserialize_open_file(engine, self.0) }
    }
}

#[cfg(target_os = "linux")]
const MAX_NICE: libc::c_int = 19;

#[cfg(target_os = "linux")]
const NICE_STEP: libc::c_int = 10;

#[cfg(target_os = "linux")]
fn current_nice() -> libc::c_int {
    // SAFETY: __errno_location returns this thread's errno slot; getpriority(PRIO_PROCESS, 0)
    // reads the calling thread's nice value and signals errors via errno when returning -1.
    unsafe {
        *libc::__errno_location() = 0;
        let nice = libc::getpriority(libc::PRIO_PROCESS, 0);
        assert!(
            nice != -1_i32 || io::Error::last_os_error().raw_os_error() == Some(0_i32),
            "a thread can read its own priority"
        );
        nice
    }
}

/// Relative background scheduling weight captured from the node thread.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
pub struct Background(libc::c_int);

/// Relative background scheduling weight captured from the node thread.
#[cfg(not(target_os = "linux"))]
#[derive(Clone, Copy)]
pub struct Background;

/// Captures the calling thread's weight so background peers share one relative priority.
#[cfg(target_os = "linux")]
pub fn capture_background() -> Background {
    Background(current_nice().saturating_add(NICE_STEP).min(MAX_NICE))
}

/// Captures the calling thread's weight so background peers share one relative priority.
#[cfg(not(target_os = "linux"))]
pub const fn capture_background() -> Background {
    Background
}

/// Lowers the calling thread to `weight` without raising its priority.
#[cfg(target_os = "linux")]
pub fn background(weight: Background) -> io::Result<()> {
    let target = weight.0.max(current_nice());
    // SAFETY: PRIO_PROCESS with id zero sets the calling thread's nice value on Linux.
    if unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, target) } != 0_i32 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Lowers the calling thread to `weight` without raising its priority.
#[cfg(target_os = "macos")]
pub fn background(_weight: Background) -> io::Result<()> {
    // SAFETY: the background class accepts relative priority zero for the calling thread.
    let error =
        unsafe { libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_BACKGROUND, 0) };
    if error != 0_i32 {
        return Err(io::Error::from_raw_os_error(error));
    }
    Ok(())
}

/// Lowers the calling thread to `weight` without raising its priority.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub const fn background(_weight: Background) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_received_form_links_from_its_read_only_descriptor() {
        let directory = crate::Directory::temporary().unwrap();
        let engine = wasmtime::Engine::default();
        directory.install(&engine, "empty", b"\0asm\x01\0\0\0").unwrap();
        let file = directory.open("empty").unwrap();
        let descriptor = file.file().try_clone().unwrap();
        drop(file);
        // SAFETY: the read-only descriptor names the immutable module just installed above.
        let received = unsafe { crate::FormFile::received(descriptor) };
        let module = received.link(&engine).unwrap();
        assert_eq!(module.exports().count(), 0);
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn background_applies_on_a_child_thread() {
        let captured = crate::capture_background();
        #[expect(
            clippy::disallowed_methods,
            reason = "isolate thread priority mutation to a child thread"
        )]
        std::thread::spawn(move || crate::background(captured).unwrap()).join().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn background_applies_relative_nice_without_raising_priority() {
        let initial = crate::current_nice();
        let captured = crate::capture_background();
        #[expect(
            clippy::disallowed_methods,
            reason = "isolate thread priority mutation to a child thread"
        )]
        let applied = std::thread::spawn(move || {
            crate::background(captured).unwrap();
            crate::current_nice()
        })
        .join()
        .unwrap();
        assert_eq!(applied, (initial + crate::NICE_STEP).min(crate::MAX_NICE));
        for starting in [initial.max(12), crate::MAX_NICE] {
            #[expect(
                clippy::disallowed_methods,
                reason = "isolate lowered nice setup to a child thread"
            )]
            let outcome = std::thread::spawn(move || {
                // SAFETY: PRIO_PROCESS with id zero lowers only this test thread's nice value.
                assert_eq!(unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, starting) }, 0);
                let weight = crate::capture_background();
                crate::background(weight).unwrap();
                crate::current_nice()
            })
            .join()
            .unwrap();
            assert_eq!(outcome, crate::MAX_NICE);
        }
        // A thread spawned from an already-lowered peer stays at the captured weight.
        #[expect(
            clippy::disallowed_methods,
            reason = "verify lazy spawn from a lowered thread does not stack nice steps"
        )]
        let nested = std::thread::spawn(move || {
            crate::background(captured).unwrap();
            #[expect(
                clippy::disallowed_methods,
                reason = "nested child simulates lazy compiler startup"
            )]
            std::thread::spawn(move || {
                crate::background(captured).unwrap();
                crate::current_nice()
            })
            .join()
            .unwrap()
        })
        .join()
        .unwrap();
        assert_eq!(nested, applied);
    }
}
