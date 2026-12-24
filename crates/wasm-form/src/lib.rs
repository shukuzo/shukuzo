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

/// Nice steps between the node's own threads and their peers.
const PEER_STEPS: i32 = 10;

/// The scheduling weight of the threads and processes that work beside the node's own, so that
/// import and consensus run first.
#[derive(Debug, Clone, Copy)]
pub struct PeerWeight(i32);

impl PeerWeight {
    /// The weight below the calling thread's.
    pub fn below_caller() -> Self {
        // reason: a thread can always read its own priority.
        let caller = rustix::process::getpriority_process(None).expect("a thread has a priority");
        Self(caller + PEER_STEPS)
    }

    /// Lowers the calling thread, at most to the lowest priority. Elsewhere than on Linux, where a
    /// node runs, a priority belongs to the whole process and stays.
    pub fn take(self) -> io::Result<()> {
        if cfg!(target_os = "linux") {
            rustix::process::setpriority_process(None, self.0)?;
        }
        Ok(())
    }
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

    #[cfg(target_os = "linux")]
    #[test]
    fn a_thread_takes_the_weight_below_its_caller() {
        let nice = || rustix::process::getpriority_process(None).unwrap();
        let caller = nice();
        let weight = crate::PeerWeight::below_caller();
        #[expect(
            clippy::disallowed_methods,
            reason = "isolate the lowered priority to a child thread"
        )]
        std::thread::spawn(move || {
            for _ in 0..2 {
                weight.take().unwrap();
                assert_eq!(nice(), (caller + 10).min(19));
            }
            for _ in 0..4 {
                crate::PeerWeight::below_caller().take().unwrap();
            }
            assert_eq!(nice(), 19);
        })
        .join()
        .unwrap();
        assert_eq!(nice(), caller);
    }
}
