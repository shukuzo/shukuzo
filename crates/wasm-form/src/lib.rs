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

/// Selects background scheduling on the compiler thread alone.
pub fn idle() -> io::Result<()> {
    cfg_select! {
        target_os = "linux" => {
            let param = libc::sched_param { sched_priority: 0 };
            // SAFETY: zero selects the calling thread and SCHED_IDLE takes priority zero.
            if unsafe { libc::sched_setscheduler(0, libc::SCHED_IDLE, &raw const param) } != 0_i32 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        target_os = "macos" => {
            // SAFETY: the background class accepts relative priority zero for the calling thread.
            let error = unsafe {
                libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_BACKGROUND, 0)
            };
            if error != 0_i32 {
                return Err(io::Error::from_raw_os_error(error));
            }
            Ok(())
        }
        _ => Err(io::Error::from(io::ErrorKind::Unsupported)),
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
}
