//! Compiled runtimes and the versions that commit them.

use core::hash::{BuildHasher as _, BuildHasherDefault};
use std::hash::DefaultHasher;
use std::path::Path;
use std::{fs, io};

use parity_scale_codec::{Decode as _, Encode as _};
use sc_executor::error::WasmError;
use shukuzo_wasm_form::Directory;
use sp_version::RuntimeVersion;
use wasmtime::{Engine, Module};

use crate::Walk;

/// The size of the Blake2-256 identity of a stored blob.
pub(crate) const HASH_BYTES: usize = size_of::<sp_core::H256>();

/// Changes when the binary handed to Wasmtime changes.
pub(crate) const FORM: u8 = 1;

pub(crate) fn directory(root: &Path, engine: &Engine) -> Directory {
    let digest = BuildHasherDefault::<DefaultHasher>::new()
        .hash_one((engine.precompile_compatibility_hash(), FORM));
    Directory::new(root.join(format!("{digest:016x}")))
}

pub(crate) struct Form<'engine> {
    directory: &'engine Directory,
    name: String,
}

impl<'engine> Form<'engine> {
    pub(crate) fn new(directory: &'engine Directory, hash: &[u8; HASH_BYTES], pages: u32) -> Self {
        Self { directory, name: format!("{}-{pages}", hex::encode(hash)) }
    }

    #[expect(
        clippy::option_option,
        reason = "a missing file is distinct from a module without a version"
    )]
    pub(crate) fn version(&self) -> Result<Option<Option<RuntimeVersion>>, WasmError> {
        let path = self.directory.path().join(&self.name).with_extension("version");
        let file = match fs::File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(access(error)),
        };
        // Encode writes both trailing fields even when a legacy Core API would omit them.
        let mut input = parity_scale_codec::IoReader(io::BufReader::new(file));
        let version = if bool::decode(&mut input).map_err(invalid)? {
            Some(RuntimeVersion::decode_with_version_hint(&mut input, Some(4)).map_err(invalid)?)
        } else {
            None
        };
        Ok(Some(version))
    }

    pub(crate) fn compile(&self, engine: &Engine, binary: &[u8]) -> Result<Module, WasmError> {
        tracing::info!(target: "shukuzo::executor", "Compiling runtime {}", self.name);
        self.directory
            .compile(engine, &self.name, binary)
            .map_err(|error| crate::format_module_error(&error))
    }

    pub(crate) fn link(&self, engine: &Engine) -> Result<Module, WasmError> {
        self.directory.link(engine, &self.name).map_err(|error| crate::format_module_error(&error))
    }

    pub(crate) fn complete(&self, version: Option<&RuntimeVersion>) -> Result<(), WasmError> {
        self.directory.complete(&self.name, &version.encode()).map_err(access)
    }
}

fn access<E: core::fmt::Display>(error: E) -> WasmError {
    WasmError::Other(format!("cannot access compiled runtime: {error}"))
}

fn invalid<E: core::fmt::Display>(error: E) -> WasmError {
    WasmError::Other(format!("cannot decode compiled runtime version: {error}"))
}

impl Walk<'_> {
    /// Retains every heap form of a code the store holds.
    pub fn retain(&mut self, hash: &[u8; HASH_BYTES]) {
        let _ = self.kept.insert(hex::encode(hash));
    }

    /// Retains this runtime and returns its version if the form is complete.
    pub fn keep(
        &mut self,
        hash: &[u8; HASH_BYTES],
        pages: Option<u64>,
    ) -> Result<Option<RuntimeVersion>, WasmError> {
        let form = Form::new(self.directory, hash, self.executor.pages(pages));
        self.retain(hash);
        match form.version()? {
            Some(version) => Ok(version),
            None => Ok(None),
        }
    }

    /// Removes earlier engines, interrupted writes and runtimes the store no longer holds.
    pub fn finish(self) -> Result<(), WasmError> {
        let engine = self.directory.path();
        // reason: directory always joins the engine digest onto the executor root.
        let root = engine.parent().expect("the engine is under the executor directory");
        for path in [root, engine] {
            let entries = match fs::read_dir(path) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(access(error)),
            };
            for entry in entries {
                let entry = entry.map_err(access)?;
                let name = entry.path();
                let hash = name
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .and_then(|stem| stem.split_once('-'));
                if name == engine
                    || (path == engine && hash.is_some_and(|(hash, _)| self.kept.contains(hash)))
                {
                    continue;
                }
                if entry.file_type().map_err(access)?.is_dir() {
                    fs::remove_dir_all(name).map_err(access)?;
                } else {
                    fs::remove_file(name).map_err(access)?;
                }
            }
        }
        Ok(())
    }
}
