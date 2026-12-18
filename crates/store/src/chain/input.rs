//! A chain spec's client fields, genesis and exact source digest.

use core::fmt;
use std::collections::BTreeMap;
use std::io::{self, Read};

use parity_scale_codec::Encode as _;
use serde::de::Error as _;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use shukuzo_executor::Executor;
use sp_core::H256;
use sp_state_machine::BasicExternalities;
use sp_storage::{ChildInfo, Storage, StorageChild, StorageData, StorageKey};

use crate::StoreError;
use crate::chain::Document;
use crate::chain::input::wire::{Genesis, Settings, Spec};
use crate::runtime::Code;

#[expect(
    clippy::disallowed_methods,
    reason = "serde's derive buffers flattened runtime settings with to_string and to_vec"
)]
mod wire;

impl Settings {
    fn build(self, code: Vec<u8>, executor: &Executor) -> Result<Storage, StoreError> {
        let runtime = Code::try_new(&code, executor)?;
        let config = match self {
            Self::Config(config) => config,
            Self::Patch(patch) => {
                let response = runtime.call_with(
                    &mut BasicExternalities::new_empty(),
                    &crate::runtime::OFFCHAIN,
                    "GenesisBuilder_get_preset",
                    &Option::<String>::None.encode(),
                )?;
                let preset: Option<Vec<u8>> = shukuzo_core::scale::decode_all(&response)?;
                let mut config =
                    serde_json::from_slice(&preset.ok_or(StoreError::UnsupportedGenesis)?)?;
                sc_chain_spec::json_merge(&mut config, patch);
                config
            }
        };
        let mut state = BasicExternalities::new_empty();
        let response = runtime.call_with(
            &mut state,
            &crate::runtime::OFFCHAIN,
            "GenesisBuilder_build_state",
            &serde_json::to_vec_pretty(&config)?.encode(),
        )?;
        // plainstyle-allow(erased-error): GenesisBuilder returns a SCALE-encoded Result<(), String>.
        shukuzo_core::scale::decode_all::<Result<(), String>>(&response)?
            .map_err(|reason| StoreError::ParseChainSpec(serde_json::Error::custom(reason)))?;
        let mut storage = state.into_storages();
        let _ = storage.top.insert(Vec::from(sp_storage::well_known_keys::CODE), code);
        Ok(storage)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Raw {
    top: BTreeMap<StorageKey, StorageData>,
    children_default: BTreeMap<StorageKey, BTreeMap<StorageKey, StorageData>>,
}

fn entries(rows: sp_storage::StorageMap) -> BTreeMap<StorageKey, StorageData> {
    rows.into_iter().map(|(key, value)| (StorageKey(key), StorageData(value))).collect()
}

impl Raw {
    fn storage(self) -> Storage {
        let mut storage = Storage::default();
        // Move entries as the input tree is consumed. Collecting first allocates a full sorted vector.
        for (key, value) in self.top {
            let _ = storage.top.insert(key.0, value.0);
        }
        for (key, rows) in self.children_default {
            let data = rows.into_iter().map(|(field, value)| (field.0, value.0)).collect();
            let child = StorageChild { data, child_info: ChildInfo::new_default(&key.0) };
            let _ = storage.children_default.insert(key.0, child);
        }
        storage
    }
}

struct Digest<R> {
    reader: R,
    hash: blake2b_simd::State,
}

impl<R: Read> Read for Digest<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = self.reader.read(buf)?;
        let bytes = buf.get(..count).expect("Read returns at most the buffer length");
        let _ = self.hash.update(bytes);
        Ok(count)
    }
}

/// The chain specification with its source digest.
pub struct Input {
    spec: Spec<Map<String, Value>, Genesis>,
    hash: H256,
}

impl fmt::Debug for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Input").field("hash", &self.hash).finish_non_exhaustive()
    }
}

impl Input {
    /// Parses a chain spec from memory.
    pub fn parse(document: &[u8]) -> Result<Self, StoreError> {
        Ok(Self {
            spec: serde_json::from_slice(document)?,
            hash: crate::code::history::hash(document),
        })
    }

    /// Hashes the file as it is read into the JSON decoder's buffer.
    pub fn read<R: Read>(reader: R) -> Result<Self, StoreError> {
        let mut digest =
            Digest { reader, hash: blake2b_simd::Params::new().hash_length(32).to_state() };
        let spec = serde_json::from_reader(io::BufReader::new(&mut digest))?;
        Ok(Self { spec, hash: H256::from_slice(digest.hash.finalize().as_bytes()) })
    }

    /// Pairs a built-in spec's patch with the selected runtime.
    pub fn preset<R: Read>(document: R, wasm: Vec<u8>) -> Result<Self, StoreError> {
        let mut spec: Spec<Map<String, Value>, Genesis> = serde_json::from_reader(document)?;
        let Genesis::Runtime { code, settings: _ } = &mut spec.genesis else {
            return Err(StoreError::UnsupportedGenesis);
        };
        *code = wasm;
        let mut hash = blake2b_simd::Params::new().hash_length(32).to_state();
        serde_json::to_writer_pretty(&mut hash, &spec)?;
        Ok(Self { spec, hash: H256::from_slice(hash.finalize().as_bytes()) })
    }

    /// Serializes only what the SDK's client configuration reads.
    pub fn client(&self) -> Result<Vec<u8>, StoreError> {
        // The SDK requires this field and skips its value (ClientSpec::genesis).
        Ok(serde_json::to_vec(&Spec { client: &self.spec.client, genesis: () })?)
    }

    /// Writes the chain spec, building raw storage when given an executor.
    pub fn write(
        mut self,
        executor: Option<&Executor>,
        bootnode: Option<String>,
        output: &mut dyn io::Write,
    ) -> Result<(), StoreError> {
        if let Some(address) = bootnode {
            let _ = self
                .spec
                .client
                .insert(String::from("bootNodes"), Value::Array(vec![Value::String(address)]));
        }
        if let Some(executor) = executor
            && let Genesis::Runtime { code, settings } = self.spec.genesis
        {
            let storage = settings.build(code, executor)?;
            let children_default = storage
                .children_default
                .into_iter()
                .map(|(key, child)| (StorageKey(key), entries(child.data)))
                .collect();
            self.spec.genesis = Genesis::Raw(Raw { top: entries(storage.top), children_default });
        }
        Ok(serde_json::to_writer_pretty(output, &self.spec)?)
    }

    pub(crate) fn resolve(
        self,
        executor: &Executor,
    ) -> Result<(Document, Storage, H256), StoreError> {
        let client = serde_json::from_slice(&self.client()?)?;
        let storage = match self.spec.genesis {
            Genesis::Raw(raw) => raw.storage(),
            Genesis::Runtime { code, settings } => settings.build(code, executor)?,
            Genesis::StateRootHash(_) => return Err(StoreError::UnsupportedGenesis),
        };
        Ok((client, storage, self.hash))
    }
}
