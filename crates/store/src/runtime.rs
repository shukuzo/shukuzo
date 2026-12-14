use core::hash::BuildHasherDefault;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::sync::{Arc, OnceLock, Weak};

use frame_metadata::RuntimeMetadataPrefixed;
use parity_scale_codec::{Decode, Encode as _};
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable as _, TableDefinition};
use sc_executor::read_embedded_version;
use sc_executor_common::runtime_blob::RuntimeBlob;
use scale_info::PortableRegistry;
use schnellru::{ByLength, LruMap};
use serde_json::value::RawValue;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::merkle::Entry;
use shukuzo_executor::Executor;
use sp_core::traits::{CallContext, RuntimeCode, WrappedRuntimeCode};
use sp_core::{H256, OpaqueMetadata};
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;

use crate::chain::Spec;
use crate::code::declared::compile::{self, Names};
use crate::code::declared::{Duration, Outcomes, Resolution, Unread};
use crate::schema::{Pallet, Storage};
use crate::{Store, StoreError};

/// The length of a BLAKE2-256 digest in bytes: a code hash and a metadata identity.
pub(crate) const DIGEST_BYTES: usize = 32;

/// A runtime's decoded metadata, identified by the hash of its encoding, with its admission outcomes and
/// storage declarations.
#[derive(Debug, Clone)]
pub struct Metadata {
    original: (Arc<RuntimeMetadataPrefixed>, [u8; DIGEST_BYTES]),
    resolution: Arc<Resolution>,
    declarations: Option<Arc<crate::schema::Declarations>>,
}

impl Metadata {
    /// Keeps the original metadata and its structural outcomes together.
    ///
    /// ```compile_fail,E0616
    /// use shukuzo_store::runtime::Metadata;
    /// use frame_metadata::RuntimeMetadataPrefixed;
    /// use std::sync::Arc;
    /// fn replace(metadata: &mut Metadata, other: Arc<RuntimeMetadataPrefixed>) {
    ///     metadata.original.0 = other;
    /// }
    /// ```
    ///
    /// Its identity is the hash of `bytes`, the encoded metadata a runtime returned, so no
    /// metadata is encoded again to identify it.
    pub fn try_new(bytes: &[u8]) -> Result<Self, StoreError> {
        Self::decode(bytes, None, None)
    }

    /// The structural outcome recorded with this metadata.
    pub fn resolution(&self) -> &Resolution {
        &self.resolution
    }

    pub(crate) fn pallets(&self) -> &[Arc<Pallet>] {
        self.declarations.as_ref().expect("read metadata has a portable registry")
    }

    /// The metadata the runtime declared.
    pub fn original(&self) -> &Arc<RuntimeMetadataPrefixed> {
        &self.original.0
    }

    /// The identity of the declared metadata.
    pub fn identity(&self) -> [u8; DIGEST_BYTES] {
        self.original.1
    }

    fn decode(
        bytes: &[u8],
        known: Option<Arc<Resolution>>,
        names: Option<&mut Names>,
    ) -> Result<Self, StoreError> {
        let metadata: Arc<RuntimeMetadataPrefixed> =
            Arc::new(shukuzo_core::scale::decode_all(bytes)?);
        let identity = sp_crypto_hashing::blake2_256(bytes);
        if metadata.0 != frame_metadata::META_RESERVED {
            return Err(StoreError::from(parity_scale_codec::Error::from(
                "invalid metadata prefix",
            )));
        }
        let declarations = crate::schema::pallets(&metadata.1).map(Arc::new);
        let resolution = match (known, declarations.as_deref()) {
            (Some(held), _) if names.is_none() || held.is_err() => held,
            (_, None) => Arc::new(Err(Unread::Version(metadata.1.version()))),
            (held, Some(pallets)) => {
                match compile::resolve(&metadata, &identity, pallets, held, names) {
                    Ok(outcome) => outcome,
                    Err(error) => Arc::new(Err(compile::unread(error))),
                }
            }
        };
        Ok(Self { original: (metadata, identity), resolution, declarations })
    }
}

// blake2_64(b"Metadata"), the SDK runtime API identity.
const METADATA_API: [u8; 8] = [0x37, 0xE3, 0x97, 0xFC, 0x7C, 0x91, 0xF5, 0xE4];

/// The SDK runtime instance a call selects: its `CallContext` and the `:heappages` its
/// `RuntimeCode` carries, which together choose the heap strategy (`executor.rs:511-523`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Instance {
    /// The call's context.
    context: CallContext,
    /// The `:heappages` the call's runtime code carries.
    heap_pages: Option<u64>,
}

/// The node's Offchain instance, under its default heap strategy.
pub(crate) const OFFCHAIN: Instance = Instance { context: CallContext::Offchain, heap_pages: None };

/// Canonical arguments naming a code-only metadata fact, parsed at the RPC boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Call(Selector);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Selector {
    Metadata,
    Versions,
    Version(u32),
    Core,
}

impl Call {
    const METADATA: Self = Self(Selector::Metadata);
    const VERSIONS: Self = Self(Selector::Versions);
    const CORE: Self = Self(Selector::Core);

    fn version(version: u32) -> Self {
        Self(Selector::Version(version))
    }

    /// The metadata or version call `method` names with `input`; `None` for any other call.
    #[inline]
    pub fn parse(method: &str, input: &[u8]) -> Option<Self> {
        let selector = match input {
            [] => match method {
                "Metadata_metadata" => Selector::Metadata,
                "Metadata_metadata_versions" => Selector::Versions,
                "Core_version" => Selector::Core,
                _ => return None,
            },
            [first, second, third, fourth] if method == "Metadata_metadata_at_version" => {
                Selector::Version(u32::from_le_bytes([*first, *second, *third, *fourth]))
            }
            _ => return None,
        };
        Some(Self(selector))
    }

    fn method(self) -> &'static str {
        match self.0 {
            Selector::Metadata => "Metadata_metadata",
            Selector::Versions => "Metadata_metadata_versions",
            Selector::Core => "Core_version",
            Selector::Version(_) => "Metadata_metadata_at_version",
        }
    }

    fn input(self) -> Vec<u8> {
        match self.0 {
            Selector::Version(version) => version.encode(),
            Selector::Core | Selector::Metadata | Selector::Versions => Vec::new(),
        }
    }
}

/// An executable runtime blob and its version, sharing the caller's SDK executor.
///
/// The caller authenticates the value before using it. Its metadata is derived on first use and
/// kept with it, so version-only readers never call the Metadata API.
#[expect(
    clippy::disallowed_types,
    reason = "the facts are derived once on first use through a shared handle, and the store is held weakly so cached code does not keep it open"
)]
pub struct Code {
    blob: Arc<[u8]>,
    hash: [u8; DIGEST_BYTES],
    version: RuntimeVersion,
    executor: Executor,
    facts: OnceLock<Arc<Prepared>>,
    store: Weak<Store>,
}

impl core::fmt::Debug for Code {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Code")
            .field("hash", &self.hash)
            .field("spec_version", &self.version.spec_version)
            .finish_non_exhaustive()
    }
}

/// Distinct runtimes the cache keeps derived: a head, its recent upgrades and the historical
/// runtimes one query spans.
const RUNTIMES: u32 = 16;
/// Successful runtime preparations, keyed by the executed code hash. Raw code discovery never
/// promises a metadata API. Bump the table suffix whenever its row encoding changes.
pub(crate) const PREPARED: TableDefinition<'_, [u8; 32], &[u8]> =
    TableDefinition::new("runtimes/3");

pub(crate) const PREVIOUS: TableDefinition<'_, [u8; 32], &[u8]> =
    TableDefinition::new("runtimes/2");

/// Admission records the consensus outcome by executed code hash, even for untyped code.
pub(crate) const DURATIONS: TableDefinition<'_, [u8; 32], &[u8]> =
    TableDefinition::new("slot-durations/1");

/// The codes recording each metadata identity, ordered by identity and then code hash. Bump the
/// suffix when its layout changes.
pub(crate) const METADATA_IDENTITIES: TableDefinition<'_, ([u8; 32], [u8; 32]), ()> =
    TableDefinition::new("runtime-metadata/1");

/// Metadata and exact successful code-constant call results belong to the executed code hash.
/// API 2 selected typing metadata can differ from the original `Metadata_metadata` response.
#[expect(
    clippy::disallowed_types,
    reason = "each fact is derived once on first use and read by every holder of the shared value"
)]
pub(crate) struct Prepared {
    version: RuntimeVersion,
    selected: OnceLock<Selection>,
    typed: OnceLock<Metadata>,
    /// The legacy response as `state_getMetadata` serializes it, which is not kept: its hex
    /// encoding costs about 17 instructions per byte (SDK-HOTSPOTS-8).
    serialized: OnceLock<Arc<RawValue>>,
    core: PreparedResponse,
    legacy: PreparedResponse,
    versions: Versions,
    aura: OnceLock<Aura>,
    preparing: Mutex<()>,
}

/// An exact response of the selected code and its lazy RPC serialization.
#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "each response is derived once on first use and read by every holder of the shared value"
)]
struct PreparedResponse {
    response: OnceLock<Arc<[u8]>>,
    serialized: OnceLock<Arc<RawValue>>,
}

impl PreparedResponse {
    fn serialized(&self, response: &[u8]) -> Result<Arc<RawValue>, StoreError> {
        if let Some(serialized) = self.serialized.get() {
            return Ok(Arc::clone(serialized));
        }
        let serialized = response_json(response)?;
        Ok(Arc::clone(self.serialized.get_or_init(|| serialized)))
    }
}

/// The listed versions, each once: the contiguous run from the first listed version, indexed by
/// its offset from that version, then the ascending versions past the run's first gap.
#[derive(Clone, Default)]
struct Versioned {
    first: u32,
    run: Arc<[PreparedResponse]>,
    rest: Arc<[(u32, PreparedResponse)]>,
}

impl Versioned {
    // reason: out of line, so the lookup inlined at each caller stays one indexed load.
    #[cold]
    #[inline(never)]
    fn past_run(&self, version: u32) -> Option<&PreparedResponse> {
        match self.rest.binary_search_by_key(&version, |(listed, _)| *listed) {
            Ok(index) => self.rest.get(index).map(|(_, response)| response),
            Err(_) => None,
        }
    }

    fn iter(&self) -> impl Iterator<Item = (u32, &PreparedResponse)> {
        // reason: a run version is its offset from the first, so the sum stays within u32.
        (self.run.iter().enumerate())
            .map(|(offset, response)| {
                (self.first + u32::try_from(offset).expect("a run offset fits in u32"), response)
            })
            .chain(self.rest.iter().map(|(version, response)| (*version, response)))
    }
}

#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "the listed versions are derived once on first use and read by every holder of the shared value"
)]
struct Versions {
    response: PreparedResponse,
    calls: OnceLock<Result<Versioned, shukuzo_core::scale::ScaleError>>,
}

impl Versions {
    fn decode(response: &[u8]) -> Result<Versioned, shukuzo_core::scale::ScaleError> {
        let mut versions = shukuzo_core::scale::decode_all::<Vec<u32>>(response)?;
        versions.sort_unstable();
        versions.dedup();
        let Some(&first) = versions.first() else { return Ok(Versioned::default()) };
        let run = versions
            .iter()
            .enumerate()
            .take_while(|(offset, version)| {
                usize::try_from(*version - first).is_ok_and(|distance| distance == *offset)
            })
            .count();
        Ok(Versioned {
            first,
            run: core::iter::repeat_with(PreparedResponse::default).take(run).collect(),
            rest: versions
                .iter()
                .skip(run)
                .map(|&version| (version, PreparedResponse::default()))
                .collect(),
        })
    }

    #[inline]
    fn requested(
        calls: &Result<Versioned, shukuzo_core::scale::ScaleError>,
        version: u32,
    ) -> Option<&PreparedResponse> {
        // SHUKUZO 6.5: malformed lists leave successful raw answers unchanged and unkept.
        match calls {
            Ok(calls) => {
                let offset = usize::try_from(version.wrapping_sub(calls.first));
                match offset.ok().and_then(|offset| calls.run.get(offset)) {
                    Some(response) => Some(response),
                    None => calls.past_run(version),
                }
            }
            Err(_) => None,
        }
    }
}

#[derive(Clone, Copy)]
enum Requested<'response> {
    Known(&'response PreparedResponse),
    Version(u32),
    Unlisted,
}

struct Aura {
    duration: sp_consensus_slots::SlotDuration,
    response: Vec<u8>,
}

impl Aura {
    fn decode(response: Vec<u8>) -> Result<Self, StoreError> {
        let duration = shukuzo_core::scale::decode_all(&response)?;
        Ok(Self { duration, response })
    }
}

type Responses = Vec<((String, Vec<u8>), Vec<u8>)>;

/// The facts `runtimes/3` holds of a code being recorded, and the code where they lack its
/// metadata.
pub(crate) struct Admitted {
    facts: Arc<Prepared>,
    code: Option<Code>,
    names: Names,
}

impl Admitted {
    /// The version of the code.
    pub(crate) fn version(&self) -> &RuntimeVersion {
        self.facts.version()
    }
}

type Selection = Result<(Arc<Resolution>, Vec<u8>), Unread>;
type Choice<T> = Option<Result<T, Unread>>;

struct RuntimeRow {
    version: RuntimeVersion,
    selected: Option<Selection>,
    calls: Responses,
    aura: Option<Vec<u8>>,
}

/// The `Core` API version whose runtime version has every field.
const COMPLETE: u32 = 4;

impl Decode for RuntimeRow {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let (version, selected) = head(input)?;
        let calls = Decode::decode(input)?;
        let aura = Decode::decode(input)?;
        Ok(Self { version, selected, calls, aura })
    }
}

/// The version and structural outcome a `runtimes/3` row starts with.
pub(crate) fn head<T: Decode, I: parity_scale_codec::Input>(
    input: &mut I,
) -> Result<(RuntimeVersion, Choice<T>), parity_scale_codec::Error> {
    // reason: a row holds every field of its version, and a version decodes by itself only
    // the fields its own `Core` API declares.
    let version = RuntimeVersion::decode_with_version_hint(input, Some(COMPLETE))?;
    Ok((version, Decode::decode(input)?))
}

pub(crate) type Previous<'write> = redb::Table<'write, [u8; DIGEST_BYTES], &'static [u8]>;

/// The fold consumes the selected rows. Convert the remaining raw responses in place.
pub(crate) fn upgrade(write: &redb::WriteTransaction, store: &Store) -> Result<(), StoreError> {
    let mut previous = write.open_table(PREVIOUS)?;
    crate::code::declared::fold(write, store, Some(&mut previous))?;
    for row in previous.iter()? {
        let (hash, value) = row?;
        let _ = convert(write, &hash.value(), value.value(), None)?;
    }
    drop(previous);
    let _ = write.delete_table(PREVIOUS)?;
    Ok(())
}

fn convert(
    write: &redb::WriteTransaction,
    hash: &[u8; DIGEST_BYTES],
    mut bytes: &[u8],
    names: Option<&mut Names>,
) -> Result<RuntimeRow, StoreError> {
    let version = RuntimeVersion::decode_with_version_hint(&mut bytes, Some(COMPLETE))?;
    let selected = match Option::<Vec<u8>>::decode(&mut bytes)? {
        Some(raw) => Some(Ok((Metadata::decode(&raw, None, names)?.resolution, raw))),
        None => None,
    };
    let mut encoded = (&version, &selected).encode();
    encoded.extend_from_slice(bytes);
    let _ = write.open_table(PREPARED)?.insert(*hash, encoded.as_slice())?;
    let (calls, aura) = shukuzo_core::scale::decode_all(bytes)?;
    Ok(RuntimeRow { version, selected, calls, aura })
}

#[derive(Default)]
struct Preparation<'response> {
    responses: Vec<(Call, &'response PreparedResponse, Arc<[u8]>)>,
    versions: Option<Result<Versioned, shukuzo_core::scale::ScaleError>>,
    typed: Choice<(Metadata, Vec<u8>)>,
    aura: Option<Aura>,
}

impl Prepared {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        Self::restore(shukuzo_core::scale::decode_all(bytes)?)
    }

    pub(crate) fn metadata(&self) -> Result<Option<&Metadata>, StoreError> {
        let Some(Ok((outcome, bytes))) = self.selected.get() else { return Ok(None) };
        if let Some(metadata) = self.typed.get() {
            return Ok(Some(metadata));
        }
        let _preparing_guard = self.preparing.lock();
        if let Some(metadata) = self.typed.get() {
            return Ok(Some(metadata));
        }
        let metadata = Metadata::decode(bytes, Some(Arc::clone(outcome)), None)?;
        Ok(Some(self.typed.get_or_init(|| metadata)))
    }

    pub(crate) const fn version(&self) -> &RuntimeVersion {
        &self.version
    }

    fn current(
        write: &redb::WriteTransaction,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<Self>, StoreError> {
        let table = write.open_table(PREPARED)?;
        table.get(*hash)?.map(|row| Self::decode(row.value())).transpose()
    }

    #[expect(
        clippy::disallowed_types,
        reason = "each fact is derived once on first use and read by every holder of the shared value"
    )]
    fn restore(row: RuntimeRow) -> Result<Self, StoreError> {
        let RuntimeRow { version, selected, calls, aura } = row;
        let mut facts = Self::new(version);
        if let Some(choice) = selected {
            facts.selected = OnceLock::from(choice);
        }
        if let Some(response) = aura {
            facts.aura = OnceLock::from(Aura::decode(response)?);
        }
        let mut versioned = Vec::new();
        for ((method, input), body) in calls {
            let Some(Call(selector)) = Call::parse(&method, &input) else {
                return Err(StoreError::UnsupportedMetadata);
            };
            let response = Arc::<[u8]>::from(body);
            match selector {
                Selector::Core => {
                    let _ = facts.core.response.get_or_init(|| response);
                }
                Selector::Metadata => {
                    let _ = facts.legacy.response.get_or_init(|| response);
                }
                Selector::Versions => {
                    let versions = Versions::decode(&response);
                    let _ = facts.versions.calls.get_or_init(|| versions);
                    let _ = facts.versions.response.response.get_or_init(|| response);
                }
                Selector::Version(number) => versioned.push((number, response)),
            }
        }
        if let Some(versions) = facts.versions.calls.get() {
            for (number, response) in versioned {
                if let Some(prepared) = Versions::requested(versions, number) {
                    let _ = prepared.response.get_or_init(|| response);
                }
            }
        }
        Ok(facts)
    }

    #[inline]
    fn requested(&self, call: Call) -> Requested<'_> {
        match call.0 {
            Selector::Core => Requested::Known(&self.core),
            Selector::Metadata => Requested::Known(&self.legacy),
            Selector::Versions => Requested::Known(&self.versions.response),
            Selector::Version(version) => match self.versions.calls.get() {
                Some(versions) => match Versions::requested(versions, version) {
                    Some(response) => Requested::Known(response),
                    None => Requested::Unlisted,
                },
                None => Requested::Version(version),
            },
        }
    }

    fn responses(&self) -> Vec<(Call, Arc<[u8]>)> {
        let mut responses = Vec::new();
        for (call, prepared) in [(Call::CORE, &self.core), (Call::METADATA, &self.legacy)] {
            if let Some(response) = prepared.response.get() {
                responses.push((call, Arc::clone(response)));
            }
        }
        if let Some(response) = self.versions.response.response.get() {
            responses.push((Call::VERSIONS, Arc::clone(response)));
        }
        if let Some(Ok(calls)) = self.versions.calls.get() {
            for (version, prepared) in calls.iter() {
                if let Some(response) = prepared.response.get() {
                    responses.push((Call::version(version), Arc::clone(response)));
                }
            }
        }
        responses
    }

    fn encode_responses(
        &self,
        responses: &[(Call, Arc<[u8]>)],
        selected: Option<&Selection>,
        aura: Option<&Aura>,
    ) -> Vec<u8> {
        let calls: Vec<_> = responses
            .iter()
            .map(|(call, response)| ((call.method(), call.input()), response.as_ref()))
            .collect();
        ((&self.version, selected), calls, aura.map(|aura| aura.response.as_slice())).encode()
    }

    #[expect(
        clippy::disallowed_types,
        reason = "each fact is derived once on first use and read by every holder of the shared value"
    )]
    fn new(version: RuntimeVersion) -> Self {
        Self {
            version,
            selected: OnceLock::new(),
            typed: OnceLock::new(),
            serialized: OnceLock::new(),
            core: PreparedResponse::default(),
            legacy: PreparedResponse::default(),
            versions: Versions::default(),
            aura: OnceLock::new(),
            preparing: Mutex::new(()),
        }
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the runtime reads of the store live with the runtime facts they serve"
)]
impl Store {
    /// The version and metadata identity `runtimes/3` keeps for executed code `hash`, read without
    /// the code's bytes; `None` until a typed reader prepared that code.
    #[cfg(any(test, feature = "testing"))]
    pub fn prepared(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<(RuntimeVersion, [u8; DIGEST_BYTES])>, StoreError> {
        let Some(prepared) = stored(self, hash)? else { return Ok(None) };
        Ok(prepared.metadata()?.map(|metadata| (prepared.version.clone(), metadata.identity())))
    }

    /// The metadata identity and spec version of the code `hash` names, which the declaration
    /// history records with every declaration it holds; refused where `runtimes/3` holds none.
    pub fn declaring(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<([u8; DIGEST_BYTES], u32), StoreError> {
        let held = self.runtimes().declarer(hash)?.ok_or(StoreError::UnknownMetadata)?;
        Ok((held.identity.ok_or(StoreError::UnsupportedMetadata)?, held.spec))
    }

    /// The schema the code `hash` names declares for `entry`, with the code's spec version;
    /// `None` where it declares no such entry. The code's metadata is read only where its
    /// identity or the schema is not derived yet.
    pub fn declared(
        &self,
        hash: &[u8; DIGEST_BYTES],
        entry: &Entry,
    ) -> Result<Option<(u32, Arc<Storage>)>, StoreError> {
        let (identity, spec) = self.declaring(hash)?;
        let storage = self.recorded_storage(&identity, entry)?;
        Ok(storage.map(|storage| (spec, storage)))
    }

    /// The version named by an authenticated code hash, from its facts or its kept storage value.
    pub fn runtime_version(&self, hash: &[u8; DIGEST_BYTES]) -> Result<RuntimeVersion, StoreError> {
        match self.runtimes().version(hash)? {
            Some(version) => Ok(version),
            None => Ok(crate::code::history::runtime(self, hash, None)?.version().clone()),
        }
    }

    /// The metadata identity named by an authenticated code hash, prepared once when missing.
    pub fn metadata_identity(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<[u8; DIGEST_BYTES], StoreError> {
        let found =
            match self.runtimes().declarer_or(hash, |row| Prepared::decode(row).map(Arc::new))? {
                Ok(declared) => return declared.identity.ok_or(StoreError::UnsupportedMetadata),
                Err(found) => found,
            };
        let code = crate::code::history::runtime(self, hash, found.clone())?;
        let _ = code.recorded(found);
        Ok(code.metadata()?.identity())
    }

    /// The facts of the metadata `identity` names, as a typed reader recorded it with its code in
    /// `runtimes/3`; refused naming the identity where no recorded code returned that metadata.
    pub fn recorded_facts(&self, identity: &[u8; DIGEST_BYTES]) -> Result<Arc<Facts>, StoreError> {
        self.runtimes().recorded_facts(identity)?.ok_or(StoreError::UnknownMetadata)
    }

    /// The extrinsic table of the metadata `identity` names, as a typed reader recorded it;
    /// `None` without portable metadata.
    pub fn recorded_table(
        &self,
        identity: &[u8; DIGEST_BYTES],
    ) -> Result<Option<Arc<Table>>, StoreError> {
        let runtimes = self.runtimes();
        runtimes.table(identity, || runtimes.recorded_facts(identity))
    }

    /// The schema the metadata `identity` names declares for `entry`, as a typed reader
    /// recorded it; `None` where the entry is undeclared.
    pub fn recorded_storage(
        &self,
        identity: &[u8; DIGEST_BYTES],
        entry: &Entry,
    ) -> Result<Option<Arc<Storage>>, StoreError> {
        let runtimes = self.runtimes();
        runtimes.storage(identity, entry, || runtimes.recorded_facts(identity))
    }
}

/// The metadata `identity` names among the runtimes `runtimes/3` records; refused where no
/// recorded code returned it.
fn recorded(store: &Store, identity: &[u8; DIGEST_BYTES]) -> Result<Metadata, StoreError> {
    let read = store.core().db.begin_read()?;
    let identities = match read.open_table(METADATA_IDENTITIES) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Err(StoreError::UnknownMetadata),
        Err(error) => return Err(StoreError::from(error)),
    };
    let Some(indexed) = identities
        .range((*identity, [0; DIGEST_BYTES])..=(*identity, [u8::MAX; DIGEST_BYTES]))?
        .next()
    else {
        return Err(StoreError::UnknownMetadata);
    };
    let (key, _) = indexed?;
    let (_, hash) = key.value();
    let table = read.open_table(PREPARED)?;
    let Some(row) = table.get(hash)? else { return Err(StoreError::UnsupportedMetadata) };
    let mut bytes = row.value();
    let (_, Some(Ok(resolution))) = head::<Arc<Resolution>, _>(&mut bytes)? else {
        return Err(StoreError::UnsupportedMetadata);
    };
    let selected = Vec::<u8>::decode(&mut bytes)?;
    let metadata = Metadata::decode(&selected, Some(resolution), None)?;
    if metadata.identity() != *identity {
        return Err(StoreError::UnsupportedMetadata);
    }
    Ok(metadata)
}

fn stored(store: &Store, hash: &[u8; DIGEST_BYTES]) -> Result<Option<Arc<Prepared>>, StoreError> {
    store.core().report(&crate::sync::Event::RuntimeLookup);
    {
        let mut preparations = store.runtimes().preparations.lock();
        trim(&mut preparations, 0, idle_preparation);
        if let Some(facts) = preparations.get(hash) {
            return Ok(Some(Arc::clone(facts)));
        }
    }
    if let Some(facts) = row(store, hash, |row| Prepared::decode(row).map(Arc::new))? {
        let mut preparations = store.runtimes().preparations.lock();
        trim(&mut preparations, 0, idle_preparation);
        if let Some(existing) = preparations.get(hash) {
            return Ok(Some(Arc::clone(existing)));
        }
        let _ = preparations.insert(*hash, Arc::clone(&facts));
        return Ok(Some(facts));
    }
    Ok(None)
}

/// The row `runtimes/3` records for `hash`, decoded by `decode`.
fn row<T>(
    store: &Store,
    hash: &[u8; DIGEST_BYTES],
    decode: impl FnOnce(&[u8]) -> Result<T, StoreError>,
) -> Result<Option<T>, StoreError> {
    let read = store.core().db.begin_read()?;
    crate::probe::count(crate::probe::Site::TableOpened, 1);
    let table = match read.open_table(PREPARED) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(StoreError::from(error)),
    };
    table.get(*hash)?.map(|row| decode(row.value())).transpose()
}

/// Keeps the runtime facts of exactly the code identities the store keeps: those its code history
/// records, the chain's code substitutes and its document's code. A fact derives from its code, so
/// one whose code no kept block selects copies nothing the store holds; facts of code that runs before its block is recorded derive again.
pub(crate) fn follow_code(write: &redb::WriteTransaction, store: &Store) -> Result<(), StoreError> {
    let chain = store.chain();
    let mut kept = std::collections::BTreeSet::from([chain.code().hash()]);
    kept.extend(chain.substitutes().values().map(|(_, code)| code.hash()));
    for row in write.open_table(crate::code::history::IDENTITIES)?.iter()? {
        if let Some(hash) = row?.1.value() {
            let _ = kept.insert(hash);
        }
    }
    for table in [PREPARED, DURATIONS] {
        write.open_table(table)?.retain(|hash, _| kept.contains(&hash))?;
    }
    write.open_table(METADATA_IDENTITIES)?.retain(|(_, hash), ()| kept.contains(&hash))?;
    Ok(())
}

fn write_recording(
    write: &redb::WriteTransaction,
    hash: &[u8; DIGEST_BYTES],
    encoded: &[u8],
    identity: Option<&[u8; DIGEST_BYTES]>,
) -> Result<(), StoreError> {
    let _ = write.open_table(PREPARED)?.insert(*hash, encoded)?;
    if let Some(identity) = identity {
        let _ = write.open_table(METADATA_IDENTITIES)?.insert((*identity, *hash), ())?;
    }
    Ok(())
}

/// Extrinsic tables kept derived: one per metadata identity, so typed bodies of every runtime a
/// chain declares derive once per process, without recompiling the runtimes `RUNTIMES` evicted.
/// A runtime upgrade must increase `spec_version` (`frame_system` `can_set_code`,
/// `substrate/frame/system/src/lib.rs:2343`), so a chain whose `spec_version` is below this bound
/// has declared fewer runtimes.
const TABLES: u32 = 1024;
const _: () = assert!(RUNTIMES < TABLES);
/// Declared storage schemas kept derived: every entry of those runtimes.
const SCHEMAS: u32 = 8192;
/// Keys are content hashes already, so the maps hash them deterministically, as the node cache does.
type Map<K, V> = LruMap<K, V, ByLength, BuildHasherDefault<DefaultHasher>>;

/// Live consumers keep their owner; of the map-sole-owned idle values, `trim` keeps the number its
/// caller names. Dropped consumer ownership is collected on the next touch, not by an independent
/// registry.
type Owners<V> = HashMap<[u8; DIGEST_BYTES], V, BuildHasherDefault<DefaultHasher>>;

fn trim<V>(owners: &mut Owners<V>, idle_kept: u32, idle: impl Fn(&V) -> bool) {
    let kept = usize::try_from(idle_kept).expect("the idle bound fits in usize");
    let runtimes = usize::try_from(RUNTIMES).expect("the runtime bound fits in usize");
    if owners.len() <= kept && owners.capacity() <= runtimes * 4 {
        return;
    }
    let remove: Vec<_> =
        owners.iter().filter(|(_, value)| idle(value)).skip(kept).map(|(hash, _)| *hash).collect();
    for hash in remove {
        let _ = owners.remove(&hash);
    }
    if owners.capacity() > owners.len().saturating_mul(4).max(runtimes * 4) {
        owners.shrink_to(owners.len().saturating_mul(2).max(runtimes));
    }
}

fn idle_preparation(facts: &Arc<Prepared>) -> bool {
    Arc::strong_count(facts) == 1
}

#[expect(
    clippy::ref_option,
    reason = "`trim` hands each stored value to its predicate by reference"
)]
fn idle_facts(facts: &Option<Arc<Facts>>) -> bool {
    facts.as_ref().is_none_or(|facts| Arc::strong_count(facts) == 1 && !facts.types.is_shared())
}

fn map<K: core::hash::Hash + PartialEq, V>(capacity: u32) -> Map<K, V> {
    LruMap::with_hasher(ByLength::new(capacity), BuildHasherDefault::default())
}

/// What portable metadata declares independent of any state: its prepared types and its pallets'
/// storage and event facts.
#[derive(Debug)]
pub struct Facts {
    metadata: Metadata,
    types: shukuzo_core::schema::Schema,
}

impl Facts {
    /// The metadata these facts derive from.
    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// The metadata's types, prepared for decoding.
    pub fn types(&self) -> &shukuzo_core::schema::Schema {
        &self.types
    }

    /// The pallets' storage declarations, with each entry's own typing result.
    pub fn pallets(&self) -> &[Arc<Pallet>] {
        self.metadata.pallets()
    }

    /// The structural outcomes recorded at metadata admission.
    pub fn outcomes(&self) -> &Outcomes {
        self.metadata.resolution().as_ref().expect("facts require readable metadata")
    }

    /// The metadata's portable type registry.
    pub fn registry(&self) -> &PortableRegistry {
        // reason: facts exist only for metadata with a portable registry.
        shukuzo_core::schema::registry(&self.metadata.original().1)
            .expect("portable metadata has a registry")
    }
}

/// Substitution needs the spec even when the code has no Metadata API.
#[derive(Clone, Copy)]
pub(crate) struct Declarer {
    pub identity: Option<[u8; DIGEST_BYTES]>,
    pub spec: u32,
}

/// Executable runtimes, derived once per content hash, sharing their `Code`. What
/// metadata alone declares is keyed by the metadata identity, so an imported file's declared
/// identity finds its schema without resolving history.
/// Every key is content, so no entry is stale.
pub(crate) struct Cache {
    codes: Mutex<Map<[u8; DIGEST_BYTES], Arc<Code>>>,
    preparations: Mutex<Owners<Arc<Prepared>>>,
    facts: Mutex<Owners<Option<Arc<Facts>>>>,
    tables: Mutex<Map<[u8; DIGEST_BYTES], Option<Arc<Table>>>>,
    #[expect(
        clippy::type_complexity,
        reason = "a metadata identity and an entry's canonical bytes key one declared schema"
    )]
    schemas: Mutex<Map<([u8; DIGEST_BYTES], Vec<u8>), Option<Arc<Storage>>>>,
    /// Each code's metadata identity and spec version, by which a schema the code declares is
    /// found without its metadata.
    identities: Mutex<Map<[u8; DIGEST_BYTES], Declarer>>,
    executor: Executor,
    #[expect(
        clippy::disallowed_types,
        reason = "the cache is owned by the store it points back to, so the store is held weakly"
    )]
    store: Weak<Store>,
}

/// The runtime cache's maps, in the order `Cache::entries` counts them.
pub(crate) const MAPS: [&str; 6] =
    ["codes", "preparations", "facts", "tables", "schemas", "identities"];

impl Cache {
    /// Each map's entries, in `MAPS` order: the count each evicts or trims by. Each count is its
    /// own statement, so each leaf guard drops before the next map's lock is taken.
    pub(crate) fn entries(&self) -> [usize; MAPS.len()] {
        let codes = self.codes.lock().len();
        let preparations = self.preparations.lock().len();
        let facts = self.facts.lock().len();
        let tables = self.tables.lock().len();
        let schemas = self.schemas.lock().len();
        let identities = self.identities.lock().len();
        [codes, preparations, facts, tables, schemas, identities]
    }

    /// Starts from the chain input's own runtimes, which the chain keeps derived.
    #[expect(
        clippy::disallowed_types,
        reason = "the cache is owned by the store it points back to, so the store is held weakly"
    )]
    pub(crate) fn new(chain: &Spec<impl Sized>, store: Weak<Store>) -> Self {
        let mut codes = map(RUNTIMES);
        for code in
            core::iter::once(chain.code()).chain(chain.substitutes().values().map(|(_, code)| code))
        {
            let _ = codes.insert(code.hash(), Arc::new(code.attached(Weak::clone(&store))));
        }
        Self {
            codes: Mutex::new(codes),
            preparations: Mutex::new(Owners::default()),
            facts: Mutex::new(Owners::default()),
            tables: Mutex::new(map(TABLES)),
            schemas: Mutex::new(map(SCHEMAS)),
            // reason: a schema is found through its code's identity, so as many are kept.
            identities: Mutex::new(map(SCHEMAS)),
            executor: chain.executor().clone(),
            store,
        }
    }

    /// The facts metadata `identity` declares, from `metadata` on a miss; `None` for metadata
    /// without a portable registry.
    pub(crate) fn facts(
        &self,
        identity: &[u8; DIGEST_BYTES],
        metadata: impl FnOnce() -> Result<Option<Metadata>, StoreError>,
    ) -> Result<Option<Arc<Facts>>, StoreError> {
        {
            let mut facts = self.facts.lock();
            trim(&mut facts, RUNTIMES, idle_facts);
            if let Some(facts) = facts.get(identity) {
                return Ok(facts.clone());
            }
        }
        let metadata = metadata()?;
        let mut facts = self.facts.lock();
        trim(&mut facts, RUNTIMES, idle_facts);
        if let Some(facts) = facts.get(identity) {
            return Ok(facts.clone());
        }
        let derived = match metadata {
            Some(metadata) => {
                let Ok(outcomes) = metadata.resolution() else { return Ok(None) };
                let types = shukuzo_core::schema::Schema::try_from_outer(
                    Arc::clone(metadata.original()),
                    &metadata.identity(),
                    &outcomes.outer,
                )?;
                Some(Arc::new(Facts { metadata, types }))
            }
            None => None,
        };
        let _ = facts.insert(*identity, derived.clone());
        trim(&mut facts, RUNTIMES, idle_facts);
        Ok(derived)
    }

    /// The facts of the metadata `identity` names, read from `runtimes/3` on a miss; refused
    /// where no recorded code returned it, so no absence is kept and a later recording finds it.
    pub(crate) fn recorded_facts(
        &self,
        identity: &[u8; DIGEST_BYTES],
    ) -> Result<Option<Arc<Facts>>, StoreError> {
        self.facts(identity, || {
            let Some(store) = self.store.upgrade() else { return Err(StoreError::UnknownMetadata) };
            recorded(&store, identity).map(Some)
        })
    }

    /// The settled declaration at the head of the row for `hash`. Only a selected
    /// metadata format this node cannot read needs its bytes hashed.
    pub(crate) fn declarer(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<Declarer>, StoreError> {
        Ok(self.declarer_or(hash, |_| Ok(()))?.ok())
    }

    /// What [`Self::declarer`] finds for the code `hash`, or else what `undeclared` decodes from
    /// the same read of a row that records no metadata; `Err(None)` without a row.
    fn declarer_or<T>(
        &self,
        hash: &[u8; DIGEST_BYTES],
        undeclared: impl FnOnce(&[u8]) -> Result<T, StoreError>,
    ) -> Result<Result<Declarer, Option<T>>, StoreError> {
        let Some(store) = self.store.upgrade() else { return Ok(Err(None)) };
        if let Some(found) = self.identities.lock().get(hash) {
            return Ok(Ok(*found));
        }
        store.core().report(&crate::sync::Event::RuntimeLookup);
        let found = row(&store, hash, |bytes| {
            let mut rest = bytes;
            let (version, selection) = head::<Resolution, _>(&mut rest)?;
            let identity = match selection {
                Some(Ok(Ok(held))) => Some(held.identity),
                Some(Ok(Err(_))) => {
                    Some(sp_crypto_hashing::blake2_256(&Vec::<u8>::decode(&mut rest)?))
                }
                Some(Err(_)) if version.api_version(&METADATA_API).is_none() => None,
                Some(Err(reason)) => return Err(StoreError::UnreadDeclaration(Box::new(reason))),
                None => return undeclared(bytes).map(|facts| Err(Some(facts))),
            };
            Ok(Ok(Declarer { identity, spec: version.spec_version }))
        })?;
        let Some(found) = found else { return Ok(Err(None)) };
        if let Ok(declared) = found {
            let _ = self.identities.lock().insert(*hash, declared);
        }
        Ok(found)
    }

    /// The extrinsic table metadata `identity` declares, from `facts` on a miss. Without a
    /// readable envelope the block positions remain available.
    pub(crate) fn table(
        &self,
        identity: &[u8; DIGEST_BYTES],
        facts: impl FnOnce() -> Result<Option<Arc<Facts>>, StoreError>,
    ) -> Result<Option<Arc<Table>>, StoreError> {
        shared(&self.tables, *identity, || {
            let Some(facts) = facts()? else { return Ok(None) };
            if facts.outcomes().address.is_err() {
                return Ok(None);
            }
            Ok(Some(Arc::new(Table::try_from_schema(facts.types(), facts.outcomes().signer())?)))
        })
    }

    /// The storage schema metadata `identity` declares for `entry`, from `facts` on a miss;
    /// `None` where the entry is undeclared.
    pub(crate) fn storage(
        &self,
        identity: &[u8; DIGEST_BYTES],
        entry: &Entry,
        facts: impl FnOnce() -> Result<Option<Arc<Facts>>, StoreError>,
    ) -> Result<Option<Arc<Storage>>, StoreError> {
        // reason: an entry is keyed by its canonical SCALE bytes.
        shared(&self.schemas, (*identity, entry.encode()), || {
            let Some(facts) = facts()? else { return Ok(None) };
            Ok(facts
                .pallets()
                .iter()
                .find_map(|pallet| pallet.schema(entry, facts.types()))
                .transpose()?
                .map(Arc::new))
        })
    }

    #[expect(
        clippy::disallowed_types,
        reason = "cached code holds the store weakly, so the cache does not keep it open"
    )]
    pub(crate) fn attach(&self, code: &Arc<Code>) -> Arc<Code> {
        let mut codes = self.codes.lock();
        if let Some(code) = codes.get(&code.hash()) {
            return Arc::clone(code);
        }
        let code = Arc::new(code.attached(Weak::clone(&self.store)));
        let _ = codes.insert(code.hash(), Arc::clone(&code));
        code
    }

    /// The derived code named by `hash`, when the cache holds it.
    pub(crate) fn cached(&self, hash: &[u8; DIGEST_BYTES]) -> Option<Arc<Code>> {
        self.codes.lock().get(hash).map(|code| Arc::clone(code))
    }

    /// The code named by `hash`, derived from `blob` only when the cache holds none. A miss
    /// derives outside the guard; the first insert wins.
    pub(crate) fn code<B: AsRef<[u8]>>(
        &self,
        hash: &[u8; DIGEST_BYTES],
        blob: impl FnOnce() -> Result<B, StoreError>,
    ) -> Result<Arc<Code>, StoreError> {
        self.code_with(hash, blob, || self.stored(hash))
    }

    /// What `runtimes/3` records for the code `hash` names.
    pub(crate) fn stored(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<Arc<Prepared>>, StoreError> {
        self.store.upgrade().map(|store| stored(&store, hash)).transpose().map(Option::flatten)
    }

    /// The version of the code `hash` names, from its prepared facts or the row `runtimes/3`
    /// records, decoding none of the row's other facts.
    pub(crate) fn version(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<RuntimeVersion>, StoreError> {
        let Some(store) = self.store.upgrade() else { return Ok(None) };
        store.core().report(&crate::sync::Event::RuntimeLookup);
        if let Some(facts) = self.preparations.lock().get(hash) {
            return Ok(Some(facts.version.clone()));
        }
        row(&store, hash, |mut row| {
            Ok(RuntimeVersion::decode_with_version_hint(&mut row, Some(COMPLETE))?)
        })
    }

    /// A cache miss uses the caller's one lookup of prepared facts.
    #[expect(
        clippy::disallowed_types,
        reason = "cached code holds the store weakly, so the cache does not keep it open"
    )]
    pub(crate) fn code_with<B: AsRef<[u8]>>(
        &self,
        hash: &[u8; DIGEST_BYTES],
        blob: impl FnOnce() -> Result<B, StoreError>,
        facts: impl FnOnce() -> Result<Option<Arc<Prepared>>, StoreError>,
    ) -> Result<Arc<Code>, StoreError> {
        if let Some(code) = self.cached(hash) {
            return Ok(code);
        }
        let blob = blob()?;
        Ok(self.insert(Code::authenticated(
            blob.as_ref(),
            hash,
            facts()?,
            &self.executor,
            Weak::clone(&self.store),
        )?))
    }

    /// The facts `runtimes/3` holds of the code `hash` in `write`, and beside them the code
    /// itself, read from `blob` until admission records its duration. `None` without a row or blob.
    #[expect(
        clippy::disallowed_types,
        reason = "code that only derives its facts is attached to no store"
    )]
    pub(crate) fn admitted<B: AsRef<[u8]>>(
        &self,
        write: &redb::WriteTransaction,
        hash: &[u8; DIGEST_BYTES],
        previous: Option<&mut Previous<'_>>,
        blob: impl FnOnce() -> Result<Option<B>, StoreError>,
    ) -> Result<Option<Admitted>, StoreError> {
        let recorded = write.open_table(DURATIONS)?.get(*hash)?.is_some();
        let mut names = Names::new();
        let held = if let Some(previous) = previous
            && let Some(row) = previous.remove(*hash)?
        {
            Some(Prepared::restore(convert(write, hash, row.value(), Some(&mut names))?)?)
        } else {
            Prepared::current(write, hash)?
        }
        .map(Arc::new);
        let settled = held.as_ref().is_some_and(|facts| facts.selected.get().is_some());
        let blob = if recorded && settled { None } else { blob()? };
        let Some(blob) = blob else {
            return Ok(held.map(|facts| Admitted { facts, code: None, names }));
        };
        let code = Code::authenticated(blob.as_ref(), hash, held, &self.executor, Weak::new())?;
        Ok(Some(Admitted { facts: code.record()?, code: Some(code), names }))
    }

    /// Collects a selected code's names, recording a first selection in the same transaction.
    pub(crate) fn declared(
        &self,
        write: &redb::WriteTransaction,
        admitted: Admitted,
    ) -> Result<Names, StoreError> {
        let Admitted { facts: held, code, mut names } = admitted;
        if let Some(code) = &code {
            let _ = write
                .open_table(DURATIONS)?
                .insert(code.hash, code.duration().encode().as_slice())?;
        }
        if let Some(selection) = held.selected.get() {
            if let Ok((outcome, bytes)) = selection
                && names.is_empty()
                && outcome.is_ok()
            {
                let _ = Metadata::decode(bytes, Some(Arc::clone(outcome)), Some(&mut names))?;
            }
            return Ok(names);
        }
        let Some(code) = code else { return Ok(names) };
        if let Err(error) = code.prepared(|| Ok(OFFCHAIN), Some(&mut names)) {
            if held.selected.get().is_none() {
                return Err(error);
            }
            names.clear();
        }
        let encoded =
            held.encode_responses(&held.responses(), held.selected.get(), held.aura.get());
        write_recording(
            write,
            &code.hash,
            &encoded,
            held.typed.get().map(|metadata| &metadata.original.1),
        )?;
        let mut preparations = self.preparations.lock();
        trim(&mut preparations, 0, idle_preparation);
        let _ = preparations.insert(code.hash, Arc::clone(&held));
        Ok(names)
    }

    /// Prepares the runtime `blob`, named `identity`, under `heap_pages`, as every call of it
    /// prepares it, from the blob alone: no fact the store keeps of it is read. A state enters the
    /// store only once its code is prepared, so the store holds no state whose code this binary
    /// cannot prepare, and the runtime is ready for the calls at that state.
    pub(crate) fn prepare(
        &self,
        identity: &H256,
        blob: &[u8],
        heap_pages: Option<u64>,
    ) -> Result<(), StoreError> {
        let _ = version_of(
            &self.executor,
            &mut BasicExternalities::new_empty(),
            &RuntimeCode {
                code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(blob)),
                hash: Vec::from(identity.0),
                heap_pages,
            },
        )?;
        Ok(())
    }

    fn insert(&self, code: Code) -> Arc<Code> {
        let code = Arc::new(code);
        let mut codes = self.codes.lock();
        // reason: the authenticated content hash keys the entry.
        if let Some(existing) = codes.get(&code.hash()) {
            return Arc::clone(existing);
        }
        let _ = codes.insert(code.hash(), Arc::clone(&code));
        code
    }
}

impl Code {
    /// The runtime `blob`, with the version it embeds or reports, attached to no store.
    #[expect(clippy::disallowed_types, reason = "code made here is attached to no store")]
    pub fn new(blob: &[u8], executor: &Executor) -> Result<Self, StoreError> {
        Self::authenticated(blob, &crate::code::history::hash(blob).0, None, executor, Weak::new())
    }

    /// The runtime's metadata, derived on first use and kept.
    pub fn metadata(&self) -> Result<Metadata, StoreError> {
        let facts = self.prepared(|| Ok(OFFCHAIN), None)?;
        // reason: prepared succeeds only after a selected typed metadata value is present.
        Ok(facts.metadata()?.expect("prepared facts hold typed metadata").clone())
    }

    /// The SDK's `state_getMetadata` result for this code: its `Metadata_metadata` return value,
    /// decoded as `OpaqueMetadata` and converted to RPC `Bytes`, as `sc-rpc`'s `FullState`
    /// answers (`substrate/client/rpc/src/state/state_full.rs:315-323`). It is kept in
    /// `runtimes/3` with the code's facts and serialized once while they are held.
    pub fn serialized_metadata(&self) -> Result<Arc<RawValue>, StoreError> {
        let facts = self.prepared(|| Ok(OFFCHAIN), None)?;
        if let Some(serialized) = facts.serialized.get() {
            return Ok(Arc::clone(serialized));
        }
        let _preparing_guard = facts.preparing.lock();
        if let Some(serialized) = facts.serialized.get() {
            return Ok(Arc::clone(serialized));
        }
        let metadata: OpaqueMetadata = match facts.legacy.response.get() {
            Some(response) => shukuzo_core::scale::decode_all(response)?,
            None => {
                // reason: API 2 typing negotiates its export; the legacy RPC calls this export.
                let bytes = self.call(&OFFCHAIN, "Metadata_metadata", &[])?;
                let metadata: OpaqueMetadata = shukuzo_core::scale::decode_all(&bytes)?;
                let response = Arc::<[u8]>::from(bytes);
                self.publish(
                    &facts,
                    Preparation {
                        responses: vec![(Call::METADATA, &facts.legacy, response)],
                        ..Preparation::default()
                    },
                )?;
                metadata
            }
        };
        let serialized =
            Arc::from(serde_json::value::to_raw_value(&sp_core::Bytes::from(metadata))?);
        Ok(Arc::clone(facts.serialized.get_or_init(|| serialized)))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "the code derives its own facts on first use, and holds the store weakly"
    )]
    fn attached(&self, store: Weak<Store>) -> Self {
        Self {
            blob: Arc::clone(&self.blob),
            hash: self.hash,
            version: self.version.clone(),
            executor: self.executor.clone(),
            facts: OnceLock::new(),
            store,
        }
    }

    /// Only authenticated state/file content and the public raw-byte boundary supply this hash.
    #[expect(
        clippy::disallowed_types,
        reason = "the code derives its own facts on first use, and holds the store weakly"
    )]
    fn authenticated(
        blob: &[u8],
        hash: &[u8; DIGEST_BYTES],
        facts: Option<Arc<Prepared>>,
        executor: &Executor,
        store: Weak<Store>,
    ) -> Result<Self, StoreError> {
        if let Some(facts) = facts {
            return Ok(Self {
                blob: Arc::from(blob),
                hash: *hash,
                version: facts.version.clone(),
                executor: executor.clone(),
                facts: OnceLock::from(facts),
                store,
            });
        }
        let wasm = sp_maybe_compressed_blob::decompress(
            blob,
            sp_maybe_compressed_blob::CODE_BLOB_BOMB_LIMIT,
        )?;
        let runtime_blob = RuntimeBlob::new(&wasm)?;
        let embedded = read_embedded_version(&runtime_blob)?;
        drop(runtime_blob);
        let version = match embedded {
            Some(version) => version,
            None => version_of(
                executor,
                &mut BasicExternalities::new_empty(),
                &RuntimeCode {
                    code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(blob)),
                    hash: Vec::from(hash),
                    heap_pages: None,
                },
            )?,
        };
        Ok(Self {
            blob: Arc::from(blob),
            hash: *hash,
            version,
            executor: executor.clone(),
            facts: OnceLock::new(),
            store,
        })
    }

    /// The runtime code as stored, possibly compressed.
    pub fn blob(&self) -> &[u8] {
        &self.blob
    }

    /// The BLAKE2-256 hash of the blob.
    pub fn hash(&self) -> [u8; DIGEST_BYTES] {
        self.hash
    }

    /// The runtime's version.
    pub fn version(&self) -> &RuntimeVersion {
        &self.version
    }

    fn configuration<T: Decode>(&self) -> Result<T, StoreError> {
        let bytes = self.call(&OFFCHAIN, "BabeApi_configuration", &[])?;
        Ok(shukuzo_core::scale::decode_all(&bytes)?)
    }

    fn duration(&self) -> Duration {
        let aura = match self.version.api_version(&sp_crypto_hashing::blake2_64(b"AuraApi")) {
            None => None,
            Some(1) => Some(self.aura_slot_duration().map(|duration| duration.as_millis())),
            Some(_) => return Duration::None,
        };
        let babe = match self.version.api_version(&sp_crypto_hashing::blake2_64(b"BabeApi")) {
            None => None,
            Some(1) => Some(
                self.configuration::<sp_consensus_babe::BabeConfigurationV1>()
                    .map(|config| config.slot_duration),
            ),
            Some(2) => Some(
                self.configuration::<sp_consensus_babe::BabeConfiguration>()
                    .map(|config| config.slot_duration),
            ),
            Some(_) => return Duration::None,
        };
        let (Ok(aura), Ok(babe)) = (aura.transpose(), babe.transpose()) else {
            return Duration::None;
        };
        match (aura.filter(|value| *value != 0), babe.filter(|value| *value != 0)) {
            (Some(left), Some(right)) if left != right => {
                Duration::Differ { aura: left, babe: right }
            }
            (Some(value), _) | (None, Some(value)) => Duration::Declared(value),
            (None, None) => Duration::None,
        }
    }

    /// The supported Aura runtime derives this value from its code's timestamp constants.
    /// The decoded duration and its exact response belong to the executed code's facts.
    pub fn aura_slot_duration(&self) -> Result<sp_consensus_slots::SlotDuration, StoreError> {
        let facts = self.record()?;
        if let Some(duration) = facts.aura.get() {
            return Ok(duration.duration);
        }
        self.prepare_aura_slot_duration(&facts)
    }

    fn runtime_code<'code>(
        &self,
        fetcher: &'code WrappedRuntimeCode<'_>,
        heap_pages: Option<u64>,
    ) -> RuntimeCode<'code> {
        RuntimeCode { code_fetcher: fetcher, hash: Vec::from(self.hash), heap_pages }
    }

    pub(crate) fn validate_execution(&self, heap_pages: Option<u64>) -> Result<(), StoreError> {
        let _ = version_of(
            &self.executor,
            &mut BasicExternalities::new_empty(),
            &self.runtime_code(&WrappedRuntimeCode(Cow::Borrowed(&self.blob)), heap_pages),
        )?;
        Ok(())
    }

    /// [`Self::metadata`], derived where `runtimes/3` lacks it on the instance that executed a block
    /// whose parent state holds `heap_pages`: the SDK keys an instance by code and heap strategy
    /// (`substrate/client/executor/src/wasm_runtime.rs:235-237`), which an Onchain call takes
    /// from `:heappages` (`executor.rs:511-523`). `heap_pages` is read only for a derivation.
    pub(crate) fn executed_metadata(
        &self,
        heap_pages: impl FnOnce() -> Result<Option<u64>, StoreError>,
    ) -> Result<Metadata, StoreError> {
        let facts = self.prepared(
            || Ok(Instance { context: CallContext::Onchain, heap_pages: heap_pages()? }),
            None,
        )?;
        // reason: prepared succeeds only after a selected typed metadata value is present.
        Ok(facts.metadata()?.expect("prepared facts hold typed metadata").clone())
    }

    /// Exact successful SDK `state_call` responses of this code's storage-free metadata APIs.
    /// Canonical requests select the code's facts directly; other calls belong to the SDK.
    #[inline]
    pub fn serialized_call(&self, call: Call) -> Result<Arc<RawValue>, StoreError> {
        if let Some(facts) = self.facts.get()
            && let Requested::Known(response) = facts.requested(call)
            && let Some(serialized) = response.serialized.get()
        {
            return Ok(Arc::clone(serialized));
        }
        self.unserialized_call(call)
    }

    // reason: out of line, so a memoized answer returns without the frame preparation needs.
    #[cold]
    #[inline(never)]
    fn unserialized_call(&self, call: Call) -> Result<Arc<RawValue>, StoreError> {
        if let Some(facts) = self.facts.get() {
            return self.prepare_serialized_call(facts, call, facts.requested(call));
        }
        let facts = self.record()?;
        self.prepare_serialized_call(&facts, call, facts.requested(call))
    }

    // reason: out of line, so the memoized answer of `serialized_call` keeps its small frame.
    #[cold]
    fn prepare_serialized_call(
        &self,
        facts: &Prepared,
        call: Call,
        requested: Requested<'_>,
    ) -> Result<Arc<RawValue>, StoreError> {
        let _preparing_guard = facts.preparing.lock();
        let requested = match requested {
            Requested::Version(version) => match facts.versions.calls.get() {
                Some(versions) => match Versions::requested(versions, version) {
                    Some(response) => Requested::Known(response),
                    None => Requested::Unlisted,
                },
                None => Requested::Version(version),
            },
            known @ (Requested::Known(..) | Requested::Unlisted) => known,
        };
        if let Requested::Known(prepared) = requested
            && let Some(response) = prepared.response.get()
        {
            return prepared.serialized(response);
        }
        let fetcher = WrappedRuntimeCode(Cow::Borrowed(&self.blob));
        let runtime_code = self.runtime_code(&fetcher, None);
        let raw = Arc::<[u8]>::from(self.execute(&runtime_code, call)?);
        let value = response_json(&raw)?;
        let versions;
        let mut preparation = Preparation::default();
        let selected = match requested {
            Requested::Known(response) => {
                if call == Call::VERSIONS {
                    preparation.versions = Some(Versions::decode(&raw));
                }
                response
            }
            Requested::Unlisted => return Ok(value),
            Requested::Version(version) => {
                let Ok(bytes) = self.execute(&runtime_code, Call::VERSIONS) else {
                    return Ok(value);
                };
                let supplied = Arc::<[u8]>::from(bytes);
                versions = Versions::decode(&supplied);
                let Some(selected) = Versions::requested(&versions, version) else {
                    return Ok(value);
                };
                preparation.responses.push((Call::VERSIONS, &facts.versions.response, supplied));
                preparation.versions = Some(versions.clone());
                selected
            }
        };
        preparation.responses.push((call, selected, raw));
        self.publish(facts, preparation)?;
        let _ = selected.serialized.get_or_init(|| Arc::clone(&value));
        Ok(value)
    }

    /// The Offchain answer of this code's runtime to the canonical `call`.
    fn execute(&self, runtime_code: &RuntimeCode<'_>, call: Call) -> Result<Vec<u8>, StoreError> {
        self.executor
            .execute_call(
                &mut BasicExternalities::new_empty(),
                runtime_code,
                call.method(),
                &call.input(),
                CallContext::Offchain,
            )
            .map_err(executed)
    }

    fn publish(&self, facts: &Prepared, preparation: Preparation<'_>) -> Result<(), StoreError> {
        let (typed, selected) = match preparation.typed {
            Some(Ok((metadata, bytes))) => {
                let selected = Ok((Arc::clone(&metadata.resolution), bytes));
                (Some(metadata), Some(selected))
            }
            Some(Err(reason)) => (None, Some(Err(reason))),
            None => (None, None),
        };
        if let Some(store) = self.store.upgrade() {
            // Admission can settle the code while this caller still holds its earlier answers.
            let _writing_guard = store.core().writing.lock();
            let write = store.core().db.begin_write()?;
            let current = Prepared::current(&write, &self.hash)?;
            let held = match &current {
                Some(recorded) => recorded,
                None => facts,
            };
            let mut responses = held.responses();
            for (call, _, response) in &preparation.responses {
                if !responses.iter().any(|(recorded, _)| recorded == call) {
                    responses.push((*call, Arc::clone(response)));
                }
            }
            let selection = match held.selected.get() {
                Some(recorded) => Some(recorded),
                None => selected.as_ref(),
            };
            let aura = match held.aura.get() {
                Some(recorded) => Some(recorded),
                None => preparation.aura.as_ref(),
            };
            let identity = match selection {
                Some(Ok((_, bytes))) => Some(match (&typed, facts.typed.get()) {
                    (Some(metadata), _) | (None, Some(metadata)) => metadata.identity(),
                    (None, None) => sp_crypto_hashing::blake2_256(bytes),
                }),
                Some(Err(_)) | None => None,
            };
            write_recording(
                &write,
                &self.hash,
                &held.encode_responses(&responses, selection, aura),
                identity.as_ref(),
            )?;
            store.core().publish(
                write,
                store.core().facts(),
                crate::store::Durability::Unflushed,
            )?;
        }
        for (_, slot, response) in preparation.responses {
            let _ = slot.response.get_or_init(|| response);
        }
        if let Some(versions) = preparation.versions {
            let _ = facts.versions.calls.get_or_init(|| versions);
        }
        if let Some(typed) = typed {
            let _ = facts.typed.get_or_init(|| typed);
        }
        if let Some(selected) = selected {
            let _ = facts.selected.get_or_init(|| selected);
        }
        if let Some(aura) = preparation.aura {
            let _ = facts.aura.get_or_init(|| aura);
        }
        Ok(())
    }

    fn prepare_aura_slot_duration(
        &self,
        facts: &Prepared,
    ) -> Result<sp_consensus_slots::SlotDuration, StoreError> {
        let _preparing_guard = facts.preparing.lock();
        if let Some(duration) = facts.aura.get() {
            return Ok(duration.duration);
        }
        let aura = Aura::decode(self.call(&OFFCHAIN, "AuraApi_slot_duration", &[])?)?;
        let duration = aura.duration;
        self.publish(facts, Preparation { aura: Some(aura), ..Preparation::default() })?;
        Ok(duration)
    }

    fn record(&self) -> Result<Arc<Prepared>, StoreError> {
        if let Some(facts) = self.facts.get() {
            return Ok(Arc::clone(facts));
        }
        let found =
            self.store.upgrade().map(|store| stored(&store, &self.hash)).transpose()?.flatten();
        Ok(self.recorded(found))
    }

    /// The facts of this code given what `runtimes/3` holds for its hash.
    fn recorded(&self, found: Option<Arc<Prepared>>) -> Arc<Prepared> {
        if let Some(facts) = self.facts.get() {
            return Arc::clone(facts);
        }
        let store = self.store.upgrade();
        let facts = match found {
            Some(facts) => facts,
            None => Arc::new(Prepared::new(self.version.clone())),
        };
        let facts = if let Some(store) = &store {
            let mut preparations = store.runtimes().preparations.lock();
            trim(&mut preparations, 0, idle_preparation);
            match preparations.get(&self.hash) {
                Some(existing) => Arc::clone(existing),
                None => {
                    let _ = preparations.insert(self.hash, Arc::clone(&facts));
                    facts
                }
            }
        } else {
            facts
        };
        Arc::clone(self.facts.get_or_init(|| facts))
    }

    /// The owned facts remain usable after the Store drops; their weak persistence owner keeps no
    /// database open. A derivation calls the instance `instance` selects, read before the
    /// preparation lock.
    fn prepared<F: FnOnce() -> Result<Instance, StoreError>>(
        &self,
        instance: F,
        names: Option<&mut Names>,
    ) -> Result<Arc<Prepared>, StoreError> {
        let facts = self.record()?;
        if facts.selected.get().is_none() {
            let instance = instance()?;
            let _preparing_guard = facts.preparing.lock();
            if facts.selected.get().is_none() {
                let mut versions = None;
                let mut preparation = Preparation::default();
                let selected =
                    self.select(&facts, &instance, &mut preparation, &mut versions, names);
                let (choice, failure) = match selected {
                    Ok(value) => (Ok(value), None),
                    Err(error) => {
                        (Err(Unread::Invalid(shukuzo_core::error::report(&error))), Some(error))
                    }
                };
                preparation.typed = Some(choice);
                self.publish(&facts, preparation)?;
                if let Some(error) = failure {
                    return Err(error);
                }
            }
        }
        if let Some(Err(reason)) = facts.selected.get() {
            return Err(StoreError::UnreadDeclaration(Box::new(reason.clone())));
        }
        Ok(facts)
    }

    fn select<'facts>(
        &self,
        facts: &'facts Prepared,
        instance: &Instance,
        preparation: &mut Preparation<'facts>,
        supplied: &'facts mut Option<Result<Versioned, shukuzo_core::scale::ScaleError>>,
        names: Option<&mut Names>,
    ) -> Result<(Metadata, Vec<u8>), StoreError> {
        let api = self.version.apis.iter().find(|(id, _)| *id == METADATA_API);
        let (call, selected, expected) = match api.map(|(_, version)| *version) {
            Some(1) => (Call::METADATA, &facts.legacy, None),
            Some(2) => {
                let versions = match facts.versions.calls.get() {
                    Some(held) => held,
                    None => {
                        let raw =
                            Arc::<[u8]>::from(self.call(instance, Call::VERSIONS.method(), &[])?);
                        let listed = supplied.insert(Versions::decode(&raw));
                        preparation.responses.push((Call::VERSIONS, &facts.versions.response, raw));
                        preparation.versions = Some(listed.clone());
                        listed
                    }
                };
                let listed = versions.as_ref().map_err(Clone::clone)?;
                let newest = listed
                    .iter()
                    .filter(|(version, _)| (14..=16).contains(version))
                    .max_by_key(|(version, _)| *version);
                let Some((version, selected)) = newest else {
                    return Err(StoreError::UnsupportedMetadata);
                };
                (Call::version(version), selected, Some(version))
            }
            Some(_) | None => return Err(StoreError::UnsupportedMetadata),
        };
        let raw = match selected.response.get() {
            Some(response) => Arc::clone(response),
            None => {
                let response =
                    Arc::<[u8]>::from(self.call(instance, call.method(), &call.input())?);
                preparation.responses.push((call, selected, Arc::clone(&response)));
                response
            }
        };
        let metadata: OpaqueMetadata = match expected {
            None => shukuzo_core::scale::decode_all(&raw)?,
            Some(_) => shukuzo_core::scale::decode_all::<Option<_>>(&raw)?
                .ok_or(StoreError::UnsupportedMetadata)?,
        };
        let typed = Metadata::decode(&metadata, None, names)?;
        if expected.is_some_and(|version| typed.original().1.version() != version) {
            return Err(StoreError::UnsupportedMetadata);
        }
        Ok((typed, Vec::from(&metadata[..])))
    }

    fn call(&self, instance: &Instance, method: &str, input: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.call_over(sp_storage::Storage::default(), instance, method, input)
    }

    /// `method` of this code executed over `storage`, such as a chain spec's genesis storage, on
    /// `instance`.
    pub(crate) fn call_over(
        &self,
        storage: sp_storage::Storage,
        instance: &Instance,
        method: &str,
        input: &[u8],
    ) -> Result<Vec<u8>, StoreError> {
        self.call_with(&mut BasicExternalities::new(storage), instance, method, input)
    }

    /// Executes an export against the already built state, including a genesis trie.
    pub(crate) fn call_with(
        &self,
        ext: &mut dyn sp_externalities::Externalities,
        instance: &Instance,
        method: &str,
        input: &[u8],
    ) -> Result<Vec<u8>, StoreError> {
        let Instance { context, heap_pages } = *instance;
        let bytes = call(
            &self.executor,
            ext,
            &self.runtime_code(&WrappedRuntimeCode(Cow::Borrowed(&self.blob)), heap_pages),
            method,
            input,
            context,
        )?;

        Ok(bytes)
    }
}

/// `method` of the runtime `code` over `ext`, as every runtime call of the store runs: code this
/// binary cannot prepare is refused as [`StoreError::Unpreparable`], the refusal the executor
/// holds in place of its runtime.
pub(crate) fn call(
    executor: &Executor,
    ext: &mut dyn sp_externalities::Externalities,
    code: &RuntimeCode<'_>,
    method: &str,
    input: &[u8],
    context: CallContext,
) -> Result<Vec<u8>, StoreError> {
    executor.execute_call(ext, code, method, input, context).map_err(refused)
}

/// The version of the runtime `code`, refused as [`call`] refuses.
fn version_of(
    executor: &Executor,
    ext: &mut dyn sp_externalities::Externalities,
    code: &RuntimeCode<'_>,
) -> Result<RuntimeVersion, StoreError> {
    executor.version(ext, code).map_err(refused)
}

/// `failure` as the store states it: code this binary cannot prepare as its own refusal.
fn refused(failure: shukuzo_executor::Failure) -> StoreError {
    match failure {
        shukuzo_executor::Failure::Unpreparable(code) => StoreError::Unpreparable(code),
        shukuzo_executor::Failure::Sdk(error) => StoreError::CallRuntime(error),
    }
}

/// `failure` of a canonical call as the client states it, as the SDK's `state_call` answers it.
fn executed(failure: shukuzo_executor::Failure) -> StoreError {
    match failure {
        shukuzo_executor::Failure::Sdk(error) => {
            StoreError::from(sp_blockchain::Error::Execution(error))
        }
        unpreparable @ shukuzo_executor::Failure::Unpreparable(_) => refused(unpreparable),
    }
}

fn response_json(response: &[u8]) -> Result<Arc<RawValue>, StoreError> {
    Ok(Arc::from(serde_json::value::to_raw_value(&sp_core::Bytes(Vec::from(response)))?))
}

/// The value at `key`, derived only when `map` holds none. A miss derives outside the guard; the
/// first insert wins.
fn shared<K: core::hash::Hash + PartialEq, V: Clone>(
    map: &Mutex<Map<K, V>>,
    key: K,
    derive: impl FnOnce() -> Result<V, StoreError>,
) -> Result<V, StoreError> {
    if let Some(value) = map.lock().get(&key) {
        return Ok(value.clone());
    }
    let value = derive()?;
    let mut map = map.lock();
    // reason: a length-limited map with a nonzero capacity accepts every entry.
    let shared = map.get_or_insert(key, || value).expect("bounded runtime cache entry");
    Ok(shared.clone())
}

#[cfg(test)]
mod tests;
