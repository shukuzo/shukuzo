//! Runtime code, its metadata and calls into it through the SDK executor.

use core::hash::BuildHasherDefault;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::sync::{Arc, OnceLock, Weak};

use frame_metadata::RuntimeMetadataPrefixed;
use parity_scale_codec::{Decode, Encode as _};
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable as _, TableDefinition};
use sc_executor::error::WasmError;
use sc_executor_common::runtime_blob::RuntimeBlob;
use schnellru::{ByLength, LruMap};
use serde_json::value::RawValue;
use shukuzo_core::memory::Charge;
use shukuzo_core::scale::{self, ScaleError};
use shukuzo_executor::{Executor, PendingForm};
use sp_core::H256;
use sp_core::traits::{CallContext, RuntimeCode, WrappedRuntimeCode};
use sp_state_machine::BasicExternalities;
use sp_version::RuntimeVersion;

use crate::chain::Spec;
use crate::code::declared::compile::{self, Names};
use crate::code::declared::{Duration, Resolution, Unread};
use crate::code::history::Content;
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

    /// The metadata the runtime declared.
    pub fn original(&self) -> &Arc<RuntimeMetadataPrefixed> {
        &self.original.0
    }

    /// The identity of the declared metadata.
    #[cfg(any(test, feature = "testing"))]
    pub fn identity(&self) -> [u8; DIGEST_BYTES] {
        self.original.1
    }

    /// Compiles every declaration row through the same admission compiler.
    pub(crate) fn names(&self) -> Result<Names, StoreError> {
        let Some(pallets) = self.declarations.as_deref() else {
            return Err(StoreError::UnsupportedMetadata);
        };
        let mut names = Names::new();
        let _ = compile::resolve(
            &self.original.0,
            &self.original.1,
            pallets,
            Some(Arc::clone(&self.resolution)),
            Some(&mut names),
        )?;
        Ok(names)
    }

    fn decode(
        bytes: &[u8],
        known: Option<Arc<Resolution>>,
        names: Option<&mut Names>,
    ) -> Result<Self, StoreError> {
        let metadata: Arc<RuntimeMetadataPrefixed> = Arc::new(scale::decode_all(bytes)?);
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
pub(crate) const METADATA_API: [u8; 8] = [0x37, 0xE3, 0x97, 0xFC, 0x7C, 0x91, 0xF5, 0xE4];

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

    fn version(version: u32) -> Self {
        Self(Selector::Version(version))
    }

    fn metadata(version: Option<u32>) -> Self {
        match version {
            None => Self::METADATA,
            Some(number) => Self::version(number),
        }
    }

    fn key(self, hash: &[u8; DIGEST_BYTES]) -> ([u8; DIGEST_BYTES], u8, u32) {
        match self.0 {
            Selector::Core => (*hash, CORE_TAG, 0),
            Selector::Metadata => (*hash, METADATA_TAG, 0),
            Selector::Versions => (*hash, VERSIONS_TAG, 0),
            Selector::Version(version) => (*hash, VERSION_TAG, version),
        }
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

/// Distinct codes kept by the store and runtimes kept linked by the executor.
pub const RUNTIMES: u32 = 16;
/// Successful runtime preparations, keyed by the executed code hash. Raw code discovery never
/// promises a metadata API.
pub(crate) const PREPARED: TableDefinition<'_, [u8; 32], &[u8]> = TableDefinition::new("runtimes");

const CORE_TAG: u8 = 0;
const METADATA_TAG: u8 = 1;
const VERSIONS_TAG: u8 = 2;
const VERSION_TAG: u8 = 3;

/// Exact call responses by executed code hash, selector and version argument.
pub(crate) const RESPONSES: TableDefinition<'_, ([u8; DIGEST_BYTES], u8, u32), &[u8]> =
    TableDefinition::new("runtime-responses");

/// Admission records the consensus outcome by executed code hash, even for untyped code.
pub(crate) const DURATIONS: TableDefinition<'_, [u8; 32], &[u8]> =
    TableDefinition::new("slot-durations");

/// Metadata and exact successful code-constant call results belong to the executed code hash.
/// API 2 selected typing metadata can differ from the original `Metadata_metadata` response.
#[expect(
    clippy::disallowed_types,
    reason = "each fact is derived once on first use and read by every holder of the shared value"
)]
pub(crate) struct Prepared {
    version: RuntimeVersion,
    selected: OnceLock<Selection<Arc<Resolution>>>,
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
    calls: OnceLock<Result<Versioned, ScaleError>>,
}

impl Versions {
    fn decode(response: &[u8]) -> Result<Versioned, ScaleError> {
        let mut versions = scale::decode_all::<Vec<u32>>(response)?;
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
    fn requested(calls: &Result<Versioned, ScaleError>, version: u32) -> Option<&PreparedResponse> {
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
        let duration = scale::decode_all(&response)?;
        Ok(Self { duration, response })
    }
}

/// Admission checks for a code substitute before it reads selected metadata.
pub(crate) enum Admitted {
    Recorded { hash: [u8; DIGEST_BYTES], row: RuntimeRow<Arc<Resolution>> },
    Executable(Code),
}

impl Admitted {
    /// The version of the code.
    pub(crate) fn version(&self) -> &RuntimeVersion {
        match self {
            Self::Recorded { hash: _, row } => &row.version,
            Self::Executable(code) => code.version(),
        }
    }
}

type Selection<T> = Result<(T, Option<u32>), Unread>;
type Choice<T> = Option<Result<T, Unread>>;

/// A selection names the legacy response or a particular metadata version.
pub(crate) struct RuntimeRow<T> {
    pub version: RuntimeVersion,
    pub selected: Option<Selection<T>>,
    pub aura: Option<Vec<u8>>,
}

/// The `Core` API version whose runtime version has every field.
const COMPLETE: u32 = 4;

/// A recorded version includes every field even for runtimes predating that field.
#[derive(Debug, Clone, PartialEq, Eq, parity_scale_codec::Encode)]
pub struct RecordedVersion(pub RuntimeVersion);

impl Decode for RecordedVersion {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        RuntimeVersion::decode_with_version_hint(input, Some(COMPLETE)).map(Self)
    }
}

impl<T: Decode> Decode for RuntimeRow<T> {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let RecordedVersion(version) = RecordedVersion::decode(input)?;
        let selected = Decode::decode(input)?;
        let aura = Decode::decode(input)?;
        Ok(Self { version, selected, aura })
    }
}

#[derive(Default)]
struct Preparation<'response> {
    responses: Vec<(Call, &'response PreparedResponse, Arc<[u8]>)>,
    versions: Option<Result<Versioned, ScaleError>>,
    typed: Choice<(Metadata, Option<u32>)>,
    aura: Option<Aura>,
}

impl Prepared {
    pub(crate) fn metadata(&self) -> Result<Option<&Metadata>, StoreError> {
        let Some(Ok((outcome, version))) = self.selected.get() else { return Ok(None) };
        if let Some(metadata) = self.typed.get() {
            return Ok(Some(metadata));
        }
        let _preparing_guard = self.preparing.lock();
        if let Some(metadata) = self.typed.get() {
            return Ok(Some(metadata));
        }
        let metadata =
            Metadata::decode(self.selected_bytes(*version)?, Some(Arc::clone(outcome)), None)?;
        Ok(Some(self.typed.get_or_init(|| metadata)))
    }

    fn selected_bytes(&self, version: Option<u32>) -> Result<&[u8], StoreError> {
        let call = Call::metadata(version);
        let Requested::Known(slot) = self.requested(call) else {
            return Err(StoreError::MissingRecord);
        };
        payload(slot.response.get().ok_or(StoreError::MissingRecord)?, version)
    }

    /// Reads the original export under the preparation lock. API 2 may have selected
    /// a different export for typing.
    fn legacy_metadata<
        C: core::borrow::Borrow<Code>,
        F: FnOnce() -> Result<C, StoreError>,
        T,
        Read: FnOnce(&[u8]) -> Result<T, StoreError>,
    >(
        &self,
        code: F,
        read: Read,
    ) -> Result<T, StoreError> {
        if let Some(response) = self.legacy.response.get() {
            return read(payload(response, None)?);
        }
        let code = code()?;
        let bytes = code.borrow().call(&OFFCHAIN, Call::METADATA.method(), &[])?;
        let metadata = read(payload(&bytes, None)?)?;
        code.borrow().publish(
            self,
            Preparation {
                responses: vec![(Call::METADATA, &self.legacy, Arc::from(bytes))],
                ..Preparation::default()
            },
        )?;
        Ok(metadata)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "each fact is derived once on first use and read by every holder of the shared value"
    )]
    fn restore<Table: redb::ReadableTable<([u8; DIGEST_BYTES], u8, u32), &'static [u8]>>(
        row: RuntimeRow<Arc<Resolution>>,
        hash: &[u8; DIGEST_BYTES],
        responses: &Table,
    ) -> Result<Self, StoreError> {
        let mut facts = Self::new(row.version);
        if let Some(choice) = row.selected {
            facts.selected = OnceLock::from(choice);
        }
        if let Some(response) = row.aura {
            facts.aura = OnceLock::from(Aura::decode(response)?);
        }
        // The versions response precedes every numbered response in key order.
        for entry in responses.range(Call::CORE.key(hash)..=Call::version(u32::MAX).key(hash))? {
            let (key, body) = entry?;
            let response = Arc::<[u8]>::from(body.value());
            let slot = match key.value() {
                (_, CORE_TAG, 0) => &facts.core,
                (_, METADATA_TAG, 0) => &facts.legacy,
                (_, VERSIONS_TAG, 0) => {
                    let _ = facts.versions.calls.get_or_init(|| Versions::decode(&response));
                    &facts.versions.response
                }
                (_, VERSION_TAG, version) => {
                    let Requested::Known(slot) = facts.requested(Call::version(version)) else {
                        return Err(StoreError::UnsupportedMetadata);
                    };
                    slot
                }
                _ => return Err(StoreError::UnsupportedMetadata),
            };
            let _ = slot.response.get_or_init(|| response);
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

    fn responses(&self) -> impl Iterator<Item = (Call, &[u8])> {
        let fixed = [
            (Call::CORE, &self.core),
            (Call::METADATA, &self.legacy),
            (Call::VERSIONS, &self.versions.response),
        ];
        let listed = self.versions.calls.get().and_then(|calls| calls.as_ref().ok());
        let numbered = listed
            .into_iter()
            .flat_map(Versioned::iter)
            .map(|(number, slot)| (Call::version(number), slot));
        fixed
            .into_iter()
            .chain(numbered)
            .filter_map(|(call, slot)| slot.response.get().map(|bytes| (call, bytes.as_ref())))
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

/// Reads just the response selected for typing.
pub(crate) fn recorded_metadata<
    Table: redb::ReadableTable<([u8; DIGEST_BYTES], u8, u32), &'static [u8]>,
>(
    table: &Table,
    hash: &[u8; DIGEST_BYTES],
    version: Option<u32>,
    known: Option<Arc<Resolution>>,
    names: Option<&mut Names>,
) -> Result<Metadata, StoreError> {
    let response =
        table.get(Call::metadata(version).key(hash))?.ok_or(StoreError::MissingRecord)?;
    Metadata::decode(payload(response.value(), version)?, known, names)
}

/// The selected metadata borrows its call's SCALE `OpaqueMetadata`, optionally inside Some.
fn payload(mut bytes: &[u8], version: Option<u32>) -> Result<&[u8], StoreError> {
    if version.is_some() && scale::decode_prefix::<Option<()>>(&mut bytes)?.is_none() {
        scale::decode_all::<()>(bytes)?;
        return Err(StoreError::UnsupportedMetadata);
    }
    let length = scale::decode_prefix::<parity_scale_codec::Compact<u32>>(&mut bytes)?.0;
    // reason: usize holds every u32 on the supported targets.
    let length = usize::try_from(length).expect("a metadata length fits in usize");
    let Some((metadata, rest)) = bytes.split_at_checked(length) else {
        return Err(StoreError::InvalidScale(ScaleError::Decode(parity_scale_codec::Error::from(
            "Not enough data to decode vector",
        ))));
    };
    scale::decode_all::<()>(rest)?;
    Ok(metadata)
}

/// Reads the executing code's version and its RPC metadata when projected.
pub fn record(
    view: &crate::ReadView,
    hash: &[u8; DIGEST_BYTES],
    metadata: Option<&mut Charge>,
) -> Result<(RuntimeVersion, Option<Vec<u8>>), StoreError> {
    let read = &view.committed().read;
    let Some(charge) = metadata else {
        let facts =
            row::<Resolution>(read, hash, crate::error::scale)?.ok_or(StoreError::MissingRecord)?;
        return Ok((facts.version, None));
    };
    let store = view.store();
    let facts = preparation(store, hash, || load(read, hash))?.ok_or(StoreError::MissingRecord)?;
    if let Some(Err(reason)) = facts.selected.get() {
        return Err(StoreError::UnreadDeclaration(Box::new(reason.clone())));
    }
    let _preparing_guard = facts.preparing.lock();
    let value = facts.legacy_metadata(
        || crate::code::history::runtime(store, hash, Some(Arc::clone(&facts))),
        |bytes| {
            let mut value = Vec::new();
            charge.reserve(&mut value, bytes.len())?;
            value.extend_from_slice(bytes);
            Ok(value)
        },
    )?;
    Ok((facts.version.clone(), Some(value)))
}

impl Store {
    /// The version and metadata identity `runtimes` keeps for executed code `hash`, read without
    /// the code's bytes; `None` until a typed reader prepared that code.
    #[cfg(any(test, feature = "testing"))]
    pub fn prepared(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<(RuntimeVersion, [u8; DIGEST_BYTES])>, StoreError> {
        let Some(prepared) = stored_preparation(self, hash)? else { return Ok(None) };
        Ok(prepared.metadata()?.map(|metadata| (prepared.version.clone(), metadata.identity())))
    }

    /// Queues the worker form of an authenticated code without retaining its bytes.
    pub fn worker_form(&self, hash: &[u8; DIGEST_BYTES]) -> Result<PendingForm, WasmError> {
        self.runtimes().worker_form(hash, None)
    }

    /// The version named by an authenticated code hash, from its facts or its kept storage value.
    pub fn runtime_version(&self, hash: &[u8; DIGEST_BYTES]) -> Result<RuntimeVersion, StoreError> {
        match self.runtimes().version(hash)? {
            Some(version) => Ok(version),
            None => Ok(crate::code::history::runtime(self, hash, None)?.version().clone()),
        }
    }
}

fn stored_preparation(
    store: &Store,
    hash: &[u8; DIGEST_BYTES],
) -> Result<Option<Arc<Prepared>>, StoreError> {
    preparation(store, hash, || load(&store.core().db.begin_read()?, hash))
}

fn preparation<F: FnOnce() -> Result<Option<Arc<Prepared>>, StoreError>>(
    store: &Store,
    hash: &[u8; DIGEST_BYTES],
    load: F,
) -> Result<Option<Arc<Prepared>>, StoreError> {
    store.core().report(&crate::sync::Event::RuntimeLookup);
    {
        let mut preparations = store.runtimes().preparations.lock();
        trim(&mut preparations, 0, idle_preparation);
        if let Some(facts) = preparations.get(hash) {
            return Ok(Some(Arc::clone(facts)));
        }
    }
    if let Some(facts) = load()? {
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

fn load(
    read: &redb::ReadTransaction,
    hash: &[u8; DIGEST_BYTES],
) -> Result<Option<Arc<Prepared>>, StoreError> {
    let Some(row) = row(read, hash, StoreError::from)? else { return Ok(None) };
    Ok(Some(Arc::new(Prepared::restore(row, hash, &read.open_table(RESPONSES)?)?)))
}

fn row<T: Decode>(
    read: &redb::ReadTransaction,
    hash: &[u8; DIGEST_BYTES],
    invalid: fn(ScaleError) -> StoreError,
) -> Result<Option<RuntimeRow<T>>, StoreError> {
    let table = match read.open_table(PREPARED) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(StoreError::from(error)),
    };
    table.get(*hash)?.map(|row| scale::decode_all(row.value()).map_err(invalid)).transpose()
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
    write.open_table(RESPONSES)?.retain(|(hash, _, _), _| kept.contains(&hash))?;
    Ok(())
}

/// The facts in the current transaction, without the call responses.
pub(crate) fn current(
    write: &redb::WriteTransaction,
    hash: &[u8; DIGEST_BYTES],
) -> Result<Option<RuntimeRow<Arc<Resolution>>>, StoreError> {
    let table = write.open_table(PREPARED)?;
    Ok(table.get(*hash)?.map(|row| scale::decode_all(row.value())).transpose()?)
}

fn write_row(
    write: &redb::WriteTransaction,
    hash: &[u8; DIGEST_BYTES],
    version: &RuntimeVersion,
    selection: Option<&Selection<Arc<Resolution>>>,
    aura: Option<&[u8]>,
) -> Result<(), StoreError> {
    let encoded = (version, selection, aura).encode();
    let _ = write.open_table(PREPARED)?.insert(*hash, encoded.as_slice())?;
    Ok(())
}

fn write_responses<'response, R: Iterator<Item = (Call, &'response [u8])>>(
    write: &redb::WriteTransaction,
    hash: &[u8; DIGEST_BYTES],
    responses: R,
) -> Result<(), StoreError> {
    let mut table = write.open_table(RESPONSES)?;
    for (call, response) in responses {
        if let redb::Entry::Vacant(entry) = table.entry(call.key(hash))? {
            let _ = entry.insert(response)?;
        }
    }
    Ok(())
}

/// Keys are content hashes already, so the maps hash them deterministically, as the node cache does.
type Map<K, V> = LruMap<K, V, ByLength, BuildHasherDefault<DefaultHasher>>;

/// Live consumers keep their owner; of the map-sole-owned idle values, `trim` keeps the number its
/// caller names. Dropped consumer ownership is collected on the next touch, not by an independent
/// registry.
type Owners<V> = HashMap<[u8; DIGEST_BYTES], V, BuildHasherDefault<DefaultHasher>>;

fn trim<V, F: Fn(&V) -> bool>(owners: &mut Owners<V>, idle_kept: u32, idle: F) {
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

fn map<K: core::hash::Hash + PartialEq, V>(capacity: u32) -> Map<K, V> {
    LruMap::with_hasher(ByLength::new(capacity), BuildHasherDefault::default())
}

/// Executable runtimes, derived once per content hash, sharing their `Code`.
/// Every key is content, so no entry is stale.
pub(crate) struct Cache {
    codes: Mutex<Map<[u8; DIGEST_BYTES], Arc<Code>>>,
    preparations: Mutex<Owners<Arc<Prepared>>>,
    executor: Executor,
    #[expect(
        clippy::disallowed_types,
        reason = "the cache is owned by the store it points back to, so the store is held weakly"
    )]
    store: Weak<Store>,
}

/// The runtime cache's maps, in the order `Cache::entries` counts them.
pub(crate) const MAPS: [&str; 2] = ["codes", "preparations"];

impl Cache {
    /// Starts from the chain input's own runtimes, which the chain keeps derived.
    #[expect(
        clippy::disallowed_types,
        reason = "the cache is owned by the store it points back to, so the store is held weakly"
    )]
    pub(crate) fn new<T>(chain: &Spec<T>, store: Weak<Store>) -> Self {
        let mut codes = map(RUNTIMES);
        for code in
            core::iter::once(chain.code()).chain(chain.substitutes().values().map(|(_, code)| code))
        {
            let _ = codes.insert(code.hash(), Arc::new(code.attached(Weak::clone(&store))));
        }
        Self {
            codes: Mutex::new(codes),
            preparations: Mutex::new(Owners::default()),
            executor: chain.executor().clone(),
            store,
        }
    }

    /// Each map's entries, in `MAPS` order: the count each evicts or trims by. Each count is its
    /// own statement, so each leaf guard drops before the next map's lock is taken.
    pub(crate) fn entries(&self) -> [usize; MAPS.len()] {
        let codes = self.codes.lock().len();
        let preparations = self.preparations.lock().len();
        [codes, preparations]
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
    pub(crate) fn code<B: AsRef<[u8]>, F: FnOnce() -> Result<B, StoreError>>(
        &self,
        hash: &[u8; DIGEST_BYTES],
        blob: F,
    ) -> Result<Arc<Code>, StoreError> {
        self.code_with(hash, blob, || self.stored(hash))
    }

    /// What `runtimes` records for the code `hash` names.
    pub(crate) fn stored(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<Arc<Prepared>>, StoreError> {
        match self.store.upgrade() {
            Some(store) => stored_preparation(&store, hash),
            None => Ok(None),
        }
    }

    /// The version of the code `hash` names, from its prepared facts or the row `runtimes`
    /// records, without reading any call response.
    pub(crate) fn version(
        &self,
        hash: &[u8; DIGEST_BYTES],
    ) -> Result<Option<RuntimeVersion>, StoreError> {
        let Some(store) = self.store.upgrade() else { return Ok(None) };
        store.core().report(&crate::sync::Event::RuntimeLookup);
        if let Some(facts) = self.preparations.lock().get(hash) {
            return Ok(Some(facts.version.clone()));
        }
        let read = store.core().db.begin_read()?;
        Ok(row::<Resolution>(&read, hash, crate::error::scale)?.map(|facts| facts.version))
    }

    /// A cache miss uses the caller's one lookup of prepared facts.
    #[expect(
        clippy::disallowed_types,
        reason = "cached code holds the store weakly, so the cache does not keep it open"
    )]
    pub(crate) fn code_with<
        B: AsRef<[u8]>,
        F: FnOnce() -> Result<B, StoreError>,
        G: FnOnce() -> Result<Option<Arc<Prepared>>, StoreError>,
    >(
        &self,
        hash: &[u8; DIGEST_BYTES],
        blob: F,
        facts: G,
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

    /// The facts `runtimes` holds of the code `hash` in `write`, and beside them the code
    /// itself, read from `blob` until admission records its duration. `None` without a row or blob.
    #[expect(
        clippy::disallowed_types,
        reason = "code that only derives its facts is attached to no store"
    )]
    pub(crate) fn admitted<B: AsRef<[u8]>, F: FnOnce() -> Result<Option<B>, StoreError>>(
        &self,
        write: &redb::WriteTransaction,
        hash: &[u8; DIGEST_BYTES],
        blob: F,
    ) -> Result<Option<Admitted>, StoreError> {
        let recorded = write.open_table(DURATIONS)?.get(*hash)?.is_some();
        let row = current(write, hash)?;
        let settled = row.as_ref().is_some_and(|row| row.selected.is_some());
        let blob = if recorded && settled { None } else { blob()? };
        let Some(blob) = blob else {
            return Ok(row.map(|row| Admitted::Recorded { hash: *hash, row }));
        };
        let held = match row {
            Some(row) => {
                Some(Arc::new(Prepared::restore(row, hash, &write.open_table(RESPONSES)?)?))
            }
            None => None,
        };
        let code = Code::authenticated(blob.as_ref(), hash, held, &self.executor, Weak::new())?;
        Ok(Some(Admitted::Executable(code)))
    }

    /// Collects a selected code's names, recording a first selection in the same transaction.
    pub(crate) fn declared(
        &self,
        write: &redb::WriteTransaction,
        admitted: Admitted,
    ) -> Result<Names, StoreError> {
        let mut names = Names::new();
        let code = match admitted {
            Admitted::Executable(code) => code,
            Admitted::Recorded { hash, row } => {
                if let Some(Ok((outcome, version))) = row.selected
                    && outcome.is_ok()
                {
                    let table = write.open_table(RESPONSES)?;
                    let _ =
                        recorded_metadata(&table, &hash, version, Some(outcome), Some(&mut names))?;
                }
                return Ok(names);
            }
        };
        let _ =
            write.open_table(DURATIONS)?.insert(code.hash, code.duration().encode().as_slice())?;
        let held = code.record()?;
        if let Some(selection) = held.selected.get() {
            if let Ok((outcome, version)) = selection
                && outcome.is_ok()
            {
                let bytes = held.selected_bytes(*version)?;
                let _ = Metadata::decode(bytes, Some(Arc::clone(outcome)), Some(&mut names))?;
            }
            return Ok(names);
        }
        if let Err(error) = code.prepared(|| Ok(OFFCHAIN), Some(&mut names)) {
            if held.selected.get().is_none() {
                return Err(error);
            }
            names.clear();
        }
        let aura = held.aura.get().map(|aura| aura.response.as_slice());
        write_row(write, &code.hash, &held.version, held.selected.get(), aura)?;
        write_responses(write, &code.hash, held.responses())?;
        let mut preparations = self.preparations.lock();
        trim(&mut preparations, 0, idle_preparation);
        let _ = preparations.insert(code.hash, held);
        Ok(names)
    }

    /// Import depends only on the execution form.
    pub(crate) fn warm(&self, hash: &H256, written: Option<&Arc<crate::changes::Changes>>) {
        if let Err(error) = self.worker_form(&hash.0, written) {
            log::warn!("Cannot queue runtime {hash:#x}: {error}");
        }
    }

    /// Returns the version the executor prepared for this blob and heap without consulting
    /// the store's runtime records. A state enters the store only once its code is prepared.
    pub(crate) fn prepare(
        &self,
        identity: &H256,
        blob: &[u8],
        heap_pages: Option<u64>,
    ) -> Result<RuntimeVersion, StoreError> {
        version_of(
            &self.executor,
            &mut BasicExternalities::new_empty(),
            &RuntimeCode {
                code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(blob)),
                hash: Vec::from(identity.0),
                heap_pages,
            },
        )
    }

    /// A block under import still owns its write. After it drains, history supplies the bytes.
    #[expect(
        clippy::disallowed_types,
        reason = "queued reads keep neither a block nor its store alive"
    )]
    fn worker_form(
        &self,
        hash: &[u8; DIGEST_BYTES],
        written: Option<&Arc<crate::changes::Changes>>,
    ) -> Result<PendingForm, WasmError> {
        let store = Weak::clone(&self.store);
        let changes = written.map(Arc::downgrade);
        let identity = *hash;
        self.executor.worker_form(hash, move || {
            if let Some(changes) = changes.and_then(|value| value.upgrade()) {
                return crate::code::history::written_code(&changes)
                    .map(Arc::from)
                    .ok_or(WasmError::CodeNotFound);
            }
            let store = store.upgrade().ok_or(WasmError::CodeNotFound)?;
            match crate::code::history::content(&store, &identity) {
                Ok(Content::Code(code)) => Ok(Arc::clone(&code.blob)),
                Ok(Content::Blob(blob)) => Ok(Arc::from(blob.bytes())),
                Err(error) => Err(WasmError::Other(format!("cannot read runtime: {error}"))),
            }
        })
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
    pub fn try_new(blob: &[u8], executor: &Executor) -> Result<Self, StoreError> {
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
    /// `runtime-responses` and serialized once while the code's facts are held.
    pub fn serialized_metadata(&self) -> Result<Arc<RawValue>, StoreError> {
        let facts = self.prepared(|| Ok(OFFCHAIN), None)?;
        if let Some(serialized) = facts.serialized.get() {
            return Ok(Arc::clone(serialized));
        }
        let _preparing_guard = facts.preparing.lock();
        if let Some(serialized) = facts.serialized.get() {
            return Ok(Arc::clone(serialized));
        }
        let serialized = facts.legacy_metadata(|| Ok(self), response_json)?;
        Ok(Arc::clone(facts.serialized.get_or_init(|| serialized)))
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

    /// The supported Aura runtime derives this value from its code's timestamp constants.
    /// The decoded duration and its exact response belong to the executed code's facts.
    pub fn aura_slot_duration(&self) -> Result<sp_consensus_slots::SlotDuration, StoreError> {
        let facts = self.record()?;
        if let Some(duration) = facts.aura.get() {
            return Ok(duration.duration);
        }
        self.prepare_aura_slot_duration(&facts)
    }

    pub(crate) fn validate_execution(&self, heap_pages: Option<u64>) -> Result<(), StoreError> {
        let _ = version_of(
            &self.executor,
            &mut BasicExternalities::new_empty(),
            &self.runtime_code(&WrappedRuntimeCode(Cow::Borrowed(&self.blob)), heap_pages),
        )?;
        Ok(())
    }

    /// [`Self::metadata`], derived where `runtimes` lacks it on the instance that executed a block
    /// whose parent state holds `heap_pages`: the SDK keys an instance by code and heap strategy
    /// (`substrate/client/executor/src/wasm_runtime.rs:235-237`), which an Onchain call takes
    /// from `:heappages` (`executor.rs:511-523`). `heap_pages` is read only for a derivation.
    pub(crate) fn executed_metadata<F: FnOnce() -> Result<Option<u64>, StoreError>>(
        &self,
        heap_pages: F,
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
        let embedded = sc_executor::read_embedded_version(&runtime_blob)?;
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

    fn configuration<T: Decode>(&self) -> Result<T, StoreError> {
        let bytes = self.call(&OFFCHAIN, "BabeApi_configuration", &[])?;
        Ok(scale::decode_all(&bytes)?)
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

    fn runtime_code<'code>(
        &self,
        fetcher: &'code WrappedRuntimeCode<'_>,
        heap_pages: Option<u64>,
    ) -> RuntimeCode<'code> {
        RuntimeCode { code_fetcher: fetcher, hash: Vec::from(self.hash), heap_pages }
    }

    fn unserialized_call(&self, call: Call) -> Result<Arc<RawValue>, StoreError> {
        if let Some(facts) = self.facts.get() {
            return self.prepare_serialized_call(facts, call, facts.requested(call));
        }
        let facts = self.record()?;
        self.prepare_serialized_call(&facts, call, facts.requested(call))
    }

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
            Some(Ok((metadata, version))) => {
                let selected = Ok((Arc::clone(&metadata.resolution), version));
                (Some(metadata), Some(selected))
            }
            Some(Err(reason)) => (None, Some(Err(reason))),
            None => (None, None),
        };
        if let Some(store) = self.store.upgrade() {
            // Admission can settle the code while this caller still holds its earlier answers.
            let _writing_guard = store.core().writing.lock();
            let write = store.core().db.begin_write()?;
            let recorded = current(&write, &self.hash)?;
            let (mut selection, mut aura) = match &recorded {
                Some(row) => (row.selected.as_ref(), row.aura.as_deref()),
                None => {
                    (facts.selected.get(), facts.aura.get().map(|aura| aura.response.as_slice()))
                }
            };
            let new_selection = selection.is_none() && selected.is_some();
            let new_aura = aura.is_none() && preparation.aura.is_some();
            if recorded.is_none() || new_selection || new_aura {
                if new_selection {
                    selection = selected.as_ref();
                }
                if new_aura {
                    aura = preparation.aura.as_ref().map(|value| value.response.as_slice());
                }
                write_row(&write, &self.hash, &facts.version, selection, aura)?;
            }
            let held = if recorded.is_none() { Some(facts.responses()) } else { None };
            let fresh = preparation.responses.iter().map(|(call, _, body)| (*call, body.as_ref()));
            write_responses(&write, &self.hash, held.into_iter().flatten().chain(fresh))?;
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
        let found = match self.store.upgrade() {
            Some(store) => stored_preparation(&store, &self.hash)?,
            None => None,
        };
        Ok(self.recorded(found))
    }

    /// The facts of this code given what `runtimes` holds for its hash.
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
        supplied: &'facts mut Option<Result<Versioned, ScaleError>>,
        names: Option<&mut Names>,
    ) -> Result<(Metadata, Option<u32>), StoreError> {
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
        let typed = Metadata::decode(payload(&raw, expected)?, None, names)?;
        if expected.is_some_and(|version| typed.original().1.version() != version) {
            return Err(StoreError::UnsupportedMetadata);
        }
        Ok((typed, expected))
    }

    fn call(&self, instance: &Instance, method: &str, input: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.call_with(&mut BasicExternalities::new_empty(), instance, method, input)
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

#[cfg(test)]
mod tests;
