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
use crate::frame::Pass;
use crate::{Store, StoreError};

/// The length of a BLAKE2-256 digest in bytes: a code hash and a metadata identity.
pub(crate) const DIGEST_BYTES: usize = crate::code::HASH_BYTES;

/// A runtime's decoded metadata, identified by the hash of its encoding, with its admission outcomes.
#[derive(Debug, Clone)]
pub struct Metadata {
    original: (Arc<RuntimeMetadataPrefixed>, [u8; DIGEST_BYTES]),
    resolution: Arc<Resolution>,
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
    #[cfg(any(test, feature = "testing"))]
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
        let declarations = crate::schema::pallets(&metadata.1);
        let resolution = match (known, &declarations, names) {
            (Some(held), _, _) if held.is_err() => held,
            (Some(held), _, None) => held,
            (Some(held), Some(pallets), Some(names)) => {
                match compile::rebuild(&metadata, pallets, &held, names) {
                    Ok(()) => held,
                    Err(error) => Arc::new(Err(compile::unread(error))),
                }
            }
            (None, Some(pallets), names) => Arc::new(
                compile::resolve(&metadata, &identity, pallets, names).map_err(compile::unread),
            ),
            (_, None, _) => Arc::new(Err(Unread::Version(metadata.1.version()))),
        };
        Ok(Self { original: (metadata, identity), resolution })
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

/// A code's storage-free metadata or version call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, parity_scale_codec::Encode)]
pub struct Call(Selector);

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices to bytes and converts their tags"
)]
mod tags;
use tags::Selector;

impl Call {
    const METADATA: Self = Self(Selector::Metadata);
    const VERSIONS: Self = Self(Selector::Versions);
    const CORE: Self = Self(Selector::Core);

    /// The metadata call that `method` with exactly `input` makes, whose response a store may hold.
    pub fn metadata_of(method: &str, input: &[u8]) -> Option<Self> {
        let version = scale::decode_all(input).ok().map(Self::version);
        [Self::METADATA, Self::VERSIONS]
            .into_iter()
            .chain(version)
            .find(|call| call.method() == method && call.input() == input)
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
pub(crate) const PREPARED: TableDefinition<'_, [u8; DIGEST_BYTES], &[u8]> =
    TableDefinition::new("runtimes");

const CORE_TAG: u8 = 0;
const METADATA_TAG: u8 = 1;
const VERSIONS_TAG: u8 = 2;
const VERSION_TAG: u8 = 3;

/// Exact call responses by executed code hash, selector and version argument.
pub(crate) const RESPONSES: TableDefinition<'_, ([u8; DIGEST_BYTES], u8, u32), &[u8]> =
    TableDefinition::new("runtime-responses");

/// Admission records the consensus outcome by executed code hash, even for untyped code.
pub(crate) const DURATIONS: TableDefinition<'_, [u8; DIGEST_BYTES], &[u8]> =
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
    core: Response,
    legacy: Response,
    versions: Versions,
    aura: OnceLock<Aura>,
    preparing: Mutex<()>,
}

/// An exact response of the selected code.
#[expect(
    clippy::disallowed_types,
    reason = "each response is derived once on first use and read by every holder of the shared value"
)]
type Response = OnceLock<Arc<[u8]>>;

/// Every advertised version, once, in ascending order.
type Versioned = Arc<[(u32, Response)]>;

#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "the listed versions are derived once on first use and read by every holder of the shared value"
)]
struct Versions {
    response: Response,
    calls: OnceLock<Result<Versioned, ScaleError>>,
}

impl Versions {
    fn decode(response: &[u8]) -> Result<Versioned, ScaleError> {
        let mut versions = scale::decode_all::<Vec<u32>>(response)?;
        versions.sort_unstable();
        versions.dedup();
        Ok(versions.into_iter().map(|version| (version, Response::default())).collect())
    }

    #[inline]
    fn requested(calls: &Result<Versioned, ScaleError>, version: u32) -> Option<&Response> {
        // SHUKUZO 6.5: malformed lists leave successful raw answers unchanged and unkept.
        let calls = calls.as_ref().ok()?;
        let index = calls.binary_search_by_key(&version, |(listed, _)| *listed).ok()?;
        calls.get(index).map(|(_, response)| response)
    }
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
    responses: Vec<(Call, &'response Response, Arc<[u8]>)>,
    versions: Option<Result<Versioned, ScaleError>>,
    selected: Option<Selection<Arc<Resolution>>>,
    aura: Option<Aura>,
}

impl Prepared {
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn metadata(&self) -> Result<Option<Metadata>, StoreError> {
        let Some(Ok((outcome, version))) = self.selected.get() else { return Ok(None) };
        let bytes = self.selected_bytes(*version)?;
        Metadata::decode(bytes, Some(Arc::clone(outcome)), None).map(Some)
    }

    fn selected_bytes(&self, version: Option<u32>) -> Result<&[u8], StoreError> {
        let call = Call::metadata(version);
        let slot = self.requested(call).ok_or(StoreError::MissingRecord)?;
        payload(slot.get().ok_or(StoreError::MissingRecord)?, version)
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
                (_, VERSION_TAG, version) => facts
                    .requested(Call::version(version))
                    .ok_or(StoreError::UnsupportedMetadata)?,
                _ => return Err(StoreError::UnsupportedMetadata),
            };
            let _ = slot.get_or_init(|| response);
        }
        Ok(facts)
    }

    #[inline]
    fn requested(&self, call: Call) -> Option<&Response> {
        match call.0 {
            Selector::Core => Some(&self.core),
            Selector::Metadata => Some(&self.legacy),
            Selector::Versions => Some(&self.versions.response),
            Selector::Version(version) => Versions::requested(self.versions.calls.get()?, version),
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
            .flat_map(|calls| calls.iter())
            .map(|(number, slot)| (Call::version(*number), slot));
        fixed
            .into_iter()
            .chain(numbered)
            .filter_map(|(call, slot)| slot.get().map(|bytes| (call, bytes.as_ref())))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "each fact is derived once on first use and read by every holder of the shared value"
    )]
    fn new(version: RuntimeVersion) -> Self {
        Self {
            version,
            selected: OnceLock::new(),
            core: Response::default(),
            legacy: Response::default(),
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

/// Reads the executing code's version and its RPC metadata when projected. Metadata that no
/// response holds is made outside the read gate of `pass`.
pub fn record(
    view: &crate::ReadView,
    hash: &[u8; DIGEST_BYTES],
    metadata: Option<(&Pass, &mut Charge)>,
) -> Result<(RuntimeVersion, Option<Vec<u8>>), StoreError> {
    let read = &view.committed().read;
    let Some((pass, charge)) = metadata else {
        let facts = row::<Resolution, _>(read.open_table(PREPARED), hash, crate::error::scale)?
            .ok_or(StoreError::MissingRecord)?;
        return Ok((facts.version, None));
    };
    let store = view.store();
    let facts = preparation(store, hash, || load(read, hash))?.ok_or(StoreError::MissingRecord)?;
    if let Some(Err(reason)) = facts.selected.get() {
        return Err(StoreError::UnreadDeclaration(Box::new(reason.clone())));
    }
    // reason: API 2 may have selected a different export for typing.
    let response = match facts.legacy.get() {
        Some(response) => Arc::clone(response),
        None => pass.outside(|| legacy(store, hash, &facts, charge))?,
    };
    let value = copied(payload(&response, None)?, charge)?;
    Ok((facts.version.clone(), Some(value)))
}

/// Records the metadata of a code whose admission kept none. One code at a time is compiled, in
/// memory, and dropped after its call.
#[expect(
    clippy::disallowed_types,
    reason = "cached code holds the store weakly, so the cache does not keep it open"
)]
fn legacy(
    store: &Store,
    hash: &[u8; DIGEST_BYTES],
    facts: &Arc<Prepared>,
    charge: &Charge,
) -> Result<Arc<[u8]>, StoreError> {
    let cache = store.runtimes();
    let _compiling_guard = cache.compiling.lock();
    crate::import::check(charge)?;
    if let Some(response) = facts.legacy.get() {
        return Ok(Arc::clone(response));
    }
    let content = crate::code::history::content(store, hash)?;
    let executor = cache.executor.in_memory()?;
    let code = Code::authenticated(
        content.bytes(),
        hash,
        Some(Arc::clone(facts)),
        &executor,
        Weak::clone(&cache.store),
    )?;
    let response = Arc::<[u8]>::from(code.call(Call::METADATA.method(), &[])?);
    let responses = vec![(Call::METADATA, &facts.legacy, Arc::clone(&response))];
    code.publish(facts, Preparation { responses, ..Preparation::default() })?;
    Ok(response)
}

/// `bytes`, copied under `charge`.
fn copied(bytes: &[u8], charge: &mut Charge) -> Result<Vec<u8>, StoreError> {
    let mut value = Vec::new();
    charge.reserve(&mut value, bytes.len())?;
    value.extend_from_slice(bytes);
    Ok(value)
}

impl Store {
    /// The time that the store's chain gives a block, if its runtime declares one.
    pub fn block_time(&self) -> Result<Option<core::time::Duration>, StoreError> {
        let duration = if self.head().is_some() {
            self.state()?.code().and_then(|code| code.code().block_time())
        } else {
            self.runtimes().attach(self.chain().code()).block_time()
        };
        match duration {
            Ok(duration) => Ok(duration),
            Err(StoreError::Unpreparable(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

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

    /// The recorded response of `call` to the code `hash` names, copied under `charge`.
    pub fn runtime_response(
        &self,
        hash: &[u8; DIGEST_BYTES],
        call: Call,
        charge: &mut Charge,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let table = self.core().published.load().read.open_table(RESPONSES)?;
        table.get(call.key(hash))?.map(|response| copied(response.value(), charge)).transpose()
    }

    /// Queues the worker form of an authenticated code without retaining its bytes.
    pub fn worker_form(&self, hash: &[u8; DIGEST_BYTES]) -> Result<PendingForm, WasmError> {
        self.runtimes().worker_form(hash)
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
    store.core().report(crate::sync::Event::RuntimeLookup);
    let cache = store.runtimes();
    if let Some(facts) = cache.prepared(hash) {
        return Ok(Some(facts));
    }
    Ok(load()?.map(|facts| cache.share(hash, facts)))
}

fn load(
    read: &redb::ReadTransaction,
    hash: &[u8; DIGEST_BYTES],
) -> Result<Option<Arc<Prepared>>, StoreError> {
    let Some(row) = row(read.open_table(PREPARED), hash, StoreError::from)? else {
        return Ok(None);
    };
    Ok(Some(Arc::new(Prepared::restore(row, hash, &read.open_table(RESPONSES)?)?)))
}

fn row<T: Decode, Table: redb::ReadableTable<[u8; DIGEST_BYTES], &'static [u8]>>(
    table: Result<Table, redb::TableError>,
    hash: &[u8; DIGEST_BYTES],
    invalid: fn(ScaleError) -> StoreError,
) -> Result<Option<RuntimeRow<T>>, StoreError> {
    let table = match table {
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
    row(write.open_table(PREPARED), hash, StoreError::from)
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

/// Keys are content hashes already, so the maps hash them deterministically.
type Map<K, V> = LruMap<K, V, ByLength, BuildHasherDefault<DefaultHasher>>;

/// Runtime facts live as long as their readers or cached code.
#[expect(
    clippy::disallowed_types,
    reason = "the registry shares live preparations without owning them"
)]
type Owners = HashMap<[u8; DIGEST_BYTES], Weak<Prepared>, BuildHasherDefault<DefaultHasher>>;

fn map<K: core::hash::Hash + PartialEq, V>(capacity: u32) -> Map<K, V> {
    LruMap::with_hasher(ByLength::new(capacity), BuildHasherDefault::default())
}

/// Executable runtimes, derived once per content hash, sharing their `Code`.
/// Every key is content, so no entry is stale.
pub(crate) struct Cache {
    codes: Mutex<Map<[u8; DIGEST_BYTES], Arc<Code>>>,
    preparations: Mutex<Owners>,
    /// Held while a read compiles a code, so that one is in memory at a time.
    compiling: Mutex<()>,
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
            compiling: Mutex::new(()),
            executor: chain.executor().clone(),
            store,
        }
    }

    /// Live entries in `MAPS` order. Each guard drops before the next map's lock is taken.
    pub(crate) fn entries(&self) -> [usize; MAPS.len()] {
        let codes = self.codes.lock().len();
        let preparations = self.owners().len();
        [codes, preparations]
    }

    #[expect(
        clippy::disallowed_types,
        reason = "cached code holds the store weakly, so the cache does not keep it open"
    )]
    pub(crate) fn attach(&self, code: &Arc<Code>) -> Arc<Code> {
        self.insert(&code.hash(), || code.attached(Weak::clone(&self.store)))
    }

    /// The derived code named by `hash`, when the cache holds it.
    pub(crate) fn cached(&self, hash: &[u8; DIGEST_BYTES]) -> Option<Arc<Code>> {
        self.codes.lock().get(hash).map(|code| Arc::clone(code))
    }

    /// The code named by `hash`, derived from `blob` only when the cache holds none. A miss
    /// derives outside the guard; the first insert wins.
    #[expect(
        clippy::disallowed_types,
        reason = "cached code holds the store weakly, so the cache does not keep it open"
    )]
    pub(crate) fn code<B: AsRef<[u8]>, F: FnOnce() -> Result<B, StoreError>>(
        &self,
        hash: &[u8; DIGEST_BYTES],
        blob: F,
    ) -> Result<Arc<Code>, StoreError> {
        if let Some(code) = self.cached(hash) {
            return Ok(code);
        }
        let blob = blob()?;
        let code = Code::authenticated(
            blob.as_ref(),
            hash,
            self.stored(hash)?,
            &self.executor,
            Weak::clone(&self.store),
        )?;
        Ok(self.insert(hash, || code))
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
        let executor = if self.executor.holds(hash)? {
            self.executor.clone()
        } else {
            self.executor.in_memory()?
        };
        let code = Code::authenticated(blob.as_ref(), hash, held, &executor, Weak::new())?;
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
        let duration = code.admitted_duration()?;
        let _ = write.open_table(DURATIONS)?.insert(code.hash, duration.encode().as_slice())?;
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
        if let Err(error) = code.prepared(Some(&mut names)) {
            if held.selected.get().is_none() {
                return Err(error);
            }
            names.clear();
        }
        // Metadata API 2 typing reads another export. Admission does not depend on this one.
        if held.legacy.get().is_none()
            && code.version.api_version(&METADATA_API) == Some(2)
            && let Ok(response) = code.call(Call::METADATA.method(), &[])
        {
            let _ = held.legacy.get_or_init(|| Arc::from(response));
        }
        let aura = held.aura.get().map(|aura| aura.response.as_slice());
        write_row(write, &code.hash, &held.version, held.selected.get(), aura)?;
        write_responses(write, &code.hash, held.responses())?;
        // Earlier readers may still hold facts without this selection.
        let _ = self.preparations.lock().remove(&code.hash);
        Ok(names)
    }

    /// Returns the version the executor prepared for this blob and heap without consulting
    /// the store's runtime records. A state enters the store only once its code is prepared.
    pub(crate) fn prepare(
        &self,
        identity: &H256,
        blob: &[u8],
        heap_pages: Option<u64>,
    ) -> Result<RuntimeVersion, StoreError> {
        version_of(&self.executor, blob, &identity.0, heap_pages)
    }

    fn prepared(&self, hash: &[u8; DIGEST_BYTES]) -> Option<Arc<Prepared>> {
        self.preparations.lock().get(hash)?.upgrade()
    }

    fn owners(&self) -> parking_lot::MutexGuard<'_, Owners> {
        let mut owners = self.preparations.lock();
        owners.retain(|_, owner| owner.strong_count() != 0);
        owners
    }

    fn share(&self, hash: &[u8; DIGEST_BYTES], facts: Arc<Prepared>) -> Arc<Prepared> {
        let mut owners = self.owners();
        if let Some(owner) = owners.get(hash)
            && let Some(existing) = owner.upgrade()
        {
            return existing;
        }
        let _ = owners.insert(*hash, Arc::downgrade(&facts));
        facts
    }

    fn worker_form(&self, hash: &[u8; DIGEST_BYTES]) -> Result<PendingForm, WasmError> {
        if let Some(form) = self.executor.form(hash) {
            return Ok(form);
        }
        let store = self.store.upgrade().ok_or(WasmError::CodeNotFound)?;
        let _ = crate::code::history::find(&store, hash)
            .map_err(|error| WasmError::Other(format!("cannot read runtime: {error}")))?;
        let store = Arc::downgrade(&store);
        let identity = *hash;
        self.executor.worker_form(hash, move || {
            let store = store.upgrade().ok_or(WasmError::CodeNotFound)?;
            match crate::code::history::content(&store, &identity) {
                Ok(Content::Code(code)) => Ok(Arc::clone(&code.blob)),
                Ok(Content::Blob(bytes)) => Ok(Arc::from(bytes)),
                Err(error) => Err(WasmError::Other(format!("cannot read runtime: {error}"))),
            }
        })
    }

    fn insert<F: FnOnce() -> Code>(&self, hash: &[u8; DIGEST_BYTES], make: F) -> Arc<Code> {
        let mut codes = self.codes.lock();
        if let Some(existing) = codes.get(hash) {
            return Arc::clone(existing);
        }
        let code = Arc::new(make());
        let _ = codes.insert(*hash, Arc::clone(&code));
        code
    }
}

impl Code {
    /// The runtime `blob`, with the version it embeds or reports, attached to no store.
    #[expect(clippy::disallowed_types, reason = "code made here is attached to no store")]
    pub fn try_new(blob: &[u8], executor: &Executor) -> Result<Self, StoreError> {
        Self::authenticated(blob, &crate::code::history::hash(blob).0, None, executor, Weak::new())
    }

    /// The runtime's metadata, whose responses are derived on first use and kept.
    #[cfg(any(test, feature = "testing"))]
    pub fn metadata(&self) -> Result<Metadata, StoreError> {
        // reason: prepared succeeds only with a selected metadata response.
        Ok(self.prepared(None)?.metadata()?.expect("prepared facts hold selected metadata"))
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

    /// The time that this runtime gives a block, if it declares one.
    pub fn block_time(&self) -> Result<Option<core::time::Duration>, StoreError> {
        let duration = match self.stored_duration()? {
            Some(duration) => duration,
            None => self.admitted_duration()?,
        };
        Ok(match duration {
            Duration::Declared(slot) | Duration::Differ { aura: slot, babe: _ } => {
                Some(core::time::Duration::from_millis(slot))
            }
            Duration::None => None,
        })
    }

    pub(crate) fn validate_execution(&self, heap_pages: Option<u64>) -> Result<(), StoreError> {
        let _ = version_of(&self.executor, &self.blob, &self.hash, heap_pages)?;
        Ok(())
    }

    /// [`Self::validate_execution`] for a call the workers run: the form they ask for refuses code
    /// they cannot run, so only a heap larger than theirs is judged here.
    pub(crate) fn validate_call(&self, heap_pages: Option<u64>) -> Result<(), StoreError> {
        if self.executor.heap_suffices(heap_pages) {
            return Ok(());
        }
        self.validate_execution(heap_pages)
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
            &code(&self.hash, &WrappedRuntimeCode(Cow::Borrowed(&self.blob)), heap_pages),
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
            None => version_of(executor, blob, hash, None)?,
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
        let bytes = self.call("BabeApi_configuration", &[])?;
        Ok(scale::decode_all(&bytes)?)
    }

    fn stored_duration(&self) -> Result<Option<Duration>, StoreError> {
        let Some(store) = self.store.upgrade() else { return Ok(None) };
        let published = store.core().published.load();
        let table = match published.read.open_table(DURATIONS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(error) => return Err(StoreError::from(error)),
        };
        table
            .get(self.hash)?
            .map(|row| scale::decode_all(row.value()).map_err(StoreError::from))
            .transpose()
    }

    /// The slot duration that admission records: none where the runtime fails to answer.
    fn admitted_duration(&self) -> Result<Duration, StoreError> {
        match self.duration() {
            Err(error @ StoreError::Unpreparable(_)) => Err(error),
            duration => Ok(duration.unwrap_or(Duration::None)),
        }
    }

    fn duration(&self) -> Result<Duration, StoreError> {
        let aura = match self.version.api_version(&sp_crypto_hashing::blake2_64(b"AuraApi")) {
            None => None,
            Some(1) => Some(self.aura_slot_duration()?.as_millis()),
            Some(_) => return Ok(Duration::None),
        };
        let babe = match self.version.api_version(&sp_crypto_hashing::blake2_64(b"BabeApi")) {
            None => None,
            Some(1) => {
                Some(self.configuration::<sp_consensus_babe::BabeConfigurationV1>()?.slot_duration)
            }
            Some(2) => {
                Some(self.configuration::<sp_consensus_babe::BabeConfiguration>()?.slot_duration)
            }
            Some(_) => return Ok(Duration::None),
        };
        Ok(match (aura.filter(|value| *value != 0), babe.filter(|value| *value != 0)) {
            (Some(left), Some(right)) if left != right => {
                Duration::Differ { aura: left, babe: right }
            }
            (Some(value), _) | (None, Some(value)) => Duration::Declared(value),
            (None, None) => Duration::None,
        })
    }

    fn publish(&self, facts: &Prepared, preparation: Preparation<'_>) -> Result<(), StoreError> {
        let Preparation { responses, versions, selected, aura: prepared } = preparation;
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
            let new_aura = aura.is_none() && prepared.is_some();
            if recorded.is_none() || new_selection || new_aura {
                if new_selection {
                    selection = selected.as_ref();
                }
                if new_aura {
                    aura = prepared.as_ref().map(|value| value.response.as_slice());
                }
                write_row(&write, &self.hash, &facts.version, selection, aura)?;
            }
            let held = if recorded.is_none() { Some(facts.responses()) } else { None };
            let fresh = responses.iter().map(|(call, _, body)| (*call, body.as_ref()));
            write_responses(&write, &self.hash, held.into_iter().flatten().chain(fresh))?;
            store.core().publish(
                write,
                store.core().facts(),
                crate::store::Durability::Unflushed,
            )?;
        }
        for (_, slot, response) in responses {
            let _ = slot.get_or_init(|| response);
        }
        if let Some(versions) = versions {
            let _ = facts.versions.calls.get_or_init(|| versions);
        }
        if let Some(selected) = selected {
            let _ = facts.selected.get_or_init(|| selected);
        }
        if let Some(aura) = prepared {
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
        let aura = Aura::decode(self.call("AuraApi_slot_duration", &[])?)?;
        let duration = aura.duration;
        self.publish(facts, Preparation { aura: Some(aura), ..Preparation::default() })?;
        Ok(duration)
    }

    fn record(&self) -> Result<Arc<Prepared>, StoreError> {
        if let Some(facts) = self.facts.get() {
            return Ok(Arc::clone(facts));
        }
        let facts = match self.store.upgrade() {
            Some(store) => match stored_preparation(&store, &self.hash)? {
                Some(held) => held,
                None => store
                    .runtimes()
                    .share(&self.hash, Arc::new(Prepared::new(self.version.clone()))),
            },
            None => Arc::new(Prepared::new(self.version.clone())),
        };
        Ok(Arc::clone(self.facts.get_or_init(|| facts)))
    }

    /// The owned facts remain usable after the Store drops; their weak persistence owner keeps no
    /// database open.
    fn prepared(&self, names: Option<&mut Names>) -> Result<Arc<Prepared>, StoreError> {
        let facts = self.record()?;
        if facts.selected.get().is_none() {
            let _preparing_guard = facts.preparing.lock();
            if facts.selected.get().is_none() {
                let mut versions = None;
                let mut preparation = Preparation::default();
                let selected = self.select(&facts, &mut preparation, &mut versions, names);
                let (choice, failure) = match selected {
                    Ok(value) => (Ok(value), None),
                    Err(error @ StoreError::Unpreparable(_)) => return Err(error),
                    Err(error) => {
                        (Err(Unread::Invalid(shukuzo_core::error::report(&error))), Some(error))
                    }
                };
                preparation.selected = Some(choice);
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
        preparation: &mut Preparation<'facts>,
        supplied: &'facts mut Option<Result<Versioned, ScaleError>>,
        names: Option<&mut Names>,
    ) -> Result<(Arc<Resolution>, Option<u32>), StoreError> {
        let (call, selected, expected) = match self.version.api_version(&METADATA_API) {
            Some(1) => (Call::METADATA, &facts.legacy, None),
            Some(2) => {
                let versions = match facts.versions.calls.get() {
                    Some(held) => held,
                    None => {
                        let raw = Arc::<[u8]>::from(self.call(Call::VERSIONS.method(), &[])?);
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
                (Call::version(*version), selected, Some(*version))
            }
            Some(_) | None => return Err(StoreError::UnsupportedMetadata),
        };
        let raw = match selected.get() {
            Some(response) => Arc::clone(response),
            None => {
                let response = Arc::<[u8]>::from(self.call(call.method(), &call.input())?);
                preparation.responses.push((call, selected, Arc::clone(&response)));
                response
            }
        };
        let typed = Metadata::decode(payload(&raw, expected)?, None, names)?;
        if expected.is_some_and(|version| typed.original().1.version() != version) {
            return Err(StoreError::UnsupportedMetadata);
        }
        Ok((typed.resolution, expected))
    }

    fn call(&self, method: &str, input: &[u8]) -> Result<Vec<u8>, StoreError> {
        self.call_with(&mut BasicExternalities::new_empty(), &OFFCHAIN, method, input)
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

fn code<'code>(
    hash: &[u8; DIGEST_BYTES],
    fetcher: &'code WrappedRuntimeCode<'_>,
    heap_pages: Option<u64>,
) -> RuntimeCode<'code> {
    RuntimeCode { code_fetcher: fetcher, hash: Vec::from(hash), heap_pages }
}

fn version_of(
    executor: &Executor,
    blob: &[u8],
    hash: &[u8; DIGEST_BYTES],
    heap_pages: Option<u64>,
) -> Result<RuntimeVersion, StoreError> {
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(blob));
    executor
        .version(&mut BasicExternalities::new_empty(), &code(hash, &fetcher, heap_pages))
        .map_err(refused)
}

/// `failure` as the store states it: code this binary cannot prepare as its own refusal.
fn refused(failure: shukuzo_executor::Failure) -> StoreError {
    match failure {
        shukuzo_executor::Failure::Unpreparable(code) => StoreError::Unpreparable(code),
        shukuzo_executor::Failure::Sdk(error) => StoreError::CallRuntime(error),
    }
}

#[cfg(test)]
mod tests;
