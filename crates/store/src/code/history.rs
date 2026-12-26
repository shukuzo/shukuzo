use core::ops::RangeInclusive;
use std::sync::Arc;

use redb::{ReadableTable, ReadableTableMetadata as _, TableDefinition};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys;

use crate::file::{self, Kind, Storage};
use crate::runtime::{Cache, Code};
use crate::{Store, StoreError, availability, code};

pub(crate) const HASH_BYTES: usize = code::HASH_BYTES;

/// A key of the SDK's `RuntimeCode` whose authenticated writes code history records by block,
/// derived from the key's kept sources: `:code` by its blob identity and `:heappages` as the
/// SDK's `BackendRuntimeCode` reads it (`substrate/primitives/state-machine/src/backend.rs:
/// 425-439`). `None` names a deletion, and for `:heappages` an undecodable value, which the SDK
/// reads as absent too.
pub(crate) trait Family {
    type Identity: Copy + Eq + Send + From<Self::Stored>;
    type Stored: for<'value> redb::Value<SelfType<'value> = Self::Stored>
        + Copy
        + From<Self::Identity>
        + 'static;
    const KEY: &'static [u8];
    const TABLE: TableDefinition<'static, u32, Option<Self::Stored>>;

    /// The identity of a written value.
    fn identity(bytes: &[u8]) -> Option<Self::Identity>;
}

/// `:code`, recorded by blob identity.
pub(crate) struct CodeHash;

/// `:heappages`, recorded as the heap pages the SDK executes under.
pub(crate) struct HeapPages;

impl Family for CodeHash {
    type Identity = H256;
    type Stored = [u8; HASH_BYTES];
    const KEY: &'static [u8] = well_known_keys::CODE;
    const TABLE: TableDefinition<'static, u32, Option<[u8; HASH_BYTES]>> = IDENTITIES;

    fn identity(bytes: &[u8]) -> Option<H256> {
        Some(hash(bytes))
    }
}

impl Family for HeapPages {
    type Identity = u64;
    type Stored = u64;
    const KEY: &'static [u8] = well_known_keys::HEAP_PAGES;
    const TABLE: TableDefinition<'static, u32, Option<u64>> = TableDefinition::new("heappages");

    fn identity(bytes: &[u8]) -> Option<u64> {
        code::heap_pages(Some(bytes))
    }
}

/// The blob identity of each authenticated `:code` write by its block, `None` where the write
/// deleted `:code`: the code history, derived from the kept `:code` sources.
pub(crate) const IDENTITIES: TableDefinition<'_, u32, Option<[u8; HASH_BYTES]>> =
    TableDefinition::new("code");

pub(crate) type Table<'transaction, F> =
    redb::Table<'transaction, u32, Option<<F as Family>::Stored>>;

/// Records the identity of the write of `F::KEY` at `block`; a recorded identity never changes.
pub(crate) fn record<F: Family>(
    table: &mut Table<'_, F>,
    block: u32,
    identity: Option<F::Identity>,
) -> Result<(), StoreError> {
    match recorded::<F, _>(table, block)? {
        Some(recorded) if recorded == identity => Ok(()),
        Some(_) => Err(StoreError::RecordMismatch),
        None => {
            let _ = table.insert(block, identity.map(F::Stored::from))?;
            Ok(())
        }
    }
}

/// The identity of the write of `F::KEY` at exactly `block`, where one is recorded.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether a write is recorded, the inner whether it deleted the key"
)]
pub(crate) fn recorded<F: Family, T: ReadableTable<u32, Option<F::Stored>>>(
    table: &T,
    block: u32,
) -> Result<Option<Option<F::Identity>>, StoreError> {
    Ok(table.get(block)?.map(|identity| identity.value().map(F::Identity::from)))
}

/// The identity of the latest write of `F::KEY` at or before `block`.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether a write is recorded, the inner whether it deleted the key"
)]
pub(crate) fn before<F: Family, T: ReadableTable<u32, Option<F::Stored>>>(
    table: &T,
    block: u32,
) -> Result<Option<Option<F::Identity>>, StoreError> {
    Ok(table
        .range(..=block)?
        .next_back()
        .transpose()?
        .map(|(_, identity)| identity.value().map(F::Identity::from)))
}

/// The identity of the code at state `block` that `read` holds.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether a write is recorded, the inner whether it deleted `:code`"
)]
pub(crate) fn at(
    published: &crate::store::Committed,
    block: u32,
) -> Result<Option<Option<H256>>, StoreError> {
    before::<CodeHash, _>(published.identities()?, block)
}

/// The identities over `states`, from the one the first state has.
fn identities<T: ReadableTable<u32, Option<[u8; HASH_BYTES]>>>(
    table: &T,
    states: RangeInclusive<u32>,
) -> Result<Vec<(u32, Option<H256>)>, StoreError> {
    let mut identities = Vec::new();
    for row in table.range(..=*states.end())?.rev() {
        let (block, hash) = row?;
        identities.push((block.value(), hash.value().map(H256::from)));
        if block.value() <= *states.start() {
            break;
        }
    }
    identities.reverse();
    Ok(identities)
}

/// Names each `F::KEY` snapshot among `written` at its block by the identity history holds
/// there, in the transaction that records the file. The identity repeats the one in force, so
/// no runtime changes at the block and the declaration history holds no row for it.
pub(crate) fn written<'kind, F: Family, I: Iterator<Item = (&'kind Kind, u32)>>(
    transaction: &redb::WriteTransaction,
    written: I,
) -> Result<(), StoreError> {
    let snapshot = Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(F::KEY).into_owned())));
    let mut table = transaction.open_table(F::TABLE)?;
    for (_, from) in written.filter(|(kind, _)| **kind == snapshot) {
        let Some(identity) = before::<F, _>(&table, from)? else {
            return Err(StoreError::MissingRecord);
        };
        record::<F>(&mut table, from, identity)?;
    }
    Ok(())
}

/// Deletes the identities the `removed` sources of `F::KEY` held, keeping each block a kept
/// source names, either a kept snapshot's block or a block inside a kept changes file.
/// Returns whether it deleted any.
pub(crate) fn prune<
    'removed,
    F: Family,
    I: Iterator<Item = (&'removed Kind, &'removed file::Range)>,
>(
    table: &mut Table<'_, F>,
    kept: &crate::store::Catalogue,
    removed: I,
) -> Result<bool, StoreError> {
    let entry = Entry::Main(Entry::of(F::KEY).into_owned());
    let changes = Kind::Storage(Storage::Changes(entry.clone()));
    let snapshot = Kind::Storage(Storage::Snapshot(entry));
    let mut written = Vec::new();
    for (_, kept_file) in kept.range(&changes, ..) {
        let file::Domain { first, last } = file::domain(&changes, &kept_file.record().range);
        written.push(first..=last);
    }
    let mut snapshots = Vec::new();
    for ((_, from), _) in kept.range(&snapshot, ..) {
        snapshots.push(*from);
    }
    let mut deleted = Vec::new();
    for (kind, range) in removed {
        let file::Domain { first, last } = file::domain(kind, range);
        if *kind == changes {
            deleted.push(first..=last);
        } else if *kind == snapshot {
            deleted.push(first..=first);
        }
    }
    let before = table.len()?;
    table.retain(|block, _| {
        !deleted.iter().any(|blocks| blocks.contains(&block))
            || written.iter().any(|blocks| blocks.contains(&block))
            || snapshots.binary_search(&block).is_ok()
    })?;
    Ok(table.len()? < before)
}

/// Appends `item`, the slots `items` grows by admitted to `charge` first.
pub(crate) fn push<T>(items: &mut Vec<T>, item: T, charge: &mut Charge) -> Result<(), StoreError> {
    if items.len() == items.capacity() {
        let more = items.capacity().max(4);
        charge.reserve(items, more)?;
    }
    items.push(item);
    Ok(())
}

/// The bytes of an `Arc<T>` allocation: its two reference counts and `T`.
pub(crate) const fn arc_bytes<T>() -> usize {
    2 * size_of::<usize>() + size_of::<T>()
}

/// The intervals of `states` where `:code` is kept in `current`.
pub(crate) fn kept(
    chain: &crate::chain::Chain,
    current: &crate::store::Committed,
    states: &RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
    let start =
        current.history_start(chain.blocks_per_file())?.map(crate::close::HistoryStart::flat);
    let head = current.published.committed.map(|head| head.number());
    if let (Some(from), Some(to)) = (start, head)
        && from <= *states.start()
        && *states.end() <= to
    {
        charge.grow(size_of::<RangeInclusive<u32>>())?;
        return Ok(vec![states.clone()]);
    }
    let mut held = availability::code(chain, current, states)?;
    let overlap = match (start, head) {
        (Some(from), Some(to)) => Some((from.max(*states.start()), to.min(*states.end()))),
        _ => None,
    };
    if let Some((lo, hi)) = overlap
        && lo <= hi
    {
        held.push(lo..=hi);
        held.sort_unstable_by_key(|range| *range.start());
        let mut merged: Vec<RangeInclusive<u32>> = Vec::with_capacity(held.len());
        for range in held {
            if let Some(last) = merged.last_mut()
                && *range.start() <= last.end().saturating_add(1)
            {
                *last = *last.start()..=(*last.end()).max(*range.end());
            } else {
                merged.push(range);
            }
        }
        held = merged;
    }
    charge.grow(held.len() * size_of::<RangeInclusive<u32>>())?;
    Ok(held)
}

/// The intervals of `blocks` whose typing `:code` is kept in `current`.
pub(crate) fn typed(
    chain: &crate::chain::Chain,
    current: &crate::store::Committed,
    blocks: &RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
    let states = code::parents(blocks);
    let mut held = kept(chain, current, &states, charge)?;
    for range in &mut held {
        // State s types block s + 1, and state zero also types genesis.
        let first =
            if range.start() == states.start() { *blocks.start() } else { range.start() + 1 };
        *range = first..=range.end().saturating_add(1).min(*blocks.end());
    }
    Ok(held)
}

/// Retains each recorded code identity in `walk` without compiling historical runtimes.
pub(crate) fn retain(
    store: &Store,
    walk: &mut shukuzo_executor::Walk<'_>,
) -> Result<(), StoreError> {
    for row in store.core().published.load().identities()?.iter()? {
        if let Some(hash) = row?.1.value() {
            walk.retain(&hash);
        }
    }
    Ok(())
}

/// A runtime named by authenticated code history or the chain input, without hashing bytes.
pub(crate) fn runtime(
    store: &Store,
    hash: &[u8; HASH_BYTES],
    facts: Option<Arc<crate::runtime::Prepared>>,
) -> Result<Arc<Code>, StoreError> {
    let content = content(store, hash)?;
    match content {
        Content::Code(code) => Ok(code),
        Content::Blob(blob) => store.runtimes().code_with(hash, || Ok(blob.bytes()), || Ok(facts)),
    }
}

/// Fetches one authenticated blob without preparing or executing the runtime.
pub(crate) fn content(store: &Store, hash: &[u8; HASH_BYTES]) -> Result<Content, StoreError> {
    if let Some(code) = store.runtimes().cached(hash) {
        return Ok(Content::Code(code));
    }
    let substitute = store
        .chain()
        .substitutes()
        .values()
        .map(|(_, code)| code)
        .find(|code| code.hash() == *hash);
    if let Some(code) = substitute {
        return Ok(Content::Code(store.runtimes().attach(code)));
    }
    let Some(head) = store.head() else { return Err(StoreError::MissingCode { block: 0 }) };
    let head = head.0;
    let identities = identities(store.core().published.load().identities()?, 0..=head)?;
    let Some(at) =
        identities.iter().rposition(|(_, value)| value.is_some_and(|value| value.0 == *hash))
    else {
        return Err(StoreError::UnknownCode { hash: H256::from(*hash) });
    };
    let point = match identities.get(at + 1) {
        Some((number, _)) => number - 1,
        None => head,
    };
    let _lease_guard = store.core().lease(point);
    let current = store.core().published.load_full();
    if kept(store.chain(), &current, &(point..=point), &mut Charge::default())?.is_empty() {
        return Err(StoreError::MissingHistory { block: point });
    }
    let publication = crate::state::kept::Publication::new(store.core(), current);
    read(&publication, store.runtimes(), point, &H256::from(*hash))?
        .ok_or(StoreError::RecordMismatch)
}

/// Whether the authenticated runtime of every producing predecessor lacked the Ethereum API.
pub(crate) fn before_ethereum(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    blocks: RangeInclusive<u32>,
) -> Result<bool, StoreError> {
    let parents = code::parents(&blocks);
    if published.published.complete.is_none_or(|first| *parents.start() < first) {
        return Ok(false);
    }
    let held = kept(store.chain(), published, &parents, &mut Charge::default())?;
    if availability::unkept_in(&held, &parents).is_some() {
        return Ok(false);
    }
    let publication = crate::state::kept::Publication::new(store.core(), Arc::clone(published));
    let runtimes = store.runtimes();
    let identities = identities(published.identities()?, parents.clone())?;
    if identities.first().is_none_or(|(from, _)| from > parents.start()) {
        return Err(StoreError::MissingRecord);
    }
    for (at, (from, hash)) in identities.iter().enumerate() {
        let Some(hash) = hash else { return Ok(false) };
        let from = (*from).max(*parents.start());
        let end = match identities.get(at + 1) {
            Some((next, _)) => next - 1,
            None => *parents.end(),
        };
        let Some(content) = read(&publication, runtimes, from, hash)? else { return Ok(false) };
        let runtime = match content.code(hash, runtimes) {
            Ok(runtime) => runtime,
            Err(
                StoreError::CreateRuntime(_)
                | StoreError::Decompress(_)
                | StoreError::CallRuntime(_),
            ) => {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        // A substitute in force anywhere in the run is in force at its end.
        if !code::before_ethereum(store.chain(), runtimes, end, runtime) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Reads the authenticated code at kept state `number`, from the runtime cache or from its kept
/// bytes.
pub(crate) fn read(
    publication: &crate::state::kept::Publication,
    runtimes: &Cache,
    number: u32,
    hash: &H256,
) -> Result<Option<Content>, StoreError> {
    if let Some(code) = runtimes.cached(&hash.0) {
        return Ok(Some(Content::Code(code)));
    }
    let bytes = crate::state::kept::value(
        publication,
        number,
        &crate::state::kept::Target { child: None, key: well_known_keys::CODE },
        &mut Charge::default(),
        &mut |value| Ok(value.map(|value| value.bytes.into_owned())),
    )?;
    Ok(bytes.map(Content::Blob))
}

/// A runtime's code: derived where the runtime cache holds it, otherwise its kept bytes.
pub(crate) enum Content {
    Code(Arc<Code>),
    Blob(Vec<u8>),
}

impl Content {
    pub(crate) fn bytes(&self) -> &[u8] {
        match self {
            Self::Code(code) => code.blob(),
            Self::Blob(bytes) => bytes,
        }
    }

    /// The derived runtime, from the cache or from these bytes.
    pub(crate) fn code(&self, hash: &H256, runtimes: &Cache) -> Result<Arc<Code>, StoreError> {
        match self {
            Self::Code(code) => Ok(runtimes.attach(code)),
            Self::Blob(bytes) => runtimes.code(&hash.to_fixed_bytes(), || Ok(bytes)),
        }
    }
}

/// The blob identity at the boundary authenticating its value against a block root.
pub(crate) fn authenticated_value(value: Option<&StorageBytes<&[u8]>>) -> Option<H256> {
    let value = value?;
    Some(if value.hashed { H256::from_slice(value.bytes) } else { hash(value.bytes) })
}

/// A changed `:code` value's identity, after the block root authenticates the transition.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether the block writes `:code`, the inner whether it deleted it"
)]
pub(crate) fn changed(
    changes: &crate::changes::Changes,
) -> Result<Option<Option<H256>>, StoreError> {
    let Some(at) = crate::generation::written(changes, None, well_known_keys::CODE) else {
        return Ok(None);
    };
    let Some(element) = changes.merkle_rows().find(|row| row.key == well_known_keys::CODE) else {
        return Err(StoreError::MissingRecord);
    };
    match (changes.storage_row(at).1, authenticated_value(element.value.as_ref())) {
        (None, None) => Ok(Some(None)),
        (Some(_), Some(identity)) => Ok(Some(Some(identity))),
        (Some(_), None) | (None, Some(_)) => Err(StoreError::RecordMismatch),
    }
}

/// The `:code` value a block's `changes` write, `None` where they write none or delete it.
pub(crate) fn written_code(changes: &crate::changes::Changes) -> Option<&[u8]> {
    let at = crate::generation::written(changes, None, well_known_keys::CODE)?;
    changes.storage_row(at).1
}

/// A `:heappages` write's identity in a block's sorted `changes`, where the block writes it.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether the block writes `:heappages`, the inner whether the value decodes"
)]
pub(crate) fn heap_pages_changed(changes: &crate::changes::Changes) -> Option<Option<u64>> {
    let at = crate::generation::written(changes, None, well_known_keys::HEAP_PAGES)?;
    Some(changes.storage_row(at).1.and_then(HeapPages::identity))
}

/// The hash of `:code` value `bytes`, the identity its runtime is cached by.
pub(crate) fn hash(bytes: &[u8]) -> H256 {
    BlakeTwo256::hash(bytes)
}

#[cfg(test)]
pub(crate) mod tests {
    /// The identities the current database transaction holds, read independently of publication.
    pub(crate) fn identities(
        store: &crate::Store,
        states: core::ops::RangeInclusive<u32>,
    ) -> Vec<(u32, Option<sp_core::H256>)> {
        let read = redb::ReadableDatabase::begin_read(store.core().db.as_ref()).unwrap();
        let table = read.open_table(crate::code::history::IDENTITIES).unwrap();
        crate::code::history::identities(&table, states).unwrap()
    }
}
