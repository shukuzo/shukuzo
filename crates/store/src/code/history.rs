use core::ops::RangeInclusive;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use redb::{ReadTransaction, ReadableTable, ReadableTableMetadata as _, TableDefinition};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys;

use crate::code::{self, Source};
use crate::file::{self, Kind, Storage};
use crate::runtime::{Cache, Code};
use crate::{Store, StoreError, availability};

/// Bytes of a blob identity.
pub(crate) const HASH_BYTES: usize = size_of::<H256>();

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

/// The `:heappages` at state `block` that `read` holds, which executing block `block + 1` ran
/// under. Every kept snapshot records its value, absence included, so each kept state follows
/// a recorded identity.
pub(crate) fn heap_pages(read: &ReadTransaction, block: u32) -> Result<Option<u64>, StoreError> {
    let Some(pages) = before::<HeapPages, _>(&read.open_table(HeapPages::TABLE)?, block)? else {
        return Err(StoreError::MissingRecord);
    };
    Ok(pages)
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

/// The identities over `states`, from the one the first state has, each slot admitted to
/// `admit` before it is allocated.
pub(crate) fn identities<
    T: ReadableTable<u32, Option<[u8; HASH_BYTES]>>,
    F: FnMut(usize) -> Result<(), StoreError>,
>(
    table: &T,
    states: RangeInclusive<u32>,
    mut admit: F,
) -> Result<Vec<(u32, Option<H256>)>, StoreError> {
    let mut identities = Vec::new();
    for row in table.range(..=*states.end())?.rev() {
        let (block, hash) = row?;
        file::raw::room(&mut identities, &mut admit)?;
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

/// States resolving to one runtime identity.
struct Resolved {
    range: RangeInclusive<u32>,
    hash: Option<H256>,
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
    let metadata = current.read.open_table(crate::store::METADATA)?;
    let start = crate::close::start_at(
        &current.read,
        current.published.committed.as_ref(),
        &metadata,
        chain.blocks_per_file(),
    )?
    .map(crate::close::HistoryStart::flat);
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

/// Prepares each held code where it starts.
pub(crate) fn prepare(
    store: &Store,
    walk: &mut shukuzo_executor::Walk<'_>,
    head: u32,
) -> Result<(), StoreError> {
    let current = store.core().published.load_full();
    let (runs, _charge) = resolve_in(store, &current, 0..=head, None)?;
    let publication = crate::state::kept::Publication::new(store.core(), current);
    let committed = publication.committed();
    for Resolved { range, hash } in runs {
        let Some(hash) = hash else { continue };
        let number = *range.start();
        let pages = heap_pages(&committed.read, number)?;
        code::prepare_at(store.chain(), number, |replacement| {
            let identity = replacement.map(|code| H256(code.hash())).unwrap_or(hash);
            if let Some(version) = walk.keep(&identity.0, pages)? {
                return Ok(version);
            }
            if let Some(code) = replacement {
                return store.runtimes().prepare(&identity, code.blob(), pages);
            }
            let content = read(&publication, store.runtimes(), number, &hash, None)?;
            let bytes = match &content {
                Some(Content::Code(code)) => code.blob(),
                Some(Content::Blob(blob)) => blob.bytes(),
                None => return Err(StoreError::RecordMismatch),
            };
            store.runtimes().prepare(&identity, bytes, pages)
        })
        .map_err(|error| crate::store::unsupported::refusal(number, error))?;
    }
    Ok(())
}

/// Resolves authenticated identities within one publication.
fn resolve_in(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    states: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Vec<Resolved>, Charge), StoreError> {
    let mut charge = crate::import::charge(budget, 0)?;
    let mut working = crate::import::charge(budget, 0)?;
    let read = &current.read;
    let identities = identities(current.identities()?, states.clone(), |bytes| {
        working.grow(bytes).map_err(StoreError::from)
    })?;
    let metadata = read.open_table(crate::store::METADATA)?;
    let start = crate::close::start_at(
        read,
        current.published.committed.as_ref(),
        &metadata,
        store.chain().blocks_per_file(),
    )?
    .map(crate::close::HistoryStart::flat);
    let head = current.published.committed.map(|head| head.number());
    let available = if let (Some(from), Some(to)) = (start, head)
        && from <= *states.start()
        && *states.end() <= to
    {
        Vec::new()
    } else {
        availability::code(store.chain(), current, &states)?
    };
    working.grow(available.len() * size_of::<RangeInclusive<u32>>())?;
    working.grow(availability::tree_bytes::<u32>(1)?)?;
    let mut cuts = BTreeSet::from([*states.start()]);
    let recorded =
        identities.iter().map(|(number, _)| *number).chain(available.iter().flat_map(|held| {
            [Some(*held.start()), held.end().checked_add(1)].into_iter().flatten()
        }));
    let bounds = recorded.chain(start).chain(head.and_then(|number| number.checked_add(1)));
    let numbers = bounds.chain(store.chain().substitutes().values().map(|(number, _)| *number));
    for number in numbers {
        if states.contains(&number) {
            working.grow(availability::tree_bytes::<u32>(1)?)?;
            let _ = cuts.insert(number);
        }
    }
    let mut result: Vec<Resolved> = Vec::new();
    let mut cuts = cuts.into_iter().peekable();
    // Bound: each pass takes one cut until the ordered set is empty.
    while let Some(number) = cuts.next() {
        let end = match cuts.peek() {
            Some(next) => next - 1,
            None => *states.end(),
        };
        let held = matches!((start, head), (Some(from), Some(to)) if from <= number && number <= to)
            || available.iter().any(|held| held.contains(&number));
        if !held {
            continue;
        }
        let Some(latest) = identities.iter().take_while(|(at, _)| *at <= number).last() else {
            return Err(StoreError::MissingRecord);
        };
        extend(store, &mut result, &mut charge, number..=end, latest.1.as_ref())?;
    }
    Ok((result, charge))
}

/// Joins `span`, resolved to `hash`, onto the last interval when it resolves alike, else appends
/// it.
fn extend(
    store: &Store,
    result: &mut Vec<Resolved>,
    charge: &mut Charge,
    span: RangeInclusive<u32>,
    hash: Option<&H256>,
) -> Result<(), StoreError> {
    if let Some(Resolved { range, hash: previous }) = result.last_mut()
        && range.end().checked_add(1) == Some(*span.start())
        && previous.as_ref() == hash
        && !store.chain().substitutes().values().any(|(at, _)| at == span.start())
    {
        *range = *range.start()..=*span.end();
        Ok(())
    } else {
        push(result, Resolved { range: span, hash: hash.copied() }, charge)
    }
}

/// The authenticated source locations under the lease their reader keeps across physical closes.
#[expect(clippy::type_complexity, reason = "source intervals carry their reader and slot charge")]
#[expect(clippy::disallowed_types, reason = "a source reads its kept header on first preparation")]
pub(crate) fn leased_sources(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    states: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
    lease: crate::store::Lease,
    headers: code::Headers,
) -> Result<(Vec<(RangeInclusive<u32>, Option<Source>)>, Charge, Arc<code::Reader>), StoreError> {
    let (resolved, _resolved) = resolve_in(store, current, states, budget)?;
    let mut charge = crate::import::charge(budget, 0)?;
    let reader = Arc::new(code::Reader {
        core: Arc::clone(store.core()),
        runtimes: Arc::clone(store.runtimes()),
        charge: crate::import::charge(budget, arc_bytes::<code::Reader>())?,
        lease,
    });
    let mut sources = Vec::new();
    for Resolved { range, hash } in resolved {
        let Some(hash) = hash else {
            push(&mut sources, (range, None), &mut charge)?;
            continue;
        };
        let state = *range.start();
        let header = if matches!(headers, code::Headers::Captured)
            && !holds_header(store.chain(), current, state)?
        {
            None
        } else {
            Some(OnceLock::default())
        };
        let source = Source { state, header, hash, reader: Arc::clone(&reader) };
        push(&mut sources, (range, Some(source)), &mut charge)?;
    }
    Ok((sources, charge, reader))
}

/// Checks logical header coverage without opening file payloads. A later physical relocation
/// may supply the same authenticated header; a newly backfilled header was not held here.
fn holds_header(
    chain: &crate::chain::Chain,
    current: &crate::store::Committed,
    number: u32,
) -> Result<bool, StoreError> {
    if number == 0 {
        return Ok(true);
    }
    Ok(crate::finality::capture(
        &chain.genesis_hash(),
        current.blocks()?,
        &current.published.catalogue,
        number,
        current.published.committed.map(|head| head.number()),
    )?
    .is_some())
}

/// The code bytes at one captured state if its authenticated identity matches `hash`.
fn blob(store: &Store, point: u32, hash: &H256) -> Result<Content, StoreError> {
    let current = store.core().published.load_full();
    let resolved = {
        let (mut resolved, _resolved) = resolve_in(store, &current, point..=point, None)?;
        resolved.pop().ok_or(StoreError::MissingHistory { block: point })?
    };
    if resolved.hash.as_ref() != Some(hash) {
        return Err(StoreError::RecordMismatch);
    }
    let publication = crate::state::kept::Publication::new(store.core(), current);
    read(&publication, store.runtimes(), point, hash, None)?.ok_or(StoreError::RecordMismatch)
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
    let identities = identities(store.core().published.load().identities()?, 0..=head, |_| Ok(()))?;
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
    blob(store, point, &H256::from(*hash))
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
    let (resolved, _charge_guard) = resolve_in(store, published, parents.clone(), None)?;
    let publication = crate::state::kept::Publication::new(store.core(), Arc::clone(published));
    let mut expected = Some(*parents.start());
    for Resolved { range, hash } in resolved {
        if expected != Some(*range.start()) {
            return Ok(false);
        }
        let Some(hash) = hash else { return Ok(false) };
        let Some(content) = read(&publication, store.runtimes(), *range.start(), &hash, None)?
        else {
            return Ok(false);
        };
        let runtime = match content.code(&hash, store.runtimes()) {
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
        if !code::before_ethereum(store.chain(), store.runtimes(), *range.start(), runtime) {
            return Ok(false);
        }
        expected = range.end().checked_add(1);
    }
    Ok(expected == parents.end().checked_add(1))
}

/// Kept `:code` bytes with the charge their allocation follows for as long as they live.
pub(crate) struct Blob {
    bytes: Vec<u8>,
    charge: Charge,
}

impl Blob {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Copies a borrowed database row after admitting its bytes.
    fn try_new(bytes: &[u8], budget: Option<&Arc<Budget>>) -> Result<Self, StoreError> {
        let charge = crate::import::charge(budget, bytes.len())?;
        Ok(Self { bytes: Vec::from(bytes), charge })
    }

    /// Takes the file reader's buffer and charges the capacity it retains.
    fn owned(bytes: Vec<u8>, budget: Option<&Arc<Budget>>) -> Result<Self, StoreError> {
        let charge = crate::import::charge(budget, bytes.capacity())?;
        Ok(Self { bytes, charge })
    }

    /// This blob shared, its owner header admitted to its own charge before allocation.
    fn shared(mut self) -> Result<Arc<Self>, StoreError> {
        self.charge.grow(arc_bytes::<Self>())?;
        Ok(Arc::new(self))
    }
}

/// The hash of the kept header at `number`.
pub(crate) fn header(
    chain: &H256,
    published: &crate::store::Committed,
    number: u32,
    committed: Option<u32>,
) -> Result<Option<H256>, StoreError> {
    let tables = crate::finality::HeaderTables {
        blocks: published.blocks()?,
        published: &published.published,
    };
    let row = crate::finality::header_from_at(
        chain,
        tables,
        number,
        u64::from(published.published.appended),
        committed,
        None,
        &mut Charge::default(),
    )?;
    Ok(row.map(|crate::finality::Row { encoded, header: _, proof: _ }| BlakeTwo256::hash(&encoded)))
}

/// Reads the authenticated code at kept state `number` under the caller's budget, from the
/// runtime cache or from its kept bytes.
pub(crate) fn read(
    publication: &crate::state::kept::Publication,
    runtimes: &Cache,
    number: u32,
    hash: &H256,
    budget: Option<&Arc<Budget>>,
) -> Result<Option<Content>, StoreError> {
    if let Some(code) = runtimes.cached(&hash.0) {
        return Ok(Some(Content::Code(code)));
    }
    let mut workspace = crate::import::charge(budget, 0)?;
    let blob = crate::state::kept::value(
        publication,
        &publication.core().chain.genesis_hash(),
        number,
        &crate::state::kept::Target { child: None, key: well_known_keys::CODE },
        &mut workspace,
        &mut |value| {
            let Some(value) = value else { return Ok(None) };
            let blob = match value.bytes {
                Cow::Borrowed(bytes) => Blob::try_new(bytes, budget)?,
                Cow::Owned(bytes) => Blob::owned(bytes, budget)?,
            };
            Ok(Some(blob.shared()?))
        },
    )?;
    Ok(blob.map(Content::Blob))
}

/// A runtime's code: derived where the runtime cache holds it, otherwise its kept bytes.
#[derive(Clone)]
pub(crate) enum Content {
    Code(Arc<Code>),
    Blob(Arc<Blob>),
}

impl Content {
    /// The derived runtime, from the cache or from these bytes.
    pub(crate) fn code(&self, hash: &H256, runtimes: &Cache) -> Result<Arc<Code>, StoreError> {
        match self {
            Self::Code(code) => Ok(runtimes.attach(code)),
            Self::Blob(blob) => runtimes.code(&hash.to_fixed_bytes(), || Ok(blob.bytes())),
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
    match (changes.storage_row(at).1, element.value) {
        (None, None) => Ok(Some(None)),
        (Some(_), Some(StorageBytes { hashed: true, bytes })) => {
            Ok(Some(Some(H256::from_slice(bytes))))
        }
        (Some(_), Some(StorageBytes { hashed: false, bytes })) => Ok(Some(Some(hash(bytes)))),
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
    use crate::code::history::Blob;

    /// The identities the current database transaction holds, read independently of publication.
    pub(crate) fn identities(
        store: &crate::Store,
        states: core::ops::RangeInclusive<u32>,
    ) -> Vec<(u32, Option<sp_core::H256>)> {
        let read = redb::ReadableDatabase::begin_read(store.core().db.as_ref()).unwrap();
        let table = read.open_table(crate::code::history::IDENTITIES).unwrap();
        crate::code::history::identities(&table, states, |_| Ok(())).unwrap()
    }

    impl Blob {
        pub(crate) fn charged(&self) -> usize {
            self.charge.bytes()
        }
    }
    /// A copy of kept code bytes the budget refuses is refused before it is made, and an
    /// admitted one carries its charge.
    #[test]
    fn code_bytes_are_admitted_before_copying() {
        let small = std::sync::Arc::new(shukuzo_core::memory::Budget::try_new(16).unwrap());
        assert_eq!(
            Blob::try_new(&[7; 17], Some(&small)).err().map(|error| error.kind()),
            Some(crate::ErrorKind::Exhausted)
        );
        assert_eq!(small.remaining(), 16);
        let blob = Blob::try_new(&[7; 16], Some(&small)).unwrap();
        assert_eq!((blob.charged(), small.remaining()), (16, 0));
        drop(blob);
        assert_eq!(small.remaining(), 16);
        let mut bytes = Vec::with_capacity(16);
        bytes.extend([7; 8]);
        let address = bytes.as_ptr();
        let transferred = Blob::owned(bytes, Some(&small)).unwrap();
        assert_eq!(transferred.bytes().as_ptr(), address);
        assert_eq!((transferred.charged(), small.remaining()), (16, 0));
        drop(transferred);
        assert_eq!(small.remaining(), 16);
    }
}
