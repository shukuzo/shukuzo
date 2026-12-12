use core::ops::RangeInclusive;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use redb::{ReadTransaction, ReadableTable, ReadableTableMetadata as _, TableDefinition};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};

use crate::close::changes::{Typing, metadata_of};
use crate::code::Source;
use crate::file::{self, Kind, Storage};
use crate::runtime::{Cache, Code, Metadata};
use crate::verify::Proven;
use crate::{Store, StoreError, availability, code};
use shukuzo_core::memory::{Budget, Charge};

/// Bytes of a blob identity.
pub(crate) const HASH_LEN: usize = size_of::<H256>();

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
    type Stored = [u8; HASH_LEN];
    const KEY: &'static [u8] = CODE;
    const TABLE: TableDefinition<'static, u32, Option<[u8; HASH_LEN]>> = IDENTITIES;

    fn identity(bytes: &[u8]) -> Option<H256> {
        Some(hash(bytes))
    }
}

impl Family for HeapPages {
    type Identity = u64;
    type Stored = u64;
    const KEY: &'static [u8] = HEAP_PAGES;
    const TABLE: TableDefinition<'static, u32, Option<u64>> = TableDefinition::new("heappages/1");

    fn identity(bytes: &[u8]) -> Option<u64> {
        code::heap_pages(Some(bytes))
    }
}

/// The blob identity of each authenticated `:code` write by its block, `None` where the write
/// deleted `:code`: the code history, derived from the kept `:code` sources.
pub(crate) const IDENTITIES: TableDefinition<'_, u32, Option<[u8; HASH_LEN]>> =
    TableDefinition::new("code/1");

pub(crate) type Table<'transaction, F> =
    redb::Table<'transaction, u32, Option<<F as Family>::Stored>>;

/// Records the identity of the write of `F::KEY` at `block`; a recorded identity never changes.
pub(crate) fn record<F: Family>(
    table: &mut Table<'_, F>,
    block: u32,
    identity: Option<F::Identity>,
) -> Result<(), StoreError> {
    match recorded::<F>(table, block)? {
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
pub(crate) fn recorded<F: Family>(
    table: &impl ReadableTable<u32, Option<F::Stored>>,
    block: u32,
) -> Result<Option<Option<F::Identity>>, StoreError> {
    Ok(table.get(block)?.map(|identity| identity.value().map(F::Identity::from)))
}

/// The identity of the latest write of `F::KEY` at or before `block`.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether a write is recorded, the inner whether it deleted the key"
)]
pub(crate) fn before<F: Family>(
    table: &impl ReadableTable<u32, Option<F::Stored>>,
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
    let Some(pages) = before::<HeapPages>(&read.open_table(HeapPages::TABLE)?, block)? else {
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
    crate::probe::count(crate::probe::Site::CodeIdentityRead, 1);
    before::<CodeHash>(published.identities()?, block)
}

/// The identities over `states`, from the one the first state has, each slot admitted to
/// `admit` before it is allocated.
pub(crate) fn identities(
    table: &impl ReadableTable<u32, Option<[u8; HASH_LEN]>>,
    states: RangeInclusive<u32>,
    mut admit: impl FnMut(usize) -> Result<(), StoreError>,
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
pub(crate) fn written<'kind, F: Family>(
    transaction: &redb::WriteTransaction,
    written: impl Iterator<Item = (&'kind Kind, u32)>,
) -> Result<(), StoreError> {
    let snapshot = Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(F::KEY).into_owned())));
    let mut table = transaction.open_table(F::TABLE)?;
    for (_, from) in written.filter(|(kind, _)| **kind == snapshot) {
        let Some(identity) = before::<F>(&table, from)? else {
            return Err(StoreError::MissingRecord);
        };
        record::<F>(&mut table, from, identity)?;
    }
    Ok(())
}

/// Deletes the identities the `removed` sources of `F::KEY` held, keeping each block a kept
/// source names, in the view or `pending`, whose identities their recording wrote before
/// validation joins them: a kept snapshot's block, and the blocks inside a kept changes file.
/// Returns whether it deleted any.
pub(crate) fn prune<'removed, F: Family>(
    table: &mut Table<'_, F>,
    kept: &crate::store::Catalogue,
    pending: &[(Kind, file::Range)],
    removed: impl Iterator<Item = (&'removed Kind, &'removed file::Range)>,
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
    for (kind, range) in pending {
        let file::Domain { first, last } = file::domain(kind, range);
        if *kind == changes {
            written.push(first..=last);
        } else if *kind == snapshot {
            snapshots.push(first);
        }
    }
    snapshots.sort_unstable();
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

/// States resolving to one runtime: the runtime and what answered its identity.
struct Resolved {
    range: RangeInclusive<u32>,
    release: Option<Release>,
    answer: Answer,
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

/// Resolves authenticated identities and the locations of their bytes within one publication.
fn resolve_in(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    states: RangeInclusive<u32>,
    proven: Option<&Proven>,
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
    // reason: both are options; a pair exists only once the store has a start and a head.
    let available =
        if start.zip(head).is_some_and(|(from, to)| from <= *states.start() && *states.end() <= to)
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
    let substituted = bounds.chain(store.chain().substitutes().values().map(|(number, _)| *number));
    let numbers = substituted.chain(
        proven
            .into_iter()
            .flat_map(|proven| proven.blocks().iter().map(|(_, block)| block.header().number)),
    );
    for number in numbers {
        if states.contains(&number) {
            working.grow(availability::tree_bytes::<u32>(1)?)?;
            let _ = cuts.insert(number);
        }
    }
    let mut result: Vec<Resolved> = Vec::new();
    let mut cuts = cuts.into_iter().peekable();
    while let Some(number) = cuts.next() {
        let end = match cuts.peek() {
            Some(next) => next - 1,
            None => *states.end(),
        };
        // reason: both are options; a pair exists only once the store has a start and a head.
        let held = start.zip(head).is_some_and(|(start, head)| start <= number && number <= head)
            || available.iter().any(|held| held.contains(&number));
        let holding = if held { Holding::Held } else { Holding::Absent };
        let (hash, answered) = identity_at(&identities, proven, number, holding)?;
        let value = hash.as_ref().map(|hash| release_at(store, &result, hash, number, holding));
        extend(store, &mut result, &mut charge, number..=end, value, answered)?;
    }
    Ok((result, charge))
}

/// Joins `span`, resolved to `value` and answered as `answered` says, onto the last interval when
/// it resolves alike, else appends it.
fn extend(
    store: &Store,
    result: &mut Vec<Resolved>,
    charge: &mut Charge,
    span: RangeInclusive<u32>,
    value: Option<Release>,
    answered: Answer,
) -> Result<(), StoreError> {
    if let Some(Resolved { range, release: previous, answer }) = result.last_mut()
        && *answer == answered
        && previous.as_ref().map(|before| before.hash) == value.as_ref().map(|next| next.hash)
        && !store.chain().substitutes().values().any(|(at, _)| at == span.start())
    {
        *range = *range.start()..=*span.end();
        Ok(())
    } else {
        push(result, Resolved { range: span, release: value, answer: answered }, charge)
    }
}

/// What answered the code identity of a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// The store's code history.
    History,
    /// The proof the caller supplied.
    Proof,
}

/// Whether the store holds a state.
#[derive(Clone, Copy)]
enum Holding {
    Held,
    Absent,
}

/// The identity of the code at state `number`, and what answered it: history where the store
/// holds the state, otherwise `proven`.
fn identity_at(
    identities: &[(u32, Option<H256>)],
    proven: Option<&Proven>,
    number: u32,
    holding: Holding,
) -> Result<(Option<H256>, Answer), StoreError> {
    if matches!(holding, Holding::Held) {
        let Some(latest) = identities.iter().take_while(|(at, _)| *at <= number).last() else {
            return Err(StoreError::MissingRecord);
        };
        Ok((latest.1, Answer::History))
    } else {
        let proof = proven.filter(|proven| {
            proven.blocks().first().is_some_and(|(_, first)| first.header().number <= number)
                && proven.blocks().last().is_some_and(|(_, last)| number <= last.header().number)
        });
        let answer = if proof.is_some() { Answer::Proof } else { Answer::History };
        Ok((proof.map(|proof| proof.code_hash(number)).transpose()?.flatten(), answer))
    }
}

/// Records where to read an authenticated identity, from the sources of one code identity in
/// order: the kept state at its block, else a resolved interval's location of the same hash, else
/// the runtime cache. The last two serve a proof where the store holds no state at its block.
fn release_at(
    store: &Store,
    resolved: &[Resolved],
    hash: &H256,
    number: u32,
    holding: Holding,
) -> Release {
    let origin = match holding {
        Holding::Held => Some(Origin::Kept(number)),
        Holding::Absent => resolved
            .iter()
            .filter_map(|interval| interval.release.as_ref())
            .filter(|previous| previous.hash == *hash)
            .find_map(|previous| previous.origin.clone())
            .or_else(|| store.runtimes().cached(&hash.0).map(Origin::Cached)),
    };
    Release { hash: *hash, origin }
}

#[expect(clippy::type_complexity, reason = "source intervals carry their bound runtime directly")]
pub(crate) fn sources(
    store: &Store,
    states: RangeInclusive<u32>,
    proven: Option<&Proven>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Vec<(RangeInclusive<u32>, Option<Source>)>, Charge), StoreError> {
    let lease = store.core().lease(*states.start());
    let current = store.core().published.load_full();
    let (sources, charge, _reader) =
        leased_sources(store, &current, states, proven, budget, lease, code::Headers::Live)?;
    Ok((sources, charge))
}

/// The authenticated source locations under the lease their reader keeps across physical closes.
#[expect(clippy::type_complexity, reason = "source intervals carry their reader and slot charge")]
#[expect(clippy::disallowed_types, reason = "a source reads its kept header on first preparation")]
pub(crate) fn leased_sources(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    states: RangeInclusive<u32>,
    proven: Option<&Proven>,
    budget: Option<&Arc<Budget>>,
    lease: crate::store::Lease,
    headers: code::Headers,
) -> Result<(Vec<(RangeInclusive<u32>, Option<Source>)>, Charge, Arc<code::Reader>), StoreError> {
    let (resolved, _resolved) = resolve_in(store, current, states, proven, budget)?;
    let mut charge = crate::import::charge(budget, 0)?;
    let reader = Arc::new(code::Reader {
        core: Arc::clone(store.core()),
        runtimes: Arc::clone(store.runtimes()),
        charge: crate::import::charge(budget, arc_bytes::<code::Reader>())?,
        _lease: lease,
    });
    let mut sources = Vec::new();
    for Resolved { range, release: value, answer: answered } in resolved {
        let Some(value) = value else {
            push(&mut sources, (range, None), &mut charge)?;
            continue;
        };
        let state = *range.start();
        let header = match (proven, answered) {
            (Some(proven), Answer::Proof) => {
                code::Header::Proven { header: proven_hash(proven, state) }
            }
            _ if matches!(headers, code::Headers::Captured)
                && !holds_header(store.chain(), current, state)? =>
            {
                code::Header::Missing
            }
            _ => code::Header::Kept { kept: OnceLock::default() },
        };
        let source = Source { state, header, value, reader: Arc::clone(&reader) };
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
fn blob(
    store: &Store,
    point: u32,
    hash: &H256,
    budget: Option<&Arc<Budget>>,
) -> Result<Option<Content>, StoreError> {
    let current = store.core().published.load_full();
    let release = {
        let (mut resolved, _resolved) = resolve_in(store, &current, point..=point, None, budget)?;
        resolved.pop().and_then(|run| run.release)
    };
    let Some(release) = release.filter(|value| value.hash == *hash) else { return Ok(None) };
    let publication = crate::state::kept::Publication::new(store.core(), current).charged(budget);
    release.read(&publication, store.runtimes(), budget)
}

/// A runtime named by authenticated code history or the chain input, without hashing bytes.
pub(crate) fn runtime(
    store: &Store,
    hash: &[u8; HASH_LEN],
    facts: Option<Arc<crate::runtime::Prepared>>,
) -> Result<Arc<Code>, StoreError> {
    if let Some(code) = store.runtimes().cached(hash) {
        return Ok(code);
    }
    let substitute = store
        .chain()
        .substitutes()
        .values()
        .map(|(_, code)| code)
        .find(|code| code.hash() == *hash);
    if let Some(code) = substitute {
        return Ok(store.runtimes().attach(code));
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
    let Some(content) = blob(store, point, &H256::from(*hash), None)? else {
        return Err(StoreError::MissingCode { block: point });
    };
    match content {
        Content::Code(code) => Ok(store.runtimes().attach(&code)),
        Content::Blob(blob) => store.runtimes().code_with(hash, || Ok(blob.bytes()), || Ok(facts)),
    }
}

/// Metadata typing post-states `blocks` (see `code::typing`), each resolved value compiled once;
/// `None` where this store keeps no code.
#[expect(
    clippy::type_complexity,
    reason = "each typed interval carries its metadata and execution context"
)]
pub(crate) fn typed(
    store: &Store,
    blocks: RangeInclusive<u32>,
    proven: Option<&Proven>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Vec<(RangeInclusive<u32>, Option<Metadata>, CallContext)>, Charge), StoreError> {
    let _lease_guard = store.core().lease(*code::parents(&blocks).start());
    let current = store.core().published.load_full();
    typed_in(store, &current, blocks, proven, budget)
}

/// Whether the authenticated runtime of every producing predecessor lacked the Ethereum API.
pub(crate) fn before_ethereum(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    blocks: RangeInclusive<u32>,
) -> Result<bool, StoreError> {
    let parents = code::parents(&blocks);
    if published
        .published
        .unvalidated
        .as_ref()
        .is_some_and(|hidden| hidden.start() <= parents.end() && parents.start() <= hidden.end())
    {
        return Ok(false);
    }
    let (resolved, _charge_guard) = resolve_in(store, published, parents, None, None)?;
    let publication = crate::state::kept::Publication::new(store.core(), Arc::clone(published));
    for Resolved { range, release, answer: _ } in resolved {
        let Some(release) = release else { return Ok(false) };
        let Some(content) = release.read(&publication, store.runtimes(), None)? else {
            return Ok(false);
        };
        let runtime = match content.code(&release.hash, store.runtimes()) {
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
    }
    Ok(true)
}

/// Types blocks using code from the caller's captured publication for what they declare, none
/// where their code has no Metadata API.
#[expect(
    clippy::type_complexity,
    reason = "each typed interval carries its metadata and execution context"
)]
pub(crate) fn typed_in(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    blocks: RangeInclusive<u32>,
    proven: Option<&Proven>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Vec<(RangeInclusive<u32>, Option<Metadata>, CallContext)>, Charge), StoreError> {
    let (resolved, mut charge) =
        resolve_in(store, current, code::parents(&blocks), proven, budget)?;
    let publication =
        crate::state::kept::Publication::new(store.core(), Arc::clone(current)).charged(budget);
    let mut runs: Vec<(RangeInclusive<u32>, Option<Metadata>)> = Vec::new();
    for Resolved { range, release: value, answer: _ } in resolved {
        let metadata = if let Some(value) = value
            && let Some(content) = value.read(&publication, store.runtimes(), budget)?
        {
            let code = content.code(&value.hash, store.runtimes())?;
            let selected = code::Kind::new(store.chain(), store.runtimes(), *range.start(), code);
            let declared = Typing { entries: &BTreeSet::new(), indices: None };
            metadata_of(Some(selected.code()), None, declared, &|block| {
                heap_pages(&current.read, block)
            })?
        } else {
            None
        };
        match runs.last_mut() {
            Some((previous, last))
                if last.as_ref().map(Metadata::identity)
                    == metadata.as_ref().map(Metadata::identity) =>
            {
                *previous = *previous.start()..=*range.end();
            }
            Some(_) | None => push(&mut runs, (range, metadata), &mut charge)?,
        }
    }
    let mut output = crate::import::charge(budget, 0)?;
    let mut typed = Vec::new();
    for code::Typed { blocks: interval, value, context } in code::typing(runs, &blocks) {
        push(&mut typed, (interval, value, context), &mut output)?;
    }
    Ok((typed, output))
}

/// [`typed_in`], refusing post-states whose code the capture does not keep, with the charge its
/// slots follow.
#[expect(
    clippy::type_complexity,
    reason = "each typed interval carries its metadata and execution context"
)]
pub(crate) fn metadata(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    blocks: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Vec<(RangeInclusive<u32>, Metadata, CallContext)>, Charge), StoreError> {
    let (typed, _typed) = typed_in(store, current, blocks, None, budget)?;
    let mut charge = crate::import::charge(budget, 0)?;
    let mut metadata = Vec::new();
    for (interval, selected, context) in typed {
        let state = *code::parents(&interval).start();
        let Some(selected) = selected else { return Err(StoreError::MissingCode { block: state }) };
        push(&mut metadata, (interval, selected, context), &mut charge)?;
    }
    Ok((metadata, charge))
}

/// Kept `:code` bytes with the charge their allocation follows for as long as they live.
pub(crate) struct Blob {
    bytes: Vec<u8>,
    charge: Charge,
}

impl Blob {
    /// Copies a borrowed database row after admitting its bytes.
    fn new(bytes: &[u8], budget: Option<&Arc<Budget>>) -> Result<Self, StoreError> {
        let charge = crate::import::charge(budget, bytes.len())?;
        Ok(Self { bytes: Vec::from(bytes), charge })
    }

    /// Takes the file reader's buffer and charges the capacity it retains.
    fn owned(bytes: Vec<u8>, budget: Option<&Arc<Budget>>) -> Result<Self, StoreError> {
        let charge = crate::import::charge(budget, bytes.capacity())?;
        Ok(Self { bytes, charge })
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// This blob shared, its owner header admitted to its own charge before allocation.
    fn shared(mut self) -> Result<Arc<Self>, StoreError> {
        self.charge.grow(arc_bytes::<Self>())?;
        Ok(Arc::new(self))
    }
}

/// The header hash `proven` authenticates at state `number`.
fn proven_hash(proven: &Proven, number: u32) -> H256 {
    let blocks = proven.blocks();
    let found = blocks.binary_search_by_key(&number, |(_, header)| header.header().number);
    // reason: a Proven's runs cover only its own headers' ranges.
    let index = found.expect("a proven run covers only its own headers");
    let Some((_, header)) = blocks.get(index) else {
        unreachable!("a binary search returns an index inside the headers");
    };
    header.hash()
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

/// Where a captured authenticated identity's bytes can be read.
#[derive(Clone)]
enum Origin {
    Kept(u32),
    Cached(Arc<Code>),
}

/// A code identity and the location of its bytes, where this reader can obtain them.
#[derive(Clone)]
pub(crate) struct Release {
    hash: H256,
    origin: Option<Origin>,
}

impl Release {
    pub(crate) const fn hash(&self) -> H256 {
        self.hash
    }

    /// Whether this reader can obtain the identity's bytes.
    pub(crate) const fn held(&self) -> bool {
        self.origin.is_some()
    }

    /// Reads only this identity's bytes under the caller's budget.
    pub(crate) fn read(
        &self,
        publication: &crate::state::kept::Publication,
        runtimes: &Cache,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Option<Content>, StoreError> {
        let number = match &self.origin {
            Some(Origin::Kept(number)) => *number,
            Some(Origin::Cached(code)) => return Ok(Some(Content::Code(Arc::clone(code)))),
            None => return Ok(None),
        };
        if let Some(code) = runtimes.cached(&self.hash.0) {
            return Ok(Some(Content::Code(code)));
        }
        let mut workspace = crate::import::charge(budget, 0)?;
        let blob = crate::state::kept::value(
            publication,
            &publication.core().chain.genesis_hash(),
            number,
            None,
            &crate::state::kept::Target { child: None, key: CODE },
            &mut workspace,
            &mut |value| {
                let Some(value) = value else { return Ok(None) };
                let blob = match value.bytes {
                    Cow::Borrowed(bytes) => Blob::new(bytes, budget)?,
                    Cow::Owned(bytes) => Blob::owned(bytes, budget)?,
                };
                Ok(Some(blob.shared()?))
            },
        )?;
        Ok(blob.map(Content::Blob))
    }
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
    let Some(at) = crate::generation::written(changes, None, CODE) else { return Ok(None) };
    let Some(element) = changes.merkle_rows().find(|row| row.key == CODE) else {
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
    let at = crate::generation::written(changes, None, CODE)?;
    changes.storage_row(at).1
}

/// A `:heappages` write's identity in a block's sorted `changes`, where the block writes it.
#[expect(
    clippy::option_option,
    reason = "the outer option says whether the block writes `:heappages`, the inner whether the value decodes"
)]
pub(crate) fn heap_pages_changed(changes: &crate::changes::Changes) -> Option<Option<u64>> {
    let at = crate::generation::written(changes, None, HEAP_PAGES)?;
    Some(changes.storage_row(at).1.and_then(HeapPages::identity))
}

/// The hash of `:code` value `bytes`, the identity its runtime is cached by.
pub(crate) fn hash(bytes: &[u8]) -> H256 {
    crate::probe::count(crate::probe::Site::CodeHashedBytes, bytes.len());
    BlakeTwo256::hash(bytes)
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::code::history::Blob;
    use crate::import::tests::kept;

    /// The identities the current database transaction holds, read independently of publication.
    pub(crate) fn identities(
        store: &crate::Store,
        states: core::ops::RangeInclusive<u32>,
    ) -> Vec<(u32, Option<sp_core::H256>)> {
        let read = redb::ReadableDatabase::begin_read(store.core().db.as_ref()).unwrap();
        let table = read.open_table(super::IDENTITIES).unwrap();
        super::identities(&table, states, |_| Ok(())).unwrap()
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
        let small = std::sync::Arc::new(shukuzo_core::memory::Budget::new(16).unwrap());
        assert_eq!(
            Blob::new(&[7; 17], Some(&small)).err().map(|error| error.kind()),
            Some(crate::ErrorKind::Exhausted)
        );
        assert_eq!(small.remaining(), 16);
        let blob = Blob::new(&[7; 16], Some(&small)).unwrap();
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

    /// Discovery takes each held identity from code history, reading no code.
    #[test]
    fn held_code_is_named_without_reading_it() {
        for upgraded in [false, true] {
            let origin = kept::runtime(false);
            let next = if upgraded { kept::runtime(true) } else { origin.clone() };
            let (_directory, store, _) =
                kept::history([origin.clone(), next.clone(), next.clone(), next.clone()]);
            let head = store.authority_set().head().unwrap().clone();
            let mut expected = vec![sp_crypto_hashing::blake2_256(&origin)];
            if upgraded {
                expected.push(sp_crypto_hashing::blake2_256(&next));
            }
            expected.sort_unstable();
            for _ in 0..2 {
                let budget = crate::store::tests::budget();
                let captured = std::sync::Arc::new(
                    store
                        .code_history(
                            &head,
                            0..=head.header().number,
                            sp_core::traits::CallContext::Offchain,
                            Some(&budget),
                        )
                        .unwrap(),
                );
                crate::probe::tests::clear(crate::probe::Site::CodeHashedBytes);
                crate::probe::tests::clear(crate::probe::Site::CodeValueRead);
                let held = captured.held(&mut captured.charge().unwrap()).unwrap();
                assert_eq!(
                    crate::probe::tests::counted(crate::probe::Site::CodeHashedBytes),
                    0,
                    "naming held code hashes no blob"
                );
                assert_eq!(
                    crate::probe::tests::counted(crate::probe::Site::CodeValueRead),
                    0,
                    "naming held code reads none"
                );
                assert_eq!(held, expected);
            }
        }
    }
}
