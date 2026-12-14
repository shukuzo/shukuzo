use core::borrow::Borrow;
use core::ops::RangeInclusive;
use core::{fmt, slice};
use std::sync::{Arc, OnceLock};

use sp_core::H256;
use sp_core::traits::CallContext;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};

use crate::chain::Chain;
use crate::finality::Finalized;
use crate::runtime::Code;
use crate::state::FlatStorage;
use crate::store::Lease;
use crate::{Store, StoreError, runtime};
use shukuzo_core::memory::{Budget, Charge};

/// The bytes of a runtime code hash.
const HASH_BYTES: usize = 32;

/// What the chain's runtimes declare under each name, held by the state it changes at.
pub mod declared;
pub(crate) mod history;

#[cfg(test)]
pub(crate) mod tests;

#[derive(Clone)]
enum Kind {
    Storage(Arc<Code>),
    Substitute { from: u32, code: Arc<Code> },
}

/// A runtime selected from one authenticated source state and its chain input.
///
#[derive(Clone)]
pub struct Selection {
    at: (u32, H256),
    context: CallContext,
    kind: Kind,
}

impl fmt::Debug for Selection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Selection")
            .field("at", &self.at)
            .field("context", &self.context)
            .field("substitute", &self.substitute())
            .finish_non_exhaustive()
    }
}

/// A range of source states and the runtime selected for them.
#[derive(Debug, Clone)]
pub struct Run {
    /// The source states the run covers.
    pub states: RangeInclusive<u32>,
    /// The runtime selected for them, `None` where none is available.
    pub selection: Option<Selection>,
}

/// Original runtime candidates bound to their captured state and chain input.
///
#[derive(Clone)]
pub struct Source {
    state: u32,
    header: Header,
    value: history::Release,
    reader: Arc<Reader>,
}

/// The logical lease and budget shared by a capture and by any source borrowed or cloned from it.
pub(crate) struct Reader {
    core: Arc<crate::store::Core>,
    runtimes: Arc<runtime::Cache>,
    charge: Charge,
    _lease: Lease,
}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Source").field("state", &self.state).finish_non_exhaustive()
    }
}

/// The header a source's state is bound to: the one its proof authenticated, or the kept header,
/// read when the source is prepared, so a source no read selects opens no block file. A kept
/// header is held once read. An open reader may retry a missing header after backfill; a fixed
/// reader excludes any header absent when it selected its sources.
#[derive(Clone)]
enum Header {
    Missing,
    Proven {
        header: H256,
    },
    #[expect(
        clippy::disallowed_types,
        reason = "the kept header is read once when a source is first prepared, from any thread, and a failed read leaves it unset"
    )]
    Kept {
        kept: OnceLock<H256>,
    },
}

impl Source {
    fn content(
        &self,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Option<history::Content>, StoreError> {
        let reader = &self.reader;
        let publication =
            crate::state::kept::Publication::new(&reader.core, reader.core.published.load_full())
                .charged(budget);
        self.value.read(&publication, &reader.runtimes, budget)
    }

    /// The authenticated hash of the state's stored code, even when its bytes are unavailable.
    pub fn stored_hash(&self) -> H256 {
        self.value.hash()
    }

    /// The selected code may differ from the stored code at this source.
    pub fn replacement_possible(&self) -> bool {
        self.reader.core.chain.substitutes().values().any(|(from, _)| *from <= self.state)
    }

    /// The hash of the code this source selects under any context, with the block from which a
    /// substitute replaces the stored code, where one does; none where a substitute may apply and
    /// the stored code's version is neither recorded nor held. `runtimes/3` answers that version,
    /// so the code's bytes are read only where it records none, and no metadata is decoded.
    pub fn identity(&self) -> Result<Option<Identity>, StoreError> {
        let stored = self.value.hash();
        if !self.replacement_possible() {
            return Ok(Some(Identity { hash: stored.0, substitute: None }));
        }
        let version = match self.reader.runtimes.version(&stored.0)? {
            Some(version) => version,
            None => {
                let Some(content) = self.content(self.reader.charge.budget())? else {
                    return Ok(None);
                };
                content.code(&stored, &self.reader.runtimes)?.version().clone()
            }
        };
        Ok(Some(match replaced(&self.reader.core.chain, self.state, version.spec_version) {
            Some((from, code)) => Identity { hash: code.hash(), substitute: Some(from) },
            None => Identity { hash: stored.0, substitute: None },
        }))
    }

    /// The selection of this source under `context`; none where its code or its kept header is
    /// absent.
    pub fn prepare(&self, context: CallContext) -> Result<Option<Selection>, StoreError> {
        let Some(content) = self.content(self.reader.charge.budget())? else { return Ok(None) };
        let header = match &self.header {
            Header::Missing => return Ok(None),
            Header::Proven { header } => *header,
            Header::Kept { kept } => match kept.get() {
                Some(header) => *header,
                None => {
                    let Some(header) = header(&self.reader.core, self.state)? else {
                        return Ok(None);
                    };
                    *kept.get_or_init(|| header)
                }
            },
        };
        let code = content.code(&self.value.hash(), &self.reader.runtimes)?;
        Ok(Some(Selection::new(
            &self.reader.core.chain,
            &self.reader.runtimes,
            &(self.state, header),
            context,
            code,
        )))
    }

    /// The metadata identity and spec version of the code this source selects, as `prepare`
    /// selects it under any context, without its header; none where its code is absent or has no
    /// Metadata API.
    /// `runtimes/3` answers by the stored code's hash, so code is read only where it records too
    /// little, and no recorded metadata is decoded.
    pub fn declared(&self) -> Result<Option<([u8; HASH_BYTES], u32)>, StoreError> {
        let Reader { core, runtimes, charge, _lease: _ } = &*self.reader;
        selected_declaration(&core.chain, runtimes, self.state, &self.value.hash(), || {
            self.content(charge.budget())
        })
    }
}

/// The metadata identity and spec version of the code selected for stored code `hash` at source
/// state `number` under any context; none where `content` is absent or the code has no Metadata
/// API. `runtimes/3` answers by the hash, so `content` is read only where it records no metadata,
/// and only code read for it derives its metadata.
fn selected_declaration(
    chain: &Chain,
    runtimes: &runtime::Cache,
    number: u32,
    hash: &H256,
    content: impl FnOnce() -> Result<Option<history::Content>, StoreError>,
) -> Result<Option<([u8; HASH_BYTES], u32)>, StoreError> {
    if let Some(held) = runtimes.declarer(&hash.0)? {
        return match replaced(chain, number, held.spec) {
            Some((_, code)) => declaration(&runtimes.attach(code)),
            None => Ok(held.identity.map(|identity| (identity, held.spec))),
        };
    }
    let Some(content) = content()? else { return Ok(None) };
    let code = content.code(hash, runtimes)?;
    declaration(Kind::new(chain, runtimes, number, code).code())
}

/// The metadata identity and spec version `code` declares; none where it has no Metadata API, so
/// it declares nothing.
fn declaration(code: &Code) -> Result<Option<([u8; HASH_BYTES], u32)>, StoreError> {
    if code.version().api_version(&sp_crypto_hashing::blake2_64(b"Metadata")).is_none() {
        return Ok(None);
    }
    Ok(Some((code.metadata()?.identity(), code.version().spec_version)))
}

/// Prepares all source intervals, coalescing equal selected runtimes after substitution; each run's
/// slot is admitted to `charge`, which the caller keeps with the runs.
pub fn prepare<
    S: Borrow<Source>,
    Sources: IntoIterator<Item = (RangeInclusive<u32>, Option<S>)>,
>(
    sources: Sources,
    context: CallContext,
    charge: &mut Charge,
) -> Result<Vec<Run>, StoreError> {
    project(sources, context, charge, Some)
}

/// Projects each coalesced run as its boundary is reached. The charge covers the collected
/// rows, so a consumer of hashes retains only its projected values.
pub fn project<
    S: Borrow<Source>,
    T,
    Sources: IntoIterator<Item = (RangeInclusive<u32>, Option<S>)>,
    Row: FnMut(Run) -> Option<T>,
>(
    sources: Sources,
    context: CallContext,
    charge: &mut Charge,
    mut row: Row,
) -> Result<Vec<T>, StoreError> {
    let mut rows = Vec::new();
    let mut previous = None;
    for (states, source) in sources {
        let selection =
            source.map(|source| source.borrow().prepare(context)).transpose()?.flatten();
        let run = Run { states, selection };
        if previous.as_mut().is_some_and(|kept| merge(&run, kept)) {
            continue;
        }
        if let Some(last) = previous.replace(run).and_then(&mut row) {
            history::push(&mut rows, last, charge)?;
        }
    }
    if let Some(last) = previous.and_then(row) {
        history::push(&mut rows, last, charge)?;
    }
    Ok(rows)
}

/// The code a source selects under any context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    /// The hash of the code.
    pub hash: [u8; HASH_BYTES],
    /// The block from which a substitute replaces the stored code, where one does.
    pub substitute: Option<u32>,
}

/// States that select one code: its hash and the block from which a substitute replaces the
/// stored code, where one does; `None` where [`Source::identity`] names none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identified {
    /// The source states the run covers.
    pub states: RangeInclusive<u32>,
    /// The selected code's hash and substitute start.
    pub code: Option<Identity>,
}

/// The identities of all source intervals, coalescing equal neighbours; each run's slot is
/// admitted to `charge`, which the caller keeps with the runs.
pub fn identities<S: Borrow<Source>, I: IntoIterator<Item = (RangeInclusive<u32>, Option<S>)>>(
    sources: I,
    charge: &mut Charge,
) -> Result<Vec<Identified>, StoreError> {
    let mut runs: Vec<Identified> = Vec::new();
    for (states, source) in sources {
        let code = source.map(|source| source.borrow().identity()).transpose()?.flatten();
        match runs.last_mut() {
            Some(last) if last.code == code => last.states = *last.states.start()..=*states.end(),
            Some(_) | None => history::push(&mut runs, Identified { states, code }, charge)?,
        }
    }
    Ok(runs)
}

/// Extends `kept` over `next` when both select the same runtime.
fn merge(next: &Run, kept: &mut Run) -> bool {
    let same = match (&kept.selection, &next.selection) {
        (None, None) => true,
        (Some(left), Some(right)) => left.kind.same(&right.kind),
        _ => false,
    };
    if same {
        kept.states = *kept.states.start()..=*next.states.end();
    }
    same
}

/// Authenticated runtime identities and their byte locations, resolved in one store call.
///
/// No transaction, catalogue or file outlives that call. The lease keeps the captured states from
/// pruning, and the charge admits the sources' slots.
pub struct Capture {
    at: (u32, H256),
    states: RangeInclusive<u32>,
    context: CallContext,
    reader: Arc<Reader>,
    sources: Vec<(RangeInclusive<u32>, Option<Source>)>,
    charge: Charge,
}

impl fmt::Debug for Capture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Capture")
            .field("head", &self.at)
            .field("states", &self.states)
            .field("runs", &self.sources.len())
            .finish()
    }
}

impl Capture {
    /// The call context the captured runtimes are selected for.
    pub fn context(&self) -> CallContext {
        self.context
    }

    /// The chain input the captured sources were resolved under.
    pub fn chain(&self) -> &Chain {
        &self.reader.core.chain
    }

    /// The captured sources, borrowed.
    pub fn sources(&self) -> Sources<'_> {
        Sources { sources: self.sources.iter() }
    }

    /// The captured source whose states hold `block`, with those states.
    pub fn source(&self, block: u32) -> Option<(RangeInclusive<u32>, Option<&Source>)> {
        let index = self.sources.partition_point(|(range, _)| *range.end() < block);
        self.sources.get(index).filter(|(range, _)| range.contains(&block)).map(borrowed)
    }

    /// The hashes of the distinct runtimes this capture holds, in order: the chain's code, its
    /// substitutes and each captured code whose bytes the store holds. Their slots are admitted to
    /// `charge`, which the caller keeps with them; no code is read.
    pub fn held(&self, charge: &mut Charge) -> Result<Vec<[u8; HASH_BYTES]>, StoreError> {
        let chain = self.chain();
        let mut hashes = Vec::new();
        charge.reserve(&mut hashes, self.sources.len() + 1 + chain.substitutes().len())?;
        let configured = core::iter::once(chain.code())
            .chain(chain.substitutes().values().map(|(_, code)| code));
        hashes.extend(configured.map(|code| code.hash()));
        let captured = self.sources.iter().filter_map(|(_, source)| source.as_ref());
        hashes.extend(
            captured.filter(|source| source.value.held()).map(|source| source.value.hash().0),
        );
        hashes.sort_unstable();
        hashes.dedup();
        Ok(hashes)
    }

    /// An empty charge on the budget this capture's sources are admitted to, which a caller
    /// preparing them keeps with its runs.
    pub fn charge(&self) -> Result<Charge, StoreError> {
        crate::import::charge(self.charge.budget(), 0)
    }
}

/// Iterator over the captured sources of a [`Capture`], returned by [`Capture::sources`].
#[derive(Debug, Clone)]
pub struct Sources<'capture> {
    /// Captured sources not yet returned, each with the states it covers.
    sources: slice::Iter<'capture, (RangeInclusive<u32>, Option<Source>)>,
}

impl<'capture> Iterator for Sources<'capture> {
    type Item = (RangeInclusive<u32>, Option<&'capture Source>);

    fn next(&mut self) -> Option<Self::Item> {
        self.sources.next().map(borrowed)
    }
}

impl DoubleEndedIterator for Sources<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.sources.next_back().map(borrowed)
    }
}

/// A captured source's states and the source, borrowed.
fn borrowed(
    captured: &(RangeInclusive<u32>, Option<Source>),
) -> (RangeInclusive<u32>, Option<&Source>) {
    let (range, source) = captured;
    (range.clone(), source.as_ref())
}

/// Logical code-history facts, whose state lease survives physical file replacement.
pub(crate) struct Unchecked {
    at: (u32, H256),
    states: RangeInclusive<u32>,
    context: CallContext,
    charge: Charge,
    lease: Lease,
}

pub(crate) fn capture(
    store: &Store,
    head: &Finalized,
    states: RangeInclusive<u32>,
    context: CallContext,
    budget: Option<&Arc<Budget>>,
) -> Result<Unchecked, StoreError> {
    crate::availability::requested(&states, head)?;
    let lease = store.core().lease(*states.start());
    Ok(Unchecked {
        at: (head.header().number, head.hash()),
        states,
        context,
        charge: crate::import::charge(budget, size_of::<Unchecked>())?,
        lease,
    })
}

/// Whether a code capture can discover a missing header after it is built.
#[derive(Clone, Copy)]
pub(crate) enum Headers {
    Live,
    Captured,
}

impl Unchecked {
    pub(crate) fn check(self, store: &Store) -> Result<Capture, StoreError> {
        let current = {
            let _files_guard = store.core().files.read();
            store.core().published.load_full()
        };
        self.check_in(store, &current, Headers::Live)
    }

    pub(crate) fn check_in(
        self,
        store: &Store,
        current: &Arc<crate::store::Committed>,
        headers: Headers,
    ) -> Result<Capture, StoreError> {
        let Self { at, states, context, charge, lease } = self;
        if header_in(store.core(), current, at.0)? != Some(at.1) {
            return Err(StoreError::MissingCode { block: at.0 });
        }
        let (sources, charge, reader) = history::leased_sources(
            store,
            current,
            states.clone(),
            None,
            charge.budget(),
            lease,
            headers,
        )?;
        Ok(Capture { at, states, context, reader, sources, charge })
    }
}

/// The hash of the kept header at `number`.
fn header(core: &crate::store::Core, number: u32) -> Result<Option<H256>, StoreError> {
    let _files_guard = core.files.read();
    header_in(core, &core.published.load(), number)
}

/// Resolves the header against the publication whose identities the caller is using.
fn header_in(
    core: &crate::store::Core,
    published: &crate::store::Committed,
    number: u32,
) -> Result<Option<H256>, StoreError> {
    history::header(
        &core.chain.genesis_hash(),
        published,
        number,
        published.published.committed.map(|head| head.number()),
    )
}

/// The state whose `:code` executed block `number`: its parent's. Genesis was not executed.
pub fn execution(number: u32) -> Option<u32> {
    number.checked_sub(1)
}

/// The state whose `:code` types post-state `number`, and its context: the execution state
/// (Onchain), or genesis's own (Offchain).
pub fn state(number: u32) -> (u32, CallContext) {
    match execution(number) {
        Some(state) => (state, CallContext::Onchain),
        // reason: genesis was not executed, so its own `:code` types it (SHUKUZO 3.14).
        None => (number, CallContext::Offchain),
    }
}

/// The source states typing post-states `blocks`: block n by the code that executed it, read at
/// state n-1, and genesis by its own code.
pub fn parents(blocks: &RangeInclusive<u32>) -> RangeInclusive<u32> {
    blocks.start().saturating_sub(1)..=blocks.end().saturating_sub(1)
}

/// The post-states of `blocks` typed by source-state `runs`: the code at state s executed block
/// s+1 (Onchain), and genesis is typed by its own code (Offchain).
pub fn typing<T: Clone, I: IntoIterator<Item = (RangeInclusive<u32>, T)>>(
    runs: I,
    blocks: &RangeInclusive<u32>,
) -> Typing<I::IntoIter, T> {
    Typing {
        runs: runs.into_iter(),
        blocks: blocks.clone(),
        front: [None, None],
        back: [None, None],
    }
}

/// Post-states typed by one source-state run, under the context their code executed in.
#[derive(Debug, Clone)]
pub struct Typed<T> {
    /// The post-states.
    pub blocks: RangeInclusive<u32>,
    /// What the source-state run carries.
    pub value: T,
    /// The call context the post-states are typed under.
    pub context: CallContext,
}

/// Iterator over the post-states typed by source-state runs, returned by [`typing`].
#[derive(Debug, Clone)]
pub struct Typing<I, T> {
    /// Source-state runs that neither end has started.
    runs: I,
    /// The post-states asked for.
    blocks: RangeInclusive<u32>,
    /// What is left of the run started from the front: its genesis post-state, then the later
    /// ones.
    front: [Option<Typed<T>>; 2],
    /// What is left of the run started from the back, in the same order.
    back: [Option<Typed<T>>; 2],
}

impl<T: Clone, I: Iterator<Item = (RangeInclusive<u32>, T)>> Iterator for Typing<I, T> {
    type Item = Typed<T>;

    fn next(&mut self) -> Option<Typed<T>> {
        // Bound: every pass that does not return takes one run from `runs`.
        loop {
            if let Some(typed) = self.front.iter_mut().find_map(Option::take) {
                return Some(typed);
            }
            let Some((states, value)) = self.runs.next() else {
                return self.back.iter_mut().find_map(Option::take);
            };
            self.front = typed(&states, value, &self.blocks);
        }
    }
}

impl<T: Clone, I: DoubleEndedIterator<Item = (RangeInclusive<u32>, T)>> DoubleEndedIterator
    for Typing<I, T>
{
    fn next_back(&mut self) -> Option<Typed<T>> {
        // Bound: every pass that does not return takes one run from `runs`.
        loop {
            if let Some(typed) = self.back.iter_mut().rev().find_map(Option::take) {
                return Some(typed);
            }
            let Some((states, value)) = self.runs.next_back() else {
                return self.front.iter_mut().rev().find_map(Option::take);
            };
            self.back = typed(&states, value, &self.blocks);
        }
    }
}

/// The genesis post-state a run of source states types, then the later ones.
fn typed<T: Clone>(
    states: &RangeInclusive<u32>,
    value: T,
    blocks: &RangeInclusive<u32>,
) -> [Option<Typed<T>>; 2] {
    let genesis = if *states.start() == 0 && blocks.contains(&0) {
        Some(Typed { blocks: 0..=0, value: value.clone(), context: CallContext::Offchain })
    } else {
        None
    };
    let first = states.start().saturating_add(1).max(*blocks.start());
    let last = states.end().saturating_add(1).min(*blocks.end());
    let onchain = if states.start().checked_add(1).is_some() && first <= last {
        Some(Typed { blocks: first..=last, value, context: CallContext::Onchain })
    } else {
        None
    };
    [genesis, onchain]
}

impl Selection {
    /// The number and hash of the state whose `:code` was selected.
    pub fn at(&self) -> (u32, H256) {
        self.at
    }

    /// The call context the runtime is selected for.
    pub fn context(&self) -> CallContext {
        self.context
    }

    /// The code to run: the state's own or the chain input's substitute.
    pub fn code(&self) -> &Code {
        self.kind.code()
    }

    /// The block from which the chain input's substitute replaces the state's code, where one does.
    pub fn substitute(&self) -> Option<u32> {
        match self.kind {
            Kind::Storage(_) => None,
            Kind::Substitute { from, code: _ } => Some(from),
        }
    }

    pub(crate) fn new(
        chain: &Chain,
        runtimes: &runtime::Cache,
        at: &(u32, H256),
        context: CallContext,
        code: Arc<Code>,
    ) -> Self {
        let kind = Kind::new(chain, runtimes, at.0, code);
        Self { at: *at, context, kind }
    }
}

impl Kind {
    pub(crate) fn new(
        chain: &Chain,
        runtimes: &runtime::Cache,
        number: u32,
        code: Arc<Code>,
    ) -> Self {
        match replaced(chain, number, code.version().spec_version) {
            None => Self::Storage(code),
            Some((from, replacement)) => {
                Self::Substitute { from, code: runtimes.attach(replacement) }
            }
        }
    }

    fn code(&self) -> &Code {
        match self {
            Self::Storage(code) | Self::Substitute { code, from: _ } => code,
        }
    }

    fn same(&self, other: &Self) -> bool {
        self.code().hash() == other.code().hash()
            && match (self, other) {
                (Self::Storage(_), Self::Storage(_)) => true,
                (
                    Self::Substitute { from: left, code: _ },
                    Self::Substitute { from: right, code: _ },
                ) => left == right,
                _ => false,
            }
    }
}

/// The hash of the code that runs for stored `code` at source state `number`, with the block a
/// chain input's substitute replaces it from: what [`Selection::new`] selects there.
pub(crate) fn identity(chain: &Chain, number: u32, code: &Code) -> ([u8; HASH_BYTES], Option<u32>) {
    match replaced(chain, number, code.version().spec_version) {
        None => (code.hash(), None),
        Some((from, replacement)) => (replacement.hash(), Some(from)),
    }
}

/// The chain input's substitute for stored code of spec version `spec` at source state `number`,
/// with the block it replaces from; `None` where the stored code runs.
fn replaced(chain: &Chain, number: u32, spec: u32) -> Option<(u32, &Arc<Code>)> {
    chain
        .substitutes()
        .get(&spec)
        .filter(|(from, _)| number >= *from)
        .map(|(from, code)| (*from, code))
}

/// The code selected at `head` for `context`: Offchain reads the head's own state; Onchain is the
/// code that executed the head, read at its parent state, and genesis uses its own.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn point(
    store: &Store,
    head: &Finalized,
    context: CallContext,
) -> Result<Selection, StoreError> {
    let header = head.header();
    let at = match context {
        CallContext::Onchain if header.number > 0 => (header.number - 1, header.parent_hash),
        CallContext::Onchain | CallContext::Offchain => (header.number, header.hash()),
    };
    // reason: source resolution and header selection each take the files lock only for their
    // own call; keeping it across both would block behind a queued writer.
    let (sources, mut charge) = history::sources(store, at.0..=at.0, None, None)?;
    let Some(selection) = prepare(
        sources.iter().map(|(range, source)| (range.clone(), source.as_ref())),
        context,
        &mut charge,
    )?
    .pop()
    .and_then(|run| run.selection) else {
        return Err(StoreError::MissingCode { block: at.0 });
    };
    if selection.at() != at {
        return Err(StoreError::MissingCode { block: at.0 });
    }
    Ok(selection)
}

pub(crate) fn select(
    chain: &Chain,
    runtimes: &runtime::Cache,
    state: &FlatStorage,
    context: CallContext,
) -> Result<Selection, StoreError> {
    let (at, code) = original(runtimes, state)?;
    Ok(Selection::new(chain, runtimes, &at, context, code))
}

pub(crate) fn execution_code(
    chain: &Chain,
    runtimes: &runtime::Cache,
    state: &FlatStorage,
    context: CallContext,
) -> Result<Selection, StoreError> {
    let (at, code) = original(runtimes, state)?;
    let value = state.get(None, HEAP_PAGES)?;
    code.validate_execution(heap_pages(value.as_ref().map(|value| value.bytes.as_slice())))?;
    Ok(Selection::new(chain, runtimes, &at, context, code))
}

/// [`runtime::Cache::prepare`] for the code `identity` that a block's `changes` write over `parent`,
/// under the heap pages of the block's state.
pub(crate) fn prepare_written(
    runtimes: &runtime::Cache,
    parent: &FlatStorage,
    changes: &crate::changes::Changes,
    identity: &H256,
) -> Result<(), StoreError> {
    // reason: `identity` is that of the block's own `:code` write, which sets a value.
    let at = crate::generation::written(changes, None, CODE).expect("the block writes its code");
    let (_, Some(blob)) = changes.storage_row(at) else { unreachable!("the written code is set") };
    let heap_pages = match history::heap_pages_changed(changes) {
        Some(heap_pages) => heap_pages,
        None => {
            heap_pages(parent.get(None, HEAP_PAGES)?.as_ref().map(|value| value.bytes.as_slice()))
        }
    };
    runtimes.prepare(identity, blob, heap_pages)
}

/// [`runtime::Cache::prepare`] for the code `state` holds, if it holds any, under its heap pages.
pub(crate) fn prepare_held(
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<(), StoreError> {
    let Some(identity) = state.code_hash()? else { return Ok(()) };
    // reason: a state's code identity is that of the `:code` value it holds.
    let Some(blob) = state.get(None, CODE)? else { unreachable!("an identified code is held") };
    let heap_pages =
        heap_pages(state.get(None, HEAP_PAGES)?.as_ref().map(|value| value.bytes.as_slice()));
    runtimes.prepare(&identity, &blob.bytes, heap_pages)
}

/// A state's `:heappages` value as the SDK's `BackendRuntimeCode` reads it
/// (`substrate/primitives/state-machine/src/backend.rs:434-439`).
pub(crate) fn heap_pages(value: Option<&[u8]>) -> Option<u64> {
    value.and_then(|value| <u64 as parity_scale_codec::Decode>::decode(&mut &value[..]).ok())
}

/// Both the authenticated runtime and any configured execution replacement must lack the API.
pub(crate) fn before_ethereum(
    chain: &Chain,
    runtimes: &runtime::Cache,
    number: u32,
    code: Arc<Code>,
) -> bool {
    if crate::ethereum::api_version(&code).is_some() {
        return false;
    }
    crate::ethereum::api_version(Kind::new(chain, runtimes, number, code).code()).is_none()
}

fn source(state: &FlatStorage) -> Result<(crate::block::Key, H256), StoreError> {
    let at = state.position()?;
    // The state root authenticated the identity persisted with its :code history row.
    let Some(hash) = state.code_hash()? else {
        return Err(StoreError::MissingCodeEntry { block: at.number });
    };
    Ok((at, hash))
}

fn blob(state: &FlatStorage, block: u32) -> Result<Vec<u8>, StoreError> {
    let Some(value) = state.get(None, CODE)? else { return Err(StoreError::MissingCode { block }) };
    Ok(value.bytes)
}

/// A recorded version needs neither the stored blob nor its metadata. An unrecorded change,
/// such as a held block's upgrade, declares its version in the blob.
pub(crate) fn version(
    chain: &Chain,
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<sp_version::RuntimeVersion, StoreError> {
    let (at, hash) = source(state)?;
    let version = match runtimes.version(&hash.0) {
        Ok(Some(version)) => version,
        Ok(None) => {
            runtimes.code_with(&hash.0, || blob(state, at.number), || Ok(None))?.version().clone()
        }
        Err(StoreError::Decode(source)) => {
            return Err(StoreError::InvalidScale(shukuzo_core::scale::ScaleError::Decode(source)));
        }
        Err(error) => return Err(error),
    };
    match replaced(chain, at.number, version.spec_version) {
        Some((_, code)) => Ok(code.version().clone()),
        None => Ok(version),
    }
}

pub(crate) fn original(
    runtimes: &runtime::Cache,
    state: &FlatStorage,
) -> Result<((u32, H256), Arc<Code>), StoreError> {
    let (at, hash) = source(state)?;
    let code = runtimes.code(&hash.0, || blob(state, at.number))?;
    Ok(((at.number, H256::from(at.hash)), code))
}
