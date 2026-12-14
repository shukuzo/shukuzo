use core::fmt;
use std::sync::Arc;

use finality_grandpa::voter_set::VoterSet;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode as _};
use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_consensus_grandpa::{AuthorityId, GRANDPA_ENGINE_ID, GrandpaJustification};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_trie::{LayoutV0, LayoutV1, TrieConfiguration as _};

use crate::close::gap::Proved;
use crate::file::{Chain, Kind, Storage};
use crate::store::KEY_LOOKUP;
use crate::{Store, StoreError};

/// The lowest layout that reproduces `header`'s extrinsics root, version 0 first.
pub(crate) fn version(header: &Header, body: &[Vec<u8>]) -> Result<StateVersion, StoreError> {
    for extrinsic in body {
        let mut payload = extrinsic.as_slice();
        let length = match Compact::<u32>::decode(&mut payload) {
            Ok(length) => length.0,
            Err(_) => return Err(StoreError::MalformedBody),
        };
        if usize::try_from(length) != Ok(payload.len()) {
            return Err(StoreError::MalformedBody);
        }
    }
    matching_version(header, body)
}

/// The layout a body is kept under on every path: the lowest reproducing its extrinsics root,
/// which `checked` reproduces. Both layouts give one root when every extrinsic is shorter than the
/// value node threshold, so such a body is version 0, and any other body is `checked`.
pub(crate) fn layout(extrinsics: &[impl AsRef<[u8]>], checked: StateVersion) -> StateVersion {
    let short = extrinsics.iter().all(|extrinsic| {
        u32::try_from(extrinsic.as_ref().len())
            .is_ok_and(|length| length < sp_storage::TRIE_VALUE_NODE_THRESHOLD)
    });
    if short { StateVersion::V0 } else { checked }
}

fn matching_version(
    header: &Header,
    body: &[impl AsRef<[u8]>],
) -> Result<StateVersion, StoreError> {
    let found = LayoutV0::<BlakeTwo256>::ordered_trie_root(body);
    if found == header.extrinsics_root {
        return Ok(StateVersion::V0);
    }
    // reason: a body kept under version 0 has one root in both layouts, the one just compared.
    if layout(body, StateVersion::V1) == StateVersion::V1
        && LayoutV1::<BlakeTwo256>::ordered_trie_root(body) == header.extrinsics_root
    {
        return Ok(StateVersion::V1);
    }
    Err(StoreError::ExtrinsicsRootMismatch { block: header.number, found })
}

/// The lowest layout reproducing `header`'s extrinsics root over `encoded`, a body as the network
/// encodes it, whose extrinsics are slices of it.
pub(crate) fn opaque_version(header: &Header, encoded: &[u8]) -> Result<StateVersion, StoreError> {
    let mut extrinsics = Vec::new();
    for extrinsic in crate::block::extrinsics(encoded, || StoreError::MalformedBody)? {
        extrinsics.push(extrinsic?.0);
    }
    matching_version(header, &extrinsics)
}

/// An authenticated ancestor: its header and its body under the state version
/// of its extrinsics root.
struct Ancestor {
    hash: H256,
    header: Header,
    body: Option<(StateVersion, Vec<Vec<u8>>)>,
}

const _: () = assert!(
    size_of::<Ancestor>()
        <= size_of::<H256>()
            + size_of::<Header>()
            + size_of::<Option<(StateVersion, Vec<Vec<u8>>)>>()
            + align_of::<Ancestor>(),
    "an ancestor is its fields with at most one alignment of padding",
);

/// Advances the recorded floor with ancestry or the live pruning window.
pub(crate) fn advanced_justification_floor(
    store: &Store,
    previous: Option<u32>,
    lowest: Option<u32>,
    start: u32,
    head: u32,
) -> Option<u32> {
    let previous = previous.filter(|floor| *floor >= start);
    let lowest = lowest?.max(start);
    if lowest == 0 {
        return Some(1);
    }
    let head = match previous {
        Some(previous) => previous,
        None => head,
    };
    let forks = store.chain().extension().hard_forks();
    let reached =
        forks.iter().map(|fork| fork.block.1).find(|number| (lowest..=head).contains(number));
    match reached {
        Some(reached) => Some(reached),
        None if lowest == start => None,
        None => previous,
    }
}

/// One authenticated range, invisible until its files are recorded: backfill records one while
/// it fills at most two more, each `next` to the one above it, so its bound is three file ranges
/// of blocks.
pub struct Ancestry {
    store: Arc<Store>,
    origin: Origin,
    floor: u32,
    blocks: Vec<Ancestor>,
}

enum Origin {
    Child(Header),
    Body(Header),
}

impl Origin {
    fn header(&self) -> &Header {
        match self {
            Self::Child(header) | Self::Body(header) => header,
        }
    }
}

impl fmt::Debug for Ancestry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ancestry")
            .field("origin", &self.origin.header().number)
            .field("floor", &self.floor)
            .finish_non_exhaustive()
    }
}

impl Ancestry {
    /// The lowest block required for this range to be complete, raised by pruning.
    pub fn floor(&self) -> u32 {
        self.floor
    }

    /// The lowest authenticated header so far, or the origin before any block is pushed.
    pub fn lowest(&self) -> &Header {
        match self.blocks.last() {
            Some(ancestor) => &ancestor.header,
            None => self.origin.header(),
        }
    }

    /// The next block to authenticate, including the stored origin when repairing its body.
    pub fn next_number(&self) -> Option<u32> {
        if let Origin::Body(header) = &self.origin
            && self.blocks.is_empty()
        {
            return Some(header.number);
        }
        self.lowest().number.checked_sub(1)
    }

    /// Whether this range fills missing bodies of already authenticated headers.
    pub fn repairs_bodies(&self) -> bool {
        matches!(self.origin, Origin::Body(_))
    }

    /// Authenticates `blocks`, headers with their bodies, each the parent of the one before.
    pub fn push(&mut self, blocks: Vec<(Header, Vec<Vec<u8>>)>) -> Result<(), StoreError> {
        if self.repairs_bodies() && self.blocks.is_empty() {
            return self.push_at_origin(blocks);
        }
        let mut checked = self.store.checked_ancestors(self.lowest(), blocks.into_iter())?;
        self.blocks.append(&mut checked);
        Ok(())
    }

    fn push_at_origin(&mut self, blocks: Vec<(Header, Vec<Vec<u8>>)>) -> Result<(), StoreError> {
        let mut blocks = blocks.into_iter();
        let Some((header, body)) = blocks.next() else { return Ok(()) };
        if &header != self.origin.header() {
            return Err(StoreError::ParentMismatch { block: header.number });
        }
        let matching = version(&header, &body)?;
        let mut checked = self.store.checked_ancestors(&header, blocks)?;
        self.blocks.push(Ancestor { hash: header.hash(), header, body: Some((matching, body)) });
        self.blocks.append(&mut checked);
        Ok(())
    }

    /// Raises the completion floor and discards authenticated blocks below `first`.
    /// Retention policy supplies `first`; pruning neither authenticates nor records blocks.
    pub fn prune(&mut self, first: u32) {
        self.floor = self.floor.max(first);
        self.blocks.retain(|ancestor| ancestor.header.number >= first);
    }

    /// The range below this completed one, down to `floor`, authenticated from this range's
    /// lowest block before either is recorded; it records only after this one.
    pub fn next(&self, floor: u32) -> Result<Self, StoreError> {
        if self.repairs_bodies() || self.lowest().number > self.floor {
            return Err(StoreError::InvalidRange);
        }
        Ok(Self {
            store: Arc::clone(&self.store),
            origin: Origin::Child(self.lowest().clone()),
            floor,
            blocks: Vec::new(),
        })
    }

    /// Records this completed range and returns its lowest header; refused while unfinished.
    pub fn record(self) -> Result<Header, StoreError> {
        if self.next_number().is_some_and(|number| number >= self.floor) {
            return Err(StoreError::InvalidRange);
        }
        match &self.origin {
            Origin::Child(header) => self.store.record_ancestors(header, &self.blocks)?,
            Origin::Body(_) => self.store.record_body_repair(&self.blocks)?,
        }
        Ok(self.lowest().clone())
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backfill methods of the store live beside the ancestry they record"
)]
impl Store {
    /// The lowest block number whose ancestry the installed publication authenticates.
    pub fn lowest_number(&self) -> Option<u32> {
        self.core.published.load().published.lowest
    }

    /// The lowest block of the authenticated chain the store keeps from its warp target down,
    /// below which backfill continues: the last recorded ancestor, or the warp target
    /// itself, or, for a store whose state import is not a warp target's, its first complete
    /// block. None before the store holds a complete state.
    pub fn lowest_block(&self) -> Result<Option<Header>, StoreError> {
        let files_guard = self.core.files.read();
        let read = self.core.db.begin_read()?;
        let lowest = crate::store::metadata_row(
            &read.open_table(crate::store::METADATA)?,
            crate::store::LOWEST,
        )?;
        let Some(lowest) = lowest else { return Ok(None) };
        if lowest == 0 {
            return Ok(Some(self.chain().genesis().clone()));
        }
        drop((read, files_guard));
        Ok(crate::finality::read_at(self, lowest, None)?
            .map(|crate::finality::Row { header, proof: _, encoded: _ }| header))
    }

    /// The blocks the store's history keeps, as the current publication names them: see
    /// `Published::window`.
    pub fn window(&self) -> Window {
        self.core.published.load().published.window(self)
    }
}

/// The blocks one publication's history keeps.
///
/// A finality commit is in the database before its publication installs, so the first block and
/// the head come from one publication: no block of the window lies above the head readers of that
/// publication read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    /// The first block whose state the history keeps: genesis before the store's first head,
    /// else the first block of the pruning window through the head, lowered to the lowest block
    /// the SDK client pins.
    pub start: u32,
    /// The first block whose body the history keeps, counted and lowered as `start` is; genesis
    /// where the store keeps every body.
    pub bodies: u32,
    /// The finalized head the publication names, or a received store's authority head; none
    /// before the store's first such head.
    pub head: Option<u32>,
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the window of a publication is defined beside the type that carries it to readers"
)]
impl crate::store::Published {
    /// The [`Window`] through this publication's head.
    pub(crate) fn window(&self, store: &Store) -> Window {
        let start = match crate::prune::committed(self, store.pruning().states) {
            Some(window) => *crate::prune::pinned(store, window).start(),
            None => 0,
        };
        let bodies = self.first_body(store.pruning(), store.pin_floor());
        Window { start, bodies, head: self.finalized().map(|head| head.number()) }
    }

    /// The first block whose body the history keeps, the one body floor every body read and
    /// pruning take: the declared count of bodies through the finalized head, no higher than
    /// `pin`, the lowest block the SDK client pins; genesis before the store's first finalized
    /// head.
    pub(crate) fn first_body(&self, pruning: &crate::pruning::Pruning, pin: Option<u32>) -> u32 {
        let Some(head) = self.finalized() else { return 0 };
        let count = pruning.blocks.map(core::num::NonZeroU32::get).unwrap_or(0);
        let first = shukuzo_kernel::blocks::floor(head.number(), count, 0);
        match pin {
            Some(pinned) => first.min(pinned),
            None => first,
        }
    }
}

impl Window {
    /// The lowest block whose ancestry the history keeps with its body: the first whose state
    /// or body it keeps. Backfill fetches down to it, and a state it executes reads the bodies
    /// from its own first block.
    pub fn floor(self) -> u32 {
        self.start.min(self.bodies)
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backfill methods of the store live beside the ancestry they record"
)]
impl Store {
    /// Holds the authenticated responses from the lowest block down to `floor`.
    pub fn ancestry(self: &Arc<Self>, floor: u32) -> Result<Ancestry, StoreError> {
        let Some(origin) = self.lowest_block()? else { return Err(StoreError::MissingAncestry) };
        Ok(Ancestry {
            store: Arc::clone(self),
            origin: Origin::Child(origin),
            floor,
            blocks: Vec::new(),
        })
    }

    /// The highest missing body run at or below `through`, across blocks whose ancestry is
    /// already authenticated. Each run stays inside one native file range.
    pub fn body_hole(
        self: &Arc<Self>,
        through: Option<u32>,
    ) -> Result<Option<Ancestry>, StoreError> {
        let committed = self.core.published.load_full();
        let published = &committed.published;
        let (Some(head), Some(lowest)) = (published.committed, published.lowest) else {
            return Ok(None);
        };
        let head = head.number();
        let mut top = through.unwrap_or(head).min(head);
        let floor = published.first_body(self.pruning(), self.pin_floor()).max(lowest).max(1);
        let per_file = self.chain().blocks_per_file();
        while top >= floor {
            let holding = committed.holding(top);
            let Some(first) = holding.body_start(per_file)? else { break };
            top = first.saturating_sub(1);
        }
        if top < floor {
            return Ok(None);
        }
        let boundary = floor.max(top / per_file * per_file);
        let mut first = top;
        while first > boundary && committed.holding(first - 1).body_start(per_file)?.is_none() {
            first -= 1;
        }
        let origin = super::blockchain::Read::owned(self)
            .header_at(&committed, top)?
            .ok_or(StoreError::MissingHeader { block: top })?;
        Ok(Some(Ancestry {
            store: Arc::clone(self),
            origin: Origin::Body(origin),
            floor: first,
            blocks: Vec::new(),
        }))
    }

    fn checked_ancestors(
        &self,
        lowest: &Header,
        blocks: impl ExactSizeIterator<Item = (Header, Vec<Vec<u8>>)>,
    ) -> Result<Vec<Ancestor>, StoreError> {
        let floor = self.window().floor().max(1);
        let mut child = (lowest.number, lowest.parent_hash);
        let mut blocks: Vec<_> = blocks
            .map(|(header, body)| Ancestor {
                hash: header.hash(),
                header,
                body: Some((StateVersion::V0, body)),
            })
            .collect();
        let mut length = 0;
        for Ancestor { hash, header, body: _ } in &blocks {
            length += 1;
            let (number, hash) = (header.number, *hash);
            if number.checked_add(1) != Some(child.0) || hash != child.1 {
                return Err(StoreError::ParentMismatch { block: number });
            }
            if let Some(fork) =
                self.chain().extension().hard_forks().iter().find(|fork| fork.block.1 == number)
                && fork.block.0 != hash
            {
                return Err(StoreError::BlockHashMismatch { block: number, found: hash });
            }
            if number == 0 {
                break;
            }
            child = (number, header.parent_hash);
        }
        blocks.truncate(length);
        for ancestor in &mut blocks {
            // reason: each collected ancestor starts with a body and is visited once.
            let (matched, extrinsics) = ancestor.body.as_mut().expect("new ancestor has a body");
            *matched = version(&ancestor.header, extrinsics)?;
            if ancestor.header.number < floor {
                ancestor.body = None;
            }
        }
        if blocks.last().is_some_and(|block| block.header.number == 0) {
            let _ = blocks.pop();
        }
        let genesis = self.chain().genesis();
        let reaches = child.0 == 1;
        if reaches && child.1 != self.chain().genesis_hash() {
            return Err(StoreError::GenesisMismatch { found: child.1 });
        }
        if reaches {
            blocks.push(Ancestor {
                hash: self.chain().genesis_hash(),
                header: genesis.clone(),
                body: None,
            });
        }
        Ok(blocks)
    }
}

/// The GRANDPA sets that finalize the kept blocks from `first`, derived forward over authenticated
/// headers by their scheduled and forced change digests: each span's first block, set id and
/// voters, a set finalizing every block from its span's first through the block before the next
/// span's. A change finalizes its enacting block by the set before it.
pub(crate) struct Sets {
    first: u32,
    signal: Option<(u32, [u8; size_of::<H256>()])>,
    fork: usize,
    until: Option<u32>,
    /// Each span's first block, set id and voters, and whether a change the chain signalled
    /// enacted it, rather than a configured hard fork or the derivation's start.
    spans: Vec<Span>,
}

struct Span {
    first: u32,
    set_id: u64,
    voters: VoterSet<AuthorityId>,
    enacted: bool,
}

const _: () = assert!(
    size_of::<Span>()
        <= size_of::<u32>()
            + size_of::<u64>()
            + size_of::<VoterSet<AuthorityId>>()
            + size_of::<bool>()
            + align_of::<Span>(),
    "a span is its fields with at most one alignment of padding",
);

impl Sets {
    /// The set id and voters that finalize block `number`, where derived.
    fn at(&self, number: u32, head: u32) -> Option<(u64, &VoterSet<AuthorityId>)> {
        if number < self.first || number > head {
            return None;
        }
        let after = self.spans.partition_point(|span| span.first <= number);
        let span = self.spans.get(after.checked_sub(1)?)?;
        Some((span.set_id, &span.voters))
    }

    /// Each set a signalled change ended, with the last block it finalizes, as GRANDPA's
    /// `AuthoritySetChanges` records `(set id, last block)`; a hard fork's adoption is none.
    pub(crate) fn changes(&self) -> impl Iterator<Item = (u64, u32)> {
        self.spans
            .array_windows::<2>()
            .filter(|[_, next]| next.enacted)
            .map(|[span, next]| (span.set_id, next.first - 1))
    }
}

/// The result of settling received proofs. Required transition proofs are retried separately.
#[derive(Debug, PartialEq, Eq)]
pub enum Settlement {
    /// Ancestry is settled down to this block.
    Settled(u32),
    /// A justification is required at this block.
    JustificationRequired(u32),
    /// The received justification at this block is invalid.
    InvalidJustification(u32),
}

enum Derived {
    Complete { sets: Arc<Sets>, kept: Vec<Proved> },
    Required { number: u32, kept: Vec<Proved>, changes: Vec<(u64, u32)> },
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backfill methods of the store live beside the ancestry they record"
)]
impl Store {
    /// The lowest block whose justification backfill has settled below the warp target, the
    /// warp target itself until the first settles; none without a warp target.
    pub fn justified(&self) -> Result<Option<u32>, StoreError> {
        let published = self.core.published.load();
        crate::store::metadata_row(published.metadata()?, crate::store::JUSTIFIED)
    }

    /// The lowest block whose kept row is settled: the settled block, or the lowest kept block once
    /// backfill has kept every block of a history window starting above genesis and settled each
    /// justification a set derives over, since no set derives below the justification floor there,
    /// so their justifications stay unavailable and their rows retire as settled ones do.
    pub fn settled_from(&self) -> Result<Option<u32>, StoreError> {
        let published = self.core.published.load_full();
        let metadata = published.metadata()?;
        let justified = crate::store::metadata_row(metadata, crate::store::JUSTIFIED)?;
        let (Some(justified), Some(lowest)) = (justified, published.published.lowest) else {
            return Ok(justified);
        };
        let start = published.published.window(self).start;
        // reason: the live window bounds authority derivation independently of kept ancestry.
        let derived = 0 < start
            && lowest <= start
            && crate::store::metadata_row(metadata, crate::store::JUSTIFICATION_FLOOR)?
                .is_none_or(|floor| justified <= floor);
        Ok(Some(if derived { lowest.min(justified) } else { justified }))
    }

    /// The lowest block whose justification backfill can settle from the authenticated warp fold,
    /// recorded by state import and lowered as ancestry reaches an earlier hard fork or genesis.
    pub fn justification_floor(&self) -> Result<Option<u32>, StoreError> {
        let published = self.core.published.load();
        crate::store::metadata_row(published.metadata()?, crate::store::JUSTIFICATION_FLOOR)
    }

    /// Settles authenticated ancestry down to `below`. Only received proofs need hash/header
    /// pairs; absent ordinary proofs remain unavailable. `below == justified` records a required
    /// proof without moving the descending settlement frontier.
    pub fn settle_justifications(
        &self,
        below: u32,
        blocks: &[(H256, Option<sp_runtime::Justifications>)],
    ) -> Result<Settlement, StoreError> {
        let published = self.core.published.load_full();
        let recorded = published.metadata()?;
        let Some(top) = crate::store::metadata_row(recorded, crate::store::JUSTIFIED)? else {
            return Err(StoreError::MissingWarpTarget);
        };
        let Some(floor) = crate::store::metadata_row(recorded, crate::store::JUSTIFICATION_FLOOR)?
        else {
            return Err(StoreError::MissingAuthoritySet);
        };
        let Some(lowest) = published.published.lowest else {
            return Err(StoreError::MissingAncestry);
        };
        drop(published);
        if below < floor.max(lowest) || below > top {
            return Err(StoreError::InvalidRange);
        }
        let received = self.received_proofs(blocks)?;
        let derived = self.derive_sets(&received)?;
        let (sets, mut kept) = match derived {
            Derived::Complete { sets, kept } => (sets, kept),
            Derived::Required { number, kept, changes } => {
                crate::close::gap::justifications(self, &kept, |write, _, _, _, _| {
                    crate::finality::record_changes(write, changes)
                })?;
                return Ok(Settlement::JustificationRequired(number));
            }
        };
        let required: std::collections::BTreeSet<_> =
            kept.iter().map(|proved| proved.header.number).collect();
        let mut ordinary = Vec::new();
        for (number, (hash, proof)) in received {
            if required.contains(&number) {
                continue;
            }
            let row = crate::finality::read_at(self, number, Some(&hash))?;
            let Some(crate::finality::Row { header, proof: _, encoded: _ }) = row else {
                return Err(StoreError::MissingHeader { block: number });
            };
            ordinary.push(Proved { hash, header, proof: Vec::from(proof) });
        }
        let Some((head, _)) = self.head() else { return Err(StoreError::MissingHead) };
        let verified: Vec<_> = ordinary
            .into_iter()
            .filter_map(|proof| judged(&sets, head, proof, *self.hasher()))
            .collect();
        if let Some((_, proved)) = verified.iter().find(|(valid, _)| !valid) {
            return Ok(Settlement::InvalidJustification(proved.header.number));
        }
        kept.extend(verified.into_iter().map(|(_, proof)| proof));
        crate::close::gap::justifications(self, &kept, |write, _, _, _, metadata| {
            crate::store::write_metadata(metadata, crate::store::JUSTIFIED, Some(below))?;
            crate::finality::record_changes(write, sets.changes())
        })?;
        self.sets.store(Some(sets));
        self.progress.notify();
        Ok(Settlement::Settled(below))
    }

    /// The GRANDPA proofs of `blocks`, by the number of the authenticated header each names.
    fn received_proofs<'blocks>(
        &self,
        blocks: &'blocks [(H256, Option<sp_runtime::Justifications>)],
    ) -> Result<std::collections::BTreeMap<u32, (H256, &'blocks [u8])>, StoreError> {
        let mut received = std::collections::BTreeMap::new();
        let read = self.core.db.begin_read()?;
        let numbers = read.open_table(KEY_LOOKUP)?;
        for (hash, proofs) in blocks {
            if let Some(proof) = proofs.as_ref().and_then(|proofs| proofs.get(GRANDPA_ENGINE_ID)) {
                let Some(row) = numbers.get(hash.0)? else { return Err(StoreError::InvalidProof) };
                let number = row.value();
                let _ = received.insert(number, (*hash, proof.as_slice()));
            }
        }
        drop((numbers, read));
        Ok(received)
    }

    pub(crate) fn finality_validated_from(
        &self,
        published: &crate::store::Committed,
        floor: u32,
    ) -> Result<Option<u32>, StoreError> {
        self.finality_result_from(published, floor).map(|(through, _)| through)
    }

    pub(crate) fn finality_result_from(
        &self,
        published: &crate::store::Committed,
        floor: u32,
    ) -> Result<(Option<u32>, Option<Arc<Sets>>), StoreError> {
        let read = &published.read;
        let first = self.chain().first_hard_fork().1;
        if floor > first
            || crate::store::metadata_row(
                &read.open_table(crate::store::METADATA)?,
                crate::store::LOWEST,
            )?
            .is_none_or(|lowest| lowest > first)
        {
            return Ok((None, None));
        }
        match self.derive_sets_from(&std::collections::BTreeMap::new(), published, floor)? {
            Derived::Complete { sets, kept: _ } => {
                Ok((crate::store::resume(read)?.committed.map(|head| head.number()), Some(sets)))
            }
            Derived::Required { number, kept: _, changes: _ } => {
                Ok((number.checked_sub(1).filter(|number| *number >= first), None))
            }
        }
    }

    /// The authority set changes the store verified itself (`AUTHORITY_SET_CHANGES`), each
    /// `(set id, last block it finalizes)` as GRANDPA's set-change list records them, in
    /// ascending order.
    // plainstyle-allow(accessor-prefix): `set` is the authority set the changes belong to, not a setter, and callers in other crates spell the name.
    pub fn set_changes(&self) -> Result<Vec<(u64, u32)>, StoreError> {
        let read = self.core.db.begin_read()?;
        let table = read.open_table(crate::finality::AUTHORITY_SET_CHANGES)?;
        let mut changes = Vec::new();
        for row in table.iter()? {
            let (set_id, block) = row?;
            changes.push((set_id.value(), block.value()));
        }
        Ok(changes)
    }

    fn derive_sets(
        &self,
        received: &std::collections::BTreeMap<u32, (H256, &[u8])>,
    ) -> Result<Derived, StoreError> {
        let _files_guard = self.core.files.read();
        let published = self.core.published.load_full();
        let floor = published.published.window(self).start;
        self.derive_sets_from(received, &published, floor)
    }

    /// The head, the first block of the hard fork span that holds the lowest kept block, and the
    /// index of that fork in the chain's list.
    fn derivation_bounds(
        &self,
        read: &redb::ReadTransaction,
        floor: u32,
    ) -> Result<(u32, u32, usize), StoreError> {
        let Some(last) = crate::store::resume(read)?.committed.map(|head| head.number()) else {
            return Err(StoreError::MissingHead);
        };
        let Some(lowest) = crate::store::metadata_row(
            &read.open_table(crate::store::METADATA)?,
            crate::store::LOWEST,
        )?
        else {
            return Err(StoreError::MissingAncestry);
        };
        let lowest = lowest.max(floor);
        let forks = self.chain().extension().hard_forks();
        let Some(recorded) = crate::store::metadata_row(
            &read.open_table(crate::store::METADATA)?,
            crate::store::JUSTIFICATION_FLOOR,
        )?
        else {
            return Err(StoreError::MissingAuthoritySet);
        };
        let from = recorded.max(lowest);
        let at = forks.partition_point(|fork| fork.block.1 <= from).max(1) - 1;
        // reason: the chain always lists a hard fork at its genesis, so the list is never empty.
        let fork_list = forks.get(at..).expect("the hard fork list reaches its first fork");
        let first = fork_list.first().expect("the hard fork list is never empty").block.1;
        if first < lowest {
            return Err(StoreError::MissingAncestry);
        }
        Ok((last, first, at))
    }

    /// The derived sets kept from an earlier derivation, where they still hold at `last`.
    fn cached_sets(
        &self,
        first: u32,
        signal: Option<&(u32, [u8; size_of::<H256>()])>,
        fork: usize,
        last: u32,
    ) -> Option<Arc<Sets>> {
        self.sets
            .load()
            .as_ref()
            .filter(|sets| holds_at(sets, first, signal, fork, last))
            .map(Arc::clone)
    }

    /// The header and stored proof of event block `number`, at or below `last`: the genesis
    /// header for block zero, otherwise the row `tables` hold.
    fn event_header(
        &self,
        tables: crate::finality::HeaderTables<'_>,
        number: u32,
        last: u32,
    ) -> Result<Option<crate::finality::Row>, StoreError> {
        if number == 0 {
            return Ok(Some(crate::finality::Row {
                header: self.chain().genesis().clone(),
                proof: None,
                encoded: Vec::new(),
            }));
        }
        crate::finality::header(self, tables, number, Some(last))
    }

    fn derive_sets_from(
        &self,
        received: &std::collections::BTreeMap<u32, (H256, &[u8])>,
        published: &crate::store::Committed,
        floor: u32,
    ) -> Result<Derived, StoreError> {
        let read = &published.read;
        let (last, first, at) = self.derivation_bounds(read, floor)?;
        let forks = self.chain().extension().hard_forks();
        // reason: `derivation_bounds` found the fork at `at` in this list.
        let fork_list = forks.get(at..).expect("the hard fork list reaches its first fork");
        let signals = read.open_table(crate::finality::SIGNALS)?;
        let signal = signals
            .range((first, [0; size_of::<H256>()])..=(last, [u8::MAX; size_of::<H256>()]))?
            .next_back()
            .transpose()?
            .map(|(key, _)| key.value());
        let fork = forks.partition_point(|fork| fork.block.1 <= last);
        if let Some(sets) = self.cached_sets(first, signal.as_ref(), fork, last) {
            return Ok(Derived::Complete { sets, kept: Vec::new() });
        }
        let mut fold = crate::finality::AuthoritySet::with_checkpoint(
            fork_list,
            self.chain().checkpoint().as_ref(),
        )?
        .with_hasher(*self.hasher());
        let (events, until) = crate::finality::signal_events(&signals, first, last, fork_list)?;
        drop(signals);
        let mut spans =
            vec![Span { first, set_id: fold.set_id(), voters: fold.voters(), enacted: false }];
        let mut kept = Vec::new();
        let blocks = read.open_table(crate::block::BLOCKS)?;
        let tables =
            crate::finality::HeaderTables { blocks: &blocks, published: &published.published };
        for number in events {
            crate::probe::count(crate::probe::Site::FinalityPointRead, 1);
            let row = self.event_header(tables, number, last)?;
            let Some(crate::finality::Row { header, proof: stored, encoded: _ }) = row else {
                return Err(StoreError::MissingHeader { block: number });
            };
            let hash = header.hash();
            let supplied = received
                .get(&number)
                .filter(|(expected, _)| *expected == hash)
                .map(|(_, proof)| *proof);
            let proof = stored.as_deref().or(supplied);
            let before = fold.verifying(number);
            let before_voters = fold.verifying_voters(number);
            if !fold.settle(&header, proof)? {
                let sets = Sets { first, signal, fork, until, spans };
                return Ok(Derived::Required { number, kept, changes: sets.changes().collect() });
            }
            let enacted = fold.set_id() != before;
            if (enacted || self.chain().checkpoint() == Some((hash, number)))
                && stored.is_none()
                && let Some(received_proof) = supplied
            {
                kept.push(Proved {
                    hash,
                    header: header.clone(),
                    proof: Vec::from(received_proof),
                });
            }
            let fork_start =
                number != first && fork_list.iter().any(|hard_fork| hard_fork.block.1 == number);
            push_spans(
                &mut spans,
                &fold,
                number,
                before,
                before_voters,
                Starts { fork: fork_start, enacted },
            )?;
        }
        let sets = Arc::new(Sets { first, signal, fork, until, spans });
        Ok(Derived::Complete { sets, kept })
    }
}

/// Where spans begin at a block.
#[derive(Debug, Clone, Copy)]
struct Starts {
    /// A hard fork starts at the block.
    fork: bool,
    /// The block enacts a set change, so a span begins after it.
    enacted: bool,
}

/// Adds the spans that begin at block `number`, which set `set_id` of `voters` verified: one
/// where a hard fork starts, one after an enactment.
fn push_spans(
    spans: &mut Vec<Span>,
    fold: &crate::finality::AuthoritySet,
    number: u32,
    set_id: u64,
    voters: VoterSet<AuthorityId>,
    starts: Starts,
) -> Result<(), StoreError> {
    let Starts { fork: fork_start, enacted } = starts;
    if fork_start {
        spans.push(Span { first: number, set_id, voters, enacted: false });
    }
    if enacted {
        let Some(next) = number.checked_add(1) else {
            return Err(StoreError::BlockNumberOverflow);
        };
        spans.push(Span {
            first: next,
            set_id: fold.set_id(),
            voters: fold.voters(),
            enacted: true,
        });
    }
    Ok(())
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backfill methods of the store live beside the ancestry they record"
)]
impl Store {
    /// May wait for an entire head closing/drain operation on `self.closing.lock()`, then holds
    /// that slot through this range's file writes and recording. No finite wall-time bound exists
    /// if I/O stalls; network fetch continues only until its two-range capacity fills.
    fn record_ancestors(&self, origin: &Header, ancestors: &[Ancestor]) -> Result<(), StoreError> {
        let blocks_per_file = self.chain().blocks_per_file();
        if ancestors.is_empty() {
            return Ok(());
        }
        let _batch_guard = self.timer(|metrics| &metrics.gap);
        let _closing_guard = self.closing.lock();
        let ordered: Vec<_> = ancestors.iter().rev().collect();
        let read = self.core.db.begin_read()?;
        let committed = crate::store::resume(&read)?.committed.map(|head| head.number());
        let table = read.open_table(crate::block::BLOCKS)?;
        let files = read.open_table(crate::store::FILES)?;
        let mut written = Vec::new();
        let mut last = origin.number.saturating_sub(1);
        for group in ordered.chunk_by(|left, right| {
            left.header.number / blocks_per_file == right.header.number / blocks_per_file
        }) {
            // reason: chunk_by emits only nonempty slices.
            let first =
                group.first().expect("chunk_by yields nonempty ancestor groups").header.number;
            let ceiling = first / blocks_per_file * blocks_per_file + blocks_per_file - 1;
            let (end, rows) = self.write_block_rows(&files, &table, group, committed, ceiling)?;
            written.push(rows);
            last = last.max(end);
            written.extend(self.write_body_rows(&files, group, ceiling)?);
        }
        // reason: the empty range returned at the top, so ordered holds an ancestor.
        let first = ordered.first().expect("a nonempty range has a first ancestor").header.number;
        let revisions = crate::close::Revisions::capture(&table, first..=last, committed)?;
        drop((table, files, read));
        let recorded = crate::close::gap::record(
            self,
            written,
            Some(&revisions),
            None,
            |transaction, next, file_rows, rows, metadata, _| {
                if metadata.get(crate::store::LOWEST)?.map(|row| row.value()) != Some(origin.number)
                {
                    return Err(StoreError::AncestryMismatch);
                }
                let mut numbers = transaction.open_table(KEY_LOOKUP)?;
                let mut occurrences = transaction.open_table(crate::ethereum::OCCURRENCES)?;
                for ancestor in ancestors {
                    crate::ethereum::record(&mut occurrences, &ancestor.header, None)?;
                    let _ = numbers.insert(ancestor.hash.0, ancestor.header.number)?;
                    crate::finality::record_signals(transaction, &ancestor.header)?;
                }
                revisions.remove(
                    file_rows,
                    rows,
                    first..=last,
                    &mut transaction.open_table(crate::block::BODIES)?,
                )?;
                let (head, start) = self.floor_inputs(transaction, next, origin.number)?;
                let floor = advanced_justification_floor(
                    self,
                    crate::store::metadata_row(&*metadata, crate::store::JUSTIFICATION_FLOOR)?,
                    Some(first),
                    start,
                    head,
                );
                crate::store::lowered(metadata, first, floor)
            },
        )?;
        if !recorded {
            return Err(StoreError::AncestryMismatch);
        }
        self.sets.store(None);
        self.progress.notify();
        Ok(())
    }

    fn record_body_repair(&self, ancestors: &[Ancestor]) -> Result<(), StoreError> {
        let _closing_guard = self.closing.lock();
        let Window { start: _, bodies: floor, head: Some(_) } = self.window() else {
            return Err(StoreError::MissingHead);
        };
        let ordered: Vec<_> =
            ancestors.iter().rev().filter(|ancestor| ancestor.header.number >= floor).collect();
        let Some(first) = ordered.first() else { return Ok(()) };
        let per_file = self.chain().blocks_per_file();
        let ceiling = (first.header.number / per_file * per_file).saturating_add(per_file - 1);
        let read = self.core.db.begin_read()?;
        let files = read.open_table(crate::store::FILES)?;
        let written = self.write_body_rows(&files, &ordered, ceiling)?;
        drop((files, read));
        if !crate::close::gap::record(self, written, None, None, |_, _, _, _, _, _| Ok(()))? {
            return Err(StoreError::AncestryMismatch);
        }
        self.progress.notify();
        Ok(())
    }

    /// The finalized head and the first kept block the justification floor advances against.
    fn floor_inputs(
        &self,
        transaction: &redb::WriteTransaction,
        next: &crate::store::Published,
        origin: u32,
    ) -> Result<(u32, u32), StoreError> {
        // reason: finality commits beside the closing slot, so the floor follows the
        // finalized head this transaction holds.
        let current = super::heads(&transaction.open_table(crate::store::RESUME)?)?
            .final_head()
            .as_ref()
            .map(crate::store::FinalHead::number);
        let head = match current {
            Some(head) => head,
            None => origin,
        };
        let start = match crate::prune::window(self, next) {
            Some(window) => *window.start(),
            None => 0,
        };
        Ok((head, start))
    }

    /// Writes the block rows of one file's ancestors, merged with the files they touch, and
    /// returns the last block the written range covers.
    fn write_block_rows(
        &self,
        files: &redb::ReadOnlyTable<(Kind, u32), crate::file::Record>,
        table: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        group: &[&Ancestor],
        committed: Option<u32>,
        ceiling: u32,
    ) -> Result<(u32, crate::close::Replacement), StoreError> {
        // reason: chunk_by emits only nonempty slices.
        let first = group.first().expect("chunk_by yields nonempty ancestor groups").header.number;
        let end = group.last().expect("chunk_by yields nonempty ancestor groups").header.number;
        let mut rows = Vec::new();
        let mut maximum = 0;
        for Ancestor { hash: _, header, body: _ } in group.iter().copied() {
            let encoded = header.encode();
            let previous = crate::block::at(table, header.number, committed)?;
            let proof = previous.as_ref().and_then(|(_, row)| row.value().proofs);
            let bytes = encoded.len() + proof.iter().map(|bytes| bytes.len()).sum::<usize>() + 64;
            rows.push(crate::file::raw::block(header.number, &encoded, proof, bytes)?);
            maximum = maximum.max(bytes);
        }
        let kind = Kind::Chain(Chain::Block);
        let (end, pins, maximum) = self.adjacent(files, &kind, first, end, maximum, ceiling)?;
        let written =
            crate::close::gap::write_rows(self, &self.core.directory, kind, first..=end, || {
                Ok(crate::close::block::merge(
                    rows.iter().cloned().map(Ok),
                    &pins,
                    first..=end,
                    maximum,
                ))
            })?;
        Ok((end, written))
    }

    /// Writes the body rows of one file's ancestors, one write per run of consecutive blocks.
    fn write_body_rows(
        &self,
        files: &redb::ReadOnlyTable<(Kind, u32), crate::file::Record>,
        group: &[&Ancestor],
        ceiling: u32,
    ) -> Result<Vec<crate::close::Replacement>, StoreError> {
        let bodies: Vec<_> = group
            .iter()
            .copied()
            .filter_map(|ancestor| {
                ancestor
                    .body
                    .as_ref()
                    .map(|(version, extrinsics)| (ancestor.header.number, *version, extrinsics))
            })
            .collect();
        let mut written = Vec::new();
        for body_group in bodies.chunk_by(|left, right| left.0 + 1 == right.0) {
            // reason: chunk_by emits only nonempty slices.
            let body_first = body_group.first().expect("chunk_by yields nonempty body groups").0;
            let body_last = body_group.last().expect("chunk_by yields nonempty body groups").0;
            // reason: a body row is its key, its tag, its count and its extrinsics.
            let row_maximum = body_group
                .iter()
                .map(|(_, _, body)| body.iter().map(Vec::len).sum::<usize>() + 16)
                .fold(16, usize::max);
            let body_kind = Kind::Storage(Storage::Changes(Entry::Extrinsics));
            let (body_end, body_pins, allowance) =
                self.adjacent(files, &body_kind, body_first, body_last, row_maximum, ceiling)?;
            written.push(crate::close::gap::write_rows(
                self,
                &self.core.directory,
                body_kind,
                body_first..=body_end,
                || {
                    let source = body_group.iter().map(move |&(number, version, body)| {
                        body_row(number, version, body, row_maximum)
                    });
                    Ok(crate::close::block::merge(
                        source,
                        &body_pins,
                        body_first..=body_end,
                        allowance,
                    ))
                },
            )?);
        }
        Ok(written)
    }

    fn adjacent(
        &self,
        files: &redb::ReadOnlyTable<(Kind, u32), crate::file::Record>,
        kind: &Kind,
        first: u32,
        end: u32,
        mut maximum: usize,
        ceiling: u32,
    ) -> Result<(u32, Pins, usize), StoreError> {
        let genesis = self.chain().genesis_hash();
        let mut covered = first..=end;
        let mut pins = Vec::new();
        let rows = files.range((kind.clone(), first)..=(kind.clone(), ceiling))?;
        for row in rows {
            let (key, record) = row?;
            let record = record.value();
            if !crate::availability::merge_adjacent(&record.range.blocks(), &mut covered) {
                break;
            }
            let from = key.value().1;
            let pin = crate::pin::open_row(&self.core, &genesis, kind, from, &record)?;
            let (bounds, bytes) = pin.row_bounds(None)?;
            let wide = usize::try_from(bounds.chronological);
            let Ok(wide) = wide else { return Err(StoreError::SizeOverflow) };
            let Some(chronological) = wide
                .checked_add(bounds.maximum)
                .and_then(|width| width.checked_add(size_of::<crate::file::Row>()))
            else {
                return Err(StoreError::SizeOverflow);
            };
            maximum = maximum.max(bytes).max(bounds.page).max(chronological);
            pins.push((from, pin));
        }
        Ok((*covered.end(), pins, maximum))
    }
}

/// Whether `sets` came from this source and still hold at `last`.
fn holds_at(
    sets: &Sets,
    first: u32,
    signal: Option<&(u32, [u8; size_of::<H256>()])>,
    fork: usize,
    last: u32,
) -> bool {
    let same_source = sets.first == first && sets.signal.as_ref() == signal && sets.fork == fork;
    same_source && sets.until.is_none_or(|until| last < until)
}

/// The proof of a block and whether its justification finalizes it under the set that finalizes
/// the block, or none where no derived set does.
fn judged(
    sets: &Sets,
    head: u32,
    block: Proved,
    hasher: crate::SeedableRandomState,
) -> Option<(bool, Proved)> {
    let Proved { hash, header, proof } = block;
    let (set_id, voters) = sets.at(header.number, head)?;
    let valid = GrandpaJustification::<Header>::decode_all(&mut proof.as_slice()).is_ok_and(
        |justification| {
            crate::finality::finalizes(
                &justification,
                &(hash, header.number),
                set_id,
                voters,
                hasher,
            )
            .is_ok()
        },
    );
    Some((valid, Proved { hash, header, proof }))
}

/// The body row of block `number`: its extrinsic count, then the extrinsics.
fn body_row(
    number: u32,
    version: StateVersion,
    body: &[Vec<u8>],
    maximum: usize,
) -> Result<crate::file::raw::Row, StoreError> {
    let Ok(count) = u32::try_from(body.len()) else {
        return Err(StoreError::TooManyExtrinsics);
    };
    let count = Compact(count).encode();
    let parts: Vec<_> =
        core::iter::once(count.as_slice()).chain(body.iter().map(Vec::as_slice)).collect();
    crate::file::raw::body(number, version, &parts, maximum)
}

/// The pinned files of a run of blocks, each with the block it starts at.
type Pins = Vec<(u32, crate::pin::Pin<'static>)>;

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::sync::Arc;

    use parity_scale_codec::{DecodeAll as _, Encode as _};
    use redb::{ReadableDatabase as _, ReadableTableMetadata as _};
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
    use shukuzo_core::block::Block;
    use sp_consensus_grandpa::GrandpaJustification;
    use sp_runtime::traits::BlakeTwo256;
    use sp_storage::{StateVersion, well_known_keys::CODE};
    use sp_trie::{LayoutV1, TrieConfiguration as _};

    use crate::Store;
    use crate::chain::tests::sdk_forks;
    use crate::finality::WarpSyncFragment;
    use crate::store::Durability;
    use crate::store::tests::Signed;

    #[test]
    fn ancestor_verification_counts_block_collections() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut headers = chain.headers.clone();
        for _ in 0..4 {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
        }
        let origin = headers.pop().unwrap();
        headers.reverse();
        let blocks = headers.iter().cloned().map(|header| (header, Vec::new())).collect::<Vec<_>>();
        let sizes = [
            blocks.len() * size_of::<(sp_core::H256, shukuzo_core::block::Header, Vec<Vec<u8>>)>(),
            blocks.len() * size_of::<crate::store::gap::Ancestor>(),
        ];
        assert_ne!(sizes[0], sizes[1]);
        let (checked, allocations) = crate::tests::allocations_of_each(sizes, || {
            store.checked_ancestors(&origin, blocks.into_iter()).unwrap()
        });
        writeln!(
            std::io::stdout().lock(),
            "ancestor_verification blocks={} collection_bytes={sizes:?} allocations={allocations:?}",
            checked.len()
        )
        .unwrap();
        assert_eq!(allocations, [0, 1]);
        assert_eq!(checked.len(), headers.len());
        for (ancestor, expected) in checked.iter().zip(&headers) {
            assert_eq!(&ancestor.header, expected);
            assert_eq!(ancestor.hash, expected.hash());
            let (matched, body) = ancestor.body.as_ref().unwrap();
            assert_eq!(*matched, StateVersion::V0);
            assert_eq!(body, &Vec::<Vec<u8>>::new(), "ancestor {:?}", ancestor.hash);
        }
    }

    #[test]
    fn ancestor_layout_is_the_lowest_matching_one_at_any_batch_edge() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let short = vec![vec![7u8; 8].encode()];
        let long = vec![vec![7u8; 64].encode()];
        let parent = chain.headers.last().unwrap();
        let mut low = shukuzo_test_support::history::child(parent, parent.state_root);
        low.extrinsics_root = LayoutV1::<BlakeTwo256>::ordered_trie_root(&long);
        let mut high = shukuzo_test_support::history::child(&low, low.state_root);
        high.extrinsics_root = LayoutV1::<BlakeTwo256>::ordered_trie_root(&short);
        let origin = shukuzo_test_support::history::child(&high, high.state_root);
        let tags = |lowest: &shukuzo_core::block::Header,
                    blocks: Vec<(shukuzo_core::block::Header, Vec<Vec<u8>>)>| {
            let checked = store.checked_ancestors(lowest, blocks.into_iter()).unwrap();
            checked.into_iter().map(|ancestor| ancestor.body.unwrap().0).collect::<Vec<_>>()
        };
        assert_eq!(
            tags(&origin, vec![(high.clone(), short.clone()), (low.clone(), long.clone())]),
            [StateVersion::V0, StateVersion::V1],
            "a short body above a version 1 body keeps version 0"
        );
        assert_eq!(tags(&origin, vec![(high.clone(), short)]), [StateVersion::V0]);
        assert_eq!(tags(&high, vec![(low, long)]), [StateVersion::V1]);
    }

    /// A short body under a runtime whose extrinsics root is in layout 1 is kept under layout 0,
    /// and closes to one row through the history cursor's commit, the SDK client's import and
    /// backfill.
    #[test]
    fn a_short_body_closes_alike_on_every_path() {
        let code = shukuzo_test_support::runtime::metadata_code(
            1,
            2,
            shukuzo_test_support::runtime::empty_metadata(),
        );
        let chain = Signed::bootstrapped(vec![(None, vec![(CODE.to_vec(), Some(code))])]);
        let root = chain.headers[0].clone();
        let extrinsic = vec![7_u8; 8].encode();
        let body = vec![sp_runtime::OpaqueExtrinsic::from_bytes(&extrinsic).unwrap()];
        let mut block = shukuzo_test_support::history::child(&root, root.state_root);
        block.extrinsics_root = LayoutV1::<BlakeTwo256>::ordered_trie_root([&extrinsic]);
        let top = shukuzo_test_support::history::child(&block, block.state_root);
        let closed = |store: &Store| {
            let published = store.core.published.load();
            let (_, record) = published
                .published
                .catalogue
                .iter()
                .find(|((kind, _), record)| {
                    matches!(
                        kind,
                        crate::file::Kind::Storage(crate::file::Storage::Changes(
                            shukuzo_core::merkle::Entry::Extrinsics
                        ))
                    ) && record.record().range.blocks().contains(&block.number)
                })
                .unwrap();
            let file = store.core.directory.join(record.record().file.name());
            let (_, _, rows) = crate::close::tests::native(&std::fs::read(file).unwrap());
            rows.into_iter().find(|row| row.block == block.number).unwrap().payload().to_vec()
        };

        let committing = shukuzo_test_utils::directory::scratch();
        let committed = chain.open(committing.path(), None);
        let (_, runtime) = committed.state().unwrap().execution_version().unwrap();
        assert_eq!(runtime, StateVersion::V1);
        for (header, body) in
            [(&block, body.encode()), (&top, shukuzo_test_support::history::empty_body())]
        {
            let finalized = committed
                .authority_set()
                .advance(core::slice::from_ref(header), Some(&chain.justify(header)))
                .unwrap()
                .unwrap();
            let (main, children) = (Vec::new(), Vec::new());
            crate::testing::commit(&committed, header.clone(), main, children, body, &finalized)
                .unwrap();
            committed.close_all().unwrap();
        }

        let importing = shukuzo_test_utils::directory::scratch();
        let imported = chain.open(importing.path(), None);
        for (header, body) in [(&block, body), (&top, Vec::new())] {
            crate::store::tests::import(&imported, header, Vec::new(), body, NewBlockState::Best)
                .unwrap();
        }
        {
            let _import = imported.import_lock().write();
            let blocks = [&block, &top];
            crate::store::tests::finalize(&imported, &blocks, chain.justify(&top), Vec::new())
                .unwrap();
        }
        imported.close_all().unwrap();

        let backfilling = shukuzo_test_utils::directory::scratch();
        let backfilled = crate::store::tests::open(
            backfilling.path(),
            &sdk_forks(chain.chain().extension().hard_forks()),
        );
        let fragment = |header: &shukuzo_core::block::Header| WarpSyncFragment {
            header: header.clone(),
            justification: GrandpaJustification::<shukuzo_core::block::Header>::decode_all(
                &mut chain.justify(header).as_slice(),
            )
            .unwrap(),
        };
        backfilled.warp(&[fragment(&root), fragment(&top)]).unwrap();
        let mut operation = backfilled.begin_operation().unwrap();
        let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
        operation
            .set_block_data(top.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        backfilled.commit_operation(operation).unwrap();
        let mut ancestry = backfilled.ancestry(root.number).unwrap();
        ancestry.push(vec![(block.clone(), vec![extrinsic]), (root, Vec::new())]).unwrap();
        let _ = ancestry.record().unwrap();

        let row = closed(&committed);
        assert_eq!(row[0], 1, "the body is kept under layout 0");
        assert_eq!(closed(&imported), row);
        assert_eq!(closed(&backfilled), row);
    }

    #[test]
    fn ancestry_pruning_completes_the_retained_authenticated_range() {
        for (received, first, lowest) in [(2, 3, 3), (5, 3, 3), (5, 5, 5), (0, 6, 5)] {
            let chain = Signed::bootstrapped(vec![(
                None,
                vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
            )]);
            let mut headers = vec![chain.headers[0].clone()];
            while headers.len() <= 5 {
                let parent = headers.last().unwrap();
                headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
            }
            let floor = headers[0].number;
            let first = floor + first;
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open(
                directory.path(),
                &sdk_forks(chain.chain().extension().hard_forks()),
            );
            let fragment = |header: &shukuzo_core::block::Header| WarpSyncFragment {
                header: header.clone(),
                justification: GrandpaJustification::<shukuzo_core::block::Header>::decode_all(
                    &mut chain.justify(header).as_slice(),
                )
                .unwrap(),
            };
            store.warp(&[fragment(&headers[0]), fragment(&headers[5])]).unwrap();
            let mut operation = store.begin_operation().unwrap();
            let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
            operation
                .set_block_data(
                    headers[5].clone(),
                    Some(Vec::new()),
                    None,
                    None,
                    NewBlockState::Final,
                )
                .unwrap();
            store.commit_operation(operation).unwrap();
            let revision = store.revision();
            let mut ancestry = store.ancestry(floor).unwrap();
            ancestry
                .push(
                    headers[5 - received..5]
                        .iter()
                        .rev()
                        .map(|header| (header.clone(), Vec::new()))
                        .collect(),
                )
                .unwrap();
            assert_eq!(
                ancestry.next(floor).is_ok(),
                received == 5,
                "only the complete response reaches the bootstrap block before pruning"
            );
            ancestry.prune(first);
            ancestry.prune(first - 1);
            assert_eq!(ancestry.lowest(), &headers[lowest]);
            assert!(ancestry.next(floor).is_ok(), "a lower floor cannot undo completion");
            assert_eq!(store.revision(), revision);
            assert_eq!(store.lowest_block().unwrap(), Some(headers[5].clone()));
            assert_eq!(ancestry.record().unwrap(), headers[lowest]);
            assert_eq!(store.lowest_block().unwrap(), Some(headers[lowest].clone()));
            for (number, header) in headers.iter().enumerate().take(5).skip(1) {
                let retained = number >= lowest;
                assert_eq!(
                    sp_blockchain::HeaderBackend::header(&*store, header.hash()).unwrap(),
                    retained.then(|| header.clone()),
                );
                assert_eq!(
                    sp_blockchain::Backend::body(&*store, header.hash()).unwrap(),
                    retained.then(Vec::new),
                );
            }
            if lowest == 5 {
                assert_eq!(store.revision(), revision, "an obsolete range records nothing");
            }
        }
    }

    /// A delayed change across proofless gaps reads only signals, enactments, forks and proofs.
    #[test]
    fn sparse_backfill_requires_enactment_proof_and_reads_no_empty_headers() {
        use shukuzo_test_support::generated;
        use sp_core::Pair as _;
        let keys = [
            sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED),
            sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32]),
        ];
        let mut headers = vec![generated::genesis()];
        while headers.len() <= 1000 {
            let parent = headers.last().unwrap();
            let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
            if header.number == 2 {
                header.digest.push(sp_runtime::DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                        sp_consensus_grandpa::ScheduledChange {
                            next_authorities: vec![(keys[1].public(), 1)],
                            delay: 197,
                        },
                    )
                    .encode(),
                ));
            }
            headers.push(header);
        }
        let forks = [(0, 0, 0), (500, 1, 1)].map(|(number, set_id, key)| {
            sc_consensus_grandpa::AuthoritySetHardFork::<Block> {
                block: (headers[number].hash(), number as u32),
                set_id,
                authorities: vec![(keys[key].public(), 1)],
                last_finalized: None,
            }
        });
        let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
            "generated",
            [(CODE.to_vec(), generated::code())],
            &forks,
        ))
        .unwrap();
        let path = shukuzo_test_utils::directory::scratch();
        let open = || {
            let (chain, storage) = crate::chain::Request::new(
                &document,
                &shukuzo_test_support::runtime::executor(),
                core::num::NonZeroU32::new(32),
                None,
            )
            .unwrap();
            (
                Store::open(
                    path.path(),
                    chain,
                    None,
                    crate::Resources {
                        hasher: crate::SeedableRandomState::fixed(),
                        effects: crate::sync::testing::observed,
                        budgets: crate::Budgets { cache_bytes: 1 << 20 },
                    },
                    None,
                    &crate::testing::RANDOMNESS,
                )
                .unwrap(),
                storage,
            )
        };
        let (store, storage) = open();
        let proof = |number: usize, key: usize, set| {
            shukuzo_test_support::justification::justification(
                &headers[number],
                core::slice::from_ref(&keys[key]),
                1,
                set,
            )
        };
        store
            .warp(&[
                WarpSyncFragment { header: headers[500].clone(), justification: proof(500, 1, 1) },
                WarpSyncFragment {
                    header: headers[1000].clone(),
                    justification: proof(1000, 1, 1),
                },
            ])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(
                headers[1000].clone(),
                Some(Vec::new()),
                None,
                None,
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = crate::testing::record_ancestry(
            &store,
            headers[..1000].iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
        )
        .unwrap();
        {
            let write = store.core.db.begin_write().unwrap();
            let _ = write.open_table(crate::execution::EXECUTED).unwrap().insert(0, 1000).unwrap();
            store.commit_unfinalized(write).unwrap();
        }
        assert_eq!(store.history_trust().unwrap(), crate::execution::Trust::Fold { through: 198 });
        store.refresh_validated().unwrap();
        assert_eq!(
            store.validated().unwrap(),
            None,
            "executed history still waits for the enactment proof"
        );
        assert_eq!(
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::finality::SIGNALS)
                .unwrap()
                .len()
                .unwrap(),
            1
        );
        crate::probe::tests::clear(crate::probe::Site::FinalityPointRead);
        assert_eq!(
            store.settle_justifications(1, &[]).unwrap(),
            super::Settlement::JustificationRequired(199)
        );
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::FinalityPointRead), 3);
        let received = [199, 700].map(|number| {
            (
                headers[number].hash(),
                Some(sp_runtime::Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    proof(number, usize::from(number > 199), u64::from(number > 199)).encode(),
                ))),
            )
        });
        crate::probe::tests::clear(crate::probe::Site::FinalityPointRead);
        assert_eq!(
            store.settle_justifications(1, &received).unwrap(),
            super::Settlement::Settled(1)
        );
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::FinalityPointRead), 5);
        assert_eq!(store.set_changes().unwrap(), [(0, 199)]);
        store.refresh_validated().unwrap();
        assert_eq!(
            store.validated().unwrap(),
            Some(1000),
            "the proof releases the recorded prefix without execution"
        );

        drop(store);
        let (store, _) = open();
        crate::probe::tests::clear(crate::probe::Site::FinalityPointRead);
        let encoded_bytes = store.chain().genesis().encoded_size();
        let (validated, allocations) = crate::tests::allocations_of(encoded_bytes, || {
            crate::testing::finality_validated(&store).unwrap()
        });
        assert_eq!(validated, Some(1000));
        writeln!(
            std::io::stdout().lock(),
            "authority_fold genesis_header_bytes={encoded_bytes} matching_allocations={allocations}"
        )
        .unwrap();
        assert_eq!(allocations, 0, "the fold uses the known genesis header");
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::FinalityPointRead), 4);
        store.sets.store(None);
        let invalid = [(
            headers[199].hash(),
            Some(sp_runtime::Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                proof(199, 1, 1).encode(),
            ))),
        )];
        assert_ne!(
            store.settle_justifications(1, &invalid).unwrap(),
            super::Settlement::JustificationRequired(199),
            "a peer cannot replace a kept valid enactment proof"
        );
        assert_eq!(crate::testing::finality_validated(&store).unwrap(), Some(1000));
        let cached = store.sets.load().as_ref().unwrap().clone();
        let header =
            shukuzo_test_support::history::child(headers.last().unwrap(), headers[0].state_root);
        let next_proof = shukuzo_test_support::justification::justification(
            &header,
            core::slice::from_ref(&keys[1]),
            1,
            1,
        )
        .encode();
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(&header), Some(&next_proof))
            .unwrap()
            .unwrap();

        store
            .commit(
                crate::Materialized::received(
                    &store.state().unwrap(),
                    header.clone(),
                    Vec::new(),
                    Vec::new(),
                )
                .unwrap(),
                shukuzo_test_support::history::empty_body(),
                finalized.justification(),
            )
            .unwrap();
        crate::probe::tests::clear(crate::probe::Site::FinalityPointRead);
        assert_eq!(crate::testing::finality_validated(&store).unwrap(), Some(1001));
        assert_eq!(
            crate::probe::tests::counted(crate::probe::Site::FinalityPointRead),
            0,
            "an unchanged signal set reads no ancestry headers"
        );
        assert!(Arc::ptr_eq(&cached, store.sets.load().as_ref().unwrap()));

        let mut parent = header;
        for number in 1002..=1003 {
            let mut header = shukuzo_test_support::history::child(&parent, parent.state_root);
            if number == 1002 {
                header.digest.push(sp_runtime::DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                        sp_consensus_grandpa::ScheduledChange {
                            next_authorities: vec![(keys[1].public(), 1)],
                            delay: 1,
                        },
                    )
                    .encode(),
                ));
            }
            let proof = shukuzo_test_support::justification::justification(
                &header,
                core::slice::from_ref(&keys[1]),
                1,
                1,
            )
            .encode();
            let finalized = store
                .authority_set()
                .advance(core::slice::from_ref(&header), Some(&proof))
                .unwrap()
                .unwrap();
            store
                .commit(
                    crate::Materialized::received(
                        &store.state().unwrap(),
                        header.clone(),
                        Vec::new(),
                        Vec::new(),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    finalized.justification(),
                )
                .unwrap();
            assert_eq!(crate::testing::finality_validated(&store).unwrap(), Some(number));
            parent = header;
        }
        assert_eq!(
            store.sets.load().as_ref().unwrap().spans.last().unwrap().set_id,
            2,
            "the cache expires when a previously scheduled change enacts"
        );
    }

    #[test]
    fn sparse_backfill_voters_match_contiguous_finality_at_set_boundaries() {
        let (forks, states) = crate::finality::tests::history(4095);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(directory.path(), &forks);
        crate::finality::tests::bootstrap(&store, &states, 0);
        crate::finality::tests::append(&store, &states[1..]);
        let head = states.last().unwrap().header().number;
        let derived = store.derive_sets(&std::collections::BTreeMap::new()).unwrap();
        let super::Derived::Complete { sets, kept } = derived else {
            panic!("the committed chain has every required justification");
        };
        assert!(kept.is_empty());

        let mut contiguous = store.chain().authority_set();
        for finalized in &states {
            let number = finalized.header().number;
            let id = contiguous.verifying(number);
            let voters = contiguous.verifying_voters(number);
            assert_eq!(sets.at(number, head), Some((id, &voters)), "block {number}");
            contiguous.append(finalized).unwrap();
        }

        let recorded = store.set_changes().unwrap();
        assert_eq!(sets.changes().collect::<Vec<_>>(), recorded);
        assert_eq!(recorded, [(0, 4082), (7, 4094)]);
        assert_eq!(sets.at(4087, head).unwrap().0, 1);
        assert_eq!(sets.at(4088, head).unwrap().0, 7);
    }

    #[test]
    fn ancestor_bodies_take_the_lowest_layout() {
        let chain = Signed::bootstrapped(vec![(
            None,
            vec![(CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
        )]);
        let root = &chain.headers[0];
        let bytes = vec![7u8; 64].encode();
        let body = vec![bytes.clone()];
        let mut parent = shukuzo_test_support::history::child(root, root.state_root);
        let mut v0 = parent.clone();
        v0.extrinsics_root = sp_trie::LayoutV0::<BlakeTwo256>::ordered_trie_root([&bytes]);
        assert_eq!(crate::store::gap::version(&v0, &body).unwrap(), StateVersion::V0);
        parent.extrinsics_root = LayoutV1::<BlakeTwo256>::ordered_trie_root([&bytes]);
        let child = shukuzo_test_support::history::child(&parent, parent.state_root);
        let target = shukuzo_test_support::history::child(&child, child.state_root);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &sdk_forks(chain.chain().extension().hard_forks()),
        );
        let fragment = |header: &shukuzo_core::block::Header| WarpSyncFragment {
            header: header.clone(),
            justification: GrandpaJustification::<shukuzo_core::block::Header>::decode_all(
                &mut chain.justify(header).as_slice(),
            )
            .unwrap(),
        };
        store.warp(&[fragment(root), fragment(&target)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
        operation
            .set_block_data(target, Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let mut response = vec![
            (child.clone(), Vec::new()),
            (parent.clone(), body.clone()),
            (root.clone(), Vec::new()),
        ];
        response[1].1.clear();
        let writing = store.core.writing.lock();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let workers = rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap();
        let checked = workers.in_place_scope(|scope| {
            let importing = &store;
            scope.spawn(move |_| {
                send.send(crate::testing::record_ancestry(importing, response)).unwrap()
            });
            let checked = receive.recv_timeout(core::time::Duration::from_secs(5));
            drop(writing);
            checked
        });
        assert_eq!(
            checked.expect("body validation finishes while writing is held").unwrap_err().kind(),
            crate::ErrorKind::Source
        );
        let target = store.lowest_block().unwrap().unwrap();
        let mut pending = store.ancestry(root.number).unwrap();
        pending.push(vec![(child.clone(), Vec::new())]).unwrap();
        assert_eq!(pending.lowest(), &child);
        assert_eq!(
            store.lowest_block().unwrap().unwrap(),
            target,
            "an authenticated response is not published before its range is complete"
        );
        drop(pending);
        drop(store);
        let store = crate::store::tests::open(
            directory.path(),
            &sdk_forks(chain.chain().extension().hard_forks()),
        );
        assert_eq!(
            store.lowest_block().unwrap().unwrap(),
            target,
            "restart refetches only the unrecorded range"
        );
        let (store, _, _, _) = crate::store::tests::with_backend(store);
        let mut pending = store.ancestry(root.number).unwrap();
        pending.push(vec![(child.clone(), Vec::new())]).unwrap();
        pending.push(vec![(parent.clone(), body), (root.clone(), Vec::new())]).unwrap();
        let initial = std::fs::metadata(store.core.directory.join("paused.redb")).unwrap().len();
        let syncs = Arc::new(parking_lot::Mutex::new(([0_usize; 3], initial, 0_usize)));
        let observed = Arc::clone(&syncs);
        let directory = store.core.directory.clone();
        let observer: crate::sync::testing::Observer = Arc::new(move |file, path, _| {
            if path.starts_with(&directory) {
                let index = if file.metadata().unwrap().is_dir() {
                    0
                } else if path.extension() == Some(std::ffi::OsStr::new("redb")) {
                    1
                } else {
                    2
                };
                let mut observed = observed.lock();
                observed.0[index] += 1;
                if index == 1 {
                    let length = file.metadata().unwrap().len();
                    if length > observed.1 {
                        observed.2 += 1;
                    }
                    observed.1 = length;
                }
            }
        });
        let observing = crate::sync::testing::observe(&store.core.directory, observer);
        let recorded = pending.record();
        drop(observing);
        let _ = recorded.unwrap();
        let files: Vec<_> = store
            .core
            .published
            .load()
            .published
            .catalogue
            .iter()
            .filter(|((kind, _), record)| {
                record.record().range.blocks().contains(&parent.number)
                    && matches!(
                        kind,
                        crate::file::Kind::Chain(crate::file::Chain::Block)
                            | crate::file::Kind::Storage(crate::file::Storage::Changes(
                                shukuzo_core::merkle::Entry::Extrinsics
                            ))
                    )
            })
            .map(|(_, record)| record.record().file)
            .collect();
        let reported: u64 = files.iter().map(|file| file.bytes()).sum();
        let written: u64 = files
            .iter()
            .map(|file| std::fs::metadata(store.core.directory.join(file.name())).unwrap().len())
            .sum();
        let (syncs, _, growths) = *syncs.lock();
        assert_eq!((syncs, files.len(), reported), ([1, 2 + growths, 2], 2, written));
        let read = store.core.db.begin_read().unwrap();
        let rows = read.open_table(crate::block::BLOCKS).unwrap();
        let committed = crate::store::resume(&read).unwrap().committed.map(|head| head.number());
        for header in [&parent, &child] {
            assert!(
                crate::block::at(&rows, header.number, committed).unwrap().is_none(),
                "a recorded ancestor lives only in its file"
            );
        }
        drop((rows, read));
        assert_eq!(
            sp_blockchain::Backend::body(&*store, parent.hash())
                .unwrap()
                .unwrap()
                .iter()
                .map(parity_scale_codec::Encode::encode)
                .collect::<Vec<_>>(),
            vec![bytes],
            "encoded ancestor extrinsics retain exactly one length prefix"
        );
    }

    #[test]
    fn ancestor_body_rejects_an_invalid_extrinsic_length() {
        let body = vec![vec![7u8; 64].encode()];
        let mut header = shukuzo_test_support::generated::genesis();
        header.extrinsics_root = LayoutV1::<BlakeTwo256>::ordered_trie_root(&body);
        let malformed = vec![vec![12, 1]];
        header.extrinsics_root = LayoutV1::<BlakeTwo256>::ordered_trie_root(&malformed);
        let error = crate::store::gap::version(&header, &malformed).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        assert!(matches!(error, crate::StoreError::MalformedBody), "{error:?}");
    }

    #[test]
    fn justification_settlement_uses_the_kept_blocks_hash() {
        let chain = Signed::new();
        let root = &chain.headers[0];
        let parent = shukuzo_test_support::history::child(root, root.state_root);
        let child = shukuzo_test_support::history::child(&parent, parent.state_root);
        let target = shukuzo_test_support::history::child(&child, child.state_root);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &sdk_forks(chain.chain().extension().hard_forks()),
        );
        let fragment = |header: &shukuzo_core::block::Header| WarpSyncFragment {
            header: header.clone(),
            justification: GrandpaJustification::<shukuzo_core::block::Header>::decode_all(
                &mut chain.justify(header).as_slice(),
            )
            .unwrap(),
        };
        store.warp(&[fragment(root), fragment(&target)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let canonical = [root, &parent, &child].map(|header| (header, header.encode()));
        let transaction = store.core.db.begin_write().unwrap();
        {
            let mut blocks = transaction.open_table(crate::block::BLOCKS).unwrap();
            for (header, encoded) in &canonical {
                let _ = transaction
                    .open_table(crate::store::KEY_LOOKUP)
                    .unwrap()
                    .insert(header.hash().0, header.number)
                    .unwrap();
                let _ = blocks
                    .insert(
                        crate::block::Key { number: header.number, hash: header.hash().0 },
                        crate::block::Row {
                            header: encoded.as_slice(),
                            body: Some(true),
                            proofs: None,
                            revision: 0,
                        },
                    )
                    .unwrap();
            }
        }
        {
            let mut metadata = transaction.open_table(crate::store::METADATA).unwrap();
            let _ = metadata.insert(crate::store::LOWEST, root.number).unwrap();
            let _ = metadata.insert(crate::store::JUSTIFICATION_FLOOR, root.number).unwrap();
        }
        store.commit_unfinalized(transaction).unwrap();

        let mut salt = 0_u32;
        let fork = loop {
            let mut fork = shukuzo_test_support::history::child(&parent, parent.state_root);
            fork.digest = Default::default();
            fork.digest.push(sp_runtime::DigestItem::Other(salt.to_be_bytes().to_vec()));
            if fork.hash() < child.hash() {
                break fork;
            }
            salt += 1;
        };
        assert!(matches!(
            store.derive_sets(&std::collections::BTreeMap::new()).unwrap(),
            super::Derived::Complete { .. }
        ));
        let encoded = fork.encode();
        let transaction = store.core.db.begin_write().unwrap();
        let _ = transaction
            .open_table(crate::block::BLOCKS)
            .unwrap()
            .insert(
                crate::block::Key { number: fork.number, hash: fork.hash().0 },
                crate::block::Row {
                    header: encoded.as_slice(),
                    body: Some(true),
                    proofs: None,
                    revision: 0,
                },
            )
            .unwrap();
        store.commit_unfinalized(transaction).unwrap();

        let misses = [
            crate::finality::read_at(&store, child.number, Some(&sp_core::H256::repeat_byte(0xEE)))
                .unwrap()
                .is_none(),
            crate::finality::read_at(&store, 0, Some(&sp_core::H256::repeat_byte(0xEE)))
                .unwrap()
                .is_none(),
        ];
        assert_eq!(misses, [true, true], "identified miss, wrong genesis hash");
        let row = crate::finality::read_at(&store, child.number, Some(&child.hash())).unwrap();
        assert_eq!(row.unwrap().header.hash(), child.hash());
        assert_eq!(
            store.settle_justifications(parent.number, &[]).unwrap(),
            super::Settlement::Settled(parent.number)
        );
        let unknown = [(
            sp_core::H256::repeat_byte(0xEE),
            Some(sp_runtime::Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                vec![0],
            ))),
        )];
        assert!(matches!(
            store.settle_justifications(parent.number, &unknown),
            Err(crate::StoreError::InvalidProof)
        ));
    }

    #[test]
    fn lowest_is_written_at_state_import() {
        let directory = shukuzo_test_utils::directory::scratch();
        let chain = Signed::new();
        let store = chain.open(directory.path(), None);
        let read = store.core.db.begin_read().unwrap();
        let metadata = read.open_table(crate::store::METADATA).unwrap();
        assert_eq!(
            metadata.get(crate::store::LOWEST).unwrap().map(|row| row.value()),
            Some(chain.headers[0].number),
            "state import writes the sole lowest-block record"
        );
        assert!(metadata.get(crate::store::COMPLETE).unwrap().is_some());
        drop((metadata, read));
        let transaction = store.core.db.begin_write().unwrap();
        let _ = transaction
            .open_table(crate::store::METADATA)
            .unwrap()
            .remove(crate::store::LOWEST)
            .unwrap();
        transaction.commit().unwrap();
        assert!(
            store.lowest_block().unwrap().is_none(),
            "a missing LOWEST has no COMPLETE substitute"
        );
    }

    #[test]
    fn settlement_reads_the_installed_publication() {
        let chain = Signed::new();
        let mut headers = chain.headers.clone();
        for _ in 0..3 {
            let parent = headers.last().unwrap();
            headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
        }
        let first = &headers[0];
        let target = headers.last().unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &sdk_forks(chain.chain().extension().hard_forks()),
        );
        let fragment = |header: &shukuzo_core::block::Header| WarpSyncFragment {
            header: header.clone(),
            justification: GrandpaJustification::<shukuzo_core::block::Header>::decode_all(
                &mut chain.justify(header).as_slice(),
            )
            .unwrap(),
        };
        store.warp(&[fragment(first), fragment(target)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = crate::testing::record_ancestry(
            &store,
            headers[..headers.len() - 1]
                .iter()
                .rev()
                .map(|header| (header.clone(), Vec::new()))
                .collect(),
        )
        .unwrap();
        assert_eq!(store.settled_from().unwrap(), Some(target.number));
        let writing = store.core.writing.lock();
        let write = store.core.db.begin_write().unwrap();
        crate::store::write_metadata(
            &mut write.open_table(crate::store::METADATA).unwrap(),
            crate::store::JUSTIFIED,
            Some(first.number),
        )
        .unwrap();
        let committed =
            store.core.commit(write, store.core.facts(), Durability::Unflushed).unwrap();
        let before_install = store.settled_from();
        store.core.install(committed);
        drop(writing);
        assert_eq!(before_install.unwrap(), Some(target.number));
        assert_eq!(store.settled_from().unwrap(), Some(first.number));
    }

    #[test]
    fn unfinished_ancestry_refuses_next_and_record_without_writes() {
        use crate::store::tests::finalization::snapshot;

        let chain = Signed::new();
        let root = &chain.headers[0];
        let parent = shukuzo_test_support::history::child(root, root.state_root);
        let target = shukuzo_test_support::history::child(&parent, parent.state_root);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &sdk_forks(chain.chain().extension().hard_forks()),
        );
        let fragment = |header: &shukuzo_core::block::Header| WarpSyncFragment {
            header: header.clone(),
            justification: GrandpaJustification::<shukuzo_core::block::Header>::decode_all(
                &mut chain.justify(header).as_slice(),
            )
            .unwrap(),
        };
        store.warp(&[fragment(root), fragment(&target)]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(chain.storage(), StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let before = snapshot(&store);
        let published = store.core.published.load_full();
        let refused = |error: crate::StoreError| {
            assert_eq!(error.kind(), crate::ErrorKind::Request);
            assert!(matches!(error, crate::StoreError::InvalidRange), "{error:?}");
            assert_eq!(snapshot(&store), before);
            assert!(Arc::ptr_eq(&store.core.published.load_full(), &published));
            assert_eq!(store.lowest_block().unwrap().as_ref(), Some(&target));
        };
        for pushed in [false, true] {
            let mut pending = store.ancestry(root.number).unwrap();
            if pushed {
                pending.push(vec![(parent.clone(), Vec::new())]).unwrap();
            }
            assert!(pending.lowest().number > root.number);
            refused(pending.next(root.number - 1).unwrap_err());
            refused(pending.record().unwrap_err());
        }
        let mut completed = store.ancestry(root.number).unwrap();
        completed.push(vec![(parent, Vec::new()), (root.clone(), Vec::new())]).unwrap();
        let below = completed.next(root.number - 1).unwrap();
        assert_eq!(below.lowest(), root);
        assert_eq!(snapshot(&store), before);
        assert_eq!(completed.record().unwrap(), *root);
        assert_eq!(store.lowest_block().unwrap().as_ref(), Some(root));
    }
}
