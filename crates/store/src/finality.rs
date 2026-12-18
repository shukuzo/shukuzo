//! Finality: authority sets, justifications and warp proofs.

use core::fmt;
use core::ops::ControlFlow;
use std::borrow::Cow;
use std::sync::Arc;

use finality_grandpa::voter_set::VoterSet;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode};
use redb::{ReadTransaction, ReadableTable as _, TableDefinition, WriteTransaction};
use sc_consensus_grandpa::GrandpaJustification;
use shukuzo_core::block::{Block, Header};
use sp_consensus_grandpa::{AuthorityId, AuthorityList, ConsensusLog, ScheduledChange};
use sp_core::{H256, ed25519};
use sp_runtime::traits::Hash as _;
use subtensor_pq_consensus::ConsensusSchemeId;

use crate::chain::AuthoritySetHardFork;
use crate::error::VersionedArtifact;
use crate::file::{self, Kind};
use crate::{Store, StoreError};

/// Admit SDK aux versions before any consensus payload is decoded or migrated.
pub(crate) fn check_consensus_versions(read: &ReadTransaction) -> Result<(), StoreError> {
    let aux = read.open_table(crate::store::blockchain::AUX)?;
    let grandpa = aux.get(record::GRANDPA_VERSION)?;
    let authorities = aux.get(record::GRANDPA_AUTHORITY_SET)?;
    aux_version(
        grandpa.as_ref().map(redb::AccessGuard::value),
        VersionedArtifact::GrandpaAux,
        record::GRANDPA_CURRENT_VERSION,
    )?;
    let _ = authorities.ok_or(StoreError::MissingRecord)?;

    let babe = aux.get(record::BABE_EPOCH_CHANGES_VERSION)?;
    let epochs = aux.get(record::BABE_EPOCH_CHANGES)?;
    if babe.is_some() || epochs.is_some() {
        aux_version(
            babe.as_ref().map(redb::AccessGuard::value),
            VersionedArtifact::BabeAux,
            record::BABE_EPOCH_CHANGES_CURRENT_VERSION,
        )?;
        let _ = epochs.ok_or(StoreError::MissingRecord)?;
    }
    Ok(())
}

fn aux_version(
    bytes: Option<&[u8]>,
    artifact: VersionedArtifact,
    expected: u32,
) -> Result<(), StoreError> {
    let found = bytes.map(|mut bytes| u32::decode_all(&mut bytes)).transpose()?;
    if found != Some(expected) {
        return Err(StoreError::UnsupportedArtifactVersion { artifact, found, expected });
    }
    Ok(())
}

/// An authenticated finalized header, with the justification that proved it where one is kept.
#[derive(Debug, Clone)]
pub struct Finalized(Arc<FinalizedHeader>);

#[derive(Debug)]
struct FinalizedHeader {
    header: Header,
    hash: H256,
    justification: Option<Arc<[u8]>>,
    charge: shukuzo_core::memory::Charge,
}

impl PartialEq for Finalized {
    fn eq(&self, other: &Self) -> bool {
        self.0.header == other.0.header
            && self.0.hash == other.0.hash
            && self.0.justification == other.0.justification
    }
}
impl Eq for Finalized {}

impl Finalized {
    /// `header`, named `hash`, with `justification`, charged to `budget`. A bound commit carries
    /// the held blocks it commits as these without GRANDPA's finality; a reader's `&Finalized`
    /// is GRANDPA's head by construction, the authority fold's.
    pub(crate) fn retained(
        header: &Header,
        hash: &H256,
        justification: Option<&[u8]>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Self, StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "SDK finalization and configured hard forks may carry no justification, which keeps no proof bytes"
        )]
        let charge = crate::import::charge(
            budget,
            add(&[
                header_allocation(header)?,
                justification
                    .map_or(Ok(0), |proof| add(&[proof.len(), align_of::<usize>() - 1]))?,
                size_of::<FinalizedHeader>(),
                4 * size_of::<usize>(),
            ])?,
        )?;
        Ok(Self(Arc::new(FinalizedHeader {
            header: header.clone(),
            hash: *hash,
            justification: justification.map(Arc::from),
            charge,
        })))
    }

    /// The finalized header.
    pub fn header(&self) -> &Header {
        &self.0.header
    }

    /// The header's hash, computed once when the header was authenticated.
    pub fn hash(&self) -> H256 {
        self.0.hash
    }

    /// The encoded justification proving this header final, where one is kept.
    pub fn justification(&self) -> Option<&[u8]> {
        self.0.justification.as_deref()
    }
    /// `header` as finalized by this head, refused unless it is this head's parent.
    pub fn parent(&self, header: Header) -> Result<Self, StoreError> {
        let budget = self.0.charge.budget();
        let charge = crate::import::charge(
            budget,
            add(&[
                header_allocation(&header)?,
                size_of::<FinalizedHeader>(),
                2 * size_of::<usize>(),
            ])?,
        )?;
        let hash = {
            let _hashing_guard = crate::import::charge(budget, header.encoded_size())?;
            header.hash()
        };
        extends(&(hash, header.number), self.header())?;
        Ok(Self(Arc::new(FinalizedHeader { header, hash, justification: None, charge })))
    }

    /// This head, owning none of the receive operation it was verified under, so that the
    /// operation's resource is released when the operation ends.
    fn owned(&self) -> Result<Self, StoreError> {
        if self.0.charge.budget().is_none() {
            return Ok(self.clone());
        }
        Self::retained(self.header(), &self.hash(), self.justification(), None)
    }
}

/// The authenticated header at one kept number, keeping only its admitted encoding and proof.
pub(crate) fn at(
    store: &Store,
    source: HeaderTables<'_>,
    number: u32,
    committed: Option<u32>,
) -> Result<Option<Finalized>, StoreError> {
    if number == 0 {
        return Finalized::retained(
            store.chain().genesis(),
            &store.chain().genesis_hash(),
            None,
            None,
        )
        .map(Some);
    }
    // reason: the authority fold holds its head's kept block, read once from its row.
    let HeaderTables { blocks, published } = source;
    if let Some(head) = published.authorities.head().filter(|head| head.header().number == number) {
        return Ok(Some(head.clone()));
    }
    capture(&store.chain().genesis_hash(), blocks, &published.catalogue, number, committed)?
        .map(|held| held.finalized(number, u64::from(published.appended)))
        .transpose()
}

/// The headers of `published`'s committed blocks after `authorities`' head through `target`
/// where its set can change, ascending and ending at `target`'s: each signal, enactment and
/// configured hard fork there, and the enactment the fold awaits. Between them the fold changes
/// nothing, so folding these alone folds the whole range.
pub(crate) fn committed_events(
    store: &Store,
    published: &crate::store::Committed,
    authorities: &AuthoritySet,
    target: u32,
) -> Result<Vec<Header>, StoreError> {
    let Some(first) = authorities.head().and_then(|head| head.header().number.checked_add(1))
    else {
        return Err(StoreError::InvalidHeaderPath);
    };
    let read = &published.read;
    let forks = store.chain().extension().hard_forks();
    let (mut events, _) =
        signal_events(&read.open_table(SIGNALS)?, first, target, forks, &mut Vec::new())?;
    events.extend(authorities.pending.as_ref().map(|(at, ..)| *at));
    events.extend(authorities.forced.as_ref().map(|(at, _)| *at));
    let _ = events.insert(target);
    let blocks = read.open_table(crate::block::BLOCKS)?;
    let committed = published.published.committed.map(|head| head.number());
    let chain = store.chain().genesis_hash();
    let mut headers = Vec::with_capacity(events.len());
    for number in events {
        if !(first..=target).contains(&number) {
            continue;
        }
        let Some(source) =
            capture(&chain, &blocks, &published.published.catalogue, number, committed)?
        else {
            return Err(StoreError::MissingHeader { block: number });
        };
        headers.push(source.header(number)?);
    }
    Ok(headers)
}

/// One call's reader of the headers of one store's closed blocks, which `Store::headers` makes.
///
/// It holds the Block file of the last block it read, found and opened once and stepped
/// across the following blocks it holds, dropped with the call. The file's identity keeps its
/// bytes, which a header's number selects, while it is held, so a replacement of the file
/// during the call reads the same header.
pub struct Headers<'store> {
    store: &'store Store,
    held: Option<(core::ops::RangeInclusive<u32>, crate::state::kept::Opened)>,
}

impl fmt::Debug for Headers<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Headers")
            .field("blocks", &self.held.as_ref().map(|(blocks, _)| blocks))
            .finish_non_exhaustive()
    }
}

impl<'store> Headers<'store> {
    pub(crate) fn new(store: &'store Store) -> Self {
        Self { store, held: None }
    }

    /// The state after block `hash` of this reader's store, as the client's `state_at` answers
    /// it, a closed block's header read through this reader.
    pub fn state(&mut self, hash: &H256) -> Result<crate::BlockTrie, StoreError> {
        let store = self.store;
        store.state_through(hash, self)
    }

    /// The header of the block at `number` in the Block file of `catalogue`, of this reader's
    /// store, holding it, read through the file this reader holds where it holds `number`;
    /// `None` where no Block file holds it.
    pub(crate) fn header(
        &mut self,
        catalogue: &crate::store::Catalogue,
        number: u32,
    ) -> Result<Option<Header>, StoreError> {
        let opened = match &mut self.held {
            Some((blocks, opened)) if blocks.contains(&number) => opened,
            held => {
                let Some((row, kept)) = block_file(catalogue, number) else { return Ok(None) };
                let opened = crate::state::kept::Opened::new(row.clone(), kept.clone());
                &mut held.insert((kept.record().range.blocks(), opened)).1
            }
        };
        let (pages, decoding) = opened.open(self.store.core())?;
        let payload = file_payload(
            pages,
            decoding,
            number,
            &mut shukuzo_core::memory::Charge::default(),
            None,
        )?;
        let (header, _) = payload_header(&payload, number)?;
        Ok(Some(header))
    }
}

/// The headers a walk over consecutive blocks of one read takes, each with the proof a read at
/// appended count `appended` holds: a closed one through the Block file of the last block it read,
/// found and opened once and stepped across the following blocks it holds, and an open one from
/// `rows` through `through`. Its reader borrows the catalogue's identity, which keeps the file's
/// bytes, and its workspace is charged to `budget` while it is held.
pub(crate) struct HeaderWalk<'read> {
    chain: H256,
    catalogue: &'read crate::store::Catalogue,
    rows: &'read redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    through: Option<u32>,
    appended: Option<u64>,
    budget: Option<Arc<shukuzo_core::memory::Budget>>,
    held: Option<Held<'read>>,
}

/// The Block file a walk holds: the blocks it holds, its reader, the decoding that reader alone
/// uses, and the charge for their workspace.
struct Held<'read> {
    blocks: core::ops::RangeInclusive<u32>,
    pages: file::raw::Pages<'read>,
    decoding: file::raw::paged::Decoding,
    #[expect(dead_code, reason = "keeps the reader workspace charged while the file is held")]
    charge: shukuzo_core::memory::Charge,
}

impl<'read> HeaderWalk<'read> {
    pub(crate) fn new(
        chain: &H256,
        catalogue: &'read crate::store::Catalogue,
        rows: &'read redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        through: Option<u32>,
        appended: Option<u64>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Self {
        let budget = budget.cloned();
        Self { chain: *chain, catalogue, rows, through, appended, budget, held: None }
    }

    /// The header of `row`, the open row at `number` a search of this walk's rows found.
    pub(crate) fn open(
        &self,
        number: u32,
        row: redb::AccessGuard<'static, crate::block::Row<'static>>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<Row, StoreError> {
        Source::Row(row).row(number, self.appended, None, admit)
    }

    /// Whether the held Block file covers `number`, which it then holds a row for.
    pub(crate) fn holds(&self, number: u32) -> bool {
        self.held.as_ref().is_some_and(|file| file.blocks.contains(&number))
    }

    /// The header at `number`, its file reads added to `reads`; `None` where neither a Block file
    /// nor a row holds it.
    pub(crate) fn row(
        &mut self,
        number: u32,
        admit: &mut shukuzo_core::memory::Charge,
        reads: Option<&mut file::Reads>,
    ) -> Result<Option<Row>, StoreError> {
        let file = match &mut self.held {
            Some(file) if file.blocks.contains(&number) => file,
            held => {
                // reason: a read outside the held file releases its workspace before another's.
                *held = None;
                let Some(((kind, _), kept)) = block_file(self.catalogue, number) else {
                    return crate::block::at(self.rows, number, self.through)?
                        .map(|(_, row)| self.open(number, row, admit))
                        .transpose();
                };
                let pin = kept.held(&self.chain, kind);
                let (region, opening) = pin.region()?;
                let workspace = pin.region_bytes(&region)?;
                let charge = crate::import::charge(self.budget.as_ref(), workspace)?;
                let pages = pin.into_region(&region, opening, workspace)?;
                held.insert(Held {
                    blocks: kept.record().range.blocks(),
                    pages,
                    decoding: file::raw::paged::Decoding::default(),
                    charge,
                })
            }
        };
        // reason: the payload's bytes are admitted with the row it becomes.
        let payload = file_payload(
            &mut file.pages,
            &mut file.decoding,
            number,
            &mut shukuzo_core::memory::Charge::default(),
            reads,
        )?;
        decoded_row_at(number, payload, self.appended, admit).map(Some)
    }
}

/// The selected immutable identity or owned database row; decoding borrows no catalogue lock.
pub(crate) enum Source<'catalogue> {
    File(crate::pin::Pin<'catalogue>),
    Row(redb::AccessGuard<'static, crate::block::Row<'static>>),
}

impl Source<'_> {
    /// The header at `number` with the proof a read at appended count `appended` holds: the
    /// count of the publication the source came from, or the earlier one a capture holds.
    /// No appended count means this projection reads only the header.
    pub(crate) fn row(
        self,
        number: u32,
        appended: Option<u64>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<Row, StoreError> {
        match self {
            Self::File(held) => {
                let pin = held;
                let (payload, _working) = pinned_header_payload(&pin, number, budget)?;
                decoded_row_at(number, payload, appended, admit)
            }
            Self::Row(row) => {
                let crate::block::Row { header, proofs: proof, body: _, revision: _ } = row.value();
                decoded_header(
                    header,
                    appended.unwrap_or(0),
                    proof.filter(|_| appended.is_some()),
                    admit,
                )
            }
        }
    }

    pub(crate) fn header(self, number: u32) -> Result<Header, StoreError> {
        self.block_with(number, |_| ()).map(|(header, ())| header)
    }

    /// The header at `number` and the encoded `block::Proofs` its row keeps, undecoded.
    pub(crate) fn block(self, number: u32) -> Result<(Header, Option<Vec<u8>>), StoreError> {
        self.block_with(number, |proofs| proofs.map(Vec::from))
    }

    pub(crate) fn finalized(self, number: u32, appended: u64) -> Result<Finalized, StoreError> {
        let Row { header, proof, encoded } =
            self.row(number, Some(appended), None, &mut shukuzo_core::memory::Charge::default())?;
        let hash = <Header as sp_runtime::traits::Header>::Hashing::hash(&encoded);
        Finalized::retained(&header, &hash, proof.as_deref(), None)
    }

    fn block_with<T, F: FnOnce(Option<&[u8]>) -> T>(
        self,
        number: u32,
        proof: F,
    ) -> Result<(Header, T), StoreError> {
        match self {
            Self::File(held) => {
                let pin = held;
                let (payload, _) = pinned_header_payload(&pin, number, None)?;
                let (header, proofs) = payload_header(&payload, number)?;
                Ok((header, proof(proofs)))
            }
            Self::Row(row) => {
                let crate::block::Row { header, proofs, body: _, revision: _ } = row.value();
                Ok((Header::decode_all(&mut &*header)?, proof(proofs)))
            }
        }
    }
}

/// The block file of `catalogue` holding `number`, borrowing its identity, or else the row of
/// `blocks` through `through`, the highest block the caller reads: the finalized head for client
/// reads, the committed head for extents.
pub(crate) fn capture<'catalogue>(
    chain: &H256,
    blocks: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    catalogue: &'catalogue crate::store::Catalogue,
    number: u32,
    through: Option<u32>,
) -> Result<Option<Source<'catalogue>>, StoreError> {
    match file_source(chain, catalogue, number) {
        Some(held) => Ok(Some(Source::File(held))),
        None => Ok(crate::block::at(blocks, number, through)?.map(|(_, row)| Source::Row(row))),
    }
}

/// The block file of `catalogue` holding `number`, borrowing its identity.
pub(crate) fn file_source<'catalogue>(
    chain: &H256,
    catalogue: &'catalogue crate::store::Catalogue,
    number: u32,
) -> Option<crate::pin::Pin<'catalogue>> {
    block_file(catalogue, number).map(|((kind, _), record)| record.held(chain, kind))
}

fn block_file(
    catalogue: &crate::store::Catalogue,
    number: u32,
) -> Option<(&(Kind, u32), &crate::pin::Kept)> {
    let kind = Kind::Chain(file::Chain::Block);
    catalogue
        .range(&kind, ..=number)
        .next_back()
        .filter(|(_, record)| record.record().range.blocks().contains(&number))
}

/// The header of `payload`, a Block-file row's payload at `number`, and the encoded
/// `block::Proofs` it keeps, undecoded.
fn payload_header(payload: &[u8], number: u32) -> Result<(Header, Option<&[u8]>), StoreError> {
    let (header, proofs) = file::raw::block_payload(payload)?;
    Ok((header_number(Header::decode_all(&mut &*header)?, number)?, proofs))
}

fn header_number(header: Header, number: u32) -> Result<Header, StoreError> {
    if header.number != number {
        return Err(StoreError::InvalidHeaderPath);
    }
    Ok(header)
}

/// One point captured under the catalogue lock and decoded after its release, identified by its
/// hash where the caller has one rather than by whichever row or file shares its number.
pub(crate) fn read_at(
    store: &Store,
    number: u32,
    hash: Option<&H256>,
) -> Result<Option<Row>, StoreError> {
    let row = if hash.is_some_and(|hash| number == 0 && *hash != store.chain().genesis_hash()) {
        None
    } else if number == 0 {
        decoded_header(
            &store.chain().genesis().encode(),
            0,
            None,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .map(Some)?
    } else {
        // reason: the source borrows its identity from the catalogue, which outlives the
        // publication released after this lookup.
        let (catalogue, appended);
        let source = {
            let _files_guard = store.core().files.read();
            let published = store.core().published.load_full();
            (catalogue, appended) =
                (published.published.catalogue.clone(), u64::from(published.published.appended));
            let read = &published.read;
            let blocks = read.open_table(crate::block::BLOCKS)?;
            match hash {
                Some(hash) => match blocks.get(crate::block::Key { number, hash: hash.0 })? {
                    Some(row) => Some(Source::Row(row)),
                    None => file_source(&store.chain().genesis_hash(), &catalogue, number)
                        .map(Source::File),
                },
                None => capture(
                    &store.chain().genesis_hash(),
                    &blocks,
                    &catalogue,
                    number,
                    published.published.committed.map(|head| head.number()),
                )?,
            }
        };
        source
            .map(|held| {
                held.row(number, Some(appended), None, &mut shukuzo_core::memory::Charge::default())
            })
            .transpose()?
    };
    Ok(match (row, hash) {
        (Some(row), Some(hash)) if row.header.hash() != *hash => None,
        (row, _) => row,
    })
}

/// The error of two changes that a finalized head has both finalized.
fn overlap() -> StoreError {
    StoreError::InvalidAuthorityChanges
}

/// The block that enacts `change`.
fn enactment(change: &record::PendingChange) -> Result<u32, StoreError> {
    let Some(effective) = change.effective() else {
        return Err(StoreError::BlockNumberOverflow);
    };
    Ok(effective)
}

/// The error of a hard-fork list that is empty or not strictly ordered.
fn unordered() -> StoreError {
    StoreError::InvalidHardForks
}

/// The block rows of a publication's read and that publication, whose catalogue names the block
/// files.
#[derive(Clone, Copy)]
pub(crate) struct HeaderTables<'tables> {
    /// The read's block rows.
    pub blocks: &'tables redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    /// The publication the read was taken under.
    pub published: &'tables crate::store::Published,
}

/// The kept header at `number` with its justification, from the current block rows or native block
/// file, whose rows the store decodes once. The store's own rows are read as written; they were
/// verified before they were. `through` is the highest block the caller reads: the finalized head
/// for client reads, the committed head for extents.
pub(crate) fn header(
    store: &Store,
    tables: HeaderTables<'_>,
    number: u32,
    through: Option<u32>,
) -> Result<Option<Row>, StoreError> {
    header_from_at(
        &store.chain().genesis_hash(),
        tables,
        number,
        u64::from(tables.published.appended),
        through,
        None,
        &mut shukuzo_core::memory::Charge::default(),
    )
}

/// `through` is the highest block the caller reads in this same read snapshot: the finalized head
/// for client reads, the committed head for extents. `appended` is the appended count whose proofs
/// the read holds.
pub(crate) fn header_from_at(
    chain: &H256,
    tables: HeaderTables<'_>,
    number: u32,
    appended: u64,
    through: Option<u32>,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<Row>, StoreError> {
    capture(chain, tables.blocks, &tables.published.catalogue, number, through)?
        .map(|held| held.row(number, Some(appended), budget, admit))
        .transpose()
}

pub(crate) fn pinned_header_payload(
    pin: &crate::pin::Pin<'_>,
    number: u32,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<(Vec<u8>, shukuzo_core::memory::Charge), StoreError> {
    let (region, opening) = pin.region()?;
    let workspace = pin.region_bytes(&region)?;
    let mut working = crate::import::charge(budget, workspace)?;
    let mut pages = pin.opened(&region, opening, workspace)?;
    let payload = file_payload(
        &mut pages,
        &mut file::raw::paged::Decoding::default(),
        number,
        &mut working,
        None,
    )?;
    Ok((payload, working))
}

/// The row payload of block `number` in `pages`, its bytes charged to `working`. The reader's
/// counters move into `reads`, failed reads included, so a held reader reports each read once.
fn file_payload(
    pages: &mut file::raw::Pages<'_>,
    decoding: &mut file::raw::paged::Decoding,
    number: u32,
    working: &mut shukuzo_core::memory::Charge,
    reads: Option<&mut file::Reads>,
) -> Result<Vec<u8>, StoreError> {
    let row = selected_row(pages, decoding, working, number);
    let taken = core::mem::take(pages.reads_mut());
    if let Some(reads) = reads {
        reads.span_requests += taken.span_requests;
        reads.requested_bytes += taken.requested_bytes;
        reads.unit_decodes += taken.unit_decodes;
        reads.cache_hits += taken.cache_hits;
        reads.logical_decodes += taken.logical_decodes;
    }
    match row? {
        Some(row) if row.block == number => Ok(row.into_payload()),
        Some(_) | None => Err(StoreError::InvalidHeaderPath),
    }
}

/// The row of block `number` in `pages`, its bytes charged to `working`, or `None` where the file
/// holds no row for it.
fn selected_row(
    pages: &mut file::raw::Pages<'_>,
    decoding: &mut file::raw::paged::Decoding,
    working: &mut shukuzo_core::memory::Charge,
    number: u32,
) -> Result<Option<file::raw::Row>, StoreError> {
    let key = number.to_be_bytes();
    let Some(selected) = pages.select(decoding, &key, number)? else { return Ok(None) };
    // reason: the returned payload carries this charge.
    let bytes = key.len() + selected.payload();
    working.grow(bytes)?;
    Ok(Some(pages.row(decoding, &key, &selected, bytes)?))
}

type Voters = VoterSet<AuthorityId>;

/// A set's authorities in the order its source lists them, which the consensus record keeps, and
/// the voter set that verifies its justifications.
#[derive(Debug, PartialEq)]
pub(crate) struct Authorities {
    list: AuthorityList,
    set: Voters,
    kind: Roster,
}

impl Authorities {
    pub(crate) fn set(&self) -> &Voters {
        &self.set
    }
}

/// GRANDPA permits staged rotation only in this direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Roster {
    Classical,
    Mixed,
    PostQuantum,
}

fn voters(authorities: &AuthorityList) -> Result<Arc<Authorities>, StoreError> {
    if authorities.iter().any(|(_, weight)| *weight == 0) {
        return Err(StoreError::InvalidAuthorities);
    }
    let Some(set) = VoterSet::new(authorities.iter().cloned()) else {
        return Err(StoreError::InvalidAuthorities);
    };
    // VoterSet sorts by id. Legacy sorts before every tagged scheme.
    let first = set.nth_mod(0).0;
    let last = set.nth_mod(set.len().get() - 1).0;
    let kind = if first.scheme().is_some() {
        Roster::PostQuantum
    } else if last.scheme().is_some() {
        Roster::Mixed
    } else {
        Roster::Classical
    };
    Ok(Arc::new(Authorities { list: authorities.clone(), set, kind }))
}

#[derive(Clone)]
enum Head {
    HardFork { hash: H256, number: u32 },
    Finalized(Finalized),
}

/// A configured hard fork the fold adopts later: its block and the set that block starts.
#[derive(Debug, Clone, PartialEq)]
struct Fork {
    set_id: u64,
    block: (H256, u32),
    voters: Arc<Authorities>,
}

/// The proof retained at an event and the median where a forced change ended the old set.
pub(crate) struct Settled {
    pub proof: Option<Vec<u8>>,
    pub median: Option<u32>,
}

/// GRANDPA's signing set and the last transition in the same auxiliary record.
pub(crate) struct Signing {
    pub id: u64,
    pub voters: Voters,
    pub previous: Option<(u64, u32)>,
}

/// What authenticates a forced successor in the absence of an outgoing signature.
#[derive(Clone, Copy)]
enum Witness<'set> {
    Grandpa(&'set Signing),
    Recovery(Recovery),
    Unanchored,
}

/// The GRANDPA authority set that verifies justifications, with the hard forks it adopts later.
#[derive(Clone)]
pub struct AuthoritySet {
    hasher: crate::SeedableRandomState,
    head: Head,
    set_id: u64,
    voters: Arc<Authorities>,
    forks: Arc<[Fork]>,
    next: usize,
    pending: Option<(u32, Arc<Authorities>, Arc<record::PendingChange>)>,
    forced: Option<(u32, Arc<record::PendingChange>)>,
    checkpoint: Option<(H256, u32)>,
}

impl fmt::Debug for AuthoritySet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthoritySet")
            .field("set_id", &self.set_id)
            .field("checkpoint", &self.checkpoint)
            .finish_non_exhaustive()
    }
}

impl AuthoritySet {
    /// The authenticated warp progress under this chain's live checkpoint policy.
    pub(crate) fn from_warp(policy: &Self, progress: Self) -> Self {
        let number = match &progress.head {
            Head::HardFork { hash: _, number } => *number,
            Head::Finalized(head) => head.header().number,
        };
        Self {
            hasher: policy.hasher,
            head: progress.head,
            set_id: progress.set_id,
            voters: progress.voters,
            forks: Arc::clone(&policy.forks),
            next: policy.forks.partition_point(|fork| fork.block.1 <= number),
            pending: progress.pending,
            forced: progress.forced,
            checkpoint: policy.checkpoint,
        }
    }

    /// The authority state at the first of `hard_forks`, at genesis or at the trusted checkpoint,
    /// with each later hard fork to adopt. Each hard fork names the authority set that finalized
    /// its block; a change the block schedules is enacted from it as from any other header.
    pub(crate) fn try_new(hard_forks: &[AuthoritySetHardFork]) -> Result<Self, StoreError> {
        Self::with_checkpoint(hard_forks, None)
    }

    pub(crate) fn with_checkpoint(
        hard_forks: &[AuthoritySetHardFork],
        checkpoint: Option<&(H256, u32)>,
    ) -> Result<Self, StoreError> {
        let Some((first, later)) = hard_forks.split_first() else { return Err(unordered()) };
        // reason: `later` is `hard_forks` without its first element, so the shorter side bounds the
        // loop on purpose and pairs each fork with its successor.
        if hard_forks.iter().zip(later).any(|(before, after)| before.block.1 >= after.block.1) {
            return Err(unordered());
        }
        if hard_forks.iter().any(|fork| fork.last_finalized.is_some()) {
            return Err(StoreError::UnsupportedHardFork);
        }
        let mut forks = Vec::with_capacity(later.len());
        for fork in later {
            forks.push(Fork {
                set_id: fork.set_id,
                block: fork.block,
                voters: voters(&fork.authorities)?,
            });
        }
        Ok(Self {
            hasher: crate::SeedableRandomState::fixed(),
            head: Head::HardFork { hash: first.block.0, number: first.block.1 },
            set_id: first.set_id,
            voters: voters(&first.authorities)?,
            forks: Arc::from(forks),
            next: 0,
            pending: None,
            forced: None,
            checkpoint: checkpoint.copied(),
        })
    }

    pub(crate) fn hasher(&self) -> &crate::SeedableRandomState {
        &self.hasher
    }

    /// The last header this set finalized, `None` while it stands at a hard fork.
    pub fn head(&self) -> Option<&Finalized> {
        match &self.head {
            Head::HardFork { hash: _, number: _ } => None,
            Head::Finalized(head) => Some(head),
        }
    }

    /// The current authority set id.
    // plainstyle-allow(accessor-prefix): `set_id` names the id of the authority set, not a setter, and is the public name callers and tests spell.
    pub fn set_id(&self) -> u64 {
        self.set_id
    }

    pub(crate) fn voters(&self) -> Arc<Authorities> {
        Arc::clone(&self.voters)
    }
    /// Whether `other` finalizes with this fold's set: the same id and voters.
    pub(crate) fn same_set(&self, other: &Self) -> bool {
        self.set_id == other.set_id && self.voters.set == other.voters.set
    }

    /// Writes this fold as the finalized authority set with its head, the finalized head, and,
    /// where the store verified the step, GRANDPA's own record of it: this set, with the earlier
    /// sets' ends the store recorded in `AUTHORITY_SET_CHANGES` as its history and the changes
    /// GRANDPA holds above the head that `keep_above` keeps. The voter rounds of another set, by
    /// id or authorities, are removed with that record.
    pub(crate) fn write(
        &self,
        write: &WriteTransaction,
        recorder: crate::store::Recorder,
    ) -> Result<(), StoreError> {
        let _ = write.open_table(AUTHORITY_SET)?.insert((), self.recorded().stored().as_slice())?;
        if let Some(head) = crate::store::FinalHead::of(self) {
            crate::store::record_finalized(&mut write.open_table(crate::store::RESUME)?, &head)?;
        }
        if recorder == crate::store::Recorder::Client {
            return Ok(());
        }
        let mut history = Vec::new();
        for row in write.open_table(AUTHORITY_SET_CHANGES)?.iter()? {
            let (set_id, number) = row?;
            history.push((set_id.value(), number.value()));
        }
        let mut aux = write.open_table(crate::store::blockchain::AUX)?;
        let previous = aux
            .get(record::GRANDPA_AUTHORITY_SET)?
            .map(|row| record::Record::read(row.value()))
            .transpose()?;
        if previous.as_ref().is_none_or(|previous| {
            previous.set_id != self.set_id || previous.current_authorities != self.voters.list
        }) {
            let _ = aux.remove(record::GRANDPA_VOTER_ROUNDS)?;
            let _ = aux.remove(record::GRANDPA_PQ_RECOVERY_FRONTIER)?;
        }
        let mut record = self.recorded();
        record.authority_set_changes = history;
        if let Some(previous) = previous {
            self.keep_above(write, &mut record, previous)?;
        }
        let _ = aux.insert(record::GRANDPA_AUTHORITY_SET, record.stored().as_slice())?;
        let _ = aux
            .insert(record::GRANDPA_VERSION, record::GRANDPA_CURRENT_VERSION.encode().as_slice())?;
        Ok(())
    }
    /// The next ordinary configured hard fork. Earlier enactments settle before GRANDPA's
    /// live set determines whether it requires a crossing.
    pub(crate) fn crossing(&self) -> Option<(H256, u32)> {
        self.forks
            .get(self.next)
            .filter(|fork| self.checkpoint != Some(fork.block))
            .map(|fork| fork.block)
    }

    /// Whether a path ending at block `number` finalizes without a justification: at the
    /// configured hard fork the fold adopts there, unless it is the checkpoint, which only its
    /// own justification finalizes.
    pub fn adopts(&self, number: u32) -> bool {
        matches!(self.head, Head::HardFork { hash: _, number: at } if at == number)
            || self.adopting(number).is_some_and(|fork| self.checkpoint != Some(fork.block))
    }

    /// The set by which `advance` verifies a justification of block `number`, a path's only
    /// header: the configured hard fork's it adopts there, otherwise the fold's.
    pub(crate) fn verifying(&self, number: u32) -> u64 {
        match self.adopting(number) {
            Some(fork) => fork.set_id,
            None => self.set_id,
        }
    }

    pub(crate) fn verifying_voters(&self, number: u32) -> Arc<Authorities> {
        match self.adopting(number) {
            Some(fork) => Arc::clone(&fork.voters),
            None => self.voters(),
        }
    }

    /// Holds `proof` on the head when it is the first justification appended to the head's block,
    /// which the commit appending it to the block's row or file installs with this set.
    pub(crate) fn appended(&mut self, hash: &H256, proof: &[u8]) -> Result<(), StoreError> {
        if let Head::Finalized(head) = &self.head
            && head.hash() == *hash
            && head.justification().is_none()
        {
            self.head =
                Head::Finalized(Finalized::retained(head.header(), hash, Some(proof), None)?);
        }
        Ok(())
    }

    /// Folds `finalized`, the head's child or the first hard fork's block, which `advance`
    /// verified or the client's GRANDPA finalized; its caller proved it extends the head, and a
    /// block the fold already passed changes nothing. Records
    /// the authority changes its digest signals, adopting a configured hard fork at its block, and
    /// enacts the change due at it; a forced change due at or before it refuses it.
    pub(crate) fn append(&mut self, finalized: &Finalized) -> Result<Finalized, StoreError> {
        let header = finalized.header();
        if self.head().is_some_and(|head| header.number <= head.header().number) {
            return Ok(finalized.clone());
        }
        if self.checkpoint != Some((finalized.hash(), header.number)) {
            let _ = self.append_unverified(finalized, Witness::Unanchored)?;
            return Ok(finalized.clone());
        }
        let mut next = self.clone();
        let _ = next.append_unverified(finalized, Witness::Unanchored)?;
        let Some(proof) = finalized.justification() else {
            return Err(StoreError::MissingJustification { block: header.number });
        };
        let proof = self.verify(proof, &(finalized.hash(), header.number))?;
        let checked = next.retain_proof(finalized, &proof)?;
        *self = next;
        Ok(checked)
    }

    /// Steps between authenticated change headers; the caller includes every signal,
    /// enactment and configured fork. A missing or invalid required proof leaves `self` unchanged.
    pub(crate) fn settle(
        &mut self,
        header: &Header,
        proof: Option<&[u8]>,
        recovery: Option<Recovery>,
    ) -> Result<ControlFlow<u32, Settled>, StoreError> {
        let mut verifier = self.clone();
        if let Some(fork) = self.adopting(header.number) {
            verifier.set_id = fork.set_id;
            verifier.voters = Arc::clone(&fork.voters);
        }
        let finalized = Finalized::retained(header, &header.hash(), None, None)?;
        let mut next = self.clone();
        let witness = match recovery {
            Some(recovery) => Witness::Recovery(recovery),
            None => Witness::Unanchored,
        };
        let median = next.append_unverified(&finalized, witness)?;
        let required = self.checkpoint == Some((finalized.hash(), header.number))
            || (median.is_none() && next.set_id != verifier.set_id);
        let stored = if required {
            let Some(proof) = proof else { return Ok(ControlFlow::Break(header.number)) };
            let Ok(bytes) = verifier.verify(proof, &(finalized.hash(), header.number)) else {
                return Ok(ControlFlow::Break(header.number));
            };
            Some(bytes)
        } else {
            None
        };
        *self = next;
        Ok(ControlFlow::Continue(Settled { proof: stored, median }))
    }

    /// History's hash descent authenticated this block below the recovery checkpoint.
    pub(crate) fn replay(
        &mut self,
        block: Finalized,
        proof: Option<&[u8]>,
        recovery: Recovery,
    ) -> Result<(Finalized, Option<(u64, u32)>), StoreError> {
        let number = block.header().number;
        let before = self.verifying(number);
        let verifier = self.verifying_voters(number);
        let median = self.append_unverified(&block, Witness::Recovery(recovery))?;
        let change =
            if self.set_id == before { None } else { Some((before, median.unwrap_or(number))) };
        let Some(proof) = proof else { return Ok((block, change)) };
        let target = (block.hash(), number);
        let stored = if median.is_some() {
            self.verify(proof, &target)?
        } else {
            finalizes(proof, &target, before, &verifier)?
        };
        Ok((self.retain_proof(&block, &stored)?, change))
    }

    /// This chain's fold at `head`, the finalized head, from its finalized authority set `input`:
    /// its set, the change pending on the finalized chain and the forced change signalled there.
    /// Without a head the fold stands at its first hard fork, whose set the row holds.
    pub(crate) fn restore(
        &mut self,
        input: &[u8],
        head: Option<Finalized>,
    ) -> Result<(), StoreError> {
        let recorded = record::Record::read(input)?;
        let Some(head) = head else { return Ok(()) };
        let number = head.header().number;
        let mut pending = recorded
            .pending_standard_changes
            .roots
            .iter()
            .filter(|root| root.data.canon_height <= number);
        let standard = pending.next();
        if pending.next().is_some()
            || standard.is_some_and(|root| {
                root.children.iter().any(|child| child.data.canon_height <= number)
            })
        {
            return Err(overlap());
        }
        let mut forced =
            recorded.pending_forced_changes.iter().filter(|change| change.canon_height <= number);
        let force = forced.next();
        if forced.next().is_some() {
            return Err(overlap());
        }
        self.pending = match standard {
            Some(root) => Some((
                enactment(&root.data)?,
                voters(&root.data.next_authorities)?,
                Arc::new(root.data.clone()),
            )),
            None => None,
        };
        self.forced = match force {
            Some(change) => Some((enactment(change)?, Arc::new(change.clone()))),
            None => None,
        };
        self.next = self.forks.partition_point(|fork| fork.block.1 <= number);
        self.head = Head::Finalized(head.owned()?);
        self.set_id = recorded.set_id;
        self.voters = voters(&recorded.current_authorities)?;
        Ok(())
    }

    /// The client's finalized `header` with the justification GRANDPA
    /// persisted, if any, kept as received: SDK GRANDPA verified it before the client finalized,
    /// as `sc-client-db` trusts it. `signing` is GRANDPA's persisted set before this operation's
    /// auxiliary writes. GRANDPA finalized it under that set, which a configured hard fork at
    /// `header`, the checkpoint included, must declare: GRANDPA's own hard-fork list states the
    /// change signalled at a block and enacted once the set before it finalizes that block
    /// (`lib.rs:585-605`), which cannot state the set that finalized a block.
    pub(crate) fn follow(
        &mut self,
        header: &Header,
        justification: Option<&[u8]>,
        signing: &Signing,
    ) -> Result<(Finalized, Option<(u64, u32)>), StoreError> {
        if let Some(fork) = self.adopting(header.number)
            && (signing.id != fork.set_id || signing.voters != fork.voters.set)
        {
            return Err(StoreError::AuthoritySetMismatch { block: fork.block.1 });
        }
        let finalized = Finalized::retained(header, &header.hash(), justification, None)?;
        let previous = self.set_id;
        // An ordinary checkpoint already carries its proof in the spec. GRANDPA can
        // finalize past it without supplying a second copy at that height.
        let (finalized, end) = if self.checkpoint == Some((finalized.hash(), header.number))
            && (justification.is_some() || schedules(header))
        {
            (self.append(&finalized)?, header.number)
        } else {
            let median = self.append_unverified(&finalized, Witness::Grandpa(signing))?;
            (finalized, median.unwrap_or(header.number))
        };
        let change = if previous == self.set_id { None } else { Some((previous, end)) };
        Ok((finalized, change))
    }

    /// Folds a header path onto the head. A path finalizes at a justification or at the configured
    /// hard fork it ends on, whose justification, received with it, is verified by the set the fork
    /// names and kept; a path awaiting an earlier enactment or its own justification returns
    /// None unchanged. A path is contiguous from the head, except that one justified header,
    /// or the block of the configured hard fork
    /// the fold adopts next, may follow the head across a gap.
    pub fn advance(
        &mut self,
        headers: &[Header],
        proof: Option<&[u8]>,
    ) -> Result<Option<Finalized>, StoreError> {
        let flow = self.advance_to(headers, proof)?;
        Ok(match flow {
            ControlFlow::Break(_) => None,
            ControlFlow::Continue(finalized) => Some(finalized),
        })
    }

    pub(crate) fn advance_to(
        &mut self,
        headers: &[Header],
        proof: Option<&[u8]>,
    ) -> Result<ControlFlow<u32, Finalized>, StoreError> {
        self.advance_with(headers, proof, Self::verify)
    }

    pub(crate) fn advance_warp(
        &mut self,
        header: &Header,
        proof: &[u8],
        set_id: u64,
    ) -> Result<Option<Finalized>, StoreError> {
        let finalized = self.advance_with(
            core::slice::from_ref(header),
            Some(proof),
            |authorities, mut encoded, target| {
                let _ = u64::decode(&mut encoded)?;
                let commit = (H256::decode(&mut encoded)?, u32::decode(&mut encoded)?);
                if commit != *target || authorities.set_id != set_id {
                    return Err(StoreError::from(sp_blockchain::Error::BadJustification(String::from(
                        "the warp proof was verified under another finalizing authority set or target",
                    ))));
                }
                Ok(proof)
            },
        )?;
        Ok(match finalized {
            ControlFlow::Break(_) => None,
            ControlFlow::Continue(finalized) => Some(finalized),
        })
    }

    pub(crate) fn with_hasher(mut self, hasher: crate::SeedableRandomState) -> Self {
        self.hasher = hasher;
        self
    }

    fn retain_proof(&mut self, block: &Finalized, proof: &[u8]) -> Result<Finalized, StoreError> {
        let head = Finalized::retained(block.header(), &block.hash(), Some(proof), None)?;
        self.head = Head::Finalized(head.clone());
        Ok(head)
    }

    /// Returns the median GRANDPA recorded when a forced change enacted.
    fn append_unverified(
        &mut self,
        finalized: &Finalized,
        witness: Witness<'_>,
    ) -> Result<Option<u32>, StoreError> {
        let finalized = finalized.owned()?;
        let header = finalized.header();
        match &self.head {
            // reason: block files received before a state import fold past its block, which the
            // fold already holds.
            Head::Finalized(head) if header.number <= head.header().number => return Ok(None),
            Head::Finalized(_) => {
                // reason: `append` and `settle` read every header to the checkpoint, so the set
                // they count there is the chain's, and a declaration that differs from it is the
                // chain input's fault; a path skips headers and adopts the declared set instead.
                if let Some(fork) = self.adopting(header.number)
                    && self.checkpoint == Some(fork.block)
                    && (self.set_id != fork.set_id || self.voters.set != fork.voters.set)
                {
                    return Err(StoreError::AuthoritySetMismatch { block: header.number });
                }
                let _ = self.record(header)?;
            }
            Head::HardFork { hash, number } => {
                if header.number != *number || finalized.hash() != *hash {
                    return Err(StoreError::InvalidHeaderPath);
                }
                let _ = self.schedule(header, Tracking::Scheduled)?;
            }
        }
        // A forced successor discards pending rotations after the outgoing set's
        // median, even if their delay expired before the forced signal arrived.
        let discarded = match witness {
            Witness::Grandpa(signing) => signing
                .previous
                .is_some_and(|(previous, end)| previous == self.set_id && header.number > end),
            Witness::Recovery(Recovery::Discard) => true,
            Witness::Recovery(Recovery::Keep) | Witness::Unanchored => false,
        };
        if discarded {
            self.pending = None;
        }
        let mut median = None;
        if let Some((at, change)) = &self.forced
            && *at <= header.number
        {
            let record::DelayKind::Best { median_last_finalized } = change.delay_kind else {
                return Err(StoreError::InvalidAuthorityChanges);
            };
            let next = voters(&change.next_authorities)?;
            match witness {
                Witness::Grandpa(signing) => {
                    if self.set_id.checked_add(1) != Some(signing.id) || next.set != signing.voters
                    {
                        return Err(StoreError::AuthoritySetMismatch { block: *at });
                    }
                }
                Witness::Recovery(_) => {}
                Witness::Unanchored => return Err(StoreError::MissingHardFork { block: *at }),
            }
            median = Some(median_last_finalized);
            self.pending = Some((header.number, next, Arc::clone(change)));
            self.forced = None;
        }
        self.enact(header.number)?;
        self.head = Head::Finalized(finalized);
        Ok(median)
    }

    /// This fold's set in GRANDPA's encoding: its changes pend on the finalized chain only, and
    /// it records no earlier set, whose source is `AUTHORITY_SET_CHANGES`.
    fn recorded(&self) -> record::Record {
        let pending = self.pending.iter().map(|(_, _, change)| record::Node {
            hash: change.canon_hash,
            number: change.canon_height,
            data: (**change).clone(),
            children: Vec::new(),
        });
        record::Record {
            current_authorities: self.voters.list.clone(),
            set_id: self.set_id,
            pending_standard_changes: record::ForkTree {
                roots: pending.collect(),
                best_finalized_number: None,
            },
            pending_forced_changes: self
                .forced
                .iter()
                .map(|(_, change)| (**change).clone())
                .collect(),
            authority_set_changes: Vec::new(),
        }
    }

    /// Keeps in `record` the changes `previous`, GRANDPA's record, holds signalled above this
    /// fold's head on the chain `write` keeps: GRANDPA keeps every pending change over a hard fork,
    /// replacing only the set (`sc-consensus-grandpa` `import.rs:771-809`), and the fold holds
    /// those at or below its head. A block above the head that the store committed, as
    /// `KEY_LOOKUP` records it, or holds, as its import order records it, descends from the head;
    /// a pending change of the fold precedes the changes signalled there on that chain, so they
    /// become its children. Forced changes stay in GRANDPA's order (`authorities.rs:394-401`).
    fn keep_above(
        &self,
        write: &WriteTransaction,
        record: &mut record::Record,
        previous: record::Record,
    ) -> Result<(), StoreError> {
        let head = match &self.head {
            Head::Finalized(head) => head.header().number,
            Head::HardFork { hash: _, number } => *number,
        };
        let chain = Kept {
            head,
            numbers: write.open_table(crate::store::KEY_LOOKUP)?,
            order: write.open_table(crate::changes::ORDER)?,
        };
        let above = chain.nodes(previous.pending_standard_changes.roots)?;
        match record.pending_standard_changes.roots.first_mut() {
            Some(pending) => pending.children.extend(above),
            None => record.pending_standard_changes.roots.extend(above),
        }
        let mut forced = Vec::new();
        for change in previous.pending_forced_changes {
            if chain.keeps(change.canon_height, &change.canon_hash)? {
                forced.push(change);
            }
        }
        forced.append(&mut record.pending_forced_changes);
        forced.sort_unstable_by_key(|change| (change.effective(), change.canon_height));
        record.pending_forced_changes = forced;
        Ok(())
    }

    /// The configured hard fork the fold adopts at block `number`: the next one, where it is
    /// that block's.
    fn adopting(&self, number: u32) -> Option<&Fork> {
        self.forks.get(self.next).filter(|fork| fork.block.1 == number)
    }

    fn advance_with<
        Proof: AsRef<[u8]>,
        F: Fn(&Self, &[u8], &(H256, u32)) -> Result<Proof, StoreError>,
    >(
        &mut self,
        headers: &[Header],
        proof: Option<&[u8]>,
        verify: F,
    ) -> Result<ControlFlow<u32, Finalized>, StoreError> {
        let Some(target) = headers.last() else { return Err(StoreError::InvalidHeaderPath) };
        if let Some(fork) = self.forks.get(self.next)
            && target.number > fork.block.1
        {
            return Err(StoreError::MissingHardFork { block: fork.block.1 });
        }
        if !self.adopts(target.number) && proof.is_none() {
            return Ok(ControlFlow::Break(target.number));
        }
        let mut next = self.clone();
        let (previous, headers) = match &next.head {
            Head::HardFork { hash, number } => {
                let Some((first, rest)) = headers.split_first() else {
                    return Err(StoreError::InvalidHeaderPath);
                };
                let first_hash = first.hash();
                if first_hash != *hash || first.number != *number {
                    return Err(StoreError::InvalidHeaderPath);
                }
                let justification = match proof {
                    Some(proof) if rest.is_empty() => {
                        Some(verify(&next, proof, &(first_hash, first.number))?)
                    }
                    _ => None,
                };
                let _ = next.schedule(first, Tracking::Scheduled)?;
                next.enact(first.number)?;
                let head = Finalized::retained(
                    first,
                    &first_hash,
                    justification.as_ref().map(AsRef::as_ref),
                    None,
                )?;
                next.head = Head::Finalized(head.clone());
                if rest.is_empty() {
                    *self = next;
                    return Ok(ControlFlow::Continue(head));
                }
                ((first_hash, first.number), rest)
            }
            Head::Finalized(head) => ((head.hash(), head.header().number), headers),
        };
        let previous = next.linked(&previous, headers, proof)?;
        for header in headers {
            let folded = next.fold_header(header, target.number, proof, &verify)?;
            if let Some(flow) = folded {
                if matches!(flow, ControlFlow::Continue(_)) {
                    *self = next;
                }
                return Ok(flow);
            }
        }
        // reason: a path without a proof returned above unless it ends on a fork, which record adopts.
        let proof = proof.expect("a path without a proof ended on a hard fork");
        // reason: the linkage loop hashed the target last.
        let hash = previous.0;
        let stored = verify(&next, proof, &(hash, target.number))?;
        next.enact(target.number)?;
        let head = Finalized::retained(target, &hash, Some(stored.as_ref()), None)?;
        next.head = Head::Finalized(head.clone());
        *self = next;
        Ok(ControlFlow::Continue(head))
    }

    /// The last block of `headers`, each the child of the one before and the first of `previous`.
    fn linked(
        &self,
        previous: &(H256, u32),
        headers: &[Header],
        proof: Option<&[u8]>,
    ) -> Result<(H256, u32), StoreError> {
        let mut last = *previous;
        match headers {
            // A justified header above the head's child extends the head across the gap, as a
            // warp proof's fragment does: its justification by the set the fold holds proves it
            // final, and the checks below refuse a change the fold awaits within the gap. The
            // block of the hard fork the fold adopts next crosses it without one: `record`
            // requires the configured hash, which authenticates it as it does the first.
            [header]
                if (proof.is_some() || self.adopts(header.number))
                    && header.number > last.1.saturating_add(1) =>
            {
                last = (header.hash(), header.number);
            }
            _ => {
                for header in headers {
                    extends(&last, header)?;
                    last = (header.hash(), header.number);
                }
            }
        }
        Ok(last)
    }

    /// Folds `header` of a path that ends at block `target`: the flow that ends the path at it,
    /// or `None` where the path goes on.
    fn fold_header<
        Proof: AsRef<[u8]>,
        F: Fn(&Self, &[u8], &(H256, u32)) -> Result<Proof, StoreError>,
    >(
        &mut self,
        header: &Header,
        target: u32,
        proof: Option<&[u8]>,
        verify: &F,
    ) -> Result<Option<ControlFlow<u32, Finalized>>, StoreError> {
        if let Some((at, ..)) = &self.pending
            && (*at < header.number || (*at == header.number && header.number != target))
        {
            if proof.is_none() {
                return Ok(Some(ControlFlow::Break(*at)));
            }
            return Err(StoreError::InvalidHeaderPath);
        }
        let recorded = self.record(header)?;
        if let Some(hash) = recorded {
            // reason: a path ends at or before a configured hard fork, so a fork it records
            // is its target, and the proof is the fork's own justification.
            let stored =
                proof.map(|proof| verify(self, proof, &(hash, header.number))).transpose()?;
            let head =
                Finalized::retained(header, &hash, stored.as_ref().map(AsRef::as_ref), None)?;
            self.enact(header.number)?;
            self.head = Head::Finalized(head.clone());
            return Ok(Some(ControlFlow::Continue(head)));
        }
        if let Some((at, _)) = self.forced
            && at <= header.number
        {
            return Err(StoreError::MissingHardFork { block: at });
        }
        Ok(None)
    }

    /// GRANDPA's wire decoder consumes the entire justification in either form.
    fn verify(&self, proof: &[u8], target: &(H256, u32)) -> Result<Vec<u8>, StoreError> {
        finalizes(proof, target, self.set_id, &self.voters)
    }

    fn enact(&mut self, number: u32) -> Result<(), StoreError> {
        if self.pending.as_ref().is_some_and(|(at, ..)| *at == number) {
            // reason: pending is present at this enactment height.
            let (_, voters, _) = self.pending.take().expect("pending is present at its enactment");
            self.voters = voters;
            let Some(set_id) = self.set_id.checked_add(1) else {
                return Err(StoreError::AuthoritySetOverflow);
            };
            self.set_id = set_id;
        }
        Ok(())
    }

    /// Records the authority changes `header` signals. A configured hard fork adopts its set
    /// and stands for any forced change. An unchanged set retains its pending scheduled change.
    /// The change the block schedules is recorded, and the adopted header is returned.
    fn record(&mut self, header: &Header) -> Result<Option<H256>, StoreError> {
        if self.forks.get(self.next).is_some_and(|fork| fork.block.1 == header.number) {
            // reason: the front fork matched this header number above.
            let Fork { set_id, block, voters } =
                self.forks.get(self.next).expect("the front fork matched this header").clone();
            let hash = header.hash();
            let checkpoint = self.checkpoint == Some(block);
            if block.0 != hash {
                return Err(if checkpoint {
                    StoreError::AuthoritySetMismatch { block: header.number }
                } else {
                    StoreError::BlockHashMismatch { block: header.number, found: hash }
                });
            }
            if voters.kind < self.voters.kind {
                return Err(StoreError::InvalidAuthorityChanges);
            }
            self.next += 1;
            if self.set_id != set_id || self.voters.set != voters.set {
                self.set_id = set_id;
                self.voters = voters;
                self.pending = None;
            }
            // reason: the checkpoint is a header like any other on its path: its own
            // justification finalizes it and a forced change it signals is refused.
            if !checkpoint {
                self.forced = None;
                let _ = self.schedule(header, Tracking::Scheduled)?;
                return Ok(Some(hash));
            }
        }
        if let Some((median, change)) = self.schedule(header, Tracking::Forced)? {
            if self.forced.is_some() {
                return Err(StoreError::InvalidAuthorityChanges);
            }
            let change = pending(
                self.voters.kind,
                header,
                change,
                record::DelayKind::Best { median_last_finalized: median },
            )?;
            self.forced = Some((change.0, change.2));
        }
        Ok(None)
    }

    /// Records the change `header` schedules as pending, and returns its forced change and that
    /// change's median where `tracking` is `Forced`.
    fn schedule(
        &mut self,
        header: &Header,
        tracking: Tracking,
    ) -> Result<Option<(u32, ScheduledChange<u32>)>, StoreError> {
        let (scheduled, forced) = signalled(header, tracking, self.voters.kind);
        if let Some(change) = scheduled {
            if self.pending.is_some() {
                return Err(StoreError::InvalidAuthorityChanges);
            }
            self.pending =
                Some(pending(self.voters.kind, header, change, record::DelayKind::Finalized)?);
        }
        Ok(forced)
    }
}

/// The chain a write keeps above `head`: the blocks it committed, as `KEY_LOOKUP` records them,
/// and those it holds, as their import order records them.
struct Kept<'write> {
    head: u32,
    numbers: redb::Table<'write, [u8; crate::store::blockchain::HASH_BYTES], u32>,
    order: redb::Table<'write, crate::block::Key, u64>,
}

impl Kept<'_> {
    /// Whether this chain keeps the block `number` named `hash` above its head.
    fn keeps(&self, number: u32, hash: &H256) -> Result<bool, StoreError> {
        Ok(number > self.head
            && (self.numbers.get(hash.0)?.is_some_and(|at| at.value() == number)
                || self.order.get(crate::block::Key { number, hash: hash.0 })?.is_some()))
    }

    /// The nodes of `nodes`, GRANDPA's pending changes, that this chain keeps, each with its kept
    /// descendants, and as roots the kept descendants of those at or below the head.
    fn nodes(&self, nodes: Vec<record::Node>) -> Result<Vec<record::Node>, StoreError> {
        // reason: a node's descendants follow it in this walk's order, so building in reverse
        // completes each node's children before it joins its parent.
        let mut found: Vec<(record::Node, Option<usize>)> = Vec::new();
        let mut walk: Vec<_> = nodes.into_iter().rev().map(|node| (node, None)).collect();
        // Bound: each input node enters the stack at most once and each pass pops one.
        while let Some((mut node, parent)) = walk.pop() {
            let children = core::mem::take(&mut node.children);
            let parent = if node.number <= self.head {
                parent
            } else if self.keeps(node.number, &node.hash)? {
                let at = found.len();
                found.push((node, parent));
                Some(at)
            } else {
                continue;
            };
            walk.extend(children.into_iter().rev().map(|child| (child, parent)));
        }
        let mut roots = Vec::new();
        // Bound: each pass removes one kept node until none remain.
        while let Some((mut node, parent)) = found.pop() {
            node.children.reverse();
            match parent.and_then(|at| found.get_mut(at)) {
                Some((above, _)) => above.children.push(node),
                None => roots.push(node),
            }
        }
        roots.reverse();
        Ok(roots)
    }
}

/// The change `header` signals, as the SDK records it pending, with its enactment block and
/// the set it enacts.
fn pending(
    current: Roster,
    header: &Header,
    change: ScheduledChange<u32>,
    delay_kind: record::DelayKind,
) -> Result<(u32, Arc<Authorities>, Arc<record::PendingChange>), StoreError> {
    let change = record::PendingChange {
        next_authorities: change.next_authorities,
        delay: change.delay,
        canon_height: header.number,
        canon_hash: header.hash(),
        delay_kind,
    };
    let Some(at) = change.effective() else { return Err(StoreError::BlockNumberOverflow) };
    let next = voters(&change.next_authorities)?;
    if next.kind < current {
        return Err(StoreError::InvalidAuthorityChanges);
    }
    Ok((at, next, Arc::new(change)))
}

/// A warp proof's fragment: sc-consensus-grandpa's `WarpSyncFragment` (`warp_proof.rs:61-71`),
/// field for field and byte for byte, over the primitive justification.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, parity_scale_codec::Decode, Encode)]
pub struct WarpSyncFragment {
    /// The last block the justification's authority set finalized.
    pub header: Header,
    /// The justification that finalizes the header.
    pub justification: sp_consensus_grandpa::GrandpaJustification<Header>,
}

/// The header and justification byte ranges of an SDK-verified warp proof. Walking the
/// encoding allocates nothing and rejects a trailing byte or a different SCALE structure.
#[derive(Debug)]
pub struct WarpSyncProof<'bytes> {
    bytes: &'bytes [u8],
    remaining: u32,
    form: Form,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Form {
    Raw,
    Tagged,
}

impl<'bytes> WarpSyncProof<'bytes> {
    // AuthoritySignature reserves FF FF, with tag zero escaping that same legacy prefix.
    const ESCAPE: &[u8] = &[0xFF, 0xFF];

    /// Starts walking a nonempty encoded proof, rejecting an invalid fragment-count prefix.
    pub fn try_new(mut bytes: &'bytes [u8]) -> Result<Self, parity_scale_codec::Error> {
        let remaining = Compact::<u32>::decode(&mut bytes)?.0;
        if remaining == 0 {
            return Err(parity_scale_codec::Error::from("empty warp proof"));
        }
        // sc-consensus-grandpa/warp_proof.rs:107 selects one encoding through the last flag.
        let mut probe = Self { bytes, remaining, form: Form::Tagged };
        let form = if probe.all(|fragment| fragment.is_ok()) { Form::Tagged } else { Form::Raw };
        Ok(Self { bytes, remaining, form })
    }

    /// In a mixed proof only tagged classical votes change form for storage.
    pub(crate) fn stored(
        proof: &'bytes [u8],
    ) -> Result<Cow<'bytes, [u8]>, parity_scale_codec::Error> {
        let mut bytes = proof;
        let votes = Self::votes(&mut bytes)?;
        for _ in 0..votes {
            if Self::tagged_vote(&mut bytes)? {
                return Ok(Cow::Borrowed(proof));
            }
        }
        if votes == 0 {
            return Ok(Cow::Borrowed(proof));
        }
        let decoded = GrandpaJustification::<Block>::decode_with_legacy(proof)?;
        Ok(Cow::Owned(decoded.encode_with_legacy()))
    }

    /// The first remaining fragment's block number, without consuming the fragment.
    pub fn first_number(&self) -> Result<u32, parity_scale_codec::Error> {
        let mut bytes = self.bytes;
        let _ = Self::split_off(&mut bytes, size_of::<H256>())?;
        Ok(Compact::<u32>::decode(&mut bytes)?.0)
    }

    /// Whether the SDK verified the tagged encoding of this proof.
    pub fn tagged(&self) -> bool {
        matches!(self.form, Form::Tagged)
    }

    pub(crate) fn form(&self) -> Form {
        self.form
    }

    fn split_off(
        bytes: &mut &'bytes [u8],
        length: usize,
    ) -> Result<&'bytes [u8], parity_scale_codec::Error> {
        let (taken, remaining) = bytes.split_at_checked(length).ok_or("incomplete warp proof")?;
        *bytes = remaining;
        Ok(taken)
    }

    fn header(bytes: &mut &'bytes [u8]) -> Result<&'bytes [u8], parity_scale_codec::Error> {
        let start = *bytes;
        let _ = Self::split_off(bytes, size_of::<H256>())?;
        let _ = Compact::<u32>::decode(bytes)?;
        let _ = Self::split_off(bytes, 2 * size_of::<H256>())?;
        let count = Compact::<u32>::decode(bytes)?.0;
        for _ in 0..count {
            // reason: the SDK does not export DigestItemType; these are DigestItemRef's SCALE tags.
            match u8::decode(bytes)? {
                8 => continue,
                4..=6 => {
                    let _ = Self::split_off(bytes, size_of::<sp_runtime::ConsensusEngineId>())?;
                }
                0 => {}
                _ => {
                    return Err(parity_scale_codec::Error::from(
                        "invalid digest item in warp proof",
                    ));
                }
            }
            let length = Compact::<u32>::decode(bytes)?.0;
            let Ok(length) = usize::try_from(length) else {
                return Err(parity_scale_codec::Error::from("warp item too long"));
            };
            let _ = Self::split_off(bytes, length)?;
        }
        let header = start
            .get(..start.len() - bytes.len())
            .expect("the bytes left are the end of the bytes at the start");
        Ok(header)
    }

    fn votes(bytes: &mut &'bytes [u8]) -> Result<u32, parity_scale_codec::Error> {
        let _ = Self::split_off(bytes, size_of::<u64>() + size_of::<H256>() + size_of::<u32>())?;
        Ok(Compact::<u32>::decode(bytes)?.0)
    }

    fn tagged_vote(bytes: &mut &'bytes [u8]) -> Result<bool, parity_scale_codec::Error> {
        let _ = Self::split_off(bytes, size_of::<H256>() + size_of::<u32>())?;
        if let Some(rest) = bytes.strip_prefix(Self::ESCAPE) {
            *bytes = rest;
            if let Some(raw) = bytes.strip_prefix(&[0]) {
                *bytes = raw;
                if !Self::split_off(bytes, size_of::<ed25519::Signature>())?
                    .starts_with(Self::ESCAPE)
                {
                    return Err(parity_scale_codec::Error::from(
                        "invalid GRANDPA signature escape",
                    ));
                }
            } else {
                let scheme = ConsensusSchemeId::decode(bytes)?;
                let _ = Self::split_off(bytes, scheme.signature_len())?;
            }
        } else {
            let _ = Self::split_off(bytes, size_of::<ed25519::Signature>())?;
        }
        let tag = u8::decode(bytes)?;
        let length = match tag {
            0 => size_of::<ed25519::Public>(),
            1 => {
                let scheme = ConsensusSchemeId::decode(bytes)?;
                if usize::try_from(Compact::<u32>::decode(bytes)?.0) != Ok(scheme.public_len()) {
                    return Err(parity_scale_codec::Error::from("invalid GRANDPA key length"));
                }
                scheme.public_len()
            }
            _ => return Err(parity_scale_codec::Error::from("invalid GRANDPA authority tag")),
        };
        let _ = Self::split_off(bytes, length)?;
        Ok(tag == 1)
    }

    fn justification(
        bytes: &mut &'bytes [u8],
        form: Form,
    ) -> Result<&'bytes [u8], parity_scale_codec::Error> {
        let start = *bytes;
        let votes = Self::votes(bytes)?;
        match form {
            Form::Tagged => {
                for _ in 0..votes {
                    let _ = Self::tagged_vote(bytes)?;
                }
            }
            Form::Raw => {
                let width = size_of::<H256>()
                    + size_of::<u32>()
                    + size_of::<ed25519::Signature>()
                    + size_of::<ed25519::Public>();
                let Ok(votes) = usize::try_from(votes) else {
                    return Err(parity_scale_codec::Error::from("too many warp votes"));
                };
                let length = votes.checked_mul(width).ok_or("warp precommit length overflows")?;
                let _ = Self::split_off(bytes, length)?;
            }
        }
        let ancestors = Compact::<u32>::decode(bytes)?.0;
        for _ in 0..ancestors {
            let _ = Self::header(bytes)?;
        }
        Ok(start.get(..start.len() - bytes.len()).expect("the remainder is a suffix"))
    }

    fn fragment(&mut self) -> Result<(&'bytes [u8], &'bytes [u8]), parity_scale_codec::Error> {
        let header = Self::header(&mut self.bytes)?;
        let proof = Self::justification(&mut self.bytes, self.form)?;
        self.remaining -= 1;
        if self.remaining == 0 {
            let _ = bool::decode(&mut self.bytes)?;
            if !self.bytes.is_empty() {
                return Err(parity_scale_codec::Error::from("trailing warp proof bytes"));
            }
        }
        Ok((header, proof))
    }
}

impl<'bytes> Iterator for WarpSyncProof<'bytes> {
    type Item = Result<(&'bytes [u8], &'bytes [u8]), parity_scale_codec::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let fragment = self.fragment();
        if fragment.is_err() {
            self.remaining = 0;
        }
        Some(fragment)
    }
}

/// The verified justification in GRANDPA's wire and storage form.
pub(crate) fn finalizes(
    proof: &[u8],
    target: &(H256, u32),
    set_id: u64,
    voters: &Authorities,
) -> Result<Vec<u8>, StoreError> {
    let activation = if voters.kind != Roster::Classical { Some(set_id) } else { None };
    let verified = GrandpaJustification::<Block>::decode_and_verify_finalizes_with_activation(
        proof,
        *target,
        set_id,
        &voters.set,
        activation,
    )?;
    Ok(verified.encode_with_legacy())
}

/// Checks an ordinary recovery block against its publisher's signing set.
pub fn verify_recovery(
    header: &Header,
    set_id: u64,
    authorities: &AuthorityList,
    proof: &[u8],
) -> Result<(), StoreError> {
    if signalled(header, Tracking::Forced, Roster::Classical) != (None, None) {
        return Err(StoreError::InvalidCheckpoint);
    }
    let mut seen = std::collections::BTreeSet::new();
    if authorities.is_empty()
        || authorities.iter().any(|(id, weight)| *weight == 0 || !seen.insert(id))
    {
        return Err(StoreError::InvalidAuthorities);
    }
    let proof = GrandpaJustification::<Block>::decode_with_legacy(proof)?;
    if proof.target() != (header.number, header.hash()) {
        return Err(StoreError::InvalidCheckpoint);
    }
    let activation =
        if authorities.iter().any(|(id, _)| id.scheme().is_some()) { Some(set_id) } else { None };
    proof.verify_with_activation(set_id, authorities, activation)?;
    Ok(())
}

/// Whether `header` hands off immediately, as GRANDPA requires for a warp proof.
pub fn schedules(header: &Header) -> bool {
    signalled(header, Tracking::Scheduled, Roster::Classical)
        .0
        .is_some_and(|change| change.delay == 0)
}

/// A forced change with its median last finalized block.
type Forced = Option<(u32, ScheduledChange<u32>)>;

/// Which of a header's GRANDPA signals the fold reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tracking {
    /// The scheduled change only.
    Scheduled,
    /// The scheduled change and the forced change.
    Forced,
}

/// A legacy entry is exactly a 32-byte key and an eight-byte weight. Every tagged key
/// occupies at least 33 bytes (`sc-consensus-grandpa/import.rs:311-313`).
pub(crate) fn decode_authorities(bytes: &[u8]) -> Result<AuthorityList, StoreError> {
    let mut entries = bytes;
    let count = Compact::<u32>::decode(&mut entries)?.0;
    let width = size_of::<ed25519::Public>() + size_of::<u64>();
    if usize::try_from(count).ok().and_then(|count| count.checked_mul(width)) == Some(entries.len())
    {
        return AuthorityId::decode_legacy_weighted_authorities(bytes)
            .ok_or(StoreError::InvalidAuthorities);
    }
    Ok(shukuzo_core::scale::decode_all(bytes)?)
}

/// The SDK's exact finders in canonical-first order (sc-consensus-grandpa/import.rs:314-336).
/// Only the fold knows when a raw change ceases to count. The signal index includes both forms.
fn signalled(
    header: &Header,
    tracking: Tracking,
    roster: Roster,
) -> (Option<ScheduledChange<u32>>, Forced) {
    let mut scheduled = sc_consensus_grandpa::find_scheduled_change::<Block>(header);
    if scheduled.is_none() && roster == Roster::Classical {
        scheduled = sc_consensus_grandpa::find_legacy_change::<u32>(header, false)
            .map(|(_, change)| change);
    }
    if tracking == Tracking::Scheduled {
        return (scheduled, None);
    }
    (scheduled, forced_change(header, roster))
}

fn forced_change(header: &Header, roster: Roster) -> Forced {
    let mut forced = sc_consensus_grandpa::find_forced_change::<Block>(header);
    if forced.is_none() && roster == Roster::Classical {
        forced = sc_consensus_grandpa::find_legacy_change::<u32>(header, true)
            .and_then(|(median, change)| median.map(|number| (number, change)));
    }
    forced
}

/// A decoded header with its selected proof and its admitted original SCALE bytes.
/// The caller keeps its admission reservation until the row and every moved part drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    /// The decoded header.
    pub header: Header,
    /// The header's selected proof.
    pub proof: Option<Vec<u8>>,
    /// The header's original SCALE bytes.
    pub encoded: Vec<u8>,
}

/// The fold at the finalized head, in GRANDPA's own encoding of an authority set
/// (`finality::record`), written in the transaction recording that head.
pub(crate) const AUTHORITY_SET: TableDefinition<'_, (), &[u8]> =
    TableDefinition::new("finalized_authority_set");

/// The authority set changes the store verified itself, each set id and the last block that set
/// finalizes, as GRANDPA's `AuthoritySetChanges` records them (`authorities.rs:629`): those a
/// warp proof the store accepted crossed, those its own commit and SDK finality enacted, and
/// those backfill derives over the kept chain. GRANDPA's separate auxiliary record is not a proof
/// source: this table is the only record of every writer's transitions.
pub(crate) const AUTHORITY_SET_CHANGES: TableDefinition<'_, u64, u32> =
    TableDefinition::new("authority_set_changes");

/// Authenticated GRANDPA signals; source headers and these derived rows share a transaction.
/// Pruning retires gap rows only after block files keep their headers; signals stay with them.
pub(crate) const SIGNALS: TableDefinition<'_, (u32, [u8; 32]), &[u8]> =
    TableDefinition::new("grandpa_signals");

/// The two change logs kept in the original signal table, with untagged keys.
struct LegacySignal {
    median: Option<u32>,
    list: sp_consensus_grandpa::LegacyAuthorityList,
    delay: u32,
}

impl parity_scale_codec::Decode for LegacySignal {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        let median = match u8::decode(input)? {
            1 => None,
            2 => Some(u32::decode(input)?),
            _ => return Err(parity_scale_codec::Error::from("not a GRANDPA change")),
        };
        Ok(Self { median, list: Vec::decode(input)?, delay: u32::decode(input)? })
    }
}

impl Encode for LegacySignal {
    fn encode_to<O: parity_scale_codec::Output + ?Sized>(&self, dest: &mut O) {
        match self.median {
            None => dest.push_byte(1),
            Some(median) => {
                dest.push_byte(2);
                median.encode_to(dest);
            }
        }
        self.list.encode_to(dest);
        self.delay.encode_to(dest);
    }
}

impl LegacySignal {
    fn raw(log: &ConsensusLog<u32>) -> Option<Self> {
        let (median, change) = match log {
            ConsensusLog::ScheduledChange(change) => (None, change),
            ConsensusLog::ForcedChange(median, change) => (Some(*median), change),
            ConsensusLog::OnDisabled(_) | ConsensusLog::Pause(_) | ConsensusLog::Resume(_) => {
                return None;
            }
        };
        let list: Option<_> = change.next_authorities.iter().map(record::legacy).collect();
        Some(Self { median, list: list?, delay: change.delay })
    }

    fn log(self) -> ConsensusLog<u32> {
        let Self { median, list, delay } = self;
        let change = ScheduledChange {
            next_authorities: list.into_iter().map(record::authority).collect(),
            delay,
        };
        match median {
            None => ConsensusLog::ScheduledChange(change),
            Some(median) => ConsensusLog::ForcedChange(median, change),
        }
    }
}

/// The last finalized block and forced enactment that bound a stalled rotation.
pub fn forced_interval(header: &Header) -> Option<(u32, u32)> {
    let (median, change) = forced_change(header, Roster::Classical)?;
    Some((median, header.number.checked_add(change.delay)?))
}

/// Whether a forced successor covered by the checkpoint discarded the pending rotation.
#[derive(Clone, Copy)]
pub(crate) enum Recovery {
    Keep,
    Discard,
}

impl Recovery {
    pub(crate) fn at(forced: &[(u32, u32)], number: u32, checkpoint: u32) -> Self {
        if forced.iter().any(|&(median, at)| median < number && number <= at && at < checkpoint) {
            Self::Discard
        } else {
            Self::Keep
        }
    }
}

/// Collects the block numbers where a hard fork, a signal or an enactment can change the set, and
/// the lowest enactment past `last`, from the signals from `first` through `last`.
pub(crate) fn signal_events(
    signals: &redb::ReadOnlyTable<(u32, [u8; size_of::<H256>()]), &[u8]>,
    first: u32,
    last: u32,
    fork_list: &[AuthoritySetHardFork],
    forced: &mut Vec<(u32, u32)>,
) -> Result<(std::collections::BTreeSet<u32>, Option<u32>), StoreError> {
    let mut events = std::collections::BTreeSet::from([first]);
    events.extend(
        fork_list.iter().map(|hard_fork| hard_fork.block.1).filter(|number| *number <= last),
    );
    let mut until: Option<u32> = None;
    for row in
        signals.range((first, [0; size_of::<H256>()])..=(last, [u8::MAX; size_of::<H256>()]))?
    {
        let (key, value) = row?;
        let number = key.value().0;
        let _ = events.insert(number);
        let logs = record::read_list(&mut value.value(), LegacySignal::log)?;
        for log in logs {
            let (median, delay) = match log {
                ConsensusLog::ScheduledChange(change) => (None, change.delay),
                ConsensusLog::ForcedChange(median, change) => (Some(median), change.delay),
                ConsensusLog::OnDisabled(_) | ConsensusLog::Pause(_) | ConsensusLog::Resume(_) => {
                    continue;
                }
            };
            // The fold checks overflow only for signals it applies. Here we index possible heights.
            let Some(enact) = number.checked_add(delay) else { continue };
            if enact <= last {
                forced.extend(median.map(|end| (end, enact)));
                let _ = events.insert(enact);
            } else {
                until = Some(match until {
                    Some(previous) => previous.min(enact),
                    None => enact,
                });
            }
        }
    }
    Ok((events, until))
}

pub(crate) fn record_signals(write: &WriteTransaction, header: &Header) -> Result<(), StoreError> {
    let (scheduled, forced) = signalled(header, Tracking::Forced, Roster::Classical);
    let signals: Vec<ConsensusLog<u32>> = scheduled
        .map(ConsensusLog::ScheduledChange)
        .into_iter()
        .chain(forced.map(|(median, change)| ConsensusLog::ForcedChange(median, change)))
        .collect();
    if !signals.is_empty() {
        let mut encoded = Vec::new();
        record::write_list(&signals, LegacySignal::raw, &mut encoded);
        let _ = write
            .open_table(SIGNALS)?
            .insert((header.number, header.hash().0), encoded.as_slice())?;
    }
    Ok(())
}

/// Records `changes` in `AUTHORITY_SET_CHANGES`. A change already recorded is recorded again
/// unchanged; a set recorded as ending at another block refuses the write.
pub(crate) fn record_changes<Changes: IntoIterator<Item = (u64, u32)>>(
    write: &WriteTransaction,
    changes: Changes,
) -> Result<(), StoreError> {
    let mut table = write.open_table(AUTHORITY_SET_CHANGES)?;
    for (set_id, block) in changes {
        let recorded = table.get(set_id)?.map(|row| row.value());
        match recorded {
            Some(recorded) if recorded == block => {}
            Some(_) => {
                return Err(StoreError::RecordMismatch);
            }
            None => {
                let _ = table.insert(set_id, block)?;
            }
        }
    }
    Ok(())
}

/// `fold` applied to `authorities` over block `number`, with the set change it enacted there as
/// GRANDPA records it, `(set id, number)`: the fold's set changes only by enacting a change, at
/// most once per path, and `verifying` names the set before it.
pub(crate) fn enacted<T, F: FnOnce(&mut AuthoritySet) -> Result<T, StoreError>>(
    authorities: &mut AuthoritySet,
    number: u32,
    fold: F,
) -> Result<(T, Option<(u64, u32)>), StoreError> {
    let set_id = authorities.verifying(number);
    let folded = fold(authorities)?;
    Ok((folded, if authorities.set_id() != set_id { Some((set_id, number)) } else { None }))
}

/// GRANDPA's record of its set among a client operation's auxiliary writes `aux`, where its
/// state import wrote one.
pub(crate) fn written(aux: &[(Vec<u8>, Option<Vec<u8>>)]) -> Option<&[u8]> {
    aux.iter()
        .rev()
        .find(|(key, _)| key.as_slice() == record::GRANDPA_AUTHORITY_SET)
        .and_then(|(_, value)| value.as_deref())
}

/// Refuses `header` unless it is the child of the block `parent` names by hash and number.
pub(crate) fn extends(parent: &(H256, u32), header: &Header) -> Result<(), StoreError> {
    if parent.1.checked_add(1) != Some(header.number) || parent.0 != header.parent_hash {
        return Err(StoreError::InvalidHeaderPath);
    }
    Ok(())
}

pub mod record;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) fn decoded_row_at(
    number: u32,
    mut payload: Vec<u8>,
    appended: Option<u64>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Row, StoreError> {
    let (encoded, proofs) = file::raw::block_payload(&payload)?;
    let start = encoded.as_ptr().addr() - payload.as_ptr().addr();
    let end = start + encoded.len();
    admission(admit, payload.capacity())?;
    let (header, proof) = decoded_parts(
        encoded,
        appended.unwrap_or(0),
        proofs.filter(|_| appended.is_some()),
        admit,
    )?;
    let header = header_number(header, number)?;
    assert!(end <= payload.len(), "the header lies within the payload it was cut from");
    #[expect(
        clippy::disallowed_methods,
        reason = "start <= end by construction and end <= payload.len(), asserted above"
    )]
    payload.copy_within(start..end, 0);
    payload.truncate(end - start);
    Ok(Row { header, proof, encoded: payload })
}

pub(crate) fn decoded_header(
    encoded: &[u8],
    appended: u64,
    proofs: Option<&[u8]>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Row, StoreError> {
    let (header, proof) = decoded_parts(encoded, appended, proofs, admit)?;
    admission(admit, encoded.len())?;
    Ok(Row { header, proof, encoded: Vec::from(encoded) })
}

fn decoded_parts(
    encoded: &[u8],
    appended: u64,
    proofs: Option<&[u8]>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(Header, Option<Vec<u8>>), StoreError> {
    let header: Header = shukuzo_core::scale::decode_all_with(
        encoded,
        |bytes| admission(admit, bytes),
        crate::error::scale,
    )?;
    let mut selected = None;
    crate::block::proofs(proofs, |added, (engine, proof)| {
        if selected.is_none()
            && added <= appended
            && engine == sp_consensus_grandpa::GRANDPA_ENGINE_ID
        {
            selected = Some(proof);
        }
    })?;
    let proof = selected
        .map(|proof| admission(admit, proof.len()).map(|()| Vec::from(proof)))
        .transpose()?;
    Ok((header, proof))
}

pub(crate) fn admission(
    admit: &mut shukuzo_core::memory::Charge,
    bytes: usize,
) -> Result<(), StoreError> {
    Ok(admit.grow(bytes)?)
}

/// The error of a header whose owned bytes do not fit the address space.
fn header_overflow() -> StoreError {
    StoreError::SizeOverflow
}

pub(crate) fn header_allocation(header: &Header) -> Result<usize, StoreError> {
    let logs = &header.digest.logs;
    let Some(mut total) = logs.capacity().checked_mul(size_of::<sp_runtime::DigestItem>()) else {
        return Err(header_overflow());
    };
    for item in logs {
        let bytes = match item {
            sp_runtime::DigestItem::Other(bytes)
            | sp_runtime::DigestItem::Consensus(_, bytes)
            | sp_runtime::DigestItem::Seal(_, bytes)
            | sp_runtime::DigestItem::PreRuntime(_, bytes) => bytes.capacity(),
            sp_runtime::DigestItem::RuntimeEnvironmentUpdated => 0,
        };
        let Some(sum) = total.checked_add(bytes) else { return Err(header_overflow()) };
        total = sum;
    }
    Ok(total)
}

fn add(values: &[usize]) -> Result<usize, StoreError> {
    let mut total: usize = 0;
    for value in values {
        let Some(sum) = total.checked_add(*value) else { return Err(StoreError::SizeOverflow) };
        total = sum;
    }
    Ok(total)
}
