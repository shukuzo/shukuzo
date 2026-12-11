use crate::file::Kind;
use crate::state::kept::FiledBody;
use crate::store::Committed;
use crate::unfinalized::{DISPLACED, Finality, Tree};
use crate::{Store, StoreError, finality};
use redb::{ReadTransaction, TableDefinition, WriteTransaction};
use sc_client_api::backend::AuxStore;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::Entry;
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderBackend, HeaderMetadata, Info};
use sp_core::H256;
use sp_runtime::{Justifications, OpaqueExtrinsic};
use std::sync::Arc;

/// The SDK's auxiliary data, which consensus writes beside blocks: GRANDPA's authority set and
/// voter state.
pub(crate) const AUX: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("aux");

/// Length of a block hash in bytes.
/// The width of a block hash and of a code identity, in bytes.
pub(crate) const HASH_LEN: usize = size_of::<H256>();

/// Applies `writes` in order within `write`; `None` deletes.
pub(crate) fn aux<'writes>(
    write: &WriteTransaction,
    writes: impl IntoIterator<Item = &'writes (Vec<u8>, Option<Vec<u8>>)>,
) -> Result<(), StoreError> {
    let mut table = write.open_table(AUX)?;
    for (key, value) in writes {
        let _ = match value {
            Some(value) => table.insert(key.as_slice(), value.as_slice())?,
            None => table.remove(key.as_slice())?,
        };
    }
    Ok(())
}

/// A finalized block's decoded header and the encoded proofs its row keeps, read at the appended
/// count `appended`: a read at that count or an earlier one selects its proofs here, and a later
/// one reads the row again, which a proof appended since may have changed. The proofs stay encoded
/// until a justifications read, so a header or hash read reads only the header's field.
pub(crate) struct Decoded {
    header: Arc<Header>,
    proofs: Option<Vec<u8>>,
    appended: u64,
}

impl Decoded {
    /// The proofs a read at appended count `appended` holds.
    fn justifications(&self, appended: u64) -> Result<Option<Justifications>, StoreError> {
        crate::block::justifications(self.proofs.as_deref(), appended)
    }
}

/// The store holds the finalized chain and its unfinalized forks.
#[expect(
    clippy::multiple_inherent_impl,
    reason = "the SDK's blockchain reads are one concern, kept in the file that adapts them"
)]
impl Store {
    /// The execution owner has already captured a block lease, independently of the read window.
    pub(crate) fn leased_body(
        &self,
        number: u32,
    ) -> Result<Option<Vec<OpaqueExtrinsic>>, StoreError> {
        let files = self.core.files.read();
        let committed = self.core.published.load_full();
        Read::new(self, files).body_at(&committed, number, None, |encoded, _| {
            Ok(shukuzo_core::scale::decode_all(encoded)?)
        })
    }

    /// Each extrinsic of block `hash`'s kept body through `each`, in order, given its SCALE
    /// encoding as a slice of the body the network encoded, without decoding it; `None` where the
    /// store keeps no body for `hash`.
    pub fn extrinsics<T, F: FnMut(&[u8]) -> T>(
        &self,
        hash: &H256,
        mut each: F,
    ) -> Result<Option<Vec<T>>, StoreError> {
        let files = self.core.files.read();
        Read::new(self, files).encoded_body(hash, |encoded, refuse| {
            let extrinsics = crate::block::extrinsics(encoded, refuse)?;
            let mut mapped = Vec::with_capacity(
                usize::try_from(extrinsics.left()).expect("a body's extrinsic count fits in usize"),
            );
            for extrinsic in extrinsics {
                mapped.push(each(extrinsic?.0));
            }
            Ok(mapped)
        })
    }

    /// Whether the store holds genesis, from its first finalized block on or while the tree holds
    /// it.
    fn holds_genesis(tree: &Tree, published: &Committed) -> bool {
        published.published.authorities.head().is_some() || tree.genesis()
    }

    /// The chain's genesis header, held from the store's first finalized block on; an empty store
    /// holds no block, as the SDK's empty blockchain holds none until its client writes genesis.
    fn genesis(&self) -> Option<&Header> {
        let held = Self::holds_genesis(&self.tree.read(), &self.core.published.load());
        if held { Some(self.chain().genesis()) } else { None }
    }

    /// The number of block `hash`, finalized or unfinalized.
    fn number_of(&self, published: &Committed, hash: &H256) -> Result<Option<u32>, StoreError> {
        let unfinalized = self.unfinalized_number(&self.tree.read(), published, hash);
        if let Some(number) = unfinalized {
            return Ok(Some(number));
        }
        published.finalized_number(hash)
    }

    /// The number of the unfinalized block `hash`, or genesis's, which no `KEY_LOOKUP` row names.
    fn unfinalized_number(&self, tree: &Tree, published: &Committed, hash: &H256) -> Option<u32> {
        if let Some(block) = tree.unfinalized(hash) {
            return Some(block.header.number);
        }
        if self.chain().genesis_hash() == *hash && Self::holds_genesis(tree, published) {
            Some(0)
        } else {
            None
        }
    }

    /// The decoded finalized block `hash`, shared; the map's guard is released on return.
    fn decoded(&self, hash: &H256) -> Option<Arc<Decoded>> {
        self.headers.lock().get(hash).cloned()
    }

    /// The header of `hash` the tree holds or a read decoded, without reading the database.
    fn cached_header(&self, hash: &H256) -> Option<Header> {
        if let Some(block) = self.tree.read().get(hash) {
            return Some(block.header.clone());
        }
        self.decoded(hash).map(|decoded| Header::clone(&decoded.header))
    }

    /// The number of the finalized block `hash` above genesis that a decoded finalized header
    /// names as its parent, which a descending walk reads next; genesis is read by its own hash.
    fn decoded_parent(&self, hash: &H256) -> Option<u32> {
        let headers = self.headers.lock();
        for (_, decoded) in headers.iter() {
            let Some(parent) = decoded.header.number.checked_sub(1).filter(|&parent| parent > 0)
            else {
                continue;
            };
            if decoded.header.parent_hash == *hash {
                return Some(parent);
            }
        }
        None
    }

    /// The hash of block `number`: genesis's, a held canonical block's from the tree, or else
    /// `finalized`'s, the committed block's. One tree guard decides and reads the tree, as a commit
    /// installs its head under the tree's write guard: a block above the guard's base is in its
    /// tree.
    fn hash_by(
        &self,
        number: u32,
        finalized: impl FnOnce() -> Result<Option<H256>, StoreError>,
    ) -> Result<Option<H256>, StoreError> {
        crate::probe::count(crate::probe::Site::HashByNumber, 1);
        if number == 0 {
            return Ok(self.genesis().map(|_| self.chain().genesis_hash()));
        }
        let tree = self.tree.read();
        let published = self.core.published.load();
        if published.published.base().is_none_or(|(base, _)| number > base) {
            return Ok(tree.canonical(number));
        }
        drop((tree, published));
        finalized()
    }

    /// The blockchain info as the SDK client's `chain_info` reports it, from memory alone: the
    /// published finalized head and the unfinalized blocks above it. An empty store answers as the
    /// SDK's empty blockchain does, so its client writes genesis as finalized.
    fn chain_info(&self) -> Info<Block> {
        self.info_in(&self.tree.read(), &self.core.published.load())
    }

    /// `chain_info`'s answer from `tree`, read under its guard.
    pub(crate) fn info_in(&self, tree: &Tree, published: &Committed) -> Info<Block> {
        let head = published.published.finalized().map(|head| (head.hash(), head.number()));
        // reason: the pruning window starts at the finalized head, so its state is kept once
        // the store has committed state.
        let finalized_state = published.published.committed.and(head);
        let Some((finalized_hash, finalized_number)) = head else {
            if tree.genesis() {
                let genesis = self.chain().genesis_hash();
                return Info {
                    best_hash: genesis,
                    best_number: 0,
                    genesis_hash: genesis,
                    finalized_hash: genesis,
                    finalized_number: 0,
                    finalized_state: None,
                    number_leaves: 1,
                    block_gap: None,
                };
            }
            return Info {
                best_hash: H256::zero(),
                best_number: 0,
                genesis_hash: H256::zero(),
                finalized_hash: H256::zero(),
                finalized_number: 0,
                finalized_state: None,
                number_leaves: 0,
                block_gap: None,
            };
        };
        let base = published.published.base().unwrap_or((finalized_number, finalized_hash));
        let (best_number, best_hash) = Self::best_above(tree, &base);
        let number_leaves = tree.leaves().count();
        Info {
            best_hash,
            best_number,
            genesis_hash: self.chain().genesis_hash(),
            finalized_hash,
            finalized_number,
            finalized_state,
            number_leaves,
            // reason: backfill fills below the warp target newest first, so the SDK's gap sync,
            // which only a reported gap starts (`chain_sync.rs:1716`), never runs.
            block_gap: None,
        }
    }

    /// The best-head identity from the same inputs and precedence as SDK chain info.
    pub(crate) fn best_in(&self, tree: &Tree, published: &Committed) -> (u32, H256) {
        if let Some(base) = published.published.base() {
            Self::best_above(tree, &base)
        } else if tree.genesis() {
            (0, self.chain().genesis_hash())
        } else {
            (0, H256::zero())
        }
    }

    fn best_above(tree: &Tree, base: &(u32, H256)) -> (u32, H256) {
        #[expect(
            clippy::disallowed_methods,
            reason = "with no held best block, `sp_blockchain::Info`'s best is the tree's base, as `sc-client-db`'s meta starts it at the last canonical block"
        )]
        tree.best().map_or(*base, |best| (best.header.number, best.hash))
    }

    /// The header of block `hash`, which finality displaced.
    fn displaced(read: &ReadTransaction, hash: &H256) -> Result<Option<Header>, StoreError> {
        crate::probe::count(crate::probe::Site::TableOpened, 1);
        let table = read.open_table(DISPLACED)?;
        let Some(header) = table.get(hash.0)? else { return Ok(None) };
        Ok(Some(shukuzo_core::scale::decode_all(header.value())?))
    }
}

/// SDK reads capture identities under their exclusion owner and release the files lock for I/O.
pub(crate) struct Read<'read> {
    store: &'read Store,
    /// The files lock, released around I/O; none where writing excludes catalogue changes or the
    /// caller's publication owns every identity it names.
    files: Option<parking_lot::Mutex<parking_lot::RwLockReadGuard<'read, ()>>>,
}

impl<'read> Read<'read> {
    pub(crate) fn new(store: &'read Store, files: parking_lot::RwLockReadGuard<'read, ()>) -> Self {
        Self { store, files: Some(parking_lot::Mutex::new(files)) }
    }

    /// A read under writing, or of the publication the caller holds, without the files lock.
    pub(crate) const fn owned(store: &'read Store) -> Self {
        Self { store, files: None }
    }

    fn unlocked<T>(&self, read: impl FnOnce() -> T) -> T {
        match &self.files {
            Some(files) => parking_lot::RwLockReadGuard::unlocked(&mut files.lock(), read),
            None => read(),
        }
    }

    /// The kept header at `number`.
    pub(crate) fn header_at(
        &self,
        published: &Committed,
        number: u32,
    ) -> Result<Option<Header>, StoreError> {
        if number == 0 {
            return Ok(self.store.genesis().cloned());
        }
        let source = finality::capture(
            &self.store.chain().genesis_hash(),
            published.blocks()?,
            &published.published.catalogue,
            number,
            published.published.committed.map(|head| head.number()),
        )?;
        source.map(|source| self.unlocked(|| source.header(number))).transpose()
    }

    /// The finalized header at `(number, hash)`: the authority head, otherwise the decoded
    /// header from its open row or Block file.
    pub(crate) fn finalized_header<'published>(
        &self,
        published: &'published Committed,
        number: u32,
        hash: &H256,
    ) -> Result<Option<either::Either<&'published Header, Arc<Header>>>, StoreError> {
        if let Some(head) = published.published.authorities.head()
            && head.header().number == number
            && head.hash() == *hash
        {
            return Ok(Some(either::Either::Left(head.header())));
        }
        if number == 0 {
            return Ok(self
                .store
                .genesis()
                .cloned()
                .map(|header| either::Either::Right(Arc::new(header))));
        }
        if let Some(decoded) = self.store.decoded(hash) {
            return Ok(Some(either::Either::Right(Arc::clone(&decoded.header))));
        }
        let Some(decoded) = self.finalized_block(published, number, hash)? else {
            return Ok(None);
        };
        crate::probe::count(crate::probe::Site::FinalizedHeaderDecoded, 1);
        Ok(Some(either::Either::Right(Arc::clone(&decoded.header))))
    }

    /// The finalized block `hash` above genesis at `number`, which `KEY_LOOKUP` gave, decoded from
    /// its open row by key, else from the Block file holding `number`, with the proofs a read at
    /// `published`'s appended count holds; the store keeps it decoded.
    fn finalized_block(
        &self,
        published: &Committed,
        number: u32,
        hash: &H256,
    ) -> Result<Option<Arc<Decoded>>, StoreError> {
        let block = match published.blocks()?.get(crate::block::Key { number, hash: hash.0 })? {
            Some(row) => Some(finality::Source::Row(row).block(number)?),
            None => finality::file_source(
                &self.store.chain().genesis_hash(),
                &published.published.catalogue,
                number,
            )
            .map(|held| self.unlocked(|| finality::Source::File(held).block(number)))
            .transpose()?,
        };
        let Some((header, proofs)) = block else { return Ok(None) };
        let decoded = Arc::new(Decoded {
            header: Arc::new(header),
            proofs,
            appended: u64::from(published.published.appended),
        });
        let _ = self.store.headers.lock().insert(*hash, Arc::clone(&decoded));
        Ok(Some(decoded))
    }

    /// `read` over the body of block `hash` as the network encodes it, where the store keeps one,
    /// with the refusal of a malformed body where it is held: a body file's refusal marks the file
    /// damaged.
    pub(crate) fn encoded_body<T>(
        &self,
        hash: &H256,
        read: impl FnOnce(&[u8], crate::block::Refuse) -> Result<T, StoreError>,
    ) -> Result<Option<T>, StoreError> {
        let unfinalized = self.store.tree.read().get(hash).map(Arc::clone);
        if let Some(block) = unfinalized {
            return self.unlocked(|| {
                block.body.as_deref().map(|body| read(body, crate::block::damaged)).transpose()
            });
        }
        let published = self.store.core.published.load_full();
        // reason: the tree guard above found no unfinalized block, so the number is genesis's or a
        // finalized block's.
        let genesis = self.store.chain().genesis_hash() == *hash && self.store.genesis().is_some();
        let number = if genesis { Some(0) } else { published.finalized_number(hash)? };
        let Some(number) = number else { return Ok(None) };
        if !crate::availability::holds_body(self.store, &published.published, number) {
            return Ok(None);
        }
        self.body_at(&published, number, Some(hash), read)
    }

    /// `read` over the kept body at block `number`, finalized, whose hash a read by hash names, as
    /// the network encodes it; `None` where the store holds none, including the bootstrap's
    /// unavailable body. Genesis has the empty body the SDK's genesis block builder gives it
    /// (`substrate/client/chain-spec/src/genesis_block.rs:61-78`).
    fn body_at<T>(
        &self,
        published: &Committed,
        number: u32,
        hash: Option<&H256>,
        read: impl FnOnce(&[u8], crate::block::Refuse) -> Result<T, StoreError>,
    ) -> Result<Option<T>, StoreError> {
        let chain = self.store.chain();
        let holding = published.holding(number);
        let Some(body) = holding.body(chain.blocks_per_file(), hash)? else { return Ok(None) };
        self.unlocked(|| {
            let value = match body {
                either::Either::Left(FiledBody::Genesis) => read(&[0], crate::block::damaged)?,
                either::Either::Left(FiledBody::Changes(file)) => {
                    let genesis = chain.genesis_hash();
                    let ((kind, _), kept) = file.row();
                    let found;
                    let (region, reads) = match file.region() {
                        Some(region) => (&**region, crate::file::raw::Reads::default()),
                        None => {
                            found = file.find(&genesis)?;
                            (&*found.0, found.1)
                        }
                    };
                    let pin = kept.held(&genesis, kind);
                    let workspace = pin.region_bytes(region)?;
                    let mut pages = pin.into_region(region, reads, workspace)?;
                    crate::block::file_body(&mut pages, number, read)?
                }
                either::Either::Left(FiledBody::Snapshot(record)) => {
                    let kind = Kind::Storage(crate::file::Storage::Snapshot(Entry::Extrinsics));
                    let pin = record.held(&chain.genesis_hash(), &kind);
                    let (region, reads) = pin.region()?;
                    let workspace = pin.region_bytes(&region)?;
                    let mut pages = pin.into_region(&region, reads, workspace)?;
                    crate::block::file_body(&mut pages, number, read)?
                }
                either::Either::Right(row) => read(row.value(), crate::block::damaged)?,
            };
            Ok(Some(value))
        })
    }

    /// The hash of block `number`, at or below the finalized head and above genesis: a decoded
    /// block's, which a finalized number names once, else a Block file's header's, hashed once.
    fn finalized_hash(&self, number: u32) -> Result<Option<H256>, StoreError> {
        let decoded = self
            .store
            .headers
            .lock()
            .iter()
            .find(|(_, decoded)| decoded.header.number == number)
            .map(|(hash, _)| *hash);
        if decoded.is_some() {
            return Ok(decoded);
        }
        let published = self.store.core.published.load_full();
        let source = finality::file_source(
            &self.store.chain().genesis_hash(),
            &published.published.catalogue,
            number,
        );
        if let Some(source) = source {
            let appended = u64::from(published.published.appended);
            let (header, proofs) =
                self.unlocked(|| finality::Source::File(source).block(number))?;
            let hash = header.hash();
            // reason: the SDK's block-request handler reads this header by its hash next
            // (`substrate/client/network/sync/src/block_request_handler.rs:362-364`).
            let _ = self
                .store
                .headers
                .lock()
                .insert(hash, Arc::new(Decoded { header: Arc::new(header), proofs, appended }));
            return Ok(Some(hash));
        }
        let committed = published.published.committed.map(|head| head.number());
        Ok(crate::block::at(published.blocks()?, number, committed)?.map(|(hash, _)| hash))
    }
}

impl Read<'_> {
    /// The header of `hash` past the tree and the decoded cache, which the caller checked.
    fn stored_header(&self, hash: &H256) -> Result<Option<Header>, StoreError> {
        let published = self.store.core.published.load_full();
        let number = match self.store.decoded_parent(hash) {
            Some(number) => Some(number),
            None => published.finalized_number(hash)?,
        };
        if let Some(number) = number {
            return Ok(self
                .finalized_header(&published, number, hash)?
                .map(|header| Header::clone(&header)));
        }
        let unfinalized = self.store.unfinalized_number(&self.store.tree.read(), &published, hash);
        let Some(unfinalized) = unfinalized else {
            return Store::displaced(&published.read, hash);
        };
        self.header_at(&published, unfinalized)
    }

    /// The justifications of `hash` past the tree, which the caller checked.
    fn stored_justifications(&self, hash: &H256) -> Result<Option<Justifications>, StoreError> {
        let published = self.store.core.published.load_full();
        let appended = u64::from(published.published.appended);
        let decoded = match self.store.decoded(hash) {
            Some(decoded) if decoded.appended >= appended => Some(decoded),
            Some(_) | None => match published.finalized_number(hash)? {
                Some(number) => self.finalized_block(&published, number, hash)?,
                None => None,
            },
        };
        Ok(decoded.map(|decoded| decoded.justifications(appended)).transpose()?.flatten())
    }

    /// The kept child of `parent_hash`, which has no unfinalized child.
    fn stored_children(&self, parent_hash: &H256) -> Result<Vec<H256>, StoreError> {
        let published = self.store.core.published.load_full();
        let Some(child) =
            self.store.number_of(&published, parent_hash)?.and_then(|number| number.checked_add(1))
        else {
            return Ok(Vec::new());
        };
        Ok(self.header_at(&published, child)?.map(|header| header.hash()).into_iter().collect())
    }
}

impl HeaderBackend<Block> for Read<'_> {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        match self.store.cached_header(&hash) {
            Some(header) => Ok(Some(header)),
            None => Ok(self.stored_header(&hash)?),
        }
    }

    fn info(&self) -> Info<Block> {
        self.store.info()
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        self.store.status(hash)
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.store.number(hash)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        Ok(self.store.hash_by(number, || self.finalized_hash(number))?)
    }
}

impl HeaderMetadata<Block> for Read<'_> {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> sp_blockchain::Result<CachedHeaderMetadata<Block>> {
        if let Some(metadata) = self.store.header_metadata.header_metadata(hash) {
            return Ok(metadata);
        }
        let Some(header) = self.header(hash)? else {
            return Err(sp_blockchain::Error::UnknownBlock(format!(
                "Header was not found in the database: {hash:?}"
            )));
        };
        let metadata = CachedHeaderMetadata::from(&header);
        self.store.header_metadata.insert_header_metadata(hash, metadata.clone());
        Ok(metadata)
    }

    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.store.insert_header_metadata(hash, header_metadata)
    }

    fn remove_header_metadata(&self, hash: H256) {
        self.store.remove_header_metadata(hash)
    }
}

impl sp_blockchain::Backend<Block> for Read<'_> {
    fn body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        Ok(self.encoded_body(&hash, |encoded, _| Ok(shukuzo_core::scale::decode_all(encoded)?))?)
    }

    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        if let Some(block) = self.store.tree.read().unfinalized(&hash) {
            return Ok(block.justifications.clone());
        }
        Ok(self.stored_justifications(&hash)?)
    }

    fn last_finalized(&self) -> sp_blockchain::Result<H256> {
        sp_blockchain::Backend::last_finalized(self.store)
    }

    fn leaves(&self) -> sp_blockchain::Result<Vec<H256>> {
        sp_blockchain::Backend::leaves(self.store)
    }

    fn children(&self, parent_hash: H256) -> sp_blockchain::Result<Vec<H256>> {
        let children = self.store.tree.read().children(&parent_hash);
        if !children.is_empty() {
            return Ok(children);
        }
        Ok(self.stored_children(&parent_hash)?)
    }

    fn indexed_transaction(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        sp_blockchain::Backend::indexed_transaction(self.store, hash)
    }

    fn block_indexed_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        sp_blockchain::Backend::block_indexed_body(self.store, hash)
    }
}

impl HeaderBackend<Block> for Store {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        if let Some(header) = self.cached_header(&hash) {
            return Ok(Some(header));
        }
        let files = self.core.files.read();
        Ok(Read::new(self, files).stored_header(&hash)?)
    }

    fn info(&self) -> Info<Block> {
        self.chain_info()
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        Ok(match self.number(hash)? {
            Some(_) => BlockStatus::InChain,
            None => BlockStatus::Unknown,
        })
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        let published = {
            let tree = self.tree.read();
            if let Some(block) = tree.get(&hash) {
                return Ok(Some(block.header.number));
            }
            let published = self.core.published.load_full();
            if self.chain().genesis_hash() == hash && Self::holds_genesis(&tree, &published) {
                return Ok(Some(0));
            }
            published
        };
        if let Some(number) = published.finalized_number(&hash)? {
            return Ok(Some(number));
        }
        Ok(Self::displaced(&published.read, &hash)?.map(|header| header.number))
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        Ok(self
            .hash_by(number, || Read::new(self, self.core.files.read()).finalized_hash(number))?)
    }
}

/// Header metadata is cached as `sc-client-db` caches it (`substrate/client/db/src/lib.rs:793-827`):
/// a read inserts what it found, and the client inserts and removes its own.
impl HeaderMetadata<Block> for Store {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> sp_blockchain::Result<CachedHeaderMetadata<Block>> {
        if let Some(metadata) = self.header_metadata.header_metadata(hash) {
            return Ok(metadata);
        }
        let files = self.core.files.read();
        Read::new(self, files).header_metadata(hash)
    }

    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.header_metadata.insert_header_metadata(hash, header_metadata);
    }

    fn remove_header_metadata(&self, hash: H256) {
        self.header_metadata.remove_header_metadata(hash);
    }
}

impl sp_blockchain::Backend<Block> for Store {
    fn body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        let files = self.core.files.read();
        sp_blockchain::Backend::body(&Read::new(self, files), hash)
    }

    /// The kept justification is GRANDPA's, the one engine whose justifications the store keeps.
    /// A displaced block has none, pinned or not, as `sc-client-db` loads only a pinned displaced
    /// block's body before pruning it (`substrate/client/db/src/lib.rs:1948-1958`).
    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        if let Some(block) = self.tree.read().unfinalized(&hash) {
            return Ok(block.justifications.clone());
        }
        let files = self.core.files.read();
        Ok(Read::new(self, files).stored_justifications(&hash)?)
    }

    fn last_finalized(&self) -> sp_blockchain::Result<H256> {
        Ok(self.chain_info().finalized_hash)
    }

    fn leaves(&self) -> sp_blockchain::Result<Vec<H256>> {
        let tree = self.tree.read();
        let published = self.core.published.load();
        if self.info_in(&tree, &published).number_leaves == 0 {
            return Ok(Vec::new());
        }
        Ok(tree.leaves().hashes())
    }

    /// A kept block's kept child, then the unfinalized children of the finalized head or of an
    /// unfinalized block.
    fn children(&self, parent_hash: H256) -> sp_blockchain::Result<Vec<H256>> {
        let children = self.tree.read().children(&parent_hash);
        if !children.is_empty() {
            return Ok(children);
        }
        let files = self.core.files.read();
        Ok(Read::new(self, files).stored_children(&parent_hash)?)
    }

    /// The store keeps no transaction index: execution never indexes Subtensor's extrinsics.
    fn indexed_transaction(&self, _: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        Ok(None)
    }

    /// `None`, as `sc-client-db` answers for a block imported without index operations.
    fn block_indexed_body(&self, _: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        Ok(None)
    }
}

/// Auxiliary writes commit with their own operation, as `sc-client-db` commits them, unflushed, so
/// the next flushed commit flushes them with every block before it, and a crash recovers both to
/// the same commit.
impl AuxStore for Store {
    fn insert_aux<
        'items,
        'deleted: 'items,
        'pairs: 'items,
        I: IntoIterator<Item = &'items (&'pairs [u8], &'pairs [u8])>,
        D: IntoIterator<Item = &'items &'deleted [u8]>,
    >(
        &self,
        insert: I,
        delete: D,
    ) -> sp_blockchain::Result<()> {
        let writes: Vec<_> = insert
            .into_iter()
            .map(|(key, value)| (Vec::from(*key), Some(Vec::from(*value))))
            .chain(delete.into_iter().map(|key| (Vec::from(*key), None)))
            .collect();
        Ok(self
            .write_held(&writes, None, None, |tree, head| {
                tree.update(None, Finality::None, None, head.as_ref().map(|(_, hash)| hash))
            })
            .map_err(|error| self.core.failed(error))?)
    }

    // plainstyle-allow(accessor-prefix): `AuxStore` declares the method as `get_aux`.
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        let published = self.core.published.load();
        crate::probe::count(crate::probe::Site::TableOpened, 1);
        let table = published.read.open_table(AUX).map_err(StoreError::from)?;
        Ok(table.get(key).map_err(StoreError::from)?.map(|value| Vec::from(value.value())))
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::sync::Arc;

    use redb::ReadableDatabase as _;
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _};
    use sp_blockchain::{
        Backend as _, CachedHeaderMetadata, HeaderBackend as _, HeaderMetadata as _,
    };

    use crate::store::backend::tests::{Signed, finalize, held_chain, import};
    use crate::store::tests::open;

    /// The SDK's block-request handler reads a block's hash by its number, then its header by
    /// that hash (`substrate/client/network/sync/src/block_request_handler.rs:362-364`): the header
    /// a closed block's hash read decoded answers the header read, which opens no block file.
    #[test]
    fn closed_hash_read_keeps_its_header() {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held_chain(&chain, &store, 40);
        finalize(
            &store,
            &headers.iter().collect::<Vec<_>>(),
            chain.justify(headers.last().unwrap()),
            Vec::new(),
        )
        .unwrap();
        store.close_all().unwrap();
        let header = &headers[10];
        let kind = crate::file::Kind::Chain(crate::file::Chain::Block);
        let file = store
            .core
            .published
            .load()
            .published
            .catalogue
            .range(&kind, ..=header.number)
            .next_back()
            .unwrap()
            .1
            .record()
            .file
            .hash();
        store.headers.lock().clear();
        let reads = crate::file::raw::tests::reads::reset([&store.pool, &store.closing_pool], 4);
        assert_eq!(store.hash(header.number).unwrap(), Some(header.hash()));
        let opened = reads.of(file).opens;
        assert!(opened > 0, "the hash read opens the block file");
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        assert_eq!(reads.of(file).opens, opened, "the header read opens no block file");
    }

    /// A finalized chain of 40 blocks, the last justified, closed into block files when `closed`.
    fn decoded_chain(
        closed: bool,
    ) -> (
        Signed,
        shukuzo_test_utils::directory::Scratch,
        Arc<crate::Store>,
        Vec<shukuzo_core::block::Header>,
    ) {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let headers = held_chain(&chain, &store, 40);
        finalize(
            &store,
            &headers.iter().collect::<Vec<_>>(),
            chain.justify(headers.last().unwrap()),
            Vec::new(),
        )
        .unwrap();
        if closed {
            store.close_all().unwrap();
        }
        (chain, directory, store, headers)
    }

    /// The opens of the block file holding block `number`.
    fn block_file_opens(
        store: &crate::Store,
        reads: &crate::file::raw::tests::reads::Sink,
        number: u32,
    ) -> usize {
        let kind = crate::file::Kind::Chain(crate::file::Chain::Block);
        let file = store
            .core
            .published
            .load()
            .published
            .catalogue
            .range(&kind, ..=number)
            .next_back()
            .unwrap()
            .1
            .record()
            .file
            .hash();
        reads.of(file).opens
    }

    /// A block's justifications live in its header's row: a closed block's header and its
    /// justifications, read in either order, open its block file once.
    #[test]
    fn closed_header_and_justifications_read_the_row_once() {
        let (chain, _directory, store, headers) = decoded_chain(true);
        let header = &headers[10];
        let proof = chain.justify(header);
        store
            .append_justification(
                header.hash(),
                (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone()),
            )
            .unwrap();
        let expected = Some(sp_runtime::Justifications::from((
            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
            proof,
        )));
        for header_first in [true, false] {
            store.headers.lock().clear();
            let reads =
                crate::file::raw::tests::reads::reset([&store.pool, &store.closing_pool], 4);
            let mut opened = None;
            for header_read in [header_first, !header_first] {
                if header_read {
                    assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
                } else {
                    assert_eq!(store.justifications(header.hash()).unwrap(), expected);
                }
                let opens = block_file_opens(&store, &reads, header.number);
                assert!(opens > 0, "the first read opens the block file");
                assert_eq!(
                    *opened.get_or_insert(opens),
                    opens,
                    "the second read opens no block file"
                );
            }
        }
    }

    /// GRANDPA justifications can arrive after a block's header was decoded: a justification
    /// appended to a finalized block, in an open row or a block file, is read after its header
    /// and its absence were, never the earlier absence.
    #[test]
    fn appended_justification_replaces_a_decoded_absence() {
        for closed in [false, true] {
            let (chain, _directory, store, headers) = decoded_chain(closed);
            let header = &headers[10];
            assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
            assert_eq!(store.justifications(header.hash()).unwrap(), None);
            let proof = chain.justify(header);
            store
                .append_justification(
                    header.hash(),
                    (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone()),
                )
                .unwrap();
            assert_eq!(
                store.justifications(header.hash()).unwrap(),
                Some(sp_runtime::Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    proof,
                ))),
                "closed {closed}"
            );
            assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        }
    }

    /// A closed block's header decoded by its hash answers the read of its hash by its number,
    /// which opens no block file and hashes no header.
    #[test]
    fn closed_hash_by_number_reads_the_decoded_header() {
        let (_chain, _directory, store, headers) = decoded_chain(true);
        let header = &headers[10];
        store.headers.lock().clear();
        let reads = crate::file::raw::tests::reads::reset([&store.pool, &store.closing_pool], 4);
        assert_eq!(store.header(header.hash()).unwrap().as_ref(), Some(header));
        let opened = block_file_opens(&store, &reads, header.number);
        assert!(opened > 0, "the header read opens the block file");
        assert_eq!(store.hash(header.number).unwrap(), Some(header.hash()));
        assert_eq!(
            block_file_opens(&store, &reads, header.number),
            opened,
            "the hash read opens no block file"
        );
    }

    /// A decoded genesis, which a justifications read keeps where KEY_LOOKUP names genesis,
    /// names no block as its parent: the header read of its parent hash answers none, as it does
    /// before genesis is decoded.
    #[test]
    fn genesis_parent_names_no_header_after_genesis_is_decoded() {
        let (_chain, _directory, store, _headers) = decoded_chain(true);
        let genesis = store.header(store.chain().genesis_hash()).unwrap().unwrap();
        assert_eq!(store.header(genesis.parent_hash).unwrap(), None);
        let _ = store.headers.lock().insert(
            genesis.hash(),
            Arc::new(super::Decoded {
                header: Arc::new(genesis.clone()),
                proofs: None,
                appended: 0,
            }),
        );
        assert_eq!(store.header(genesis.parent_hash).unwrap(), None);
    }

    #[test]
    fn finality_header_backend_failure_keeps_its_class() {
        use crate::store::KEY_LOOKUP;
        use crate::{ErrorKind, Unfinalized};
        use sp_core::H256;
        use sp_storage::StateVersion;

        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let parent = &signed.headers[0];
        let (left, writes) = signed.child(&store, parent, (b"left", vec![1]), &[]);
        import(
            &store,
            &left,
            writes.clone(),
            Vec::new(),
            sc_client_api::backend::NewBlockState::Best,
        )
        .unwrap();
        let (right, right_writes) = signed.child(&store, parent, (b"right", vec![2]), &[]);
        import(
            &store,
            &right,
            right_writes,
            Vec::new(),
            sc_client_api::backend::NewBlockState::Normal,
        )
        .unwrap();
        let (tip, tip_writes) = signed.child(&store, &right, (b"tip", vec![3]), &[]);
        import(&store, &tip, tip_writes, Vec::new(), sc_client_api::backend::NewBlockState::Best)
            .unwrap();
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(&left), Some(&signed.justify(&left)))
            .unwrap()
            .unwrap();
        let mut metadata = CachedHeaderMetadata::from(&tip);
        metadata.parent = H256::repeat_byte(99);
        store.insert_header_metadata(tip.hash(), metadata);
        let write = store.core.db.begin_write().unwrap();
        let _ = write.delete_table(KEY_LOOKUP).unwrap();
        write.commit().unwrap();
        // reason: the table is deleted outside a store commit, so reads see it once published.
        store.core.install(store.core.opened(store.core.facts()).unwrap());
        let _import = store.import_lock().write();
        let error = store
            .commit(
                crate::Candidate {
                    changes: Unfinalized::new(left, writes, Vec::new(), StateVersion::V1),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V0,
                },
                &finalized,
            )
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Backend, "{}", shukuzo_core::error::report(&error));
    }

    /// `info` and `hash` of a canonical number, read while finality waits for the tree, each answer
    /// from one side of it: neither pairs one side's finalized head with the other's tree.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test bounds waiting for a committed row")]
    fn info_and_hash_pair_the_finalized_head_with_its_tree() {
        use sp_consensus_grandpa::GRANDPA_ENGINE_ID;

        let signed = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = signed.open(directory.path(), None);
        let parent = &signed.headers[0];
        let (left, writes) = signed.child(&store, parent, (b"left", vec![1]), &[]);
        import(&store, &left, writes, Vec::new(), sc_client_api::backend::NewBlockState::Normal)
            .unwrap();
        let (right, writes) = signed.child(&store, parent, (b"right", vec![2]), &[]);
        import(&store, &right, writes, Vec::new(), sc_client_api::backend::NewBlockState::Best)
            .unwrap();
        let old = store.info();
        assert_eq!(old.best_hash, right.hash());
        let pool = rayon::ThreadPoolBuilder::new().num_threads(3).build().unwrap();
        let parked = store.tree.read();
        let writer = Arc::clone(&store);
        let finalized = left.clone();
        let justification = signed.justify(&left);
        let (committed, commit) = std::sync::mpsc::sync_channel(1);
        pool.spawn(move || {
            let _import = writer.import_lock().write();
            let mut operation = writer.begin_operation().unwrap();
            operation
                .mark_finalized(finalized.hash(), Some((GRANDPA_ENGINE_ID, justification)))
                .unwrap();
            operation.mark_head(finalized.hash()).unwrap();
            committed.send(writer.commit_operation(operation)).unwrap();
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let read = store.core.db.begin_read().unwrap();
            let finalized =
                read.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value();
            if finalized == (left.number, left.hash().0) && store.tree.try_read().is_none() {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "finality did not commit");
            std::thread::yield_now();
        }
        let captured = store.core.published.load_full();
        let paired = store.core.published.load().published.authorities.head().unwrap().hash()
            == old.finalized_hash;
        let reader = Arc::clone(&store);
        let (entered, entering) = std::sync::mpsc::sync_channel(1);
        let (answered, answer) = std::sync::mpsc::sync_channel(1);
        pool.spawn(move || {
            entered.send(()).unwrap();
            answered.send(reader.info()).unwrap();
        });
        let hasher = Arc::clone(&store);
        let number = left.number;
        let (hashing, hash_entering) = std::sync::mpsc::sync_channel(1);
        let (hashed, hash) = std::sync::mpsc::sync_channel(1);
        pool.spawn(move || {
            hashing.send(()).unwrap();
            hashed.send(sp_blockchain::HeaderBackend::hash(&*hasher, number).unwrap()).unwrap();
        });
        entering.recv_timeout(Duration::from_secs(5)).unwrap();
        hash_entering.recv_timeout(Duration::from_secs(5)).unwrap();
        let blocked = answer.recv_timeout(Duration::from_millis(20));
        let hash_blocked = hash.recv_timeout(Duration::from_millis(20));
        drop(parked);
        commit.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let observed = answer.recv_timeout(Duration::from_secs(5)).unwrap();
        let observed_hash = hash.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(blocked, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
        assert!(matches!(hash_blocked, Err(std::sync::mpsc::RecvTimeoutError::Timeout)));
        assert_eq!(
            captured.published.committed,
            Some(crate::store::CommittedHead::new(old.finalized_number, &old.finalized_hash))
        );
        assert_eq!(
            store.core.published.load().published.committed,
            Some(crate::store::CommittedHead::new(left.number, &left.hash()))
        );
        assert!(paired, "finalized head is exposed before its tree update");
        let new = store.info();
        assert_eq!(new.finalized_hash, left.hash());
        assert_eq!(new.best_hash, left.hash());
        assert!(
            observed == old || observed == new,
            "Info mixed the finalized head with a different tree: {observed:?}"
        );
        // reason: the number is canonical on both sides of finality, `right` best before it and
        // `left` finalized after, so its hash is one of them and never absent.
        assert!(
            observed_hash == Some(right.hash()) || observed_hash == Some(left.hash()),
            "hash mixed the finalized head with a different tree: {observed_hash:?}"
        );
    }

    /// `info` reads only the published heads, so it answers while a commit holds the publication
    /// lock across its database commit.
    #[test]
    fn info_does_not_wait_for_commits() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let expected = store.info();
        let publishing = store.overlay.write();
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let reader = Arc::clone(&store);
        store.pool.spawn(move || {
            sender.send(reader.info()).unwrap();
        });
        let answer = receiver.recv_timeout(Duration::from_secs(5));
        drop(publishing);
        assert_eq!(answer.unwrap(), expected);
    }
}
