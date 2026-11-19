use core::{error, fmt};

use hash_db::Prefix;
use parity_scale_codec::{Compact, Decode as _};
use rocksdb::{BlockBasedOptions, ColumnFamilyDescriptor, DB, Options};
use shukuzo_core::block::Header;
use shukuzo_core::scale::ScaleError;
use shukuzo_store::chain::Spec;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{EncodedJustification, Justification};
use std::borrow::Cow;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};

mod parity;
pub(crate) mod reason;
pub mod trie;

const COLUMNS: &[&str] = &[
    "col0", "col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8", "col9", "col10",
    "col11", "col12",
];
const META: u8 = 0;
const STATE: u8 = 1;
const STATE_META: u8 = 2;
const KEY_LOOKUP: u8 = 3;
const HEADER: u8 = 4;
pub(crate) const BODY: u8 = 5;
const JUSTIFICATIONS: u8 = 6;
const TRANSACTION: u8 = 11;
const BODY_INDEX: u8 = 12;
const NON_CANONICAL_JOURNAL: &[u8] = b"noncanonical_journal";
const COLUMN_COUNT: u8 = 13;
const _: () = assert!(COLUMNS.len() == 13, "the SDK's archive has thirteen columns");
/// The length of an SDK lookup key: a four-byte block number and a 32-byte hash.
const KEY_LEN: usize = 36;
/// How many journal records the SDK keeps for one block number.
const JOURNAL_INDEXES: u64 = 32;

/// Reasons an archive source is not opened or read.
#[derive(Debug)]
pub enum ReadError {
    /// The database refused a read.
    Database(rocksdb::Error),
    /// SCALE bytes do not decode.
    Decode(ScaleError),
    /// The operating system refused a file operation.
    Io(std::io::Error),
    /// An index references a record missing from this column.
    Missing(u8),
    /// `ParityDB` refused a read, or the exclusion of its writers.
    Parity(parity_db::Error),
    /// The source is not a full archive this node reads; the reason says why.
    Unsupported(Cow<'static, str>),
}

impl ReadError {
    pub(crate) const fn unsupported(reason: &'static str) -> Self {
        Self::Unsupported(Cow::Borrowed(reason))
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(_) => f.write_str("archive database read failed"),
            Self::Decode(_) => f.write_str("archive SCALE value does not decode"),
            Self::Io(_) => f.write_str("archive I/O failed"),
            Self::Missing(column) => {
                write!(f, "archive index references a missing record in {column}")
            }
            Self::Parity(parity_db::Error::Locked(_)) => f.write_str(reason::EXCLUSION),
            Self::Parity(_) => f.write_str("archive ParityDB read failed"),
            Self::Unsupported(reason) => f.write_str(reason),
        }
    }
}

impl error::Error for ReadError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Database(source) => Some(source),
            Self::Decode(source) => Some(source),
            Self::Io(source) => Some(source),
            Self::Parity(source) => Some(source),
            Self::Missing(_) | Self::Unsupported(_) => None,
        }
    }
}

impl From<ScaleError> for ReadError {
    fn from(source: ScaleError) -> Self {
        Self::Decode(source)
    }
}

impl From<std::io::Error> for ReadError {
    fn from(source: std::io::Error) -> Self {
        Self::Io(source)
    }
}

impl From<rocksdb::Error> for ReadError {
    fn from(source: rocksdb::Error) -> Self {
        Self::Database(source)
    }
}

impl From<parity_db::Error> for ReadError {
    fn from(source: parity_db::Error) -> Self {
        Self::Parity(source)
    }
}

/// An offline SDK source with no write or catch-up surface.
pub struct Db {
    database: Database,
    journal: Journal,
}

/// The non-canonical journal's nodes, copied once into chunks and indexed by hash.
/// Its size follows the source's canonicalization window: the pinned SDK deletes journal
/// records on canonicalization (`substrate/client/state-db/src/noncanonical.rs:393-459`);
/// this reader collects only the records after `last_canonical`.
struct Journal {
    chunks: Vec<Vec<u8>>,
    nodes: Vec<Node>,
    buckets: Box<[usize]>,
    shift: u32,
}

/// Where one journal node lies: its chunk, and its start and length within the chunk.
struct Node {
    hash: H256,
    chunk: u32,
    start: u32,
    length: u32,
}

const _: () = assert!(
    size_of::<Node>() == size_of::<H256>() + 3 * size_of::<u32>(),
    "a journal node is its hash and three words, with no padding",
);

#[derive(Default)]
struct JournalBuilder {
    chunks: Vec<Vec<u8>>,
    nodes: Vec<Node>,
}

/// The size of a journal chunk; a larger node occupies a chunk of its own.
const JOURNAL_CHUNK_BYTES: usize = 64 << 20;
// reason: a node's start within its chunk is a `u32`.
const _: () =
    assert!(matches!(JOURNAL_CHUNK_BYTES.checked_ilog2(), Some(bits) if bits < u32::BITS));

impl JournalBuilder {
    fn insert(&mut self, hash: &H256, value: &[u8]) -> Result<(), ReadError> {
        if self.chunks.last().is_none_or(|chunk| chunk.len() + value.len() > chunk.capacity()) {
            self.chunks.push(Vec::with_capacity(JOURNAL_CHUNK_BYTES.max(value.len())));
        }
        let Ok(chunk) = u32::try_from(self.chunks.len() - 1) else {
            return Err(ReadError::unsupported(reason::JOURNAL));
        };
        // reason: the branch above leaves a last chunk with room for the value.
        let last = self.chunks.last_mut().expect("the journal has a last chunk");
        let (Ok(start), Ok(length)) = (u32::try_from(last.len()), u32::try_from(value.len()))
        else {
            return Err(ReadError::unsupported(reason::JOURNAL));
        };
        last.extend_from_slice(value);
        self.nodes.push(Node { hash: *hash, chunk, start, length });
        Ok(())
    }

    /// Sorts and deduplicates nodes, then indexes their leading ceil(log2(N)) bits, at least one.
    /// Every read checks content against its hash, as sc-state-db keeps its first inserted value.
    fn sort(mut self) -> Journal {
        self.nodes.sort_unstable_by_key(|node| node.hash);
        self.nodes.dedup_by_key(|node| node.hash);
        // reason: the index's growth capacity otherwise stays resident; startup measured 5.53 GB
        // without it and 5.44 GB with it.
        self.nodes.shrink_to_fit();
        let count = self.nodes.len().next_power_of_two().max(2);
        let shift = u64::BITS - count.trailing_zeros();
        let mut buckets = vec![0; count + 1].into_boxed_slice();
        let mut start = 0;
        for (index, node) in self.nodes.iter().enumerate() {
            let end = Journal::bucket(&node.hash, shift) + 1;
            // reason: a bucket is below the count and the buckets are sorted with the hashes.
            buckets
                .get_mut(start..end)
                .expect("the bucket range lies within the index")
                .fill(index);
            start = end;
        }
        buckets
            .get_mut(start..)
            .expect("the last bucket bound lies within the index")
            .fill(self.nodes.len());
        Journal { chunks: self.chunks, nodes: self.nodes, buckets, shift }
    }
}

impl Journal {
    fn bucket(hash: &H256, shift: u32) -> usize {
        // reason: an H256 always contains the eight-byte leading hash prefix.
        let prefix = hash.as_bytes().first_chunk::<8>().expect("an H256 has a prefix");
        // reason: the shift leaves fewer bits than the bucket count, which is a `usize`.
        usize::try_from(u64::from_be_bytes(*prefix).unbounded_shr(shift))
            .expect("a bucket number fits in usize")
    }

    fn get(&self, hash: &H256) -> Option<&[u8]> {
        let bucket = Self::bucket(hash, self.shift);
        let first = *self.buckets.get(bucket).expect("a bucket number is below the count");
        let last = *self.buckets.get(bucket + 1).expect("the buckets end with a closing bound");
        let nodes = self.nodes.get(first..last).expect("bucket bounds lie within the nodes");
        let index = nodes.binary_search_by_key(hash, |node| node.hash).ok()?;
        let &Node { chunk, start, length, hash: _ } =
            nodes.get(index).expect("a found index lies in the nodes");
        let chunk = usize::try_from(chunk).expect("a u32 fits in usize");
        let chunk = self.chunks.get(chunk).expect("a node's chunk is stored");
        let start = usize::try_from(start).expect("a u32 fits in usize");
        let length = usize::try_from(length).expect("a u32 fits in usize");
        Some(chunk.get(start..start + length).expect("a node lies within its chunk"))
    }
}

enum Database {
    Rocks(DB),
    /// The database and, where it reads its source in place, the source's lock, which excludes
    /// the source's writers and drops after the database that reads it.
    Parity((parity_db::Db, Option<fs::File>)),
}

/// An archive's directory, resolved, with the database it holds identified from its entries.
pub struct Source {
    path: PathBuf,
    parity: bool,
}

impl Source {
    /// The archive at `path`, refused where it does not resolve, is not a directory, or holds no
    /// database whose entries name one backend.
    ///
    /// # Errors
    ///
    /// The path's resolution or enumeration error, or the unrecognized identity.
    pub fn resolve(path: &Path) -> Result<Self, ReadError> {
        let path = path.canonicalize()?;
        let parity = parity_source(&path)?;
        Ok(Self { path, parity })
    }
}

impl Db {
    pub fn open<S>(path: &Path, secondary: &Path, chain: &Spec<S>) -> Result<Self, ReadError> {
        let path = path.canonicalize()?;
        let secondary = empty_secondary(&path, secondary)?;
        let parity = parity_source(&path)?;
        let archive = Source { path, parity };
        Self::opened(&archive, &secondary, chain)
    }

    /// The archive `archive` resolved, read through the empty directory `secondary`.
    ///
    /// # Errors
    ///
    /// A secondary that overlaps the source or holds entries, a backend that does not open, and
    /// an archive that is not a full archive of `chain`.
    pub fn open_source<S>(
        archive: &Source,
        secondary: &Path,
        chain: &Spec<S>,
    ) -> Result<Self, ReadError> {
        let secondary = empty_secondary(&archive.path, secondary)?;
        Self::opened(archive, &secondary, chain)
    }

    /// The archive `archive` read through `secondary`, already checked by `empty_secondary`.
    fn opened<S>(archive: &Source, secondary: &Path, chain: &Spec<S>) -> Result<Self, ReadError> {
        let path = &archive.path;
        let database = if archive.parity {
            Database::Parity(parity::open(path, secondary)?)
        } else {
            Database::Rocks(rocks(path, secondary)?)
        };
        let mut source = Self { database, journal: JournalBuilder::default().sort() };
        if source.get(META, b"type")?.as_deref() != Some(b"full") {
            return Err(ReadError::unsupported(reason::METADATA));
        }
        if !matches!(
            source.get(STATE_META, b"mode")?.as_deref(),
            Some(b"archive" | b"archive_canonical")
        ) {
            return Err(ReadError::unsupported(reason::PRUNING));
        }
        let genesis = chain.genesis().hash();
        if source.get(META, b"gen")?.as_deref() != Some(genesis.as_bytes())
            || source.header(&genesis)?.is_none()
        {
            return Err(ReadError::unsupported(reason::CHAIN));
        }
        source.journals()?;
        Ok(source)
    }

    fn journals(&mut self) -> Result<(), ReadError> {
        let Some(bytes) = self.get(STATE_META, b"last_canonical")? else { return Ok(()) };
        let (_, number): (H256, u64) = shukuzo_core::scale::decode_all(&bytes)?;
        let Ok(number) = u32::try_from(number) else {
            return Err(ReadError::unsupported(reason::JOURNAL));
        };
        let mut journal = JournalBuilder::default();
        for block in u64::from(number) + 1..=u64::from(u32::MAX) {
            let mut present = false;
            for index in 0..JOURNAL_INDEXES {
                let key = [
                    block.to_le_bytes().as_slice(),
                    index.to_le_bytes().as_slice(),
                    NON_CANONICAL_JOURNAL,
                ]
                .concat();
                let Some(record) = self.get(STATE_META, &key)? else { continue };
                present = true;
                journal_record(&mut journal, &record)?;
            }
            if !present {
                break;
            }
        }
        self.journal = journal.sort();
        Ok(())
    }

    pub fn hash(&self, number: u32) -> Result<Option<H256>, ReadError> {
        let Some(key) = self.number(number)? else { return Ok(None) };
        Ok(Some(self.stored(&key)?.1))
    }

    pub fn header(&self, hash: &H256) -> Result<Option<Header>, ReadError> {
        let Some(key) = self.lookup(hash)? else { return Ok(None) };
        Ok(Some(self.stored(&key)?.0))
    }

    /// The canonical header and justification, without reading an unauthenticated body.
    pub fn header_with_proof(
        &self,
        number: u32,
    ) -> Result<Option<(Header, Option<EncodedJustification>)>, ReadError> {
        let Some(key) = self.number(number)? else { return Ok(None) };
        Ok(Some((self.stored(&key)?.0, self.proof(&key)?)))
    }

    /// Reads the body, as the network encodes it, through the authenticated header's SDK lookup
    /// key; none when the source holds the block without it, as for the state a sync imported
    /// without its block.
    pub fn body(
        &self,
        finalized: &shukuzo_store::finality::Finalized,
    ) -> Result<Option<Vec<u8>>, ReadError> {
        // reason: the SDK writes a body in its indexed form only for a block whose execution made
        // transaction-index calls (sc-client-db lib.rs:1531-1539), which Subtensor's runtime never
        // makes, so a block without `BODY` holds no body this archive reads.
        self.get(BODY, &lookup_key(finalized.header().number, &finalized.hash()))
    }

    /// The GRANDPA justification of block `hash`, which the source may hold without the block's
    /// body, as for the state a warp sync imported.
    pub fn justification(&self, hash: &H256) -> Result<Option<EncodedJustification>, ReadError> {
        self.lookup(hash)?.map(|key| self.proof(&key)).transpose().map(Option::flatten)
    }

    fn proof(&self, key: &[u8; KEY_LEN]) -> Result<Option<EncodedJustification>, ReadError> {
        let proofs: Option<Vec<Justification>> = self
            .get(JUSTIFICATIONS, key)?
            .map(|bytes| shukuzo_core::scale::decode_all(&bytes))
            .transpose()?;
        Ok(proofs
            .into_iter()
            .flatten()
            .find(|(engine, _)| *engine == sp_consensus_grandpa::GRANDPA_ENGINE_ID)
            .map(|(_, proof)| proof))
    }

    /// The SDK source's claimed finalized header; callers authenticate it independently.
    pub fn finalized_header(&self) -> Result<Header, ReadError> {
        let stored = self.get(META, b"final")?.ok_or(ReadError::unsupported(reason::METADATA))?;
        let Ok(key) = <[u8; KEY_LEN]>::try_from(stored) else {
            return Err(ReadError::unsupported(reason::KEY));
        };
        Ok(self.stored(&key)?.0)
    }

    fn number(&self, number: u32) -> Result<Option<[u8; KEY_LEN]>, ReadError> {
        let Some(bytes) = self.get(KEY_LOOKUP, &number.to_be_bytes())? else { return Ok(None) };
        let Ok(key) = <[u8; KEY_LEN]>::try_from(bytes) else {
            return Err(ReadError::unsupported(reason::KEY));
        };
        if decode_key(&key).0 != number {
            return Err(ReadError::unsupported(reason::HEADER));
        }
        Ok(Some(key))
    }

    /// The header stored under `key`, which must carry its number and hash.
    fn stored(&self, key: &[u8; KEY_LEN]) -> Result<(Header, H256), ReadError> {
        let bytes = self.get(HEADER, key)?.ok_or(ReadError::Missing(HEADER))?;
        let header: Header = shukuzo_core::scale::decode_all(&bytes)?;
        let hash = header.hash();
        if decode_key(key) != (header.number, hash) {
            return Err(ReadError::unsupported(reason::HEADER));
        }
        Ok((header, hash))
    }

    fn lookup(&self, hash: &H256) -> Result<Option<[u8; KEY_LEN]>, ReadError> {
        let Some(bytes) = self.get(KEY_LOOKUP, hash.as_bytes())? else { return Ok(None) };
        let Ok(bytes) = <[u8; KEY_LEN]>::try_from(bytes) else {
            return Err(ReadError::unsupported(reason::KEY));
        };
        let (_, stored) = decode_key(&bytes);
        if stored != *hash {
            return Err(ReadError::unsupported(reason::HEADER));
        }
        Ok(Some(bytes))
    }

    /// Journal hits borrow chunk bytes; persisted hits own their bytes. `RocksDB` keys include the
    /// child keyspace and trie prefix; `ParityDB` and journal keys contain only the hash.
    fn node(
        &self,
        hash: &H256,
        keyspace: &[u8],
        prefix: &Prefix<'_>,
    ) -> Result<Option<Cow<'_, [u8]>>, ReadError> {
        if let Some(value) = self.journal.get(hash) {
            return Ok(Some(Cow::Borrowed(value)));
        }
        let value = match &self.database {
            Database::Rocks(_) => {
                // reason: KeySpacedDB's From<&'static [u8]> bound cannot carry journal borrows.
                let namespaced;
                let key = if keyspace.is_empty() {
                    prefix.0
                } else {
                    namespaced = [keyspace, prefix.0].concat();
                    namespaced.as_slice()
                };
                self.get(STATE, &sp_trie::prefixed_key::<BlakeTwo256>(hash, (key, prefix.1)))?
            }
            Database::Parity(_) => self.get(STATE, hash.as_bytes())?,
        };
        Ok(value.map(Cow::Owned))
    }

    fn get(&self, column: u8, key: &[u8]) -> Result<Option<Vec<u8>>, ReadError> {
        let name = *COLUMNS.get(usize::from(column)).expect("every column number names a column");
        read(name);
        match &self.database {
            Database::Rocks(database) => {
                // reason: open refused a source whose column families differ from COLUMNS.
                let family =
                    database.cf_handle(name).expect("an opened archive has every column family");
                Ok(database.get_pinned_cf(family, key)?.map(|value| Vec::from(&*value)))
            }
            Database::Parity((database, _)) => Ok(database.get(column, key)?),
        }
    }
}

/// Counts one read of the column `name`, for the tests that assert how many reads a lookup makes.
fn read(name: &'static str) {
    cfg_select! {
        test => tests::READS.with_borrow_mut(|reads| *reads.entry(name).or_insert(0) += 1),
        _ => {
            let _ = name;
        }
    }
}

/// Opens a `RocksDB` source as a secondary writing into `secondary`; it never catches up, so it
/// reads the manifest and tables it opened, whatever a running primary writes after.
fn rocks(path: &Path, secondary: &Path) -> Result<DB, ReadError> {
    let mut version = Vec::with_capacity(2);
    let _ = fs::File::open(path.join("db_version"))?.take(2).read_to_end(&mut version)?;
    if version != b"4" {
        return Err(ReadError::unsupported(reason::VERSION));
    }
    let mut options = Options::default();
    options.create_if_missing(false);
    options.create_missing_column_families(false);
    options.set_max_open_files(-1);
    let mut columns = DB::list_cf(&options, path)?;
    columns.sort_unstable();
    let mut expected = Vec::from(COLUMNS);
    expected.push("default");
    expected.sort_unstable();
    if columns != expected {
        return Err(ReadError::unsupported(reason::COLUMNS));
    }
    let mut blocks = BlockBasedOptions::default();
    blocks.disable_cache();
    let columns = columns.into_iter().map(|name| descriptor(name, &blocks));
    Ok(DB::open_cf_descriptors_as_secondary(&options, path, secondary, columns)?)
}

fn descriptor(name: String, blocks: &BlockBasedOptions) -> ColumnFamilyDescriptor {
    let mut options = Options::default();
    options.set_block_based_table_factory(blocks);
    ColumnFamilyDescriptor::new(name, options)
}

/// The directory `secondary` resolved, refused unless it is empty and neither inside the source
/// `path` nor holding it.
fn empty_secondary(path: &Path, secondary: &Path) -> Result<PathBuf, ReadError> {
    let secondary = secondary.canonicalize()?;
    if path.starts_with(&secondary)
        || secondary.starts_with(path)
        || fs::read_dir(&secondary)?.next().transpose()?.is_some()
    {
        return Err(ReadError::unsupported(reason::DIRECTORY));
    }
    Ok(secondary)
}

fn parity_source(path: &Path) -> Result<bool, ReadError> {
    let mut parity = false;
    let mut rocks = false;
    for entry in fs::read_dir(path)? {
        let name = entry?.file_name();
        let name = name.as_encoded_bytes();
        let named = name == b"metadata" || name == b"lock";
        parity |= named || name.starts_with(b"index_") || name.starts_with(b"table_");
        rocks |= name == b"db_version" || name == b"CURRENT" || name.starts_with(b"MANIFEST-");
    }
    if parity == rocks {
        return Err(ReadError::unsupported(reason::IDENTITY));
    }
    Ok(parity)
}

/// Adds a journal record's node content to `journal`. The SDK's record is private; its wire tuple
/// is read in place: `(H256, H256, Vec<(Vec<u8>, Vec<u8>)>, Vec<Vec<u8>>)`.
fn journal_record(journal: &mut JournalBuilder, bytes: &[u8]) -> Result<(), ReadError> {
    let mut input = bytes;
    let _ = <(H256, H256)>::decode(&mut input).map_err(ScaleError::from)?;
    for _ in 0..compact(&mut input)? {
        let key = field(&mut input)?;
        let value = field(&mut input)?;
        let (_, hash) =
            key.split_last_chunk::<32>().ok_or(ReadError::unsupported(reason::JOURNAL))?;
        let hash = H256::from(*hash);
        // SDK reference-only insertions carry no node content.
        if value.is_empty() && hash != BlakeTwo256::hash(&[]) {
            continue;
        }
        journal.insert(&hash, value)?;
    }
    for _ in 0..compact(&mut input)? {
        let _ = field(&mut input)?;
    }
    if !input.is_empty() {
        return Err(ReadError::from(ScaleError::UnexpectedBytes { count: input.len() }));
    }
    Ok(())
}

fn compact(input: &mut &[u8]) -> Result<u32, ScaleError> {
    Ok(Compact::<u32>::decode(input)?.0)
}

/// One SCALE byte vector of a record read in place.
fn field<'input>(input: &mut &'input [u8]) -> Result<&'input [u8], ReadError> {
    let Ok(length) = usize::try_from(compact(input)?) else {
        return Err(ReadError::unsupported(reason::JOURNAL));
    };
    let short = ScaleError::from(parity_scale_codec::Error::from("Not enough data to fill buffer"));
    let (field, rest) = input.split_at_checked(length).ok_or(short)?;
    *input = rest;
    Ok(field)
}

/// The SDK's lookup key of block `number` with `hash`.
fn lookup_key(number: u32, hash: &H256) -> [u8; KEY_LEN] {
    let mut key = [0; KEY_LEN];
    let (head, rest) =
        key.split_first_chunk_mut::<4>().expect("a key starts with four number bytes");
    *head = number.to_be_bytes();
    *rest.first_chunk_mut::<32>().expect("a key ends with a 32-byte hash") = hash.0;
    key
}

fn decode_key(bytes: &[u8; KEY_LEN]) -> (u32, H256) {
    let number = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    (number, H256::from_slice(&bytes[4..]))
}

#[cfg(test)]
pub(crate) mod tests;
