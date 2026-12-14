//! Ethereum identities committed by native headers. The index names a candidate native header;
//! its digest always decides the full hash, transaction position and duplicate occurrences.
use crate::store::blockchain::Read;
use crate::unfinalized::Imported;
use crate::{Store, StoreError};
use redb::{
    ReadableTable as _, ReadableTableMetadata as _, Table, TableDefinition, WriteTransaction,
};
use shukuzo_core::block::Header;
use shukuzo_core::block::ethereum::{CURRENT_BLOCK, Log, identities, log};
use sp_core::H256;
use sp_runtime::DigestItem;

/// The Ethereum block at the immutable chain genesis. A malformed stored block leaves the genesis
/// uncovered, even when its native header has no digest.
#[derive(Clone)]
pub(crate) enum Genesis {
    Empty,
    Block(std::sync::Arc<shukuzo_core::block::ethereum::Identities>),
    Unavailable,
}

impl Genesis {
    /// pallet-ethereum's `CurrentBlock` in the genesis state, as the runtime's current block reads it.
    pub(crate) fn read(storage: &sp_storage::Storage) -> Self {
        let Some(bytes) = storage.top.get(CURRENT_BLOCK.as_slice()) else { return Self::Empty };
        match identities(bytes) {
            Ok(identities) => Self::Block(std::sync::Arc::new(identities)),
            Err(_) => Self::Unavailable,
        }
    }
}

/// The Ethereum API version declared by this runtime.
pub(crate) fn api_version(code: &crate::runtime::Code) -> Option<u32> {
    code.version().api_version(&sp_core::hashing::blake2_64(b"EthereumRuntimeRPCApi"))
}

/// Which Ethereum identity a caller is finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// An Ethereum block header hash.
    Block,
    /// A signed Ethereum transaction hash.
    Transaction,
}

/// Which retained native branches an Ethereum hash may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Only the canonical best chain.
    Canonical,
    /// Canonical history and retained forks.
    Retained,
}

/// A query over one native publication and the forks it holds.
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    /// No source in the selected history contains the hash.
    Absent,
    /// Some native headers or Ethereum identities in them are unavailable.
    Incomplete,
    /// A unique occurrence in kept sources. Its transaction position is absent for a block.
    Found {
        /// The native header that commits the occurrence.
        native: H256,
        /// The Ethereum transaction index when looking up a transaction.
        position: Option<u32>,
    },
    /// Two different occurrences of the same identity are visible.
    Ambiguous,
}

// The suffix is empty for a finalized header (whose number identifies it), or the displaced
// native hash. Eight hash bytes select candidate headers; the complete digest resolves collisions.
const PREFIX: usize = 8;
const HASH_BYTES: usize = 32;
const CANONICAL_GAP: u8 = 2;
const FORK_GAP: u8 = 4;
const UNDIGESTED: (u8, [u8; PREFIX]) = (6, [0; PREFIX]);
const MAX_RUN_END: &[u8] = &[u8::MAX; size_of::<u32>()];
type Rows<'txn> = Table<'txn, ((u8, [u8; PREFIX]), (u32, &'static [u8])), ()>;
pub(crate) type OccurrenceTable =
    TableDefinition<'static, ((u8, [u8; PREFIX]), (u32, &'static [u8])), ()>;
pub(crate) const OCCURRENCES: OccurrenceTable = TableDefinition::new("ethereum");

impl Target {
    fn tag(self) -> u8 {
        match self {
            Self::Block => 0,
            Self::Transaction => 1,
        }
    }
}

fn prefix(hash: &H256) -> [u8; PREFIX] {
    hash.as_bytes().first_chunk().copied().expect("an Ethereum hash is 32 bytes")
}

fn visit<E>(
    digest: Result<Option<Log<'_>>, parity_scale_codec::Error>,
    mut each: impl FnMut(Target, Option<H256>, Option<u32>) -> Result<(), E>,
) -> Result<(), E> {
    let block = match digest {
        Ok(Some(Log::Hashes { block, transactions })) => {
            each(Target::Block, Some(block), None)?;
            for (index, hash) in transactions.iter().enumerate() {
                each(Target::Transaction, Some(H256(*hash)), Some(position(index)))?;
            }
            return Ok(());
        }
        Ok(Some(Log::Hash(hash))) => {
            each(Target::Block, Some(hash), None)?;
            return each(Target::Transaction, None, None);
        }
        Ok(Some(Log::Block(block))) => {
            each(Target::Block, Some(block.header.hash()), None)?;
            block
        }
        Ok(Some(Log::PreBlock(block))) => {
            each(Target::Block, None, None)?;
            block
        }
        Ok(None) | Err(_) => {
            each(Target::Block, None, None)?;
            return each(Target::Transaction, None, None);
        }
    };
    for (index, transaction) in block.transactions.iter().enumerate() {
        each(Target::Transaction, Some(transaction.hash()), Some(position(index)))?;
    }
    Ok(())
}

fn position(index: usize) -> u32 {
    u32::try_from(index).expect("an Ethereum transaction vector has a SCALE u32 count")
}

pub(crate) fn has_digest(header: &Header) -> bool {
    header.digest.logs().iter().any(|item| {
        matches!(item, DigestItem::Consensus(id, _) | DigestItem::PreRuntime(id, _) if id == b"fron")
    })
}

/// First and last native block of every canonical run without a Frontier digest. Coalescing
/// both neighbors also covers descending backfill and restart reconstruction in hash order.
fn undigested(table: &mut Rows<'_>, number: u32) -> Result<(), StoreError> {
    let pivot = (UNDIGESTED, (number, MAX_RUN_END));
    let previous = table
        .range((UNDIGESTED, (0, &[][..]))..=pivot)?
        .next_back()
        .transpose()?
        .map(|(key, _)| run(&key.value().1))
        .transpose()?;
    if previous.is_some_and(|(_, end)| end >= number) {
        return Ok(());
    }
    let next = table
        .range(pivot..=(UNDIGESTED, (u32::MAX, MAX_RUN_END)))?
        .next()
        .transpose()?
        .map(|(key, _)| run(&key.value().1))
        .transpose()?;
    let mut first = number;
    let mut last = number;
    if let Some((start, end)) = previous
        && end.checked_add(1) == Some(number)
    {
        let _ = table.remove((UNDIGESTED, (start, end.to_be_bytes().as_slice())))?;
        first = start;
    }
    if let Some((start, end)) = next
        && number.checked_add(1) == Some(start)
    {
        let _ = table.remove((UNDIGESTED, (start, end.to_be_bytes().as_slice())))?;
        last = end;
    }
    let _ = table.insert((UNDIGESTED, (first, last.to_be_bytes().as_slice())), ())?;
    Ok(())
}

fn run(row: &(u32, &[u8])) -> Result<(u32, u32), StoreError> {
    let &(first, end) = row;
    let last = u32::from_be_bytes(*end.as_array().ok_or(StoreError::MissingRecord)?);
    if first == 0 || first > last {
        return Err(StoreError::RecordMismatch);
    }
    Ok((first, last))
}

pub(crate) fn record(
    table: &mut Rows<'_>,
    header: &Header,
    displaced: Option<&H256>,
) -> Result<(), StoreError> {
    if header.number == 0 {
        return Ok(());
    }
    let digest = log(&header.digest);
    if displaced.is_none() && matches!(digest, Ok(None)) {
        return undigested(table, header.number);
    }
    let suffix = displaced.map(H256::as_bytes).unwrap_or(&[]);
    visit(digest, |target, hash, _| {
        if let Some(hash) = hash {
            let _ = table.insert(((target.tag(), prefix(&hash)), (header.number, suffix)), ())?;
        } else {
            // Finalized headers and the displaced header inventory only grow. One marker for an
            // uncovered digest in each domain suffices, independent of its historical length.
            let tag = target.tag() + if displaced.is_some() { FORK_GAP } else { CANONICAL_GAP };
            let key = ((tag, [0; PREFIX]), (0, &[][..]));
            if table.get(key)?.is_none() {
                let _ = table.insert(key, ())?;
            }
        }
        Ok(())
    })
}

/// Records the occurrence or coverage gap unless the producing state proves the block predates
/// the Ethereum API.
pub(crate) fn displace(write: &WriteTransaction, block: &Imported) -> Result<(), StoreError> {
    if block.before_ethereum() {
        return Ok(());
    }
    record(&mut write.open_table(OCCURRENCES)?, &block.header, Some(&block.hash))
}

struct Matches {
    target: Target,
    hash: H256,
    answer: Lookup,
}

impl Matches {
    fn found(&mut self, native: &H256, position: Option<u32>) {
        match self.answer {
            Lookup::Found { native: seen, position: at } if *native != seen || position != at => {
                self.answer = Lookup::Ambiguous
            }
            Lookup::Absent | Lookup::Incomplete => {
                self.answer = Lookup::Found { native: *native, position }
            }
            Lookup::Found { native: _, position: _ } | Lookup::Ambiguous => {}
        }
    }
    fn read_genesis(&mut self, native: &H256, genesis: &Genesis) {
        match (genesis, self.target) {
            (Genesis::Unavailable, _) if self.answer == Lookup::Absent => {
                self.answer = Lookup::Incomplete;
            }
            (Genesis::Block(block), Target::Block) if block.block == self.hash => {
                self.found(native, None);
            }
            (Genesis::Block(block), Target::Transaction) => {
                for (index, hash) in block.transactions.iter().enumerate() {
                    if *hash == self.hash {
                        self.found(native, Some(position(index)));
                    }
                }
            }
            (Genesis::Empty | Genesis::Unavailable | Genesis::Block(_), _) => {}
        }
    }

    fn read_held(&mut self, block: &Imported) -> Result<(), StoreError> {
        if block.before_ethereum() {
            return Ok(());
        }
        self.read(&block.hash, &block.header)
    }

    fn read(&mut self, native: &H256, header: &Header) -> Result<(), StoreError> {
        visit(log(&header.digest), |target, hash, position| {
            if target != self.target {
                return Ok(());
            }
            match hash {
                Some(hash) if hash == self.hash => self.found(native, position),
                None if self.answer == Lookup::Absent => self.answer = Lookup::Incomplete,
                Some(_) | None => {}
            }
            Ok(())
        })
    }
}

/// Locates a full Ethereum identity in the selected native history.
/// A miss is conclusive only when that history and its digest coverage are complete.
pub fn lookup(
    store: &Store,
    target: Target,
    hash: &H256,
    scope: Scope,
) -> Result<Lookup, StoreError> {
    let tree = store.tree().read();
    let published = store.core().published.load_full();
    let info = store.info_in(&tree, &published);
    let mut matches = Matches { target, hash: *hash, answer: Lookup::Absent };
    if scope == Scope::Canonical {
        for block in tree.canonical_blocks() {
            matches.read_held(block)?;
        }
    } else {
        for block in tree.blocks() {
            matches.read_held(block)?;
        }
    }
    drop(tree);

    if info.genesis_hash != H256::zero() {
        matches.read_genesis(&info.genesis_hash, store.chain().ethereum_genesis());
    }
    let table = published.read.open_table(OCCURRENCES)?;
    let tag = target.tag();
    let wanted = prefix(hash);
    let read = Read::owned(store);
    for row in table.range(
        ((tag, wanted), (0, &[][..]))..=((tag, wanted), (u32::MAX, &[u8::MAX; HASH_BYTES][..])),
    )? {
        let (key, _) = row?;
        let (_, (number, fork)) = key.value();
        if fork.is_empty() {
            let Some(header) = read.header_at(&published, number)? else {
                return Err(StoreError::MissingRecord);
            };
            matches.read(&header.hash(), &header)?;
        } else if scope == Scope::Retained {
            let displaced = fork.as_array::<HASH_BYTES>().ok_or(StoreError::MissingRecord)?;
            let rows = published.read.open_table(crate::unfinalized::DISPLACED)?;
            let bytes = rows.get(*displaced)?.ok_or(StoreError::MissingRecord)?;
            let header = shukuzo_core::scale::decode_all(bytes.value())?;
            matches.read(&H256(*displaced), &header)?;
        }
        if matches.answer == Lookup::Ambiguous {
            break;
        }
    }
    if matches.answer == Lookup::Absent {
        let numbers = published.key_lookup()?;
        let genesis = u64::from(numbers.get(info.genesis_hash.0)?.is_some());
        let fork_marker = ((tag + FORK_GAP, [0; PREFIX]), (0, &[][..]));
        let canonical_marker = ((tag + CANONICAL_GAP, [0; PREFIX]), (0, &[][..]));
        let forks = scope == Scope::Retained && table.get(fork_marker)?.is_some();
        // reason: the number rows run through the committed head, which a bound commit raises
        // above GRANDPA's.
        let committed = published.published.committed.map(|head| head.number()).unwrap_or(0);
        if numbers.len()? < u64::from(committed) + genesis
            || table.get(canonical_marker)?.is_some()
            || forks
        {
            return Ok(Lookup::Incomplete);
        }
        // The captured publication owns the code history tables and files used here.
        for row in
            table.range((UNDIGESTED, (0, &[][..]))..=(UNDIGESTED, (u32::MAX, MAX_RUN_END)))?
        {
            let (key, _) = row?;
            let (first, last) = run(&key.value().1)?;
            if !crate::code::history::before_ethereum(store, &published, first..=last)? {
                return Ok(Lookup::Incomplete);
            }
        }
    }
    Ok(matches.answer)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use parity_scale_codec::Encode as _;
    use redb::{ReadableTable as _, TableDefinition};
    use sc_client_api::backend::{
        Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
    };
    use shukuzo_core::block::Header;
    use shukuzo_test_support::{generated, history, justification, runtime, spec};
    use sp_blockchain::HeaderBackend as _;
    use sp_consensus_grandpa::AuthorityPair;
    use sp_core::{H256, Pair as _};
    use sp_runtime::DigestItem;
    use sp_state_machine::{Backend as _, StorageCollection};
    use sp_storage::StateVersion;
    use sp_storage::well_known_keys::CODE;

    use crate::Store;
    use crate::ethereum::{
        CANONICAL_GAP, Lookup, OCCURRENCES, OccurrenceTable, PREFIX, Scope, Target, UNDIGESTED,
        lookup, run, undigested,
    };
    use crate::store::backend::tests;

    fn open(path: &Path) -> Arc<Store> {
        let mut fork = spec::small_genesis();
        fork.authorities = vec![(signer().public(), 1)];
        let forks = [fork];
        let store = crate::store::tests::open(path, &forks);
        if store.head().is_none() {
            let (_, storage) = crate::chain::Request::new(
                &spec::small(&forks),
                &runtime::executor(),
                core::num::NonZeroU32::new(32),
                None,
            )
            .unwrap();
            let mut operation = store.begin_operation().unwrap();
            let genesis = store.chain().genesis();
            assert_eq!(
                operation.set_genesis_state(storage, true, StateVersion::V1).unwrap(),
                genesis.state_root
            );
            operation
                .set_block_data(genesis.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            store.commit_operation(operation).unwrap();
        }
        store
    }

    fn signer() -> AuthorityPair {
        AuthorityPair::from_seed(&[1; 32])
    }

    fn import(
        store: &Store,
        parent: &Header,
        changes: StorageCollection,
        digest: Option<DigestItem>,
    ) -> Header {
        let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
        let root = state
            .storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            )
            .0;
        let mut header = history::child(parent, root);
        if let Some(item) = digest {
            header.digest.push(item);
        }
        tests::import(store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        header
    }

    fn finalize(store: &Store, blocks: &[&Header]) {
        let last = blocks.last().unwrap();
        let proof = justification::justification(last, &[signer()], u64::from(last.number), 0);
        tests::finalize(store, blocks, proof.encode(), Vec::new()).unwrap();
    }

    #[track_caller]
    fn assert_miss(store: &Store, scope: Scope, expected: Lookup) {
        for target in [Target::Block, Target::Transaction] {
            assert_eq!(lookup(store, target, &H256::zero(), scope).unwrap(), expected);
        }
    }

    #[test]
    fn adjacent_canonical_runs_coalesce_in_any_load_order() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path());
        for order in [[1, 2, 3], [3, 2, 1], [1, 3, 2], [3, 1, 2], [2, 1, 3], [2, 3, 1]] {
            let write = store.core().db.begin_write().unwrap();
            let mut table = write.open_table(OCCURRENCES).unwrap();
            for number in order.into_iter().chain([2, 5, u32::MAX, u32::MAX - 1]) {
                undigested(&mut table, number).unwrap();
            }
            let runs: Vec<_> = table
                .range((UNDIGESTED, (0, &[][..]))..)
                .unwrap()
                .map(|row| run(&row.unwrap().0.value().1).unwrap())
                .collect();
            assert_eq!(runs, [(1, 3), (5, 5), (u32::MAX - 1, u32::MAX)], "{order:?}");
        }
    }

    #[test]
    fn pre_ethereum_lookups_use_the_producing_runtime_across_finality_and_activation() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path());
        let first = import(&store, store.chain().genesis(), Vec::new(), None);
        assert_miss(&store, Scope::Canonical, Lookup::Absent);

        let version = runtime::version(
            "ethereum",
            2,
            1,
            &[("Core", 4), ("Metadata", 1), ("EthereumRuntimeRPCApi", 6)],
        );
        let evm = runtime::module(&[
            ("Core_version", version.encode()),
            ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ]);
        let upgrade = import(&store, &first, vec![(CODE.to_vec(), Some(evm))], None);
        assert_miss(&store, Scope::Canonical, Lookup::Absent);
        finalize(&store, &[&first, &upgrade]);
        assert_miss(&store, Scope::Canonical, Lookup::Absent);

        let block = H256::repeat_byte(3);
        let transaction = H256::repeat_byte(4);
        let digest = DigestItem::Consensus(*b"fron", (1_u8, block, vec![transaction]).encode());
        let active = import(&store, &upgrade, Vec::new(), Some(digest));
        finalize(&store, &[&active]);
        for (target, hash, position) in
            [(Target::Block, block, None), (Target::Transaction, transaction, Some(0))]
        {
            let expected = Lookup::Found { native: active.hash(), position };
            assert_eq!(lookup(&store, target, &hash, Scope::Canonical).unwrap(), expected);
        }
        assert_miss(&store, Scope::Canonical, Lookup::Absent);

        let uncovered = import(&store, &active, Vec::new(), None);
        assert_miss(&store, Scope::Canonical, Lookup::Incomplete);
        finalize(&store, &[&uncovered]);
        assert_miss(&store, Scope::Canonical, Lookup::Incomplete);
    }

    #[test]
    fn an_old_coverage_index_is_refused_before_writes() {
        const OLD: OccurrenceTable = TableDefinition::new("ethereum/2");
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path());
        let first = import(&store, store.chain().genesis(), Vec::new(), None);
        finalize(&store, &[&first]);
        assert_miss(&store, Scope::Canonical, Lookup::Absent);
        let write = store.core().db.begin_write().unwrap();
        assert!(write.delete_table(OCCURRENCES).unwrap());
        {
            let mut old = write.open_table(OLD).unwrap();
            let _ = old.insert(((CANONICAL_GAP, [0; PREFIX]), (0, &[][..])), ()).unwrap();
        }
        write.commit().unwrap();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(shukuzo_test_utils::wait::START));
        refuse_missing_occurrences(directory.path());
    }

    #[test]
    fn malformed_frontier_digest_leaves_incomplete_coverage_before_and_after_finality() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path());
        let genesis = store.chain().genesis();
        let malformed = DigestItem::Consensus(*b"fron", vec![0]);
        let first = import(&store, genesis, Vec::new(), Some(malformed));
        assert_miss(&store, Scope::Canonical, Lookup::Incomplete);
        finalize(&store, &[&first]);
        assert_miss(&store, Scope::Canonical, Lookup::Incomplete);
    }

    #[test]
    fn a_warp_start_leaves_incomplete_coverage_below_its_target() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, storage) = crate::store::tests::history::warped_store(directory.path());
        let mut headers = vec![store.chain().genesis().clone()];
        for _ in 1..=4 {
            headers.push(history::child(headers.last().unwrap(), headers[0].state_root));
        }
        let target = &headers[4];
        let key = AuthorityPair::from_seed(&generated::SEED);
        let justification = justification::justification(target, core::slice::from_ref(&key), 1, 0);
        let fragment = crate::finality::WarpSyncFragment { header: target.clone(), justification };
        store.warp(&[fragment]).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        for scope in [Scope::Canonical, Scope::Retained] {
            assert_miss(&store, scope, Lookup::Incomplete);
        }
    }

    /// A bound commit writes number rows above GRANDPA's head that outnumber the blocks a bootstrap
    /// lacks below it, and coverage stays incomplete.
    #[test]
    fn a_bound_commit_leaves_coverage_below_a_bootstrap_incomplete() {
        let mut chain = tests::Signed::new();
        chain.blocks_per_file = 4096;
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, mut headers) =
            tests::committed::past_the_bound(&chain, chain.open(directory.path(), None), &[]);
        // One segment more commits the second segment and keeps the blocks above GRANDPA's head
        // below `BACKLOG_BLOCKS`, where an import waits for a drain these tests run themselves.
        for _ in 0..crate::store::SEGMENT_BLOCKS {
            let parent = headers.last().unwrap();
            let (header, changes) = chain.child(
                &store,
                parent,
                (b"stalled", Vec::from(parent.number.to_le_bytes())),
                &[],
            );
            tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
            headers.push(header);
        }
        let (committed, _) = store.head().unwrap();
        let (finalized, _) = store.finalized_head().unwrap();
        assert!(committed >= 2 * finalized, "{committed} {finalized}");
        assert_miss(&store, Scope::Canonical, Lookup::Incomplete);
    }

    #[test]
    fn unmaterialized_header_leaves_incomplete_coverage() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path());
        let parent = store.chain().genesis();
        let header = history::child(parent, parent.state_root);
        let mut operation = store.begin_operation().unwrap();
        operation.set_block_data(header, None, None, None, NewBlockState::Best).unwrap();
        store.commit_operation(operation).unwrap();
        assert_miss(&store, Scope::Canonical, Lookup::Incomplete);
    }

    #[test]
    fn displaced_pre_ethereum_proof_survives_reopen() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path());
        let digest = DigestItem::Other(vec![1]);
        let branch = import(&store, store.chain().genesis(), Vec::new(), Some(digest));
        assert_miss(&store, Scope::Retained, Lookup::Absent);
        drop(store);

        let store = open(directory.path());
        assert_miss(&store, Scope::Retained, Lookup::Absent);
        let first = import(&store, store.chain().genesis(), Vec::new(), None);
        finalize(&store, &[&first]);
        assert_eq!(store.header(branch.hash()).unwrap(), Some(branch));
        assert_miss(&store, Scope::Retained, Lookup::Absent);
        drop(store);
        let store = open(directory.path());
        assert_miss(&store, Scope::Retained, Lookup::Absent);
        assert_miss(&store, Scope::Canonical, Lookup::Absent);
        let write = store.core().db.begin_write().unwrap();
        assert!(write.delete_table(OCCURRENCES).unwrap());
        write.commit().unwrap();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(shukuzo_test_utils::wait::START));
        refuse_missing_occurrences(directory.path());
    }

    fn refuse_missing_occurrences(path: &Path) {
        let pending = path.join("pending");
        std::fs::create_dir_all(&pending).unwrap();
        let sentinel = pending.join("sentinel");
        std::fs::write(&sentinel, b"keep").unwrap();
        let names = ["store.redb", "state.redb"];
        let before = names.map(|name| std::fs::read(path.join(name)).unwrap());
        let result = Store::admit_directory(path, 64 << 20).map(drop);
        assert!(
            matches!(result, Err(crate::StoreError::MissingEntry { name }) if name == "ethereum")
        );
        assert_eq!(std::fs::read(sentinel).unwrap(), b"keep");
        assert_eq!(names.map(|name| std::fs::read(path.join(name)).unwrap()), before);
    }
}
