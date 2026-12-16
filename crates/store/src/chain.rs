//! The chain a store follows and its fixed parameters.

use core::fmt;
use core::num::NonZeroU32;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};
use redb::{ReadableTable as _, WriteTransaction};
use sc_client_api::{BadBlocks, ForkBlocks};
use serde::Deserialize;
use serde::de::{DeserializeOwned, Error as _, IgnoredAny};
use serde_json::value::RawValue;
use shukuzo_core::block::Header;
use shukuzo_executor::Executor;
use sp_consensus_grandpa::AuthorityList;
use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};
use sp_core::{Bytes, H256};
use sp_runtime::Digest;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{
    ChildInfo, StateVersion, Storage, StorageChild, StorageData, StorageKey, StorageMap,
};
use sp_trie::TrieConfiguration as _;

use crate::chain::extension::Extension;
use crate::finality::{AuthoritySet, record};
use crate::runtime::Code;
use crate::{ChainInput, StoreError};

pub mod extension;

#[cfg(test)]
pub(crate) mod tests;

/// Every field a Subtensor chain spec may hold: sc-chain-spec's `ClientSpec` and its `RawGenesis`
/// (`chain_spec.rs:204-210,280-313`), the extensions Subtensor declares
/// (`node/src/chain_spec/mod.rs`) and Shukuzo's own. Any other key refuses, naming it, so a
/// misspelt `shukuzo` cannot load as a spec that declares no hard forks. The store builds the raw
/// genesis storage alone; the service's own chain spec load reads the whole document first, and
/// the node's load reads the values of the client fields the store only requires.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Document<'raw> {
    name: String,
    id: String,
    #[serde(rename = "chainType")]
    #[expect(dead_code, reason = "serde accepts this client key under deny_unknown_fields")]
    chain_type: Option<IgnoredAny>,
    #[serde(rename = "bootNodes")]
    #[expect(dead_code, reason = "serde accepts this client key under deny_unknown_fields")]
    boot_nodes: IgnoredAny,
    #[serde(rename = "telemetryEndpoints")]
    #[expect(dead_code, reason = "serde accepts this client key under deny_unknown_fields")]
    telemetry_endpoints: Option<IgnoredAny>,
    #[serde(rename = "protocolId")]
    #[expect(dead_code, reason = "serde accepts this client key under deny_unknown_fields")]
    protocol_id: Option<IgnoredAny>,
    // reason: sc-chain-spec keeps the retired key as a unit read only for backward
    // compatibility (`chain_spec.rs:300-303`), so `null` loads and any other value refuses.
    #[serde(rename = "consensusEngine", default)]
    #[expect(dead_code, reason = "serde requires null when the retired key is present")]
    consensus_engine: (),
    #[serde(default)]
    fork_id: Option<String>,
    properties: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    code_substitutes: BTreeMap<String, Bytes>,
    #[serde(borrow)]
    genesis: &'raw RawValue,
    shukuzo: Option<Declaration>,
    grandpa_warp_sync_checkpoint: Option<GrandpaWarpSyncCheckpoint>,
    fork_blocks: ForkBlocks<shukuzo_core::block::Block>,
    bad_blocks: BadBlocks<shukuzo_core::block::Block>,
}

/// sc-chain-spec's externally tagged `Genesis` (`chain_spec.rs:263-274`) with the one form the
/// store builds, which refuses a repeated `raw` key as the SDK's does.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Genesis {
    Raw(RawGenesis),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawGenesis {
    top: BTreeMap<StorageKey, StorageData>,
    children_default: BTreeMap<StorageKey, BTreeMap<StorageKey, StorageData>>,
}

impl RawGenesis {
    /// The storage sc-chain-spec's `assimilate_storage` builds from raw genesis
    /// (`chain_spec.rs:156-167`): each default child trie under its unprefixed key.
    fn storage(self) -> Storage {
        let mut storage = Storage {
            top: self.top.into_iter().map(|(key, value)| (key.0, value.0)).collect(),
            ..Storage::default()
        };
        for (key, data) in self.children_default {
            let child = StorageChild {
                data: data.into_iter().map(|(field, value)| (field.0, value.0)).collect(),
                child_info: ChildInfo::new_default(&key.0),
            };
            let _ = storage.children_default.insert(key.0, child);
        }
        storage
    }
}

/// Subtensor's trusted checkpoint: a finalized header that schedules an authority set change, and
/// the authority set that finalized it, each SCALE-encoded as `0x`-prefixed hex.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GrandpaWarpSyncCheckpoint {
    finalized_block_header: String,
    grandpa_authority_set: String,
}

fn decode_checkpoint(hex: &str) -> Result<Vec<u8>, StoreError> {
    let Some(digits) = hex.strip_prefix("0x") else { return Err(StoreError::InvalidCheckpoint) };
    let Ok(bytes) = hex::decode(digits) else { return Err(StoreError::InvalidCheckpoint) };
    Ok(bytes)
}

impl GrandpaWarpSyncCheckpoint {
    /// The hard fork Subtensor derives: the authority set that finalized the header, at the
    /// header's block.
    fn hard_fork(&self) -> Result<(AuthoritySetHardFork, H256), StoreError> {
        let header: Header =
            shukuzo_core::scale::decode_all(&decode_checkpoint(&self.finalized_block_header)?)?;
        if !crate::finality::schedules(&header) {
            return Err(StoreError::InvalidCheckpoint);
        }
        // reason: a warp proof request begins at the checkpoint's parent.
        if header.number == 0 {
            return Err(StoreError::InvalidCheckpoint);
        }
        let encoded = decode_checkpoint(&self.grandpa_authority_set)?;
        let mut input = encoded.as_slice();
        let set_id = u64::decode(&mut input)?;
        let authorities = crate::finality::decode_authorities(input)?;
        Ok((
            AuthoritySetHardFork {
                set_id,
                block: (header.hash(), header.number),
                authorities,
                last_finalized: None,
            },
            header.parent_hash,
        ))
    }
}

/// Shukuzo's extension, absent from an SDK chain spec such as Subtensor's, which then declares
/// genesis at set 0 followed by its trusted checkpoint.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Declaration {
    hard_forks: Vec<AuthoritySetHardFork>,
    /// The file range length a new store takes, absent for `DEFAULT_BLOCKS_PER_FILE`.
    #[serde(default)]
    blocks_per_file: Option<NonZeroU32>,
}

/// An authority set change the chain input declares rather than its runtime signals:
/// sc-consensus-grandpa's `AuthoritySetHardFork` (`lib.rs:525-541`), field for field.
///
/// The chain input's identity encodes the fields in this order.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoritySetHardFork {
    /// The new authority set id.
    pub set_id: u64,
    /// The block hash and number at which the hard fork applies.
    pub block: (H256, u32),
    /// The authorities in the new set.
    pub authorities: AuthorityList,
    /// The block finalized before the hard fork, which forces the change; the store refuses it.
    pub last_finalized: Option<u32>,
}

impl Encode for AuthoritySetHardFork {
    fn encode_to<O: parity_scale_codec::Output + ?Sized>(&self, dest: &mut O) {
        self.set_id.encode_to(dest);
        self.block.encode_to(dest);
        record::write_list(&self.authorities, record::legacy, dest);
        self.last_finalized.encode_to(dest);
    }
}

impl Decode for AuthoritySetHardFork {
    fn decode<I: parity_scale_codec::Input>(
        input: &mut I,
    ) -> Result<Self, parity_scale_codec::Error> {
        Ok(Self {
            set_id: u64::decode(input)?,
            block: Decode::decode(input)?,
            authorities: record::read_list(input, record::authority)?,
            last_finalized: Option::decode(input)?,
        })
    }
}

const _: () = assert!(
    size_of::<AuthoritySetHardFork>() == 80,
    "a hard fork is its set id, block, the authority list's header and an optional block"
);

/// The native file range length used when a store is created without an explicit value.
pub const DEFAULT_BLOCKS_PER_FILE: NonZeroU32 = NonZeroU32::new(4096).unwrap();
const _: () = assert!(
    DEFAULT_BLOCKS_PER_FILE.get().is_multiple_of(crate::limits::SEGMENT_BLOCKS),
    "the default file range holds a whole number of segments"
);

/// A chain's parsed inputs: genesis, runtime code, substitutes, hard forks and file range length.
#[derive(Clone)]
pub struct Spec<N> {
    blocks_per_file: N,
    hash: H256,
    genesis: Header,
    ethereum: crate::ethereum::Genesis,
    genesis_hash: H256,
    code: Arc<Code>,
    executor: Executor,
    substitutes: BTreeMap<u32, (u32, Arc<Code>)>,
    fork_blocks: ForkBlocks<shukuzo_core::block::Block>,
    bad_blocks: BadBlocks<shukuzo_core::block::Block>,
    extension: Arc<Extension>,
    authority_set: AuthoritySet,
    ss58_format: Option<Ss58AddressFormat>,
    token_symbol: Option<String>,
    token_decimals: Option<u8>,
    id: String,
    name: String,
    fork_id: Option<String>,
    checkpoint: Option<(H256, u32)>,
    warp_begin: H256,
}

/// A validated chain, whose file range length is decided.
pub type Chain = Spec<NonZeroU32>;

impl<N> fmt::Debug for Spec<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Chain")
            .field("name", &self.name)
            .field("genesis_hash", &self.genesis_hash)
            .finish_non_exhaustive()
    }
}

fn validate_blocks_per_file(blocks_per_file: NonZeroU32) -> Result<(), StoreError> {
    if !blocks_per_file.get().is_multiple_of(crate::limits::SEGMENT_BLOCKS) {
        return Err(StoreError::InvalidBlocksPerFile);
    }
    Ok(())
}

/// Chain inputs and the optional file range length requested before a store opens.
/// A request has no decided file range length:
///
/// ```compile_fail,E0599
/// fn before_open(request: &shukuzo_store::chain::Request) -> u32 {
///     request.blocks_per_file()
/// }
/// ```
pub type Request = Spec<Option<NonZeroU32>>;

impl From<Arc<Self>> for Request {
    fn from(request: Arc<Self>) -> Self {
        Self::clone(&request)
    }
}

impl From<Arc<Chain>> for Request {
    fn from(chain: Arc<Chain>) -> Self {
        let chain = Chain::clone(&chain);
        let blocks_per_file = chain.blocks_per_file;
        chain.with_blocks_per_file(Some(blocks_per_file))
    }
}

/// The length of a code hash.
const CODE_HASH_BYTES: usize = 32;

/// The inputs a store keeps, in the order `Chain::write` encodes them.
#[derive(Decode)]
pub struct Persisted {
    blocks_per_file: NonZeroU32,
    genesis: H256,
    inputs: Vec<AuthoritySetHardFork>,
    substitutes: Vec<(u32, u32, [u8; CODE_HASH_BYTES])>,
    checkpoint: Option<(H256, u32)>,
}

impl fmt::Debug for Persisted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Persisted").field("genesis", &self.genesis).finish_non_exhaustive()
    }
}

impl Persisted {
    /// The inputs a chain database keeps as `bytes`, as [`Chain::write`] writes them.
    pub(crate) fn read(bytes: &[u8]) -> Result<Self, StoreError> {
        let stored: Self = shukuzo_core::scale::decode_all(bytes)?;
        validate_blocks_per_file(stored.blocks_per_file)?;
        Ok(stored)
    }

    /// The blocks of one file range the store was created with.
    pub(crate) const fn blocks_per_file(&self) -> u32 {
        self.blocks_per_file.get()
    }

    /// The genesis hash the store was created for.
    pub(crate) const fn genesis(&self) -> &H256 {
        &self.genesis
    }
}

fn declared_ss58_format(spec: &Document<'_>) -> Result<Option<Ss58AddressFormat>, StoreError> {
    let Some(value) = spec.properties.as_ref().and_then(|properties| properties.get("ss58Format"))
    else {
        return Ok(None);
    };
    let format = value
        .as_u64()
        .and_then(|number| u16::try_from(number).ok())
        .filter(|number| *number < 1_u16 << 14_u32)
        .map(Ss58AddressFormat::from)
        .filter(|format| AccountId32::format_is_allowed(*format));
    let Some(format) = format else { return Err(StoreError::InvalidSs58Format) };
    Ok(Some(format))
}

fn token_property<T: DeserializeOwned>(
    spec: &mut Document<'_>,
    name: &str,
) -> Result<Option<T>, StoreError> {
    let value = spec.properties.as_mut().and_then(|properties| properties.remove(name));
    value.map(serde_json::from_value).transpose().map_err(|error| {
        StoreError::ParseChainSpec(serde_json::Error::custom(format!("properties.{name}: {error}")))
    })
}

fn genesis_storage(genesis: &RawValue) -> Result<Storage, StoreError> {
    let forms: BTreeMap<&str, &RawValue> = serde_json::from_str(genesis.get())?;
    if forms.len() != 1 || !forms.contains_key("raw") {
        return Err(StoreError::UnsupportedGenesis);
    }
    let Genesis::Raw(raw) = serde_json::from_str(genesis.get())?;
    Ok(raw.storage())
}

fn code_substitutes(
    declared: BTreeMap<String, Bytes>,
    executor: &Executor,
) -> Result<BTreeMap<u32, (u32, Arc<Code>)>, StoreError> {
    let mut numbers = BTreeSet::new();
    let mut substitutes = BTreeMap::new();
    for (number, Bytes(bytes)) in declared {
        let Ok(number) = number.parse::<u32>() else {
            return Err(StoreError::InvalidCodeSubstitute);
        };
        if !numbers.insert(number) {
            return Err(StoreError::DuplicateCodeSubstitute { block: number });
        }
        let substitute = Code::try_new(&bytes, executor)?;
        let version = substitute.version().spec_version;
        if substitutes.insert(version, (number, Arc::new(substitute))).is_some() {
            return Err(StoreError::DuplicateSpecVersion { version });
        }
    }
    Ok(substitutes)
}

/// The genesis header of `storage`, whose top trie takes each child trie's root.
fn genesis_header(storage: &mut Storage, code: &Code) -> (Header, crate::ethereum::Genesis) {
    let state_version = code.version().state_version();
    #[expect(
        clippy::iter_over_hash_type,
        reason = "each child's root is written under its own key, so the order does not matter"
    )]
    for child in storage.children_default.values() {
        let key = child.child_info.prefixed_storage_key().into_inner();
        if child.data.is_empty() {
            let _ = storage.top.remove(&key);
        } else {
            let root = trie_root(&child.data, state_version);
            let _ = storage.top.insert(key, Vec::from(root.as_bytes()));
        }
    }
    let state_root = trie_root(&storage.top, state_version);
    let ethereum = crate::ethereum::Genesis::read(storage);
    (
        Header {
            number: 0,
            parent_hash: H256::zero(),
            state_root,
            extrinsics_root: BlakeTwo256::trie_root(Vec::new(), state_version),
            digest: Digest::default(),
        },
        ethereum,
    )
}

/// The root of the trie that holds `pairs`, in `state_version`'s layout.
pub(crate) fn trie_root(pairs: &StorageMap, state_version: StateVersion) -> H256 {
    match state_version {
        StateVersion::V0 => sp_trie::LayoutV0::<BlakeTwo256>::trie_root(pairs),
        StateVersion::V1 => sp_trie::LayoutV1::<BlakeTwo256>::trie_root(pairs),
    }
}

/// The earlier-starting of the two inputs at the first position where two ordered lists differ.
fn first_change<
    T: PartialEq,
    Stored: IntoIterator<Item = (ChainInput, T)>,
    Configured: IntoIterator<Item = (ChainInput, T)>,
>(
    stored: Stored,
    configured: Configured,
) -> Option<ChainInput> {
    let (mut stored, mut configured) = (stored.into_iter(), configured.into_iter());
    // Bound: each equal pair advances both lists until they differ or end.
    loop {
        match (stored.next(), configured.next()) {
            (None, None) => return None,
            (Some(kept), Some(declared)) if kept == declared => {}
            (kept, declared) => {
                return kept
                    .into_iter()
                    .chain(declared)
                    .map(|(input, _)| input)
                    .min_by_key(|input| input.start());
            }
        }
    }
}

/// The hard forks a chain input declares with its trusted checkpoint inserted in block order.
fn hard_fork_extension(
    declared: Option<Declaration>,
    checkpoint: Option<(AuthoritySetHardFork, H256)>,
    genesis_hash: &H256,
    code: &Code,
    storage: &Storage,
    stored: Option<&Persisted>,
) -> Result<Extension, StoreError> {
    let undeclared = declared.is_none();
    let mut hard_forks = match declared {
        Some(fields) => fields.hard_forks,
        None => Vec::new(),
    };
    // reason: an SDK chain spec without the extension starts GRANDPA at genesis with the set
    // its genesis state holds, which the SDK client reads through `GrandpaApi` at genesis
    // (`sc_consensus_grandpa::GenesisAuthoritySetProvider` for `Client`); its trusted
    // checkpoint, inserted below, is a later element, from which warp sync starts.
    if undeclared {
        // reason: a store keeps the set its genesis code answered, at the fork whose block names
        // this genesis, and the SDK client likewise asks genesis only before it persists the set
        // (`sc_consensus_grandpa::aux_schema::load_persistent`).
        let authorities = match stored.and_then(|stored| stored.inputs.first()) {
            Some(fork) if fork.block == (*genesis_hash, 0) => fork.authorities.clone(),
            _ => crate::finality::decode_authorities(&code.call_over(
                storage.clone(),
                &crate::runtime::OFFCHAIN,
                "GrandpaApi_grandpa_authorities",
                &[],
            )?)?,
        };
        hard_forks.push(AuthoritySetHardFork {
            set_id: 0,
            block: (*genesis_hash, 0),
            authorities,
            last_finalized: None,
        });
    }
    if let Some((checkpoint, _)) = checkpoint {
        if hard_forks.iter().any(|fork| fork.block.1 == checkpoint.block.1) {
            return Err(StoreError::DuplicateCheckpoint);
        }
        let at = hard_forks.partition_point(|fork| fork.block.1 < checkpoint.block.1);
        #[expect(
            clippy::disallowed_methods,
            reason = "partition_point returns at most hard_forks.len()"
        )]
        hard_forks.insert(at, checkpoint);
    }
    Ok(Extension::new(hard_forks))
}

impl Request {
    /// Parses a raw chain spec document and returns the request with its genesis storage. The
    /// inputs `stored` that a store of this genesis keeps supply the genesis authorities, which
    /// the genesis code answers otherwise.
    pub fn try_new(
        document: &[u8],
        executor: &Executor,
        blocks_per_file: Option<NonZeroU32>,
        stored: Option<&Persisted>,
    ) -> Result<(Self, Storage), StoreError> {
        let mut spec: Document<'_> = serde_json::from_slice(document)?;
        let blocks_per_file = match blocks_per_file {
            Some(_) => blocks_per_file,
            None => spec.shukuzo.as_ref().and_then(|declared| declared.blocks_per_file),
        };
        if let Some(requested) = blocks_per_file {
            validate_blocks_per_file(requested)?;
        }
        let ss58_format = declared_ss58_format(&spec)?;
        let token_symbol = token_property(&mut spec, "tokenSymbol")?;
        let token_decimals = token_property(&mut spec, "tokenDecimals")?;
        let checkpoint = spec
            .grandpa_warp_sync_checkpoint
            .as_ref()
            .map(GrandpaWarpSyncCheckpoint::hard_fork)
            .transpose()?;
        let mut storage = genesis_storage(spec.genesis)?;
        let Some(code_bytes) = storage.top.get(sp_storage::well_known_keys::CODE) else {
            return Err(StoreError::MissingCodeEntry { block: 0 });
        };
        let code = Code::try_new(code_bytes, executor)?;
        let substitutes = code_substitutes(spec.code_substitutes, executor)?;
        let (genesis, ethereum) = genesis_header(&mut storage, &code);
        let genesis_hash = genesis.hash();
        let checkpoint_block = checkpoint.as_ref().map(|(checkpoint, _)| checkpoint.block);
        let warp_begin = match &checkpoint {
            Some((_, parent)) => *parent,
            None => genesis_hash,
        };
        let extension =
            hard_fork_extension(spec.shukuzo, checkpoint, &genesis_hash, &code, &storage, stored)?;
        let authority_set =
            AuthoritySet::with_checkpoint(extension.hard_forks(), checkpoint_block.as_ref())?;
        // reason: constructing the authority set rejects an empty hard-fork list.
        let first = extension.hard_forks().first().expect("the hard-fork list is not empty").block;
        if first.1 == 0 && first.0 != genesis_hash {
            return Err(StoreError::GenesisMismatch { found: genesis_hash });
        }
        Ok((
            Self {
                blocks_per_file,
                hash: BlakeTwo256::hash(document),
                genesis,
                ethereum,
                genesis_hash,
                code: Arc::new(code),
                executor: executor.clone(),
                substitutes,
                fork_blocks: spec.fork_blocks,
                bad_blocks: spec.bad_blocks,
                extension: Arc::new(extension),
                authority_set,
                ss58_format,
                token_symbol,
                token_decimals,
                id: spec.id,
                name: spec.name,
                fork_id: spec.fork_id,
                checkpoint: checkpoint_block,
                warp_begin,
            },
            storage,
        ))
    }

    #[cfg(any(test, feature = "testing"))]
    /// The file range length requested before the store opens, if any.
    pub fn requested_blocks_per_file(&self) -> Option<NonZeroU32> {
        self.blocks_per_file
    }

    /// Checks the kept interpretation through `at`, permitting edits only above it.
    pub(crate) fn check(
        &self,
        stored: Persisted,
        at: u32,
    ) -> Result<(NonZeroU32, bool), StoreError> {
        let Persisted { blocks_per_file, genesis, inputs: mut forks, mut substitutes, checkpoint } =
            stored;
        self.check_file_range(blocks_per_file)?;
        let changed = checkpoint != self.checkpoint;
        let configured = self.extension.inputs(at);
        forks.retain(|fork| fork.block.1 <= at);
        substitutes.retain(|(_, from, _)| *from <= at);
        let removed = checkpoint
            .filter(|block| changed && !configured.iter().any(|fork| fork.block == *block));
        let added = self
            .checkpoint
            .filter(|block| changed && !forks.iter().any(|fork| fork.block == *block));
        forks.retain(|fork| Some(fork.block) != removed);
        let configured = configured.iter().filter(|fork| Some(fork.block) != added);
        self.check_genesis(&genesis)?;
        // reason: the interpretation identity hashes these inputs' encodings, so comparing each
        // encoding refuses what the identity refuses.
        let edits = [
            first_change(forks.iter().map(hard_fork), configured.map(hard_fork)),
            first_change(
                substitutes.iter().map(code_substitute),
                self.substitute_hashes(at).iter().map(code_substitute),
            ),
        ];
        if let Some(input) = edits.into_iter().flatten().min_by_key(|input| input.start()) {
            return Err(StoreError::ChainSpecMismatch { input, used: at });
        }
        Ok((blocks_per_file, changed))
    }

    pub(crate) fn create(self) -> Chain {
        let blocks_per_file = self.blocks_per_file.unwrap_or(DEFAULT_BLOCKS_PER_FILE);
        self.with_blocks_per_file(blocks_per_file)
    }

    fn check_file_range(&self, stored: NonZeroU32) -> Result<(), StoreError> {
        if let Some(requested) = self.blocks_per_file
            && requested != stored
        {
            return Err(StoreError::BlocksPerFileMismatch { stored: stored.get() });
        }
        Ok(())
    }

    fn check_genesis(&self, genesis: &H256) -> Result<(), StoreError> {
        if *genesis != self.genesis_hash {
            return Err(StoreError::ChainMismatch { genesis: *genesis });
        }
        Ok(())
    }
}

/// A hard fork as the chain input it is, with the encoding the store binds.
fn hard_fork(fork: &AuthoritySetHardFork) -> (ChainInput, Vec<u8>) {
    (ChainInput::HardFork { block: fork.block.1 }, fork.encode())
}

/// A code substitute as the chain input it is, with the hash of its code.
const fn code_substitute(
    substitute: &(u32, u32, [u8; CODE_HASH_BYTES]),
) -> (ChainInput, [u8; CODE_HASH_BYTES]) {
    let (spec_version, from, hash) = *substitute;
    (ChainInput::CodeSubstitute { spec_version, from }, hash)
}

impl<N> Spec<N> {
    /// The identity of the hard-fork list this chain input states.
    pub fn hard_forks(&self) -> H256 {
        self.extension.hash()
    }

    /// Genesis and inputs used to interpret history through the supplied finalized height.
    pub fn identity(&self, at: u32) -> (H256, H256) {
        (
            self.genesis_hash,
            BlakeTwo256::hash_of(&(
                self.extension.inputs(at),
                self.substitute_hashes(at),
                self.checkpoint.filter(|(_, number)| *number <= at),
            )),
        )
    }

    /// The chain spec's identifier.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The token symbol declared by the chain spec, if present.
    pub fn token_symbol(&self) -> Option<&str> {
        self.token_symbol.as_deref()
    }

    /// The number of decimal places declared by the chain spec, if present.
    pub const fn token_decimals(&self) -> Option<u8> {
        self.token_decimals
    }

    /// The chain spec's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The chain spec's fork id, if it states one.
    pub fn fork_id(&self) -> Option<&str> {
        self.fork_id.as_deref()
    }

    /// The SS58 address format from the chain spec's properties, if stated.
    pub fn ss58_format(&self) -> Option<Ss58AddressFormat> {
        self.ss58_format
    }

    /// The hash of the raw chain spec document.
    pub fn hash(&self) -> H256 {
        self.hash
    }

    /// The genesis block hash.
    pub fn genesis_hash(&self) -> H256 {
        self.genesis_hash
    }

    /// The genesis header built from the chain spec's raw storage.
    pub fn genesis(&self) -> &Header {
        &self.genesis
    }

    pub(crate) fn ethereum_genesis(&self) -> &crate::ethereum::Genesis {
        &self.ethereum
    }

    /// The genesis runtime code.
    pub fn code(&self) -> &Arc<Code> {
        &self.code
    }

    /// The executor that runs this chain's runtime code.
    pub fn executor(&self) -> &Executor {
        &self.executor
    }

    /// The chain spec's code substitutes by `spec_version`: the block each starts after and its
    /// code.
    pub fn substitutes(&self) -> &BTreeMap<u32, (u32, Arc<Code>)> {
        &self.substitutes
    }

    /// The chain spec's fork blocks.
    #[expect(
        clippy::ref_option,
        reason = "the SDK's fork block list is an option that its callers take by reference"
    )]
    pub fn fork_blocks(&self) -> &ForkBlocks<shukuzo_core::block::Block> {
        &self.fork_blocks
    }

    /// The chain spec's bad blocks.
    #[expect(
        clippy::ref_option,
        reason = "the SDK's bad block set is an option that its callers take by reference"
    )]
    pub fn bad_blocks(&self) -> &BadBlocks<shukuzo_core::block::Block> {
        &self.bad_blocks
    }

    /// The chain spec's extensions, including the hard forks.
    pub fn extension(&self) -> &Extension {
        &self.extension
    }

    /// A fold from the first hard fork: the store's initial authority set and the offline
    /// verifier's, the only owners that mint `Finalized`.
    pub(crate) fn authority_set(&self) -> AuthoritySet {
        self.authority_set.clone()
    }

    pub(crate) fn checkpoint(&self) -> Option<(H256, u32)> {
        self.checkpoint
    }

    /// Where a warp proof request begins, and the hard fork whose set the proof is verified from
    /// there: the declared checkpoint's parent and the checkpoint, whose set finalized it, or
    /// genesis and no hard fork where the chain input declares no checkpoint. Every peer holding
    /// the parent and declaring no later hard fork answers with the checkpoint's own fragment
    /// first, whether or not it knows the checkpoint, because the checkpoint ends the set its
    /// parent is in; the SDK's generator opens at the latest hard fork it declares above the
    /// start (`warp_proof.rs:146-160`).
    pub fn warp_start(&self) -> (H256, Option<&AuthoritySetHardFork>) {
        let fork = self.checkpoint.map(|block| {
            self.extension
                .hard_forks()
                .iter()
                .find(|fork| fork.block == block)
                .expect("the chain input inserts its checkpoint's hard fork")
        });
        (self.warp_begin, fork)
    }

    /// The first configured hard fork's block, at genesis or at the trusted checkpoint.
    pub fn first_hard_fork(&self) -> (H256, u32) {
        // reason: constructing the authority set rejects an empty hard-fork list.
        self.extension.hard_forks().first().expect("the hard-fork list is not empty").block
    }

    pub(crate) fn with_blocks_per_file<M>(self, blocks_per_file: M) -> Spec<M> {
        Spec {
            blocks_per_file,
            hash: self.hash,
            genesis: self.genesis,
            ethereum: self.ethereum,
            genesis_hash: self.genesis_hash,
            code: self.code,
            executor: self.executor,
            substitutes: self.substitutes,
            fork_blocks: self.fork_blocks,
            bad_blocks: self.bad_blocks,
            extension: self.extension,
            authority_set: self.authority_set,
            ss58_format: self.ss58_format,
            token_symbol: self.token_symbol,
            token_decimals: self.token_decimals,
            id: self.id,
            name: self.name,
            fork_id: self.fork_id,
            checkpoint: self.checkpoint,
            warp_begin: self.warp_begin,
        }
    }

    /// The spec version, first block and code hash of each code substitute in force by `through`,
    /// as identities bind them.
    fn substitute_hashes(&self, through: u32) -> Vec<(u32, u32, [u8; CODE_HASH_BYTES])> {
        self.substitutes
            .iter()
            .filter(|(_, (start, _))| *start <= through)
            .map(|(version, (start, code))| (*version, *start, code.hash()))
            .collect()
    }
}

impl Chain {
    /// Keeps the complete configured inputs once, including future hard forks. Public identities
    /// still bind only the prefix consumed through their requested height.
    pub(crate) fn write(&self, write: &WriteTransaction) -> Result<bool, StoreError> {
        let mut bytes = self.blocks_per_file.get().encode();
        self.genesis_hash.encode_to(&mut bytes);
        self.extension.inputs(u32::MAX).encode_to(&mut bytes);
        self.substitute_hashes(u32::MAX).encode_to(&mut bytes);
        self.checkpoint.encode_to(&mut bytes);
        let mut table = write.open_table(crate::store::CHAIN)?;
        if table.get(0)?.is_some_and(|row| row.value() == bytes.as_slice()) {
            return Ok(false);
        }
        let _ = table.insert(0, bytes.as_slice())?;
        Ok(true)
    }

    /// The number of blocks in each native file range.
    pub fn blocks_per_file(&self) -> u32 {
        self.blocks_per_file.get()
    }

    /// Whether `number` is the last block of its file range.
    pub fn is_file_range_end(&self, number: u32) -> bool {
        number % self.blocks_per_file() == self.blocks_per_file() - 1
    }

    /// The blocks whose changes file range `range` closes, or none past `u32`. Range 0 starts at
    /// block 1: block 0's state is the genesis snapshot.
    pub fn changes_range(&self, range: u32) -> Option<core::ops::RangeInclusive<u32>> {
        let first = range.checked_mul(self.blocks_per_file())?;
        Some(first.max(1)..=first.checked_add(self.blocks_per_file() - 1)?)
    }
}
