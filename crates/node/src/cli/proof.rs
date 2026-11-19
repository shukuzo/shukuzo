use crate::cli;
use crate::cli::output;
use crate::cli::output::OutputError;
use clap::ArgGroup;
use core::{error, fmt};
use either::Either;
use parity_scale_codec::Encode as _;
use sc_cli::{CliConfiguration, SharedParams};
use shukuzo_core::block::Block;
use shukuzo_core::merkle::Entry;
use shukuzo_core::scale::MAX_DECODE_BYTES;
use shukuzo_store::chain::Spec;
use shukuzo_store::proof::{Proof, produce};
use shukuzo_store::{Store, StoreError, verify};
use sp_runtime::generic::BlockId;
use sp_storage::{ChildInfo, StorageKey};
use std::fs::File;
use std::io;
use std::io::{Read as _, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::task::JoinError;

/// Reasons a proof is not written or not verified.
#[derive(Debug)]
pub enum ProofError {
    /// The blocking task that produced or checked the proof did not complete.
    Join(JoinError),
    /// The store has no finalized head to resolve a block hash against.
    MissingHead,
    /// The proof file was not opened.
    Open {
        /// The proof file.
        path: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
    /// The proof was not written to its output.
    Output(OutputError),
    /// The proof is longer than `MAX_DECODE_BYTES`.
    ProofTooLarge,
    /// The proof file was not read.
    Read {
        /// The proof file.
        path: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
    /// The report was not encoded to the output.
    Serialize(serde_json::Error),
    /// The store refused to produce or verify the proof.
    Store(Box<StoreError>),
    /// A produced proof does not verify as `verify` reads it within the budget.
    Unverified {
        /// The verification budget, in bytes.
        budget: usize,
        /// Why it does not verify.
        source: Box<Self>,
    },
    /// The output refused the report.
    Write(io::Error),
}

impl fmt::Display for ProofError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Join(source) => fmt::Display::fmt(source, f),
            Self::MissingHead => f.write_str("store has no committed head"),
            Self::Open { path, source: _ } => write!(f, "cannot open proof {}", path.display()),
            Self::Output(source) => fmt::Display::fmt(source, f),
            Self::ProofTooLarge => write!(f, "proof exceeds MAX_DECODE_BYTES ({MAX_DECODE_BYTES})"),
            Self::Read { path, source: _ } => write!(f, "cannot read proof {}", path.display()),
            Self::Serialize(source) => fmt::Display::fmt(source, f),
            Self::Store(source) => fmt::Display::fmt(source, f),
            Self::Unverified { budget, source: _ } => write!(
                f,
                "write only a proof that verify verifies within a {} verification budget",
                cli::logging::size(u64::try_from(*budget).expect("a budget fits in u64"))
            ),
            Self::Write(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl error::Error for ProofError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Join(source) => Some(source),
            Self::MissingHead | Self::ProofTooLarge => None,
            Self::Open { path: _, source }
            | Self::Read { path: _, source }
            | Self::Write(source) => Some(source),
            Self::Output(source) => Some(source),
            Self::Serialize(source) => Some(source),
            Self::Store(source) => Some(&**source),
            Self::Unverified { budget: _, source } => Some(&**source),
        }
    }
}

impl From<JoinError> for ProofError {
    fn from(source: JoinError) -> Self {
        Self::Join(source)
    }
}

impl From<OutputError> for ProofError {
    fn from(source: OutputError) -> Self {
        Self::Output(source)
    }
}

impl From<serde_json::Error> for ProofError {
    fn from(source: serde_json::Error) -> Self {
        Self::Serialize(source)
    }
}

impl From<StoreError> for ProofError {
    fn from(source: StoreError) -> Self {
        Self::Store(Box::new(source))
    }
}

#[derive(Debug, clap::Args)]
pub struct Prove {
    #[command(flatten)]
    shared_params: SharedParams,
    #[command(flatten)]
    scope: ScopeArguments,
    /// The file the proof is written to (required).
    #[arg(long, value_name = "PATH")]
    output: PathBuf,
}

impl CliConfiguration for Prove {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }
}

/// The arguments of a proof's scope, which clap holds to one of the two shapes of [`Scope`].
#[derive(Debug, clap::Args)]
#[group(skip)]
#[command(group(ArgGroup::new("scope").args(["at", "from"]).required(true)))]
struct ScopeArguments {
    /// The finalized block whose state a point proof reads; give --at or --from (required).
    #[arg(long, value_name = "BLOCK", value_parser = crate::cli::block, requires = "keys")]
    at: Option<BlockId<Block>>,
    /// A 0x-prefixed storage key; required with --at; repeat for more keys.
    #[arg(
        long = "key",
        value_name = "KEY",
        value_parser = key,
        requires = "at",
        conflicts_with_all = ["from", "to", "entries"]
    )]
    keys: Vec<StorageKey>,
    /// The 0x-prefixed key of the child trie whose keys --key names; requires --at.
    #[arg(long, value_name = "KEY", value_parser = trie, requires = "at", conflicts_with_all = ["from", "to", "entries"])]
    trie: Option<ChildInfo>,
    /// The first block whose changes an interval proof covers; required with --to or --entry.
    #[arg(long, value_name = "BLOCK", requires_all = ["to", "entries"], conflicts_with_all = ["at", "keys", "trie"])]
    from: Option<u32>,
    /// The last block whose changes an interval proof covers (required with --from).
    #[arg(long, value_name = "BLOCK", requires = "from", conflicts_with_all = ["at", "keys", "trie"])]
    to: Option<u32>,
    /// A storage item, child trie or index type whose changes the proof covers; required with --from.
    #[arg(long = "entry", value_name = "ENTRY", value_parser = crate::cli::entry, requires = "from", conflicts_with_all = ["at", "keys", "trie"])]
    entries: Vec<Entry>,
}

#[derive(Debug)]
pub enum Scope {
    Point { at: BlockId<Block>, keys: Vec<StorageKey>, trie: Option<ChildInfo> },
    Interval { from: u32, to: u32, entries: Vec<Entry> },
}

pub(crate) fn key(input: &str) -> Result<StorageKey, cli::ArgumentError> {
    cli::bytes(input).map(StorageKey)
}

pub(crate) fn trie(input: &str) -> Result<ChildInfo, cli::ArgumentError> {
    cli::bytes(input).map(|key| ChildInfo::new_default(&key))
}

/// The memory `verify` verifies a proof within, the bound one receive budget puts on foreign input.
#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    reason = "const fn: TryFrom is not callable in a constant, and the 256 MiB cache fits every pointer width"
)]
pub const VERIFY_BYTES: usize = crate::service::CACHE_BYTES as usize;

impl Prove {
    /// What the proof covers.
    pub fn scope(&self) -> Scope {
        let ScopeArguments { at, keys, trie, from, to, entries } = &self.scope;
        match at {
            Some(at) => Scope::Point { at: *at, keys: keys.clone(), trie: trie.clone() },
            None => Scope::Interval {
                // reason: clap requires --at or --from, and --to with --from.
                from: from.expect("clap requires --from without --at"),
                to: to.expect("clap requires --to with --from"),
                entries: entries.clone(),
            },
        }
    }

    /// Reads the proof on Tokio's blocking pool; an interrupted command leaves that read running
    /// until it ends.
    pub async fn run(&self, store: Arc<Store>, budget: usize) -> Result<(), ProofError> {
        let proof = match self.scope() {
            Scope::Point { at, keys, trie } => {
                let keys = keys.into_iter().map(|key| key.0).collect();
                let store = Arc::clone(&store);
                crate::blocking::run(move || -> Result<_, ProofError> {
                    let block = number(&store, &at)?;
                    Ok(produce::point(&store, block, trie, &keys, None)?)
                })
                .await??
            }
            Scope::Interval { from, to, entries } => {
                let entries = entries.into_iter().collect();
                let store = Arc::clone(&store);
                crate::blocking::run(move || produce::interval(&store, from..=to, &entries, None))
                    .await??
            }
        };
        let bytes = proof.encode();
        drop(proof);
        // reason: `verify` holds a proof's merkle values for every block it proves, which no
        // whole-file read bounds, so a proof is written only once it verifies as `verify` reads it.
        let bytes = crate::blocking::run(move || {
            decoded(&bytes)
                .and_then(|parsed| verified(&parsed, store.chain(), budget))
                .map(drop)
                .map_err(|source| ProofError::Unverified { budget, source: Box::new(source) })?;
            Ok::<_, ProofError>(bytes)
        })
        .await??;
        Ok(output::bytes(self.output.clone(), bytes).await?)
    }
}

#[derive(Debug, clap::Args)]
pub struct Verify {
    #[command(flatten)]
    pub shared_params: SharedParams,
    /// The proof file shukuzo prove wrote (required).
    pub proof: PathBuf,
}

impl CliConfiguration for Verify {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }
}

impl Verify {
    pub fn run<T: Sized>(
        &self,
        chain: &Spec<T>,
        budget: usize,
        output: &mut dyn Write,
    ) -> Result<(), ProofError> {
        let mut bytes = Vec::new();
        let _ = File::open(&self.proof)
            .map_err(|source| ProofError::Open { path: self.proof.clone(), source })?
            .take(u64::try_from(MAX_DECODE_BYTES).expect("the decode bound fits in u64") + 1)
            .read_to_end(&mut bytes)
            .map_err(|source| ProofError::Read { path: self.proof.clone(), source })?;
        let proof = decoded(&bytes)?;
        drop(bytes);
        let checked = verified(&proof, chain, budget)?;
        let report = match checked {
            Either::Left(read) => serde_json::json!({
                "genesis_hash": chain.genesis().hash(),
                "block": {
                    "number": read.finalized().header().number,
                    "hash": read.finalized().hash(),
                    "state_root": read.finalized().header().state_root,
                },
                "trie": read.child().map(|child| format!("0x{}", hex::encode(child.prefixed_storage_key().as_slice()))),
                "rows": read.values().iter().map(|(key, value)| serde_json::json!({
                    "key": format!("0x{}", hex::encode(key)),
                    "value": value.as_ref().map(|value| format!("0x{}", hex::encode(value))),
                })).collect::<Vec<_>>(),
                "chain_specification_hash": chain.hash(),
            }),
            Either::Right(proven) => serde_json::json!({
                "genesis_hash": chain.genesis().hash(),
                "blocks": proven.blocks().iter().map(|(_, head)| head.header().number).collect::<Vec<_>>(),
                "chain_specification_hash": chain.hash(),
            }),
        };
        serde_json::to_writer(&mut *output, &report)?;
        output.write_all(b"\n").map_err(ProofError::Write)?;
        output.flush().map_err(ProofError::Write)?;
        Ok(())
    }
}

/// The number of the finalized block `at` names.
fn number(store: &Arc<Store>, at: &BlockId<Block>) -> Result<u32, ProofError> {
    match *at {
        BlockId::Number(number) => Ok(number),
        // reason: the store's finalized lookup refuses a hash it holds no finalized header for, as
        // a query's `--at` does.
        BlockId::Hash(_) => {
            let Some(head) = store.finalized(Some(at))? else {
                return Err(ProofError::MissingHead);
            };
            Ok(head.header().number)
        }
    }
}

/// The proof `bytes` encode, as `verify` reads it: an encoding within `MAX_DECODE_BYTES`.
fn decoded(bytes: &[u8]) -> Result<Proof, ProofError> {
    if bytes.len() > MAX_DECODE_BYTES {
        return Err(ProofError::ProofTooLarge);
    }
    Ok(Proof::from_bytes(bytes)?)
}

/// `proof` verified against `chain` as `verify` verifies it, within a `budget`-byte verification
/// budget.
fn verified<T: Sized>(
    proof: &Proof,
    chain: &Spec<T>,
    budget: usize,
) -> Result<Either<verify::Read, verify::Proven>, ProofError> {
    let budget = shukuzo_core::memory::Budget::new(budget).map_err(StoreError::from)?;
    Ok(proof.verify(chain, &Arc::new(budget))?)
}

#[cfg(test)]
mod tests;
