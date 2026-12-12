use crate::cli;
use crate::cli::output::OutputError;
use crate::cli::{options, output};
use core::{error, fmt};
use either::Either;
use parity_scale_codec::Encode as _;
use shukuzo_core::block::Block;
use shukuzo_core::merkle::Entry;
use shukuzo_core::scale::MAX_DECODE_BYTES;
use shukuzo_store::chain::Spec;
use shukuzo_store::proof::{Proof, VERIFY_BYTES, produce};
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
    /// The proof needs more memory than `budget`, the bytes a verifier allows it.
    Unverified { budget: usize },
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
            Self::Unverified { budget } => write!(
                f,
                "the proof needs more than the {} a verifier allows, so prove fewer blocks or keys",
                cli::logging::size(u64::try_from(*budget).expect("a budget fits in u64"))
            ),
            Self::Write(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl error::Error for ProofError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Join(source) => error::Error::source(source),
            Self::MissingHead | Self::ProofTooLarge | Self::Unverified { budget: _ } => None,
            Self::Open { path: _, source } | Self::Read { path: _, source } => Some(source),
            Self::Output(source) => error::Error::source(source),
            Self::Serialize(source) => error::Error::source(source),
            Self::Store(source) => error::Error::source(&**source),
            Self::Write(source) => error::Error::source(source),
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

/// A state proof written from a stopped store.
#[derive(Debug)]
pub struct Prove {
    pub location: cli::Location,
    pub scope: Scope,
    /// The file the proof is written to.
    pub output: PathBuf,
}

/// What a proof covers.
#[derive(Debug)]
pub enum Scope {
    Point { at: BlockId<Block>, keys: Vec<StorageKey>, trie: Option<ChildInfo> },
    Interval { from: u32, to: u32, entries: Vec<Entry> },
}

/// A proof's scope as its options give it, before it is one of the two shapes of [`Scope`].
#[derive(Debug, Default)]
pub(crate) struct Arguments {
    at: Option<BlockId<Block>>,
    keys: Vec<StorageKey>,
    trie: Option<ChildInfo>,
    from: Option<u32>,
    to: Option<u32>,
    entries: Vec<Entry>,
}

impl Arguments {
    /// Reads the scope option `name`, or returns `false` where it is none.
    pub(crate) fn read<'arguments>(
        &mut self,
        reader: &mut options::Reader<'arguments>,
        option: &str,
        name: &str,
        inline: Option<&'arguments str>,
    ) -> Result<bool, options::UsageError> {
        let expected = match name {
            "at" => BLOCK,
            "key" | "trie" => KEY,
            "from" | "to" => NUMBER,
            "entry" => ENTRY,
            _ => return Ok(false),
        };
        let value = reader.value(option, inline)?;
        let text = reader.text(option, value)?;
        match name {
            "at" => {
                let Ok(at) = cli::block(text) else {
                    return Err(reader.invalid(option, value, expected));
                };
                reader.once(&mut self.at, option, at)?;
            }
            "key" => {
                let Ok(key) = key(text) else {
                    return Err(reader.invalid(option, value, expected));
                };
                self.keys.push(key);
            }
            "trie" => {
                let Ok(child) = trie(text) else {
                    return Err(reader.invalid(option, value, expected));
                };
                reader.once(&mut self.trie, option, child)?;
            }
            "from" | "to" => {
                let Ok(number) = text.parse() else {
                    return Err(reader.invalid(option, value, expected));
                };
                let slot = if name == "from" { &mut self.from } else { &mut self.to };
                reader.once(slot, option, number)?;
            }
            _ => {
                let Ok(entry) = cli::entry(text) else {
                    return Err(reader.invalid(option, value, expected));
                };
                self.entries.push(entry);
            }
        }
        Ok(true)
    }

    /// The scope these options give: `--at` with keys, or `--from`, `--to` and entries.
    pub(crate) fn scope(self) -> Result<Scope, options::Misuse> {
        let Self { at, keys, trie, from, to, entries } = self;
        let point = at.is_some() || !keys.is_empty() || trie.is_some();
        let interval = from.is_some() || to.is_some() || !entries.is_empty();
        if point && interval {
            return Err(options::Misuse::Conflict {
                first: "--at, --key and --trie",
                second: "--from, --to and --entry",
            });
        }
        if let Some(at) = at {
            if keys.is_empty() {
                return Err(options::Misuse::Requires { option: "--at", required: "--key" });
            }
            return Ok(Scope::Point { at, keys, trie });
        }
        if point {
            return Err(options::Misuse::Requires { option: "--key and --trie", required: "--at" });
        }
        let (Some(from), Some(to)) = (from, to) else {
            return Err(options::Misuse::Missing("--at, or --from and --to,"));
        };
        if entries.is_empty() {
            return Err(options::Misuse::Requires { option: "--from", required: "--entry" });
        }
        Ok(Scope::Interval { from, to, entries })
    }
}

const BLOCK: &str = "a block number or 0x-prefixed 32-byte hash";
const KEY: &str = "0x-prefixed hex bytes";
const NUMBER: &str = "a block number";
const ENTRY: &str = "Pallet.Entry, a 0x-prefixed child key or a complete type path";

pub(crate) fn key(input: &str) -> Result<StorageKey, cli::ArgumentError> {
    cli::bytes(input).map(StorageKey)
}

pub(crate) fn trie(input: &str) -> Result<ChildInfo, cli::ArgumentError> {
    cli::bytes(input).map(|key| ChildInfo::new_default(&key))
}

impl Prove {
    /// Reads the proof on Tokio's blocking pool; an interrupted command leaves that read running
    /// until it ends.
    /// Writes the proof only when `verify` verifies it within `budget`, `VERIFY_BYTES` for the
    /// command.
    pub async fn run(&self, store: Arc<Store>, budget: usize) -> Result<(), ProofError> {
        let proof = match &self.scope {
            Scope::Point { at, keys, trie } => {
                let (at, trie) = (*at, trie.clone());
                let keys = keys.iter().map(|key| key.0.clone()).collect();
                let store = Arc::clone(&store);
                crate::blocking::run(move || -> Result<_, ProofError> {
                    let block = number(&store, &at)?;
                    produce::point(&store, block, trie, &keys, None)
                        .map_err(|error| refused(VERIFY_BYTES, ProofError::from(error)))
                })
                .await??
            }
            Scope::Interval { from, to, entries } => {
                let (from, to) = (*from, *to);
                let entries = entries.iter().cloned().collect();
                let store = Arc::clone(&store);
                crate::blocking::run(move || {
                    produce::interval(&store, from..=to, &entries, None)
                        .map_err(|error| refused(VERIFY_BYTES, ProofError::from(error)))
                })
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
                .map_err(|error| refused(budget, error))?;
            Ok::<_, ProofError>(bytes)
        })
        .await??;
        Ok(output::bytes(self.output.clone(), bytes).await?)
    }
}

/// A proof file to verify against its chain.
#[derive(Debug)]
pub struct Verify {
    pub chain: cli::Chain,
    /// The proof file `shukuzo prove` wrote.
    pub proof: PathBuf,
}

impl Verify {
    pub fn run<T: Sized>(&self, chain: &Spec<T>, output: &mut dyn Write) -> Result<(), ProofError> {
        let mut bytes = Vec::new();
        let _ = File::open(&self.proof)
            .map_err(|source| ProofError::Open { path: self.proof.clone(), source })?
            .take(u64::try_from(MAX_DECODE_BYTES).expect("the decode bound fits in u64") + 1)
            .read_to_end(&mut bytes)
            .map_err(|source| ProofError::Read { path: self.proof.clone(), source })?;
        let proof = decoded(&bytes)?;
        drop(bytes);
        let checked = verified(&proof, chain, VERIFY_BYTES)?;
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

/// `error` as the command reports it: a memory refusal, the producer's or the check's before
/// the proof is written, is a proof that needs more than the `budget` a verifier allows.
fn refused(budget: usize, error: ProofError) -> ProofError {
    if matches!(&error, ProofError::Store(store) if matches!(**store, StoreError::InsufficientMemory))
    {
        ProofError::Unverified { budget }
    } else {
        error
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

/// `proof` verified against `chain` within a `budget`-byte verification budget.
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
