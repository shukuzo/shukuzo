//! The committed slice of recorded Finney blocks under `vectors/slice/`, which
//! the workspace's tests and benchmarks read.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use serde_json::Value;
use shukuzo_test_utils::vectors;
use sp_consensus_grandpa::AuthorityPair;
use sp_core::Pair as _;
use sp_core::crypto::Ss58Codec as _;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::InMemoryBackend;
use sp_storage::{ChildInfo, StateVersion};

use crate::recorded::{Changes, Tries};
use crate::spec::Header;

/// The slice's directory under the protected vectors.
const DIRECTORY: &str = "slice";

/// One block above the slice's first: its header over the slice's state, its recorded body and
/// changes, and the test authority's justification of it, if it carries one.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct Block {
    pub header: Header,
    pub body: Vec<OpaqueExtrinsic>,
    pub justification: Option<Vec<u8>>,
}

/// The slice: Shukuzo's declaration of its chain, its first block with its justification and
/// state, and each following block with its changes.
pub struct Slice {
    pub declaration: Value,
    pub first: (Header, Vec<u8>),
    pub state: Tries,
    pub blocks: Vec<Block>,
    pub changes: Vec<Changes>,
}

/// The parts of a slice, each the zstd-compressed SCALE encoding of one value.
const PARTS: [&str; 4] =
    ["first.scale.zst", "state.scale.zst", "blocks.scale.zst", "changes.scale.zst"];

/// The declaration's file.
const CHAIN: &str = "chain.json";

fn part<T: Decode>(directory: &Path, name: &str) -> T {
    let bytes = zstd::decode_all(fs::File::open(directory.join(name)).unwrap()).unwrap();
    T::decode_all(&mut bytes.as_slice()).unwrap()
}

impl Slice {
    /// The recorded input for each commit, in header order.
    pub fn bodies(&self) -> impl Iterator<Item = (&[OpaqueExtrinsic], &Changes)> {
        self.blocks.iter().map(|block| block.body.as_slice()).zip(&self.changes)
    }

    pub fn read(directory: &Path) -> Self {
        let slice = Self {
            declaration: serde_json::from_slice(&fs::read(directory.join(CHAIN)).unwrap()).unwrap(),
            first: part(directory, PARTS[0]),
            state: part(directory, PARTS[1]),
            blocks: part(directory, PARTS[2]),
            changes: part(directory, PARTS[3]),
        };
        assert_eq!(slice.blocks.len(), slice.changes.len());
        slice
    }

    /// The slice's chain document: Finney's chain spec `source`, as Subtensor ships it, with its
    /// `grandpaWarpSyncCheckpoint` removed and the slice's declaration, whose first hard fork is
    /// the slice's first block under the test authority set.
    pub fn document(&self, source: &[u8]) -> Vec<u8> {
        let mut document: Value = serde_json::from_slice(source).unwrap();
        let fields = document.as_object_mut().unwrap();
        let _ = fields.remove("grandpaWarpSyncCheckpoint").unwrap();
        let _ = fields.insert("shukuzo".to_owned(), self.declaration["shukuzo"].clone());
        serde_json::to_vec(&document).unwrap()
    }
}

static SLICE: LazyLock<Slice> = LazyLock::new(|| Slice::read(&vectors::protected_path(DIRECTORY)));
static DOCUMENT: LazyLock<Vec<u8>> =
    LazyLock::new(|| slice().document(&vectors::protected("chain/finney/source.json")));

/// The committed slice, read once per process.
pub fn slice() -> &'static Slice {
    &SLICE
}

/// The slice's chain document: Finney's protected chain spec with the slice's declaration, whose
/// first hard fork is the slice's first block under the test authority set.
pub fn document() -> Vec<u8> {
    DOCUMENT.clone()
}

/// The number of main-trie keys under each 32-byte storage prefix the slice's blocks write, in
/// Finney's state at the slice's first block.
pub fn entries() -> BTreeMap<[u8; 32], usize> {
    let document: Value =
        serde_json::from_slice(&vectors::protected(format!("{DIRECTORY}/entries.json"))).unwrap();
    document["counts"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(prefix, count)| {
            let prefix = hex::decode(prefix.strip_prefix("0x").unwrap()).unwrap();
            let count = usize::try_from(count.as_u64().unwrap()).unwrap();
            (prefix.try_into().unwrap(), count)
        })
        .collect()
}

/// The keys a deep slice holds under one storage prefix at most. A block rewrites each branch
/// node on the path to every key it changes, and a node's encoding holds a hash per child, so a
/// block's trie work follows the width of the branch nodes under the storage prefixes it writes.
/// Capped at this count, keys generated under each prefix make a block of the slice rewrite about
/// 86 % of the branch nodes and 59 % of the child hashes it rewrites over Finney's own keys, with
/// about 125,000 generated keys in all, where the slice's own keys alone give 59 % and 39 %;
/// Finney's full counts would add 3.37 million keys for every bench setup to bootstrap and close.
pub const DEEP_KEYS: usize = 4_096;

impl Slice {
    /// This slice over a deeper state: under each storage prefix its blocks write, keys generated
    /// from the prefix and their index raise the prefix's keys to its count in Finney's state at
    /// the first block, at most [`DEEP_KEYS`], each key as long as the longest key the blocks
    /// write there, none a key the slice holds or its blocks write, and each value one byte. The
    /// headers' state roots are the SDK's over the deeper state under `version`, their parent
    /// hashes follow, the declaration names the regenerated first block and the test authority
    /// signs each justification again in its own round.
    pub fn deep(&self, version: StateVersion) -> Self {
        let mut state = self.state.clone();
        let main = state.get_mut(&None).unwrap();
        let written: BTreeSet<&[u8]> = self
            .changes
            .iter()
            .filter_map(|changes| changes.get(&None))
            .flatten()
            .map(|(key, _)| key.as_slice())
            .collect();
        for (prefix, count) in entries() {
            let length = written
                .iter()
                .filter(|key| key.starts_with(&prefix))
                .map(|key| key.len())
                .max()
                .unwrap();
            let mut held = main
                .range(prefix.to_vec()..)
                .take_while(|(key, _)| key.starts_with(&prefix))
                .count();
            let mut index = 0_u32;
            while held < count.min(DEEP_KEYS) {
                let key: Vec<u8> = prefix
                    .into_iter()
                    .chain((0_u32..).flat_map(|part| {
                        sp_crypto_hashing::blake2_256(&(prefix, index, part).encode())
                    }))
                    .take(length)
                    .collect();
                // reason: a key the slice holds or its blocks write keeps its recorded history.
                if !written.contains(key.as_slice()) && !main.contains_key(&key) {
                    let _ = main.insert(key, vec![0]);
                    held += 1;
                }
                index += 1;
            }
        }
        let tries = |tries: &Tries| -> HashMap<_, _> {
            tries
                .iter()
                .map(|(child, trie)| (child.as_deref().map(ChildInfo::new_default), trie.clone()))
                .collect()
        };
        let mut backend = InMemoryBackend::<BlakeTwo256>::from((tries(&state), version));
        let declared = &self.declaration["shukuzo"]["hardForks"][0];
        let set = declared["setId"].as_u64().unwrap();
        let provenance: Value =
            serde_json::from_slice(&vectors::protected(format!("{DIRECTORY}/provenance.json")))
                .unwrap();
        let authority =
            AuthorityPair::from_string(provenance["authority"]["seed"].as_str().unwrap(), None)
                .unwrap();
        assert_eq!(
            authority.public().to_ss58check(),
            declared["authorities"][0][0].as_str().unwrap()
        );
        let sign = |header: &Header, proof: &[u8]| {
            let round = crate::justification::decode(proof).round;
            crate::justification::encode(crate::justification::justification(
                header,
                core::slice::from_ref(&authority),
                round,
                set,
            ))
        };
        let mut first = self.first.0.clone();
        first.state_root = *backend.root();
        let first = (first.clone(), sign(&first, &self.first.1));
        let mut parent = first.0.hash();
        let blocks = self
            .blocks
            .iter()
            .zip(&self.changes)
            .map(|(block, changes)| {
                backend.insert(
                    changes.iter().map(|(child, rows)| {
                        (child.as_deref().map(ChildInfo::new_default), rows.clone())
                    }),
                    version,
                );
                let mut header = block.header.clone();
                header.parent_hash = parent;
                header.state_root = *backend.root();
                parent = header.hash();
                let justification =
                    block.justification.as_deref().map(|proof| sign(&header, proof));
                Block { header, body: block.body.clone(), justification }
            })
            .collect();
        let mut declaration = self.declaration.clone();
        declaration["shukuzo"]["hardForks"][0]["block"][0] =
            Value::String(format!("{:#x}", first.0.hash()));
        Self { declaration, first, state, blocks, changes: self.changes.clone() }
    }
}

/// The recorded Finney examples in the order they appear in the guide.
pub fn examples() -> Vec<(&'static str, &'static str)> {
    include_str!("../../../docs/QUERYING.md")
        .split("\n##")
        .skip(1)
        .filter_map(|section| section.strip_prefix("# "))
        .map(|section| {
            let (heading, body) = section.split_once('\n').expect("a heading has a body");
            let (_, fence) = body.split_once("```sql\n").expect("the example has a SQL fence");
            let (sql, _) = fence.split_once("\n```").expect("the SQL fence closes");
            (heading, sql)
        })
        .collect()
}
