use hash_db::Prefix;
use shukuzo_core::merkle::MerkleError;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use trie_db::node::{NodeHandle, NodeHandlePlan, NodePlan, OwnedNode};
use trie_db::{NibbleSlice, NibbleVec, TrieError};

use crate::StoreError;

type Codec = sp_trie::NodeCodec<BlakeTwo256>;
type Read<'state> = dyn Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + 'state;

const INITIAL_DEPTH: usize = 8;
const BRANCH_WIDTH: usize = 16;
const HIGH_NIBBLE: u8 = 0xF0;

struct Frame {
    hash: Option<H256>,
    node: OwnedNode<Vec<u8>>,
    depth: usize,
    edge: u8,
}

const _: () =
    assert!(size_of::<Frame>() <= 640, "each successor trail frame stays within 640 bytes");

/// The decoded trail for a sequence of nondecreasing seeks in one trie.
pub(crate) struct Successors<'state> {
    root: Option<H256>,
    trail: Vec<Frame>,
    path: NibbleVec,
    found: Option<Vec<u8>>,
    read: &'state Read<'state>,
}

impl<'state> Successors<'state> {
    pub(crate) fn new(root: &H256, read: &'state Read<'state>) -> Self {
        Self {
            root: if *root == shukuzo_core::merkle::EMPTY_TRIE_ROOT { None } else { Some(*root) },
            trail: Vec::with_capacity(INITIAL_DEPTH),
            path: NibbleVec::new(),
            found: None,
            read,
        }
    }

    pub(crate) fn first_from(&mut self, key: &[u8]) -> Result<Option<&[u8]>, StoreError> {
        if self.found.as_deref().is_some_and(|found| found >= key) {
            return Ok(self.found.as_deref());
        }
        if let Some(root) = self.root.take() {
            self.trail.push(load(
                self.read,
                &NodeHandle::Hash(root.as_bytes()),
                &H256::zero(),
                0,
                &self.path,
            )?);
        }
        // Bound: each pass pops one frame from `self.trail` until `self.path` is a prefix of `key` or empty.
        while !within(key, &self.path) {
            let _ = self.ascend();
        }
        let mut seek = Seek::Key(NibbleSlice::new(key));
        // Bound: each pass descends an edge or pops an exhausted frame until a value is found or `self.trail` is empty.
        while let Some(frame) = self.trail.last() {
            match frame.step(&seek)? {
                Step::After => {
                    let Some(edge) = self.ascend() else {
                        self.found = None;
                        return Ok(None);
                    };
                    seek = Seek::Sibling(edge);
                }
                Step::Value(partial) => {
                    self.found = Some(key_at(&self.path, &partial)?);
                    return Ok(self.found.as_deref());
                }
                Step::Child { partial, handle, edge, descends_from_key } => {
                    self.path.append_partial(partial.right());
                    self.path.push(edge);
                    self.trail.push(load(
                        self.read,
                        &handle,
                        &frame.hash.unwrap_or(H256::zero()),
                        edge,
                        &self.path,
                    )?);
                    if !descends_from_key {
                        seek = Seek::First;
                    }
                }
            }
        }
        Ok(None)
    }

    fn ascend(&mut self) -> Option<u8> {
        let child = self.trail.pop()?;
        let parent = self.trail.last()?;
        self.path.drop_lasts(self.path.len() - parent.depth);
        Some(child.edge)
    }
}

enum Seek<'key> {
    Key(NibbleSlice<'key>),
    First,
    Sibling(u8),
}

enum Step<'node> {
    Value(NibbleSlice<'node>),
    Child {
        partial: NibbleSlice<'node>,
        handle: NodeHandle<'node>,
        edge: u8,
        descends_from_key: bool,
    },
    After,
}

enum Bound {
    ValueOrFirst,
    At(u8),
    After(u8),
    Past,
}

impl Frame {
    fn step(&self, seek: &Seek<'_>) -> Result<Step<'_>, StoreError> {
        let data = self.node.data();
        Ok(match self.node.node_plan() {
            NodePlan::Empty => Step::After,
            NodePlan::Leaf { partial, value: _ } => {
                let partial = partial.build(data);
                match seek {
                    Seek::Key(key) if key.mid(self.depth) > partial => Step::After,
                    Seek::Key(_) | Seek::First => Step::Value(partial),
                    Seek::Sibling(_) => Step::After,
                }
            }
            NodePlan::NibbledBranch { partial, value, children } => {
                let partial = partial.build(data);
                let bound = match seek {
                    Seek::First => Bound::ValueOrFirst,
                    Seek::Key(key) => bound(&key.mid(self.depth), &partial),
                    Seek::Sibling(edge) => Bound::After(*edge),
                };
                match bound {
                    Bound::ValueOrFirst if value.is_some() => Step::Value(partial),
                    Bound::Past => Step::After,
                    Bound::ValueOrFirst | Bound::At(_) | Bound::After(_) => {
                        branch(data, &partial, children, &bound)
                    }
                }
            }
            NodePlan::Branch { value: _, children: _ }
            | NodePlan::Extension { partial: _, child: _ } => {
                return Err(StoreError::MalformedTrie);
            }
        })
    }
}

fn bound(key: &NibbleSlice<'_>, partial: &NibbleSlice<'_>) -> Bound {
    if key.starts_with(partial) && key.len() > partial.len() {
        Bound::At(key.at(partial.len()))
    } else if key > partial {
        Bound::Past
    } else {
        Bound::ValueOrFirst
    }
}

fn branch<'node>(
    data: &'node [u8],
    partial: &NibbleSlice<'node>,
    children: &[Option<NodeHandlePlan>; BRANCH_WIDTH],
    bound: &Bound,
) -> Step<'node> {
    let start = match bound {
        Bound::ValueOrFirst => 0,
        Bound::At(edge) => usize::from(*edge),
        Bound::After(edge) => usize::from(*edge) + 1,
        Bound::Past => return Step::After,
    };
    for (index, child) in children.iter().enumerate().skip(start) {
        if let Some(child) = child {
            return Step::Child {
                partial: *partial,
                handle: child.build(data),
                edge: u8::try_from(index).expect("a branch slot fits a nibble"),
                descends_from_key: matches!(bound, Bound::At(_)) && index == start,
            };
        }
    }
    Step::After
}

fn within(key: &[u8], path: &NibbleVec) -> bool {
    let (bytes, nibble) = path.as_prefix();
    key.starts_with(bytes)
        && nibble.is_none_or(|nibble| {
            key.get(bytes.len()).is_some_and(|byte| byte & HIGH_NIBBLE == nibble)
        })
}

fn key_at(prefix: &NibbleVec, partial: &NibbleSlice<'_>) -> Result<Vec<u8>, StoreError> {
    let mut key = prefix.clone();
    key.append_partial(partial.right());
    let (bytes, nibble) = key.as_prefix();
    if let Some(nibble) = nibble {
        let cause = TrieError::ValueAtIncompleteKey(Vec::from(bytes), nibble);
        return Err(StoreError::from(MerkleError::from(Box::new(cause))));
    }
    Ok(Vec::from(bytes))
}

fn load(
    read: &Read<'_>,
    handle: &NodeHandle<'_>,
    parent: &H256,
    edge: u8,
    path: &NibbleVec,
) -> Result<Frame, StoreError> {
    let (hash, bytes) = match *handle {
        NodeHandle::Hash(encoded) => {
            let Ok(hash) = <[u8; size_of::<H256>()]>::try_from(encoded) else {
                let cause = TrieError::InvalidHash(*parent, Vec::from(encoded));
                return Err(StoreError::from(MerkleError::from(Box::new(cause))));
            };
            let hash = H256::from(hash);
            let Some(bytes) = read(&hash, path.as_prefix())? else {
                let cause = if path.is_empty() {
                    TrieError::InvalidStateRoot(hash)
                } else {
                    TrieError::IncompleteDatabase(hash)
                };
                return Err(StoreError::from(MerkleError::from(Box::new(cause))));
            };
            (Some(hash), bytes)
        }
        NodeHandle::Inline(inline) => (None, Vec::from(inline)),
    };
    let node = OwnedNode::new::<Codec>(bytes).map_err(|error| {
        MerkleError::from(Box::new(TrieError::DecoderError(hash.unwrap_or(*parent), error)))
    })?;
    Ok(Frame { hash, node, depth: path.len(), edge })
}

#[cfg(test)]
mod tests;
