use crate::decode::Depth;
use crate::error::ErrorKind;
use crate::scale::ScaleError;
use core::cmp::Ordering;
use core::error;
use hash_db::{HashDB, Prefix};
use parity_scale_codec::{Compact, Decode, DecodeWithMemTracking, Encode, Input};
use scale_info::Path;
use scale_info::form::PortableForm;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::TRIE_VALUE_NODE_THRESHOLD;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
use sp_trie::{LayoutV0, LayoutV1};
use std::fmt;
use std::sync::{Arc, OnceLock};
use trie_db::node::{Node, NodeHandle, OwnedNode, Value};
use trie_db::{
    ChildReference, MerkleValue, NibbleSlice, NibbleVec, NodeCodec as _, ProcessEncodedNode,
    TrieBuilder, TrieLayout, TrieRoot, trie_visit,
};

/// Bytes of the key prefix that names a main-trie boundary node.
const PREFIX_LEN: usize = 32;

/// Children of a branch node, one for each nibble.
const BRANCH_CHILDREN: usize = 16;

/// The root of the empty trie.
pub const EMPTY_TRIE_ROOT: H256 = H256([
    0x03, 0x17, 0x0A, 0x2E, 0x75, 0x97, 0xB7, 0xB7, 0xE3, 0xD8, 0x4C, 0x05, 0x39, 0x1D, 0x13, 0x9A,
    0x62, 0xB1, 0x57, 0xE7, 0x87, 0x86, 0xD8, 0xC0, 0x82, 0xF2, 0x9D, 0xCF, 0x4C, 0x11, 0x13, 0x14,
]);

/// Reasons merkle values or trie nodes are refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MerkleError {
    /// A trie node does not decode.
    Decode(sp_trie::Error<H256>),
    /// A descendant depth exceeds the nibbles of its prefix.
    DepthTooLarge,
    /// Two merkle values have one key.
    DuplicateKey,
    /// A hash is not 32 bytes.
    HashLengthMismatch {
        /// Bytes the hash has.
        found: usize,
    },
    /// A branch's child reference is neither an inline node nor a 32-byte hash.
    InvalidChildReference,
    /// Keys or changes are not in strictly ascending order.
    InvalidOrder {
        /// Position of the first key that is not above its predecessor.
        index: usize,
    },
    /// The encoded rows of merkle values do not decode; the inner error says why.
    InvalidRows(ScaleError),
    /// A boundary entry holds a hash where its node bytes are required.
    MissingNode,
    /// A key is not the key `Entry::of` gives its bytes, so no main-trie merkle value has it.
    NonCanonicalKey,
    /// A boundary node is not its own canonical encoding.
    NonCanonicalNode,
    /// A node's partial key does not continue the path to its depth.
    PartialMismatch,
    /// A trie traversal failed.
    Traverse(Box<sp_trie::TrieError<LayoutV1<BlakeTwo256>>>),
    /// A node is of a kind other than a leaf or a nibbled branch.
    UnsupportedNode,
}

impl MerkleError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::Decode(_)
            | Self::DepthTooLarge
            | Self::DuplicateKey
            | Self::HashLengthMismatch { found: _ }
            | Self::InvalidChildReference
            | Self::InvalidOrder { index: _ }
            | Self::MissingNode
            | Self::NonCanonicalKey
            | Self::NonCanonicalNode
            | Self::PartialMismatch
            | Self::Traverse(_)
            | Self::UnsupportedNode => ErrorKind::Source,
            Self::InvalidRows(source) => source.kind(),
        }
    }
}

impl From<sp_trie::Error<H256>> for MerkleError {
    fn from(source: sp_trie::Error<H256>) -> Self {
        Self::Decode(source)
    }
}

impl From<Box<sp_trie::TrieError<LayoutV1<BlakeTwo256>>>> for MerkleError {
    fn from(source: Box<sp_trie::TrieError<LayoutV1<BlakeTwo256>>>) -> Self {
        Self::Traverse(source)
    }
}

impl From<ScaleError> for MerkleError {
    fn from(source: ScaleError) -> Self {
        Self::InvalidRows(source)
    }
}

impl fmt::Display for MerkleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decode(_) => f.write_str("trie node does not decode"),
            Self::DepthTooLarge => f.write_str("descendant depth exceeds its prefix"),
            Self::DuplicateKey => f.write_str("merkle value key repeats"),
            Self::HashLengthMismatch { found } => {
                write!(f, "hash has {found} bytes, expected 32")
            }
            Self::InvalidChildReference => f.write_str("child reference is invalid"),
            Self::InvalidOrder { index } => write!(f, "key {index} is not above its predecessor"),
            Self::InvalidRows(_) => f.write_str("merkle value rows do not decode"),
            Self::MissingNode => f.write_str("boundary node bytes are required"),
            Self::NonCanonicalKey => f.write_str("entry has no main-trie merkle value"),
            Self::NonCanonicalNode => f.write_str("boundary node has a noncanonical encoding"),
            Self::PartialMismatch => f.write_str("node does not consume its entry prefix"),
            Self::Traverse(_) => f.write_str("trie traversal failed"),
            Self::UnsupportedNode => f.write_str("node is not a leaf or nibbled branch"),
        }
    }
}

// The trie errors implement `MerkleError` only under sp-trie's metrics-bearing `std` feature, so their
// variants have no source here.
impl error::Error for MerkleError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InvalidRows(source) => Some(source),
            Self::Decode(_)
            | Self::DepthTooLarge
            | Self::DuplicateKey
            | Self::HashLengthMismatch { found: _ }
            | Self::InvalidChildReference
            | Self::InvalidOrder { index: _ }
            | Self::MissingNode
            | Self::NonCanonicalKey
            | Self::NonCanonicalNode
            | Self::PartialMismatch
            | Self::Traverse(_)
            | Self::UnsupportedNode => None,
        }
    }
}

/// The main-trie key region one merkle value covers.
#[derive(Debug, Clone)]
pub enum Key<S> {
    /// Every key outside the child-storage prefix that starts with these 32 bytes.
    Prefix([u8; PREFIX_LEN]),
    /// One key shorter than 32 bytes, outside the child-storage prefix.
    Short(S),
    /// Every key under the child-storage prefix, where the main trie holds child trie roots.
    ChildRoots,
}

impl<S: Encode> Encode for Key<S> {
    fn size_hint(&self) -> usize {
        match self {
            Self::Prefix(prefix) => 1 + prefix.size_hint(),
            Self::Short(key) => 1 + key.size_hint(),
            Self::ChildRoots => 1,
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Prefix(prefix) => {
                0_u8.encode_to(dest);
                prefix.encode_to(dest);
            }
            Self::Short(key) => {
                1_u8.encode_to(dest);
                key.encode_to(dest);
            }
            Self::ChildRoots => 2_u8.encode_to(dest),
        }
    }
}

/// One kind of history the store keeps per block.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Entry {
    /// Main-trie storage in one key region.
    Main(Key<Box<[u8]>>),
    /// The child trie under this storage key.
    Child(Box<[u8]>),
    /// Block bodies.
    Extrinsics,
    /// The index over storage map keys of the portable type at this path.
    Index(Path<PortableForm>),
}

impl Entry {
    /// Advances over one Entry without allocating, with the same accept or reject result as
    /// decoding it. `MerkleError` messages may differ. Trailing bytes remain available to the caller.
    #[expect(
        clippy::same_name_method,
        reason = "the skip of `Decode` advances over a decoded value, and callers name this one on `Entry`"
    )]
    pub fn skip(input: &mut &[u8]) -> Result<(), parity_scale_codec::Error> {
        fn take<'input>(
            input: &mut &'input [u8],
            length: usize,
        ) -> Result<&'input [u8], parity_scale_codec::Error> {
            let (value, rest) = input.split_at_checked(length).ok_or("not enough Entry input")?;
            *input = rest;
            Ok(value)
        }
        fn bytes<'input>(
            input: &mut &'input [u8],
        ) -> Result<&'input [u8], parity_scale_codec::Error> {
            let declared = Compact::<u32>::decode(input)?.0;
            let Ok(length) = usize::try_from(declared) else {
                return Err(parity_scale_codec::Error::from("Entry too long"));
            };
            take(input, length)
        }
        match u8::decode(input)? {
            0 => {
                let prefix = take(input, PREFIX_LEN)?;
                if prefix.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
                    return Err(parity_scale_codec::Error::from("noncanonical main-trie entry"));
                }
            }
            1 => {
                let key = bytes(input)?;
                if key.len() >= PREFIX_LEN || key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
                    return Err(parity_scale_codec::Error::from("noncanonical main-trie entry"));
                }
            }
            2 | 4 => {}
            3 => {
                let _ = bytes(input)?;
            }
            5 => {
                let count = Compact::<u32>::decode(input)?.0;
                for _ in 0..count {
                    let Ok(_) = core::str::from_utf8(bytes(input)?) else {
                        return Err(parity_scale_codec::Error::from("invalid Entry path UTF-8"));
                    };
                }
            }
            _ => return Err(parity_scale_codec::Error::from("invalid Entry variant")),
        }
        Ok(())
    }

    /// The main-trie key region that holds `key`.
    pub fn of(key: &[u8]) -> Key<&[u8]> {
        if key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
            Key::ChildRoots
        } else {
            match key.first_chunk::<PREFIX_LEN>() {
                Some(prefix) => Key::Prefix(*prefix),
                None => Key::Short(key),
            }
        }
    }
}

impl<S: AsRef<[u8]>> Key<S> {
    /// The main-trie bytes the key names: its prefix, its whole short key or the child-storage prefix.
    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Prefix(id) => id,
            Self::Short(key) => key.as_ref(),
            Self::ChildRoots => DEFAULT_CHILD_STORAGE_KEY_PREFIX,
        }
    }

    fn compare<T: AsRef<[u8]>>(&self, other: &Key<T>) -> Ordering {
        match (self, other) {
            (Self::Prefix(left), Key::Prefix(right)) => left.cmp(right),
            (Self::Short(left), Key::Short(right)) => left.as_ref().cmp(right.as_ref()),
            (Self::ChildRoots, Key::ChildRoots) => Ordering::Equal,
            (Self::Prefix(_), _) | (Self::Short(_), Key::ChildRoots) => Ordering::Less,
            (_, Key::Prefix(_)) | (Self::ChildRoots, Key::Short(_)) => Ordering::Greater,
        }
    }
}

impl<S: AsRef<[u8]>, T: AsRef<[u8]>> PartialEq<Key<T>> for Key<S> {
    fn eq(&self, other: &Key<T>) -> bool {
        self.compare(other).is_eq()
    }
}
impl<S: AsRef<[u8]>> Eq for Key<S> {}
impl<S: AsRef<[u8]>, T: AsRef<[u8]>> PartialOrd<Key<T>> for Key<S> {
    fn partial_cmp(&self, other: &Key<T>) -> Option<Ordering> {
        Some(self.compare(other))
    }
}
impl<S: AsRef<[u8]>> Ord for Key<S> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.compare(other)
    }
}

impl Key<&[u8]> {
    /// Owns a short key only when its classification must outlive the input.
    pub fn into_owned(self) -> Key<Box<[u8]>> {
        match self {
            Self::Prefix(prefix) => Key::Prefix(prefix),
            Self::Short(key) => Key::Short(Box::from(key)),
            Self::ChildRoots => Key::ChildRoots,
        }
    }
}

impl DecodeWithMemTracking for Key<Box<[u8]>> {}

impl Decode for Key<Box<[u8]>> {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        Self::tagged(u8::decode(input)?, input)
    }
}

impl Key<Box<[u8]>> {
    /// The key a variant tag introduces, refused unless it is the key `Entry::of` gives its bytes.
    fn tagged<I: Input>(tag: u8, input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        let key = match tag {
            0 => Self::Prefix(<[u8; PREFIX_LEN]>::decode(input)?),
            1 => Self::Short(Vec::<u8>::decode(input)?.into_boxed_slice()),
            2 => Self::ChildRoots,
            _ => return Err(parity_scale_codec::Error::from("invalid Key variant")),
        };
        if !key.canonical() {
            return Err(parity_scale_codec::Error::from("noncanonical main-trie entry"));
        }
        Ok(key)
    }

    fn canonical(&self) -> bool {
        match self {
            Self::Prefix(prefix) => !prefix.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX),
            Self::Short(key) => {
                key.len() < PREFIX_LEN && !key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            }
            Self::ChildRoots => true,
        }
    }
}

impl fmt::Debug for Entry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Main(key) => key.fmt(f),
            Self::Child(key) => f.debug_tuple("Child").field(key).finish(),
            Self::Extrinsics => f.write_str("Extrinsics"),
            Self::Index(path) => f.debug_tuple("Index").field(path).finish(),
        }
    }
}

impl Encode for Entry {
    fn size_hint(&self) -> usize {
        match self {
            Self::Main(key) => key.size_hint(),
            Self::Child(key) => 1 + key.size_hint(),
            Self::Extrinsics => 1,
            Self::Index(path) => 1 + path.size_hint(),
        }
    }

    fn encode_to<T: parity_scale_codec::Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Main(key) => key.encode_to(dest),
            Self::Child(key) => {
                3_u8.encode_to(dest);
                key.encode_to(dest);
            }
            Self::Extrinsics => 4_u8.encode_to(dest),
            Self::Index(path) => {
                5_u8.encode_to(dest);
                path.encode_to(dest);
            }
        }
    }
}

impl DecodeWithMemTracking for Entry {}

impl Decode for Entry {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        Ok(match u8::decode(input)? {
            3 => Self::Child(Vec::<u8>::decode(input)?.into_boxed_slice()),
            4 => Self::Extrinsics,
            5 => Self::Index(Path::<PortableForm>::decode(input)?),
            tag @ 0..=2 => Self::Main(Key::tagged(tag, input)?),
            _ => return Err(parity_scale_codec::Error::from("invalid Entry variant")),
        })
    }
}

/// One block's merkle values; the root is folded at most once and travels with every clone.
#[expect(
    clippy::disallowed_types,
    reason = "each memo is computed once per value and shared by its clones, not process-wide state"
)]
#[derive(Clone)]
pub struct MerkleValues {
    elements: Arc<[Element]>,
    #[expect(
        clippy::type_complexity,
        reason = "each element memo keeps its descendant depth and native flagged child reference together"
    )]
    derived: Arc<[(usize, OnceLock<(bool, ChildReference<H256>)>)]>,
    root: Arc<OnceLock<H256>>,
}

impl fmt::Debug for MerkleValues {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MerkleValues")
            .field("elements", &self.elements)
            .field("root", &self.root)
            .finish()
    }
}

impl PartialEq for MerkleValues {
    fn eq(&self, other: &Self) -> bool {
        self.elements == other.elements
    }
}

impl Eq for MerkleValues {}

/// Storage bytes and whether the trie refers to the value by hash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Encode)]
pub struct StorageBytes<B> {
    /// Whether the trie refers to the value by hash.
    pub hashed: bool,
    /// The bytes supplied by the storage operation.
    pub bytes: B,
}

impl<B> StorageBytes<B> {
    /// A value stored inline in its trie node.
    pub const fn inline(bytes: B) -> Self {
        Self { hashed: false, bytes }
    }

    /// A value referenced by its hash in the trie.
    pub const fn hashed(bytes: B) -> Self {
        Self { hashed: true, bytes }
    }
}

impl<B: AsRef<[u8]>> StorageBytes<B> {
    /// The same value with its bytes borrowed.
    pub fn as_slice(&self) -> StorageBytes<&[u8]> {
        StorageBytes { hashed: self.hashed, bytes: self.bytes.as_ref() }
    }
}

impl StorageBytes<&[u8]> {
    /// Copies the bytes into an owned vector and preserves their hash flag.
    pub fn into_owned(self) -> StorageBytes<Vec<u8>> {
        StorageBytes { hashed: self.hashed, bytes: Vec::from(self.bytes) }
    }
}

/// The merkle value of one key region.
#[derive(Clone, PartialEq, Eq)]
pub enum Element {
    /// The trie node at a 32-byte key prefix.
    Prefix {
        /// The key prefix.
        id: [u8; PREFIX_LEN],
        /// The trie node at the prefix.
        node: Arc<OwnedNode<Vec<u8>>>,
    },
    /// The trie node at the child-storage prefix.
    ChildRoots {
        /// The trie node at the prefix.
        node: Arc<OwnedNode<Vec<u8>>>,
    },
    /// The storage value at a short key.
    Short {
        /// The storage key.
        key: Arc<[u8]>,
        /// Whether `value` is the hash of the storage value rather than the value.
        hashed: bool,
        /// The storage value, or its hash when `hashed`.
        value: Arc<[u8]>,
    },
}

impl fmt::Debug for Element {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let StorageBytes { hashed, bytes } = self.value();
        f.debug_struct("Element")
            .field("key", &self.key())
            .field("hashed", &hashed)
            .field("value", &bytes)
            .finish()
    }
}

/// Whether a trie node is the root of the trie.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Root,
    Inner,
}

impl Element {
    /// Decodes a value at `entry`, without establishing its descendant depth. Supply node bytes
    /// for prefix and child-root entries, or an inline value or 32-byte hash for a short key.
    /// Refuses noncanonical keys, encodings and hash lengths as source errors.
    pub fn new(entry: Key<Box<[u8]>>, value: StorageBytes<Vec<u8>>) -> Result<Self, MerkleError> {
        if !entry.canonical() {
            return Err(MerkleError::NonCanonicalKey);
        }
        Self::decoded(entry, value)
    }

    fn decoded(entry: Key<Box<[u8]>>, value: StorageBytes<Vec<u8>>) -> Result<Self, MerkleError> {
        Ok(match entry {
            Key::Short(key) => {
                if value.hashed && value.bytes.len() != H256::len_bytes() {
                    return Err(MerkleError::HashLengthMismatch { found: value.bytes.len() });
                }
                Self::Short {
                    key: Arc::from(key),
                    hashed: value.hashed,
                    value: Arc::from(value.bytes),
                }
            }
            Key::Prefix(id) => Self::Prefix { id, node: boundary_node(value)? },
            Key::ChildRoots => Self::ChildRoots { node: boundary_node(value)? },
        })
    }

    /// Whether the bytes are a hash, and the node bytes or the short key's value or hash.
    pub fn value(&self) -> StorageBytes<&[u8]> {
        match self {
            Self::Prefix { node, id: _ } | Self::ChildRoots { node } => {
                StorageBytes::inline(node.data())
            }
            Self::Short { hashed, value, key: _ } => StorageBytes { hashed: *hashed, bytes: value },
        }
    }

    /// The main-trie bytes of the element's key region.
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Prefix { id, node: _ } => id,
            Self::ChildRoots { node: _ } => DEFAULT_CHILD_STORAGE_KEY_PREFIX,
            Self::Short { key, hashed: _, value: _ } => key,
        }
    }
}

/// The depth that separates `element` from the elements next to it.
fn neighbor_depth(element: &Element, before: Option<&Element>, after: Option<&Element>) -> usize {
    before.into_iter().chain(after).fold(0, |depth, neighbor| {
        depth.max(
            1 + NibbleSlice::new(element.key()).common_prefix(&NibbleSlice::new(neighbor.key())),
        )
    })
}

/// Levels a node and the inline children inside it nest: an inline child is shorter than a hash,
/// and each child inside it is shorter than its parent, so a chain of them ends within the bytes
/// of one hash.
const MAX_INLINE_NESTING: usize = 32;

/// Whether `data` is `node`'s own encoding. sp-trie's codec decodes every child other than a
/// 32-byte hash as inline, and writes every node of 32 bytes or more by its hash, so a canonical
/// inline child is shorter than a hash and canonical itself.
fn canonical(node: Node<'_>, data: &[u8], depth: Depth) -> Result<bool, MerkleError> {
    // A chain of inline children longer than one hash holds is not canonical.
    let Some(below) = depth.descend() else { return Ok(false) };
    let mut partial = NibbleVec::new();
    if let Node::Leaf(own, _) | Node::NibbledBranch(own, _, _) = &node {
        partial.append_partial(own.right());
    }
    if let Node::NibbledBranch(_, children, _) = &node {
        for child in children.iter().flatten() {
            if let NodeHandle::Inline(inline) = child
                && !(inline.len() < H256::len_bytes()
                    && canonical(
                        sp_trie::NodeCodec::<BlakeTwo256>::decode(inline)?,
                        inline,
                        below,
                    )?)
            {
                return Ok(false);
            }
        }
    }
    Ok(encode(node, &partial)? == data)
}

/// The node bytes of a boundary entry, refused unless they are canonical.
fn boundary_node(value: StorageBytes<Vec<u8>>) -> Result<Arc<OwnedNode<Vec<u8>>>, MerkleError> {
    if value.hashed {
        return Err(MerkleError::MissingNode);
    }
    // Keep only the encoded bytes: kept ownership must not hide excess Vec capacity.
    let node = OwnedNode::new::<sp_trie::NodeCodec<BlakeTwo256>>(
        value.bytes.into_boxed_slice().into_vec(),
    )?;
    if !canonical(node.node(), node.data(), Depth::new(MAX_INLINE_NESTING))? {
        return Err(MerkleError::NonCanonicalNode);
    }
    Ok(Arc::new(node))
}

/// Checks a decoded element at the descendant depth derived from its adjacent ordered keys.
///
/// For a prefix or child-root node, supply a depth no greater than its entry key's nibble length.
/// Short values require no positioning. A prefix or child-root node must be a leaf or nibbled
/// branch consuming its entry prefix at that depth; a mismatch is a source error.
pub fn validate_depth(element: &Element, depth: usize) -> Result<(), MerkleError> {
    if let Element::Prefix { node, id: _ } | Element::ChildRoots { node } = element {
        let partial = match node.node() {
            Node::Leaf(partial, _) | Node::NibbledBranch(partial, _, _) => partial,
            Node::Empty | Node::Extension(..) | Node::Branch(..) => {
                return Err(MerkleError::UnsupportedNode);
            }
        };
        if !partial.starts_with(&NibbleSlice::new_offset(element.key(), depth)) {
            return Err(MerkleError::PartialMismatch);
        }
    }
    Ok(())
}

/// One merkle value before it is checked and positioned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    /// The key region the value stands for.
    pub entry: Key<Box<[u8]>>,
    /// The node bytes, or the short key's value or hash.
    pub value: StorageBytes<Vec<u8>>,
}

/// One key's value as a trie holds it, the input of [`rebuild`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRow {
    /// The full key.
    pub key: Vec<u8>,
    /// The original value bytes and how the trie keeps them.
    pub value: StorageBytes<Vec<u8>>,
}

/// A row as `MerkleValues::encode` writes it. It decodes field by field, as the tuple it replaced
/// did, because a derived `Decode` prefixes every codec error with the name of the field that
/// failed.
struct Stored {
    entry: Key<Box<[u8]>>,
    hashed: bool,
    value: Vec<u8>,
}

impl Decode for Stored {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        Ok(Self {
            entry: Key::decode(input)?,
            hashed: bool::decode(input)?,
            value: Vec::decode(input)?,
        })
    }
}

impl MerkleValues {
    /// ```compile_fail,E0308
    /// use shukuzo_core::merkle::{Entry, MerkleValues, Row, StorageBytes};
    /// MerkleValues::new(vec![Row { entry: Entry::Extrinsics, value: StorageBytes { hashed: false, bytes: Vec::new() } }]);
    /// ```
    pub fn new(rows: Vec<Row>) -> Result<Self, MerkleError> {
        let elements: Result<Vec<Element>, MerkleError> =
            rows.into_iter().map(|Row { entry, value }| Element::new(entry, value)).collect();
        Self::from_elements(elements?)
    }

    /// Orders decoded elements and positions each at its descendant depth, refusing duplicate keys
    /// and nodes that do not continue their entry's path.
    #[expect(clippy::disallowed_types, reason = "the memo cells belong to the value being built")]
    pub fn from_elements(mut elements: Vec<Element>) -> Result<Self, MerkleError> {
        elements.sort_unstable_by(|left, right| left.key().cmp(right.key()));
        // reason: `Entry::of` makes every key that prefixes another entry's key a short key,
        // whose node is the branch with its value, so distinct keys are distinct entries.
        if elements.array_windows().any(|[left, right]| left.key() == right.key()) {
            return Err(MerkleError::DuplicateKey);
        }
        let derived: Vec<_> = descendant_depths(elements.iter().map(Element::key))
            .into_iter()
            .map(|depth| (depth, OnceLock::new()))
            .collect();
        // reason: `descendant_depths` gives one depth for each element, so `derived` and `elements`
        // have one length.
        for (element, (depth, _)) in elements.iter().zip(&derived) {
            validate_depth(element, *depth)?;
        }
        Ok(Self {
            elements: Arc::from(elements),
            derived: Arc::from(derived),
            root: Arc::new(OnceLock::new()),
        })
    }

    /// Derives a successor from strictly byte-key-ordered, unique changes. `source_depth`
    /// names the changed boundary node's encoding before it is moved to its successor depth:
    /// already positioned rows use `|_, depth| depth`; standalone suffix roots use
    /// `|key, _| key.len() * 2`. Short values have no positioned node encoding.
    #[expect(
        clippy::type_complexity,
        reason = "ordered changes keep the native key and optional flagged raw value in one owned batch"
    )]
    #[expect(clippy::disallowed_types, reason = "the memo cells belong to the value being built")]
    pub fn apply<F: Fn(&[u8], usize) -> usize>(
        &self,
        rows: Vec<(Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>)>,
        source_depth: F,
    ) -> Result<Self, MerkleError> {
        if rows.is_empty() {
            return Ok(self.clone());
        }
        if let Some(at) =
            rows.array_windows().position(|[left, right]| left.0.bytes() >= right.0.bytes())
        {
            return Err(MerkleError::InvalidOrder { index: at + 1 });
        }
        let capacity = self.elements.len() + rows.len();
        let mut elements = Vec::with_capacity(capacity);
        let mut derived = Vec::with_capacity(capacity);
        let mut previous = self.elements.iter().enumerate().peekable();
        let mut changes = rows.into_iter().peekable();
        let mut merged = core::iter::from_fn(|| {
            loop {
                let old = match changes.peek() {
                    Some((key, _)) => previous.next_if(|(_, element)| element.key() < key.bytes()),
                    None => previous.next(),
                };
                if let Some((index, element)) = old {
                    return Some(Ok((element.clone(), Some(index))));
                }
                let (key, value) = changes.next()?;
                if !key.canonical() {
                    return Some(Err(MerkleError::NonCanonicalKey));
                }
                let _: Option<_> = previous.next_if(|(_, element)| element.key() == key.bytes());
                if let Some(value) = value {
                    return Some(Element::decoded(key, value).map(|element| (element, None)));
                }
            }
        });
        let mut pending = merged.next().transpose()?;
        let mut left = None;
        while let Some((mut element, origin)) = pending {
            pending = merged.next().transpose()?;
            let unchanged = origin
                .filter(|&old| self.is_unchanged(old, left, elements.len(), pending.as_ref()));
            let depth = match unchanged {
                Some(old) => self.derived_at(old).0,
                None => neighbor_depth(
                    &element,
                    elements.last(),
                    pending.as_ref().map(|(ahead, _)| ahead),
                ),
            };
            if let Some(old) = origin.filter(|&old| self.derived_at(old).0 == depth) {
                derived.push(self.derived_at(old).clone());
            } else {
                element = self.repositioned(element, origin, depth, &source_depth)?;
                derived.push((depth, OnceLock::new()));
            }
            elements.push(element);
            left = origin;
        }
        Ok(Self {
            elements: Arc::from(elements),
            derived: Arc::from(derived),
            root: Arc::new(OnceLock::new()),
        })
    }

    /// Whether the element kept from `old` still has the neighbors it had in this version.
    fn is_unchanged(
        &self,
        old: usize,
        left: Option<usize>,
        kept: usize,
        pending: Option<&(Element, Option<usize>)>,
    ) -> bool {
        let left_unchanged = match old.checked_sub(1) {
            Some(before) => left == Some(before),
            None => kept == 0,
        };
        let right_unchanged = match (pending, self.elements.get(old + 1)) {
            (Some((_, Some(next))), Some(_)) => *next == old + 1,
            (None, None) => true,
            _ => false,
        };
        left_unchanged && right_unchanged
    }

    /// The element moved from its depth in this version, or from `source_depth`, to `depth`.
    fn repositioned<F: Fn(&[u8], usize) -> usize>(
        &self,
        element: Element,
        origin: Option<usize>,
        depth: usize,
        source_depth: F,
    ) -> Result<Element, MerkleError> {
        let from = match origin {
            Some(old) => self.derived_at(old).0,
            None => source_depth(element.key(), depth),
        };
        let element = moved(element, from, depth)?;
        // reason: repositioning a proven node keeps its own partial key below the new depth,
        // so only a changed row is checked.
        if origin.is_none() {
            validate_depth(&element, depth)?;
        }
        Ok(element)
    }

    /// The descendant depth derived from this version's ordered entry keys.
    pub fn depth(&self, index: usize) -> usize {
        self.derived_at(index).0
    }

    #[expect(clippy::disallowed_types, reason = "the memo cell belongs to the value that holds it")]
    fn derived_at(&self, index: usize) -> &(usize, OnceLock<(bool, ChildReference<H256>)>) {
        self.derived.get(index).expect("derived holds one entry for each element")
    }

    fn element_at(&self, index: usize) -> &Element {
        self.elements.get(index).expect("an index names one element of these values")
    }

    /// The root if an earlier fold or materialization computed it.
    pub fn computed_root(&self) -> Option<H256> {
        self.root.get().copied()
    }

    /// The block's state root, folded on first use.
    pub fn root(&self) -> H256 {
        *self.root.get_or_init(|| self.fold(None))
    }

    /// Writes the main trie's nodes into `db` and returns the root, which later `root` calls reuse.
    pub fn materialize(&self, db: &mut dyn HashDB<BlakeTwo256, Vec<u8>>) -> H256 {
        let root = self.fold(Some(db));
        *self.root.get_or_init(|| root)
    }

    fn fold<'fold>(&'fold self, db: Option<&'fold mut dyn HashDB<BlakeTwo256, Vec<u8>>>) -> H256 {
        let mut substitution = Substitution {
            values: Values::Elements { values: self, db },
            root: TrieRoot::default(),
        };
        // reason: each placeholder value is its element's index, inline under either layout,
        // so every node holding a value names the element it stands for.
        trie_visit::<LayoutV1<BlakeTwo256>, _, _, _, _>(
            self.elements
                .iter()
                .enumerate()
                .map(|(index, element)| (element.key(), index.to_le_bytes())),
            &mut substitution,
        );
        // reason: trie_visit always emits a root, including the empty input.
        substitution.root.root.expect("trie_visit emitted its root")
    }

    /// The SCALE rows of these values.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        // reason: SCALE sequence lengths must fit u32, as the codec's slice encoder requires.
        let length = u32::try_from(self.elements.len()).expect("an element count fits in u32");
        Compact(length).encode_to(&mut bytes);
        for element in self.elements.iter() {
            match element {
                Element::Prefix { id, node: _ } => {
                    0_u8.encode_to(&mut bytes);
                    id.encode_to(&mut bytes);
                }
                Element::Short { key, hashed: _, value: _ } => {
                    1_u8.encode_to(&mut bytes);
                    key.encode_to(&mut bytes);
                }
                Element::ChildRoots { node: _ } => 2_u8.encode_to(&mut bytes),
            }
            let StorageBytes { hashed, bytes: value } = element.value();
            (hashed, value).encode_to(&mut bytes);
        }
        bytes
    }

    /// Verifies and decodes rows that `encode` wrote.
    pub fn decode(bytes: &[u8]) -> Result<Self, MerkleError> {
        let rows: Vec<Stored> = crate::scale::decode_all(bytes)?;
        let mut values = Vec::with_capacity(rows.len());
        for Stored { entry, hashed, value } in rows {
            values.push(Element::decoded(entry, StorageBytes { hashed, bytes: value })?);
        }
        Self::from_elements(values)
    }

    /// The changes that take these values to `next`, in key order, each changed node at its
    /// key's own depth: the rows `apply` takes with `|key, _| key.len() * 2` to derive `next`.
    #[expect(clippy::type_complexity, reason = "the changes have the shape `apply` takes")]
    pub fn changes(
        &self,
        next: &Self,
    ) -> Result<Vec<(Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>)>, MerkleError> {
        let mut changes = Vec::new();
        let mut before = self.elements.iter().enumerate().peekable();
        let mut after = next.elements.iter().enumerate().peekable();
        loop {
            let order = match (before.peek(), after.peek()) {
                (None, None) => return Ok(changes),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((_, old)), Some((_, new))) => old.key().cmp(new.key()),
            };
            if order.is_lt() {
                let (_, old) = before.next().expect("the peeked element is next");
                changes.push((Entry::of(old.key()).into_owned(), None));
                continue;
            }
            let (index, new) = after.next().expect("the peeked element is next");
            let depth = next.depth(index);
            if order.is_eq() {
                let (old_index, old) = before.next().expect("the peeked element is next");
                if old.value() == new.value() && self.depth(old_index) == depth {
                    continue;
                }
            }
            let value = match new {
                Element::Prefix { node, id: _ } | Element::ChildRoots { node } => {
                    let key = new.key();
                    let (standalone, _) =
                        closest_descendant(key, depth, key.len() * 2, node.data())?;
                    StorageBytes::inline(standalone)
                }
                Element::Short { hashed, value, key: _ } => {
                    StorageBytes { hashed: *hashed, bytes: Vec::from(&value[..]) }
                }
            };
            changes.push((Entry::of(new.key()).into_owned(), Some(value)));
        }
    }

    /// The elements in key order.
    pub fn elements(&self) -> &[Element] {
        &self.elements
    }

    /// The index of the element at entry key `key`. An element exists for every nonempty entry,
    /// so none names an empty one, which a proof shows absent.
    pub fn position(&self, key: &[u8]) -> Option<usize> {
        self.elements.binary_search_by(|element| element.key().cmp(key)).ok()
    }
}

/// `element` with its node moved from nibble depth `from` to `depth`. A short value has no node.
fn moved(element: Element, from: usize, depth: usize) -> Result<Element, MerkleError> {
    if from == depth || matches!(element, Element::Short { key: _, hashed: _, value: _ }) {
        return Ok(element);
    }
    let StorageBytes { hashed: _, bytes } = element.value();
    let (bytes, _) = closest_descendant(element.key(), from, depth, bytes)?;
    let node = Arc::new(OwnedNode::new::<sp_trie::NodeCodec<BlakeTwo256>>(
        bytes.into_boxed_slice().into_vec(),
    )?);
    Ok(match element {
        Element::Prefix { id, node: _ } => Element::Prefix { id, node },
        Element::ChildRoots { node: _ } => Element::ChildRoots { node },
        // reason: the early return above excludes Short values.
        Element::Short { key: _, hashed: _, value: _ } => unreachable!("short node reposition"),
    })
}

/// For ordered keys, the nibble depth of each key's node: one past its longest common nibble
/// prefix with either neighbour, and zero for a lone key.
pub fn descendant_depths<'keys, I: Iterator<Item = &'keys [u8]>>(mut keys: I) -> Vec<usize> {
    let Some(mut previous) = keys.next() else { return Vec::new() };
    let mut depths = vec![0];
    for key in keys {
        let depth = 1 + NibbleSlice::new(previous).common_prefix(&NibbleSlice::new(key));
        let last = depths.last_mut().expect("depths holds the first key's entry");
        *last = (*last).max(depth);
        depths.push(depth);
        previous = key;
    }
    depths
}

/// The leaf or nibbled branch `node`, whose partial key starts at nibble `from` of `prefix`,
/// re-encoded to start at nibble `depth`, with its merkle value there.
pub fn closest_descendant(
    prefix: &[u8],
    from: usize,
    depth: usize,
    node: &[u8],
) -> Result<(Vec<u8>, MerkleValue<H256>), MerkleError> {
    let nibbles = prefix.len() * 2;
    if from > nibbles || depth > nibbles {
        return Err(MerkleError::DepthTooLarge);
    }
    let node = sp_trie::NodeCodec::<BlakeTwo256>::decode(node)?;
    let is_root = depth == 0 || matches!(node, Node::Empty);
    let mut partial = NibbleVec::new();
    partial.append_partial(NibbleSlice::new_offset(prefix, depth).right());
    match &node {
        Node::Leaf(suffix, _) | Node::NibbledBranch(suffix, _, _) => {
            let previous = NibbleSlice::new_offset(prefix, from);
            if !suffix.starts_with(&previous) {
                return Err(MerkleError::PartialMismatch);
            }
            partial.append_partial(suffix.mid(previous.len()).right());
        }
        Node::Empty => {}
        Node::Extension(..) | Node::Branch(..) => return Err(MerkleError::UnsupportedNode),
    }
    let encoded = encode(node, &partial)?;
    let mut root: TrieRoot<LayoutV1<BlakeTwo256>> = TrieRoot::default();
    let reference = root.process((&[], None), encoded.clone(), is_root);
    let value = match reference {
        ChildReference::Hash(hash) => MerkleValue::Hash(hash),
        ChildReference::Inline(bytes, length) => {
            let inline = bytes.as_bytes().get(..length);
            MerkleValue::Node(Vec::from(inline.expect("an inline reference fits its buffer")))
        }
    };
    Ok((encoded, value))
}

/// Encodes a leaf or nibbled branch with `partial` in place of its own partial key.
fn encode(node: Node<'_>, partial: &NibbleVec) -> Result<Vec<u8>, MerkleError> {
    Ok(match node {
        Node::Empty => Vec::from(sp_trie::NodeCodec::<BlakeTwo256>::empty_node()),
        Node::Leaf(_, value) => {
            sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(partial.right_iter(), partial.len(), value)
        }
        Node::NibbledBranch(_, children, value) => {
            let children: Option<Vec<_>> = children
                .into_iter()
                .map(|child| child.map(ChildReference::<H256>::try_from).transpose().ok())
                .collect();
            let Some(children) = children else { return Err(MerkleError::InvalidChildReference) };
            sp_trie::NodeCodec::<BlakeTwo256>::branch_node_nibbled(
                partial.right_iter(),
                partial.len(),
                children.into_iter(),
                value,
            )
        }
        Node::Extension(..) | Node::Branch(..) => return Err(MerkleError::UnsupportedNode),
    })
}

/// A standalone trie's root node as it sits `depth` nibbles below the root of the trie that
/// holds it: its partial key loses the `depth` nibbles that path holds, and every node below it
/// is unchanged.
pub fn reposition(node: &[u8], depth: usize) -> Result<Vec<u8>, MerkleError> {
    let node = sp_trie::NodeCodec::<BlakeTwo256>::decode(node)?;
    let mut partial = NibbleVec::new();
    match &node {
        Node::Leaf(suffix, _) | Node::NibbledBranch(suffix, _, _) if suffix.len() >= depth => {
            partial.append_partial(suffix.mid(depth).right());
        }
        Node::Leaf(..) | Node::NibbledBranch(..) => return Err(MerkleError::PartialMismatch),
        Node::Empty | Node::Extension(..) | Node::Branch(..) => {
            return Err(MerkleError::UnsupportedNode);
        }
    }
    encode(node, &partial)
}

enum Values<'rows> {
    Elements {
        values: &'rows MerkleValues,
        db: Option<&'rows mut dyn HashDB<BlakeTwo256, Vec<u8>>>,
    },
    Rows {
        rows: &'rows [RawRow],
        db: &'rows mut dyn HashDB<BlakeTwo256, Vec<u8>>,
    },
}

struct Substitution<'rows> {
    values: Values<'rows>,
    root: TrieRoot<LayoutV1<BlakeTwo256>>,
}

impl Substitution<'_> {
    fn boundary(
        &mut self,
        index: usize,
        prefix: &Prefix<'_>,
        position: Position,
    ) -> ChildReference<H256> {
        let is_root = position == Position::Root;
        let Values::Elements { values, db } = &mut self.values else {
            // reason: only proven elements carry memoized boundary nodes.
            unreachable!("raw row boundary memo");
        };
        let bytes = values.element_at(index).value().bytes;
        if let Some(db) = db
            && (is_root || bytes.len() >= H256::len_bytes())
        {
            let _ = db.insert(*prefix, bytes);
        }
        let &(role, reference) = values
            .derived_at(index)
            .1
            .get_or_init(|| (is_root, self.root.process(*prefix, Vec::from(bytes), is_root)));
        if role != is_root {
            return self.root.process(*prefix, Vec::from(bytes), is_root);
        }
        if is_root {
            match reference {
                ChildReference::Hash(hash) => self.root.root = Some(hash),
                // reason: TrieRoot always hashes a root, regardless of its encoded length.
                ChildReference::Inline(..) => unreachable!("inline root memo"),
            }
        }
        reference
    }

    /// The leaf or branch at `partial` whose placeholder names one borrowed value.
    fn value<'node>(
        &mut self,
        partial: &NibbleSlice<'node>,
        children: Option<&[Option<NodeHandle<'node>>; BRANCH_CHILDREN]>,
        index: &[u8],
    ) -> Vec<u8> {
        // reason: each visitor input places its index in the inline placeholder value.
        let index = usize::from_le_bytes(
            <[u8; size_of::<usize>()]>::try_from(index)
                .expect("a placeholder holds one native-width index"),
        );
        let hash;
        let value = match &mut self.values {
            Values::Elements { values, db: _ } => match values.element_at(index) {
                Element::Prefix { node, id: _ } | Element::ChildRoots { node } => {
                    return Vec::from(node.data());
                }
                Element::Short { hashed, value, key: _ } => {
                    if *hashed {
                        Value::Node(value)
                    } else {
                        Value::Inline(value)
                    }
                }
            },
            Values::Rows { rows, db } => {
                let RawRow { key, value: StorageBytes { hashed, bytes: value } } =
                    rows.get(index).expect("an index names one row of the batch");
                if *hashed && value.len() >= value_node_threshold() {
                    // reason: SDK value nodes are stored under the full key, unlike the
                    // node's own prefix.
                    hash = db.insert((key, None), value);
                    Value::Node(hash.as_bytes())
                } else {
                    Value::Inline(value)
                }
            }
        };
        let node = match children {
            Some(children) => Node::NibbledBranch(*partial, *children, Some(value)),
            None => Node::Leaf(*partial, value),
        };
        let mut nibbles = NibbleVec::new();
        nibbles.append_partial(partial.right());
        // reason: trie_visit's children are references its codec encoded.
        encode(node, &nibbles).expect("encoding children the SDK codec produced")
    }
}

impl ProcessEncodedNode<H256> for Substitution<'_> {
    fn process(
        &mut self,
        prefix: Prefix<'_>,
        encoded_node: Vec<u8>,
        is_root: bool,
    ) -> ChildReference<H256> {
        // reason: trie_visit produced this node with the same SDK codec.
        let node = sp_trie::NodeCodec::<BlakeTwo256>::decode(&encoded_node)
            .expect("the SDK codec decodes its own encoding");
        let position = if is_root { Position::Root } else { Position::Inner };
        if let Values::Elements { values, db: _ } = &self.values {
            let index = match node {
                Node::Leaf(_, Value::Inline(index))
                | Node::NibbledBranch(_, _, Some(Value::Inline(index))) => Some(index),
                Node::Empty
                | Node::Leaf(..)
                | Node::Extension(..)
                | Node::Branch(..)
                | Node::NibbledBranch(..) => None,
            };
            if let Some(index) = index {
                // reason: fold uses each element's native-width index as its placeholder.
                let at = usize::from_le_bytes(
                    <[u8; size_of::<usize>()]>::try_from(index)
                        .expect("a placeholder holds one native-width index"),
                );
                if !matches!(values.element_at(at), Element::Short { key: _, hashed: _, value: _ })
                {
                    return self.boundary(at, &prefix, position);
                }
            }
        }
        let encoded_node = match node {
            Node::Leaf(partial, Value::Inline(index)) => self.value(&partial, None, index),
            Node::NibbledBranch(partial, children, Some(Value::Inline(index))) => {
                self.value(&partial, Some(&children), index)
            }
            Node::Empty
            | Node::Leaf(..)
            | Node::Extension(..)
            | Node::Branch(..)
            | Node::NibbledBranch(..) => encoded_node,
        };
        if is_root || encoded_node.len() >= H256::len_bytes() {
            match &mut self.values {
                Values::Elements { db: Some(db), values: _ } | Values::Rows { db, rows: _ } => {
                    let _ = db.insert(prefix, &encoded_node);
                }
                Values::Elements { db: None, values: _ } => {}
            }
        }
        self.root.process(prefix, encoded_node, is_root)
    }

    fn process_inner_hashed_value(&mut self, prefix: Prefix<'_>, value: &[u8]) -> H256 {
        self.root.process_inner_hashed_value(prefix, value)
    }
}

/// The smallest value length that `LayoutV1` stores as a value node.
fn value_node_threshold() -> usize {
    usize::try_from(TRIE_VALUE_NODE_THRESHOLD).expect("the value node threshold fits usize")
}

/// Rebuild raw values, given in strictly ascending key order, preserving each row's representation.
///
/// Reception accepts a hashed row only at or above the value-node
/// threshold, below which `LayoutV1` inlines it. When every row at or above the threshold is hashed,
/// or none is, the rows share that layout. Mixed rows substitute their borrowed raw values into
/// the same `trie_visit` pass, preserving each value's representation without reading nodes back.
pub fn rebuild<D: HashDB<BlakeTwo256, Vec<u8>>>(
    db: &mut D,
    rows: &[RawRow],
) -> Result<H256, MerkleError> {
    if let Some(at) = rows.array_windows().position(|[left, right]| left.key >= right.key) {
        return Err(MerkleError::InvalidOrder { index: at + 1 });
    }
    let mut hashed = rows
        .iter()
        .filter(|row| row.value.bytes.len() >= value_node_threshold())
        .map(|row| row.value.hashed);
    let layout = hashed.next();
    if hashed.all(|hashed| Some(hashed) == layout) {
        return Ok(if layout == Some(false) {
            visit::<LayoutV0<BlakeTwo256>>(db, rows)
        } else {
            visit::<LayoutV1<BlakeTwo256>>(db, rows)
        });
    }
    let mut substitution =
        Substitution { values: Values::Rows { rows, db }, root: TrieRoot::default() };
    trie_visit::<LayoutV1<BlakeTwo256>, _, _, _, _>(
        rows.iter().enumerate().map(|(index, row)| (&row.key, index.to_le_bytes())),
        &mut substitution,
    );
    // reason: trie_visit always emits a root, including the empty input.
    Ok(substitution.root.root.expect("trie_visit emitted its root"))
}

fn visit<L: TrieLayout<Hash = BlakeTwo256>>(
    db: &mut impl HashDB<BlakeTwo256, Vec<u8>>,
    rows: &[RawRow],
) -> H256 {
    let mut builder = TrieBuilder::<L, _>::new(db);
    trie_visit::<L, _, _, _, _>(rows.iter().map(|row| (&row.key, &row.value.bytes)), &mut builder);
    // reason: trie_visit always emits a root, including the empty input.
    builder.root.expect("trie_visit emitted its root")
}

#[cfg(test)]
mod tests;
