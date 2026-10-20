use shukuzo_core::merkle::StorageBytes;
pub(crate) mod journal;

use crate::StoreError;
use crate::block::Key;
use parity_scale_codec::{Compact, Decode as _, Encode};
use redb::{Table, TableDefinition};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{BackendTransaction, ChildStorageCollection, StorageCollection};
use sp_storage::StateVersion;

/// Canonical changes shared by held blocks and finalized generations; no full state or node cache.
/// No copy exists: every owner shares one `Arc`. The changes are their `changes` row's SCALE bytes
/// in one exact-size buffer, read in place through the offsets of their items: the main rows, then
/// each child's rows, then the merkle rows.
pub(crate) struct Changes {
    number: u32,
    version: StateVersion,
    encoded: Box<[u8]>,
    items: Box<[u32]>,
    /// Each child's key offset and first item, in child order.
    children: Box<[(u32, u32)]>,
    /// The first merkle item.
    merkle: u32,
}

/// A run of storage rows of one namespace, read in place.
#[derive(Clone)]
pub(crate) struct StorageRows<'changes> {
    changes: &'changes Changes,
    items: core::ops::Range<u32>,
}

impl<'changes> StorageRows<'changes> {
    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The row at `index`, which the caller keeps below `len`.
    pub(crate) fn row(&self, index: usize) -> (&'changes [u8], Option<&'changes [u8]>) {
        self.changes.storage_row(self.item(index))
    }

    pub(crate) fn get(&self, index: usize) -> Option<(&'changes [u8], Option<&'changes [u8]>)> {
        if index < self.len() { Some(self.row(index)) } else { None }
    }

    /// The item of the row at `index`.
    pub(crate) fn item(&self, index: usize) -> u32 {
        self.items.start + narrow(index)
    }

    pub(crate) fn iter(
        &self,
    ) -> impl DoubleEndedIterator<Item = (&'changes [u8], Option<&'changes [u8]>)> + ExactSizeIterator
    {
        let changes = self.changes;
        self.items.clone().map(move |item| changes.storage_row(item))
    }

    /// The number of leading rows whose key satisfies `before`, as `slice::partition_point`.
    pub(crate) fn partition_point(&self, mut before: impl FnMut(&'changes [u8]) -> bool) -> usize {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if before(self.changes.storage_key(self.item(middle))) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// The owned rows, for the SDK calls that take a `StorageCollection`.
    pub(crate) fn to_vec(&self) -> StorageCollection {
        self.iter().map(|(key, value)| (Vec::from(key), value.map(Vec::from))).collect()
    }
}

/// The refusal of changes or a journal whose offsets would not fit a `u32`.
const BEYOND_OFFSETS: &str = "encoding beyond u32 offsets";

/// An offset or count as an index.
fn widen(value: u32) -> usize {
    usize::try_from(value).expect("a u32 fits in usize on every target")
}

/// A length or position the checked buffer bounds, as an offset or count.
fn narrow(value: usize) -> u32 {
    u32::try_from(value).expect("a length within the checked buffer fits a u32")
}

/// Advances `input` past `length` bytes, returning them.
fn take<'input>(
    input: &mut &'input [u8],
    length: usize,
) -> Result<&'input [u8], parity_scale_codec::Error> {
    let (value, rest) = input.split_at_checked(length).ok_or("not enough Changes input")?;
    *input = rest;
    Ok(value)
}

/// One SCALE byte string.
fn bytes<'input>(input: &mut &'input [u8]) -> Result<&'input [u8], parity_scale_codec::Error> {
    let length = Compact::<u32>::decode(input)?.0;
    take(input, widen(length))
}

/// One SCALE `Option<Vec<u8>>`.
fn optional<'input>(
    input: &mut &'input [u8],
) -> Result<Option<&'input [u8]>, parity_scale_codec::Error> {
    match u8::decode(input)? {
        0 => Ok(None),
        1 => Ok(Some(bytes(input)?)),
        _ => Err(parity_scale_codec::Error::from("invalid Option discriminant")),
    }
}

/// The position of `input` in the `total` bytes it is the unread end of.
fn offset(total: usize, input: &[u8]) -> u32 {
    narrow(total - input.len())
}

/// One SCALE vector length.
fn length(input: &mut &[u8]) -> Result<u32, parity_scale_codec::Error> {
    Ok(Compact::<u32>::decode(input)?.0)
}

/// One merkle row of a block's changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MerkleRow<'input> {
    /// The key's main-trie bytes, which `Entry::of` maps back to its key.
    pub key: &'input [u8],
    /// The flagged value, or `None` for a removal.
    pub value: Option<StorageBytes<&'input [u8]>>,
}

/// One SCALE merkle key's main-trie bytes. The walk checks once that the key is canonical, so
/// accessors borrow it without decoding a `Key`.
fn merkle_key<'input>(input: &mut &'input [u8]) -> Result<&'input [u8], parity_scale_codec::Error> {
    Ok(match u8::decode(input)? {
        0 => take(input, 32)?,
        1 => bytes(input)?,
        2 => sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX,
        _ => return Err(parity_scale_codec::Error::from("invalid Key variant")),
    })
}

/// One SCALE merkle value, flagged.
fn merkle_value<'input>(
    input: &mut &'input [u8],
) -> Result<Option<StorageBytes<&'input [u8]>>, parity_scale_codec::Error> {
    Ok(match u8::decode(input)? {
        0 => None,
        1 => Some(StorageBytes { hashed: bool::decode(input)?, bytes: bytes(input)? }),
        _ => return Err(parity_scale_codec::Error::from("invalid Option discriminant")),
    })
}

/// The fields of a changes row, encoded one after another in this order.
#[derive(Encode)]
struct Fields {
    number: u32,
    version: StateVersion,
    main: StorageCollection,
    children: ChildStorageCollection,
    merkle: crate::unfinalized::MerkleDelta,
}

impl Changes {
    pub(crate) fn number(&self) -> u32 {
        self.number
    }

    pub(crate) fn version(&self) -> StateVersion {
        self.version
    }

    /// The changes of block `number` under `version`, encoded once into their exact-size buffer,
    /// refused when their offsets would not fit a `u32`.
    pub(crate) fn new(
        number: u32,
        version: StateVersion,
        main: StorageCollection,
        children: ChildStorageCollection,
        merkle: crate::unfinalized::MerkleDelta,
    ) -> Result<Self, StoreError> {
        let fields = Fields { number, version, main, children, merkle };
        let size = fields.encoded_size();
        if u32::try_from(size).is_err() {
            return Err(StoreError::ChangesTooLarge);
        }
        let mut encoded = Vec::with_capacity(size);
        fields.encode_to(&mut encoded);
        // reason: the walk accepts every encoding of owned changes whose offsets fit a `u32`.
        Ok(Self::walked(encoded.into_boxed_slice()).expect("encoded changes always walk"))
    }

    /// The changes `encoded` holds, walked once: lengths in bounds, tags valid, keys canonical
    /// and no trailing bytes, as decoding them refuses.
    fn walked(encoded: Box<[u8]>) -> Result<Self, parity_scale_codec::Error> {
        let total = encoded.len();
        // reason: every offset and item count is below the length, so one check bounds them all.
        if u32::try_from(total).is_err() {
            return Err(parity_scale_codec::Error::from(BEYOND_OFFSETS));
        }
        let mut input: &[u8] = &encoded;
        let number = u32::decode(&mut input)?;
        let version = StateVersion::decode(&mut input)?;
        let mut items = Vec::new();
        for _ in 0..length(&mut input)? {
            items.push(offset(total, input));
            let _ = bytes(&mut input)?;
            let _ = optional(&mut input)?;
        }
        let mut children = Vec::new();
        for _ in 0..length(&mut input)? {
            children.push((offset(total, input), narrow(items.len())));
            let _ = bytes(&mut input)?;
            for _ in 0..length(&mut input)? {
                items.push(offset(total, input));
                let _ = bytes(&mut input)?;
                let _ = optional(&mut input)?;
            }
        }
        let merkle = narrow(items.len());
        for _ in 0..length(&mut input)? {
            items.push(offset(total, input));
            let mut row = input;
            let _ = merkle_key(&mut input)?;
            let consumed = row.len() - input.len();
            let mut key = take(&mut row, consumed)?;
            let _ = shukuzo_core::merkle::Key::decode(&mut key)?;
            let _ = merkle_value(&mut input)?;
        }
        if !input.is_empty() {
            return Err(parity_scale_codec::Error::from("trailing Changes input"));
        }
        Ok(Self {
            number,
            version,
            encoded,
            items: items.into_boxed_slice(),
            children: children.into_boxed_slice(),
            merkle,
        })
    }

    /// The changes and their version that the store's own `bytes` encode: one zstd frame of their
    /// SCALE encoding.
    pub(crate) fn read(bytes: &[u8]) -> Result<(StateVersion, Self), StoreError> {
        let mut encoded = {
            let opened = zstd::stream::read::Decoder::with_buffer(bytes);
            let Ok(mut decoder) = opened else { return Err(StoreError::MalformedRecord) };
            // The buffer doubles from 64 bytes and stops at the frame's end, so it holds at most twice the
            // encoding; the standard library's readers probe past it since 1.100.
            let mut encoded = Vec::new();
            let mut filled = 0;
            loop {
                if filled == encoded.len() {
                    encoded.resize((2 * encoded.len()).max(64), 0);
                }
                let room = encoded.get_mut(filled..).expect("filled stays within the buffer");
                match std::io::Read::read(&mut decoder, room) {
                    Ok(0) => break,
                    Ok(read) => filled += read,
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => return Err(StoreError::MalformedRecord),
                }
            }
            encoded.truncate(filled);
            encoded
        };
        let version = StateVersion::decode(&mut encoded.as_slice())?;
        assert!(
            version.encoded_size() <= encoded.len(),
            "the version was decoded from the encoding"
        );
        #[expect(
            clippy::disallowed_methods,
            reason = "the assert above holds encoded_size within the encoding's length"
        )]
        let _ = encoded.drain(..version.encoded_size());
        Ok((version, Self::walked(encoded.into_boxed_slice())?))
    }

    /// The input at `item`'s offset.
    fn at(&self, item: u32) -> &[u8] {
        let offset = self.items.get(widen(item)).expect("an item below the item count");
        self.encoded.get(widen(*offset)..).expect("item offsets lie within the encoding")
    }

    /// The key of the storage row at `item`, which `walked` accepted: ordered reads compare keys
    /// without decoding the value behind them.
    pub(crate) fn storage_key(&self, item: u32) -> &[u8] {
        let mut input = self.at(item);
        // reason: `walked` accepted this row.
        bytes(&mut input).expect("walked accepted this row")
    }

    /// Where the key of the storage row at `item` lies in the encoding: its first byte's offset
    /// and its length, which `span` reads back without decoding.
    pub(crate) fn storage_extent(&self, item: u32) -> (u32, u32) {
        let key = self.storage_key(item);
        let start = key.as_ptr().addr() - self.encoded.as_ptr().addr();
        (narrow(start), narrow(key.len()))
    }

    /// The `length` encoded bytes from `start`, a storage key's extent.
    pub(crate) fn span(&self, start: u32, length: u32) -> &[u8] {
        self.encoded
            .get(widen(start)..)
            .and_then(|rest| rest.get(..widen(length)))
            .expect("a span lies within the encoding")
    }

    /// The item of the storage row whose key starts at `start`.
    pub(crate) fn item_of(&self, start: u32) -> u32 {
        // reason: a row's key starts after its row's offset, and the first row's offset is the
        // least, so at least one offset lies below `start`.
        narrow(self.items.partition_point(|offset| *offset < start)) - 1
    }

    /// The child whose namespace holds the storage row whose key starts at `start`: none for the
    /// main trie's rows, found without a search when the changes write no child.
    pub(crate) fn namespace_at(&self, start: u32) -> Option<&[u8]> {
        if self.children.is_empty() {
            return None;
        }
        self.child_of(self.item_of(start)).map(|child| self.child(child).0)
    }

    /// The storage row at `item`, which `walked` accepted.
    pub(crate) fn storage_row(&self, item: u32) -> (&[u8], Option<&[u8]>) {
        let mut input = self.at(item);
        // reason: `walked` accepted this row.
        let key = bytes(&mut input).expect("walked accepted this key");
        (key, optional(&mut input).expect("walked accepted this value"))
    }

    /// The first item of child `index`'s rows; past the last child, the first merkle item.
    fn section(&self, index: usize) -> u32 {
        match self.children.get(index) {
            Some((_, first)) => *first,
            None => self.merkle,
        }
    }

    pub(crate) fn main(&self) -> StorageRows<'_> {
        let end = self.section(0);
        StorageRows { changes: self, items: 0..end }
    }

    /// How many children the changes write.
    pub(crate) fn children_len(&self) -> usize {
        self.children.len()
    }

    /// The child at `index` in child order: its storage key and its rows.
    pub(crate) fn child(&self, index: usize) -> (&[u8], StorageRows<'_>) {
        let &(offset, first) = self.children.get(index).expect("an index below the child count");
        let end = self.section(index + 1);
        let mut input =
            self.encoded.get(widen(offset)..).expect("child offsets lie within the encoding");
        // reason: `walked` accepted this child's key.
        let key = bytes(&mut input).expect("walked accepted this child");
        (key, StorageRows { changes: self, items: first..end })
    }

    pub(crate) fn children(&self) -> impl ExactSizeIterator<Item = (&[u8], StorageRows<'_>)> {
        (0..self.children.len()).map(|index| self.child(index))
    }

    /// The child holding the storage `item`, by position.
    pub(crate) fn child_of(&self, item: u32) -> Option<usize> {
        self.children.partition_point(|(_, first)| *first <= item).checked_sub(1)
    }

    pub(crate) fn merkle_len(&self) -> usize {
        self.items.len() - widen(self.merkle)
    }

    /// The merkle row at `index`.
    pub(crate) fn merkle(&self, index: usize) -> MerkleRow<'_> {
        let mut input = self.at(self.merkle + narrow(index));
        // reason: `walked` accepted this row.
        MerkleRow {
            key: merkle_key(&mut input).expect("walked accepted this key"),
            value: merkle_value(&mut input).expect("walked accepted this value"),
        }
    }

    pub(crate) fn merkle_rows(&self) -> impl ExactSizeIterator<Item = MerkleRow<'_>> {
        (0..self.merkle_len()).map(|index| self.merkle(index))
    }

    /// The encoding through the storage rows, before the merkle rows' length.
    fn storage_encoded(&self) -> &[u8] {
        let end = match self.items.get(widen(self.merkle)) {
            Some(&first) => widen(first) - Compact(narrow(self.merkle_len())).encoded_size(),
            None => self.encoded.len() - Compact(0_u32).encoded_size(),
        };
        self.encoded.get(..end).expect("the storage rows end inside the encoding")
    }

    /// The first merkle item.
    pub(crate) fn merkle_item(&self) -> u32 {
        self.merkle
    }

    /// Every item: the storage rows, then the merkle rows.
    pub(crate) fn items(&self) -> u32 {
        narrow(self.items.len())
    }

    /// The owned merkle delta, for `MerkleValues::apply`, which consumes one.
    pub(crate) fn merkle_delta(&self) -> crate::unfinalized::MerkleDelta {
        self.merkle_rows()
            .map(|MerkleRow { key, value }| {
                (
                    shukuzo_core::merkle::Entry::of(key).into_owned(),
                    value.map(StorageBytes::into_owned),
                )
            })
            .collect()
    }

    /// The owned child rows, for the SDK calls that take a `ChildStorageCollection`.
    pub(crate) fn children_vec(&self) -> ChildStorageCollection {
        self.children().map(|(child, rows)| (Vec::from(child), rows.to_vec())).collect()
    }
}

/// A block's journal, as the SDK's noncanonical overlay keeps one per block
/// (`sc-state-db/src/noncanonical.rs:72`): the nodes its trie update inserted, each with its
/// signed count and branch-role delta, and its payload-free references, each sorted by SDK
/// prefixed key. The block's held handle owns it from the update that built it, at import or at
/// open, until the last handle drops. Its records lie in one exact-size buffer: each node as
/// `[key length u32][node length u32][count i32][branch delta i32][key][node]`, then each
/// reference as `[key length u32][count i32][branch delta i32][key]`, little-endian.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Journal {
    bytes: Box<[u8]>,
    nodes: u32,
    references: u32,
}

/// A node record's header bytes; a reference record's are four fewer.
pub(crate) const NODE_HEADER: usize = 16;
const REFERENCE_HEADER: usize = 12;

/// A node record read in place: its offset in the journal, its SDK prefixed key, its bytes, its
/// signed count and its branch-role delta.
pub(crate) struct Node<'journal> {
    offset: u32,
    key: &'journal [u8],
    node: &'journal [u8],
}

impl<'journal> Node<'journal> {
    pub(crate) fn offset(&self) -> u32 {
        self.offset
    }

    pub(crate) fn key(&self) -> &'journal [u8] {
        self.key
    }

    pub(crate) fn node(&self) -> &'journal [u8] {
        self.node
    }
}

/// The width of a little-endian word of a record header, in bytes.
const WORD: usize = size_of::<u32>();

fn word(bytes: &[u8], at: usize) -> [u8; WORD] {
    // reason: callers read a header the buffer holds whole.
    *bytes.get(at..).and_then(<[u8]>::first_chunk::<WORD>).expect("record header lies in buffer")
}

/// The key and node lengths a node record's `header` declares.
pub(crate) fn node_lengths(header: [u8; NODE_HEADER]) -> (usize, usize) {
    (widen(u32::from_le_bytes(word(&header, 0))), widen(u32::from_le_bytes(word(&header, 4))))
}

/// A node record to write: its SDK prefixed key, its bytes, its signed count and its branch-role
/// delta.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NodeRow<N> {
    pub key: Vec<u8>,
    pub node: N,
    pub count: i32,
    pub branch: i32,
}

impl Journal {
    /// The journal of `nodes` and `references`, each sorted by key, in one exact-size buffer,
    /// refused when its offsets would not fit a `u32`.
    pub(crate) fn new<N: AsRef<[u8]>>(
        nodes: Vec<NodeRow<N>>,
        references: Vec<(Vec<u8>, (i32, i32))>,
    ) -> Result<Self, StoreError> {
        let length = nodes
            .iter()
            .map(|NodeRow { key, node, count: _, branch: _ }| {
                NODE_HEADER + key.len() + node.as_ref().len()
            })
            .chain(references.iter().map(|(key, _)| REFERENCE_HEADER + key.len()))
            .sum::<usize>();
        // reason: every length, offset and record count is below the buffer's length.
        if u32::try_from(length).is_err() {
            return Err(StoreError::ChangesTooLarge);
        }
        let mut bytes = Vec::with_capacity(length);
        let (node_count, reference_count) = (narrow(nodes.len()), narrow(references.len()));
        for NodeRow { key, node, count, branch } in nodes {
            let node = node.as_ref();
            bytes.extend_from_slice(&narrow(key.len()).to_le_bytes());
            bytes.extend_from_slice(&narrow(node.len()).to_le_bytes());
            bytes.extend_from_slice(&count.to_le_bytes());
            bytes.extend_from_slice(&branch.to_le_bytes());
            bytes.extend_from_slice(&key);
            bytes.extend_from_slice(node);
        }
        for (key, (count, branch)) in references {
            bytes.extend_from_slice(&narrow(key.len()).to_le_bytes());
            bytes.extend_from_slice(&count.to_le_bytes());
            bytes.extend_from_slice(&branch.to_le_bytes());
            bytes.extend_from_slice(&key);
        }
        Ok(Self { bytes: bytes.into_boxed_slice(), nodes: node_count, references: reference_count })
    }

    /// The records' bytes.
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn node_count(&self) -> u32 {
        self.nodes
    }

    pub(crate) fn reference_count(&self) -> u32 {
        self.references
    }

    pub(crate) fn reference_offset(&self) -> usize {
        self.nodes().map(|node| NODE_HEADER + node.key.len() + node.node.len()).sum()
    }

    /// The node record at `offset`, which one of `nodes` yielded.
    pub(crate) fn node_at(&self, offset: u32) -> Node<'_> {
        let at = widen(offset);
        // reason: offsets come from this journal's own records.
        let (key, node) = node_lengths(
            *self
                .bytes
                .get(at..)
                .and_then(<[u8]>::first_chunk)
                .expect("offsets lie at node records"),
        );
        let start = at + NODE_HEADER;
        Node {
            offset,
            key: self.bytes.get(start..start + key).expect("a node record holds its key"),
            node: self
                .bytes
                .get(start + key..start + key + node)
                .expect("a node record holds its node"),
        }
    }

    pub(crate) fn nodes(&self) -> impl Iterator<Item = Node<'_>> {
        let mut at = 0_u32;
        core::iter::repeat_with(move || {
            let node = self.node_at(at);
            at += narrow(NODE_HEADER + node.key.len() + node.node.len());
            node
        })
        .take(widen(self.nodes))
    }
}

pub(crate) type References = Vec<(Vec<u8>, i32)>;

/// The writes and deletions of a main or child trie.
pub(crate) type Updates<B> = Vec<(B, Option<B>)>;

/// Canonical storage order includes the SDK's unordered child groups.
pub(crate) fn normalize<B: Ord>(main: &mut Updates<B>, children: &mut Vec<(B, Updates<B>)>) {
    crate::unfinalized::normalize(main, core::mem::swap);
    crate::unfinalized::normalize(children, Vec::append);
    for (_, delta) in children {
        crate::unfinalized::normalize(delta, core::mem::swap);
    }
}

/// Folds `later`'s count into `earlier` when both are one key.
fn merge_counts(later: &mut (Vec<u8>, i32), earlier: &mut (Vec<u8>, i32)) -> bool {
    if later.0 == earlier.0 {
        earlier.1 += later.1;
        true
    } else {
        false
    }
}

/// The block's journal: the SDK transaction of its trie update, with the branch-role changes of
/// the old values that update returned.
pub(crate) fn journal(
    mut transaction: BackendTransaction<BlakeTwo256>,
    mut values: References,
) -> Result<Journal, StoreError> {
    values.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    values.dedup_by(merge_counts);
    let mut nodes = Vec::new();
    let mut references = Vec::new();
    let data = transaction.drain();
    let payloads =
        data.values().filter(|(value, count)| *count != 0_i32 && !value.is_empty()).count();
    nodes.reserve(payloads);
    references.reserve(
        data.values().filter(|(value, count)| *count != 0_i32 && value.is_empty()).count(),
    );
    #[expect(
        clippy::iter_over_hash_type,
        reason = "the nodes and references are sorted by key after the loop"
    )]
    for (key, (value, count)) in data {
        let raw = values
            .binary_search_by(|(raw, _)| raw.cmp(&key))
            .ok()
            .and_then(|index| values.get(index))
            .map(|entry| entry.1)
            .unwrap_or(0_i32);
        let node_delta = count - raw;
        if count == 0_i32 && raw == 0_i32 {
            continue;
        }
        if value.is_empty() {
            references.push((key, (count, node_delta)));
        } else {
            let branch_delta = if matches!(
                <sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(&value),
                Ok(trie_db::node::NodePlan::NibbledBranch { partial: _, value: _, children: _ })
            ) {
                node_delta
            } else {
                0_i32
            };
            if count != 0_i32 || branch_delta > 0_i32 {
                nodes.push(NodeRow { key, node: value, count, branch: branch_delta });
            } else if branch_delta != 0_i32 {
                references.push((key, (count, branch_delta)));
            }
        }
    }
    nodes.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    references.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    Journal::new(nodes, references)
}

/// Absence means imported without state; a held payload is immutable through finality.
pub(crate) const CHANGES: TableDefinition<'_, Key, Option<&'static [u8]>> =
    TableDefinition::new("changes");
/// Only unfinalized rows have an import order, independent of their changes payload.
pub(crate) const ORDER: TableDefinition<'_, Key, u64> = TableDefinition::new("import_order");
pub(crate) fn digest(version: StateVersion, delta: impl Encode) -> sp_core::H256 {
    BlakeTwo256::hash_of(&(version, delta))
}

pub(crate) fn insert(
    table: &mut Table<'_, Key, Option<&'static [u8]>>,
    key: &Key,
    changes: Option<(StateVersion, &Changes)>,
) -> Result<(), StoreError> {
    let changes = changes.map(|(version, changes)| row(version, changes)).transpose()?;
    let _ = table.insert(key, changes.as_deref())?;
    Ok(())
}

/// The `changes` row of `changes` under the block's extrinsics-root `version`: one zstd frame of
/// the version, then the changes' own SCALE bytes with no merkle rows.
pub(crate) fn row(version: StateVersion, changes: &Changes) -> Result<Vec<u8>, StoreError> {
    use std::io::Write as _;
    let mut row = zstd::stream::Encoder::new(Vec::new(), zstd::DEFAULT_COMPRESSION_LEVEL)
        .map_err(StoreError::Write)?;
    row.write_all(&version.encode()).map_err(StoreError::Write)?;
    // reason: reload derives the merkle delta from the storage rows its header root checks, so
    // the row keeps none.
    row.write_all(changes.storage_encoded()).map_err(StoreError::Write)?;
    row.write_all(&Compact(0_u32).encode()).map_err(StoreError::Write)?;
    row.finish().map_err(StoreError::Write)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use hash_db::HashDB;
    // claim(imports): only the tests call the table's read methods; production never imports the trait
    use redb::ReadableTable as _;
    // claim(imports): only the tests call the backend's methods; production never imports the trait
    use sp_state_machine::Backend as _;
    use std::collections::BTreeMap;

    impl Changes {
        /// The bytes the changes own, their `Arc` allocation included.
        pub(crate) fn bytes(&self) -> usize {
            size_of::<Self>()
                + 2 * size_of::<usize>()
                + self.encoded.len()
                + size_of_val(&*self.items)
                + size_of_val(&*self.children)
        }
    }

    thread_local! {
        #[expect(
            clippy::disallowed_types,
            reason = "a test counter that the thread measuring it reads and writes"
        )]
        pub(crate) static OLD_VALUE_READS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    }

    /// The `changes` row an earlier build wrote: the version, then the changes' whole SCALE encoding
    /// with their merkle rows, which reads still decode and reload ignores.
    pub(crate) fn earlier_row(version: StateVersion, changes: &Changes) -> Vec<u8> {
        zstd::stream::encode_all(
            [version.encode(), Vec::from(changes.encoded())].concat().as_slice(),
            zstd::DEFAULT_COMPRESSION_LEVEL,
        )
        .expect("an in-memory zstd frame")
    }

    impl Changes {
        /// The SCALE encoding of the changes, for tests that compare them.
        pub(crate) fn encoded(&self) -> &[u8] {
            &self.encoded
        }

        /// The owned rows, for tests that edit changes and build them again.
        pub(crate) fn parts(
            &self,
        ) -> (StorageCollection, ChildStorageCollection, crate::unfinalized::MerkleDelta) {
            (self.main().to_vec(), self.children_vec(), self.merkle_delta())
        }
    }

    impl Journal {
        /// The journal `bytes` hold with `nodes` node records then `references` reference records,
        /// refused unless the records fill the buffer exactly.
        pub(crate) fn walked(
            bytes: Box<[u8]>,
            nodes: u32,
            references: u32,
        ) -> Result<Self, StoreError> {
            if u32::try_from(bytes.len()).is_err() {
                return Err(StoreError::MalformedRecord);
            }
            let mut at = 0_usize;
            for _ in 0..nodes {
                let Some(header) = bytes.get(at..).and_then(<[u8]>::first_chunk::<NODE_HEADER>)
                else {
                    return Err(StoreError::MalformedRecord);
                };
                let (key, node) = node_lengths(*header);
                let Some(end) = at
                    .checked_add(NODE_HEADER + key)
                    .and_then(|at| at.checked_add(node))
                    .filter(|end| *end <= bytes.len())
                else {
                    return Err(StoreError::MalformedRecord);
                };
                at = end;
            }
            for _ in 0..references {
                let Some(header) =
                    bytes.get(at..).and_then(<[u8]>::first_chunk::<REFERENCE_HEADER>)
                else {
                    return Err(StoreError::MalformedRecord);
                };
                let key = widen(u32::from_le_bytes(word(header, 0)));
                let Some(end) =
                    at.checked_add(REFERENCE_HEADER + key).filter(|end| *end <= bytes.len())
                else {
                    return Err(StoreError::MalformedRecord);
                };
                at = end;
            }
            if at != bytes.len() {
                return Err(StoreError::MalformedRecord);
            }
            Ok(Self { bytes, nodes, references })
        }

        pub(crate) fn cursor(
            &self,
        ) -> Result<journal::JournalCursor<std::io::Cursor<&[u8]>>, StoreError> {
            journal::JournalCursor::new(
                std::io::Cursor::new(self.bytes()),
                self.nodes,
                self.references,
                u64::try_from(self.reference_offset())
                    .expect("a usize fits in u64 on every target"),
                u64::try_from(self.bytes.len()).expect("a usize fits in u64 on every target"),
            )
        }

        /// The signed count and branch-role delta of `node`, a record of this journal.
        pub(crate) fn counts(&self, node: &Node<'_>) -> (i32, i32) {
            let at = widen(node.offset);
            (
                i32::from_le_bytes(word(&self.bytes, at + 8)),
                i32::from_le_bytes(word(&self.bytes, at + 12)),
            )
        }

        /// The reference records: each key, signed count and branch-role delta.
        pub(crate) fn references(&self) -> impl Iterator<Item = (&[u8], i32, i32)> {
            let mut at = self.reference_offset();
            core::iter::repeat_with(move || {
                let key = widen(u32::from_le_bytes(word(&self.bytes, at)));
                let count = i32::from_le_bytes(word(&self.bytes, at + 4));
                let branch = i32::from_le_bytes(word(&self.bytes, at + 8));
                let start = at + REFERENCE_HEADER;
                at = start + key;
                (
                    self.bytes.get(start..at).expect("a reference record holds its key"),
                    count,
                    branch,
                )
            })
            .take(widen(self.references))
        }
    }

    #[test]
    fn sdk_records_purge_zero_counts_and_keep_child_namespaces() {
        let mut transaction = BackendTransaction::<BlakeTwo256>::default();
        for namespace in [b"".as_slice(), b"variable-child-name"] {
            let hash = transaction.insert((namespace, None), b"payload");
            transaction.remove(&hash, (namespace, None));
            transaction.remove(&BlakeTwo256::hash(b"absent"), (namespace, Some(0x10)));
        }
        let mut purged = transaction.clone();
        purged.purge();
        let expected = purged.drain();
        let journal = journal(transaction, Vec::new()).unwrap();
        assert_eq!(journal.nodes().count(), 0);
        let references = journal.references().collect::<Vec<_>>();
        assert_eq!(references.len(), 2);
        assert!(references.iter().all(|(_, count, _)| *count == -1));
        let mut actual = journal
            .nodes()
            .map(|node| (node.key.to_vec(), (node.node.to_vec(), journal.counts(&node).0)))
            .collect::<std::collections::HashMap<_, _>>();
        actual
            .extend(references.iter().map(|(key, count, _)| (key.to_vec(), (Vec::new(), *count))));
        assert_eq!(actual, expected);
    }

    #[test]
    fn journal_counts_key_copies_for_zero_count_branch_roles() {
        const KEY_BYTES: usize = 97;
        let sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        let (hash, transaction) = sdk.storage_root(
            [
                (b"a".as_slice(), Some(b"one".as_slice())),
                (b"b".as_slice(), Some(b"two".as_slice())),
            ]
            .into_iter(),
            StateVersion::V1,
        );
        let node = HashDB::get(&transaction, &hash, hash_db::EMPTY_PREFIX).unwrap();
        assert!(matches!(
            <sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(&node),
            Ok(trie_db::node::NodePlan::NibbledBranch { .. })
        ));
        assert_ne!(node.len(), KEY_BYTES);
        for count in [8u8, 32] {
            let mut transaction = BackendTransaction::<BlakeTwo256>::default();
            let mut values = Vec::new();
            let mut nodes = Vec::new();
            let mut references = Vec::new();
            for index in 0..count {
                let namespace = vec![index; KEY_BYTES - hash.as_bytes().len()];
                let prefix = (namespace.as_slice(), None);
                transaction.emplace(hash, prefix, node.clone());
                transaction.remove(&hash, prefix);
                let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, prefix);
                let raw = if index % 2 == 0 { -1 } else { 1 };
                values.push((key.clone(), raw));
                if raw < 0 {
                    nodes.push(NodeRow { key, node: node.clone(), count: 0, branch: -raw });
                } else {
                    references.push((key, (0, -raw)));
                }
            }
            let expected = Journal::new(nodes, references).unwrap();
            let (actual, copies) =
                crate::tests::allocations_of_each([KEY_BYTES, KEY_BYTES + 1], || {
                    journal(transaction, values).unwrap()
                });
            assert_eq!(actual.bytes(), expected.bytes());
            assert_eq!(actual.nodes().count(), usize::from(count / 2));
            assert_eq!(actual.references().count(), usize::from(count / 2));
            assert_eq!(copies, [0; 2]);
        }
    }

    /// Changes with main, child and merkle rows, deletions and hashed and inline values.
    fn sample() -> Changes {
        use shukuzo_core::merkle;
        Changes::new(
            7,
            StateVersion::V1,
            vec![
                (b"a".to_vec(), Some(vec![1; 40])),
                (b"b".to_vec(), None),
                (b"c".to_vec(), Some(vec![2])),
            ],
            vec![
                (b"first".to_vec(), vec![(b"x".to_vec(), Some(vec![3]))]),
                (b"second".to_vec(), vec![(b"y".to_vec(), None), (b"z".to_vec(), Some(vec![4]))]),
            ],
            vec![
                (merkle::Key::Prefix([5; 32]), Some(StorageBytes::hashed(vec![6; 32]))),
                (merkle::Key::Short(b"a".to_vec().into()), Some(StorageBytes::inline(vec![1; 40]))),
                (merkle::Key::ChildRoots, None),
            ],
        )
        .unwrap()
    }

    #[test]
    fn changes_rows_round_trip_with_their_outer_version() {
        let changes = sample();
        let (main, children, merkle) = changes.parts();
        assert_eq!(changes.encoded(), (7u32, StateVersion::V1, &main, &children, &merkle).encode());
        assert_eq!(
            changes.main().iter().collect::<Vec<_>>(),
            [(&b"a"[..], Some(&[1; 40][..])), (&b"b"[..], None), (&b"c"[..], Some(&[2][..]))]
        );
        assert_eq!(changes.children_len(), 2);
        assert_eq!(changes.child(1).0, b"second");
        assert_eq!(changes.child(1).1.row(1), (&b"z"[..], Some(&[4][..])));
        assert_eq!(changes.child_of(changes.child(1).1.item(0)), Some(1));
        assert_eq!(changes.merkle_len(), 3);
        assert_eq!(
            changes.merkle(2),
            MerkleRow {
                key: sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX,
                value: None
            }
        );
        for outer in [StateVersion::V0, StateVersion::V1] {
            let row = row(outer, &changes).unwrap();
            let (version, decoded) = Changes::read(&row).unwrap();
            assert_eq!(version, outer);
            assert_eq!(decoded.version, StateVersion::V1);
            assert_eq!(decoded.number, 7);
            assert_eq!(
                decoded.encoded(),
                (7u32, StateVersion::V1, &main, &children, Vec::<()>::new()).encode(),
                "a row keeps no merkle rows"
            );
            assert_eq!(decoded.parts(), (main.clone(), children.clone(), Vec::new()));
        }
    }

    #[test]
    fn changes_reading_refuses_what_decoding_refused() {
        let encoded = sample().encoded().to_vec();
        let refused = |bytes: Vec<u8>| {
            assert!(Changes::walked(bytes.clone().into_boxed_slice()).is_err(), "{bytes:?}");
        };
        refused(encoded[..encoded.len() - 1].to_vec());
        refused([&encoded[..], &[0]].concat());
        let empty = |merkle: &[u8]| {
            [
                &7u32.encode()[..],
                &StateVersion::V1.encode(),
                &Compact(0u32).encode(),
                &Compact(0u32).encode(),
                merkle,
            ]
            .concat()
        };
        let _ = Changes::walked(empty(&Compact(0u32).encode()).into_boxed_slice()).unwrap();
        let one = |row: &[u8]| empty(&[&Compact(1u32).encode()[..], row].concat());
        refused(one(&[3, 0]));
        refused(one(&[2, 2]));
        refused(one(&[2, 1, 2, 0]));
        refused(one(&[&[1u8][..], &vec![7u8; 32].encode(), &[0]].concat()));
        refused(one(&[
            &[1u8][..],
            &sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec().encode(),
            &[0],
        ]
        .concat()));
        refused([&7u32.encode()[..], &[2], &encoded[5..]].concat());
        let storage = |row: &[u8]| {
            [
                &7u32.encode()[..],
                &StateVersion::V1.encode(),
                &Compact(1u32).encode(),
                row,
                &Compact(0u32).encode(),
                &Compact(0u32).encode(),
            ]
            .concat()
        };
        let _ = Changes::walked(
            storage(&[&b"k".to_vec().encode()[..], &[0]].concat()).into_boxed_slice(),
        )
        .unwrap();
        refused(storage(&[&b"k".to_vec().encode()[..], &[2]].concat()));
    }

    /// Writes the finalized `blocks`' journals as one range of node files, `generation` blocks'
    /// in each, and applies the range to `branches` as its close does, returning each key's net
    /// branch-role delta.
    fn drained(
        write: &redb::WriteTransaction,
        blocks: Vec<(u32, Journal)>,
        generation: usize,
    ) -> BTreeMap<Vec<u8>, i64> {
        let directory = tempfile::tempdir().unwrap();
        let files = blocks
            .chunks(generation)
            .map(|chunk| chunk.iter().map(|(_, journal)| journal).collect())
            .collect::<Vec<Vec<_>>>();
        crate::nodes::file::tests::applied(
            directory.path(),
            &files,
            &mut write.open_table(crate::nodes::branches::BRANCHES).unwrap(),
        )
    }

    fn table_rows(write: &redb::WriteTransaction) -> BTreeMap<Vec<u8>, (i32, Vec<u8>)> {
        write
            .open_table(crate::nodes::branches::BRANCHES)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                let (count, bytes) = value.value();
                (key.value().to_vec(), (count, bytes.to_vec()))
            })
            .collect()
    }

    #[test]
    fn journal_counts_follow_sdk_signed_counts() {
        let directory = tempfile::tempdir().unwrap();
        let db = redb::Database::create(directory.path().join("signed-branches.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let mut observations = Vec::new();
        let mut passed = true;
        for version in [StateVersion::V0, StateVersion::V1] {
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            let value = vec![0xEE; 64];
            let (hash, transaction) = sdk.storage_root(
                [(&b"a"[..], Some(value.as_slice())), (&b"b"[..], Some(value.as_slice()))]
                    .into_iter(),
                version,
            );
            sdk.apply_transaction(hash, transaction);
            let node = HashDB::get(sdk.backend_storage(), &hash, hash_db::EMPTY_PREFIX).unwrap();
            assert!(matches!(
                <sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(&node),
                Ok(trie_db::node::NodePlan::NibbledBranch { .. })
            ));
            let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, hash_db::EMPTY_PREFIX);
            for (name, initial, deltas, expected_count) in [
                ("absent_debt_then_emplace", 0_i32, &[-1_i32, 1][..], 0),
                ("existing_overdraw_then_emplace", 1, &[-2, 2][..], 1),
                ("two_references_recreated", 2, &[-1, -1, 3][..], 3),
                ("zero_then_reinsert", 1, &[-1, 1][..], 1),
                ("positive_second_delta", 0, &[1, 1][..], 2),
                ("negative_second_delta", 3, &[-1, -1][..], 1),
                ("three_deltas", 0, &[2, -1, 2][..], 3),
                ("four_preexisting", 4, &[-2, -2, 1][..], 1),
                ("debt_repaid", 0, &[-2, 3][..], 1),
                ("net_zero", 0, &[2, -2][..], 0),
                ("negative_only", 0, &[-2, -1][..], -3),
                ("zero_delta_payload", 1, &[0, -1, 1][..], 1),
            ] {
                {
                    let mut table = write.open_table(crate::nodes::branches::BRANCHES).unwrap();
                    table.retain(|_, _| false).unwrap();
                    if initial > 0 {
                        let _ = table.insert(key.as_slice(), (initial, node.as_slice())).unwrap();
                    }
                }
                let mut reference = sp_trie::PrefixedMemoryDB::<BlakeTwo256>::default();
                for _ in 0..initial {
                    reference.emplace(hash, hash_db::EMPTY_PREFIX, node.clone());
                }
                let mut combined = sp_trie::PrefixedMemoryDB::<BlakeTwo256>::default();
                let mut blocks = Vec::new();
                for (number, delta) in deltas.iter().copied().enumerate() {
                    let mut transaction = sp_trie::PrefixedMemoryDB::<BlakeTwo256>::default();
                    for _ in 0..delta.unsigned_abs() {
                        if delta > 0 {
                            transaction.emplace(hash, hash_db::EMPTY_PREFIX, node.clone());
                            reference.emplace(hash, hash_db::EMPTY_PREFIX, node.clone());
                        } else {
                            transaction.remove(&hash, hash_db::EMPTY_PREFIX);
                            reference.remove(&hash, hash_db::EMPTY_PREFIX);
                        }
                    }
                    if delta == 0 {
                        transaction.emplace(hash, hash_db::EMPTY_PREFIX, node.clone());
                        transaction.remove(&hash, hash_db::EMPTY_PREFIX);
                    }
                    combined.consolidate(transaction.clone());
                    blocks.push((number as u32, journal(transaction, Vec::new()).unwrap()));
                }
                let expected_emissions = combined
                    .drain()
                    .into_iter()
                    .filter(|(_, (_, count))| *count != 0)
                    .map(|(key, (_, count))| (key, i64::from(count)))
                    .collect::<BTreeMap<_, _>>();
                let sdk_count = reference.raw(&hash, hash_db::EMPTY_PREFIX).unwrap().1;
                let expected_rows = HashDB::get(&reference, &hash, hash_db::EMPTY_PREFIX)
                    .into_iter()
                    .map(|bytes| (key.clone(), (sdk_count, bytes)))
                    .collect::<BTreeMap<_, _>>();
                let emissions = drained(&write, blocks, 1);
                let actual_rows = table_rows(&write);
                let emissions_match = emissions == expected_emissions;
                let persisted_match = actual_rows == expected_rows;
                passed &= sdk_count == expected_count && emissions_match && persisted_match;
                observations.push(format!(
                    "{version:?}/{name}: initial={initial}, deltas={deltas:?}, expected_count={expected_count}, SDK_count={sdk_count}, emissions_match={emissions_match}, persisted_match={persisted_match}; expected_emissions={expected_emissions:?}, emissions={emissions:?}; expected_rows={expected_rows:?}, rows={actual_rows:?}"
                ));
            }
        }
        assert!(passed, "SDK signed-reference differential:\n{}", observations.join("\n"));
    }

    #[test]
    fn journal_counts_match_sdk() {
        for version in [StateVersion::V0, StateVersion::V1] {
            let child = sp_storage::ChildInfo::new_default(b"merge");
            let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
            let mut blocks = Vec::new();
            let mut expected = Vec::new();
            for number in 0..8 {
                let (keys, present, salt) = match number {
                    0 | 1 => ((0u8..32).collect::<Vec<_>>(), true, 0),
                    2 => ((0..32).step_by(2).collect(), false, 0),
                    3 => ((0..32).step_by(2).collect(), true, 0),
                    4 => ((0..32).collect(), false, 0),
                    5 => ((16..48).collect(), true, 0),
                    6 => ((20..28).collect(), true, 1),
                    7 => ((16..20).chain(32..36).collect(), false, 0),
                    _ => unreachable!(),
                };
                let main = keys
                    .into_iter()
                    .map(|index| {
                        (
                            [&[0x42; 32][..], &[index]].concat(),
                            if present { Some(vec![0xEE + salt; 64]) } else { None },
                        )
                    })
                    .collect::<Vec<_>>();
                let (root, transaction) = sdk.full_storage_root(
                    main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    [(&child, main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))]
                        .into_iter(),
                    version,
                );
                sdk.apply_transaction(root, transaction.clone());
                expected.push(
                    sdk.backend_storage()
                        .clone()
                        .drain()
                        .into_iter()
                        .filter(|(_, (node, count))| {
                            *count > 0
                                && matches!(
                                    <sp_trie::NodeCodec<BlakeTwo256> as trie_db::NodeCodec>::decode_plan(node),
                                    Ok(trie_db::node::NodePlan::NibbledBranch { .. })
                                )
                        })
                        .map(|(key, (node, count))| (key, (count, node)))
                        .collect::<BTreeMap<_, _>>(),
                );
                blocks.push(transaction);
            }
            let directory = tempfile::tempdir().unwrap();
            let db = redb::Database::create(directory.path().join("branches.redb")).unwrap();
            let write = db.begin_write().unwrap();
            // A range of one block, a range of one-block files that its close merges, and one
            // file summing the range as a generation's does.
            for (width, generation) in [(1, 1), (blocks.len(), 1), (blocks.len(), blocks.len())] {
                write
                    .open_table(crate::nodes::branches::BRANCHES)
                    .unwrap()
                    .retain(|_, _| false)
                    .unwrap();
                for (chunk, first) in blocks.chunks(width).zip((0u32..).step_by(width)) {
                    let journals = chunk
                        .iter()
                        .zip(first..)
                        .map(|(transaction, number)| {
                            (number, journal(transaction.clone(), Vec::new()).unwrap())
                        })
                        .collect::<Vec<_>>();
                    let mut deltas = BTreeMap::<Vec<u8>, i64>::new();
                    for (_, journal) in &journals {
                        for (key, _, delta) in journal.references() {
                            *deltas.entry(key.to_vec()).or_default() += i64::from(delta);
                        }
                        for node in journal.nodes() {
                            let (_, delta) = journal.counts(&node);
                            *deltas.entry(node.key.to_vec()).or_default() += i64::from(delta);
                        }
                    }
                    deltas.retain(|_, delta| *delta != 0);
                    let last = first + chunk.len() as u32 - 1;
                    assert_eq!(
                        drained(&write, journals, generation),
                        deltas,
                        "version={version:?}, width={width}, generation={generation}, last block={last}"
                    );
                    assert_eq!(
                        table_rows(&write),
                        expected[last as usize],
                        "version={version:?}, width={width}, generation={generation}, last block={last}"
                    );
                }
            }
        }
    }
}
