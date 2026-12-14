use hash_db::HashDB;
use shukuzo_core::merkle::MerkleError;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use trie_db::triedbmut::Value;
use trie_db::{ChildReference, NibbleSlice, NibbleVec, NodeCodec as _, TrieError, node};

use crate::StoreError;
use crate::nodes::stored::Position;

type Codec = sp_trie::NodeCodec<BlakeTwo256>;
type Reference = ChildReference<H256>;
type Layout = sp_trie::LayoutV1<BlakeTwo256>;
type Prior = Value<Layout>;
type Database<'db> = dyn HashDB<BlakeTwo256, Vec<u8>> + 'db;

const CHILDREN: usize = 16;
const HIGH_NIBBLE: u8 = 0xF0;

enum Row<'rows> {
    Prior(Prior),
    Write(&'rows [u8]),
}

enum Link<'rows> {
    Stored(Reference),
    Pending(Box<Top<'rows>>),
}

#[derive(Default)]
struct Top<'rows> {
    original: Option<Reference>,
    partial: NibbleVec,
    value: Option<Row<'rows>>,
    children: [Option<Link<'rows>>; CHILDREN],
}

struct Update<'db, 'rows, C> {
    db: &'db mut Database<'db>,
    rows: &'rows [(&'rows [u8], Option<&'rows [u8]>)],
    threshold: Option<usize>,
    captured: C,
    encoding: Vec<Encoding<'rows>>,
    visiting: Vec<Visiting<'rows>>,
}

#[derive(Clone, Copy)]
enum ValuePosition {
    Key,
    Slot,
}

struct Visiting<'rows> {
    top: Top<'rows>,
    child: Option<ChildSlot>,
}

const _: () = assert!(
    size_of::<Visiting<'_>>() == 944,
    "each visiting frame holds one top node and its optional child slot",
);

struct ChildSlot {
    index: usize,
    occupied: bool,
}

struct Encoding<'rows> {
    top: Top<'rows>,
    index: usize,
}

const _: () = assert!(
    size_of::<Encoding<'_>>() == 936,
    "each encoding frame holds one top node and its child index",
);

pub(crate) fn apply<F: FnMut(Option<Prior>)>(
    db: &mut Database<'_>,
    root: &H256,
    rows: &[(&[u8], Option<&[u8]>)],
    threshold: Option<u32>,
    captured: F,
) -> Result<H256, StoreError> {
    if rows.is_empty() {
        return Ok(*root);
    }
    let threshold = threshold
        .map(|threshold| usize::try_from(threshold).expect("the value threshold fits usize"));
    let mut update =
        Update { db, rows, threshold, captured, encoding: Vec::new(), visiting: Vec::new() };
    let initial = if *root == shukuzo_core::merkle::EMPTY_TRIE_ROOT {
        None
    } else {
        Some(Link::Stored(Reference::Hash(*root)))
    };
    let mut path = NibbleVec::new();
    let mut tree = update.read(initial, &path)?;
    // Bound: each pass visits and removes at least one change from `update.rows` until it is empty.
    while !update.rows.is_empty() {
        tree = update.visit(tree, &mut path)?;
    }
    if tree.empty() {
        return Ok(shukuzo_core::merkle::EMPTY_TRIE_ROOT);
    }
    let Reference::Hash(computed) = update.seal(tree, &mut path, Position::Root)? else {
        unreachable!("the root always has a hash");
    };
    Ok(computed)
}

impl Top<'_> {
    fn empty(&self) -> bool {
        self.value.is_none() && !self.branch()
    }

    fn branch(&self) -> bool {
        self.children.iter().any(Option::is_some)
    }

    fn retire(&mut self, db: &mut Database<'_>, path: &NibbleVec) {
        if let Some(Reference::Hash(hash)) = self.original.take() {
            db.remove(&hash, path.as_prefix());
        }
    }

    /// Keeps the children at their absolute positions when shortening the parent.
    fn split(mut self, db: &mut Database<'_>, path: &NibbleVec, common: usize) -> Self {
        self.retire(db, path);
        let index = usize::from(self.partial.at(common));
        let mut parent = Self { partial: self.partial.clone(), ..Self::default() };
        parent.partial.drop_lasts(self.partial.len() - common);
        let mut tail = NibbleVec::new();
        for offset in common + 1..self.partial.len() {
            tail.push(self.partial.at(offset));
        }
        self.partial = tail;
        *parent.children.get_mut(index).expect("a nibble fits a branch slot") =
            Some(Link::Pending(Box::new(self)));
        parent
    }
}

impl<'rows, C: FnMut(Option<Prior>)> Update<'_, 'rows, C> {
    fn advance(&mut self, previous: Option<Prior>) {
        (self.captured)(previous);
        self.rows = self.rows.get(1..).expect("the visited row is the first row");
    }

    fn read(&self, link: Option<Link<'rows>>, path: &NibbleVec) -> Result<Top<'rows>, StoreError> {
        match link {
            None => Ok(Top::default()),
            Some(Link::Pending(node)) => Ok(*node),
            Some(Link::Stored(reference)) => {
                let mut top = match reference {
                    Reference::Hash(hash) => {
                        let Some(bytes) = self.db.get(&hash, path.as_prefix()) else {
                            return Err(missing(&hash));
                        };
                        decode(&bytes, &hash)?
                    }
                    Reference::Inline(bytes, length) => {
                        let encoded =
                            bytes.as_bytes().get(..length).expect("the reference holds its bytes");
                        decode(encoded, &H256::zero())?
                    }
                };
                top.original = Some(reference);
                Ok(top)
            }
        }
    }

    /// Keeps each parent in its frame until all changes below that parent have been visited.
    fn visit(&mut self, top: Top<'rows>, path: &mut NibbleVec) -> Result<Top<'rows>, StoreError> {
        let mut frames = core::mem::take(&mut self.visiting);
        frames.push(Visiting { top, child: None });
        let mut returning = false;
        // Bound: each pass descends a finite key or pops a frame until the root frame completes.
        loop {
            let frame = frames.last_mut().expect("the active slot has a frame");
            if !returning && let Some(nibble) = self.edit_slot(&mut frame.top, path)? {
                let child = self.enter(frame, path, nibble)?;
                frames.push(Visiting { top: child, child: None });
                continue;
            }
            let child = frames.pop().expect("the completed slot has a frame");
            let Some(parent) = frames.last_mut() else {
                self.visiting = frames;
                return Ok(child.top);
            };
            self.leave(parent, child.top, path)?;
            returning = parent.top.empty();
        }
    }

    fn edit_slot(
        &mut self,
        top: &mut Top<'rows>,
        path: &mut NibbleVec,
    ) -> Result<Option<u8>, StoreError> {
        // Bound: each pass splits a partial once, consumes the first change, or exits when leaving this prefix.
        while let Some(&(key, write)) = self.rows.first() {
            if !within(key, path) {
                break;
            }
            let key = NibbleSlice::new(key);
            let rest = key.mid(path.len());
            if top.empty() {
                *top = Top::default();
                if let Some(value) = write {
                    top.partial.append_partial(rest.right());
                    top.value = Some(Row::Write(value));
                }
                self.advance(None);
                continue;
            }
            let prefix = common(&top.partial, &rest);
            let at_value = prefix == top.partial.len() && prefix == rest.len();
            let at_slot = write.is_none() && rest.is_empty() && top.branch();
            if at_value || at_slot {
                let position = if at_value { ValuePosition::Key } else { ValuePosition::Slot };
                self.edit_value(top, path, &key, write, position)?;
                if top.empty() {
                    break;
                }
                continue;
            }
            if prefix < top.partial.len() {
                if write.is_some() {
                    *top = core::mem::take(top).split(self.db, path, prefix);
                } else {
                    self.advance(None);
                }
                continue;
            }
            if !top.branch() && write.is_none() {
                self.advance(None);
                continue;
            }
            return Ok(Some(rest.at(prefix)));
        }
        Ok(None)
    }

    fn edit_value(
        &mut self,
        top: &mut Top<'rows>,
        path: &mut NibbleVec,
        key: &NibbleSlice<'_>,
        write: Option<&'rows [u8]>,
        position: ValuePosition,
    ) -> Result<(), StoreError> {
        self.replace(top, path, key, write);
        if write.is_some() {
            return Ok(());
        }
        if matches!(position, ValuePosition::Slot)
            && top.children.iter().flatten().take(2).count() == 1
        {
            return Err(StoreError::UnsupportedChange);
        }
        self.compact(top, path)
    }

    fn replace(
        &mut self,
        top: &mut Top<'rows>,
        path: &NibbleVec,
        key: &NibbleSlice<'_>,
        write: Option<&'rows [u8]>,
    ) {
        let same = match (&top.value, write) {
            (Some(Row::Prior(Value::Inline(bytes))), Some(write)) => {
                !external(self.threshold, write) && &bytes[..] == write
            }
            (Some(Row::Write(bytes)), Some(write)) => *bytes == write,
            (None, None) => true,
            _ => false,
        };
        if !same {
            top.retire(self.db, path);
        }
        let old = top.value.take().map(|previous| match previous {
            Row::Prior(Value::Node(hash)) => {
                self.db.remove(&hash, (key.right().1, None));
                Value::Node(hash)
            }
            Row::Prior(previous) => previous,
            Row::Write(bytes) => captured(bytes, self.threshold),
        });
        top.value = write.map(Row::Write);
        self.advance(old);
    }

    fn enter(
        &self,
        frame: &mut Visiting<'rows>,
        path: &mut NibbleVec,
        nibble: u8,
    ) -> Result<Top<'rows>, StoreError> {
        let index = usize::from(nibble);
        path.append(&frame.top.partial);
        path.push(nibble);
        let slot = frame.top.children.get_mut(index).expect("a nibble fits a branch slot");
        let link = slot.take();
        frame.child = Some(ChildSlot { index, occupied: link.is_some() });
        self.read(link, path)
    }

    fn leave(
        &mut self,
        frame: &mut Visiting<'rows>,
        child: Top<'rows>,
        path: &mut NibbleVec,
    ) -> Result<(), StoreError> {
        let ChildSlot { index, occupied } = frame.child.take().expect("the parent entered a child");
        let changed = child.original.is_none() && (occupied || !child.empty());
        let top = &mut frame.top;
        let slot = top.children.get_mut(index).expect("the frame names its child slot");
        *slot = if child.empty() {
            None
        } else if let Some(stored) = child.original {
            Some(Link::Stored(stored))
        } else {
            Some(Link::Pending(Box::new(child)))
        };
        path.drop_lasts(top.partial.len() + 1);
        if changed {
            top.retire(self.db, path);
        }
        self.seal_preceding(top, path)?;
        if top.original.is_some() || top.empty() {
            return Ok(());
        }
        self.compact(top, path)
    }

    fn seal_preceding(
        &mut self,
        top: &mut Top<'rows>,
        path: &mut NibbleVec,
    ) -> Result<(), StoreError> {
        let Some((key, _)) = self.rows.first().filter(|(key, _)| within(key, path)) else {
            return Ok(());
        };
        let rest = NibbleSlice::new_offset(key, path.len());
        let size = top.partial.len();
        if rest.len() <= size || common(&top.partial, &rest) != size {
            return Ok(());
        }
        let next = usize::from(rest.at(size));
        if top.children.iter().take(next).flatten().take(2).count() != 2 {
            return Ok(());
        }
        path.append(&top.partial);
        for (index, slot) in top.children.iter_mut().enumerate().take(next) {
            if !matches!(slot, Some(Link::Pending(_))) {
                continue;
            }
            let Some(Link::Pending(pending)) = slot.take() else {
                unreachable!("the branch slot holds a pending node")
            };
            path.push(edge(index));
            *slot = Some(Link::Stored(self.seal(*pending, path, Position::Inner)?));
            path.drop_lasts(1);
        }
        path.drop_lasts(top.partial.len());
        Ok(())
    }

    fn compact(&mut self, top: &mut Top<'rows>, path: &mut NibbleVec) -> Result<(), StoreError> {
        if top.value.is_some() {
            return Ok(());
        }
        let mut occupied = top.children.iter_mut().enumerate().filter(|(_, link)| link.is_some());
        let Some((index, child)) = occupied.next() else {
            *top = Top::default();
            return Ok(());
        };
        if occupied.next().is_some() {
            return Ok(());
        }
        let nibble = u8::try_from(index).expect("a branch slot fits a nibble");
        path.append(&top.partial);
        path.push(nibble);
        let mut child = self.read(child.take(), path)?;
        child.retire(self.db, path);
        path.drop_lasts(top.partial.len() + 1);
        top.partial.push(nibble);
        top.partial.append(&child.partial);
        child.partial = core::mem::take(&mut top.partial);
        *top = child;
        Ok(())
    }

    fn seal(
        &mut self,
        mut top: Top<'rows>,
        path: &mut NibbleVec,
        position: Position,
    ) -> Result<Reference, StoreError> {
        // Bound: each pass descends to a pending child or encodes and pops a frame until the stack is empty.
        loop {
            if let Some((index, pending)) = pending_child(&mut top) {
                path.append(&top.partial);
                path.push(edge(index));
                self.encoding.push(Encoding { top, index });
                top = *pending;
                continue;
            }
            let place = if self.encoding.is_empty() { position } else { Position::Inner };
            let encoded = self.encode(top, path, place)?;
            let Some(parent) = self.encoding.pop() else { return Ok(encoded) };
            top = parent.top;
            path.drop_lasts(top.partial.len() + 1);
            let slot = top.children.get_mut(parent.index).expect("the frame names its child slot");
            *slot = Some(Link::Stored(encoded));
        }
    }

    fn encode(
        &mut self,
        top: Top<'rows>,
        path: &mut NibbleVec,
        position: Position,
    ) -> Result<Reference, StoreError> {
        if let Some(original) = top.original {
            return Ok(original);
        }
        path.append(&top.partial);
        let has_children = top.branch();
        let children = top.children.into_iter().map(|link| match link {
            None => None,
            Some(Link::Stored(reference)) => Some(reference),
            Some(Link::Pending(_)) => {
                unreachable!("encoding begins after the children are encoded")
            }
        });
        let value_hash;
        let value = match &top.value {
            Some(Row::Prior(Value::Inline(bytes))) => Some(node::Value::Inline(bytes)),
            Some(Row::Prior(Value::Node(hash) | Value::NewNode(Some(hash), _))) => {
                Some(node::Value::Node(hash.as_bytes()))
            }
            Some(Row::Write(bytes)) if !external(self.threshold, bytes) => {
                Some(node::Value::Inline(bytes))
            }
            Some(Row::Write(bytes)) => {
                value_hash = self.db.insert(path.as_prefix(), bytes);
                Some(node::Value::Node(value_hash.as_bytes()))
            }
            Some(Row::Prior(Value::NewNode(None, bytes))) => {
                value_hash = self.db.insert(path.as_prefix(), bytes);
                Some(node::Value::Node(value_hash.as_bytes()))
            }
            None => None,
        };
        path.drop_lasts(top.partial.len());
        let nibbles = top.partial.right_iter();
        let bytes = if has_children {
            Codec::branch_node_nibbled(nibbles, top.partial.len(), children, value)
        } else if let Some(value) = value {
            Codec::leaf_node(nibbles, top.partial.len(), value)
        } else {
            return Err(StoreError::UnsupportedChange);
        };
        if position == Position::Root || bytes.len() >= size_of::<H256>() {
            let hash = <BlakeTwo256 as hash_db::Hasher>::hash(&bytes);
            self.db.emplace(hash, path.as_prefix(), bytes);
            Ok(Reference::Hash(hash))
        } else {
            Ok(inline(&bytes))
        }
    }
}

fn pending_child<'rows>(top: &mut Top<'rows>) -> Option<(usize, Box<Top<'rows>>)> {
    for (index, slot) in top.children.iter_mut().enumerate() {
        if matches!(slot, Some(Link::Pending(_))) {
            let Some(Link::Pending(child)) = slot.take() else {
                unreachable!("the branch slot holds a pending node")
            };
            return Some((index, child));
        }
    }
    None
}

fn edge(index: usize) -> u8 {
    u8::try_from(index).expect("a branch slot fits a nibble")
}

fn inline(bytes: &[u8]) -> Reference {
    let mut padded = H256::zero();
    let slot = padded.as_mut().get_mut(..bytes.len()).expect("an inline node fits its slot");
    #[expect(clippy::disallowed_methods, reason = "the slot is cut to the length of the bytes")]
    slot.copy_from_slice(bytes);
    Reference::Inline(padded, bytes.len())
}

fn within(key: &[u8], prefix: &NibbleVec) -> bool {
    let (bytes, nibble) = prefix.as_prefix();
    if !key.starts_with(bytes) {
        return false;
    }
    match nibble {
        None => true,
        Some(nibble) => key.get(bytes.len()).is_some_and(|byte| byte & HIGH_NIBBLE == nibble),
    }
}

fn common(prefix: &NibbleVec, key: &NibbleSlice<'_>) -> usize {
    (0..prefix.len().min(key.len())).take_while(|&index| prefix.at(index) == key.at(index)).count()
}

fn external(threshold: Option<usize>, bytes: &[u8]) -> bool {
    threshold.is_some_and(|threshold| bytes.len() >= threshold)
}

fn captured(bytes: &[u8], threshold: Option<usize>) -> Prior {
    let Value::Inline(captured) = Prior::from(node::Value::Inline(bytes)) else {
        unreachable!("an inline value has inline bytes");
    };
    if external(threshold, bytes) {
        Value::NewNode(None, captured)
    } else {
        Value::Inline(captured)
    }
}

fn missing(hash: &H256) -> StoreError {
    StoreError::from(MerkleError::from(Box::new(TrieError::IncompleteDatabase(*hash))))
}

fn decode<'rows>(data: &[u8], hash: &H256) -> Result<Top<'rows>, StoreError> {
    let decoded = Codec::decode(data)
        .map_err(|error| MerkleError::from(Box::new(TrieError::DecoderError(*hash, error))))?;
    let mut top = Top::default();
    match decoded {
        node::Node::Empty => {}
        node::Node::Leaf(path, value) => {
            top.partial.append_partial(path.right());
            top.value = Some(Row::Prior(Value::from(value)));
        }
        node::Node::NibbledBranch(path, children, value) => {
            top.partial.append_partial(path.right());
            top.value = value.map(|value| Row::Prior(Value::from(value)));
            // reason: both branch representations have one slot per nibble.
            for (slot, child) in top.children.iter_mut().zip(children) {
                *slot = child.map(|child| match child {
                    node::NodeHandle::Hash(bytes) => {
                        Link::Stored(Reference::Hash(H256::from_slice(bytes)))
                    }
                    node::NodeHandle::Inline(bytes) => Link::Stored(inline(bytes)),
                });
            }
        }
        node::Node::Extension(..) | node::Node::Branch(..) => {
            return Err(StoreError::UnsupportedChange);
        }
    }
    Ok(top)
}
