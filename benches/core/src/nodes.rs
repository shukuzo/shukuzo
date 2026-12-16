//! Trie node movement and frontier materialization beside the same codec operations and complete
//! SDK node output.

use std::collections::BTreeMap;

use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{self, Entry, Key, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::{LayoutV0, LayoutV1, NodeCodec, PrefixedMemoryDB};
use trie_db::node::{Node, Value};
use trie_db::{
    ChildReference, MerkleValue, NibbleSlice, NibbleVec, NodeCodec as _, ProcessEncodedNode as _,
    TrieBuilder, TrieRoot,
};

type Nodes = PrefixedMemoryDB<BlakeTwo256>;

const WORK: usize = 1024;

pub(crate) fn run() {
    movement();
    for (short, kind) in [(true, "short"), (false, "prefix")] {
        for bytes in [8, 64] {
            for count in [1, 16, 256] {
                let mut rows: Vec<_> = (0..count)
                    .map(|index| {
                        let key = if short {
                            (index as u64).to_be_bytes().to_vec()
                        } else {
                            crate::merkle::key(index)
                        };
                        RawRow { key, value: StorageBytes::inline(vec![index as u8; bytes]) }
                    })
                    .collect();
                rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
                materialization(kind, bytes, &rows);
            }
        }
    }
}

fn movement() {
    let prefix = [0x12; 32];
    let key = [prefix.as_slice(), &[0x34, 0x56]].concat();
    for (children, kind) in
        [(0, "leaf"), (2, "branch with 2 inline children"), (16, "branch with 16 hashed children")]
    {
        for bytes in [0, 8, 64] {
            let value = vec![7; bytes];
            let node = encoded_node(children, NibbleSlice::new(&key), &value);
            let name = format!("{kind} node with {bytes} value bytes");
            for depth in [0, 1, 32, 63, 64] {
                let ours = || merkle::reposition(&node, depth).unwrap();
                let sdk = || {
                    let node = NodeCodec::<BlakeTwo256>::decode(&node).unwrap();
                    let suffix = partial(&node);
                    assert!(depth <= suffix.len());
                    let mut partial = NibbleVec::new();
                    partial.append_partial(suffix.mid(depth).right());
                    recode(node, &partial)
                };
                assert_eq!(ours(), sdk());
                let name = format!("reposition a {name} by {depth} nibbles");
                shukuzo_test_utils::bench::bench(&name, WORK as u32, ours);
                shukuzo_test_utils::bench::bench(&format!("{name} with trie-db"), WORK as u32, sdk);
            }
            for (from, depth) in
                [(0, 0), (0, 1), (0, 64), (1, 0), (1, 32), (64, 0), (64, 63), (64, 64)]
            {
                let node = encoded_node(children, NibbleSlice::new_offset(&key, from), &value);
                let ours = || merkle::closest_descendant(&prefix, from, depth, &node).unwrap();
                let sdk = || descendant(&prefix, from, depth, &node);
                assert_eq!(ours(), sdk());
                let name = format!("reencode a {name} from {from} to {depth} nibbles");
                shukuzo_test_utils::bench::bench(&name, WORK as u32, ours);
                shukuzo_test_utils::bench::bench(&format!("{name} with trie-db"), WORK as u32, sdk);
            }
        }
    }
}

fn encoded_node(children: usize, partial: NibbleSlice<'_>, value: &[u8]) -> Vec<u8> {
    if children == 0 {
        return NodeCodec::<BlakeTwo256>::leaf_node(
            partial.right_iter(),
            partial.len(),
            Value::Inline(value),
        );
    }
    let reference = if children == 2 {
        let inline =
            NodeCodec::<BlakeTwo256>::leaf_node(core::iter::empty(), 0, Value::Inline(&[9]));
        let mut bytes = H256::default();
        bytes.as_bytes_mut()[..inline.len()].copy_from_slice(&inline);
        ChildReference::Inline(bytes, inline.len())
    } else {
        ChildReference::Hash(H256::from([9; 32]))
    };
    let children: [_; 16] =
        core::array::from_fn(|index| if index < children { Some(reference) } else { None });
    NodeCodec::<BlakeTwo256>::branch_node_nibbled(
        partial.right_iter(),
        partial.len(),
        children.into_iter(),
        Some(Value::Inline(value)),
    )
}

fn partial<'a>(node: &Node<'a>) -> NibbleSlice<'a> {
    match node {
        Node::Leaf(partial, _) | Node::NibbledBranch(partial, _, _) => *partial,
        Node::Empty | Node::Extension(..) | Node::Branch(..) => {
            unreachable!("leaf and nibbled branch inputs")
        }
    }
}

fn recode(node: Node<'_>, partial: &NibbleVec) -> Vec<u8> {
    match node {
        Node::Leaf(_, value) => {
            NodeCodec::<BlakeTwo256>::leaf_node(partial.right_iter(), partial.len(), value)
        }
        Node::NibbledBranch(_, children, value) => {
            let children = children
                .map(|child| child.map(ChildReference::<H256>::try_from).transpose().unwrap());
            NodeCodec::<BlakeTwo256>::branch_node_nibbled(
                partial.right_iter(),
                partial.len(),
                children.into_iter(),
                value,
            )
        }
        Node::Empty | Node::Extension(..) | Node::Branch(..) => {
            unreachable!("leaf and nibbled branch inputs")
        }
    }
}

fn descendant(
    prefix: &[u8],
    from: usize,
    depth: usize,
    bytes: &[u8],
) -> (Vec<u8>, MerkleValue<H256>) {
    assert!(from <= prefix.len() * 2 && depth <= prefix.len() * 2);
    let node = NodeCodec::<BlakeTwo256>::decode(bytes).unwrap();
    let suffix = partial(&node);
    let previous = NibbleSlice::new_offset(prefix, from);
    assert!(suffix.starts_with(&previous));
    let mut partial = NibbleVec::new();
    partial.append_partial(NibbleSlice::new_offset(prefix, depth).right());
    partial.append_partial(suffix.mid(previous.len()).right());
    let encoded = recode(node, &partial);
    let mut root = TrieRoot::<LayoutV1<BlakeTwo256>>::default();
    let value = match root.process((&[], None), encoded.clone(), depth == 0) {
        ChildReference::Hash(hash) => MerkleValue::Hash(hash),
        ChildReference::Inline(bytes, length) => {
            MerkleValue::Node(bytes.as_bytes()[..length].to_vec())
        }
    };
    (encoded, value)
}

fn materialization(kind: &str, bytes: usize, rows: &[RawRow]) {
    let entries: Vec<_> = rows.iter().map(|row| Entry::of(&row.key).into_owned()).collect();
    let depths = merkle::descendant_depths(entries.iter().map(Key::bytes));
    let boundaries: Vec<merkle::Row> = rows
        .iter()
        .zip(entries)
        .zip(depths)
        .map(|((RawRow { key, value: StorageBytes { hashed: _, bytes: value } }, entry), depth)| {
            let value = if matches!(&entry, Key::Short(_)) {
                value.clone()
            } else {
                let partial = NibbleSlice::new_offset(key, depth);
                NodeCodec::<BlakeTwo256>::leaf_node(
                    partial.right_iter(),
                    partial.len(),
                    Value::Inline(value),
                )
            };
            merkle::Row { entry, value: StorageBytes::inline(value) }
        })
        .collect();
    let (root, expected) = build(rows);
    let expected = live(expected);
    let warm = MerkleValues::try_new(boundaries.clone()).unwrap();
    assert!(warm.computed_root().is_none());
    let (actual, nodes) = materialize(&warm);
    assert_eq!(actual, root);
    assert_eq!(live(nodes), expected);
    let (actual, nodes) = materialize(&warm);
    assert_eq!(actual, root);
    assert_eq!(live(nodes), expected);
    let count = rows.len();
    let iterations = (WORK / count) as u32;
    let values: Vec<_> =
        (0..=iterations).map(|_| MerkleValues::try_new(boundaries.clone()).unwrap()).collect();
    let mut index = 0;
    let name = format!("{count} {kind} merkle entries of {bytes} value bytes");
    shukuzo_test_utils::bench::bench(
        &format!("materialize {name} for the first time"),
        iterations,
        || {
            let result = materialize(&values[index]);
            index += 1;
            result
        },
    );
    shukuzo_test_utils::bench::bench(
        &format!("materialize {name} for the first time with trie-db"),
        iterations,
        || build(rows),
    );
    shukuzo_test_utils::bench::bench(&format!("materialize {name} again"), iterations, || {
        materialize(&warm)
    });
    shukuzo_test_utils::bench::bench(
        &format!("materialize {name} again with trie-db"),
        iterations,
        || build(rows),
    );
}

fn materialize(values: &MerkleValues) -> (H256, Nodes) {
    let mut nodes = Nodes::default();
    let root = values.materialize(&mut nodes);
    (root, nodes)
}

fn build(rows: &[RawRow]) -> (H256, Nodes) {
    let mut nodes = Nodes::default();
    let root = {
        let mut builder = TrieBuilder::<LayoutV0<BlakeTwo256>, _>::new(&mut nodes);
        trie_db::trie_visit::<LayoutV0<BlakeTwo256>, _, _, _, _>(
            rows.iter().map(|row| (&row.key, &row.value.bytes)),
            &mut builder,
        );
        builder.root.unwrap()
    };
    (root, nodes)
}

fn live(mut nodes: Nodes) -> BTreeMap<Vec<u8>, (Vec<u8>, i32)> {
    nodes.drain().into_iter().filter(|(_, (_, count))| *count > 0).collect()
}
