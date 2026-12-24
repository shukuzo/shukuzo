use crate::decode::program::{Leaf, Node, NodeId, Op, OpId};

/// A complete list item's SCALE stride and the positions of its fixed-width Arrow columns.
pub(crate) struct Fixed {
    size: usize,
    columns: Box<[Column]>,
    validity: Box<[NodeId]>,
}

pub(crate) struct Column {
    op: OpId,
    offset: usize,
    size: usize,
}

impl Column {
    pub(crate) const fn op(&self) -> OpId {
        self.op
    }

    pub(crate) const fn offset(&self) -> usize {
        self.offset
    }

    pub(crate) const fn byte_len(&self) -> usize {
        self.size
    }
}

impl Fixed {
    pub(crate) fn owned_bytes(&self) -> usize {
        size_of::<Self>() + size_of_val(self.columns.as_ref()) + size_of_val(self.validity.as_ref())
    }

    pub(crate) const fn byte_len(&self) -> usize {
        self.size
    }

    pub(crate) const fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub(crate) const fn validity(&self) -> &[NodeId] {
        &self.validity
    }
}

pub(crate) fn fixed(ops: &[Op], nodes: &[Node], at: OpId, node: NodeId) -> Option<Box<Fixed>> {
    let mut columns = Vec::new();
    let mut validity = Vec::new();
    let size = columns_of(ops, nodes, at, node, &mut columns, &mut validity)?;
    Some(Box::new(Fixed {
        size,
        columns: columns.into_boxed_slice(),
        validity: validity.into_boxed_slice(),
    }))
}

fn columns_of(
    ops: &[Op],
    nodes: &[Node],
    at: OpId,
    node: NodeId,
    columns: &mut Vec<Column>,
    validity: &mut Vec<NodeId>,
) -> Option<usize> {
    let size = match at.resolve(ops) {
        Op::Leaf { leaf, node: _ } => leaf_width(*leaf)?,
        Op::Unit { node: _ } => {
            validity.push(node);
            0
        }
        Op::Struct { members, node: _ } => {
            return members_of(ops, nodes, members, node, columns, validity);
        }
        Op::List(_)
        | Op::Skip(_)
        | Op::Null { node: _, skip: _ }
        | Op::Bits { node: _, format: _ }
        | Op::Option { some: _, scratch: _ }
        | Op::Variant(_)
        | Op::Encoded(_)
        | Op::ModuleError { node: _, pallet: _, name: _, value: _ } => return None,
    };
    columns.push(Column { op: at, offset: 0, size });
    Some(size)
}

/// Fixed SCALE width of a direct fixed-stride leaf.
fn leaf_width(leaf: Leaf) -> Option<usize> {
    Some(match leaf {
        Leaf::Unsigned(width) | Leaf::Signed(width) => width.bytes(),
        Leaf::Wide => crate::decode::program::WIDE_BYTES,
        Leaf::Bytes(Some(size @ 1..)) => usize::try_from(size).ok()?,
        Leaf::Bool
        | Leaf::Char
        | Leaf::Str
        | Leaf::Account(_)
        | Leaf::Bytes(None | Some(0))
        | Leaf::Compact(_) => return None,
    })
}

fn members_of(
    ops: &[Op],
    nodes: &[Node],
    members: &[OpId],
    node: NodeId,
    columns: &mut Vec<Column>,
    validity: &mut Vec<NodeId>,
) -> Option<usize> {
    // Skipped wire fields have operations but no selected Arrow children.
    if members.len() != node.resolve(nodes).children().len() {
        return None;
    }
    validity.push(node);
    let mut size: usize = 0;
    // reason: the guard above returns unless members and children have one length.
    for (&op, &child) in members.iter().zip(node.resolve(nodes).children()) {
        let first = columns.len();
        let width = columns_of(ops, nodes, op, child, columns, validity)?;
        for column in columns.iter_mut().skip(first) {
            column.offset = column.offset.checked_add(size)?;
        }
        size = size.checked_add(width)?;
    }
    Some(size)
}
