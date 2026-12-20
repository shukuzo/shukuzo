use crate::decode::program::{Leaf, Node, NodeId, Op, OpId};

/// A complete list item's SCALE stride and the positions of its fixed-width Arrow columns.
pub(crate) struct Fixed {
    size: usize,
    validate: bool,
    columns: Box<[Column]>,
    /// Validity destinations of a flat item; nested lists keep their own row expansion.
    validity: Option<Box<[NodeId]>>,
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
        size_of::<Self>()
            + size_of_val(self.columns.as_ref())
            + self.validity.as_deref().map(size_of_val).unwrap_or(0)
    }

    pub(crate) const fn validate(&self) -> bool {
        self.validate
    }

    pub(crate) const fn byte_len(&self) -> usize {
        self.size
    }

    pub(crate) const fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub(crate) fn validity(&self) -> Option<&[NodeId]> {
        self.validity.as_deref()
    }
}

pub(crate) fn fixed(ops: &[Op], nodes: &[Node], at: OpId, node: NodeId) -> Option<Box<Fixed>> {
    let mut columns = Vec::new();
    let mut validity = Vec::new();
    let (size, validate, flat) = columns_of(ops, nodes, at, node, &mut columns, &mut validity)?;
    Some(Box::new(Fixed {
        size,
        validate,
        columns: columns.into_boxed_slice(),
        validity: if flat { Some(validity.into_boxed_slice()) } else { None },
    }))
}

fn columns_of(
    ops: &[Op],
    nodes: &[Node],
    at: OpId,
    node: NodeId,
    columns: &mut Vec<Column>,
    validity: &mut Vec<NodeId>,
) -> Option<(usize, bool, bool)> {
    let mut flat = true;
    let (size, validate) = match at.resolve(ops) {
        Op::Leaf { leaf, node: _ } => leaf_width(*leaf)?,
        Op::Unit { node: _ } => {
            validity.push(node);
            (0, true)
        }
        Op::Struct { members, node: _ } => {
            return members_of(ops, nodes, members, node, columns, validity);
        }
        Op::List(sequence) => {
            flat = false;
            match (sequence.length, &sequence.fixed) {
                (Some(0), _) => (0, true),
                (Some(count), Some(item)) => {
                    (item.size.checked_mul(usize::try_from(count).ok()?)?, item.validate())
                }
                (None, _) | (Some(_), None) => return None,
            }
        }
        Op::Skip(_)
        | Op::Null { node: _, skip: _ }
        | Op::Bits { node: _, format: _ }
        | Op::Option { some: _, scratch: _ }
        | Op::Variant(_)
        | Op::Encoded(_)
        | Op::ModuleError { node: _, pallet: _, name: _, value: _ } => return None,
    };
    columns.push(Column { op: at, offset: 0, size });
    Some((size, validate, flat))
}

/// Fixed SCALE width of a leaf and whether its encoding needs value validation.
pub(crate) fn leaf_width(leaf: Leaf) -> Option<(usize, bool)> {
    Some(match leaf {
        Leaf::Bool => (1, false),
        Leaf::Unsigned(width) | Leaf::Signed(width) => {
            (width.bytes(), width.bytes() == size_of::<u128>())
        }
        Leaf::Wide => (32, false),
        Leaf::Char => (4, true),
        Leaf::Bytes(Some(size)) => (usize::try_from(size).ok()?, size == 0),
        Leaf::Str | Leaf::Account(_) | Leaf::Bytes(None) | Leaf::Compact(_) => return None,
    })
}

fn members_of(
    ops: &[Op],
    nodes: &[Node],
    members: &[OpId],
    node: NodeId,
    columns: &mut Vec<Column>,
    validity: &mut Vec<NodeId>,
) -> Option<(usize, bool, bool)> {
    // Skipped wire fields have operations but no selected Arrow children.
    if members.len() != node.resolve(nodes).children().len() {
        return None;
    }
    validity.push(node);
    let mut flat = true;
    let mut size: usize = 0;
    let mut validate = false;
    // reason: the guard above returns unless members and children have one length.
    for (&op, &child) in members.iter().zip(node.resolve(nodes).children()) {
        let first = columns.len();
        let (width, checks, child_flat) = columns_of(ops, nodes, op, child, columns, validity)?;
        for column in columns.iter_mut().skip(first) {
            column.offset = column.offset.checked_add(size)?;
        }
        size = size.checked_add(width)?;
        validate |= checks;
        flat &= child_flat;
    }
    Some((size, validate, flat))
}
