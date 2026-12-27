use shukuzo_kernel::limits::Depth;

use crate::decode::program::{Leaf, NodeId, Op, OpId, Skip};

/// A complete list item's SCALE stride and the positions of its fixed-width Arrow columns.
pub(crate) struct Fixed {
    size: usize,
    columns: Box<[Column]>,
    /// The columns that take rows and no bytes, each with how many rows an item has in it.
    empty: Box<[(NodeId, usize)]>,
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
        size_of::<Self>() + size_of_val(self.columns.as_ref()) + size_of_val(self.empty.as_ref())
    }

    pub(crate) const fn byte_len(&self) -> usize {
        self.size
    }

    pub(crate) const fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub(crate) const fn empty(&self) -> &[(NodeId, usize)] {
        &self.empty
    }
}

pub(crate) fn fixed(ops: &[Op], at: OpId, depth: Depth) -> Option<Box<Fixed>> {
    let mut columns = Vec::new();
    let mut empty = Vec::new();
    let size = columns_of(ops, at, 1, depth, &mut columns, &mut empty)?;
    Some(Box::new(Fixed {
        size,
        columns: columns.into_boxed_slice(),
        empty: empty.into_boxed_slice(),
    }))
}

/// Names the columns of an op written `rows` times for each item.
fn columns_of(
    ops: &[Op],
    at: OpId,
    rows: usize,
    depth: Depth,
    columns: &mut Vec<Column>,
    empty: &mut Vec<(NodeId, usize)>,
) -> Option<usize> {
    let below = depth.descend()?;
    match at.resolve(ops) {
        &Op::Unit { node } | &Op::Leaf { node, leaf: Leaf::Bytes(Some(0)) } => {
            empty.push((node, rows));
            Some(0)
        }
        Op::Leaf { leaf, node: _ } => {
            let size = leaf_width(*leaf)?;
            columns.push(Column { op: at, offset: 0, size });
            Some(size)
        }
        &Op::Skip(Skip::Bytes { size, exact: _ })
        | &Op::Null { node: _, skip: Skip::Bytes { size, exact: _ } } => usize::try_from(size).ok(),
        Op::Struct { members, node } => {
            empty.push((*node, rows));
            let mut size: usize = 0;
            for &member in members {
                let first = columns.len();
                let width = columns_of(ops, member, rows, below, columns, empty)?;
                for column in columns.iter_mut().skip(first) {
                    column.offset = column.offset.checked_add(size)?;
                }
                size = size.checked_add(width)?;
            }
            Some(size)
        }
        Op::List(list) => {
            let length = usize::try_from(list.length?).ok()?;
            if length > 0 && !matches!(list.cut, Skip::Bytes { size: 0, exact: _ }) {
                return None;
            }
            empty.push((list.node, rows));
            if length == 0 {
                return Some(0);
            }
            let rows = rows.checked_mul(length)?;
            columns_of(ops, list.item, rows, below, columns, empty)
        }
        Op::Skip(Skip::Walk(_))
        | Op::Null { node: _, skip: Skip::Walk(_) }
        | Op::Bits { node: _, format: _ }
        | Op::Option { some: _, scratch: _ }
        | Op::Variant(_)
        | Op::Encoded(_)
        | Op::ModuleError { node: _, pallet: _, name: _, value: _ } => None,
    }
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
