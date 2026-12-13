use crate::decode::Depth;
use crate::decode::program::{Leaf, Node, Op};

/// A complete list item's SCALE stride and the positions of its fixed-width Arrow columns.
pub(crate) struct Fixed {
    size: usize,
    validate: bool,
    columns: Box<[Column]>,
    /// Validity destinations of a flat item; nested lists keep their own row expansion.
    validity: Option<Box<[u32]>>,
}

pub(crate) struct Column {
    path: Box<[usize]>,
    op: u32,
    offset: usize,
    size: usize,
}

impl Column {
    pub(crate) const fn path(&self) -> &[usize] {
        &self.path
    }

    pub(crate) const fn op(&self) -> u32 {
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
            + self.columns.iter().map(|column| size_of_val(column.path.as_ref())).sum::<usize>()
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

    pub(crate) fn validity(&self) -> Option<&[u32]> {
        self.validity.as_deref()
    }
}

pub(crate) fn fixed(ops: &[Op], nodes: &[Node], at: u32, node: u32) -> Option<Box<Fixed>> {
    let mut columns = Vec::new();
    let mut validity = Vec::new();
    let (size, validate, flat) =
        columns_of(ops, nodes, at, node, &mut Vec::new(), &mut columns, &mut validity)?;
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
    at: u32,
    node: u32,
    path: &mut Vec<usize>,
    columns: &mut Vec<Column>,
    validity: &mut Vec<u32>,
) -> Option<(usize, bool, bool)> {
    let mut flat = true;
    let (size, validate) = match item(ops, at) {
        Op::Leaf { leaf, node: _, ty: _ } => leaf_width(*leaf)?,
        Op::Unit { node: _, ty: _ } | Op::Constant { node: _, ty: _ } => {
            validity_of(nodes, node, validity, Depth::ROOT);
            (0, true)
        }
        Op::Struct { members, node: _, ty: _ } => {
            return members_of(ops, nodes, members, node, path, columns, validity);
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
        | Op::Null(_)
        | Op::Bits { node: _, ty: _, format: _ }
        | Op::Option { some: _, scratch: _ }
        | Op::Variant(_)
        | Op::Outer(_) => return None,
    };
    columns.push(Column { path: path.clone().into_boxed_slice(), op: at, offset: 0, size });
    Some((size, validate, flat))
}

/// Fixed SCALE width of a leaf and whether its encoding needs value validation.
pub(crate) fn leaf_width(leaf: Leaf) -> Option<(usize, bool)> {
    Some(match leaf {
        Leaf::Bool | Leaf::U8 | Leaf::I8 => (1, false),
        Leaf::U16 | Leaf::I16 => (2, false),
        Leaf::U32 | Leaf::I32 => (4, false),
        Leaf::U64 | Leaf::I64 => (8, false),
        Leaf::U128 | Leaf::I128 => (16, true),
        Leaf::Wide { codec: _ } => (32, false),
        Leaf::Char => (4, true),
        Leaf::Bytes(Some(size)) => (usize::try_from(size).ok()?, size == 0),
        Leaf::Str | Leaf::Bytes(None) | Leaf::Compact(_) => return None,
    })
}

fn members_of(
    ops: &[Op],
    nodes: &[Node],
    members: &[u32],
    node: u32,
    path: &mut Vec<usize>,
    columns: &mut Vec<Column>,
    validity: &mut Vec<u32>,
) -> Option<(usize, bool, bool)> {
    // Skipped wire fields have operations but no selected Arrow children.
    if members.len() != item(nodes, node).children().len() {
        return None;
    }
    validity.push(node);
    let mut flat = true;
    let mut size: usize = 0;
    let mut validate = false;
    // reason: the guard above returns unless members and children have one length.
    for (index, (&op, &child)) in members.iter().zip(item(nodes, node).children()).enumerate() {
        path.push(index);
        let first = columns.len();
        let (width, checks, child_flat) =
            columns_of(ops, nodes, op, child, path, columns, validity)?;
        let _ = path.pop();
        for column in columns.iter_mut().skip(first) {
            column.offset = column.offset.checked_add(size)?;
        }
        size = size.checked_add(width)?;
        validate |= checks;
        flat &= child_flat;
    }
    Some((size, validate, flat))
}

fn validity_of(nodes: &[Node], node: u32, validity: &mut Vec<u32>, depth: Depth) {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    validity.push(node);
    for &child in item(nodes, node).children() {
        validity_of(nodes, child, validity, below);
    }
}

fn item<T>(items: &[T], index: u32) -> &T {
    // reason: a compiled program refers only to operations and nodes it holds.
    usize::try_from(index)
        .ok()
        .and_then(|index| items.get(index))
        .expect("program index is in range")
}
