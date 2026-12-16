use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::Array;
use shukuzo_core::decode::program::declared::Binding;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::{Fields, Tree, Wire};
use shukuzo_kernel::limits::Depth;

use crate::StoreError;
use crate::code::declared::{self, Resolved, definition};
use crate::import::index::extract;

/// The declarations at one path, in their recorded order.
pub(crate) struct TypeDomain {
    declarations: Vec<Declaration>,
    domain: Domain,
    #[expect(
        dead_code,
        reason = "keeps the compiled declarations and domain charged while this type domain lives"
    )]
    charge: Charge,
}

impl TypeDomain {
    /// Incompatible declarations at one path have no postings in this run.
    pub(crate) fn available(
        index: &Resolved,
        charge: &mut Charge,
    ) -> Result<Option<Arc<Self>>, StoreError> {
        match Self::try_new(index, charge) {
            Ok(domain) => Ok(Some(domain)),
            Err(StoreError::InvalidIndexDomain(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn try_new(index: &Resolved, admit: &mut Charge) -> Result<Arc<Self>, StoreError> {
        let mut charge = admit.split(0);
        let candidates = &index.domain().candidates;
        let mut declarations = Vec::new();
        charge.reserve(&mut declarations, candidates.len())?;
        for candidate in candidates {
            let bound = index.bind(&candidate.root, &candidate.definitions)?;
            let declaration = Declaration::bound("member", &bound, &mut charge)
                .map_err(extract::alignment_error)?;
            declarations.push(declaration);
        }
        Self::compile(declarations, charge).map_err(extract::alignment_error)
    }

    /// The single-declaration domain for SDK account signers.
    pub(crate) fn account(admit: &mut Charge) -> Result<Arc<Self>, StoreError> {
        let mut charge = admit.split(0);
        let mut declarations = Vec::new();
        charge.reserve(&mut declarations, 1)?;
        let tree = Tree::Account;
        let declaration = Declaration::bound("member", &Binding::from(&tree), &mut charge)
            .map_err(extract::alignment_error)?;
        declarations.push(declaration);
        Self::compile(declarations, charge).map_err(extract::alignment_error)
    }

    pub(crate) fn compile(
        declarations: Vec<Declaration>,
        mut charge: Charge,
    ) -> Result<Arc<Self>, AlignmentError> {
        charge.grow(crate::code::history::arc_bytes::<Self>())?;
        let domain = Domain::new_charged(&declarations, &mut charge)?;
        Ok(Arc::new(Self { declarations, domain, charge }))
    }

    pub(crate) fn declarations(&self) -> &[Declaration] {
        &self.declarations
    }

    pub(crate) fn domain(&self) -> &Domain {
        &self.domain
    }

    pub(crate) fn field(&self) -> &arrow::datatypes::FieldRef {
        self.domain.field()
    }

    pub(crate) fn seek(
        &self,
        value: &dyn Array,
        row: usize,
        format: Option<shukuzo_core::ss58::Format>,
        admit: &mut Charge,
    ) -> Result<Option<Vec<u8>>, AlignmentError> {
        let mut scratch = admit.split(0);
        let encoded = self.domain.literal(value, row, format, &mut scratch)?;
        encoded
            .as_deref()
            .map(|bytes| crate::import::index::boundary::prefix(bytes, None, admit))
            .transpose()
    }

    pub(crate) fn same_encoding(&self, other: &Self) -> bool {
        self.domain.same_encoding(&other.domain)
    }

    pub(crate) fn encoded<'value>(
        &self,
        position: usize,
        bytes: &'value [u8],
        admit: &mut Charge,
    ) -> Result<Cow<'value, [u8]>, AlignmentError> {
        self.domain.occurrence(position, bytes, admit)
    }
}

/// The position in `domain.candidates` that matches `site`, if any.
pub(crate) fn position(
    domain: &declared::Domain,
    site: &Binding<'_>,
    charge: &mut Charge,
) -> Result<Option<usize>, AlignmentError> {
    for (slot, candidate) in domain.candidates.iter().enumerate() {
        if same_wire(candidate, site, charge)? {
            return Ok(Some(slot));
        }
    }
    Ok(None)
}

pub(crate) fn same_wire(
    candidate: &Wire<Tree>,
    site: &Binding<'_>,
    charge: &mut Charge,
) -> Result<bool, AlignmentError> {
    if candidate.definitions.is_empty() && !matches!(site.tree, Tree::Recursive(_)) {
        return Ok(candidate.root == *site.tree);
    }
    let mut scratch = charge.split(0);
    let mut seen = Vec::new();
    if !same_tree(&candidate.root, site.tree, &mut seen, &mut scratch, definition::WALK)? {
        return Ok(false);
    }
    let mut index = 0;
    // Bound: each distinct reference pair of the finite declarations enters `seen` once.
    while let Some(&(left, right)) = seen.get(index) {
        index += 1;
        let left = if let Tree::Recursive(slot) = left {
            let Ok(at) = usize::try_from(*slot) else { return Ok(false) };
            let Some(body) = candidate.definitions.get(at) else { return Ok(false) };
            body
        } else {
            left
        };
        let right = if let Tree::Recursive(slot) = right {
            let Ok(at) = usize::try_from(*slot) else { return Ok(false) };
            let Some(body) = site.definitions.get(at) else { return Ok(false) };
            body
        } else {
            right
        };
        if !same_tree(left, right, &mut seen, &mut scratch, definition::WALK)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn same_fields<'left, 'right>(
    left: &'left Fields,
    right: &'right Fields,
    seen: &mut Vec<(&'left Tree, &'right Tree)>,
    charge: &mut Charge,
    depth: Depth,
) -> Result<bool, AlignmentError> {
    if left.len() != right.len() {
        return Ok(false);
    }
    // reason: `left` and `right` have the same field count, checked above.
    for ((left_name, old), (right_name, new)) in left.iter().zip(right) {
        if left_name != right_name || !same_tree(old, new, seen, charge, depth)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn same_tree<'left, 'right>(
    left: &'left Tree,
    right: &'right Tree,
    seen: &mut Vec<(&'left Tree, &'right Tree)>,
    charge: &mut Charge,
    depth: Depth,
) -> Result<bool, AlignmentError> {
    let below = depth.descend().ok_or(AlignmentError::Nesting)?;
    if matches!(left, Tree::Recursive(_)) || matches!(right, Tree::Recursive(_)) {
        if seen.iter().any(|&(seen_left, seen_right)| {
            core::ptr::eq(seen_left, left) && core::ptr::eq(seen_right, right)
        }) {
            return Ok(true);
        }
        charge.reserve(seen, 1)?;
        seen.push((left, right));
        return Ok(true);
    }
    match (left, right) {
        (
            Tree::Named { path: left_path, inner: old },
            Tree::Named { path: right_path, inner: new },
        )
        | (
            Tree::Wrapper { path: left_path, inner: old },
            Tree::Wrapper { path: right_path, inner: new },
        ) => Ok(left_path == right_path && same_tree(old, new, seen, charge, below)?),
        (
            Tree::List { length: left_len, element: old },
            Tree::List { length: right_len, element: new },
        ) => Ok(left_len == right_len && same_tree(old, new, seen, charge, below)?),
        (Tree::Option(old), Tree::Option(new)) | (Tree::Compact(old), Tree::Compact(new)) => {
            same_tree(old, new, seen, charge, below)
        }
        (Tree::Record(old), Tree::Record(new)) => same_fields(old, new, seen, charge, below),
        (Tree::Enum(old), Tree::Enum(new)) => {
            if old.len() != new.len() {
                return Ok(false);
            }
            // reason: `old` and `new` have the same variant count, checked above.
            for (left_variant, right_variant) in old.iter().zip(new) {
                if left_variant.index != right_variant.index
                    || left_variant.name != right_variant.name
                    || !same_fields(
                        &left_variant.fields,
                        &right_variant.fields,
                        seen,
                        charge,
                        below,
                    )?
                {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => Ok(left == right),
    }
}

#[cfg(test)]
mod tests {
    use scale_info::TypeDefPrimitive;
    use shukuzo_core::decode::program::declared::Binding;
    use shukuzo_core::memory::Charge;
    use shukuzo_core::schema::alignment::AlignmentError;
    use shukuzo_core::schema::declaration::{Tree, Wire};

    use crate::code::declared::definition;
    use crate::import::index::domain::same_wire;

    #[test]
    fn same_wire_compares_recursive_chains_deeper_than_walk_and_bounds_single_body() {
        let count = usize::from(definition::WALK.0) + 2;
        let definitions = |last: Tree| {
            let mut defs = Vec::with_capacity(count);
            for slot in 0..count - 1 {
                let next = u32::try_from(slot + 1).expect("chain length fits in u32");
                defs.push(Tree::Option(Box::new(Tree::Recursive(next))));
            }
            defs.push(last);
            defs
        };
        let left = Wire {
            root: Tree::Recursive(0),
            definitions: definitions(Tree::Option(Box::new(Tree::Recursive(0)))),
        };
        let same = Wire {
            root: Tree::Recursive(0),
            definitions: definitions(Tree::Option(Box::new(Tree::Recursive(0)))),
        };
        let different = Wire {
            root: Tree::Recursive(0),
            definitions: definitions(Tree::Compact(Box::new(Tree::Recursive(0)))),
        };
        let mut charge = Charge::default();
        assert!(same_wire(&left, &Binding::from(&same), &mut charge).unwrap());
        assert!(!same_wire(&left, &Binding::from(&different), &mut charge).unwrap());

        let mut deep = Tree::Primitive(TypeDefPrimitive::U8);
        for _ in 0..=definition::WALK.0 {
            deep = Tree::Option(Box::new(deep));
        }
        let nested = Wire { root: deep, definitions: vec![Tree::Primitive(TypeDefPrimitive::U8)] };
        assert!(matches!(
            same_wire(&nested, &Binding::from(&nested), &mut charge),
            Err(AlignmentError::Nesting)
        ));
    }
}
