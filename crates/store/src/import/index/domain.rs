use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::Array;
use shukuzo_core::decode::program::Binding;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration, Domain};
use shukuzo_core::schema::declaration::{Fields, Tree, Wire};

use crate::StoreError;
use crate::code::declared::{self, Resolved};
use crate::import::index::{IndexRun, extract};

/// The declarations at one path, in their recorded order.
pub(crate) struct TypeDomain {
    pub(crate) declarations: Vec<Declaration>,
    pub(crate) domain: Domain,
    #[expect(
        dead_code,
        reason = "keeps the compiled declarations and domain charged while this type domain lives"
    )]
    charge: Charge,
}

impl TypeDomain {
    pub(crate) fn new(index: &Resolved, admit: &mut Charge) -> Result<Arc<Self>, StoreError> {
        let mut charge = admit.split(0);
        let candidates = &index.domain().candidates;
        let mut declarations = Vec::new();
        charge.reserve(&mut declarations, candidates.len())?;
        for candidate in candidates {
            let bound = index.bind(&candidate.root, &candidate.definitions)?;
            let declaration = Declaration::bound("member", bound, &mut charge)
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
        let declaration = Declaration::bound("member", Binding::from(&tree), &mut charge)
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

    pub(crate) fn field(&self) -> &arrow::datatypes::FieldRef {
        self.domain.field()
    }

    pub(crate) const fn is_account(&self) -> bool {
        self.domain.is_account()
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
    same_tree(
        &candidate.root,
        &candidate.definitions,
        site.tree,
        site.definitions,
        &mut seen,
        &mut scratch,
    )
}

fn same_fields(
    left: &Fields,
    left_defs: &[Tree],
    right: &Fields,
    right_defs: &[Tree],
    seen: &mut Vec<(*const Tree, *const Tree)>,
    charge: &mut Charge,
) -> Result<bool, AlignmentError> {
    if left.len() != right.len() {
        return Ok(false);
    }
    // reason: `left` and `right` have the same field count, checked above.
    for ((left_name, old), (right_name, new)) in left.iter().zip(right) {
        if left_name != right_name || !same_tree(old, left_defs, new, right_defs, seen, charge)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn same_tree(
    left: &Tree,
    left_defs: &[Tree],
    right: &Tree,
    right_defs: &[Tree],
    seen: &mut Vec<(*const Tree, *const Tree)>,
    charge: &mut Charge,
) -> Result<bool, AlignmentError> {
    let pair = (core::ptr::from_ref(left), core::ptr::from_ref(right));
    if matches!(left, Tree::Recursive(_)) || matches!(right, Tree::Recursive(_)) {
        if seen.contains(&pair) {
            return Ok(true);
        }
        charge.reserve(seen, 1)?;
        seen.push(pair);
        let left = if let Tree::Recursive(slot) = left {
            let Ok(index) = usize::try_from(*slot) else { return Ok(false) };
            let Some(body) = left_defs.get(index) else { return Ok(false) };
            body
        } else {
            left
        };
        let right = if let Tree::Recursive(slot) = right {
            let Ok(index) = usize::try_from(*slot) else { return Ok(false) };
            let Some(body) = right_defs.get(index) else { return Ok(false) };
            body
        } else {
            right
        };
        return same_tree(left, left_defs, right, right_defs, seen, charge);
    }
    match (left, right) {
        (
            Tree::Named { path: left_path, inner: old },
            Tree::Named { path: right_path, inner: new },
        )
        | (
            Tree::Wrapper { path: left_path, inner: old },
            Tree::Wrapper { path: right_path, inner: new },
        ) => {
            Ok(left_path == right_path && same_tree(old, left_defs, new, right_defs, seen, charge)?)
        }
        (
            Tree::List { length: left_len, element: old },
            Tree::List { length: right_len, element: new },
        ) => Ok(left_len == right_len && same_tree(old, left_defs, new, right_defs, seen, charge)?),
        (Tree::Option(old), Tree::Option(new)) | (Tree::Compact(old), Tree::Compact(new)) => {
            same_tree(old, left_defs, new, right_defs, seen, charge)
        }
        (Tree::Record(old), Tree::Record(new)) => {
            same_fields(old, left_defs, new, right_defs, seen, charge)
        }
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
                        left_defs,
                        &right_variant.fields,
                        right_defs,
                        seen,
                        charge,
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

/// Whether the boundary changes the key encoding on both sides of a declaration.
pub(crate) fn cuts(older: Option<&IndexRun>, newer: Option<&IndexRun>) -> bool {
    let (Some(older), Some(newer)) = (older, newer) else { return false };
    let (Ok(older), Ok(newer)) = (&older.domain, &newer.domain) else { return false };
    !older.same_encoding(newer)
}
