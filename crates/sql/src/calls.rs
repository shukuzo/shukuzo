//! Call and event payloads are records of the fields of one declared arm.
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryBuilder, UInt32Array};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference};
use datafusion::logical_expr::{Expr, Operator};
use either::Either;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::decode::program::{Program, ScannedMember, bytes};
use shukuzo_core::extrinsic::table::CallWalk;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::{FieldMode, Shape};
use shukuzo_core::schema::declaration::{self, Tree, Wire};
use shukuzo_core::ss58;
use shukuzo_store::code;
use shukuzo_store::code::declared::{Definition, Held, Kind, Unread};
use shukuzo_store::import::Direction;

use crate::boundary::Client;
use crate::error::{self, Place as _};
use crate::errors::{Errors, ResolutionPoint};
use crate::predicate::{self, Predicate};
use crate::relation::{self, Admitted, Exact};
use crate::storage;

/// One run of an arm. Its indices can change at the next declaration of the same name.
pub(crate) struct Payload {
    indices: [u8; 2],
    program: Program,
}

impl Payload {
    /// Each slice contains one whole occurrence including the pallet and arm discriminants.
    pub(crate) fn values<'input, I: IntoIterator<Item = (u32, &'input [u8])>>(
        &self,
        rows: I,
        calls: Option<&(&[u8], &[ScannedMember])>,
        errors: &mut Errors,
    ) -> Result<ArrayRef> {
        let rows = rows.into_iter();
        let mut decoder = self.program.decoder(rows.size_hint().0);
        for (block, input) in rows {
            let Some(payload) = input.strip_prefix(&self.indices) else {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} does not start with the declared indices {:?}",
                    self.indices
                )));
            };
            let resolver = Some((block, errors.as_resolver()));
            let (next, rest) = match calls {
                Some((origin, reports)) => decoder.append_call(payload, origin, reports, resolver),
                None => decoder.append_with(payload, resolver),
            }
            .map_err(|failure| error::external("payload")(failure).at(format!("block {block}")))?;
            if !rest.is_empty() {
                return Err(DataFusionError::Execution(format!(
                    "payload at block {block} leaves {} undecoded bytes",
                    rest.len()
                )));
            }
            decoder = next;
        }
        decoder.finish().map_err(error::external("payload"))
    }

    fn compile(
        client: &Client,
        block: u32,
        definition: &Definition,
        selection: &Selection,
    ) -> Result<Self> {
        let arm = payload_arm(definition);
        let tree = Tree::Record(arm.root.fields.clone());
        let (_, loaded) = storage::load_outers(
            client,
            code::state(block),
            &[&tree],
            &arm.definitions,
            "payload",
        )?;
        let binding = Binding {
            tree: &tree,
            definitions: &arm.definitions,
            outer: loaded.each_ref().map(Option::as_ref),
        };
        let program = Program::declared(&binding, selection, &mut Charge::default())
            .map_err(error::external("payload"))?;
        Ok(Self { indices: arm.root.indices, program })
    }
}

/// Maximum distinct `(pallet, variant)` pairs resolved into index prefix lookups.
const MAX_TAGS: usize = 64;
/// Maximum wrapper/recursive dereferences when walking a declaration tree.
const MAX_TREE_STEPS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Selected {
    All,
    /// Sorted unique `[pallet, variant]` tags (`<= MAX_TAGS`) eligible for index lookups.
    Arms(Vec<[u8; 2]>),
    /// Fallback when a `pallet = P` filter has more than `MAX_TAGS` variants in a runtime.
    Broad {
        pallets: Vec<u8>,
        arms: Vec<[u8; 2]>,
    },
    Absent,
}

impl Selected {
    pub(crate) fn matches(&self, value: &[u8]) -> bool {
        match self {
            Self::All => true,
            Self::Arms(tags) => {
                value.first_chunk::<2>().is_some_and(|pair| tags.binary_search(pair).is_ok())
            }
            Self::Broad { pallets, arms } => {
                value.first().is_some_and(|tag| pallets.binary_search(tag).is_ok())
                    || value.first_chunk::<2>().is_some_and(|pair| arms.binary_search(pair).is_ok())
            }
            Self::Absent => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Term {
    Pallet(Arc<str>),
    Arm { pallet: Arc<str>, variant: Arc<str> },
}

const _: () =
    assert!(size_of::<Term>() <= 48, "a pallet or arm term holds at most two shared string slices");

#[derive(Debug, Clone)]
enum Constraint {
    Pallets(BTreeSet<Arc<str>>),
    Variants(BTreeSet<Arc<str>>),
    Terms(BTreeSet<Term>),
}

impl Constraint {
    fn into_terms(self) -> Option<BTreeSet<Term>> {
        match self {
            Self::Pallets(pallets) => Some(pallets.into_iter().map(Term::Pallet).collect()),
            Self::Terms(terms) => Some(terms),
            Self::Variants(_) => None,
        }
    }

    fn and(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Pallets(left), Self::Pallets(right)) => {
                Some(Self::Pallets(left.intersection(&right).cloned().collect()))
            }
            (Self::Variants(left), Self::Variants(right)) => {
                Some(Self::Variants(left.intersection(&right).cloned().collect()))
            }
            (Self::Pallets(pallets), Self::Variants(variants))
            | (Self::Variants(variants), Self::Pallets(pallets)) => {
                and_pallets_variants(&pallets, &variants).map(Self::Terms)
            }
            (Self::Terms(terms), Self::Pallets(pallets))
            | (Self::Pallets(pallets), Self::Terms(terms)) => {
                let kept = terms
                    .into_iter()
                    .filter(|term| match term {
                        Term::Pallet(pallet) | Term::Arm { pallet, variant: _ } => {
                            pallets.contains(pallet)
                        }
                    })
                    .collect();
                Some(Self::Terms(kept))
            }
            (Self::Terms(terms), Self::Variants(variants))
            | (Self::Variants(variants), Self::Terms(terms)) => {
                and_terms_variants(terms, &variants).map(Self::Terms)
            }
            (Self::Terms(left), Self::Terms(right)) => {
                Some(Self::Terms(and_terms_terms(&left, &right)))
            }
        }
    }

    fn or(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Pallets(mut left), Self::Pallets(mut right)) => {
                left.append(&mut right);
                if left.len() > MAX_TAGS { None } else { Some(Self::Pallets(left)) }
            }
            (Self::Variants(mut left), Self::Variants(mut right)) => {
                left.append(&mut right);
                if left.len() > MAX_TAGS { None } else { Some(Self::Variants(left)) }
            }
            (left, right) => {
                let mut terms = left.into_terms()?;
                terms.extend(right.into_terms()?);
                if terms.len() > MAX_TAGS { None } else { Some(Self::Terms(terms)) }
            }
        }
    }

    fn satisfied_by(&self, term: &Term) -> bool {
        match (self, term) {
            (Self::Pallets(pallets), Term::Pallet(pallet) | Term::Arm { pallet, variant: _ }) => {
                pallets.contains(pallet)
            }
            (Self::Variants(variants), Term::Arm { pallet: _, variant }) => {
                variants.contains(variant)
            }
            (Self::Variants(_), Term::Pallet(_)) => false,
            (Self::Terms(allowed), Term::Pallet(_)) => allowed.contains(term),
            (Self::Terms(allowed), Term::Arm { pallet, variant: _ }) => {
                allowed.contains(term) || allowed.contains(&Term::Pallet(Arc::clone(pallet)))
            }
        }
    }
}

fn and_pallets_variants(
    pallets: &BTreeSet<Arc<str>>,
    variants: &BTreeSet<Arc<str>>,
) -> Option<BTreeSet<Term>> {
    if pallets.len().saturating_mul(variants.len()) > MAX_TAGS {
        return None;
    }
    let mut terms = BTreeSet::new();
    for pallet in pallets {
        for variant in variants {
            let _ = terms
                .insert(Term::Arm { pallet: Arc::clone(pallet), variant: Arc::clone(variant) });
        }
    }
    Some(terms)
}

fn and_terms_variants(
    terms: BTreeSet<Term>,
    variants: &BTreeSet<Arc<str>>,
) -> Option<BTreeSet<Term>> {
    let mut combined = BTreeSet::new();
    for term in terms {
        match term {
            Term::Arm { pallet, variant } => {
                if variants.contains(&variant) {
                    let _ = combined.insert(Term::Arm { pallet, variant });
                }
            }
            Term::Pallet(pallet) => {
                if combined.len().saturating_add(variants.len()) > MAX_TAGS {
                    return None;
                }
                for variant in variants {
                    let _ = combined.insert(Term::Arm {
                        pallet: Arc::clone(&pallet),
                        variant: Arc::clone(variant),
                    });
                }
            }
        }
    }
    Some(combined)
}

fn and_terms_terms(left: &BTreeSet<Term>, right: &BTreeSet<Term>) -> BTreeSet<Term> {
    let mut combined = BTreeSet::new();
    for term in left {
        match term {
            Term::Pallet(_) if right.contains(term) => {
                let _ = combined.insert(term.clone());
            }
            Term::Pallet(pallet) => insert_pallet_arms(right, pallet, &mut combined),
            Term::Arm { pallet, variant: _ }
                if right.contains(term) || right.contains(&Term::Pallet(Arc::clone(pallet))) =>
            {
                let _ = combined.insert(term.clone());
            }
            Term::Arm { pallet: _, variant: _ } => {}
        }
    }
    combined
}

fn insert_pallet_arms(right: &BTreeSet<Term>, pallet: &Arc<str>, combined: &mut BTreeSet<Term>) {
    for candidate in right {
        if let Term::Arm { pallet: candidate_pallet, variant: _ } = candidate
            && candidate_pallet == pallet
        {
            let _ = combined.insert(candidate.clone());
        }
    }
}

/// Pallet and variant constraints extracted from filters on a general calls or events scan.
#[derive(Debug, Clone)]
pub(crate) struct Names {
    terms: Vec<Term>,
}

impl Names {
    pub(crate) fn parse<'filter, I: Iterator<Item = &'filter Expr>>(filters: I) -> Option<Self> {
        let mut combined: Option<Constraint> = None;
        for filter in filters {
            let Some((constraint, _)) = parse_constraint(filter) else { continue };
            combined = match combined {
                None => Some(constraint),
                Some(current) => match current.clone().and(constraint) {
                    Some(merged) => Some(merged),
                    None => Some(current),
                },
            };
        }
        let terms = combined?.into_terms()?;
        Some(Self { terms: terms.into_iter().collect() })
    }

    /// Whether every term names an exact `(pallet, variant)` arm (bounded to `MAX_TAGS`).
    pub(crate) fn all_arms(&self) -> bool {
        self.terms.iter().all(|term| matches!(term, Term::Arm { pallet: _, variant: _ }))
    }

    pub(crate) fn answers(&self, filter: &Expr) -> bool {
        let Some((constraint, Exact::Yes)) = parse_constraint(filter) else { return false };
        self.terms.iter().all(|term| constraint.satisfied_by(term))
    }

    pub(crate) fn written(&self) -> Expr {
        let terms = self.terms.iter().map(|term| match term {
            Term::Pallet(pallet) => datafusion::logical_expr::col("pallet")
                .eq(datafusion::logical_expr::lit(pallet.as_ref())),
            Term::Arm { pallet, variant } => datafusion::logical_expr::col("pallet")
                .eq(datafusion::logical_expr::lit(pallet.as_ref()))
                .and(
                    datafusion::logical_expr::col("name")
                        .eq(datafusion::logical_expr::lit(variant.as_ref())),
                ),
        });
        match datafusion::logical_expr::utils::disjunction(terms) {
            Some(expr) => expr,
            None => datafusion::logical_expr::lit(false),
        }
    }

    pub(crate) fn select(&self, outer: &Stored) -> Selected {
        if self.terms.is_empty() {
            return Selected::Absent;
        }
        let mut arms = Vec::new();
        let mut broad_pallets = Vec::new();
        let mut broad_arms = Vec::new();
        let mut broad = false;
        for term in &self.terms {
            match term {
                Term::Arm { pallet, variant } => {
                    if let Some(tags) = outer.indices(pallet, variant) {
                        arms.push(tags);
                        broad_arms.push(tags);
                    }
                }
                Term::Pallet(pallet) => {
                    let Some((tag, variants)) = outer.pallet_indices(pallet) else { continue };
                    broad_pallets.push(tag);
                    match variants {
                        Some(list) if !broad => arms.extend(list),
                        Some(_) | None => broad = true,
                    }
                }
            }
        }
        if !broad {
            arms.sort_unstable();
            arms.dedup();
            if arms.len() <= MAX_TAGS {
                return if arms.is_empty() { Selected::Absent } else { Selected::Arms(arms) };
            }
        }
        broad_pallets.sort_unstable();
        broad_pallets.dedup();
        broad_arms.retain(|pair| broad_pallets.binary_search(&pair[0]).is_err());
        broad_arms.sort_unstable();
        broad_arms.dedup();
        if broad_pallets.is_empty() && broad_arms.is_empty() {
            Selected::Absent
        } else {
            Selected::Broad { pallets: broad_pallets, arms: broad_arms }
        }
    }
}

enum ConstraintStep<'expr> {
    Visit(&'expr Expr),
    And,
    Or,
}

fn parse_constraint(filter: &Expr) -> Option<(Constraint, Exact)> {
    let mut stack = vec![ConstraintStep::Visit(filter)];
    let mut values: Vec<Option<(Constraint, Exact)>> = Vec::new();
    // Bound: each pop evaluates one expression node or combines two children.
    while let Some(step) = stack.pop() {
        match step {
            ConstraintStep::Visit(Expr::BinaryExpr(binary)) if binary.op == Operator::And => {
                stack.push(ConstraintStep::And);
                stack.push(ConstraintStep::Visit(&binary.right));
                stack.push(ConstraintStep::Visit(&binary.left));
            }
            ConstraintStep::Visit(Expr::BinaryExpr(binary)) if binary.op == Operator::Or => {
                stack.push(ConstraintStep::Or);
                stack.push(ConstraintStep::Visit(&binary.right));
                stack.push(ConstraintStep::Visit(&binary.left));
            }
            ConstraintStep::Visit(expr) => values.push(leaf_constraint(expr)),
            ConstraintStep::And => {
                let right = values.pop().expect("right pushed before And");
                let left = values.pop().expect("left pushed before And");
                let merged = match (left, right) {
                    (Some((left, le)), Some((right, re))) => match left.clone().and(right) {
                        Some(combined) => Some((combined, le.max(re))),
                        None => Some((left, Exact::Hull)),
                    },
                    (Some((side, _)), None) | (None, Some((side, _))) => Some((side, Exact::Hull)),
                    (None, None) => None,
                };
                values.push(merged);
            }
            ConstraintStep::Or => {
                let right = values.pop().expect("right pushed before Or");
                let left = values.pop().expect("left pushed before Or");
                let merged = match (left, right) {
                    (Some((left, le)), Some((right, re))) => {
                        left.or(right).map(|combined| (combined, le.max(re)))
                    }
                    _ => None,
                };
                values.push(merged);
            }
        }
    }
    values.pop().expect("root expression produces one result")
}

fn leaf_constraint(expr: &Expr) -> Option<(Constraint, Exact)> {
    if let Some(pallet) = equality(expr, "pallet") {
        return Some((Constraint::Pallets(BTreeSet::from([Arc::from(pallet)])), Exact::Yes));
    }
    if let Some(variant) = equality(expr, "name") {
        return Some((Constraint::Variants(BTreeSet::from([Arc::from(variant)])), Exact::Yes));
    }
    if let Expr::InList(list) = expr
        && !list.negated
        && !list.list.is_empty()
        && list.list.len() <= MAX_TAGS
    {
        let column = if relation::column(&list.expr, "pallet") {
            true
        } else if relation::column(&list.expr, "name") {
            false
        } else {
            return None;
        };
        let mut names = BTreeSet::new();
        for item in &list.list {
            let Expr::Literal(value, _) = item else { return None };
            let text = value.try_as_str()??;
            let _ = names.insert(Arc::from(text));
        }
        let constraint =
            if column { Constraint::Pallets(names) } else { Constraint::Variants(names) };
        return Some((constraint, Exact::Yes));
    }
    None
}

fn equality<'filter>(filter: &'filter Expr, column: &str) -> Option<&'filter str> {
    let Expr::BinaryExpr(binary) = filter else { return None };
    let (Operator::Eq, Expr::Literal(value, _)) =
        relation::comparison(binary, |expr| relation::column(expr, column))?
    else {
        return None;
    };
    value.try_as_str()?
}

/// The selected arm of a relation, in the runtime of its FROM item.
#[derive(Debug, Clone)]
pub(crate) struct Arm {
    pub name: TableReference,
    pub at: u32,
}

impl Arm {
    pub(crate) fn payload_field(&self, client: &Client, kind: Kind) -> Result<FieldRef> {
        match self.read(client, kind, self.at)? {
            Held::Typed { declared: Some((definition, _)), retained: _ } => {
                let selection = payload_type(&definition)?
                    .finish(mode(kind))
                    .map_err(error::external("payload"))?;
                Ok(Arc::clone(selection.field()))
            }
            held @ (Held::Unread(_) | Held::Untyped(_)) => {
                Err(self.failure(client, self.at, &held)?)
            }
            Held::Typed { declared: None, retained: _ } => Err(error::declared::absent(
                &self.name,
                self.at,
                None,
                self.rows(client, kind)?
                    .typed(&(0..=self.at))
                    .filter(|(_, _, held)| {
                        matches!(held, Held::Typed { declared: Some(_), retained: _ })
                    })
                    .map(|(_, span, _)| span),
            )),
        }
    }

    fn failure(&self, client: &Client, block: u32, held: &Held) -> Result<DataFusionError> {
        error::declared::failure(client, block, &self.name, "a variant", held.reason())
    }

    fn read(&self, client: &Client, kind: Kind, block: u32) -> Result<Held> {
        let mut rows = client
            .declaration_runs(
                kind,
                String::from(self.name.schema().expect("an arm has a pallet")),
                String::from(self.name.table()),
                block..=block,
            )
            .map_err(|failure| failure.into_error().at("declarations"))?;
        Ok(rows.pop().expect("a point has a declaration outcome").1)
    }

    fn rows(&self, client: &Client, kind: Kind) -> Result<storage::Rows<Held>> {
        storage::Rows::declarations(
            client,
            kind,
            self.name.schema().expect("an arm has a pallet"),
            self.name.table(),
            self.at,
        )
    }
}

fn payload_arm(definition: &Definition) -> &Wire<code::declared::Arm> {
    let (Definition::Call(arm) | Definition::Event(arm)) = definition else {
        unreachable!("only calls and events have a payload")
    };
    arm
}

fn payload_type(definition: &Definition) -> Result<Shape> {
    let tree = Tree::Record(payload_arm(definition).root.fields.clone());
    Shape::bound("value", &tree, &mut Charge::default()).map_err(error::external("payload"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MemberKind {
    Account,
    H160,
    H256,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum IndexedKey {
    Account([u8; ss58::ACCOUNT_BYTES]),
    H160([u8; crate::ss58::H160_BYTES]),
    H256([u8; crate::ss58::H256_BYTES]),
}

impl IndexedKey {
    /// Prefers smaller, more selective indexes (`H160` < `Account` < `H256`) when multiple indexed
    /// columns appear in the same `WHERE` clause.
    const fn rank(self) -> u8 {
        match self {
            Self::H160(_) => 0,
            Self::Account(_) => 1,
            Self::H256(_) => 2,
        }
    }
}

enum TreeCursor<'tree> {
    Tree(&'tree Tree),
    Fields(&'tree [(Option<String>, Tree)]),
}

#[derive(Clone, Copy)]
enum Peel {
    IncludeWrapper,
    KeepWrapper,
}

fn peel<'tree>(mut tree: &'tree Tree, defs: &'tree [Tree], mode: Peel) -> Option<&'tree Tree> {
    // Bound: finite non-cyclic wrapper/named/compact/recursive chain in a validated declaration.
    for _ in 0..=defs.len().saturating_add(MAX_TREE_STEPS) {
        match tree {
            Tree::Named { inner, path: _ } | Tree::Compact(inner) => tree = inner,
            Tree::Wrapper { inner, path: _ } if matches!(mode, Peel::IncludeWrapper) => {
                tree = inner;
            }
            Tree::Recursive(slot) => tree = defs.get(usize::try_from(*slot).ok()?)?,
            Tree::Primitive(_)
            | Tree::Account
            | Tree::ModuleError
            | Tree::Bytes(_)
            | Tree::List { length: _, element: _ }
            | Tree::Record(_)
            | Tree::Enum(_)
            | Tree::Option(_)
            | Tree::Wrapper { path: _, inner: _ }
            | Tree::Bits(_)
            | Tree::OuterCall
            | Tree::OuterEvent => return Some(tree),
        }
    }
    None
}

fn find_field<'tree>(
    fields: &'tree [(Option<String>, Tree)],
    segment: &str,
) -> Option<&'tree Tree> {
    for (position, (name, tree)) in fields.iter().enumerate() {
        let matched = match name {
            Some(label) => label == segment,
            None => {
                segment.strip_prefix('_').and_then(|digits| digits.parse::<usize>().ok())
                    == Some(position)
            }
        };
        if matched {
            return Some(tree);
        }
    }
    None
}

/// Walks the arm's `Tree` directly so full type paths (`primitive_types::H160` / `H256`) stay
/// intact.
fn resolve_field<'tree>(
    arm: &'tree Wire<code::declared::Arm>,
    names: &[&str],
) -> Option<&'tree Tree> {
    let defs = &arm.definitions;
    let mut cursor = TreeCursor::Fields(&arm.root.fields);
    for &segment in names {
        cursor = match cursor {
            TreeCursor::Fields(fields) => TreeCursor::Tree(find_field(fields, segment)?),
            TreeCursor::Tree(tree) => match peel(tree, defs, Peel::IncludeWrapper)? {
                Tree::Record(fields) => TreeCursor::Tree(find_field(fields, segment)?),
                Tree::Enum(arms) => {
                    let matched = arms.iter().find(|variant| variant.name == segment)?;
                    match matched.fields.as_slice() {
                        [] => return None,
                        [(None, single)] => TreeCursor::Tree(single),
                        [_, ..] => TreeCursor::Fields(&matched.fields),
                    }
                }
                Tree::Option(some) if segment == "Some" => TreeCursor::Tree(some),
                Tree::Primitive(_)
                | Tree::Account
                | Tree::ModuleError
                | Tree::Bytes(_)
                | Tree::List { length: _, element: _ }
                | Tree::Option(_)
                | Tree::Compact(_)
                | Tree::Named { path: _, inner: _ }
                | Tree::Wrapper { path: _, inner: _ }
                | Tree::Bits(_)
                | Tree::OuterCall
                | Tree::OuterEvent
                | Tree::Recursive(_) => return None,
            },
        };
    }
    let TreeCursor::Tree(tree) = cursor else { return None };
    Some(tree)
}

fn leaf_kind(tree: &Tree, defs: &[Tree]) -> Option<MemberKind> {
    let mut leaf = peel(tree, defs, Peel::KeepWrapper)?;
    if let Tree::Option(inner) = leaf {
        leaf = peel(inner, defs, Peel::KeepWrapper)?;
    }
    match leaf {
        Tree::Account => Some(MemberKind::Account),
        Tree::Wrapper { path, inner }
            if *path == declaration::h160_path()
                && matches!(
                    inner.body(),
                    Tree::Bytes(Some(len)) if usize::try_from(*len) == Ok(crate::ss58::H160_BYTES)
                ) =>
        {
            Some(MemberKind::H160)
        }
        Tree::Wrapper { path, inner }
            if *path == declaration::h256_path()
                && matches!(
                    inner.body(),
                    Tree::Bytes(Some(len)) if usize::try_from(*len) == Ok(crate::ss58::H256_BYTES)
                ) =>
        {
            Some(MemberKind::H256)
        }
        Tree::Primitive(_)
        | Tree::ModuleError
        | Tree::Bytes(_)
        | Tree::List { length: _, element: _ }
        | Tree::Record(_)
        | Tree::Enum(_)
        | Tree::Option(_)
        | Tree::Compact(_)
        | Tree::Named { path: _, inner: _ }
        | Tree::Wrapper { path: _, inner: _ }
        | Tree::Bits(_)
        | Tree::OuterCall
        | Tree::OuterEvent
        | Tree::Recursive(_) => None,
    }
}

fn indexed_member(arm: &Wire<code::declared::Arm>, names: &[&str]) -> Option<MemberKind> {
    leaf_kind(resolve_field(arm, names)?, &arm.definitions)
}

fn indexed_list_member(arm: &Wire<code::declared::Arm>, names: &[&str]) -> Option<MemberKind> {
    let defs = &arm.definitions;
    let mut field = peel(resolve_field(arm, names)?, defs, Peel::IncludeWrapper)?;
    if let Tree::Option(inner) = field {
        field = peel(inner, defs, Peel::IncludeWrapper)?;
    }
    let Tree::List { length: _, element } = field else { return None };
    leaf_kind(element, defs)
}

fn peel_casts(mut expr: &Expr) -> &Expr {
    // Bound: each pass peels one outer cast.
    while let Expr::Cast(cast) = expr {
        expr = &cast.expr;
    }
    expr
}

enum ComparisonTarget<'expr> {
    Scalar(&'expr Expr),
    Element(&'expr Expr),
}

fn target_of(expr: &Expr) -> ComparisonTarget<'_> {
    if let Expr::ScalarFunction(function) = peel_casts(expr)
        && function.name() == "array_element"
        && let [list, _] = function.args.as_slice()
    {
        return ComparisonTarget::Element(list);
    }
    ComparisonTarget::Scalar(expr)
}

/// The indexed account, H160, or H256 values that `filter` compares a payload column (or element
/// of a list column) with across all aligned runtime definitions in this run.
fn compared(
    filter: &Expr,
    arms: &[&Wire<code::declared::Arm>],
    format: Option<ss58::Format>,
) -> Option<(IndexedMembers, Exact)> {
    let (target, literals) = if let Expr::BinaryExpr(binary) = filter
        && binary.op == Operator::Eq
    {
        let (left, right) = (binary.left.as_ref(), binary.right.as_ref());
        if matches!(peel_casts(left), Expr::Literal(..)) {
            (target_of(right), core::slice::from_ref(left))
        } else {
            (target_of(left), core::slice::from_ref(right))
        }
    } else if let Expr::InList(list) = filter
        && !list.negated
    {
        (target_of(list.expr.as_ref()), list.list.as_slice())
    } else if let Expr::ScalarFunction(function) = filter
        && function.name() == "array_has"
        && let [list, literal] = function.args.as_slice()
    {
        (ComparisonTarget::Element(list), core::slice::from_ref(literal))
    } else {
        return None;
    };
    let (column, list_element) = match target {
        ComparisonTarget::Scalar(column) => (column, false),
        ComparisonTarget::Element(column) => (column, true),
    };
    let (root, names) = relation::member(column)?;
    if root.name != "value" {
        return None;
    }
    let (&first, rest) = arms.split_first()?;
    let resolve = if list_element { indexed_list_member } else { indexed_member };
    let kind = resolve(first, &names)?;
    if !rest.iter().all(|arm| resolve(arm, &names) == Some(kind)) {
        return None;
    }
    let mut members = BTreeSet::new();
    for literal in literals {
        let Expr::Literal(value, _) = peel_casts(literal) else { return None };
        let key = match kind {
            MemberKind::Account => IndexedKey::Account(format?.decode(value.try_as_str()??).ok()?),
            MemberKind::H160 => IndexedKey::H160(crate::ss58::h160_bytes(value).ok()??),
            MemberKind::H256 => IndexedKey::H256(crate::ss58::h256_bytes(value).ok()??),
        };
        let _ = members.insert(key);
    }
    Some((IndexedMembers(members), Exact::Hull))
}

fn mode(kind: Kind) -> FieldMode {
    if kind == Kind::Call { FieldMode::Call } else { FieldMode::Public }
}

/// All runs decode into the declared type of the FROM item.
pub(crate) struct Runs {
    client: Arc<Client>,
    arm: Arm,
    kind: Kind,
    definitions: Vec<Arc<Definition>>,
    aligned: Selection,
    spans: Vec<Span>,
    boundary: Option<Box<Boundary>>,
}

const _: () =
    assert!(size_of::<Span>() <= 32, "an arm span holds its blocks and tags or one shared refusal");

struct Span {
    blocks: RangeInclusive<u32>,
    indices: Result<[u8; 2], Arc<Unread>>,
}

struct Boundary {
    earlier: u32,
    last: u32,
    blocks: RangeInclusive<u32>,
    member: Vec<String>,
    before: String,
    after: String,
}

/// Indexed members of which every row that passes a filter names one.
struct IndexedMembers(BTreeSet<IndexedKey>);

impl IndexedMembers {
    fn rank(&self) -> u8 {
        self.0.iter().map(|key| key.rank()).max().unwrap_or(u8::MAX)
    }
}

impl Admitted for IndexedMembers {
    fn both(self, other: Self) -> Self {
        if (other.0.len(), other.rank()) < (self.0.len(), self.rank()) { other } else { self }
    }

    fn either(mut self, mut other: Self) -> (Self, Exact) {
        self.0.append(&mut other.0);
        (self, Exact::Hull)
    }
}

impl Runs {
    pub(crate) fn open(
        client: &Arc<Client>,
        kind: Kind,
        arm: &Arm,
        blocks: &RangeInclusive<u32>,
    ) -> Result<Self> {
        let range = *blocks.start()..=arm.at;
        let changes = storage::Rows::changes(
            client,
            kind,
            arm.name.schema().expect("an arm has a pallet"),
            arm.name.table(),
            &range,
        )?;
        let Some((_, later, latest)) = changes.typed(&range).next_back() else {
            unreachable!("the selected arm supplied the field")
        };
        let Ok(Some(target)) = latest.definition() else {
            unreachable!("the selected arm supplied the field")
        };
        let format = client.format();
        let aligned =
            payload_type(target)?.finish(mode(kind)).map_err(error::external("payload"))?;
        let mut runs = Self {
            client: Arc::clone(client),
            arm: arm.clone(),
            kind,
            definitions: vec![Arc::clone(target)],
            aligned: aligned.with_ss58(format),
            spans: Vec::new(),
            boundary: None,
        };
        for (_, span, row) in changes.typed(blocks).rev() {
            match row.definition() {
                Ok(Some(definition)) => {
                    runs.include(
                        span,
                        storage::Rows::first_block(row.state()),
                        *later.start().min(blocks.end()),
                        definition,
                        target,
                    )?;
                    if runs.boundary.is_some() {
                        break;
                    }
                }
                Ok(None) => {}
                Err(reason) => {
                    runs.spans.push(Span { blocks: span, indices: Err(Arc::clone(reason)) });
                }
            }
        }
        runs.spans.reverse();
        Ok(runs)
    }

    /// Each declaration and each gap in the arm's history is entered separately.
    pub(crate) fn parts<Emit: FnMut(RangeInclusive<u32>)>(
        &self,
        range: &RangeInclusive<u32>,
        mut emit: Emit,
    ) {
        let mut next = Some(*range.start());
        let first = self.spans.partition_point(|span| span.blocks.end() < range.start());
        for span in
            self.spans.iter().skip(first).take_while(|span| span.blocks.start() <= range.end())
        {
            let part = crate::preparation::overlap(span.blocks.clone(), range)
                .expect("the arm meets this input");
            if let Some(from) = next
                && from < *part.start()
            {
                emit(from..=*part.start() - 1);
            }
            next = part.end().checked_add(1);
            emit(part);
        }
        if let Some(from) = next
            && from <= *range.end()
        {
            emit(from..=*range.end());
        }
    }

    pub(crate) fn skip(&self, block: u32) -> Result<Option<RangeInclusive<u32>>> {
        self.check(block)?;
        if self.indices(block).is_some() {
            return Ok(None);
        }
        let run = error::declared::Rule::Call.resolve(&self.client, block, &self.arm.name)?;
        Ok(Some(run.blocks))
    }

    pub(crate) fn check(&self, block: u32) -> Result<()> {
        if let Some(Span { blocks: _, indices: Err(reason) }) = self.span(block) {
            return Err(self.arm.failure(
                &self.client,
                block,
                &Held::Unread(Arc::clone(reason)),
            )?);
        }
        if let Some(change) = &self.boundary
            && block <= change.last
        {
            if let Some(gap) = storage::Rows::missing(&self.client, &change.blocks)? {
                let rule = if self.kind == Kind::Call {
                    error::declared::Rule::Call
                } else {
                    error::declared::Rule::Events
                };
                let _ = rule.resolve(&self.client, *gap.start(), &self.arm.name)?;
            }
            let earlier = error::declared::run_at(&self.client, change.earlier, "runtime")?;
            let selected = error::declared::run_at(&self.client, self.arm.at, "runtime")?;
            return Err(storage::changed(
                &format!("{}", self.arm.name),
                &change.member,
                Some(&change.blocks),
                change.last + 1,
                (earlier.spec, change.before.clone()),
                (selected.spec, change.after.clone()),
            ));
        }
        Ok(())
    }

    /// The one account, H160, or H256 value that every row passing `filters` names.
    pub(crate) fn indexed(&self, filters: &[Expr]) -> Option<(Entry, ScalarValue)> {
        let format = self.client.format();
        let arms: Vec<_> = self.definitions.iter().map(|def| payload_arm(def)).collect();
        let mut best: Option<IndexedKey> = None;
        for filter in filters {
            let admitted = relation::admitted(filter, |part| compared(part, &arms, format));
            if let Some((IndexedMembers(members), _)) = admitted
                && members.len() == 1
                && let Some(key) = members.into_iter().next()
                && best.is_none_or(|current| key.rank() < current.rank())
            {
                best = Some(key);
            }
        }
        best.map(|key| match key {
            IndexedKey::Account(bytes) => (
                Entry::Index(declaration::account_path()),
                ScalarValue::FixedSizeBinary(crate::ss58::account_len(), Some(Vec::from(bytes))),
            ),
            IndexedKey::H160(bytes) => (
                Entry::Index(declaration::h160_path()),
                ScalarValue::FixedSizeBinary(crate::ss58::h160_len(), Some(Vec::from(bytes))),
            ),
            IndexedKey::H256(bytes) => (
                Entry::Index(declaration::h256_path()),
                ScalarValue::FixedSizeBinary(crate::ss58::h256_len(), Some(Vec::from(bytes))),
            ),
        })
    }

    pub(crate) const fn aligned(&self) -> &Selection {
        &self.aligned
    }

    pub(crate) fn indices(&self, block: u32) -> Option<[u8; 2]> {
        self.span(block)?.indices.as_ref().ok().copied()
    }

    pub(crate) fn payload(&self, block: u32, selection: &Selection) -> Result<Option<Payload>> {
        let held = self.arm.read(&self.client, self.kind, block)?;
        match held {
            Held::Typed { declared: Some((definition, _)), retained: _ } => {
                Payload::compile(&self.client, block, &definition, selection).map(Some)
            }
            Held::Typed { declared: None, retained: _ } => Ok(None),
            Held::Unread(_) | Held::Untyped(_) => unreachable!("the scan entered a readable arm"),
        }
    }

    fn span(&self, block: u32) -> Option<&Span> {
        let index = self.spans.partition_point(|span| *span.blocks.end() < block);
        self.spans.get(index).filter(|span| span.blocks.contains(&block))
    }

    fn include(
        &mut self,
        blocks: RangeInclusive<u32>,
        earlier: u32,
        later: u32,
        definition: &Arc<Definition>,
        target: &Arc<Definition>,
    ) -> Result<()> {
        if !Arc::ptr_eq(definition, target) {
            let source = payload_type(definition)?;
            let destination = payload_type(target)?;
            let difference =
                match source.merge(destination).and_then(|shape| shape.finish(mode(self.kind))) {
                    Ok(merged) if merged.field() == self.aligned.field() => None,
                    Ok(_) => Some(Vec::new()),
                    Err(failure) if failure.is_incompatible() => {
                        Some(storage::member_path(failure, &[]))
                    }
                    Err(failure) => return Err(error::external("payload")(failure)),
                };
            if let Some(member) = difference {
                let from = payload_type(definition)?;
                let to = payload_type(target)?;
                let (before, after) = Shape::describe_pair(&from, &to, &member)
                    .map_err(error::external("payload"))?;
                self.boundary = Some(Box::new(Boundary {
                    earlier,
                    last: *blocks.end(),
                    blocks: *blocks.start()..=later,
                    member,
                    before,
                    after,
                }));
                return Ok(());
            }
        }
        if !self.definitions.iter().any(|existing| Arc::ptr_eq(existing, definition)) {
            self.definitions.push(Arc::clone(definition));
        }
        self.spans.push(Span { blocks, indices: Ok(payload_arm(definition).root.indices) });
        Ok(())
    }
}

fn concatenate(field: &FieldRef, parts: &[ArrayRef]) -> Result<ArrayRef> {
    match parts {
        [] => Ok(arrow::array::new_empty_array(field.data_type())),
        [only] => Ok(Arc::clone(only)),
        _ => {
            let arrays: Vec<_> = parts.iter().map(AsRef::as_ref).collect();
            Ok(arrow::compute::concat(&arrays)?)
        }
    }
}

pub(crate) fn fields(client: &Client, at: u32, arm: Option<&Arm>) -> Result<SchemaRef> {
    let body = storage::envelope_fields(client, at)?;
    let DataType::Struct(members) = body.field_with_name("value")?.data_type() else {
        unreachable!("the envelope is a struct")
    };
    let (_, address) = members.find("address").expect("the envelope has an address");
    let payload = arm.map(|arm| arm.payload_field(client, Kind::Call)).transpose()?;
    Ok(crate::block::time::fields(&schema(Arc::clone(address), payload)))
}

fn schema(address: FieldRef, payload: Option<FieldRef>) -> SchemaRef {
    let mut fields = Vec::from(
        ["block", "extrinsic", "call"]
            .map(|label| Arc::new(Field::new(label, DataType::UInt32, label != "block"))),
    );
    fields.push(address);
    if let Some(value) = payload {
        fields.push(value);
    } else {
        fields.extend(
            ["pallet", "name"].map(|label| Arc::new(Field::new(label, DataType::Utf8, true))),
        );
        fields.push(Arc::new(Field::new("encoded", DataType::Binary, true)));
    }
    Arc::new(Schema::new(fields))
}

#[derive(Clone)]
pub(crate) enum Read {
    All,
    Arm(Arc<Runs>),
}

impl Read {
    pub(crate) fn fields(&self, address: FieldRef) -> SchemaRef {
        let payload = match self {
            Self::All => None,
            Self::Arm(runs) => Some(Arc::clone(runs.aligned.field())),
        };
        schema(address, payload)
    }
}

pub(crate) struct Source {
    call: Stored,
    walk: CallWalk,
    programs: Programs,
}

struct Programs {
    selected: Selected,
    payload: Option<(Payload, Errors)>,
    predicate: Option<Arc<Predicate>>,
    condition: Option<(Payload, Errors)>,
}

impl Source {
    pub(crate) fn open(
        read: &Read,
        name: Option<&Names>,
        outer: (&Stored, Option<&Stored>),
        block: u32,
        output: &(&Fields, Option<&[Vec<usize>]>),
        predicate: Option<&Arc<Predicate>>,
    ) -> Result<Self> {
        let (call, event) = outer;
        let mut condition = None;
        let mut selected = Selected::All;
        let mut payload = None;
        if let Read::Arm(runs) = read {
            selected = Selected::Arms(vec![
                runs.indices(block).expect("each input selects a declared call"),
            ]);
            if let Some(predicate) = predicate
                && predicate.schema.fields().find("value").is_some()
            {
                condition = Some(Self::compile(runs, block, predicate.paths.as_deref())?);
            }
            if output.0.find("value").is_some() {
                payload = Some(Self::compile(runs, block, output.1)?);
            }
        } else if let Some(name) = name {
            selected = name.select(call);
        }
        let source =
            Binding { tree: &Tree::OuterCall, definitions: &[], outer: [Some(call), event] };
        let walk = CallWalk::try_new(&source).map_err(error::external("calls"))?;
        let programs = Programs { selected, payload, predicate: predicate.cloned(), condition };
        Ok(Self { call: call.clone(), walk, programs })
    }

    pub(crate) fn wire(fields: &Fields) -> Fields {
        let encoded = Field::new("encoded", DataType::Binary, true);
        let call = Field::new("call", DataType::Struct(Fields::from(vec![encoded])), true);
        let mut wire = vec![Arc::new(call)];
        if let Some((_, address)) = fields.find("address") {
            wire.push(Arc::clone(address));
        }
        Fields::from(wire)
    }

    pub(crate) const fn selection(&self) -> &Selected {
        &self.programs.selected
    }

    pub(crate) fn expand<F: FnMut(&Predicate, Expanded) -> Result<arrow::array::RecordBatch>>(
        &mut self,
        blocks: &[u32],
        array: &ArrayRef,
        fields: &Fields,
        fetch: (usize, Direction),
        mut columns: F,
    ) -> Result<Expanded> {
        let (limit, direction) = fetch;
        let call = array.as_struct().column_by_name("call").expect("the envelope projects calls");
        let calls = call
            .as_struct()
            .column_by_name("encoded")
            .expect("a wire call has encoded bytes")
            .as_binary::<i32>();
        let mut result = Expanded::new(fields, Some(self.call.clone()));
        let named = self.programs.predicate.as_ref().is_some_and(|predicate| {
            predicate.schema.fields().find("pallet").is_some()
                || predicate.schema.fields().find("name").is_some()
        });
        let outer = if result.pallets.is_some() || result.names.is_some() || named {
            Some(&self.call)
        } else {
            None
        };
        // reason: the decoder emits one call slot for each body row.
        for (row, (&block, bytes)) in blocks.iter().zip(calls.iter()).enumerate() {
            if result.count == limit {
                break;
            }
            let Some(bytes) = bytes else { continue };
            let start = result.count;
            self.walk
                .rows(bytes, |trailing, members| {
                    if trailing != 0 {
                        return Err(DataFusionError::Execution(format!(
                            "call at block {block} leaves {trailing} undecoded bytes"
                        )));
                    }
                    let input = Members { row, block, outer, direction, reports: (bytes, members) };
                    self.programs.emit(&input, &mut result, limit - start, &mut columns)
                })
                .map_err(|failure| {
                    error::external("calls")(failure).at(format!("block {block}"))
                })??;
            if let Some(parents) = &mut result.parents {
                parents.resize(result.count, u32::try_from(row).expect("a batch fits in u32"));
            }
        }
        Ok(result)
    }

    fn compile(runs: &Runs, block: u32, paths: Option<&[Vec<usize>]>) -> Result<(Payload, Errors)> {
        let projected;
        let selection = if let Some(paths) = paths {
            let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
            projected = runs.aligned.project(&paths).map_err(error::external("calls"))?;
            &projected
        } else {
            &runs.aligned
        };
        let value = runs.payload(block, selection)?.expect("each input selects a declared call");
        let errors = Errors::new(&runs.client, ResolutionPoint::Execution);
        Ok((value, errors))
    }
}

struct Members<'input> {
    row: usize,
    block: u32,
    outer: Option<&'input Stored>,
    direction: Direction,
    reports: (&'input [u8], &'input [ScannedMember]),
}

impl Members<'_> {
    fn value(&self, position: usize) -> &[u8] {
        let range = self.reports.1.get(position).expect("a position in this call").range();
        self.reports.0.get(range.clone()).expect("a report lies inside its call")
    }
}

impl Programs {
    fn emit<F: FnMut(&Predicate, Expanded) -> Result<arrow::array::RecordBatch>>(
        &mut self,
        input: &Members<'_>,
        result: &mut Expanded,
        remaining: usize,
        columns: &mut F,
    ) -> Result<()> {
        let order = 0..input.reports.1.len();
        let order = match input.direction {
            Direction::Forward => Either::Left(order),
            Direction::Reverse => Either::Right(order.rev()),
        };
        let all = self.predicate.is_none() && matches!(self.selected, Selected::All);
        if all && result.encoded.is_none() && input.outer.is_none() {
            let taken = remaining.min(input.reports.1.len());
            result.count += taken;
            if let Some(positions) = &mut result.positions {
                positions.extend(
                    order.take(taken).map(|index| {
                        u32::try_from(index).expect("each call has two discriminants")
                    }),
                );
            }
            return Ok(());
        }
        let matching = order.filter(|&position| self.selected.matches(input.value(position)));
        let mut positions: Vec<_>;
        let selected = if let Some(predicate) = &self.predicate {
            positions = matching.collect();
            if positions.is_empty() {
                return Ok(());
            }
            let mut projected = Expanded::new(predicate.schema.fields(), input.outer.cloned());
            projected.fill(input, positions.iter().copied(), &mut self.condition)?;
            if let Some(parents) = &mut projected.parents {
                parents.resize(
                    positions.len(),
                    u32::try_from(input.row).expect("a batch fits in u32"),
                );
            }
            let batch = columns(predicate, projected)?;
            predicate::retain(&predicate.expression, &batch, &mut positions)?;
            Either::Left(positions.into_iter())
        } else {
            Either::Right(matching)
        };
        result.fill(input, selected.take(remaining), &mut self.payload)
    }
}

pub(crate) struct Expanded {
    count: usize,
    parents: Option<Vec<u32>>,
    positions: Option<Vec<u32>>,
    outer: Option<Stored>,
    pallets: Option<Vec<u32>>,
    names: Option<Vec<u32>>,
    encoded: Option<BinaryBuilder>,
    parts: Vec<ArrayRef>,
}

impl Expanded {
    pub(crate) const fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(crate) fn parents(&self) -> &[u32] {
        self.parents.as_deref().expect("a projected address has parents")
    }

    pub(crate) fn rows(&mut self) -> (usize, Option<UInt32Array>) {
        (self.count, self.parents.take().map(UInt32Array::from))
    }

    pub(crate) fn column(&mut self, field: &FieldRef) -> Result<ArrayRef> {
        Ok(match field.name().as_str() {
            "call" => Arc::new(UInt32Array::from(
                self.positions.take().expect("the scan projects call positions"),
            )),
            "pallet" => {
                let outer = self.outer.as_ref().expect("the scan holds outer call labels");
                let ids = self.pallets.take().expect("the scan projects pallets");
                bytes::outer(outer, ids.iter().copied()).map_err(error::external("calls"))?
            }
            "name" => {
                let outer = self.outer.as_ref().expect("the scan holds outer call labels");
                let ids = self.names.take().expect("the scan projects names");
                bytes::outer(outer, ids.iter().copied()).map_err(error::external("calls"))?
            }
            "encoded" => Arc::new(self.encoded.as_mut().expect("the scan projects bytes").finish()),
            "value" => concatenate(field, &self.parts)?,
            _ => unreachable!("a call member column"),
        })
    }

    fn new(fields: &Fields, outer: Option<Stored>) -> Self {
        let parents = fields.iter().any(|field| {
            matches!(field.name().as_str(), "block" | "timestamp" | "extrinsic" | "address")
        });
        Self {
            count: 0,
            parents: if parents { Some(Vec::new()) } else { None },
            positions: fields.find("call").map(|_| Vec::new()),
            outer,
            pallets: fields.find("pallet").map(|_| Vec::new()),
            names: fields.find("name").map(|_| Vec::new()),
            encoded: fields.find("encoded").map(|_| BinaryBuilder::with_capacity(0, 0)),
            parts: Vec::new(),
        }
    }

    fn fill<I: Iterator<Item = usize>>(
        &mut self,
        input: &Members<'_>,
        positions: I,
        payload: &mut Option<(Payload, Errors)>,
    ) -> Result<()> {
        let mut positions = positions.peekable();
        if positions.peek().is_none() {
            return Ok(());
        }
        if let Some((payload, errors)) = payload {
            let selected = positions.map(|position| self.member(input, position));
            let part = payload.values(selected, Some(&input.reports), errors)?;
            self.parts.push(part);
        } else {
            for position in positions {
                self.position(position);
                self.append(input.outer, input.value(position))?;
            }
        }
        Ok(())
    }

    fn member<'input>(
        &mut self,
        input: &'input Members<'_>,
        position: usize,
    ) -> (u32, &'input [u8]) {
        self.position(position);
        (input.block, input.value(position))
    }

    fn position(&mut self, position: usize) {
        self.count += 1;
        if let Some(positions) = &mut self.positions {
            positions.push(u32::try_from(position).expect("a call has at least two bytes"));
        }
    }

    fn append(&mut self, outer: Option<&Stored>, bytes: &[u8]) -> Result<()> {
        if let Some(encoded) = &mut self.encoded {
            bytes::append(encoded, bytes).map_err(error::external("calls"))?;
        }
        let Some(outer) = outer else { return Ok(()) };
        if self.pallets.is_none() && self.names.is_none() {
            return Ok(());
        }
        let [pallet, name] = outer.header(bytes).map_err(error::external("calls"))?;
        for (column, label) in [(&mut self.pallets, pallet), (&mut self.names, name)] {
            let Some(column) = column else { continue };
            column.push(label.expect("a scanned call has its label"));
        }
        Ok(())
    }
}
