//! Mandatory logical validation across scalar-subquery depth and expression width. Trees and
//! schemas are built before timing. A separate traversal counts native invariant callbacks;
//! the timed validation uses the original tree without counters or extension nodes.
use core::cmp::Ordering;
use core::fmt;
use core::hash::{Hash, Hasher};
use core::sync::atomic::{self, AtomicUsize};
use std::sync::Arc;

use datafusion::common::tree_node::{
    Transformed, TreeNode as _, TreeNodeRecursion, TreeNodeVisitor,
};
use datafusion::common::{DFSchemaRef, Result};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::logical_plan::{Extension, InvariantLevel};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::optimizer::analyzer::Analyzer;
use datafusion::optimizer::optimizer::Optimizer;

#[derive(Debug)]
struct Counted {
    input: LogicalPlan,
    callbacks: Arc<AtomicUsize>,
}

impl PartialEq for Counted {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
    }
}

impl Eq for Counted {}

impl PartialOrd for Counted {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.input.partial_cmp(&other.input)
    }
}

impl Hash for Counted {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
    }
}

impl UserDefinedLogicalNodeCore for Counted {
    fn name(&self) -> &str {
        "Counted"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn check_invariants(&self, _check: InvariantLevel) -> Result<()> {
        let _ = self.callbacks.fetch_add(1, atomic::Ordering::Relaxed);
        Ok(())
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        assert_eq!(exprs, []);
        assert_eq!(inputs.len(), 1);
        Ok(Self { input: inputs.remove(0), callbacks: Arc::clone(&self.callbacks) })
    }
}

#[derive(Default)]
struct Shape {
    nodes: usize,
    depth: usize,
    deepest: usize,
}

impl<'n> TreeNodeVisitor<'n> for Shape {
    type Node = LogicalPlan;

    fn f_down(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            self.depth += 1;
            self.deepest = self.deepest.max(self.depth);
        }
        self.nodes += 1;
        let _ = plan.apply_expressions(|expression| {
            expression.apply(|_| {
                self.nodes += 1;
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
        if matches!(plan, LogicalPlan::Subquery(_)) {
            self.depth -= 1;
        }
        Ok(TreeNodeRecursion::Continue)
    }
}

fn counted(plan: &LogicalPlan, callbacks: &Arc<AtomicUsize>) -> LogicalPlan {
    plan.clone()
        .transform_up_with_subqueries(|plan| {
            if plan.inputs().is_empty() {
                Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                    node: Arc::new(Counted { input: plan, callbacks: Arc::clone(callbacks) }),
                })))
            } else {
                Ok(Transformed::no(plan))
            }
        })
        .unwrap()
        .data
}

pub(crate) fn run() {
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let state = SessionStateBuilder::new().build();
    for depth in [0, 4, 8, 12] {
        for terms in [1, 32, 480] {
            let expression = core::iter::repeat_n("0", terms).collect::<Vec<_>>().join("+");
            let sql =
                format!("{}SELECT {expression}{}", "SELECT (".repeat(depth), ")".repeat(depth));
            let plan = runtime.block_on(state.create_logical_plan(&sql)).unwrap();
            let mut shape = Shape::default();
            let _ = plan.visit_with_subqueries(&mut shape).unwrap();
            assert_eq!(shape.deepest, depth);
            assert_eq!(plan.schema().fields().len(), 1);
            let callbacks = Arc::new(AtomicUsize::new(0));
            let counted = counted(&plan, &callbacks);
            counted.check_invariants(InvariantLevel::Executable).unwrap();
            let callbacks = callbacks.load(atomic::Ordering::Relaxed);
            assert_eq!(callbacks, 2 * ((1_usize << (depth + 1)) - 1));
            let work = shape.nodes * (1_usize << depth);
            println!(
                "validation depth {depth} terms {terms}: {} nodes, {work} weighted occurrences, \
                 {callbacks} callbacks",
                shape.nodes
            );
            let iterations = if depth < 12 { 32 } else { 4 };
            shukuzo_test_utils::bench::bench(
                &format!("validate depth {depth} terms {terms}"),
                iterations,
                || plan.check_invariants(InvariantLevel::Executable).unwrap(),
            );
        }
    }
}

pub(crate) fn budget() {
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let state = SessionStateBuilder::new().build();
    let expression = core::iter::repeat_n("0", 244).collect::<Vec<_>>().join("+");
    let sql = format!("{}SELECT {expression}{}", "SELECT (".repeat(4), ")".repeat(4));
    let plan = runtime.block_on(state.create_logical_plan(&sql)).unwrap();
    let mut shape = Shape::default();
    let _ = plan.visit_with_subqueries(&mut shape).unwrap();
    let work = shape.nodes * (1_usize << shape.deepest);
    let callbacks = Arc::new(AtomicUsize::new(0));
    let counted = counted(&plan, &callbacks);
    counted.check_invariants(InvariantLevel::Executable).unwrap();
    let one = callbacks.swap(0, atomic::Ordering::Relaxed);
    let analyzer = Analyzer::with_rules(Vec::new());
    let optimizer = Optimizer::with_rules(Vec::new());
    let analyzed = analyzer.execute_and_check(counted, state.config_options(), |_, _| {}).unwrap();
    let verified = optimizer.optimize(analyzed, &state, |_, _| {}).unwrap();
    assert_eq!(verified.schema().fields().len(), 1);
    let three = callbacks.load(atomic::Ordering::Relaxed);
    assert_eq!(one, 62);
    assert_eq!(three, 3 * one);
    println!(
        "validation budget: {} nodes, {work} weighted occurrences, \
         {one} callbacks per validation, {three} callbacks across analyzer and optimizer",
        shape.nodes
    );
    shukuzo_test_utils::bench::bench("validate budget one pass", 16, || {
        plan.check_invariants(InvariantLevel::Executable).unwrap();
    });
    shukuzo_test_utils::bench::bench("validate budget analyzer and optimizer", 16, || {
        let analyzed =
            analyzer.execute_and_check(plan.clone(), state.config_options(), |_, _| {}).unwrap();
        optimizer.optimize(analyzed, &state, |_, _| {}).unwrap()
    });
}
