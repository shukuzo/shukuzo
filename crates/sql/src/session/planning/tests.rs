use super::{LogicalPlan, Planning, Shape, Statement, StatementControl};
use datafusion::common::Result;
use std::sync::Arc;

impl Planning {
    pub(crate) fn plan(plan: &LogicalPlan) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            admitted: Shape::plan(plan)?,
            statement: Arc::new(StatementControl::default()),
        }))
    }

    pub(crate) fn work(&self) -> usize {
        self.admitted.work()
    }

    pub(crate) fn statement(statement: &Statement) -> Result<Arc<Self>> {
        Self::controlled_statement(statement, Arc::new(StatementControl::default()), None)
            .map(|(control, _)| control)
    }
}
