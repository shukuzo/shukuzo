use std::sync::Arc;

use datafusion::common::Result;
use datafusion::logical_expr::LogicalPlan;

use crate::session::control::StatementControl;
use crate::session::planning::{Planning, Shape};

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
}
