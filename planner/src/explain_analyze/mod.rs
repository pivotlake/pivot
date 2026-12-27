//! `EXPLAIN ANALYZE`: run a statement, and return its plan with what each
//! node of the plan did.
//!
//! The plan of `EXPLAIN ANALYZE <statement>` is an
//! [`Explain`](crate::operator::Explain) whose single input is the plan of
//! the statement. Whoever executes plans checks for one with
//! [`Plan::is_explain_analyze`] and takes these steps in place of
//! [`Plan::compile`]:
//!
//! 1. Compile the statement with
//!    [`Plan::compile_explained_statement`], through a dispatcher whose
//!    live-stats subscription hands every message to an
//!    [`ExplainedStatementLiveStats`], and run it to its end, throwing its
//!    rows away.
//! 2. Render the plan from those live stats with
//!    [`Plan::render_explain_analyze`].
//! 3. Return the rendered plan as the result, through
//!    [`Plan::compile_explain_analyze_result`].

mod plan_node_stats;
mod rendering;

use crate::catalog::CatalogTransaction;
use crate::compile::{Error, RuntimeFilterSlots, stamp_output_names};
use crate::{Operator, Plan, PlanNode};
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
pub use plan_node_stats::ExplainedStatementLiveStats;
use plan_node_stats::StatementRunStats;
use std::time::Duration;

impl Plan {
    /// Whether this is the plan of an `EXPLAIN ANALYZE` statement.
    pub fn is_explain_analyze(&self) -> bool {
        matches!(&self.root.operator, Operator::Explain(explain) if explain.analyze)
    }

    /// The plan of the statement this `EXPLAIN ANALYZE` explains.
    fn explained_statement(&self) -> &PlanNode {
        assert!(self.is_explain_analyze());
        &self.root.inputs[0]
    }

    /// Lower the statement this `EXPLAIN ANALYZE` explains, for it to be
    /// run. Its plan nodes are numbered from 0 at the statement's own root,
    /// so a node's id is the line [`render_explain_analyze`](Self::render_explain_analyze)
    /// prints it on. `dispatcher` must have a live-stats subscription that
    /// hands every message to the [`ExplainedStatementLiveStats`] the
    /// rendering reads.
    pub fn compile_explained_statement(
        &self,
        dispatcher: &DataFlowDispatcher,
        transaction: &dyn CatalogTransaction,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let mut slots = RuntimeFilterSlots::default();
        let compiled =
            self.explained_statement()
                .compile(dispatcher, transaction, &mut slots, 0, &[])?;
        // What the caller adds to throw the rows away belongs to no plan node.
        Ok(compiled.for_plan_node(None))
    }

    /// The text this `EXPLAIN ANALYZE` returns: the explained statement's
    /// plan, one node per line as `EXPLAIN` prints it, each node followed by
    /// what it did, and then the statement's times. `live_stats` was handed
    /// every message the statement's run sent, `planning_time` is how long
    /// the statement took to plan, and `execution_time` how long it took to
    /// compile and run.
    pub fn render_explain_analyze(
        &self,
        live_stats: &ExplainedStatementLiveStats,
        planning_time: Duration,
        execution_time: Duration,
    ) -> String {
        let statement = self.explained_statement();
        let run = StatementRunStats::from_live_stats(statement.count_nodes(), live_stats);
        rendering::render_analyzed_plan(statement, &run, planning_time, execution_time)
    }

    /// Lower this `EXPLAIN ANALYZE` into a source of its result:
    /// `rendered_plan`, one row per line.
    pub fn compile_explain_analyze_result(
        &self,
        dispatcher: &DataFlowDispatcher,
        rendered_plan: String,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let Operator::Explain(explain) = &self.root.operator else {
            unreachable!("only an EXPLAIN ANALYZE has a rendered plan to return");
        };
        let compiled = explain.compile(dispatcher, rendered_plan)?;
        Ok(stamp_output_names(compiled, &self.output_names))
    }
}
