//! The step of a plan that keeps the rows that pass conditions: a `filter`.
//!
//! Conditions that only compare columns with constants are checked in the form that
//! `kit_conditions` has for them. Any other list of conditions is evaluated as the expressions
//! that it is. Both keep the same rows.

use super::kit_conditions::{
    ColumnCondition, all_fit_types, are_columns_of, compile_conditions, condition_views,
};
use super::kit_expression::{ExecExpression, expression_views};
use super::kit_rows::{batches_have_the_types, sends_exactly, sends_filtered};
use super::kit_value::{copy_types, hold_rows, open_columns};
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, RowDelivery, RowSelection, SelectionScratch, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::added_operators::a_filter_sends_passing_rows;
use sql_semantics::facts::row_bags::{
    add_passing_position, are_passing_positions, passing_positions_select_filter, rows_at,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::batch_chain::{BatchOrder, can_send_batch};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::row_filter::{
    can_filter, can_select, is_selection_of, pick_rows, selected_rows,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::scan::parquet_table::has_types;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, passes_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// Whether a row passes all `conditions`.
pub open spec fn passes(conditions: Seq<Expression>) -> spec_fn(Row) -> bool {
    |row: Row| passes_all(conditions, row)
}

/// Whether the selection keeps the rows of `batch` that pass `conditions`, and no others.
spec fn keeps_passing_rows(
    batch: RecordBatch,
    selection: RowSelection,
    scratch: SelectionScratch,
    conditions: Seq<Expression>,
) -> bool {
    &&& is_selection_of(selection, scratch, batch.rows().len())
    &&& pick_rows(batch.rows(), selection, scratch).to_multiset() == batch.rows().to_multiset().filter(
        passes(conditions),
    )
}

/// Whether `select` can be called for every batch whose columns have `types`, and keeps the rows
/// that pass `conditions`.
#[verifier::prophetic]
spec fn selects_passing_rows<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    >,
>(select: F, types: Seq<Type>, conditions: Seq<Expression>) -> bool {
    &&& forall|batch: RecordBatch, allocator: &mut SlabAllocator, scratch: &mut SelectionScratch|
        {
            &&& batch.column_types() == types
            &&& (*scratch).positions.len() == 0
        } ==> #[trigger] select.requires((&batch, allocator, scratch))
    &&& forall|
        batch: RecordBatch,
        allocator: &mut SlabAllocator,
        scratch: &mut SelectionScratch,
        selection: RowSelection,
    | #[trigger]
        select.ensures((&batch, allocator, scratch), Ok(selection)) ==> keeps_passing_rows(
            batch,
            selection,
            *final(scratch),
            conditions,
        )
}

/// Writes the positions of the rows that pass all `conditions` to `scratch`.
fn select_passing_rows(
    batch: &RecordBatch,
    conditions: &Vec<ExecExpression>,
    types: &Vec<Type>,
    scratch: &mut SelectionScratch,
) -> (result: UnaryResult<RowSelection>)
    requires
        batch.column_types() == types@,
        old(scratch).positions.len() == 0,
    ensures
        result matches Ok(selection) ==> keeps_passing_rows(
            *batch,
            selection,
            *final(scratch),
            expression_views(conditions@),
        ),
{
    let ghost rows = batch.rows();
    let ghost views = expression_views(conditions@);
    let columns = open_columns(batch, types)?;
    let row_count = batch.count_rows();
    for row in 0..row_count
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            views == expression_views(conditions@),
            hold_rows(columns@, rows),
            are_passing_positions(scratch.positions@, rows, passes(views), row as int),
    {
        let mut is_kept = true;
        let mut checked: usize = 0;
        while is_kept && checked < conditions.len()
            invariant
                rows == batch.rows(),
                row < rows.len(),
                views == expression_views(conditions@),
                hold_rows(columns@, rows),
                checked <= conditions.len(),
                is_kept ==> forall|i: int|
                    0 <= i < checked ==> #[trigger] evaluate(views[i], rows[row as int])
                        == Value::Boolean(true),
                !is_kept ==> !passes_all(views, rows[row as int]),
            decreases conditions.len() - checked,
        {
            let value = conditions[checked].evaluate(&columns, row, Ghost(rows))?;
            is_kept = value.is_true();
            proof {
                assert(views[checked as int] == conditions[checked as int]@);
                if !is_kept {
                    assert(evaluate(views[checked as int], rows[row as int]) != Value::Boolean(true));
                }
            }
            checked += 1;
        }
        proof {
            assert(is_kept == passes(views)(rows[row as int]));
            add_passing_position(scratch.positions@, rows, passes(views), row);
        }
        if is_kept {
            scratch.positions.push(row);
        }
    }
    proof {
        passing_positions_select_filter(scratch.positions@, rows, passes(views));
        assert(pick_rows(rows, RowSelection::Indices, *scratch) =~= rows_at(
            rows,
            scratch.positions@,
        ));
    }
    Ok(RowSelection::Indices)
}

/// Writes the positions of the rows that pass all `conditions`, which only compare columns with
/// constants, to `scratch`.
fn select_rows_passing_comparisons(
    batch: &RecordBatch,
    conditions: &Vec<ColumnCondition>,
    types: &Vec<Type>,
    scratch: &mut SelectionScratch,
) -> (result: UnaryResult<RowSelection>)
    requires
        batch.column_types() == types@,
        all_fit_types(conditions@, types@),
        old(scratch).positions.len() == 0,
    ensures
        result matches Ok(selection) ==> keeps_passing_rows(
            *batch,
            selection,
            *final(scratch),
            condition_views(conditions@),
        ),
{
    let ghost rows = batch.rows();
    let ghost views = condition_views(conditions@);
    let columns = open_columns(batch, types)?;
    let row_count = batch.count_rows();
    proof {
        batch.values_have_their_types();
        assert forall|row: int| 0 <= row < rows.len() implies has_types(
            #[trigger] rows[row],
            types@,
        ) by {}
        assert(are_columns_of(columns@, types@, rows));
    }
    for row in 0..row_count
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            views == condition_views(conditions@),
            all_fit_types(conditions@, types@),
            are_columns_of(columns@, types@, rows),
            are_passing_positions(scratch.positions@, rows, passes(views), row as int),
    {
        let mut is_kept = true;
        let mut checked: usize = 0;
        while is_kept && checked < conditions.len()
            invariant
                rows == batch.rows(),
                row < rows.len(),
                views == condition_views(conditions@),
                all_fit_types(conditions@, types@),
                are_columns_of(columns@, types@, rows),
                checked <= conditions.len(),
                is_kept ==> forall|i: int|
                    0 <= i < checked ==> #[trigger] evaluate(views[i], rows[row as int])
                        == Value::Boolean(true),
                !is_kept ==> !passes_all(views, rows[row as int]),
            decreases conditions.len() - checked,
        {
            assert(views[checked as int] == conditions[checked as int]@);
            is_kept = conditions[checked].is_true_on(&columns, row, Ghost(rows), Ghost(types@));
            proof {
                if !is_kept {
                    assert(evaluate(views[checked as int], rows[row as int]) != Value::Boolean(true));
                }
            }
            checked += 1;
        }
        proof {
            assert(is_kept == passes(views)(rows[row as int]));
            add_passing_position(scratch.positions@, rows, passes(views), row);
        }
        if is_kept {
            scratch.positions.push(row);
        }
    }
    proof {
        passing_positions_select_filter(scratch.positions@, rows, passes(views));
        assert(pick_rows(rows, RowSelection::Indices, *scratch) =~= rows_at(
            rows,
            scratch.positions@,
        ));
    }
    Ok(RowSelection::Indices)
}

/// Writes the positions of the rows that pass all `conditions` to `scratch`. `comparisons` are
/// the same conditions in the form that is checked without evaluating expressions, if they have
/// it.
fn select_rows_of_batch(
    batch: &RecordBatch,
    conditions: &Vec<ExecExpression>,
    comparisons: &Option<Vec<ColumnCondition>>,
    types: &Vec<Type>,
    scratch: &mut SelectionScratch,
) -> (result: UnaryResult<RowSelection>)
    requires
        batch.column_types() == types@,
        old(scratch).positions.len() == 0,
        comparisons matches Some(comparisons) ==> {
            &&& condition_views(comparisons@) == expression_views(conditions@)
            &&& all_fit_types(comparisons@, types@)
        },
    ensures
        result matches Ok(selection) ==> keeps_passing_rows(
            *batch,
            selection,
            *final(scratch),
            expression_views(conditions@),
        ),
{
    match comparisons {
        Some(comparisons) => select_rows_passing_comparisons(batch, comparisons, types, scratch),
        None => select_passing_rows(batch, conditions, types, scratch),
    }
}

/// `filter(chain, conditions)`: the rows of `chain` for which every condition is true. The
/// columns of `chain` have `types`.
pub fn keep_rows(
    chain: RecordBatchOperatorSpec,
    conditions: Vec<ExecExpression>,
    types: &Vec<Type>,
) -> (kept: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
    ensures
        kept.worker_count() == chain.worker_count(),
        sends_types(kept, types@),
        sends_filtered(kept, chain, expression_views(conditions@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                kept,
                filter(rows, expression_views(conditions@)),
                types@,
            ),
{
    let ghost views = expression_views(conditions@);
    let ghost row_types = types@;
    let ghost no_select = None;
    let comparisons = Arc::new(compile_conditions(&conditions, types));
    let conditions = Arc::new(conditions);
    let types = Arc::new(copy_types(types));
    let builder = move || -> (select: _)
        ensures
            has_type_of(select, no_select),
            selects_passing_rows(select, row_types, views),
        {
            let conditions = conditions.clone();
            let comparisons = comparisons.clone();
            let types = types.clone();
            let select = move |batch: &RecordBatch,
                  _allocator: &mut SlabAllocator,
                  scratch: &mut SelectionScratch| -> (result: UnaryResult<RowSelection>)
                requires
                    batch.column_types() == row_types,
                    scratch.positions.len() == 0,
                ensures
                    result matches Ok(selection) ==> keeps_passing_rows(
                        *batch,
                        selection,
                        *final(scratch),
                        views,
                    ),
                { select_rows_of_batch(batch, &conditions, &comparisons, &types, scratch) };
            assert(has_type_of(select, no_select));
            select
        };
    proof {
        batches_have_the_types(chain, row_types);
        assert(can_filter(chain, builder));
    }
    let kept = chain.filter(builder);
    proof {
        let keep = passes(views);
        assert forall|select, batch: RecordBatch, rows: Seq<Row>|
            {
                &&& #[trigger] builder.ensures((), select)
                &&& can_send_batch(chain, batch)
                &&& #[trigger] can_select(select, batch, rows)
            } implies {
            &&& batch.rows().to_multiset().filter(keep).subset_of(rows.to_multiset())
            &&& rows.to_multiset().subset_of(batch.rows().to_multiset().filter(keep))
        } by {
            selected_rows(select, batch, rows);
        }
        a_filter_sends_passing_rows(kept, chain, (builder, RowDelivery::Coalesced), keep, keep);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] kept.can_send(sent, true) implies exists|
            taken: Seq<Seq<RecordBatch>>,
        | #[trigger]
            chain.can_send(taken, true) && rows_of_workers(sent) == filter(
                rows_of_workers(taken),
                views,
            ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>|
                {
                    let (all, passing) = (rows_of_workers(taken), rows_of_workers(sent));
                    &&& taken.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(taken, true)
                    &&& passing.subset_of(all.filter(keep))
                    &&& all.filter(keep).subset_of(passing)
                };
            let rows = rows_of_workers(taken);
            assert(rows_of_workers(sent) =~= rows.filter(keep));
            assert(rows.filter(keep) =~= filter(rows, views));
            assert(chain.can_send(taken, true) && rows_of_workers(sent) == filter(
                rows_of_workers(taken),
                views,
            ));
        }
        assert forall|rows: Rows| #[trigger] sends_exactly(chain, rows, row_types) implies
            sends_exactly(kept, filter(rows, views), row_types) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                kept.can_send(sent, true) implies rows_of_workers(sent) == filter(rows, views) by {
                let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                    chain.can_send(taken, true) && rows_of_workers(sent) == filter(
                        rows_of_workers(taken),
                        views,
                    );
            }
        }
    }
    kept
}

} // verus!
