//! `SELECT column FROM rows ORDER BY .. LIMIT .. OFFSET ..`, with an operator of dispatch for each
//! step. The other columns are left out between the sort and the limit.

#[cfg(verus_only)]
use crate::facts::added_operators::{first_arrive_in_order, mapped_rows_stay_in_order};
#[cfg(verus_only)]
use crate::facts::arrivals::{no_rows_arrive_in_order, rows_in_order_are_all_rows};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, pick_columns};
#[cfg(verus_only)]
use crate::pipeline::batch_chain::{adds_operator, are_built_by, can_send_batch};
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::limit::{can_collect, sends_page};
#[cfg(verus_only)]
use crate::pipeline::map::{can_return, returned_result, sends_results};
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::sort::{can_be_sorted, sort_all};
#[cfg(verus_only)]
use crate::query::{arrive_in_order, rows_of_workers};
#[cfg(verus_only)]
use crate::sql::order::take_rows;
#[cfg(verus_only)]
use crate::sql::value::Row;
use arrow_array::RecordBatch;
use dispatch::{OrderBy, RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Whether both are the same. A closure can say with it that it returns `right`.
spec fn is_same<T>(left: T, right: T) -> bool {
    left == right
}

/// Whether `sent` are `row_count` rows with only `column`, after the first `offset` rows of
/// `sorted`.
pub open spec fn is_page(
    sent: Seq<Seq<RecordBatch>>,
    sorted: Seq<Row>,
    column: usize,
    row_count: usize,
    offset: usize,
) -> bool {
    arrive_in_order(
        sent,
        take_rows(sorted, row_count as int, offset as int).map_values(
            |row: Row| pick_columns(row, seq![column]),
        ),
    )
}

/// Needs a `row_count` of at least one.
pub fn show_sorted_page(
    rows: RecordBatchOperatorSpec,
    types: Ghost<Seq<Type>>,
    order_by: Vec<OrderBy>,
    column: usize,
    row_count: usize,
    offset: usize,
) -> (page: RecordBatchOperatorSpec)
    requires
        sends_types(rows, types@),
        !types@.contains(Type::Variant),
        can_be_sorted(types@, order_by@),
        column < types@.len(),
        row_count > 0,
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            page.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>, sorted: Seq<Row>|
                {
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] rows.can_send(taken, true)
                    &&& #[trigger] sort_all(taken, order_by@)(sorted)
                    &&& is_page(sent, sorted, column, row_count, offset)
                },
{
    let ghost pick = |row: Row| pick_columns(row, seq![column]);
    let ghost columns = order_by@;
    let sorted = rows.order_by(order_by);
    let select = move |batch: RecordBatch| -> (result: UnaryResult<RecordBatch>)
        requires
            column < batch.column_types().len(),
        ensures
            result matches Ok(selected) ==> selected.rows() == batch.rows().map_values(pick),
        {
            let columns = [column];
            match batch.project(&columns) {
                Ok(selected) => {
                    assert(columns@ =~= seq![column]);
                    assert(selected.rows() =~= batch.rows().map_values(pick));
                    Ok(selected)
                },
                Err(_) => Err(create_error("a batch does not have the column")),
            }
        };
    let builder = move || -> (copy: _)
        ensures
            is_same(copy, select),
        { select };
    proof {
        assert forall|batch: RecordBatch| #[trigger] can_send_batch(sorted, batch) implies column
            < batch.column_types().len() by {
            assert(sends_types(sorted, types@));
        }
    }
    let selected = sorted.project(builder);
    let page = selected.limit(row_count, offset);
    proof {
        let functions = choose|functions|
            {
                &&& #[trigger] are_built_by(functions, builder, sorted.worker_count())
                &&& adds_operator(
                    selected,
                    sorted,
                    functions.map_values(|function| sends_results(function)),
                )
            };
        assert forall|w: int, batch: RecordBatch, result: RecordBatch|
            0 <= w < functions.len() && can_send_batch(sorted, batch) && #[trigger] can_return(
                functions[w],
                batch,
                result,
            ) implies result.rows() == batch.rows().map_values(pick) by {
            assert(is_same(functions[w], select));
            returned_result(functions[w], batch, result);
        }
        mapped_rows_stay_in_order(selected, sorted, functions, pick);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] page.can_send(sent, true) implies
            exists|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
            {
                &&& taken.len() == rows.worker_count()
                &&& #[trigger] rows.can_send(taken, true)
                &&& #[trigger] sort_all(taken, columns)(output)
                &&& is_page(sent, output, column, row_count, offset)
            } by {
            let (selected_sent, is_all, collected) = choose|
                selected_sent: Seq<Seq<RecordBatch>>,
                is_all: bool,
                collected: Seq<Row>,
            |
                {
                    &&& selected_sent.len() == selected.worker_count()
                    &&& #[trigger] selected.can_send(selected_sent, is_all)
                    &&& #[trigger] can_collect(
                        selected,
                        selected_sent,
                        is_all,
                        row_count + offset,
                        collected,
                    )
                    &&& sends_page(sent, true, take_rows(collected, row_count as int, offset as int))
                };
            let sorted_sent = choose|sorted_sent: Seq<Seq<RecordBatch>>|
                {
                    &&& sorted_sent.len() == sorted.worker_count()
                    &&& #[trigger] sorted.can_send(sorted_sent, is_all)
                    &&& forall|rows: Seq<Row>| #[trigger]
                        arrive_in_order(sorted_sent, rows) ==> first_arrive_in_order(
                            selected_sent,
                            rows.map_values(pick),
                            is_all,
                        )
                };
            if !is_all && rows_of_workers(sorted_sent).len() == 0 {
                no_rows_arrive_in_order(sorted_sent);
                assert(first_arrive_in_order(selected_sent, Seq::empty().map_values(pick), is_all));
                let first = choose|first: Seq<Row>| #[trigger]
                    arrive_in_order(selected_sent, first) && first.is_prefix_of(
                        Seq::<Row>::empty().map_values(pick),
                    );
                assert(collected.is_prefix_of(first));
                assert(false);
            }
            let (taken, output, sent_rows) = choose|
                taken: Seq<Seq<RecordBatch>>,
                output: Seq<Row>,
                sent_rows: Seq<Row>,
            |
                {
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] rows.can_send(taken, true)
                    &&& sort_all(taken, columns)(output)
                    &&& #[trigger] sent_rows.is_prefix_of(output)
                    &&& is_all ==> sent_rows == output
                    &&& #[trigger] arrive_in_order(sorted_sent, sent_rows)
                };
            let first = choose|first: Seq<Row>|
                {
                    &&& #[trigger] arrive_in_order(selected_sent, first)
                    &&& first.is_prefix_of(sent_rows.map_values(pick))
                    &&& is_all ==> first == sent_rows.map_values(pick)
                };
            rows_in_order_are_all_rows(selected_sent, first);
            assert(collected.is_prefix_of(first));
            collected.to_multiset_ensures();
            first.to_multiset_ensures();
            let all = output.map_values(pick);
            assert(collected.is_prefix_of(all));
            assert(collected.len() >= row_count + offset || collected.len() == all.len());
            let selected_page = take_rows(output, row_count as int, offset as int).map_values(pick);
            assert(take_rows(collected, row_count as int, offset as int) =~= selected_page);
            assert(is_page(sent, output, column, row_count, offset));
        }
    }
    page
}

} // verus!
