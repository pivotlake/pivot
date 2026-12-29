//! The steps of a plan that put rows in an order: a `sort`, and a `limit` of a `sort`.

use super::kit_rows::{sends_exactly, sends_in_order};
use arrow_array::RecordBatch;
use dispatch::{OrderBy, RecordBatchOperatorSpec};
use planner::types::Type;
use sql_semantics::facts::arrivals::no_rows_arrive_in_order;
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::sort::{can_be_sorted, sends_first_rows, sends_sorted, sort_all, sort_key};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_workers};
use sql_semantics::sql::order::{SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The keys of a sort by `columns`, as a plan writes them.
pub open spec fn sort_keys(columns: Seq<OrderBy>) -> Seq<SortKey> {
    columns.map_values(|column: OrderBy| sort_key(column))
}

/// `sort(chain, sort_keys(columns))`. One worker sends all rows.
pub fn sort_rows(
    chain: RecordBatchOperatorSpec,
    columns: Vec<OrderBy>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types),
        can_be_sorted(types, columns@),
        !types.contains(Type::Variant),
    ensures
        sorted.worker_count() == chain.worker_count(),
        sorted.is_in_order(),
        sends_types(sorted, types),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_in_order(
                sorted,
                sort(rows, sort_keys(columns@)),
                types,
            ),
{
    let ghost keys = columns@;
    let sorted = chain.order_by(columns);
    proof {
        assert(sends_sorted(sorted, chain, keys));
        assert forall|rows: Rows| #[trigger] sends_exactly(chain, rows, types) implies
            sends_in_order(sorted, sort(rows, sort_keys(keys)), types) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                sorted.can_send(sent, true) implies is_an_answer(
                sent,
                sort(rows, sort_keys(keys)),
            ) by {
                let (taken, output, sent_rows) = choose|
                    taken: Seq<Seq<RecordBatch>>,
                    output: Seq<Row>,
                    sent_rows: Seq<Row>,
                |
                    {
                        &&& taken.len() == chain.worker_count()
                        &&& #[trigger] chain.can_send(taken, true)
                        &&& sort_all(taken, keys)(output)
                        &&& #[trigger] sent_rows.is_prefix_of(output)
                        &&& sent_rows == output
                        &&& #[trigger] arrive_in_order(sent, sent_rows)
                    };
                assert(sort(rows, sort_keys(keys))(output));
            }
        }
    }
    sorted
}

/// `limit(sort(chain, sort_keys(columns)), row_count, offset)`: of the sorted rows, at most
/// `row_count` after the first `offset`.
pub fn sort_and_limit_rows(
    chain: RecordBatchOperatorSpec,
    columns: Vec<OrderBy>,
    row_count: usize,
    offset: usize,
    Ghost(types): Ghost<Seq<Type>>,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types),
        can_be_sorted(types, columns@),
        row_count + offset <= usize::MAX,
    ensures
        sorted.worker_count() == chain.worker_count(),
        sorted.is_in_order(),
        sends_types(sorted, types),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_in_order(
                sorted,
                limit(
                    sort(rows, sort_keys(columns@)),
                    Value::Integer(row_count as int),
                    Value::Integer(offset as int),
                ),
                types,
            ),
{
    let ghost keys = columns@;
    let sorted = chain.order_by_limit_offset(columns, row_count, offset, None);
    proof {
        assert(sends_first_rows(sorted, chain, keys, row_count, offset));
        assert forall|rows: Rows| #[trigger] sends_exactly(chain, rows, types) implies
            sends_in_order(
            sorted,
            limit(
                sort(rows, sort_keys(keys)),
                Value::Integer(row_count as int),
                Value::Integer(offset as int),
            ),
            types,
        ) by {
            let answers = limit(
                sort(rows, sort_keys(keys)),
                Value::Integer(row_count as int),
                Value::Integer(offset as int),
            );
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                sorted.can_send(sent, true) implies is_an_answer(sent, answers) by {
                let (taken, output) = choose|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                    {
                        &&& taken.len() == chain.worker_count()
                        &&& #[trigger] chain.can_send(taken, true)
                        &&& limit(
                            sort_all(taken, keys),
                            Value::Integer(row_count as int),
                            Value::Integer(offset as int),
                        )(output)
                        &&& #[trigger] arrive_in_order(sent, output)
                    };
                assert(sort_all(taken, keys) == sort(rows, sort_keys(keys)));
                assert(answers(output));
            }
        }
    }
    sorted
}

} // verus!
