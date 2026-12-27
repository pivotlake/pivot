//! Pivot's own `ORDER BY`, with or without a `LIMIT`, for a chain to use like any other
//! operator.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::column_type::has_order;
#[cfg(verus_only)]
use crate::query::{arrive_in_order, rows_of_workers};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::order::{Answers, SortKey, limit, sort};
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use dispatch::{OrderBy, RecordBatchOperatorSpec};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// A column that rows are sorted by.
#[derive(Clone, Copy)]
pub struct SortColumn {
    pub column: usize,
    pub is_descending: bool,
    /// Whether NULL comes before all other values, in either direction.
    pub has_nulls_first: bool,
}

impl SortColumn {
    pub open spec fn sort_key(self) -> SortKey {
        SortKey {
            expression: Expression::Column(self.column as int),
            is_descending: self.is_descending,
            has_nulls_first: self.has_nulls_first,
        }
    }
}

/// `ORDER BY columns` over what `input` sent by the end.
pub open spec fn sort_all(taken: Seq<Seq<RecordBatch>>, columns: Seq<SortColumn>) -> Answers {
    sort(rows_of_workers(taken), columns.map_values(|column: SortColumn| column.sort_key()))
}

/// Whether pivot can sort rows by `columns` if their columns have `types`.
pub open spec fn can_be_sorted(types: Seq<Type>, columns: Seq<SortColumn>) -> bool {
    &&& columns.len() > 0
    &&& forall|i: int|
        0 <= i < columns.len() ==> (#[trigger] columns[i]).column < types.len()
            && has_order(types[columns[i].column as int])
}

#[verifier::external]
fn list_order(columns: Vec<SortColumn>) -> Vec<OrderBy> {
    let columns = columns.into_iter();
    let columns =
        columns.map(|key| OrderBy::new(key.column, key.is_descending, key.has_nulls_first));
    columns.collect()
}

/// Adds pivot's `ORDER BY columns`. One worker sends all rows, once it has all batches. The
/// rows cannot have a variant, as batches can hold those in different ways.
#[verifier::external_body]
pub fn sort_rows(
    chain: BoxedChain<RecordBatch>,
    columns: Vec<SortColumn>,
) -> (sorted: BoxedChain<RecordBatch>)
    requires
        exists|types: Seq<Type>| #[trigger]
            sends_types(
                chain,
                types) && can_be_sorted(types,
                columns@) && !types.contains(Type::Variant,
            ),
    ensures
        sorted.worker_count() == chain.worker_count(),
        forall|types: Seq<Type>| #[trigger]
            sends_types(chain, types) ==> #[trigger] sends_types(sorted, types),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            sorted.can_send(sent, is_finished) ==> {
                &&& sent.len() == chain.worker_count()
                &&& {
                    ||| !is_finished && rows_of_workers(sent).len() == 0
                    ||| exists|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>, sent_rows: Seq<Row>|
                        {
                            &&& taken.len() == chain.worker_count()
                            &&& #[trigger] chain.can_send(taken, true)
                            &&& sort_all(taken, columns@)(output)
                            &&& #[trigger] sent_rows.is_prefix_of(output)
                            &&& is_finished ==> sent_rows == output
                            &&& #[trigger] arrive_in_order(sent, sent_rows)
                        }
                }
            },
{
    RecordBatchOperatorSpec::from_spec(chain).order_by(list_order(columns)).into_spec()
}

/// Adds pivot's `ORDER BY columns LIMIT row_count OFFSET skipped`, which only keeps the rows
/// that can still be among the first. One worker sends all rows, once it has all batches.
#[verifier::external_body]
pub fn sort_with_limit(
    chain: BoxedChain<RecordBatch>,
    columns: Vec<SortColumn>,
    row_count: usize,
    skipped: usize,
) -> (sorted: BoxedChain<RecordBatch>)
    requires
        exists|types: Seq<Type>| #[trigger]
            sends_types(chain, types) && can_be_sorted(types, columns@),
        row_count + skipped <= usize::MAX,
    ensures
        sorted.worker_count() == chain.worker_count(),
        forall|types: Seq<Type>| #[trigger]
            sends_types(chain, types) ==> #[trigger] sends_types(sorted, types),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            sorted.can_send(sent, is_finished) ==> {
                &&& sent.len() == chain.worker_count()
                &&& {
                    ||| !is_finished && rows_of_workers(sent).len() == 0
                    ||| exists|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                        {
                            &&& taken.len() == chain.worker_count()
                            &&& #[trigger] chain.can_send(taken, true)
                            &&& limit(
                                sort_all(taken, columns@),
                                Value::Integer(row_count as int),
                                Value::Integer(skipped as int),
                            )(output)
                            &&& #[trigger] arrive_in_order(sent, output)
                        }
                }
            },
{
    let order = list_order(columns);
    let batches = RecordBatchOperatorSpec::from_spec(chain);
    batches.order_by_limit_offset(order, row_count, skipped, None).into_spec()
}

} // verus!
