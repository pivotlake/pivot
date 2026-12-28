//! What dispatch promises about `ORDER BY`, with or without a `LIMIT`.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch_chain::BatchOrder;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::column_type::has_order;
#[cfg(verus_only)]
use crate::pipeline::slots::ValueSlot;
#[cfg(verus_only)]
use crate::query::{arrive_in_order, rows_of_workers};
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::order::{Answers, SortKey, has_value_before, limit, sort};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::OrderBy;
#[cfg(verus_only)]
use dispatch::{BoundarySlot, RecordBatchOperatorSpec};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use std::sync::Arc;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExOrderBy(OrderBy);

/// What `column` sorts rows by. It is always a column of the input.
pub uninterp spec fn sort_key(column: OrderBy) -> SortKey;

pub assume_specification[ OrderBy::new ](
    column_idx: usize,
    descending: bool,
    nulls_first: bool,
) -> (column: OrderBy)
    ensures
        sort_key(column) == (SortKey {
            expression: Expression::Column(column_idx as int),
            is_descending: descending,
            has_nulls_first: nulls_first,
        }),
;

/// `ORDER BY columns` over what `input` sent by the end.
pub open spec fn sort_all(taken: Seq<Seq<RecordBatch>>, columns: Seq<OrderBy>) -> Answers {
    sort(rows_of_workers(taken), columns.map_values(|column: OrderBy| sort_key(column)))
}

/// Whether pivot can sort rows by `columns` if their columns have `types`.
pub open spec fn can_be_sorted(types: Seq<Type>, columns: Seq<OrderBy>) -> bool {
    &&& columns.len() > 0
    &&& forall|i: int|
        0 <= i < columns.len() ==> {
            &&& sort_key(#[trigger] columns[i]).expression matches Expression::Column(column)
            &&& 0 <= column < types.len()
            &&& has_order(types[column])
        }
}

/// Whether `sorted` sends the rows of `chain` in the order of `columns`. One worker sends all
/// rows, once it has all batches.
pub open spec fn sends_sorted(
    sorted: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    columns: Seq<OrderBy>,
) -> bool {
    &&& sorted.worker_count() == chain.worker_count()
    &&& sorted.is_in_order()
    &&& forall|types: Seq<Type>| #[trigger]
        sends_types(chain, types) ==> #[trigger] sends_types(sorted, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        sorted.can_send(sent, is_finished) ==> {
            &&& sent.len() == chain.worker_count()
            &&& {
                ||| !is_finished && rows_of_workers(sent).len() == 0
                ||| exists|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>, sent_rows: Seq<Row>|
                    {
                        &&& taken.len() == chain.worker_count()
                        &&& #[trigger] chain.can_send(taken, true)
                        &&& sort_all(taken, columns)(output)
                        &&& #[trigger] sent_rows.is_prefix_of(output)
                        &&& is_finished ==> sent_rows == output
                        &&& #[trigger] arrive_in_order(sent, sent_rows)
                    }
            }
        }
}

/// The rows cannot have a variant, as batches can hold those in different ways.
/// `order_by_normalizing` can sort them.
pub assume_specification[ RecordBatchOperatorSpec::order_by ](
    chain: RecordBatchOperatorSpec,
    order_by: Vec<OrderBy>,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>| #[trigger]
            sends_types(chain, types) && can_be_sorted(types, order_by@) && !types.contains(
                Type::Variant,
            ),
    ensures
        sends_sorted(sorted, chain, order_by@),
;

/// The same as `order_by`, but it first makes all batches hold a variant in the same way.
pub assume_specification[ RecordBatchOperatorSpec::order_by_normalizing ](
    chain: RecordBatchOperatorSpec,
    order_by: Vec<OrderBy>,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>| #[trigger]
            sends_types(chain, types) && can_be_sorted(types, order_by@),
    ensures
        sends_sorted(sorted, chain, order_by@),
;

/// Whether the first `row_count` of `rows` are among those that `key` does not put after `value`,
/// which one of the rows has. NULL does not count as a value here.
pub open spec fn bounds_first_rows(
    rows: Rows,
    key: SortKey,
    row_count: int,
    value: Value,
) -> bool {
    &&& value != Value::Null
    &&& exists|row: Row| #[trigger] rows.count(row) > 0 && evaluate(key.expression, row) == value
    &&& rows.filter(
        |row: Row|
            {
                let own = evaluate(key.expression, row);
                own == value || has_value_before(key, own, value)
            },
    ).len() >= row_count
}

/// Whether the rule of `slot` allows all values that `ORDER BY columns` with a limit can publish
/// there. Once it has `row_count` rows of `chain`, those are values of the first column that this
/// many rows do not come after.
pub open spec fn can_publish_bound(
    slot: BoundarySlot,
    chain: RecordBatchOperatorSpec,
    types: Seq<Type>,
    columns: Seq<OrderBy>,
    row_count: int,
) -> bool {
    let key = sort_key(columns[0]);
    &&& row_count > 0
    &&& key.expression matches Expression::Column(column) && slot.value_type() == types[column]
    &&& forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool, value: Value|
        #[trigger] chain.can_send(sent, is_finished) && #[trigger] bounds_first_rows(
            rows_of_workers(sent),
            key,
            row_count,
            value,
        ) ==> slot.allows(value)
}

/// Whether `sorted` sends `row_count` rows of `chain`, once `offset` have been left out of the sorted
/// rows. One worker sends them, once it has all batches.
pub open spec fn sends_first_rows(
    sorted: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    order_by: Seq<OrderBy>,
    row_count: usize,
    offset: usize,
) -> bool {
    &&& sorted.worker_count() == chain.worker_count()
    &&& sorted.is_in_order()
    &&& forall|types: Seq<Type>| #[trigger]
        sends_types(chain, types) ==> #[trigger] sends_types(sorted, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        sorted.can_send(sent, is_finished) ==> {
            &&& sent.len() == chain.worker_count()
            &&& {
                ||| !is_finished && rows_of_workers(sent).len() == 0
                ||| exists|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                    {
                        &&& taken.len() == chain.worker_count()
                        &&& #[trigger] chain.can_send(taken, true)
                        &&& limit(
                            sort_all(taken, order_by),
                            Value::Integer(row_count as int),
                            Value::Integer(offset as int),
                        )(output)
                        &&& #[trigger] arrive_in_order(sent, output)
                    }
            }
        }
}

/// It only keeps the rows that can still be among the first. A scan can use what is published in
/// `dynamic_filter`, to leave out row groups.
pub assume_specification[ RecordBatchOperatorSpec::order_by_limit_offset ](
    chain: RecordBatchOperatorSpec,
    order_by: Vec<OrderBy>,
    row_count: usize,
    offset: usize,
    dynamic_filter: Option<Arc<BoundarySlot>>,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>|
            {
                &&& #[trigger] sends_types(chain, types)
                &&& can_be_sorted(types, order_by@)
                &&& dynamic_filter matches Some(slot) ==> can_publish_bound(
                    *slot,
                    chain,
                    types,
                    order_by@,
                    row_count + offset,
                )
            },
        row_count + offset <= usize::MAX,
    ensures
        sends_first_rows(sorted, chain, order_by@, row_count, offset),
;

pub assume_specification[ RecordBatchOperatorSpec::order_by_limit ](
    chain: RecordBatchOperatorSpec,
    order_by: Vec<OrderBy>,
    row_count: usize,
) -> (sorted: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>| #[trigger]
            sends_types(chain, types) && can_be_sorted(types, order_by@),
    ensures
        sends_first_rows(sorted, chain, order_by@, row_count, 0),
;

} // verus!
