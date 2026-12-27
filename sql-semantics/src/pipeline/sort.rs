//! Pivot's own `ORDER BY`, with or without a `LIMIT`, for a chain to use like any other
//! operator.

use crate::pipeline::batch::Batch;
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::sends_types;
#[cfg(verus_only)]
use crate::pipeline::column_type::ColumnType;
#[cfg(verus_only)]
use crate::query::{arrive_in_order, rows_of_workers};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::order::{Answers, SortKey, limit, sort};
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use dispatch::OrderBy;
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
pub open spec fn sort_all<B: Batch>(taken: Seq<Seq<B>>, columns: Seq<SortColumn>) -> Answers {
    sort(rows_of_workers(taken), columns.map_values(|column: SortColumn| column.sort_key()))
}

/// Whether pivot can sort rows by `columns` if their columns have `types`.
pub open spec fn can_be_sorted(types: Seq<ColumnType>, columns: Seq<SortColumn>) -> bool {
    &&& columns.len() > 0
    &&& forall|i: int|
        0 <= i < columns.len() ==> (#[trigger] columns[i]).column < types.len()
            && !(types[columns[i].column as int] is Other)
}

#[cfg(not(verus_only))]
fn list_order(columns: Vec<SortColumn>) -> Vec<OrderBy> {
    let columns = columns.into_iter();
    let columns =
        columns.map(|key| OrderBy::new(key.column, key.is_descending, key.has_nulls_first));
    columns.collect()
}

impl<B: Batch + Send + 'static> Chain<B> {
    /// Adds pivot's `ORDER BY columns`. One worker sends all rows, once it has all batches. A
    /// column of a type that `ColumnType` does not list cannot be in the rows.
    #[verifier::external_body]
    pub fn sort(self, columns: Vec<SortColumn>) -> (sorted: Chain<B>)
        requires
            exists|types: Seq<ColumnType>| #[trigger]
                sends_types(self, types) && can_be_sorted(types, columns@) && !types.contains(
                    ColumnType::Other,
                ),
        ensures
            sorted.worker_count() == self.worker_count(),
            forall|types: Seq<ColumnType>| #[trigger]
                sends_types(self, types) ==> #[trigger] sends_types(sorted, types),
            forall|sent: Seq<Seq<B>>, is_finished: bool| #[trigger]
                sorted.can_send(sent, is_finished) ==> {
                    &&& sent.len() == self.worker_count()
                    &&& {
                        ||| !is_finished && rows_of_workers(sent).len() == 0
                        ||| exists|taken: Seq<Seq<B>>, output: Seq<Row>, sent_rows: Seq<Row>|
                            {
                                &&& taken.len() == self.worker_count()
                                &&& #[trigger] self.can_send(taken, true)
                                &&& sort_all(taken, columns@)(output)
                                &&& #[trigger] sent_rows.is_prefix_of(output)
                                &&& is_finished ==> sent_rows == output
                                &&& #[trigger] arrive_in_order(sent, sent_rows)
                            }
                    }
                },
    {
        trusted_body!({
            let batches = B::into_dispatch(self).order_by(list_order(columns));
            B::from_dispatch(batches)
        })
    }

    /// Adds pivot's `ORDER BY columns LIMIT row_count OFFSET skipped`, which only keeps the rows
    /// that can still be among the first. One worker sends all rows, once it has all batches.
    #[verifier::external_body]
    pub fn sort_with_limit(
        self,
        columns: Vec<SortColumn>,
        row_count: usize,
        skipped: usize,
    ) -> (sorted: Chain<B>)
        requires
            exists|types: Seq<ColumnType>| #[trigger]
                sends_types(self, types) && can_be_sorted(types, columns@),
            row_count + skipped <= usize::MAX,
        ensures
            sorted.worker_count() == self.worker_count(),
            forall|types: Seq<ColumnType>| #[trigger]
                sends_types(self, types) ==> #[trigger] sends_types(sorted, types),
            forall|sent: Seq<Seq<B>>, is_finished: bool| #[trigger]
                sorted.can_send(sent, is_finished) ==> {
                    &&& sent.len() == self.worker_count()
                    &&& {
                        ||| !is_finished && rows_of_workers(sent).len() == 0
                        ||| exists|taken: Seq<Seq<B>>, output: Seq<Row>|
                            {
                                &&& taken.len() == self.worker_count()
                                &&& #[trigger] self.can_send(taken, true)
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
        trusted_body!({
            let order = list_order(columns);
            let batches = B::into_dispatch(self);
            B::from_dispatch(batches.order_by_limit_offset(order, row_count, skipped, None))
        })
    }
}

} // verus!
