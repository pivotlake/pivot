//! What dispatch promises about `unnest`, which sends each row once for every element of a list.
//!
//! The list has a fixed number of elements, and a closure computes them for a whole batch. A
//! proof says with a `can_compute` which columns it can return for one element, and calls
//! `computed_columns` to use what the closure ensures.

#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, ColumnValues};
#[cfg(verus_only)]
use crate::pipeline::batch_chain::{BatchOrder, adds_operator, are_built_by, can_send_batch};
#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, Taken};
#[cfg(verus_only)]
use arrow_array::{ArrayRef, RecordBatch};
#[cfg(verus_only)]
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use vstd::prelude::*;

verus! {

/// Whether `compute` can return `columns` for element `element` of the lists of `batch`.
pub uninterp spec fn can_compute<F>(
    compute: F,
    batch: RecordBatch,
    element: usize,
    columns: Seq<ArrayRef>,
) -> bool;

pub axiom fn computed_columns<F: FnMut(&RecordBatch, usize) -> UnaryResult<Vec<ArrayRef>>>(
    compute: F,
    batch: RecordBatch,
    element: usize,
    columns: Seq<ArrayRef>,
)
    requires
        can_compute(compute, batch, element, columns),
    ensures
        exists|returned: Vec<ArrayRef>| #[trigger]
            compute.ensures((&batch, element), Ok(returned)) && returned@ == columns,
;

/// Whether `extended` has the rows of `batch`, each with its value in `columns` after its own.
pub open spec fn adds_columns(
    extended: RecordBatch,
    batch: RecordBatch,
    columns: Seq<ArrayRef>,
) -> bool {
    &&& forall|i: int|
        0 <= i < columns.len() ==> (#[trigger] columns[i]).values().len() == batch.rows().len()
    &&& extended.rows() == Seq::new(
        batch.rows().len(),
        |row: int|
            batch.rows()[row] + columns.map_values(|column: ArrayRef| column.values()[row]),
    )
    &&& extended.column_types() == batch.column_types() + columns.map_values(
        |column: ArrayRef| column.column_type(),
    )
}

/// Sends each batch once for every element, with the columns that `compute` returns for it.
pub open spec fn sends_elements<F>(
    compute: F,
    element_count: usize,
) -> OperatorDefinition<RecordBatch, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| true,
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            forall|i: int|
                0 <= i < history.len() ==> {
                    let Taken { item, sent } = #[trigger] history[i];
                    &&& sent.len() == element_count || sent.len() < element_count && i
                        == history.len() - 1 && !is_finished
                    &&& forall|element: int|
                        0 <= element < sent.len() ==> has_element(
                            compute,
                            item,
                            element as usize,
                            #[trigger] sent[element],
                        )
                },
    }
}

/// Whether `extended` is `batch` with the columns that `compute` returns for `element`.
pub open spec fn has_element<F>(
    compute: F,
    batch: RecordBatch,
    element: usize,
    extended: RecordBatch,
) -> bool {
    exists|columns: Seq<ArrayRef>| #[trigger]
        can_compute(compute, batch, element, columns) && adds_columns(extended, batch, columns)
}

pub assume_specification<
    F: FnMut(&RecordBatch, usize) -> UnaryResult<Vec<ArrayRef>> + Send + 'static,
    FB: Fn() -> F,
>[ RecordBatchOperatorSpec::unnest::<F, FB> ](
    chain: RecordBatchOperatorSpec,
    element_count: usize,
    builder: FB,
) -> (unnested: RecordBatchOperatorSpec)
    requires
        builder.requires(()),
        forall|compute: F, batch: RecordBatch, element: usize|
            {
                &&& #[trigger] builder.ensures((), compute)
                &&& can_send_batch(chain, batch)
                &&& element < element_count
            } ==> #[trigger] compute.requires((&batch, element)),
    ensures
        unnested.is_in_order() == chain.is_in_order(),
        exists|functions: Seq<F>|
            {
                &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
                &&& adds_operator(
                    unnested,
                    chain,
                    functions.map_values(|compute: F| sends_elements(compute, element_count)),
                )
            },
;

} // verus!
