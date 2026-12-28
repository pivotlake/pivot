//! Facts about scans that read whole columns, instead of values at paths.

use crate::pipeline::batch::{has_columns, pick_columns};
use crate::scan::parquet_table::{projected_columns, read_types};
use crate::sql::operator::{evaluate_each, read_columns};
use crate::sql::value::Row;
use dispatch::Projection;
use planner::types::Type;
use vstd::prelude::*;

verus! {

pub proof fn projection_reads_whole_columns(projection: &Projection)
    requires
        projection.extracts.len() == 0,
    ensures
        projected_columns(*projection) == read_columns(projection.column_indices@),
{
    assert(projected_columns(*projection) =~= read_columns(projection.column_indices@));
}

pub proof fn whole_columns_have_their_types(columns: Seq<usize>, types: Seq<Type>)
    ensures
        read_types(read_columns(columns), types) == pick_columns(types, columns),
{
    assert(read_types(read_columns(columns), types) =~= pick_columns(types, columns));
}

pub proof fn whole_columns_are_picked(columns: Seq<usize>, row: Row)
    requires
        has_columns(row, columns),
    ensures
        evaluate_each(read_columns(columns), row) == pick_columns(row, columns),
{
    assert(evaluate_each(read_columns(columns), row) =~= pick_columns(row, columns));
}

} // verus!
