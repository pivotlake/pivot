//! From the totals of a kind of sale to its year rows, as the plan has them: the kind of sale
//! in front, the check of it, the kind at the end, and the rows that the plan needs. And the
//! year rows of the three kinds together.

use super::conditions::{equals, exceeds, next_year};
use super::kit_compute::compute_rows;
use super::kit_expression::{
    ExecExpression, and, arithmetic, column, compare, constant, expression_views, or,
    read_constant,
};
use super::kit_filter::keep_rows;
use super::kit_pick::pick_columns_of;
use super::kit_rows::sends_exactly;
use super::kit_scalar::ExecNumberType;
use super::kit_union::unite_rows;
use super::kit_value::read_int32_constant;
use super::lost_ids::united_year_rows;
use super::read_totals::total_types;
use super::six_families::{
    catalog_needed, checked_type_of, needed, store_needed, type_of, web_needed, year_rows,
};
use super::year_rows::{
    all_seven_columns, has_type, in_first_year, in_second_year, rows_of_type, type_last_columns,
    typed_columns,
};
use crate::accepts_constant_types;
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryError};
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{filter, project, read_columns, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The types of a year row: the id, the names, the flag, the year, the total and the kind.
pub open spec fn year_row_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Utf8,
    ]
}

/// The first year and the constant `step` added to it.
pub fn add_to_first_year(constants: &RecordBatch, step: usize) -> (year: ExecExpression)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        step < 60,
        constants.column_types()[step as int] == Type::Int32,
    ensures
        year@ == next_year(constants.rows()[0][0], constants.rows()[0][step as int]),
{
    arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, step)),
        ExecNumberType::Integer { smallest: i32::MIN as i128, largest: i32::MAX as i128 },
    )
}

/// The conditions on a year row of the first year: the total is above the constant `floor`,
/// and the kind is the constant `name`.
pub fn check_first_year(constants: &RecordBatch, floor: usize, name: usize) -> (result: Result<
    Vec<ExecExpression>,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        floor < 60 && name < 60,
        constants.column_types()[floor as int] == Type::Float64,
        constants.column_types()[name as int] == Type::Utf8,
    ensures
        result matches Ok(conditions) ==> expression_views(conditions@) == in_first_year(
            constants.rows()[0][0],
            constants.rows()[0][floor as int],
            constants.rows()[0][name as int],
        ),
{
    let conditions = vec![
        compare(column(4), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(5), CompareType::Greater, read_constant(constants, floor, &Type::Float64)?),
        compare(column(6), CompareType::Equal, read_constant(constants, name, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= in_first_year(
        constants.rows()[0][0],
        constants.rows()[0][floor as int],
        constants.rows()[0][name as int],
    ));
    Ok(conditions)
}

/// The conditions on a year row of the second year, which is the first with the constant
/// `step` added: the kind is the constant `name`.
pub fn check_second_year(constants: &RecordBatch, step: usize, name: usize) -> (result: Result<
    Vec<ExecExpression>,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        step < 60 && name < 60,
        constants.column_types()[step as int] == Type::Int32,
        constants.column_types()[name as int] == Type::Utf8,
    ensures
        result matches Ok(conditions) ==> expression_views(conditions@) == in_second_year(
            constants.rows()[0][0],
            constants.rows()[0][step as int],
            constants.rows()[0][name as int],
        ),
{
    let conditions = vec![
        compare(column(4), CompareType::Equal, add_to_first_year(constants, step)),
        compare(column(6), CompareType::Equal, read_constant(constants, name, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= in_second_year(
        constants.rows()[0][0],
        constants.rows()[0][step as int],
        constants.rows()[0][name as int],
    ));
    Ok(conditions)
}

/// Which year rows of the sales in stores the plan needs.
fn want_store_rows(constants: &RecordBatch) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(wanted) ==> wanted@ == store_needed(constants.rows()[0]),
{
    let any = vec![
        and(check_first_year(constants, 4, 5)?),
        and(check_second_year(constants, 6, 7)?),
        and(check_first_year(constants, 8, 9)?),
        and(check_second_year(constants, 10, 11)?),
        and(check_first_year(constants, 12, 13)?),
        and(check_second_year(constants, 14, 15)?),
    ];
    assert(expression_views(any@) =~= store_needed(constants.rows()[0])->Or_0);
    Ok(or(any))
}

/// Which year rows of the sales by catalog the plan needs.
fn want_catalog_rows(constants: &RecordBatch) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(wanted) ==> wanted@ == catalog_needed(constants.rows()[0]),
{
    let any = vec![
        and(check_second_year(constants, 19, 20)?),
        and(check_first_year(constants, 21, 22)?),
        and(check_second_year(constants, 23, 24)?),
        and(check_first_year(constants, 25, 26)?),
        and(check_second_year(constants, 27, 28)?),
    ];
    assert(expression_views(any@) =~= catalog_needed(constants.rows()[0])->Or_0);
    Ok(or(any))
}

/// Which year rows of the sales on the web the plan needs.
fn want_web_rows(constants: &RecordBatch) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(wanted) ==> wanted@ == web_needed(constants.rows()[0]),
{
    let any = vec![
        and(check_second_year(constants, 32, 33)?),
        and(check_first_year(constants, 34, 35)?),
        and(check_second_year(constants, 36, 37)?),
        and(check_first_year(constants, 38, 39)?),
        and(check_second_year(constants, 40, 41)?),
    ];
    assert(expression_views(any@) =~= web_needed(constants.rows()[0])->Or_0);
    Ok(or(any))
}

/// The types of a total with its kind in front.
pub open spec fn typed_total_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
    ]
}

/// The totals that `totals` sends with the kind of sale at the end, of those that pass the
/// plan's check of the kind.
fn put_kind_last(
    constants: &RecordBatch,
    kind: usize,
    totals: RecordBatchOperatorSpec,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        kind < 3,
        sends_exactly(totals, total_rows, total_types()),
    ensures
        result matches Ok(rows) ==> {
            &&& rows.worker_count() == totals.worker_count()
            &&& sends_exactly(
                rows,
                project(
                    filter(
                        project(total_rows, typed_columns(type_of(constants.rows()[0], kind as int))),
                        has_type(checked_type_of(constants.rows()[0], kind as int)),
                    ),
                    type_last_columns(),
                ),
                year_row_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let (name, checked): (usize, usize) = if kind == 0 {
        (2, 3)
    } else if kind == 1 {
        (17, 18)
    } else {
        (30, 31)
    };
    assert(given[name as int] == type_of(given, kind as int));
    assert(given[checked as int] == checked_type_of(given, kind as int));
    let types_of_totals = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
    ];
    assert(types_of_totals@ =~= total_types());
    let outputs = vec![
        read_constant(constants, name, &Type::Utf8)?,
        column(0),
        column(1),
        column(2),
        column(3),
        column(7),
        column(8),
    ];
    assert(expression_views(outputs@) =~= typed_columns(type_of(given, kind as int)));
    let typed_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
    ];
    assert(typed_types@ =~= typed_total_types());
    let named = compute_rows(totals, outputs, &types_of_totals, &typed_types);
    let conditions = vec![
        compare(column(0), CompareType::Equal, read_constant(constants, checked, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= has_type(checked_type_of(given, kind as int)));
    let of_kind = keep_rows(named, conditions, &typed_types);
    let columns = vec![1, 2, 3, 4, 5, 6, 0];
    proof {
        assert(read_columns(columns@) =~= type_last_columns());
        assert(pick_columns(typed_types@, columns@) =~= year_row_types());
    }
    Ok(pick_columns_of(of_kind, columns, Ghost(typed_types@)))
}

/// The year rows of the kind `kind` that the plan needs, of the totals that `totals` sends.
pub fn pick_year_rows(
    constants: &RecordBatch,
    kind: usize,
    totals: RecordBatchOperatorSpec,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        kind < 3,
        sends_exactly(totals, total_rows, total_types()),
    ensures
        result matches Ok(rows) ==> {
            &&& rows.worker_count() == totals.worker_count()
            &&& sends_exactly(
                rows,
                rows_of_type(
                    total_rows,
                    type_of(constants.rows()[0], kind as int),
                    checked_type_of(constants.rows()[0], kind as int),
                    needed(constants.rows()[0], kind as int),
                ),
                year_row_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let reordered = put_kind_last(constants, kind, totals, Ghost(total_rows))?;
    let wanted = if kind == 0 {
        want_store_rows(constants)?
    } else if kind == 1 {
        want_catalog_rows(constants)?
    } else {
        want_web_rows(constants)?
    };
    let year_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Utf8,
    ];
    assert(year_types@ =~= year_row_types());
    let conditions = vec![wanted];
    assert(expression_views(conditions@) =~= seq![needed(given, kind as int)]);
    let kept = keep_rows(reordered, conditions, &year_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= all_seven_columns());
        assert(pick_columns(year_types@, columns@) =~= year_types@);
    }
    let once = pick_columns_of(kept, columns, Ghost(year_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= all_seven_columns());
    }
    Ok(pick_columns_of(once, columns, Ghost(year_types@)))
}

/// The year rows of the three kinds together.
pub fn unite_year_rows(
    store: RecordBatchOperatorSpec,
    catalog: RecordBatchOperatorSpec,
    web: RecordBatchOperatorSpec,
    Ghost(rows): Ghost<Seq<Rows>>,
) -> (all: RecordBatchOperatorSpec)
    requires
        rows.len() == 3,
        catalog.worker_count() == store.worker_count(),
        web.worker_count() == store.worker_count(),
        sends_exactly(store, rows[0], year_row_types()),
        sends_exactly(catalog, rows[1], year_row_types()),
        sends_exactly(web, rows[2], year_row_types()),
    ensures
        all.worker_count() == store.worker_count(),
        sends_exactly(all, united_year_rows(rows[0], rows[1], rows[2]), year_row_types()),
{
    let year_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Utf8,
    ];
    assert(year_types@ =~= year_row_types());
    let two = unite_rows(store, catalog, &year_types);
    let three = unite_rows(two, web, &year_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= all_seven_columns());
        assert(pick_columns(year_types@, columns@) =~= year_types@);
    }
    let once = pick_columns_of(three, columns, Ghost(year_types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= all_seven_columns());
    }
    pick_columns_of(once, columns, Ghost(year_types@))
}

/// The plan's year rows are those of the three kinds together.
pub proof fn year_rows_are_united(totals: Seq<Rows>, constants: Row)
    ensures
        year_rows(totals, constants) == united_year_rows(
            rows_of_type(
                totals[0],
                type_of(constants, 0),
                checked_type_of(constants, 0),
                needed(constants, 0),
            ),
            rows_of_type(
                totals[1],
                type_of(constants, 1),
                checked_type_of(constants, 1),
                needed(constants, 1),
            ),
            rows_of_type(
                totals[2],
                type_of(constants, 2),
                checked_type_of(constants, 2),
                needed(constants, 2),
            ),
        ),
{
}

} // verus!
