//! The two sub-queries of the plan, for the first and the last month of the store sales. Each
//! returns the number of a later month, which every day of the month that is asked for has.
//! The chain reads the smallest of these numbers. `month_and_count_are_right` says that it is
//! a value that the plan allows.

use super::cast_to_whole_number::whole_numbers_of_32_bits;
use super::distinct_rows::find_source_of_distinct_row;
use super::first_value_of_rows::{
    has_whole_numbers, smallest_and_count, smallest_value_can_be_first,
};
use super::lost_rows_of_filters::find_source_of_projected;
use super::plan_parts::{
    first_column, first_value_and_count, is_month_of_year, later_month, later_months,
    later_months_of_days, month_columns,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::number::{ArithmeticOperator, calculate};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The smallest value and the number of rows.
pub open spec fn smallest_value_and_count() -> Seq<AggregateFunction> {
    smallest_and_count(Expression::Column(0))
}

/// The row that the chain has for a sub-query: the smallest of the later months, and how many
/// there are.
pub open spec fn month_and_count(days: Rows, constants: Row, months_later: Value) -> Rows {
    aggregate(
        later_months(days, constants, months_later),
        Seq::<Expression>::empty(),
        smallest_value_and_count(),
    )
}

/// The later months are whole numbers or NULL.
proof fn later_months_are_whole_numbers(days: Rows, constants: Row, months_later: Value)
    requires
        forall|row: Row| #[trigger] days.count(row) > 0 ==> is_null_or::<i32>(row, 3),
        months_later is Integer,
    ensures
        has_whole_numbers(Expression::Column(0), later_months(days, constants, months_later)),
{
    let of_days = later_months_of_days(days, constants, months_later);
    let each_once = aggregate(of_days, first_column(), Seq::<AggregateFunction>::empty());
    let all = later_months(days, constants, months_later);
    let months = project(days, month_columns());
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies evaluate(
        Expression::Column(0),
        row,
    ) is Null || evaluate(Expression::Column(0), row) is Integer by {
        let group = find_source_of_projected(each_once, first_column(), row);
        let later = find_source_of_distinct_row(of_days, first_column(), group);
        let month = find_source_of_projected(
            filter(months, is_month_of_year(constants)),
            later_month(months_later),
            later,
        );
        assert(months.count(month) > 0);
        let day = find_source_of_projected(days, month_columns(), month);
        assert(is_null_or::<i32>(day, 3));
        reveal_with_fuel(evaluate, 2);
        assert(month[2] == day[3]);
        assert(later[0] == calculate(
            month[2],
            ArithmeticOperator::Add,
            months_later,
            whole_numbers_of_32_bits(),
        ));
        assert(group[0] == later[0]);
        assert(row[0] == group[0]);
    }
}

/// The row that the chain has for a sub-query is one of the rows that the plan allows for it.
pub proof fn month_and_count_are_right(days: Rows, constants: Row, months_later: Value)
    requires
        forall|row: Row| #[trigger] days.count(row) > 0 ==> is_null_or::<i32>(row, 3),
        months_later is Integer,
    ensures
        aggregate_to_any(
            later_months(days, constants, months_later),
            Seq::<Expression>::empty(),
            first_value_and_count(),
        )(month_and_count(days, constants, months_later)),
{
    later_months_are_whole_numbers(days, constants, months_later);
    smallest_value_can_be_first(
        Expression::Column(0),
        later_months(days, constants, months_later),
    );
}

} // verus!
