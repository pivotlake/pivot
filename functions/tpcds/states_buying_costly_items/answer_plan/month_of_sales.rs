//! The sub-query of the plan: the number of the month that is asked for, which every day of
//! that month has. The chain reads the smallest of these numbers. `month_and_count_are_right`
//! says that it is a value that the plan allows.

use super::distinct_rows::find_source_of_distinct_row;
use super::first_value_of_rows::{
    first_and_count, has_whole_numbers, smallest_and_count, smallest_value_can_be_first,
};
use super::group_lost_rows::find_source_of_projected_row;
use super::plan_parts::{
    first_value_and_count, is_month_of_year, month_columns, months_of_days, months_of_plan,
    only_first, only_third,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The smallest value and the number of rows.
pub open spec fn smallest_value_and_count() -> Seq<AggregateFunction> {
    smallest_and_count(Expression::Column(0))
}

/// The row that the chain has for the sub-query: the smallest of the numbers of the month, and
/// how many there are.
pub open spec fn month_and_count(days: Rows, constants: Row) -> Rows {
    aggregate(
        months_of_plan(days, constants),
        Seq::<Expression>::empty(),
        smallest_value_and_count(),
    )
}

/// The numbers of the month are whole numbers or NULL.
proof fn months_are_whole_numbers(days: Rows, constants: Row)
    requires
        forall|row: Row| #[trigger] days.count(row) > 0 ==> is_null_or::<i32>(row, 3),
    ensures
        has_whole_numbers(Expression::Column(0), months_of_plan(days, constants)),
{
    let of_days = months_of_days(days, constants);
    let each_once = aggregate(of_days, only_first(), Seq::<AggregateFunction>::empty());
    let all = months_of_plan(days, constants);
    let months = project(days, month_columns());
    let in_month = filter(months, is_month_of_year(constants));
    let numbers = project(in_month, only_third());
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies evaluate(
        Expression::Column(0),
        row,
    ) is Null || evaluate(Expression::Column(0), row) is Integer by {
        let group = find_source_of_projected_row(each_once, only_first(), row);
        let number = find_source_of_distinct_row(of_days, only_first(), group);
        let third = find_source_of_projected_row(numbers, only_first(), number);
        let month = find_source_of_projected_row(in_month, only_third(), third);
        assert(months.count(month) > 0);
        let day = find_source_of_projected_row(days, month_columns(), month);
        assert(is_null_or::<i32>(day, 3));
        assert(month[2] == day[3]);
        assert(third[0] == month[2]);
        assert(number[0] == third[0]);
        assert(group[0] == number[0]);
        assert(row[0] == group[0]);
    }
}

/// The row that the chain has for the sub-query is one of the rows that the plan allows for
/// it.
pub proof fn month_and_count_are_right(days: Rows, constants: Row)
    requires
        forall|row: Row| #[trigger] days.count(row) > 0 ==> is_null_or::<i32>(row, 3),
    ensures
        aggregate_to_any(
            months_of_plan(days, constants),
            Seq::<Expression>::empty(),
            first_value_and_count(),
        )(month_and_count(days, constants)),
{
    months_are_whole_numbers(days, constants);
    smallest_value_can_be_first(Expression::Column(0), months_of_plan(days, constants));
    assert(first_value_and_count() =~= first_and_count(Expression::Column(0)));
}

} // verus!
