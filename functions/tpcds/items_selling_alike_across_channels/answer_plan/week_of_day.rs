//! The sub-query of the plan: the week of the date that is asked for. The chain reads the
//! smallest of the numbers that the days with this date have, which is a value that the plan
//! allows.

use super::first_value_of_rows::{
    first_and_count, has_whole_numbers, smallest_and_count, smallest_value_can_be_first,
};
use super::early_sums::first_column;
use super::group_lost_rows::find_source_of_projected_row;
use super::plan_parts::{
    date_and_week, first_value_and_count, is_asked_date, only_second, read, right_weeks,
    weeks_of_plan,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

pub open spec fn smallest_value_and_count() -> Seq<AggregateFunction> {
    smallest_and_count(read(0))
}

/// The row that the chain has for the sub-query.
pub open spec fn week_and_count(days: Rows, constants: Row) -> Rows {
    aggregate(
        weeks_of_plan(days, constants),
        Seq::<Expression>::empty(),
        smallest_value_and_count(),
    )
}

pub proof fn week_and_count_are_right(days: Rows, constants: Row)
    requires
        forall|row: Row| #[trigger] days.count(row) > 0 ==> is_null_or::<i32>(row, 4),
    ensures
        right_weeks(days, constants)(week_and_count(days, constants)),
{
    let of_date = filter(project(days, date_and_week()), is_asked_date(constants));
    let weeks = project(of_date, only_second());
    let all = weeks_of_plan(days, constants);
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies evaluate(read(0), row) is Null
        || evaluate(read(0), row) is Integer by {
        let week = find_source_of_projected_row(weeks, first_column(), row);
        let dated = find_source_of_projected_row(of_date, only_second(), week);
        assert(project(days, date_and_week()).count(dated) > 0);
        let day = find_source_of_projected_row(days, date_and_week(), dated);
        assert(is_null_or::<i32>(day, 4));
        assert(dated[1] == day[4]);
        assert(week[0] == dated[1]);
        assert(row[0] == week[0]);
    }
    assert(has_whole_numbers(read(0), all));
    smallest_value_can_be_first(read(0), all);
    assert(first_value_and_count() =~= first_and_count(read(0)));
}

} // verus!
