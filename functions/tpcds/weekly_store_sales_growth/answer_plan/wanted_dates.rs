//! The dates whose week is one of some weeks, and the sales on these dates.

use super::kit_join::{equal_columns, keys_are_compared, one_key_matches, values_match};
use super::kit_join_kinds::keep_rows_with_match;
use super::kit_lost_rows::has_all_but;
use super::kit_rows::sends_exactly;
use super::kit_scan::scan_rows;
use super::lost_rows_of_join::find_pair_of_joined_row;
use super::sale_rows::{
    are_date_rows, date_columns, date_types, has_same_date, is_date_row, is_sale_row, sale_on_day,
    sale_on_day_columns, sales_on_days, same_date_is_the_same_key,
};
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{has_match, semi_join};
use sql_semantics::sql::operator::{evaluate_each, passes_all, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Whether the week of a date is the week after it.
pub open spec fn has_week() -> Seq<Expression> {
    equal_columns(seq![1usize], 3, seq![0usize])
}

/// The dates whose week is one of `weeks`, each of which is a row with a week.
pub open spec fn dates_of_weeks(dates: Rows, weeks: Rows) -> Rows {
    semi_join(dates, weeks, has_week())
}

/// Whether every row has one value, a week.
pub open spec fn are_week_rows(weeks: Rows) -> bool {
    forall|week: Row| #[trigger] weeks.count(week) > 0 ==> week.len() == 1
}

/// Whether the week of a date is none of `weeks`.
pub open spec fn is_in_no_week(weeks: Rows) -> spec_fn(Row) -> bool {
    |date: Row| !has_match(date, weeks, has_week())
}

/// Whether the first value of a row, a week, is none of `weeks`.
pub open spec fn is_of_no_week(weeks: Rows) -> spec_fn(Row) -> bool {
    |row: Row| forall|week: Row| #[trigger] weeks.count(week) > 0 ==> !values_match(row[0], week[0])
}

/// A date and a week match if the week of the date is that week.
pub proof fn week_of_date_is_compared(date: Row, week: Row)
    requires
        date.len() == 3,
        week.len() == 1,
    ensures
        passes_all(has_week(), date + week) == values_match(date[1], week[0]),
{
    keys_are_compared(date, week, seq![1usize], seq![0usize]);
    one_key_matches(date, 1, week, 0);
}

/// The dates of some weeks are all dates but those of other weeks.
pub proof fn dates_of_other_weeks_are_lost(dates: Rows, weeks: Rows)
    ensures
        has_all_but(dates_of_weeks(dates, weeks), dates, is_in_no_week(weeks)),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let kept = dates_of_weeks(dates, weeks);
    assert(kept.subset_of(dates));
    assert forall|date: Row|
        #![trigger dates.count(date)]
        #![trigger is_in_no_week(weeks)(date)]
        dates.count(date) > kept.count(date) implies is_in_no_week(weeks)(date) by {}
}

/// A sale on a date of some weeks is in one of these weeks.
pub proof fn sale_on_date_of_weeks_is_of_a_week(dates: Rows, weeks: Rows, sales: Rows, row: Row)
    requires
        are_date_rows(dates),
        are_week_rows(weeks),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale),
        sales_on_days(dates_of_weeks(dates, weeks), sales).count(row) > 0,
    ensures
        exists|week: Row| #[trigger] weeks.count(week) > 0 && values_match(row[0], week[0]),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let kept = dates_of_weeks(dates, weeks);
    let (date, sale) = find_pair_of_joined_row(
        kept,
        sales,
        has_same_date(),
        sale_on_day_columns(),
        row,
    );
    assert(dates.count(date) > 0);
    assert(has_match(date, weeks, has_week()));
    let week = choose|week: Row| #[trigger]
        weeks.count(week) > 0 && passes_all(has_week(), date + week);
    week_of_date_is_compared(date, week);
    same_date_is_the_same_key(date, sale);
    assert(row == sale_on_day(date, sale));
    assert(row[0] == date[1]);
}

/// Sends the key, the week and the day name of the dates of `table` whose week is one of those
/// that `weeks` sends.
pub fn find_dates_of_weeks(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    weeks: RecordBatchOperatorSpec,
    Ghost(week_rows): Ghost<Rows>,
) -> (dates: RecordBatchOperatorSpec)
    requires
        has_readable_columns(table.column_types(), date_columns()),
        pick_columns(table.column_types(), date_columns()) == date_types(),
        are_date_rows(rows_with_columns(table.rows_by_row_group(), date_columns())),
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
    ensures
        dates.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            dates,
            dates_of_weeks(rows_with_columns(table.rows_by_row_group(), date_columns()), week_rows),
            date_types(),
        ),
{
    let ghost all = rows_with_columns(table.rows_by_row_group(), date_columns());
    let ghost kept = dates_of_weeks(all, week_rows);
    let columns = vec![0, 4, 14];
    assert(columns@ =~= date_columns());
    let scanned = scan_rows(dispatcher, table, columns);
    proof {
        a_scan_is_a_projection(table.rows_by_row_group(), date_columns());
    }
    let types = vec![Type::Int32, Type::Int32, Type::Utf8];
    let week_types = vec![Type::Int32];
    let (keys, keys_of_weeks) = (vec![1], vec![0]);
    let output = vec![0, 1, 2];
    proof {
        broadcast use vstd::multiset::group_multiset_axioms;

        assert(types@ =~= date_types());
        assert(week_types@ =~= seq![Type::Int32]);
        assert(sends_exactly(scanned, all, types@));
        assert(sends_exactly(weeks, week_rows, week_types@));
        assert(keys@ =~= seq![1usize] && keys_of_weeks@ =~= seq![0usize]);
        assert(equal_columns(keys@, types.len() as int, keys_of_weeks@) == has_week());
        assert(pick_columns(types@, output@) =~= date_types());
        let all_columns = read_columns(output@);
        assert(all_columns =~= seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
        ]);
        assert forall|row: Row| #[trigger] kept.count(row) > 0 implies evaluate_each(
            all_columns,
            row,
        ) == row by {
            assert(all.count(row) > 0);
            assert(is_date_row(row));
            assert(evaluate_each(all_columns, row) =~= row);
        }
        all_columns_are_the_row(kept, all_columns);
    }
    keep_rows_with_match(scanned, weeks, (&types, &week_types), (keys, keys_of_weeks), output)
}

} // verus!
