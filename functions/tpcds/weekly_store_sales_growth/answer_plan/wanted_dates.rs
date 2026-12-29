//! The dates whose week is one of some weeks. If only the sales on these dates are summed up,
//! the sums by week and store are those of the plan, but for the sums of other weeks.

use super::date_bounds::{DateBounds, is_at_least_all, is_at_most_all, is_on_one_of};
use super::date_lookup::are_dates_of;
use super::group_lost_rows::aggregate_has_all_but;
use super::kit_join::{equal_columns, keys_are_compared, one_key_matches, values_match};
use super::kit_join_kinds::keep_rows_with_match;
use super::kit_lost_rows::has_all_but;
use super::kit_rows::sends_exactly;
use super::kit_scan::scan_rows;
use super::lost_rows_of_join::{find_pair_of_joined_row, join_has_all_but};
use super::sale_rows::{
    are_date_rows, by_week_and_store, date_columns, date_types, has_same_date, is_date_row,
    is_sale_row, key_is_week_and_store, more_sales_add_their_days, sale_on_day,
    sale_on_day_columns, sales_on_days, same_date_is_the_same_key, sums_by_day,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::joined_rows::{have_a_match, join, nothing_matches};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::{aggregate, evaluate_group_key};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::{has_match, semi_join};
use sql_semantics::sql::operator::{evaluate_each, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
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
proof fn week_of_date_is_compared(date: Row, week: Row)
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
proof fn dates_of_other_weeks_are_lost(dates: Rows, weeks: Rows)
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

/// The sales on the dates of some weeks, each with the week and the day name of its date, are
/// those of all sales but for the ones in other weeks.
proof fn sales_of_other_weeks_are_lost(dates: Rows, weeks: Rows, sales: Rows)
    requires
        are_date_rows(dates),
        are_week_rows(weeks),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale),
    ensures
        has_all_but(
            sales_on_days(dates_of_weeks(dates, weeks), sales),
            sales_on_days(dates, sales),
            is_of_no_week(weeks),
        ),
{
    let is_lost = is_in_no_week(weeks);
    let is_lost_after = is_of_no_week(weeks);
    dates_of_other_weeks_are_lost(dates, weeks);
    assert forall|date: Row, sale: Row|
        #![trigger dates.count(date), sales.count(sale)]
        dates.count(date) > 0 && is_lost(date) && sales.count(sale) > 0 && passes_all(
            has_same_date(),
            date + sale,
        ) implies is_lost_after(evaluate_each(sale_on_day_columns(), date + sale)) by {
        same_date_is_the_same_key(date, sale);
        let row = sale_on_day(date, sale);
        assert(row[0] == date[1]);
        assert forall|week: Row| #[trigger] weeks.count(week) > 0 implies !values_match(
            row[0],
            week[0],
        ) by {
            week_of_date_is_compared(date, week);
        }
    }
    join_has_all_but(
        dates_of_weeks(dates, weeks),
        dates,
        sales,
        has_same_date(),
        sale_on_day_columns(),
        is_lost,
        is_lost_after,
    );
}

/// A sale on a date of some weeks is in one of these weeks.
proof fn sale_on_date_of_weeks_is_of_a_week(dates: Rows, weeks: Rows, sales: Rows, row: Row)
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

/// The sums by week and store of the sales on the dates of some weeks are the sums of all
/// sales, but for the sums of other weeks.
pub proof fn sums_of_other_weeks_are_lost(dates: Rows, weeks: Rows, sales: Rows, days: Seq<Value>)
    requires
        are_date_rows(dates),
        are_week_rows(weeks),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale),
    ensures
        has_all_but(
            aggregate(
                sales_on_days(dates_of_weeks(dates, weeks), sales),
                by_week_and_store(),
                sums_by_day(days),
            ),
            aggregate(sales_on_days(dates, sales), by_week_and_store(), sums_by_day(days)),
            is_of_no_week(weeks),
        ),
{
    let kept = sales_on_days(dates_of_weeks(dates, weeks), sales);
    let all = sales_on_days(dates, sales);
    let groups = by_week_and_store();
    let is_lost = is_of_no_week(weeks);
    sales_of_other_weeks_are_lost(dates, weeks, sales);
    assert forall|row: Row, values: Row| all.count(row) > 0 && is_lost(row) implies #[trigger] is_lost(
        evaluate_group_key(groups, row) + values,
    ) by {
        key_is_week_and_store(row);
        assert((evaluate_group_key(groups, row) + values)[0] == row[0]);
    }
    assert forall|row: Row, values: Row| kept.count(row) > 0 implies !#[trigger] is_lost(
        evaluate_group_key(groups, row) + values,
    ) by {
        key_is_week_and_store(row);
        assert((evaluate_group_key(groups, row) + values)[0] == row[0]);
        sale_on_date_of_weeks_is_of_a_week(dates, weeks, sales, row);
    }
    aggregate_has_all_but(kept, all, groups, sums_by_day(days), is_lost, is_lost);
}

/// Sales that are on none of `dates` add nothing to the sales on these dates: reading only
/// `arrived`, which has every sale on one of them, gives the same.
pub proof fn sales_on_other_dates_add_nothing(dates: Rows, sales: Rows, arrived: Rows)
    requires
        are_date_rows(dates),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale_row(sale),
        arrived.subset_of(sales),
        sales.filter(is_on_one_of(dates, 0)).subset_of(arrived),
    ensures
        sales_on_days(dates, arrived) == sales_on_days(dates, sales),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let others = sales.sub(arrived);
    let conditions = has_same_date();
    assert(sales =~= arrived.add(others));
    more_sales_add_their_days(dates, arrived, others);
    assert(!have_a_match(dates, others, conditions)) by {
        assert forall|date: Row, sale: Row|
            #![trigger dates.count(date), others.count(sale)]
            dates.count(date) > 0 && others.count(sale) > 0 implies !passes_all(
            conditions,
            date + sale,
        ) by {
            assert(sales.count(sale) > arrived.count(sale));
            same_date_is_the_same_key(date, sale);
            if passes_all(conditions, date + sale) {
                assert(is_on_one_of(dates, 0)(sale));
                assert(sales.filter(is_on_one_of(dates, 0)).count(sale) <= arrived.count(sale));
            }
        }
    }
    nothing_matches(dates, others, conditions);
    assert(project(Multiset::<Row>::empty(), sale_on_day_columns()) =~= Multiset::<Row>::empty());
    assert(sales_on_days(dates, others) =~= Multiset::<Row>::empty());
    assert(sales_on_days(dates, arrived).add(Multiset::<Row>::empty()) =~= sales_on_days(
        dates,
        arrived,
    ));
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

/// Whether `range` has a first key that is at most `key` and a last one that is at least it.
spec fn has_between(range: Option<(i32, i32)>, key: int) -> bool {
    match range {
        Some((first, last)) => first <= key <= last,
        None => false,
    }
}

/// Whether `range` is `None` if no date has a key, and else has a first key that none is
/// below and a last one that none is above.
spec fn is_range_of(range: Option<(i32, i32)>, dates: Rows) -> bool {
    forall|date: Row|
        #![trigger dates.count(date)]
        dates.count(date) > 0 && date[0] is Integer ==> has_between(range, date[0]->Integer_0)
}

/// A key that no key of the dates is below, and one that none is above. If no date has a key,
/// the first is above the last, so that no sale is between them.
fn find_key_bounds(batches: &[RecordBatch], Ghost(dates): Ghost<Rows>) -> (bounds: (i32, i32))
    requires
        are_dates_of(batches@, dates),
    ensures
        is_at_most_all(dates)(Value::Integer(bounds.0 as int)),
        is_at_least_all(dates)(Value::Integer(bounds.1 as int)),
{
    broadcast use {
        vstd::multiset::group_multiset_axioms,
        vstd::seq_lib::group_to_multiset_ensures,
    };

    let mut range: Option<(i32, i32)> = None;
    assert(batches@.take(0) =~= Seq::empty());
    for b in 0..batches.len()
        invariant
            are_dates_of(batches@, dates),
            is_range_of(range, rows_of_items(batches@.take(b as int), rows_in())),
    {
        let batch = &batches[b];
        let ghost rows = batch.rows();
        let ghost earlier = rows_of_items(batches@.take(b as int), rows_in());
        proof {
            broadcast use {
                vstd::multiset::group_multiset_axioms,
                vstd::seq_lib::group_to_multiset_ensures,
            };

            assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
            assert(batches@.take(b + 1).last() == batches[b as int]);
            assert(rows.take(0) =~= Seq::empty());
            assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
        }
        let keys = batch.read_column::<i32>(0);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                rows == batch.rows(),
                row_count == rows.len(),
                keys@.len() == rows.len(),
                forall|row: int|
                    0 <= row < rows.len() ==> (#[trigger] rows[row])[0] == value_or_null(keys@[row]),
                is_range_of(range, earlier.add(rows.take(i as int).to_multiset())),
        {
            let ghost row = rows[i as int];
            let ghost seen = earlier.add(rows.take(i as int).to_multiset());
            let ghost range_before = range;
            proof {
                broadcast use {
                    vstd::multiset::group_multiset_axioms,
                    vstd::seq_lib::group_to_multiset_ensures,
                };

                assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
                assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
            }
            if let Some(key) = keys.read(i) {
                range = match range {
                    Some((first, last)) => Some(
                        (
                            if key < first {
                                key
                            } else {
                                first
                            },
                            if key > last {
                                key
                            } else {
                                last
                            },
                        ),
                    ),
                    None => Some((key, key)),
                };
            }
            proof {
                broadcast use vstd::multiset::group_multiset_axioms;

                let more = seen.insert(row);
                assert forall|date: Row|
                    #![trigger more.count(date)]
                    more.count(date) > 0 && date[0] is Integer implies has_between(
                    range,
                    date[0]->Integer_0,
                ) by {
                    if date != row {
                        assert(seen.count(date) > 0);
                        assert(is_range_of(range_before, seen));
                    }
                }
            }
        }
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
        }
    }
    proof {
        assert(batches@.take(batches.len() as int) =~= batches@);
    }
    match range {
        Some(range) => range,
        None => (1, 0),
    }
}

/// Publishes a key that no key of the dates in `batches` is below and one that none is
/// above, so that the scan of the sales can leave out the sales before and after them.
pub fn publish_bounds_of_dates(
    batches: &[RecordBatch],
    bounds: &DateBounds,
    Ghost(dates): Ghost<Rows>,
) -> (result: Result<(), UnaryError>)
    requires
        are_dates_of(batches@, dates),
        bounds.are_of(dates),
{
    let (first, last) = find_key_bounds(batches, Ghost(dates));
    bounds.publish(first, last, Ghost(dates))
}

} // verus!
