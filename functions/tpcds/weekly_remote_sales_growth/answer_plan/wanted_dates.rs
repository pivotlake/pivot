//! The dates whose week is one of some weeks. If only the sales on these dates are summed up,
//! the sums by week are those of the plan, but for the sums of other weeks.

use super::date_bounds::is_on_one_of;
use super::group_lost_rows::aggregate_has_all_but;
use super::kit_join::{equal_columns, keys_are_compared, one_key_matches, values_match};
use super::kit_join_kinds::keep_rows_with_match;
use super::kit_lost_rows::has_all_but;
use super::kit_rows::sends_exactly;
use super::kit_scan::scan_rows;
use super::lost_rows_of_join::{find_pair_of_joined_row, join_with_lost_has_all_but};
use super::sales_by_day::{
    a_pair_passes, by_week, date_types, has_same_date, is_date_row, is_fact_row, join_sales,
    more_facts, price_week_and_day, sale_of, sums_of_days, week_is_the_group_key,
};
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::joined_rows::{have_a_match, join, nothing_matches};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{Chain, worker_count};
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

/// The columns of the table of dates with the key, the week and the name of the day.
pub open spec fn date_columns() -> Seq<usize> {
    seq![0usize, 4, 14]
}

/// Whether every row is the key, the week and the name of the day of a date.
pub open spec fn are_date_rows(dates: Rows) -> bool {
    forall|date: Row| #[trigger] dates.count(date) > 0 ==> is_date_row(date)
}

/// Whether the week of a sale, its second value, is none of `weeks`.
pub open spec fn is_sale_of_no_week(weeks: Rows) -> spec_fn(Row) -> bool {
    |sale: Row| forall|week: Row| #[trigger] weeks.count(week) > 0 ==> !values_match(sale[1], week[0])
}

/// What a fact and a date with its key become: the sale on that date.
proof fn pair_becomes_the_sale(fact: Row, date: Row)
    requires
        is_fact_row(fact),
        is_date_row(date),
    ensures
        evaluate_each(price_week_and_day(), fact + date) == sale_of(fact, date),
{
    assert(evaluate_each(price_week_and_day(), fact + date) =~= sale_of(fact, date));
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

/// The sales on the dates of some weeks are all sales but for the ones in other weeks.
proof fn sales_of_other_weeks_are_lost(facts: Rows, dates: Rows, weeks: Rows)
    requires
        are_date_rows(dates),
        are_week_rows(weeks),
        forall|fact: Row| #[trigger] facts.count(fact) > 0 ==> is_fact_row(fact),
    ensures
        has_all_but(
            join_sales(facts, dates_of_weeks(dates, weeks)),
            join_sales(facts, dates),
            is_sale_of_no_week(weeks),
        ),
{
    let is_lost = is_in_no_week(weeks);
    let is_lost_after = is_sale_of_no_week(weeks);
    dates_of_other_weeks_are_lost(dates, weeks);
    assert forall|fact: Row, date: Row|
        #![trigger facts.count(fact), dates.count(date)]
        dates.count(date) > 0 && is_lost(date) && facts.count(fact) > 0 && passes_all(
            has_same_date(),
            fact + date,
        ) implies is_lost_after(evaluate_each(price_week_and_day(), fact + date)) by {
        pair_becomes_the_sale(fact, date);
        let sale = sale_of(fact, date);
        assert(sale[1] == date[1]);
        assert forall|week: Row| #[trigger] weeks.count(week) > 0 implies !values_match(
            sale[1],
            week[0],
        ) by {
            week_of_date_is_compared(date, week);
        }
    }
    join_with_lost_has_all_but(
        facts,
        dates_of_weeks(dates, weeks),
        dates,
        has_same_date(),
        price_week_and_day(),
        is_lost,
        is_lost_after,
    );
}

/// A sale on a date of some weeks is in one of these weeks.
proof fn sale_on_date_of_weeks_is_of_a_week(facts: Rows, dates: Rows, weeks: Rows, sale: Row)
    requires
        are_date_rows(dates),
        are_week_rows(weeks),
        forall|fact: Row| #[trigger] facts.count(fact) > 0 ==> is_fact_row(fact),
        join_sales(facts, dates_of_weeks(dates, weeks)).count(sale) > 0,
    ensures
        exists|week: Row| #[trigger] weeks.count(week) > 0 && values_match(sale[1], week[0]),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let kept = dates_of_weeks(dates, weeks);
    let (fact, date) = find_pair_of_joined_row(
        facts,
        kept,
        has_same_date(),
        price_week_and_day(),
        sale,
    );
    assert(dates.count(date) > 0);
    assert(has_match(date, weeks, has_week()));
    let week = choose|week: Row| #[trigger]
        weeks.count(week) > 0 && passes_all(has_week(), date + week);
    week_of_date_is_compared(date, week);
    pair_becomes_the_sale(fact, date);
    assert(sale == sale_of(fact, date));
    assert(sale[1] == date[1]);
}

/// The sums by week of the sales on the dates of some weeks are the sums of all sales, but
/// for the sums of other weeks.
pub proof fn sums_of_other_weeks_are_lost(facts: Rows, dates: Rows, weeks: Rows, names: Seq<Value>)
    requires
        are_date_rows(dates),
        are_week_rows(weeks),
        forall|fact: Row| #[trigger] facts.count(fact) > 0 ==> is_fact_row(fact),
    ensures
        has_all_but(
            aggregate(
                join_sales(facts, dates_of_weeks(dates, weeks)),
                by_week(),
                sums_of_days(names),
            ),
            aggregate(join_sales(facts, dates), by_week(), sums_of_days(names)),
            is_of_no_week(weeks),
        ),
{
    let kept = join_sales(facts, dates_of_weeks(dates, weeks));
    let all = join_sales(facts, dates);
    let groups = by_week();
    let is_lost = is_sale_of_no_week(weeks);
    let is_lost_group = is_of_no_week(weeks);
    sales_of_other_weeks_are_lost(facts, dates, weeks);
    assert forall|sale: Row, values: Row|
        all.count(sale) > 0 && is_lost(sale) implies #[trigger] is_lost_group(
        evaluate_group_key(groups, sale) + values,
    ) by {
        week_is_the_group_key(sale);
        assert((evaluate_group_key(groups, sale) + values)[0] == sale[1]);
    }
    assert forall|sale: Row, values: Row| kept.count(sale) > 0 implies !#[trigger] is_lost_group(
        evaluate_group_key(groups, sale) + values,
    ) by {
        week_is_the_group_key(sale);
        assert((evaluate_group_key(groups, sale) + values)[0] == sale[1]);
        sale_on_date_of_weeks_is_of_a_week(facts, dates, weeks, sale);
    }
    aggregate_has_all_but(kept, all, groups, sums_of_days(names), is_lost, is_lost_group);
}

/// Facts that are on none of `dates` are no sales on these dates: reading only `arrived`,
/// which has every fact on one of them, gives the same sales.
pub proof fn facts_on_other_dates_add_nothing(facts: Rows, dates: Rows, arrived: Rows)
    requires
        are_date_rows(dates),
        forall|fact: Row| #[trigger] facts.count(fact) > 0 ==> is_fact_row(fact),
        arrived.subset_of(facts),
        facts.filter(is_on_one_of(dates, 0)).subset_of(arrived),
    ensures
        join_sales(arrived, dates) == join_sales(facts, dates),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let others = facts.sub(arrived);
    let conditions = has_same_date();
    assert(facts =~= arrived.add(others));
    more_facts(arrived, others, dates);
    assert(!have_a_match(others, dates, conditions)) by {
        assert forall|fact: Row, date: Row|
            #![trigger others.count(fact), dates.count(date)]
            others.count(fact) > 0 && dates.count(date) > 0 implies !passes_all(
            conditions,
            fact + date,
        ) by {
            assert(facts.count(fact) > arrived.count(fact));
            a_pair_passes(fact, date);
            if passes_all(conditions, fact + date) {
                assert(is_on_one_of(dates, 0)(fact));
                assert(facts.filter(is_on_one_of(dates, 0)).count(fact) <= arrived.count(fact));
            }
        }
    }
    nothing_matches(others, dates, conditions);
    assert(project(Multiset::<Row>::empty(), price_week_and_day()) =~= Multiset::<Row>::empty());
    assert(join_sales(others, dates) =~= Multiset::<Row>::empty());
    assert(join_sales(arrived, dates).add(Multiset::<Row>::empty()) =~= join_sales(
        arrived,
        dates,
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

} // verus!
