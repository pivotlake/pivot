//! What the plan returns when the scan of the store sales only reads the sales of the days of
//! the two years: the groups of the two years are those of the plan. A sale of another day
//! gets another year from the join with the days, every step after it copies the year, the
//! groups are by the year, and the plan keeps only the groups of the two years.

use super::column_numbers::{has_values_of_keys, match_of_a_key_value_has_a_key};
use super::kit_join::{
    equal_columns, joined_columns, keys_are_compared, one_key_matches, two_keys_match,
};
use super::kit_join_order::projected_rows_have_all_columns;
use super::kit_lost_rows::has_all_but;
use super::lost_by_column::{
    groups_of_lost_values_are_dropped, has_lost_value_in, join_copies_lost_column,
};
use super::lost_rows_of_both::{join_has_all_but, rows_with_keys_have_all_but};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    all_group_columns, count_and_sums, detailed_sales, detailed_sales_of_tables, details_of_sales,
    group_and_sums, has_other_status, is_either_year_in, is_of_either_year, is_returned_sale,
    joined_with_table, list_year_tests, returned_items_of_tables, returned_sales,
    sale_and_item, sale_and_other_status, sale_group, sales_with_customers, sales_with_incomes,
    sales_with_other_status, sales_with_status, status_columns, store_sale_columns, wanted_items,
    yearly_sales, yearly_sales_of_tables,
};
use sql_semantics::sql::expression::{Expression, evaluate, evaluate_operands};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The days of the first year and of the year after it: the key and the year of each.
pub open spec fn days_of_either_year(dates: Rows, given: Row) -> Rows {
    filter(project(dates, read_columns(seq![0usize, 6])), is_either_year_in(given, 1))
}

/// The store sales of the wanted items that were sold on one of `days`: what a scan sends that
/// is given the wanted items and the days as the rows with its keys.
pub open spec fn sales_of_days(store_sales: Rows, wanted: Rows, days: Rows) -> Rows {
    rows_with_keys(store_sales, seq![wanted, days], seq![0usize, 0], seq![6usize, 1])
}

/// The sales with all that they are grouped by, from the store sales of the days of the two
/// years only.
pub open spec fn detailed_sales_of_two_years(
    tables: Seq<Rows>,
    given: Row,
    function: PivotFunction,
) -> Rows {
    details_of_sales(
        returned_sales(
            sales_of_days(
                project(tables[0], store_sale_columns()),
                wanted_items(tables[1], given),
                days_of_either_year(tables[5], given),
            ),
            returned_items_of_tables(tables, given, function),
        ),
        tables,
    )
}

/// True for a value that is equal to the key of none of `days`.
pub open spec fn is_no_day_of(days: Rows) -> spec_fn(Value) -> bool {
    |value: Value| !is_equal_to_a_key(value, days, 0)
}

/// True for a year that is neither the first year nor the year after it.
pub open spec fn is_other_year(given: Row) -> spec_fn(Value) -> bool {
    |year: Value| !passes_all(is_either_year_in(given, 0), seq![year])
}

/// Whether a row is of one of the two years is decided by its year alone, whichever column
/// the year is in.
proof fn year_alone_is_tested(given: Row, column: int, row: Row)
    requires
        0 <= column < row.len(),
    ensures
        passes_all(is_either_year_in(given, column), row) == !is_other_year(given)(row[column]),
{
    reveal_with_fuel(evaluate, 4);
    let year = seq![row[column]];
    let in_row = is_either_year_in(given, column);
    let alone = is_either_year_in(given, 0);
    let tests_in_row = list_year_tests(given, column);
    let tests_alone = list_year_tests(given, 0);
    assert(evaluate(tests_in_row[0], row) == evaluate(tests_alone[0], year));
    assert(evaluate(tests_in_row[1], row) == evaluate(tests_alone[1], year));
    assert(evaluate_operands(tests_in_row, row) =~= evaluate_operands(tests_alone, year));
    assert(evaluate(in_row[0], row) == evaluate(alone[0], year));
}

/// The returned sales, from the store sales of the wanted items and of `days` only: all of the
/// plan's, but for sales of other days.
proof fn returned_sales_of_days_have_all_but(
    wanted: Rows,
    days: Rows,
    store_sales: Rows,
    returned: Rows,
)
    requires
        has_values_of_keys(returned, 1, wanted, 0),
        forall|row: Row| #[trigger] store_sales.count(row) > 0 ==> row.len() == 12,
        forall|row: Row| #[trigger] returned.count(row) > 0 ==> row.len() == 3,
    ensures
        has_all_but(
            returned_sales(sales_of_days(store_sales, wanted, days), returned),
            returned_sales(store_sales, returned),
            has_lost_value_in(1, is_no_day_of(days)),
        ),
{
    let key_rows = seq![wanted, days];
    let (key_columns, filter_columns) = (seq![0usize, 0], seq![6usize, 1]);
    let is_left_out = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let is_lost_after = has_lost_value_in(1, is_no_day_of(days));
    rows_with_keys_have_all_but(store_sales, key_rows, key_columns, filter_columns);
    assert forall|row: Row, other: Row|
        #![trigger store_sales.count(row), returned.count(other)]
        store_sales.count(row) > 0 && is_left_out(row) && returned.count(other) > 0 && passes_all(
            is_returned_sale(),
            row + other,
        ) implies is_lost_after(evaluate_each(sale_and_item(), row + other)) by {
        // The sale is of a wanted item, as the returned item is, so its day is the missing key.
        keys_are_compared(row, other, seq![6usize, 7], seq![1usize, 2]);
        two_keys_match(row, (6, 7), other, (1, 2));
        assert(equal_columns(seq![6usize, 7], 12, seq![1usize, 2]) =~= is_returned_sale());
        match_of_a_key_value_has_a_key(row[6], other[1], wanted, 0);
        let missing = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                row[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(key_rows[0] == wanted && key_rows[1] == days);
        assert(missing == 1);
        let joined = evaluate_each(sale_and_item(), row + other);
        assert(joined[1] == evaluate(sale_and_item()[1], row + other));
        assert((row + other)[1] == row[1]);
    }
    join_has_all_but(
        sales_of_days(store_sales, wanted, days),
        store_sales,
        returned,
        is_returned_sale(),
        sale_and_item(),
        is_left_out,
        is_lost_after,
    );
}

/// A join of the plan with a table, over rows of which those of other years are lost: it
/// returns all rows of the plan's, but for rows of other years. The join copies the year from
/// `places.0` to `places.1`.
proof fn tables_keep_lost_years(
    (kept, all): (Rows, Rows),
    (table, columns): (Rows, Seq<usize>),
    keys: (usize, usize),
    width: int,
    kept_columns: (Seq<usize>, Seq<usize>),
    given: Row,
    places: (int, int),
)
    requires
        has_all_but(kept, all, has_lost_value_in(places.0, is_other_year(given))),
        0 <= places.1 < kept_columns.0.len(),
        kept_columns.0[places.1] == places.0,
    ensures
        has_all_but(
            joined_with_table(kept, table, columns, keys, width, kept_columns),
            joined_with_table(all, table, columns, keys, width, kept_columns),
            has_lost_value_in(places.1, is_other_year(given)),
        ),
{
    let outputs = joined_columns(kept_columns.0, width, kept_columns.1);
    assert(outputs[places.1] == Expression::Column(places.0));
    join_copies_lost_column(
        kept,
        all,
        project(table, read_columns(columns)),
        (equal_columns(seq![keys.0], width, seq![keys.1]), outputs),
        is_other_year(given),
        places.0,
        places.1,
    );
}

/// The step that adds the year, the store and what the customer has, over returned sales of
/// which those of other days are lost: it returns all rows of the plan's, but for rows of
/// other years.
proof fn customers_keep_lost_years(kept: Rows, all: Rows, tables: Seq<Rows>, given: Row)
    requires
        has_all_but(
            kept,
            all,
            has_lost_value_in(1, is_no_day_of(days_of_either_year(tables[5], given))),
        ),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> row.len() == 12,
    ensures
        has_all_but(
            sales_with_customers(kept, tables),
            sales_with_customers(all, tables),
            has_lost_value_in(9, is_other_year(given)),
        ),
{
    let days = days_of_either_year(tables[5], given);
    let all_days = project(tables[5], read_columns(seq![0usize, 6]));
    let kept_columns = (seq![0usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize]);
    let conditions = equal_columns(seq![1usize], 12, seq![0usize]);
    let outputs = joined_columns(kept_columns.0, 12, kept_columns.1);
    let is_lost = has_lost_value_in(1, is_no_day_of(days));
    let is_lost_after = has_lost_value_in(11, is_other_year(given));
    assert(read_columns(seq![0usize, 6]).len() == 2);
    projected_rows_have_all_columns(tables[5], read_columns(seq![0usize, 6]));
    assert(outputs.len() == 12 && outputs[11] == Expression::Column(13));
    assert forall|row: Row, day: Row|
        #![trigger all.count(row), all_days.count(day)]
        all.count(row) > 0 && is_lost(row) && all_days.count(day) > 0 && passes_all(
            conditions,
            row + day,
        ) implies is_lost_after(evaluate_each(outputs, row + day)) by {
        // A day of one of the two years would be a key that the day of the sale is equal to.
        keys_are_compared(row, day, seq![1usize], seq![0usize]);
        one_key_matches(row, 1, day, 0);
        if passes_all(is_either_year_in(given, 1), day) {
            assert(days.count(day) > 0);
            equal_values_have_a_key(days, 0, day, row[1]);
        }
        year_alone_is_tested(given, 1, day);
        let joined = evaluate_each(outputs, row + day);
        assert(joined[11] == evaluate(outputs[11], row + day));
        assert((row + day)[13] == day[1]);
    }
    join_has_all_but(kept, all, all_days, conditions, outputs, is_lost, is_lost_after);
    let kept_with_year = joined_with_table(
        kept,
        tables[5],
        seq![0usize, 6],
        (1, 0),
        12,
        kept_columns,
    );
    let all_with_year = joined_with_table(
        all,
        tables[5],
        seq![0usize, 6],
        (1, 0),
        12,
        kept_columns,
    );
    tables_keep_lost_years(
        (kept_with_year, all_with_year),
        (tables[6], seq![0usize, 5, 25]),
        (0, 0),
        12,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize, 2]),
        given,
        (11, 10),
    );
    let kept_with_store = joined_with_table(
        kept_with_year,
        tables[6],
        seq![0usize, 5, 25],
        (0, 0),
        12,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize, 2]),
    );
    let all_with_store = joined_with_table(
        all_with_year,
        tables[6],
        seq![0usize, 5, 25],
        (0, 0),
        12,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], seq![1usize, 2]),
    );
    tables_keep_lost_years(
        (kept_with_store, all_with_store),
        (tables[7], seq![0usize, 2, 3, 4, 6, 5]),
        (0, 0),
        13,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], seq![1usize, 2, 3, 4, 5]),
        given,
        (10, 9),
    );
}

/// The step that adds the years of the customer and the marital status of the sale, over rows
/// of which those of other years are lost: it returns all rows of the plan's, but for rows of
/// other years.
proof fn status_keeps_lost_years(kept: Rows, all: Rows, tables: Seq<Rows>, given: Row)
    requires
        has_all_but(kept, all, has_lost_value_in(9, is_other_year(given))),
    ensures
        has_all_but(
            sales_with_status(kept, tables),
            sales_with_status(all, tables),
            has_lost_value_in(8, is_other_year(given)),
        ),
{
    tables_keep_lost_years(
        (kept, all),
        (tables[8], seq![0usize, 6]),
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
        given,
        (9, 9),
    );
    let kept_with_first_sale = joined_with_table(
        kept,
        tables[8],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    let all_with_first_sale = joined_with_table(
        all,
        tables[8],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    tables_keep_lost_years(
        (kept_with_first_sale, all_with_first_sale),
        (tables[9], seq![0usize, 6]),
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
        given,
        (9, 9),
    );
    let kept_with_first_shipment = joined_with_table(
        kept_with_first_sale,
        tables[9],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    let all_with_first_shipment = joined_with_table(
        all_with_first_sale,
        tables[9],
        seq![0usize, 6],
        (15, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16], seq![1usize]),
    );
    tables_keep_lost_years(
        (kept_with_first_shipment, all_with_first_shipment),
        (tables[10], seq![0usize, 2]),
        (0, 0),
        17,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize]),
        given,
        (9, 8),
    );
}

/// The step that adds the other marital status and the income bands, over rows of which those
/// of other years are lost: it returns all rows of the plan's, but for rows of other years.
proof fn incomes_keep_lost_years(kept: Rows, all: Rows, tables: Seq<Rows>, given: Row)
    requires
        has_all_but(kept, all, has_lost_value_in(8, is_other_year(given))),
    ensures
        has_all_but(
            sales_with_incomes(kept, tables),
            sales_with_incomes(all, tables),
            has_lost_value_in(6, is_other_year(given)),
        ),
{
    let others = project(tables[11], status_columns());
    join_copies_lost_column(
        kept,
        all,
        others,
        (has_other_status(), sale_and_other_status()),
        is_other_year(given),
        8,
        8,
    );
    let kept_with_statuses = sales_with_other_status(kept, tables[11]);
    let all_with_statuses = sales_with_other_status(all, tables[11]);
    tables_keep_lost_years(
        (kept_with_statuses, all_with_statuses),
        (tables[12], seq![0usize]),
        (2, 0),
        17,
        (seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], seq![0usize]),
        given,
        (8, 7),
    );
    let kept_with_promotion = joined_with_table(
        kept_with_statuses,
        tables[12],
        seq![0usize],
        (2, 0),
        17,
        (seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], seq![0usize]),
    );
    let all_with_promotion = joined_with_table(
        all_with_statuses,
        tables[12],
        seq![0usize],
        (2, 0),
        17,
        (seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], seq![0usize]),
    );
    tables_keep_lost_years(
        (kept_with_promotion, all_with_promotion),
        (tables[13], seq![0usize, 1]),
        (0, 0),
        15,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize]),
        given,
        (7, 6),
    );
    let kept_with_income = joined_with_table(
        kept_with_promotion,
        tables[13],
        seq![0usize, 1],
        (0, 0),
        15,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize]),
    );
    let all_with_income = joined_with_table(
        all_with_promotion,
        tables[13],
        seq![0usize, 1],
        (0, 0),
        15,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize]),
    );
    tables_keep_lost_years(
        (kept_with_income, all_with_income),
        (tables[14], seq![0usize, 1]),
        (9, 0),
        14,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13], seq![1usize]),
        given,
        (6, 6),
    );
}

/// The step that adds the addresses, over rows of which those of other years are lost: it
/// returns all rows of the plan's, but for rows of other years.
proof fn addresses_keep_lost_years(kept: Rows, all: Rows, tables: Seq<Rows>, given: Row)
    requires
        has_all_but(kept, all, has_lost_value_in(6, is_other_year(given))),
    ensures
        has_all_but(
            detailed_sales(kept, tables),
            detailed_sales(all, tables),
            has_lost_value_in(5, is_other_year(given)),
        ),
{
    tables_keep_lost_years(
        (kept, all),
        (tables[15], seq![0usize, 2, 3, 6, 9]),
        (0, 0),
        14,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize, 2, 3, 4]),
        given,
        (6, 5),
    );
    let kept_with_address = joined_with_table(
        kept,
        tables[15],
        seq![0usize, 2, 3, 6, 9],
        (0, 0),
        14,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize, 2, 3, 4]),
    );
    let all_with_address = joined_with_table(
        all,
        tables[15],
        seq![0usize, 2, 3, 6, 9],
        (0, 0),
        14,
        (seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], seq![1usize, 2, 3, 4]),
    );
    tables_keep_lost_years(
        (kept_with_address, all_with_address),
        (tables[16], seq![0usize, 2, 3, 6, 9]),
        (8, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize, 2, 3, 4]),
        given,
        (5, 5),
    );
    let kept_with_addresses = joined_with_table(
        kept_with_address,
        tables[16],
        seq![0usize, 2, 3, 6, 9],
        (8, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize, 2, 3, 4]),
    );
    let all_with_addresses = joined_with_table(
        all_with_address,
        tables[16],
        seq![0usize, 2, 3, 6, 9],
        (8, 0),
        17,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16], seq![1usize, 2, 3, 4]),
    );
    tables_keep_lost_years(
        (kept_with_addresses, all_with_addresses),
        (tables[17], seq![0usize]),
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19], seq![0usize]),
        given,
        (5, 5),
    );
    let kept_with_band = joined_with_table(
        kept_with_addresses,
        tables[17],
        seq![0usize],
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19], seq![0usize]),
    );
    let all_with_band = joined_with_table(
        all_with_addresses,
        tables[17],
        seq![0usize],
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19], seq![0usize]),
    );
    tables_keep_lost_years(
        (kept_with_band, all_with_band),
        (tables[18], seq![0usize]),
        (10, 0),
        20,
        (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18], seq![0usize]),
        given,
        (5, 5),
    );
}

/// The groups of the two years are those of the plan, although the sales of other years are
/// lost.
proof fn groups_of_other_years_are_dropped(kept: Rows, all: Rows, given: Row)
    requires
        has_all_but(kept, all, has_lost_value_in(5, is_other_year(given))),
    ensures
        yearly_sales(kept, given) == yearly_sales(all, given),
{
    assert forall|row: Row| #[trigger]
        passes_all(
            is_of_either_year(given),
            evaluate_each(group_and_sums(), row),
        ) implies !has_lost_value_in(12, is_other_year(given))(row) by {
        let group = evaluate_each(group_and_sums(), row);
        assert(group[12] == evaluate(group_and_sums()[12], row));
        year_alone_is_tested(given, 12, group);
    }
    groups_of_lost_values_are_dropped(
        kept,
        all,
        (sale_group(), count_and_sums()),
        is_other_year(given),
        (5, 12),
        group_and_sums(),
        (is_of_either_year(given), all_group_columns()),
    );
}

/// The groups of the two years are those of the plan if the store sales are read for the
/// wanted items and the days of the two years only.
pub proof fn sales_of_two_years_are_enough(tables: Seq<Rows>, given: Row, function: PivotFunction)
    requires
        has_values_of_keys(
            returned_items_of_tables(tables, given, function),
            1,
            wanted_items(tables[1], given),
            0,
        ),
        forall|row: Row| #[trigger]
            returned_items_of_tables(tables, given, function).count(row) > 0 ==> row.len() == 3,
    ensures
        yearly_sales(detailed_sales_of_two_years(tables, given, function), given)
            == yearly_sales_of_tables(tables, given, function),
{
    reveal(detailed_sales_of_tables);
    let wanted = wanted_items(tables[1], given);
    let days = days_of_either_year(tables[5], given);
    let store_sales = project(tables[0], store_sale_columns());
    let returned = returned_items_of_tables(tables, given, function);
    let kept = returned_sales(sales_of_days(store_sales, wanted, days), returned);
    let all = returned_sales(store_sales, returned);
    projected_rows_have_all_columns(tables[0], store_sale_columns());
    returned_sales_of_days_have_all_but(wanted, days, store_sales, returned);
    projected_rows_have_all_columns(
        filter(product(store_sales, returned), is_returned_sale()),
        sale_and_item(),
    );
    customers_keep_lost_years(kept, all, tables, given);
    let (kept_with_customers, all_with_customers) = (
        sales_with_customers(kept, tables),
        sales_with_customers(all, tables),
    );
    status_keeps_lost_years(kept_with_customers, all_with_customers, tables, given);
    let (kept_with_status, all_with_status) = (
        sales_with_status(kept_with_customers, tables),
        sales_with_status(all_with_customers, tables),
    );
    incomes_keep_lost_years(kept_with_status, all_with_status, tables, given);
    let (kept_with_incomes, all_with_incomes) = (
        sales_with_incomes(kept_with_status, tables),
        sales_with_incomes(all_with_status, tables),
    );
    addresses_keep_lost_years(kept_with_incomes, all_with_incomes, tables, given);
    groups_of_other_years_are_dropped(
        details_of_sales(kept, tables),
        details_of_sales(all, tables),
        given,
    );
}

} // verus!
