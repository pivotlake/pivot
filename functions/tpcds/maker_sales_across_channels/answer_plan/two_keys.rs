//! What two joins of the plan make of the rows of a table, when a scan has already done them.

use super::kit_distinct_keys::{has_each_key_once, rows_with_a_key};
use super::kit_dropped_joins::{first_key_join_reads_columns, next_key_join_reads_columns};
use super::kit_join::{equal_columns, joined_columns};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    is_address_of_sale, is_day_of_sale, sale_at_address, sale_on_day, sales_in_zone, sales_on_days,
};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows that have a key of each of two chains are found one chain after the other.
proof fn rows_with_two_keys(
    all: Rows,
    (first, first_column): (Rows, usize),
    (second, second_column): (Rows, usize),
)
    ensures
        rows_with_keys(
            all,
            seq![first, second],
            seq![0usize, 0usize],
            seq![first_column, second_column],
        ) == rows_with_a_key(
            rows_with_a_key(all, first_column as int, first, 0),
            second_column as int,
            second,
            0,
        ),
{
    let key_rows = seq![first, second];
    let key_columns = seq![0usize, 0usize];
    let filter_columns = seq![first_column, second_column];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    assert forall|row: Row| #[trigger]
        is_lost(row) == !(is_equal_to_a_key(row[first_column as int], first, 0)
            && is_equal_to_a_key(row[second_column as int], second, 0)) by {
        if is_lost(row) {
            let f = choose|f: int|
                0 <= f < key_rows.len() && !is_equal_to_a_key(
                    row[filter_columns[f] as int],
                    #[trigger] key_rows[f],
                    key_columns[f] as int,
                );
            assert(f == 0 || f == 1);
        } else {
            let _ = (key_rows[0], key_rows[1]);
        }
    }
    let sent = rows_with_keys(all, key_rows, key_columns, filter_columns);
    let in_turn = rows_with_a_key(
        rows_with_a_key(all, first_column as int, first, 0),
        second_column as int,
        second,
        0,
    );
    assert forall|row: Row| sent.count(row) == in_turn.count(row) by {
        let _ = is_lost(row);
    }
    assert(sent =~= in_turn);
}

/// The item, the price and the address of the sales that have the key of a day and of an
/// address are what the plan's two joins with the days and the addresses return.
pub proof fn sales_with_keys_are_in_zone(sales: Rows, days: Rows, addresses: Rows)
    requires
        has_each_key_once(days, 0),
        has_each_key_once(addresses, 0),
        forall|sale: Row| #[trigger]
            sales.count(sale) > 0 ==> sale.len() == 4 && is_null_or::<i32>(sale, 1)
                && is_null_or::<i32>(sale, 2),
    ensures
        project(
            rows_with_keys(
                sales,
                seq![days, addresses],
                seq![0usize, 0usize],
                seq![1usize, 2usize],
            ),
            read_columns(seq![0usize, 3usize, 2usize]),
        ) == sales_in_zone(sales, days, addresses),
{
    let on_days = rows_with_a_key(sales, 1, days, 0);
    let kept = seq![0usize, 2usize, 3usize];
    first_key_join_reads_columns(sales, 4, days, 1, kept);
    assert(equal_columns(seq![1usize], 4, seq![0usize]) =~= is_day_of_sale());
    assert(joined_columns(kept, 4, seq![0usize]) =~= sale_on_day());
    let columns = kept + seq![1usize];
    assert(columns =~= seq![0usize, 2usize, 3usize, 1usize]);
    assert(sales_on_days(sales, days) == project(on_days, read_columns(columns)));
    assert forall|sale: Row| #[trigger] on_days.count(sale) > 0 implies sale.len() == 4
        && is_null_or::<i32>(sale, columns[1] as int) by {
        assert(sales.count(sale) > 0);
    }
    let kept = seq![0usize, 2usize];
    next_key_join_reads_columns(on_days, 4, columns, addresses, 1, kept);
    assert(equal_columns(seq![1usize], 4, seq![0usize]) =~= is_address_of_sale());
    assert(joined_columns(kept, 4, seq![0usize]) =~= sale_at_address());
    assert(pick_columns(columns, kept) + seq![columns[1]] =~= seq![0usize, 3usize, 2usize]);
    rows_with_two_keys(sales, (days, 1), (addresses, 2));
}

} // verus!
