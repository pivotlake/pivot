//! The sales that the scan sends are the sales that the plan asks for. The plan joins every
//! sale with the days, the stores and the households that are asked for, and takes nothing of
//! them but their keys. The scan only sends the sales that have a key of each of the three, and
//! each day, each store and each household is there once, so every one of these joins returns
//! the sales that it is given, with their columns in another order. The plan has no join of the
//! sales with them: it picks the columns of the last join from the scanned sales.

use super::kit_distinct_keys::{has_each_key_once, rows_with_a_key};
use super::kit_dropped_joins::{
    first_key_join_reads_columns, next_key_join_reads_columns, rows_with_three_keys,
};
use super::kit_join::{equal_columns, joined_columns};
use super::page_select_for_plan::rows_with_keys;
use super::plan_parts::{
    all_sales, is_day_of_sale, is_household_of_sale, is_store_of_sale, sale_after_day,
    sale_after_household, sale_after_store, sales_in_stores, sales_on_days, wanted_days,
    wanted_households, wanted_sales, wanted_stores,
};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::operator::{project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows with the keys that the scan of the sales looks for, in the order of its filters.
pub open spec fn keys_of_scan(tables: Seq<Rows>, constants: Row) -> Seq<Rows> {
    seq![
        wanted_days(tables, constants),
        wanted_stores(tables, constants),
        wanted_households(tables, constants),
    ]
}

/// The sales that the scan sends: those with the key of one of the days, one of the stores and
/// one of the households.
pub open spec fn sales_with_keys(tables: Seq<Rows>, constants: Row) -> Rows {
    rows_with_keys(
        all_sales(tables),
        keys_of_scan(tables, constants),
        seq![0usize, 0usize, 0usize],
        seq![0usize, 1usize, 2usize],
    )
}

/// Whether a sale has its 9 columns, with a number of 32 bits or NULL for its day, its
/// store and its household.
pub open spec fn is_read_sale(sale: Row) -> bool {
    &&& sale.len() == 9
    &&& is_null_or::<i32>(sale, 0)
    &&& is_null_or::<i32>(sale, 1)
    &&& is_null_or::<i32>(sale, 2)
}

/// The columns of a scanned sale that the plan has after its join with the days.
pub open spec fn columns_after_day() -> Seq<usize> {
    seq![1usize, 2usize, 3usize, 4usize, 5usize, 6usize, 7usize, 8usize, 0usize]
}

/// The columns of a scanned sale that the plan has after its join with the stores.
pub open spec fn columns_after_store() -> Seq<usize> {
    seq![2usize, 3usize, 4usize, 5usize, 6usize, 7usize, 8usize, 1usize]
}

/// The columns of a scanned sale that the plan has after its join with the households.
pub open spec fn columns_of_wanted_sale() -> Seq<usize> {
    seq![3usize, 4usize, 5usize, 6usize, 7usize, 8usize, 2usize]
}

/// The sales with the key of one of the days.
pub open spec fn sales_with_day(tables: Seq<Rows>, constants: Row) -> Rows {
    rows_with_a_key(all_sales(tables), 0, wanted_days(tables, constants), 0)
}

/// Of these, the sales with the key of one of the stores.
pub open spec fn sales_with_day_and_store(tables: Seq<Rows>, constants: Row) -> Rows {
    rows_with_a_key(sales_with_day(tables, constants), 1, wanted_stores(tables, constants), 0)
}

/// Of these, the sales with the key of one of the households.
pub open spec fn sales_with_every_key(tables: Seq<Rows>, constants: Row) -> Rows {
    rows_with_a_key(
        sales_with_day_and_store(tables, constants),
        2,
        wanted_households(tables, constants),
        0,
    )
}

/// The plan's join with the days returns the sales with the key of a day.
proof fn days_are_joined_by_scan(tables: Seq<Rows>, constants: Row)
    requires
        has_each_key_once(wanted_days(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        sales_on_days(tables, constants) == project(
            sales_with_day(tables, constants),
            read_columns(columns_after_day()),
        ),
{
    let kept = seq![1usize, 2usize, 3usize, 4usize, 5usize, 6usize, 7usize, 8usize];
    assert(is_day_of_sale() =~= equal_columns(seq![0usize], 9, seq![0usize]));
    assert(sale_after_day() =~= joined_columns(kept, 9, seq![0usize]));
    assert(kept + seq![0usize] =~= columns_after_day());
    first_key_join_reads_columns(all_sales(tables), 9, wanted_days(tables, constants), 0, kept);
}

/// The plan's join with the stores returns the sales with the key of a day and of a store.
proof fn stores_are_joined_by_scan(tables: Seq<Rows>, constants: Row)
    requires
        has_each_key_once(wanted_stores(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
        sales_on_days(tables, constants) == project(
            sales_with_day(tables, constants),
            read_columns(columns_after_day()),
        ),
    ensures
        sales_in_stores(tables, constants) == project(
            sales_with_day_and_store(tables, constants),
            read_columns(columns_after_store()),
        ),
{
    let kept = seq![1usize, 2usize, 3usize, 4usize, 5usize, 6usize, 7usize];
    let columns = columns_after_day();
    assert(is_store_of_sale() =~= equal_columns(seq![0usize], 9, seq![0usize]));
    assert(sale_after_store() =~= joined_columns(kept, 9, seq![0usize]));
    assert(columns.len() == 9 && columns[0] == 1);
    assert(pick_columns(columns, kept) + seq![columns[0]] =~= columns_after_store());
    next_key_join_reads_columns(
        sales_with_day(tables, constants),
        9,
        columns,
        wanted_stores(tables, constants),
        0,
        kept,
    );
}

/// The plan's join with the households returns the sales with the key of a day, of a store and
/// of a household.
proof fn households_are_joined_by_scan(tables: Seq<Rows>, constants: Row)
    requires
        has_each_key_once(wanted_households(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
        sales_in_stores(tables, constants) == project(
            sales_with_day_and_store(tables, constants),
            read_columns(columns_after_store()),
        ),
    ensures
        wanted_sales(tables, constants) == project(
            sales_with_every_key(tables, constants),
            read_columns(columns_of_wanted_sale()),
        ),
{
    let kept = seq![1usize, 2usize, 3usize, 4usize, 5usize, 6usize];
    let columns = columns_after_store();
    assert(is_household_of_sale() =~= equal_columns(seq![0usize], 8, seq![0usize]));
    assert(sale_after_household() =~= joined_columns(kept, 8, seq![0usize]));
    assert(columns.len() == 8 && columns[0] == 2);
    assert(pick_columns(columns, kept) + seq![columns[0]] =~= columns_of_wanted_sale());
    next_key_join_reads_columns(
        sales_with_day_and_store(tables, constants),
        9,
        columns,
        wanted_households(tables, constants),
        0,
        kept,
    );
}

/// The sales with a key of each of the three are the sales that the scan sends.
proof fn sales_with_every_key_are_scanned(tables: Seq<Rows>, constants: Row)
    ensures
        sales_with_every_key(tables, constants) == sales_with_keys(tables, constants),
{
    let keys = keys_of_scan(tables, constants);
    let (key_columns, filter_columns) = (
        seq![0usize, 0usize, 0usize],
        seq![0usize, 1usize, 2usize],
    );
    assert(keys[0] == wanted_days(tables, constants));
    assert(keys[1] == wanted_stores(tables, constants));
    assert(keys[2] == wanted_households(tables, constants));
    assert(key_columns[0] == 0 && key_columns[1] == 0 && key_columns[2] == 0);
    assert(filter_columns[0] == 0 && filter_columns[1] == 1
        && filter_columns[2] == 2);
    rows_with_three_keys(
        all_sales(tables),
        keys,
        key_columns,
        filter_columns,
        (0, 1, 2),
    );
}

/// The columns of the sales that the scan sends are the sales that the plan asks for, if each
/// day, each store and each household that is asked for is there once.
pub proof fn sales_with_keys_are_wanted(tables: Seq<Rows>, constants: Row)
    requires
        has_each_key_once(wanted_days(tables, constants), 0),
        has_each_key_once(wanted_stores(tables, constants), 0),
        has_each_key_once(wanted_households(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        project(sales_with_keys(tables, constants), read_columns(columns_of_wanted_sale()))
            == wanted_sales(tables, constants),
{
    days_are_joined_by_scan(tables, constants);
    stores_are_joined_by_scan(tables, constants);
    households_are_joined_by_scan(tables, constants);
    sales_with_every_key_are_scanned(tables, constants);
}

} // verus!
