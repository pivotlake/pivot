//! The sums of one channel. The plan joins each sale of the week with its day and its item and
//! adds up by the id of the item. The day of a sale is there once, so its join changes nothing,
//! and the sales can be added up by the key of the item before the join with the items.

use super::early_sums::{
    amount, first_column, groups_read_items, have_keys, is_key, join_on_key,
    rows_can_be_added_up_before_the_join, sum_of, totals_by_key,
};
use super::joined_sources::find_joined_rows;
use super::kit_distinct_keys::{
    has_each_key_once, join_with_distinct_keys_reads_the_rows, rows_with_a_key,
};
use super::kit_joined_keys::has_equal_columns;
use super::plan_parts::{
    id_and_price, is_day_of_sale, read, sale_after_day, sales_of_days, sums_of_ids,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The item, the price and the day of a sale.
pub open spec fn sale_and_its_day() -> Seq<Expression> {
    seq![read(0), read(2), read(1)]
}

/// Whether the rows are sales: the item, the day and the price.
pub open spec fn are_sales(sales: Rows) -> bool {
    forall|sale: Row| #[trigger]
        sales.count(sale) > 0 ==> sale.len() == 3 && is_null_or::<i32>(sale, 0) && is_null_or::<
            i32,
        >(sale, 1)
}

/// Whether the rows are items: the key and the id.
pub open spec fn are_items(items: Rows) -> bool {
    forall|item: Row| #[trigger]
        items.count(item) > 0 ==> item.len() == 2 && is_null_or::<i32>(item, 0)
}

/// The plan's join of the sales with the days has the sales on one of them, each once.
pub proof fn sales_with_a_day_are_joined(sales: Rows, days: Rows)
    requires
        has_each_key_once(days, 0),
        are_sales(sales),
    ensures
        sales_of_days(sales, days) == project(
            rows_with_a_key(sales, 1, days, 0),
            sale_and_its_day(),
        ),
{
    assert(is_day_of_sale() =~= seq![has_equal_columns(1, 3, 0)]);
    assert forall|sale: Row, day: Row|
        #![trigger sales.count(sale), days.count(day)]
        sales.count(sale) > 0 && days.count(day) > 0 && day[0] == sale[1] implies evaluate_each(
        sale_after_day(),
        sale + day,
    ) == evaluate_each(sale_and_its_day(), sale) by {
        assert(is_null_or::<i32>(day, 0));
        assert(evaluate_each(sale_after_day(), sale + day) =~= evaluate_each(
            sale_and_its_day(),
            sale,
        ));
    }
    join_with_distinct_keys_reads_the_rows(
        sales,
        days,
        (1, 0),
        3,
        is_day_of_sale(),
        sale_after_day(),
        sale_and_its_day(),
    );
}

/// The sales of the days have the key of an item.
pub proof fn sales_of_days_have_keys(sales: Rows, days: Rows)
    requires
        are_sales(sales),
    ensures
        have_keys(sales_of_days(sales, days)),
{
    let found = sales_of_days(sales, days);
    assert forall|row: Row| #[trigger] found.count(row) > 0 implies row.len() >= 2 && is_key(
        row[0],
    ) by {
        let (sale, day) = find_joined_rows(sales, days, is_day_of_sale(), sale_after_day(), row);
        assert((sale + day)[0] == sale[0]);
        assert(row[0] == sale[0]);
    }
}

/// The sums of the ids are the same from one total for each key.
pub proof fn sums_of_ids_need_the_totals_of_keys(items: Rows, sales: Rows)
    requires
        are_items(items),
        have_keys(sales),
    ensures
        sums_of_ids(items, totals_by_key(sales)) == sums_of_ids(items, sales),
{
    let item_groups = seq![read(1)];
    assert(groups_read_items(2, id_and_price(), first_column(), item_groups, amount())) by {
        assert forall|item: Row, row: Row| item.len() == 2 && row.len() >= 2 implies ({
            let joined = #[trigger] evaluate_each(id_and_price(), item + row);
            &&& evaluate_group_key(first_column(), joined) == evaluate_group_key(item_groups, item)
            &&& evaluate(amount(), joined) == row[1]
        }) by {
            let joined = evaluate_each(id_and_price(), item + row);
            assert(joined[0] == item[1]);
            assert(joined[1] == row[1]);
            assert(evaluate_group_key(first_column(), joined) =~= evaluate_group_key(
                item_groups,
                item,
            ));
        }
    }
    rows_can_be_added_up_before_the_join(
        items,
        sales,
        (0, 2),
        id_and_price(),
        first_column(),
        item_groups,
        amount(),
    );
}

} // verus!
