//! The sales of the listed items on the days. The plan joins each sale with its item, then with
//! its day, and adds up by the texts of the item. Each day is there once, so its join changes
//! nothing; a sale of another item is in no row of the join with the items; and the sales can be
//! added up by the key of the item before that join.

use super::early_sums::{
    first_column, groups_read_items, have_keys, is_key, is_key_after, join_on_key,
    rows_can_be_added_up_before_the_join, sum_of, totals_by_key,
};
use super::joined_sources::find_joined_rows;
use super::kit_distinct_keys::{
    has_each_key_once, join_with_distinct_keys_reads_the_rows, rows_with_a_key,
};
use super::kit_join_order::{
    joins_can_be_regrouped, rows_of_first_two_joined, rows_of_last_two_joined, select_row,
};
use super::kit_joined_keys::{has_equal_columns, second_of_pair_has_a_key};
use super::page_key_chains::is_equal_to_a_key;
use super::plan_parts::{
    are_equal, groups_of_plan, item_day_and_price, item_price_and_day, read, sold_of_plan,
    sums_of_items,
};
use sql_semantics::facts::joined_rows::{join, join_both_right, nothing_matches};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::{aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the day of a sale is the one after it.
pub open spec fn is_day_of_sale() -> Seq<Expression> {
    are_equal(1, 3)
}

/// The item, the price and the day of a sale with its day after it.
pub open spec fn sale_after_day() -> Seq<Expression> {
    seq![read(0), read(2), read(3)]
}

/// The sales of the days.
pub open spec fn sales_of_days(sales: Rows, days: Rows) -> Rows {
    project(filter(product(sales, days), is_day_of_sale()), sale_after_day())
}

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

/// Whether the rows are items: the key and five more columns.
pub open spec fn are_items(items: Rows) -> bool {
    forall|item: Row| #[trigger]
        items.count(item) > 0 ==> item.len() == 6 && is_null_or::<i32>(item, 0)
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

/// Whether a sale is of one of the items.
pub open spec fn has_an_item(items: Rows) -> spec_fn(Row) -> bool {
    |sale: Row| is_equal_to_a_key(sale[0], items, 0)
}

/// The sales of the days that are of one of the items.
pub open spec fn wanted_sales(items: Rows, sales: Rows, days: Rows) -> Rows {
    sales_of_days(sales, days).filter(has_an_item(items))
}

/// The sales can be left out by their item before or after their columns are put in order.
pub proof fn sales_are_kept_before_or_after(items: Rows, sales: Rows)
    ensures
        project(sales, sale_and_its_day()).filter(has_an_item(items)) == project(
            sales.filter(has_an_item(items)),
            sale_and_its_day(),
        ),
    decreases sales.len(),
{
    let nothing = Multiset::<Row>::empty();
    let keeps = has_an_item(items);
    let columns = sale_and_its_day();
    if sales.len() == 0 {
        assert(sales.filter(keeps) =~= nothing);
        assert(project(nothing, columns) =~= nothing);
        assert(nothing.filter(keeps) =~= nothing);
    } else {
        let sale = sales.choose();
        let rest = sales.remove(sale);
        assert(sales =~= rest.insert(sale));
        sales_are_kept_before_or_after(items, rest);
        project_adds_a_row(rest, columns, sale);
        let made = evaluate_each(columns, sale);
        let projected = project(rest, columns);
        assert(made[0] == sale[0]);
        if keeps(sale) {
            assert(sales.filter(keeps) =~= rest.filter(keeps).insert(sale));
            project_adds_a_row(rest.filter(keeps), columns, sale);
            assert(projected.insert(made).filter(keeps) =~= projected.filter(keeps).insert(made));
        } else {
            assert(sales.filter(keeps) =~= rest.filter(keeps));
            assert(projected.insert(made).filter(keeps) =~= projected.filter(keeps));
        }
    }
}

/// A sale of another item is in no row of the join.
proof fn other_sales_are_not_joined(items: Rows, sales: Rows, outputs: Seq<Expression>)
    requires
        are_items(items),
        have_keys(sales),
    ensures
        join_on_key(items, sales, (0, 6), outputs) == join_on_key(
            items,
            sales.filter(has_an_item(items)),
            (0, 6),
            outputs,
        ),
{
    let conditions = is_key_after(0, 6);
    let is_wanted = has_an_item(items);
    let (kept, others) = (sales.filter(is_wanted), sales.filter(|sale: Row| !is_wanted(sale)));
    assert(kept.add(others) =~= sales);
    assert forall|item: Row, sale: Row|
        #![trigger items.count(item), others.count(sale)]
        items.count(item) > 0 && others.count(sale) > 0 implies !passes_all(
        conditions,
        item + sale,
    ) by {
        assert(sales.count(sale) > 0);
        if passes_all(conditions, item + sale) {
            assert(conditions[0] == has_equal_columns(0, 6, 0));
            second_of_pair_has_a_key(item, sale, conditions, 0, 0, items);
        }
    }
    nothing_matches(items, others, conditions);
    join_both_right(items, kept, others, conditions);
    assert(join(items, sales, conditions) =~= join(items, kept, conditions));
}

/// For an item, a sale and a day, the plan's order of the joins makes the same row as the other.
proof fn both_orders_make_the_same(item: Row, sale: Row, day: Row)
    requires
        item.len() == 6,
        sale.len() == 3,
        day.len() == 1,
    ensures
        rows_of_first_two_joined(
            is_key_after(0, 6),
            item_day_and_price(),
            are_equal(5, 7),
            item_price_and_day(),
            item,
            sale,
            day,
        ) == rows_of_last_two_joined(
            is_day_of_sale(),
            sale_after_day(),
            is_key_after(0, 6),
            item_day_and_price(),
            item,
            sale,
            day,
        ),
{
    reveal_with_fuel(evaluate, 2);
    let first = evaluate_each(item_day_and_price(), item + sale);
    let last = evaluate_each(sale_after_day(), sale + day);
    let (first_pair, last_pair) = (first + day, item + last);
    assert(first.len() == 7 && last.len() == 3);
    assert(first_pair[5] == sale[1] && first_pair[7] == day[0]);
    assert((sale + day)[1] == sale[1] && (sale + day)[3] == day[0]);
    assert((item + sale)[0] == item[0] && (item + sale)[6] == sale[0]);
    assert(last_pair[0] == item[0] && last_pair[6] == sale[0]);
    let (by_item, by_day) = (is_key_after(0, 6), are_equal(5, 7));
    assert(evaluate(by_item[0], item + sale) == evaluate(by_item[0], last_pair));
    assert(evaluate(by_day[0], first_pair) == evaluate(is_day_of_sale()[0], sale + day));
    assert(passes_all(by_item, item + sale) == passes_all(by_item, last_pair)) by {
        assert(passes_all(by_item, item + sale) == (evaluate(by_item[0], item + sale)
            == Value::Boolean(true)));
        assert(passes_all(by_item, last_pair) == (evaluate(by_item[0], last_pair)
            == Value::Boolean(true)));
    }
    assert(passes_all(by_day, first_pair) == passes_all(is_day_of_sale(), sale + day)) by {
        assert(passes_all(by_day, first_pair) == (evaluate(by_day[0], first_pair)
            == Value::Boolean(true)));
        assert(passes_all(is_day_of_sale(), sale + day) == (evaluate(
            is_day_of_sale()[0],
            sale + day,
        ) == Value::Boolean(true)));
    }
    assert(evaluate_each(item_price_and_day(), first_pair) =~= evaluate_each(
        item_day_and_price(),
        last_pair,
    ));
}

/// The columns of an item without its key, and the total of its sales.
pub open spec fn item_and_total() -> Seq<Expression> {
    seq![read(1), read(2), read(3), read(4), read(5), read(7)]
}

/// The sums of the plan come from one total for each wanted item.
pub proof fn sums_need_the_totals_of_wanted_sales(items: Rows, sales: Rows, days: Rows)
    requires
        are_items(items),
        are_sales(sales),
        forall|day: Row| #[trigger] days.count(day) > 0 ==> day.len() == 1,
    ensures
        sums_of_items(sold_of_plan(items, sales, days)) == sums_of_items(
            join_on_key(
                items,
                totals_by_key(wanted_sales(items, sales, days)),
                (0, 6),
                item_and_total(),
            ),
        ),
{
    assert forall|item: Row, sale: Row, day: Row|
        items.count(item) > 0 && sales.count(sale) > 0 && days.count(day) > 0 implies
        #[trigger] rows_of_first_two_joined(
        is_key_after(0, 6),
        item_day_and_price(),
        are_equal(5, 7),
        item_price_and_day(),
        item,
        sale,
        day,
    ) == rows_of_last_two_joined(
        is_day_of_sale(),
        sale_after_day(),
        is_key_after(0, 6),
        item_day_and_price(),
        item,
        sale,
        day,
    ) by {
        both_orders_make_the_same(item, sale, day);
    }
    joins_can_be_regrouped(
        items,
        sales,
        days,
        is_key_after(0, 6),
        item_day_and_price(),
        are_equal(5, 7),
        item_price_and_day(),
        is_day_of_sale(),
        sale_after_day(),
        is_key_after(0, 6),
        item_day_and_price(),
    );
    sales_of_days_have_keys(sales, days);
    let on_days = sales_of_days(sales, days);
    let wanted = wanted_sales(items, sales, days);
    other_sales_are_not_joined(items, on_days, item_day_and_price());
    assert(have_keys(wanted)) by {
        assert forall|sale: Row| #[trigger] wanted.count(sale) > 0 implies sale.len() >= 2
            && is_key(sale[0]) by {
            assert(on_days.count(sale) > 0);
        }
    }
    let item_groups = seq![read(2), read(3), read(1), read(4), read(5)];
    assert forall|outputs: Seq<Expression>|
        outputs == item_day_and_price() || outputs == item_and_total() implies
        #[trigger] groups_read_items(6, outputs, groups_of_plan(), item_groups, read(5)) by {
        assert forall|item: Row, row: Row| item.len() == 6 && row.len() >= 2 implies ({
            let joined = #[trigger] evaluate_each(outputs, item + row);
            &&& evaluate_group_key(groups_of_plan(), joined) == evaluate_group_key(
                item_groups,
                item,
            )
            &&& evaluate(read(5), joined) == row[1]
        }) by {
            let joined = evaluate_each(outputs, item + row);
            assert(joined[0] == item[1] && joined[1] == item[2] && joined[2] == item[3]);
            assert(joined[3] == item[4] && joined[4] == item[5] && joined[5] == row[1]);
            assert(evaluate_group_key(groups_of_plan(), joined) =~= evaluate_group_key(
                item_groups,
                item,
            ));
        }
    }
    rows_can_be_added_up_before_the_join(
        items,
        wanted,
        (0, 6),
        (item_day_and_price(), item_and_total()),
        groups_of_plan(),
        item_groups,
        read(5),
    );
}

} // verus!
