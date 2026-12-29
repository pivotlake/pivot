//! Which sale a detail of one kind of sale comes from, in terms of the rows as they are read:
//! a sale of an item with the ids of the detail, on a date in the year of the detail.

use super::answers::{are_details, are_ids, is_integer_or_null};
use super::details::{
    are_same, date_sale, dated_sales_are_sold, detail_of, details_are_of_dated_sales,
    details_of_dated, details_of_kind_are_of_dated, is_detail_of, is_sold,
};
use super::plan_parts::{details_of_kind, sales_with_years};
use super::row_sets::have_width;
use super::wanted::{flag_of_year, ids_of_item, is_date_in, is_item_with};
use sql_semantics::sql::expression::{CompareType, compare};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether each sale has five values, of which the item and the key of the date are whole
/// numbers or NULL.
pub open spec fn are_typed_sales(sales: Rows) -> bool {
    forall|sale: Row| #[trigger]
        sales.count(sale) > 0 ==> sale.len() == 5 && is_integer_or_null(sale[0])
            && is_integer_or_null(sale[1])
}

/// Whether each item has six values, of which the key and the four ids are whole numbers or
/// NULL.
pub open spec fn are_typed_items(items: Rows) -> bool {
    forall|item: Row| #[trigger]
        items.count(item) > 0 ==> item.len() == 6 && is_integer_or_null(item[0])
            && is_integer_or_null(item[2]) && is_integer_or_null(item[3]) && is_integer_or_null(
            item[4],
        ) && is_integer_or_null(item[5])
}

/// Whether each date has two values, which are whole numbers or NULL.
pub open spec fn are_typed_dates(dates: Rows) -> bool {
    forall|date: Row| #[trigger]
        dates.count(date) > 0 ==> date.len() == 2 && is_integer_or_null(date[0])
            && is_integer_or_null(date[1])
}

/// What the plan has of a sale of an item with these ids in this year.
pub open spec fn dated_of(sale: Row, ids: Seq<Value>, year: Value) -> Row {
    seq![sale[0], sale[2], sale[3], sale[4], ids[0], ids[1], ids[2], ids[3], year]
}

/// Two whole numbers that the plan finds equal are the same number.
pub proof fn same_numbers_are_equal(left: Value, right: Value)
    requires
        is_integer_or_null(left),
        is_integer_or_null(right),
    ensures
        are_same(left, right) == (left is Integer && left == right),
{
}

/// What the plan has of a sale of an item on a date is what it has of the sale with the ids
/// of the item and the year of the date.
proof fn dated_sale_has_ids_and_year(sale: Row, item: Row, date: Row)
    requires
        item.len() == 6,
        date.len() == 2,
    ensures
        date_sale(sale, item, date) == dated_of(sale, ids_of_item(item), date[1]),
{
    assert(date_sale(sale, item, date) =~= dated_of(sale, ids_of_item(item), date[1]));
}

/// A date in one of the two years has that year.
proof fn year_of_flag_is_the_year(year: Value, years: Seq<Value>, flag: int)
    requires
        flag_of_year(year, years) == Some(flag),
    ensures
        year == years[flag],
        0 <= flag < 2,
{
}

/// The dated sales have nine values.
proof fn dated_sales_have_nine_values(sales: Rows, items: Rows, dates: Rows, category: Value)
    requires
        have_width(sales, 5),
        have_width(dates, 2),
    ensures
        have_width(sales_with_years(sales, items, dates, category), 9),
{
    let dated_sales = sales_with_years(sales, items, dates, category);
    assert forall|dated: Row| #[trigger] dated_sales.count(dated) > 0 implies dated.len() == 9 by {
        dated_sales_are_sold(sales, items, dates, category, dated);
    }
}

/// A detail of a sale of an item of the category on a date of one of the two years is a detail
/// of the plan.
pub proof fn sale_detail_is_a_detail(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    years: Seq<Value>,
    no_quantity: Value,
    no_amount: Value,
    sale: Row,
    ids: Seq<Value>,
    flag: int,
    detail: Row,
)
    requires
        are_typed_sales(sales),
        are_typed_items(items),
        are_typed_dates(dates),
        have_width(returns, 4),
        sales.count(sale) > 0,
        is_item_with(items, category, sale[0], ids),
        is_date_in(dates, years, sale[1], flag),
        is_detail_of(detail, dated_of(sale, ids, years[flag]), returns, no_quantity, no_amount),
    ensures
        details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount).count(detail)
            > 0,
{
    let item = choose|item: Row| #[trigger]
        items.count(item) > 0 && are_same(item[1], category) && item[0] == sale[0] && ids_of_item(
            item,
        ) == ids;
    let date = choose|date: Row| #[trigger]
        dates.count(date) > 0 && date[0] == sale[1] && flag_of_year(date[1], years) == Some(flag);
    let dated = date_sale(sale, item, date);
    let dated_sales = sales_with_years(sales, items, dates, category);
    assert(is_sold(sale, item, date, category));
    year_of_flag_is_the_year(date[1], years, flag);
    dated_sale_has_ids_and_year(sale, item, date);
    assert(have_width(sales, 5));
    assert(have_width(dates, 2));
    dated_sales_are_sold(sales, items, dates, category, dated);
    assert(sales.count(sale) > 0 && items.count(item) > 0 && dates.count(date) > 0);
    assert(dated_sales.count(dated) > 0);
    dated_sales_have_nine_values(sales, items, dates, category);
    details_are_of_dated_sales(dated_sales, returns, no_quantity, no_amount, detail);
    details_of_kind_are_of_dated(sales, items, dates, returns, category, no_quantity, no_amount);
}

/// A detail of a dated sale has its year and its ids.
proof fn detail_has_year_and_ids(
    detail: Row,
    dated: Row,
    returns: Rows,
    no_quantity: Value,
    no_amount: Value,
)
    requires
        is_detail_of(detail, dated, returns, no_quantity, no_amount),
    ensures
        detail.len() == 7,
        detail[0] == dated[8],
        detail.subrange(1, 5) == seq![dated[4], dated[5], dated[6], dated[7]],
{
    let (quantity, amount) = if super::details::has_return(dated, returns) {
        let returned = choose|returned: Row| #[trigger]
            returns.count(returned) > 0 && super::details::is_return_of(dated, returned) && detail
                == detail_of(dated, returned[2], returned[3], no_quantity, no_amount);
        (returned[2], returned[3])
    } else {
        (Value::Null, Value::Null)
    };
    let made = detail_of(dated, quantity, amount, no_quantity, no_amount);
    assert(detail == made);
    assert(made.len() == 7);
    assert(made[0] == dated[8] && made[1] == dated[4] && made[2] == dated[5] && made[3] == dated[6]
        && made[4] == dated[7]);
    assert(made.subrange(1, 5) =~= seq![dated[4], dated[5], dated[6], dated[7]]);
}

/// The dated sale that a detail of the plan is of.
proof fn find_dated_sale_of_detail(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    no_quantity: Value,
    no_amount: Value,
    detail: Row,
) -> (dated: Row)
    requires
        have_width(sales, 5),
        have_width(dates, 2),
        have_width(returns, 4),
        details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount).count(detail)
            > 0,
    ensures
        sales_with_years(sales, items, dates, category).count(dated) > 0,
        is_detail_of(detail, dated, returns, no_quantity, no_amount),
{
    hide(is_detail_of);
    let dated_sales = sales_with_years(sales, items, dates, category);
    details_of_kind_are_of_dated(sales, items, dates, returns, category, no_quantity, no_amount);
    dated_sales_have_nine_values(sales, items, dates, category);
    details_are_of_dated_sales(dated_sales, returns, no_quantity, no_amount, detail);
    choose|dated: Row| #[trigger]
        dated_sales.count(dated) > 0 && is_detail_of(detail, dated, returns, no_quantity, no_amount)
}

/// The sale, the item and the date that a dated sale is made of.
proof fn find_sources_of_dated_sale(
    sales: Rows,
    items: Rows,
    dates: Rows,
    category: Value,
    dated: Row,
) -> (found: (Row, Row, Row))
    requires
        have_width(sales, 5),
        have_width(dates, 2),
        sales_with_years(sales, items, dates, category).count(dated) > 0,
    ensures
        sales.count(found.0) > 0,
        items.count(found.1) > 0,
        dates.count(found.2) > 0,
        is_sold(found.0, found.1, found.2, category),
        dated == date_sale(found.0, found.1, found.2),
{
    hide(is_sold);
    hide(date_sale);
    dated_sales_are_sold(sales, items, dates, category, dated);
    choose|sale: Row, item: Row, date: Row|
        #![trigger sales.count(sale), items.count(item), dates.count(date)]
        sales.count(sale) > 0 && items.count(item) > 0 && dates.count(date) > 0 && is_sold(
            sale,
            item,
            date,
            category,
        ) && dated == date_sale(sale, item, date)
}

/// What the plan has of a sale of an item on a date has the year of the date and the ids of the
/// item.
proof fn dated_sale_has_year_and_ids(sale: Row, item: Row, date: Row)
    requires
        item.len() == 6,
    ensures
        ({
            let dated = date_sale(sale, item, date);
            dated[8] == date[1] && seq![dated[4], dated[5], dated[6], dated[7]] == ids_of_item(item)
        }),
{
    let dated = date_sale(sale, item, date);
    assert(seq![dated[4], dated[5], dated[6], dated[7]] =~= ids_of_item(item));
}

/// The sale, the item and the date that a detail of the plan is made of.
proof fn find_sources_of_detail(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    no_quantity: Value,
    no_amount: Value,
    detail: Row,
) -> (found: (Row, Row, Row))
    requires
        have_width(sales, 5),
        have_width(items, 6),
        have_width(dates, 2),
        have_width(returns, 4),
        details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount).count(detail)
            > 0,
    ensures
        sales.count(found.0) > 0,
        items.count(found.1) > 0,
        dates.count(found.2) > 0,
        is_sold(found.0, found.1, found.2, category),
        is_detail_of(
            detail,
            date_sale(found.0, found.1, found.2),
            returns,
            no_quantity,
            no_amount,
        ),
        detail.len() == 7,
        detail[0] == found.2[1],
        detail.subrange(1, 5) == ids_of_item(found.1),
{
    hide(is_detail_of);
    hide(is_sold);
    hide(date_sale);
    let dated = find_dated_sale_of_detail(
        sales,
        items,
        dates,
        returns,
        category,
        no_quantity,
        no_amount,
        detail,
    );
    let (sale, item, date) = find_sources_of_dated_sale(sales, items, dates, category, dated);
    detail_has_year_and_ids(detail, dated, returns, no_quantity, no_amount);
    assert(item.len() == 6);
    dated_sale_has_year_and_ids(sale, item, date);
    (sale, item, date)
}

/// A detail of the plan with four ids in one of the two years is a detail of a sale of an item
/// with these ids on a date of that year.
pub proof fn find_sale_of_detail(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    years: Seq<Value>,
    no_quantity: Value,
    no_amount: Value,
    detail: Row,
) -> (sale: Row)
    requires
        are_typed_sales(sales),
        are_typed_items(items),
        are_typed_dates(dates),
        have_width(returns, 4),
        details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount).count(detail)
            > 0,
        flag_of_year(detail[0], years) is Some,
    ensures
        ({
            let ids = detail.subrange(1, 5);
            let flag = flag_of_year(detail[0], years)->Some_0;
            &&& sales.count(sale) > 0
            &&& is_item_with(items, category, sale[0], ids)
            &&& is_date_in(dates, years, sale[1], flag)
            &&& is_detail_of(detail, dated_of(sale, ids, years[flag]), returns, no_quantity, no_amount)
        }),
{
    assert(have_width(sales, 5));
    assert(have_width(items, 6));
    assert(have_width(dates, 2));
    let (sale, item, date) = find_sources_of_detail(
        sales,
        items,
        dates,
        returns,
        category,
        no_quantity,
        no_amount,
        detail,
    );
    let flag = flag_of_year(detail[0], years)->Some_0;
    same_numbers_are_equal(sale[0], item[0]);
    same_numbers_are_equal(sale[1], date[0]);
    year_of_flag_is_the_year(date[1], years, flag);
    dated_sale_has_ids_and_year(sale, item, date);
    sale
}

/// Every detail of the plan has seven values, of which the year and the four ids are whole
/// numbers or NULL.
pub proof fn details_have_year_and_ids(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    no_quantity: Value,
    no_amount: Value,
)
    requires
        have_width(sales, 5),
        are_typed_items(items),
        are_typed_dates(dates),
        have_width(returns, 4),
    ensures
        are_details(
            details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount),
        ),
{
    let details = details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount);
    assert(have_width(dates, 2));
    assert(have_width(items, 6));
    assert forall|detail: Row| #[trigger] details.count(detail) > 0 implies detail.len() == 7
        && forall|column: int| 0 <= column < 5 ==> is_integer_or_null(#[trigger] detail[column]) by {
        let (sale, item, date) = find_sources_of_detail(
            sales,
            items,
            dates,
            returns,
            category,
            no_quantity,
            no_amount,
            detail,
        );
        let ids = detail.subrange(1, 5);
        assert forall|column: int| 0 <= column < 5 implies is_integer_or_null(
            #[trigger] detail[column],
        ) by {
            if column > 0 {
                assert(detail[column] == ids[column - 1]);
                assert(ids[column - 1] == item[column + 1]);
            }
        }
    }
}

} // verus!
