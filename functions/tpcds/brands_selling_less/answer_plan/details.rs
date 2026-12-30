//! Which details the plan makes of the sales of one kind: one for each sale of an item of the
//! category on a date and each of its returns, or one if it has no return.
//!
//! A dated sale is what the plan has of a sale before it looks for returns: the item, the order,
//! the quantity, the price, the four ids of the item, and the year.

use super::plan_parts::{
    are_equal, detail_columns, details_of_kind, int32_numbers, is_in_category, is_return_of_sale,
    is_sale_of_item, is_sold_on_date, is_value_of, items_in_category, key_and_ids, less_returned,
    sale_with_ids, sale_with_returned, sale_with_year, sales_of_items, sales_with_years,
};
use super::row_sets::{
    created_rows_have_sources, find_rows_of_pair, have_width, pair_is_in_product,
    projected_rows_have_sources, source_is_projected,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate, find_value};
use sql_semantics::sql::join::{anti_join, has_match, left_join, product};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the plan finds two values equal. NULL is equal to nothing.
pub open spec fn are_same(left: Value, right: Value) -> bool {
    compare(left, CompareType::Equal, right) == Value::Boolean(true)
}

/// The amounts of the plan: decimals with two digits after the point.
pub open spec fn amount_numbers() -> NumberType {
    NumberType::Decimal { precision: 8, scale: 2 }
}

/// A value less what was returned of it, which is `nothing` if no return says.
pub open spec fn find_unreturned(
    value: Value,
    returned: Value,
    nothing: Value,
    result: NumberType,
) -> Value {
    calculate(
        value,
        ArithmeticOperator::Subtract,
        if returned != Value::Null {
            returned
        } else {
            nothing
        },
        result,
    )
}

/// What the plan has of a sale of an item on a date.
pub open spec fn date_sale(sale: Row, item: Row, date: Row) -> Row {
    seq![sale[0], sale[2], sale[3], sale[4], item[2], item[3], item[4], item[5], date[1]]
}

/// Whether the plan joins a sale with an item and a date.
pub open spec fn is_sold(sale: Row, item: Row, date: Row, category: Value) -> bool {
    &&& are_same(item[1], category)
    &&& are_same(sale[0], item[0])
    &&& are_same(sale[1], date[0])
}

/// Whether a return is of the order and the item of a dated sale.
pub open spec fn is_return_of(dated: Row, returned: Row) -> bool {
    are_same(dated[1], returned[0]) && are_same(dated[0], returned[1])
}

/// Whether a dated sale has a return.
pub open spec fn has_return(dated: Row, returns: Rows) -> bool {
    exists|returned: Row| #[trigger] returns.count(returned) > 0 && is_return_of(dated, returned)
}

/// The detail of a dated sale of which this quantity and this amount were returned.
pub open spec fn detail_of(
    dated: Row,
    returned_quantity: Value,
    returned_amount: Value,
    no_quantity: Value,
    no_amount: Value,
) -> Row {
    seq![
        dated[8],
        dated[4],
        dated[5],
        dated[6],
        dated[7],
        find_unreturned(dated[2], returned_quantity, no_quantity, int32_numbers()),
        find_unreturned(dated[3], returned_amount, no_amount, amount_numbers()),
    ]
}

/// Whether `detail` is one of the details of a dated sale.
pub open spec fn is_detail_of(
    detail: Row,
    dated: Row,
    returns: Rows,
    no_quantity: Value,
    no_amount: Value,
) -> bool {
    if has_return(dated, returns) {
        exists|returned: Row| #[trigger]
            returns.count(returned) > 0 && is_return_of(dated, returned) && detail == detail_of(
                dated,
                returned[2],
                returned[3],
                no_quantity,
                no_amount,
            )
    } else {
        detail == detail_of(dated, Value::Null, Value::Null, no_quantity, no_amount)
    }
}

/// One condition is all conditions.
pub proof fn one_condition_is_all(condition: Expression, row: Row)
    ensures
        passes_all(seq![condition], row) == (evaluate(condition, row) == Value::Boolean(true)),
{
    let conditions = seq![condition];
    assert(conditions[0] == condition);
}

/// Comparing two columns compares their values.
pub proof fn columns_are_compared(left: int, right: int, row: Row)
    ensures
        evaluate(are_equal(left, right), row) == compare(row[left], CompareType::Equal, row[right]),
{
    reveal_with_fuel(evaluate, 2);
}

/// Comparing a column with a constant compares its value.
pub proof fn column_is_compared(column: int, value: Value, row: Row)
    ensures
        evaluate(is_value_of(column, Expression::Constant(value)), row) == compare(
            row[column],
            CompareType::Equal,
            value,
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// The first value that is not NULL, of a column and a constant.
proof fn unreturned_is_calculated(
    value: int,
    returned: int,
    nothing: Value,
    result: NumberType,
    row: Row,
)
    ensures
        evaluate(less_returned(value, returned, nothing, result), row) == find_unreturned(
            row[value],
            row[returned],
            nothing,
            result,
        ),
{
    reveal_with_fuel(evaluate, 3);
    reveal_with_fuel(find_value, 3);
    let operands = seq![Expression::Column(returned), Expression::Constant(nothing)];
    let values = sql_semantics::sql::expression::evaluate_operands(operands, row);
    assert(values =~= seq![row[returned], nothing]);
    assert(values.drop_first() =~= seq![nothing]);
    assert(values.drop_first().drop_first() =~= Seq::<Value>::empty());
}

/// The key and the ids of an item of the category are kept, and nothing else is.
proof fn kept_items_are_of_the_category(items: Rows, category: Value, kept: Row)
    ensures
        items_in_category(items, category).count(kept) > 0 <==> exists|item: Row| #[trigger]
            items.count(item) > 0 && are_same(item[1], category) && kept == evaluate_each(
                key_and_ids(),
                item,
            ),
{
    let passing = filter(items, is_in_category(category));
    projected_rows_have_sources(passing, key_and_ids(), kept);
    assert forall|item: Row|
        passes_all(is_in_category(category), item) == are_same(item[1], category) by {
        one_condition_is_all(is_value_of(1, Expression::Constant(category)), item);
        column_is_compared(1, category, item);
    }
    if items_in_category(items, category).count(kept) > 0 {
        let item = choose|item: Row| #[trigger]
            passing.count(item) > 0 && evaluate_each(key_and_ids(), item) == kept;
        assert(items.count(item) > 0 && are_same(item[1], category));
    }
    if exists|item: Row| #[trigger]
        items.count(item) > 0 && are_same(item[1], category) && kept == evaluate_each(
            key_and_ids(),
            item,
        ) {
        let item = choose|item: Row| #[trigger]
            items.count(item) > 0 && are_same(item[1], category) && kept == evaluate_each(
                key_and_ids(),
                item,
            );
        assert(passing.count(item) > 0);
    }
}

/// A sale followed by the ids of an item.
spec fn sale_of_item(sale: Row, item: Row) -> Row {
    seq![sale[0], sale[1], sale[2], sale[3], sale[4], item[2], item[3], item[4], item[5]]
}

/// What the plan makes of a sale and the kept values of an item.
proof fn sale_and_item_are_joined(sale: Row, item: Row)
    requires
        sale.len() == 5,
    ensures
        ({
            let pair = sale + evaluate_each(key_and_ids(), item);
            &&& passes_all(is_sale_of_item(), pair) == are_same(sale[0], item[0])
            &&& evaluate_each(sale_with_ids(), pair) == sale_of_item(sale, item)
        }),
{
    let pair = sale + evaluate_each(key_and_ids(), item);
    one_condition_is_all(are_equal(0, 5), pair);
    columns_are_compared(0, 5, pair);
    assert(evaluate_each(sale_with_ids(), pair) =~= sale_of_item(sale, item));
}

/// The sales of items of the category are joined with them, and nothing else is.
proof fn sales_of_items_are_joined(sales: Rows, items: Rows, category: Value, row: Row)
    requires
        have_width(sales, 5),
    ensures
        sales_of_items(sales, items, category).count(row) > 0 <==> exists|sale: Row, item: Row|
            #![trigger sales.count(sale), items.count(item)]
            sales.count(sale) > 0 && items.count(item) > 0 && are_same(item[1], category)
                && are_same(sale[0], item[0]) && row == sale_of_item(sale, item),
{
    let kept_items = items_in_category(items, category);
    let pairs = product(sales, kept_items);
    let joined = filter(pairs, is_sale_of_item());
    projected_rows_have_sources(joined, sale_with_ids(), row);
    if sales_of_items(sales, items, category).count(row) > 0 {
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_with_ids(), pair) == row;
        let (sale, kept) = find_rows_of_pair(sales, kept_items, pair);
        kept_items_are_of_the_category(items, category, kept);
        let item = choose|item: Row| #[trigger]
            items.count(item) > 0 && are_same(item[1], category) && kept == evaluate_each(
                key_and_ids(),
                item,
            );
        sale_and_item_are_joined(sale, item);
        assert(sales.count(sale) > 0 && items.count(item) > 0);
    }
    if exists|sale: Row, item: Row|
        #![trigger sales.count(sale), items.count(item)]
        sales.count(sale) > 0 && items.count(item) > 0 && are_same(item[1], category) && are_same(
            sale[0],
            item[0],
        ) && row == sale_of_item(sale, item) {
        let (sale, item) = choose|sale: Row, item: Row|
            #![trigger sales.count(sale), items.count(item)]
            sales.count(sale) > 0 && items.count(item) > 0 && are_same(item[1], category)
                && are_same(sale[0], item[0]) && row == sale_of_item(sale, item);
        let kept = evaluate_each(key_and_ids(), item);
        kept_items_are_of_the_category(items, category, kept);
        pair_is_in_product(sales, kept_items, sale, kept);
        sale_and_item_are_joined(sale, item);
        assert(joined.count(sale + kept) > 0);
    }
}

/// What the plan makes of a sale with the ids of its item and a date.
proof fn sale_and_date_are_joined(sale: Row, item: Row, date: Row)
    requires
        date.len() == 2,
    ensures
        ({
            let pair = sale_of_item(sale, item) + date;
            &&& passes_all(is_sold_on_date(), pair) == are_same(sale[1], date[0])
            &&& evaluate_each(sale_with_year(), pair) == date_sale(sale, item, date)
        }),
{
    let pair = sale_of_item(sale, item) + date;
    one_condition_is_all(are_equal(1, 9), pair);
    columns_are_compared(1, 9, pair);
    assert(evaluate_each(sale_with_year(), pair) =~= date_sale(sale, item, date));
}

/// The dated sales are the sales of an item of the category on a date.
pub proof fn dated_sales_are_sold(
    sales: Rows,
    items: Rows,
    dates: Rows,
    category: Value,
    dated: Row,
)
    requires
        have_width(sales, 5),
        have_width(dates, 2),
    ensures
        sales_with_years(sales, items, dates, category).count(dated) > 0 <==> exists|
            sale: Row,
            item: Row,
            date: Row,
        |
            #![trigger sales.count(sale), items.count(item), dates.count(date)]
            sales.count(sale) > 0 && items.count(item) > 0 && dates.count(date) > 0 && is_sold(
                sale,
                item,
                date,
                category,
            ) && dated == date_sale(sale, item, date),
{
    let with_ids = sales_of_items(sales, items, category);
    let pairs = product(with_ids, dates);
    let joined = filter(pairs, is_sold_on_date());
    projected_rows_have_sources(joined, sale_with_year(), dated);
    if sales_with_years(sales, items, dates, category).count(dated) > 0 {
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_with_year(), pair) == dated;
        let (with_id, date) = find_rows_of_pair(with_ids, dates, pair);
        sales_of_items_are_joined(sales, items, category, with_id);
        let (sale, item) = choose|sale: Row, item: Row|
            #![trigger sales.count(sale), items.count(item)]
            sales.count(sale) > 0 && items.count(item) > 0 && are_same(item[1], category)
                && are_same(sale[0], item[0]) && with_id == sale_of_item(sale, item);
        sale_and_date_are_joined(sale, item, date);
        assert(sales.count(sale) > 0 && items.count(item) > 0 && dates.count(date) > 0);
    }
    if exists|sale: Row, item: Row, date: Row|
        #![trigger sales.count(sale), items.count(item), dates.count(date)]
        sales.count(sale) > 0 && items.count(item) > 0 && dates.count(date) > 0 && is_sold(
            sale,
            item,
            date,
            category,
        ) && dated == date_sale(sale, item, date) {
        let (sale, item, date) = choose|sale: Row, item: Row, date: Row|
            #![trigger sales.count(sale), items.count(item), dates.count(date)]
            sales.count(sale) > 0 && items.count(item) > 0 && dates.count(date) > 0 && is_sold(
                sale,
                item,
                date,
                category,
            ) && dated == date_sale(sale, item, date);
        let with_id = sale_of_item(sale, item);
        sales_of_items_are_joined(sales, items, category, with_id);
        assert(sales.count(sale) > 0 && items.count(item) > 0);
        pair_is_in_product(with_ids, dates, with_id, date);
        sale_and_date_are_joined(sale, item, date);
        assert(joined.count(with_id + date) > 0);
    }
}

/// The details that the plan makes of dated sales and returns.
pub open spec fn details_of_dated(
    dated_sales: Rows,
    returns: Rows,
    no_quantity: Value,
    no_amount: Value,
) -> Rows {
    project(
        project(
            left_join(dated_sales, returns, is_return_of_sale(), 4),
            sale_with_returned(),
        ),
        detail_columns(no_quantity, no_amount),
    )
}

/// Four times NULL, which stands for the return of a sale that has none.
spec fn no_return() -> Row {
    Seq::new(4, |i: int| Value::Null)
}

/// Whether the plan joins a dated sale with a return.
proof fn return_is_joined(dated: Row, returned: Row)
    requires
        dated.len() == 9,
        returned.len() == 4,
    ensures
        passes_all(is_return_of_sale(), dated + returned) == is_return_of(dated, returned),
{
    let pair = dated + returned;
    let conditions = is_return_of_sale();
    columns_are_compared(1, 9, pair);
    columns_are_compared(0, 10, pair);
    assert(conditions[0] == are_equal(1, 9));
    assert(conditions[1] == are_equal(0, 10));
}

/// What the plan makes of a dated sale followed by a return, or by four times NULL.
proof fn detail_is_calculated(dated: Row, returned: Row, no_quantity: Value, no_amount: Value)
    requires
        dated.len() == 9,
        returned.len() == 4,
    ensures
        evaluate_each(
            detail_columns(no_quantity, no_amount),
            evaluate_each(sale_with_returned(), dated + returned),
        ) == detail_of(dated, returned[2], returned[3], no_quantity, no_amount),
{
    let pair = dated + returned;
    let with_returned = evaluate_each(sale_with_returned(), pair);
    assert(with_returned =~= seq![
        dated[2],
        dated[3],
        dated[4],
        dated[5],
        dated[6],
        dated[7],
        dated[8],
        returned[2],
        returned[3],
    ]);
    unreturned_is_calculated(0, 7, no_quantity, int32_numbers(), with_returned);
    unreturned_is_calculated(1, 8, no_amount, amount_numbers(), with_returned);
    assert(evaluate_each(detail_columns(no_quantity, no_amount), with_returned) =~= detail_of(
        dated,
        returned[2],
        returned[3],
        no_quantity,
        no_amount,
    ));
}

/// Whether one of the returns is joined with a dated sale.
proof fn matches_are_returns(dated: Row, returns: Rows)
    requires
        dated.len() == 9,
        have_width(returns, 4),
    ensures
        has_match(dated, returns, is_return_of_sale()) == has_return(dated, returns),
{
    assert forall|returned: Row| #[trigger] returns.count(returned) > 0 implies passes_all(
        is_return_of_sale(),
        dated + returned,
    ) == is_return_of(dated, returned) by {
        return_is_joined(dated, returned);
    }
    if has_match(dated, returns, is_return_of_sale()) {
        let returned = choose|returned: Row| #[trigger]
            returns.count(returned) > 0 && passes_all(is_return_of_sale(), dated + returned);
        assert(returns.count(returned) > 0 && is_return_of(dated, returned));
    }
    if has_return(dated, returns) {
        let returned = choose|returned: Row| #[trigger]
            returns.count(returned) > 0 && is_return_of(dated, returned);
        assert(returns.count(returned) > 0 && passes_all(is_return_of_sale(), dated + returned));
    }
}

/// The details are those of the dated sales.
pub proof fn details_are_of_dated_sales(
    dated_sales: Rows,
    returns: Rows,
    no_quantity: Value,
    no_amount: Value,
    detail: Row,
)
    requires
        have_width(dated_sales, 9),
        have_width(returns, 4),
    ensures
        details_of_dated(dated_sales, returns, no_quantity, no_amount).count(detail) > 0
            <==> exists|dated: Row| #[trigger]
            dated_sales.count(dated) > 0 && is_detail_of(
                detail,
                dated,
                returns,
                no_quantity,
                no_amount,
            ),
{
    let conditions = is_return_of_sale();
    let pairs = filter(product(dated_sales, returns), conditions);
    let alone = anti_join(dated_sales, returns, conditions);
    let with_nulls = |row: Row| Multiset::singleton(row + no_return());
    let lonely = for_each_row(alone, with_nulls);
    let joined = left_join(dated_sales, returns, conditions, 4);
    assert(joined == pairs.add(lonely));
    let with_returned = project(joined, sale_with_returned());
    let columns = detail_columns(no_quantity, no_amount);
    projected_rows_have_sources(with_returned, columns, detail);
    if details_of_dated(dated_sales, returns, no_quantity, no_amount).count(detail) > 0 {
        let middle = choose|middle: Row| #[trigger]
            with_returned.count(middle) > 0 && evaluate_each(columns, middle) == detail;
        projected_rows_have_sources(joined, sale_with_returned(), middle);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_with_returned(), pair) == middle;
        if pairs.count(pair) > 0 {
            let (dated, returned) = find_rows_of_pair(dated_sales, returns, pair);
            return_is_joined(dated, returned);
            detail_is_calculated(dated, returned, no_quantity, no_amount);
            assert(returns.count(returned) > 0 && is_return_of(dated, returned));
            assert(dated_sales.count(dated) > 0 && is_detail_of(
                detail,
                dated,
                returns,
                no_quantity,
                no_amount,
            ));
        } else {
            created_rows_have_sources(alone, with_nulls, pair);
            let dated = choose|dated: Row| #[trigger]
                alone.count(dated) > 0 && with_nulls(dated).count(pair) > 0;
            assert(pair == dated + no_return());
            matches_are_returns(dated, returns);
            detail_is_calculated(dated, no_return(), no_quantity, no_amount);
            assert(dated_sales.count(dated) > 0 && is_detail_of(
                detail,
                dated,
                returns,
                no_quantity,
                no_amount,
            ));
        }
    }
    if exists|dated: Row| #[trigger]
        dated_sales.count(dated) > 0 && is_detail_of(
            detail,
            dated,
            returns,
            no_quantity,
            no_amount,
        ) {
        let dated = choose|dated: Row| #[trigger]
            dated_sales.count(dated) > 0 && is_detail_of(
                detail,
                dated,
                returns,
                no_quantity,
                no_amount,
            );
        matches_are_returns(dated, returns);
        if has_return(dated, returns) {
            let returned = choose|returned: Row| #[trigger]
                returns.count(returned) > 0 && is_return_of(dated, returned) && detail
                    == detail_of(dated, returned[2], returned[3], no_quantity, no_amount);
            pair_is_in_product(dated_sales, returns, dated, returned);
            return_is_joined(dated, returned);
            detail_is_calculated(dated, returned, no_quantity, no_amount);
            let pair = dated + returned;
            assert(joined.count(pair) > 0);
            source_is_projected(joined, sale_with_returned(), pair);
        } else {
            let pair = dated + no_return();
            assert(alone.count(dated) > 0);
            assert(with_nulls(dated).count(pair) > 0);
            created_rows_have_sources(alone, with_nulls, pair);
            detail_is_calculated(dated, no_return(), no_quantity, no_amount);
            assert(joined.count(pair) > 0);
            source_is_projected(joined, sale_with_returned(), pair);
        }
    }
}

/// The details of a kind of sale are those that are made of its dated sales.
pub proof fn details_of_kind_are_of_dated(
    sales: Rows,
    items: Rows,
    dates: Rows,
    returns: Rows,
    category: Value,
    no_quantity: Value,
    no_amount: Value,
)
    ensures
        details_of_kind(sales, items, dates, returns, category, no_quantity, no_amount)
            == details_of_dated(
            sales_with_years(sales, items, dates, category),
            returns,
            no_quantity,
            no_amount,
        ),
{
}

} // verus!
