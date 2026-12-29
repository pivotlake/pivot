//! The plan with only the customers whose id is not after a bound. Every step keeps the id in a
//! column, joins by it or groups by it, so what it returns then is what it returns for all
//! customers, but for rows with an id after the bound.

use super::column_values::{
    aggregated_have, all_are_wide, all_have, filtered_have, joined_have, projected_are_wide,
    projected_have, united_have,
};
use super::kit_lost_rows::{has_all_but, join_has_all_but};
use super::lost_by_column::{
    aggregated_lose, filtered_lose, is_lost_at, joined_lose, projected_lose, united_lose,
};
use super::plan_parts::{
    Kind, c, customer_and_sale, customer_and_year, four_columns, growing_customers,
    has_wanted_name, id_and_total, is_customer_of_sale, is_equal, is_growing, is_of_first_year,
    is_of_second_year, kind_and_sum, names_and_total, rows_with_four_totals, sales_to,
    sales_with_years, seven_columns, six_of_nine_columns, store_kind, store_totals, sum_and_kind,
    sum_of_paid, web_kind, with_first_web_total, year_totals, year_totals_of,
};
use sql_semantics::facts::sorted_rows::{
    bytes_are_not_before_themselves, different_bytes_are_in_one_order,
};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::value::{Row, Rows, Value, are_bytes_before};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a text that is not after `bound`.
pub open spec fn is_up_to(bound: Seq<u8>) -> spec_fn(Value) -> bool {
    |value: Value| value matches Value::Text(bytes) && !are_bytes_before(bound, bytes)
}

/// True for a text and for NULL.
pub open spec fn is_text_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Text
}

/// True for a text.
pub open spec fn is_text() -> spec_fn(Value) -> bool {
    |value: Value| value is Text
}

/// Whether the text in `column` is not after `bound`.
pub open spec fn is_within(column: int, bound: Seq<u8>) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(c(column)),
            compare_type: CompareType::LessEqual,
            right: Box::new(Expression::Constant(Value::Text(bound))),
        },
    ]
}

/// The customers whose id is not after `bound`.
pub open spec fn first_customers(customers: Rows, bound: Seq<u8>) -> Rows {
    filter(customers, is_within(1, bound))
}

/// A text that is not after the bound passes the comparison with it.
proof fn texts_up_to_bound_pass(value: Value, bound: Seq<u8>)
    requires
        is_up_to(bound)(value),
    ensures
        compare(value, CompareType::LessEqual, Value::Text(bound)) == Value::Boolean(true),
{
    let bytes = value->Text_0;
    if bytes != bound {
        different_bytes_are_in_one_order(bytes, bound);
    }
}

/// A text that passes the comparison with the bound is not after it.
proof fn passing_texts_are_up_to_bound(value: Value, bound: Seq<u8>)
    requires
        is_text_or_null()(value),
        compare(value, CompareType::LessEqual, Value::Text(bound)) == Value::Boolean(true),
    ensures
        is_up_to(bound)(value),
{
    let bytes = value->Text_0;
    if bytes == bound {
        bytes_are_not_before_themselves(bound);
    } else {
        different_bytes_are_in_one_order(bytes, bound);
    }
}

/// A text or NULL that is equal to a text that is not after the bound is such a text too.
proof fn equal_texts_are_both_up_to_bound(value: Value, other: Value, bound: Seq<u8>)
    requires
        compare(value, CompareType::Equal, other) == Value::Boolean(true),
        is_up_to(bound)(value),
        is_text_or_null()(other),
    ensures
        is_up_to(bound)(other),
{
}

/// The first customers are all customers but for some with an id that is not up to the bound.
proof fn first_customers_have_all_but(customers: Rows, bound: Seq<u8>)
    ensures
        has_all_but(
            first_customers(customers, bound),
            customers,
            is_lost_at(1, is_up_to(bound)),
        ),
{
    let kept = first_customers(customers, bound);
    let is_lost = is_lost_at(1, is_up_to(bound));
    assert forall|row: Row| #![trigger customers.count(row)] #![trigger is_lost(row)]
        customers.count(row) > kept.count(row) implies is_lost(row) by {
        if is_up_to(bound)(row[1]) {
            texts_up_to_bound_pass(row[1], bound);
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(is_within(1, bound)[0], row) == Value::Boolean(true));
            assert(passes_all(is_within(1, bound), row));
        }
    }
}

/// The ids of the first customers are not after the bound.
proof fn first_customers_are_up_to_bound(customers: Rows, bound: Seq<u8>)
    requires
        all_have(customers, 1, is_text_or_null()),
    ensures
        all_have(first_customers(customers, bound), 1, is_up_to(bound)),
{
    assert forall|row: Row| #[trigger]
        first_customers(customers, bound).count(row) > 0 implies 0 <= 1 < row.len() && is_up_to(
        bound,
    )(row[1]) by {
        assert(customers.count(row) > 0);
        assert(passes_all(is_within(1, bound), row));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_within(1, bound)[0], row) == Value::Boolean(true));
        passing_texts_are_up_to_bound(row[1], bound);
    }
}

/// The year totals of one kind for the first customers are those for all customers, but for
/// totals of a customer whose id is not up to the bound.
proof fn totals_lose_later_ids(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    kind: Kind,
    bound: Seq<u8>,
)
    requires
        all_have(customers, 1, is_text_or_null()),
        all_are_wide(customers, 8),
    ensures
        has_all_but(
            year_totals_of(first_customers(customers, bound), tables, constants, kind),
            year_totals_of(customers, tables, constants, kind),
            is_lost_at(0, is_up_to(bound)),
        ),
{
    let kept = first_customers(customers, bound);
    let sales = sales_with_years(tables, kind);
    let is_kept = is_up_to(bound);
    let (lost_by_first, lost_by_second) = (is_lost_at(0, is_kept), is_lost_at(1, is_kept));
    first_customers_have_all_but(customers, bound);
    first_customers_are_up_to_bound(customers, bound);
    assert forall|row: Row, other: Row|
        #![trigger customers.count(row), sales.count(other)]
        customers.count(row) > 0 && lost_by_second(row) && sales.count(other) > 0 && passes_all(
            is_customer_of_sale(),
            row + other,
        ) implies lost_by_first(evaluate_each(customer_and_sale(), row + other)) by {
        let pair = row + other;
        assert(row.len() == 8);
        assert(pair[1] == row[1]);
        assert(evaluate_each(customer_and_sale(), pair)[0] == evaluate(
            customer_and_sale()[0],
            pair,
        ));
    }
    join_has_all_but(
        kept,
        customers,
        sales,
        is_customer_of_sale(),
        customer_and_sale(),
        lost_by_second,
        lost_by_first,
    );
    let (sold, all_sold) = (
        sales_to(kept, tables, kind),
        sales_to(customers, tables, kind),
    );
    joined_have(kept, sales, is_customer_of_sale(), 1, is_kept);
    projected_have(
        filter(product(kept, sales), is_customer_of_sale()),
        customer_and_sale(),
        1,
        0,
        is_kept,
    );
    aggregated_lose(sold, all_sold, customer_and_year(), sum_of_paid(), 0, 0, is_kept);
    let (sums, all_sums) = (
        aggregate(sold, customer_and_year(), sum_of_paid()),
        aggregate(all_sold, customer_and_year(), sum_of_paid()),
    );
    projected_lose(sums, all_sums, kind_and_sum(constants, kind), 0, 1, is_kept);
    let (named, all_named) = (
        project(sums, kind_and_sum(constants, kind)),
        project(all_sums, kind_and_sum(constants, kind)),
    );
    filtered_lose(named, all_named, has_wanted_name(constants, kind), lost_by_second);
    let (of_kind, all_of_kind) = (
        filter(named, has_wanted_name(constants, kind)),
        filter(all_named, has_wanted_name(constants, kind)),
    );
    projected_lose(of_kind, all_of_kind, sum_and_kind(), 1, 0, is_kept);
    let (totals, all_totals) = (
        project(of_kind, sum_and_kind()),
        project(all_of_kind, sum_and_kind()),
    );
    filtered_lose(totals, all_totals, seq![kind.wanted], lost_by_first);
    projected_lose(
        filter(totals, seq![kind.wanted]),
        filter(all_totals, seq![kind.wanted]),
        seven_columns(),
        0,
        0,
        is_kept,
    );
    projected_lose(
        project(filter(totals, seq![kind.wanted]), seven_columns()),
        project(filter(all_totals, seq![kind.wanted]), seven_columns()),
        seven_columns(),
        0,
        0,
        is_kept,
    );
}

/// The year totals of one kind have the id of a customer, which is a text or NULL.
proof fn totals_have_ids(customers: Rows, tables: Seq<Rows>, constants: Row, kind: Kind)
    requires
        all_have(customers, 1, is_text_or_null()),
    ensures
        all_have(year_totals_of(customers, tables, constants, kind), 0, is_text_or_null()),
{
    let sales = sales_with_years(tables, kind);
    let is_good = is_text_or_null();
    joined_have(customers, sales, is_customer_of_sale(), 1, is_good);
    projected_have(
        filter(product(customers, sales), is_customer_of_sale()),
        customer_and_sale(),
        1,
        0,
        is_good,
    );
    let sold = sales_to(customers, tables, kind);
    aggregated_have(sold, customer_and_year(), sum_of_paid(), 0, 0, is_good);
    let sums = aggregate(sold, customer_and_year(), sum_of_paid());
    projected_have(sums, kind_and_sum(constants, kind), 0, 1, is_good);
    let named = project(sums, kind_and_sum(constants, kind));
    filtered_have(named, has_wanted_name(constants, kind), 1, is_good);
    let of_kind = filter(named, has_wanted_name(constants, kind));
    projected_have(of_kind, sum_and_kind(), 1, 0, is_good);
    let totals = project(of_kind, sum_and_kind());
    filtered_have(totals, seq![kind.wanted], 0, is_good);
    projected_have(filter(totals, seq![kind.wanted]), seven_columns(), 0, 0, is_good);
    projected_have(
        project(filter(totals, seq![kind.wanted]), seven_columns()),
        seven_columns(),
        0,
        0,
        is_good,
    );
}

/// Some of the year totals, with the id as the first of the columns that are picked: they have
/// all but later ids too, and their ids are texts or NULL.
proof fn picked_totals_lose_later_ids(
    kept: Rows,
    all: Rows,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
    bound: Seq<u8>,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_up_to(bound))),
        all_have(all, 0, is_text_or_null()),
        columns.len() > 0,
        columns[0] == c(0),
    ensures
        has_all_but(
            project(filter(kept, conditions), columns),
            project(filter(all, conditions), columns),
            is_lost_at(0, is_up_to(bound)),
        ),
        all_have(project(filter(all, conditions), columns), 0, is_text_or_null()),
        all_are_wide(project(filter(all, conditions), columns), columns.len() as int),
{
    filtered_lose(kept, all, conditions, is_lost_at(0, is_up_to(bound)));
    projected_lose(filter(kept, conditions), filter(all, conditions), columns, 0, 0, is_up_to(bound));
    filtered_have(all, conditions, 0, is_text_or_null());
    projected_have(filter(all, conditions), columns, 0, 0, is_text_or_null());
    projected_are_wide(filter(all, conditions), columns);
}

/// A join of two inputs by their ids, which are the first column of each, with the id of the
/// left input as the first column of what it returns.
proof fn joined_by_id_lose_later_ids(
    (kept, all): (Rows, Rows),
    (other_kept, other_all): (Rows, Rows),
    width: int,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    bound: Seq<u8>,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_up_to(bound))),
        has_all_but(other_kept, other_all, is_lost_at(0, is_up_to(bound))),
        all_have(all, 0, is_text_or_null()),
        all_have(other_all, 0, is_text_or_null()),
        all_are_wide(all, width),
        conditions.len() > 0,
        conditions[0] == is_equal(0, c(width)),
        outputs.len() > 0,
        outputs[0] == c(0),
    ensures
        has_all_but(
            project(filter(product(kept, other_kept), conditions), outputs),
            project(filter(product(all, other_all), conditions), outputs),
            is_lost_at(0, is_up_to(bound)),
        ),
        all_have(
            project(filter(product(all, other_all), conditions), outputs),
            0,
            is_text_or_null(),
        ),
        all_are_wide(
            project(filter(product(all, other_all), conditions), outputs),
            outputs.len() as int,
        ),
{
    let is_lost = is_lost_at(0, is_up_to(bound));
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), other_all.count(other)]
        all.count(row) > 0 && other_all.count(other) > 0 && (is_lost(row) || is_lost(other))
            && passes_all(conditions, row + other) implies is_lost(
        evaluate_each(outputs, row + other),
    ) by {
        let pair = row + other;
        assert(row.len() == width && 0 < width && 0 < other.len());
        assert(pair[0] == row[0] && pair[width] == other[0]);
        assert(evaluate_each(outputs, pair)[0] == evaluate(outputs[0], pair));
        if is_up_to(bound)(row[0]) {
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(conditions[0], pair) == Value::Boolean(true));
            equal_texts_are_both_up_to_bound(row[0], other[0], bound);
        }
    }
    joined_lose(
        (kept, all, is_lost),
        (other_kept, other_all, is_lost),
        conditions,
        outputs,
        is_lost,
    );
    joined_have(all, other_all, conditions, 0, is_text_or_null());
    projected_have(filter(product(all, other_all), conditions), outputs, 0, 0, is_text_or_null());
    projected_are_wide(filter(product(all, other_all), conditions), outputs);
}

/// The growing customers by fewer year totals are those by all, but for some with later ids.
/// Their ids are texts.
proof fn growing_customers_lose_later_ids(kept: Rows, all: Rows, constants: Row, bound: Seq<u8>)
    requires
        has_all_but(kept, all, is_lost_at(0, is_up_to(bound))),
        all_have(all, 0, is_text_or_null()),
    ensures
        has_all_but(
            growing_customers(kept, constants),
            growing_customers(all, constants),
            is_lost_at(0, is_up_to(bound)),
        ),
        all_have(growing_customers(all, constants), 0, is_text()),
{
    let pick = |totals: Rows, conditions: Seq<Expression>, columns: Seq<Expression>|
        project(filter(totals, conditions), columns);
    let second_store = is_of_second_year(constants, 19, 20);
    let first_store = is_of_first_year(constants, 21, 22);
    let first_web = is_of_first_year(constants, 23, 24);
    let second_web = is_of_second_year(constants, 25, 26);
    picked_totals_lose_later_ids(kept, all, second_store, names_and_total(), bound);
    picked_totals_lose_later_ids(kept, all, first_store, id_and_total(), bound);
    picked_totals_lose_later_ids(kept, all, first_web, id_and_total(), bound);
    picked_totals_lose_later_ids(kept, all, second_web, id_and_total(), bound);
    joined_by_id_lose_later_ids(
        (pick(kept, second_store, names_and_total()), pick(all, second_store, names_and_total())),
        (pick(kept, first_store, id_and_total()), pick(all, first_store, id_and_total())),
        5,
        seq![is_equal(0, c(5))],
        seq![c(0), c(1), c(2), c(3), c(4), c(6)],
        bound,
    );
    joined_by_id_lose_later_ids(
        (store_totals(kept, constants), store_totals(all, constants)),
        (pick(kept, first_web, id_and_total()), pick(all, first_web, id_and_total())),
        6,
        seq![is_equal(0, c(6))],
        seq![c(0), c(1), c(2), c(3), c(4), c(5), c(7)],
        bound,
    );
    joined_by_id_lose_later_ids(
        (with_first_web_total(kept, constants), with_first_web_total(all, constants)),
        (pick(kept, second_web, id_and_total()), pick(all, second_web, id_and_total())),
        7,
        is_growing(constants),
        six_of_nine_columns(),
        bound,
    );
    projected_lose(
        rows_with_four_totals(kept, constants),
        rows_with_four_totals(all, constants),
        four_columns(),
        0,
        0,
        is_up_to(bound),
    );
    assert(growing_customers(kept, constants) == project(
        rows_with_four_totals(kept, constants),
        four_columns(),
    ));

    // A row that passes the comparison of the two ids has an id that is not NULL.
    let pairs = product(
        with_first_web_total(all, constants),
        pick(all, second_web, id_and_total()),
    );
    joined_have(
        with_first_web_total(all, constants),
        pick(all, second_web, id_and_total()),
        is_growing(constants),
        0,
        is_text_or_null(),
    );
    assert forall|pair: Row| #[trigger]
        filter(pairs, is_growing(constants)).count(pair) > 0 implies 0 <= 0 < pair.len()
        && is_text()(pair[0]) by {
        assert(passes_all(is_growing(constants), pair));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_growing(constants)[0], pair) == Value::Boolean(true));
    }
    projected_have(filter(pairs, is_growing(constants)), six_of_nine_columns(), 0, 0, is_text());
    projected_have(rows_with_four_totals(all, constants), four_columns(), 0, 0, is_text());
}

/// The plan for the first customers returns what it returns for all customers, but for rows
/// with an id that is not up to the bound. All ids that the plan returns are texts.
pub proof fn first_customers_lose_later_ids(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
)
    requires
        all_have(customers, 1, is_text_or_null()),
        all_are_wide(customers, 8),
    ensures
        ({
            let first = first_customers(customers, bound);
            has_all_but(
                growing_customers(year_totals(first, first, tables, constants), constants),
                growing_customers(year_totals(customers, customers, tables, constants), constants),
                is_lost_at(0, is_up_to(bound)),
            )
        }),
        all_have(
            growing_customers(year_totals(customers, customers, tables, constants), constants),
            0,
            is_text(),
        ),
{
    let first = first_customers(customers, bound);
    let is_lost = is_lost_at(0, is_up_to(bound));
    let (store, web) = (store_kind(constants), web_kind(constants));
    totals_lose_later_ids(customers, tables, constants, store, bound);
    totals_lose_later_ids(customers, tables, constants, web, bound);
    totals_have_ids(customers, tables, constants, store);
    totals_have_ids(customers, tables, constants, web);
    let (kept_store, all_store) = (
        year_totals_of(first, tables, constants, store),
        year_totals_of(customers, tables, constants, store),
    );
    let (kept_web, all_web) = (
        year_totals_of(first, tables, constants, web),
        year_totals_of(customers, tables, constants, web),
    );
    united_lose(kept_store, all_store, kept_web, all_web, is_lost);
    projected_lose(
        union_all(kept_store, kept_web),
        union_all(all_store, all_web),
        seven_columns(),
        0,
        0,
        is_up_to(bound),
    );
    united_have(all_store, all_web, 0, is_text_or_null());
    projected_have(union_all(all_store, all_web), seven_columns(), 0, 0, is_text_or_null());
    projected_lose(
        project(union_all(kept_store, kept_web), seven_columns()),
        project(union_all(all_store, all_web), seven_columns()),
        seven_columns(),
        0,
        0,
        is_up_to(bound),
    );
    projected_have(
        project(union_all(all_store, all_web), seven_columns()),
        seven_columns(),
        0,
        0,
        is_text_or_null(),
    );
    growing_customers_lose_later_ids(
        year_totals(first, first, tables, constants),
        year_totals(customers, customers, tables, constants),
        constants,
        bound,
    );
}

/// The year totals of one kind have the id, the names and the flag of a customer, which are
/// texts or NULL: `column` is one of the four.
proof fn totals_have_texts(
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
    kind: Kind,
    column: int,
)
    requires
        0 <= column < 4,
        all_have(customers, column + 1, is_text_or_null()),
    ensures
        all_have(year_totals_of(customers, tables, constants, kind), column, is_text_or_null()),
{
    let sales = sales_with_years(tables, kind);
    let is_good = is_text_or_null();
    joined_have(customers, sales, is_customer_of_sale(), column + 1, is_good);
    assert(customer_and_sale()[column] == c(column + 1));
    projected_have(
        filter(product(customers, sales), is_customer_of_sale()),
        customer_and_sale(),
        column + 1,
        column,
        is_good,
    );
    let sold = sales_to(customers, tables, kind);
    assert(customer_and_year()[column] == c(column));
    aggregated_have(sold, customer_and_year(), sum_of_paid(), column, column, is_good);
    let sums = aggregate(sold, customer_and_year(), sum_of_paid());
    assert(kind_and_sum(constants, kind)[column + 1] == c(column));
    projected_have(sums, kind_and_sum(constants, kind), column, column + 1, is_good);
    let named = project(sums, kind_and_sum(constants, kind));
    filtered_have(named, has_wanted_name(constants, kind), column + 1, is_good);
    let of_kind = filter(named, has_wanted_name(constants, kind));
    assert(sum_and_kind()[column] == c(column + 1));
    projected_have(of_kind, sum_and_kind(), column + 1, column, is_good);
    let totals = project(of_kind, sum_and_kind());
    filtered_have(totals, seq![kind.wanted], column, is_good);
    assert(seven_columns()[column] == c(column));
    projected_have(filter(totals, seq![kind.wanted]), seven_columns(), column, column, is_good);
    projected_have(
        project(filter(totals, seq![kind.wanted]), seven_columns()),
        seven_columns(),
        column,
        column,
        is_good,
    );
}

/// The growing customers have the id, the names and the flag of year totals: texts or NULL if
/// those of the totals are. `column` is one of the four.
proof fn growing_have_texts(all: Rows, constants: Row, column: int)
    requires
        0 <= column < 4,
        all_have(all, column, is_text_or_null()),
    ensures
        all_have(growing_customers(all, constants), column, is_text_or_null()),
{
    let is_good = is_text_or_null();
    let pick = |totals: Rows, conditions: Seq<Expression>, columns: Seq<Expression>|
        project(filter(totals, conditions), columns);
    let second_store = is_of_second_year(constants, 19, 20);
    let first_store = is_of_first_year(constants, 21, 22);
    let first_web = is_of_first_year(constants, 23, 24);
    let second_web = is_of_second_year(constants, 25, 26);
    filtered_have(all, second_store, column, is_good);
    assert(names_and_total()[column] == c(column));
    projected_have(filter(all, second_store), names_and_total(), column, column, is_good);
    let second_store_rows = pick(all, second_store, names_and_total());
    let first_store_rows = pick(all, first_store, id_and_total());
    let same_store = seq![is_equal(0, c(5))];
    let store_columns = seq![c(0), c(1), c(2), c(3), c(4), c(6)];
    joined_have(second_store_rows, first_store_rows, same_store, column, is_good);
    assert(store_columns[column] == c(column));
    projected_have(
        filter(product(second_store_rows, first_store_rows), same_store),
        store_columns,
        column,
        column,
        is_good,
    );
    let of_stores = store_totals(all, constants);
    let first_web_rows = pick(all, first_web, id_and_total());
    let same_web = seq![is_equal(0, c(6))];
    let three_columns = seq![c(0), c(1), c(2), c(3), c(4), c(5), c(7)];
    joined_have(of_stores, first_web_rows, same_web, column, is_good);
    assert(three_columns[column] == c(column));
    projected_have(
        filter(product(of_stores, first_web_rows), same_web),
        three_columns,
        column,
        column,
        is_good,
    );
    let with_three = with_first_web_total(all, constants);
    let second_web_rows = pick(all, second_web, id_and_total());
    joined_have(with_three, second_web_rows, is_growing(constants), column, is_good);
    assert(six_of_nine_columns()[column] == c(column));
    projected_have(
        filter(product(with_three, second_web_rows), is_growing(constants)),
        six_of_nine_columns(),
        column,
        column,
        is_good,
    );
    assert(four_columns()[column] == c(column));
    projected_have(rows_with_four_totals(all, constants), four_columns(), column, column, is_good);
}

/// What the plan returns for `customers` has the id, the names and the flag of customers:
/// texts or NULL. `column` is one of the four.
pub proof fn plan_rows_have_texts(customers: Rows, tables: Seq<Rows>, constants: Row, column: int)
    requires
        0 <= column < 4,
        all_have(customers, column + 1, is_text_or_null()),
    ensures
        all_have(
            growing_customers(year_totals(customers, customers, tables, constants), constants),
            column,
            is_text_or_null(),
        ),
{
    let (store, web) = (store_kind(constants), web_kind(constants));
    totals_have_texts(customers, tables, constants, store, column);
    totals_have_texts(customers, tables, constants, web, column);
    let all_store = year_totals_of(customers, tables, constants, store);
    let all_web = year_totals_of(customers, tables, constants, web);
    united_have(all_store, all_web, column, is_text_or_null());
    assert(seven_columns()[column] == c(column));
    projected_have(
        union_all(all_store, all_web),
        seven_columns(),
        column,
        column,
        is_text_or_null(),
    );
    projected_have(
        project(union_all(all_store, all_web), seven_columns()),
        seven_columns(),
        column,
        column,
        is_text_or_null(),
    );
    growing_have_texts(year_totals(customers, customers, tables, constants), constants, column);
}

} // verus!
