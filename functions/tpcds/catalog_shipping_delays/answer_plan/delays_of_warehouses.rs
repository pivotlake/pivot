//! Why the answer can be taken from the warehouses without a name.
//!
//! The answer is in the order of the short name of the warehouse, and a name that is NULL comes
//! before all others. So the plan is first run for the warehouses whose short name is NULL. If
//! they have as many groups as the query returns, every other group of the plan comes after all
//! of them, and the sales of the other warehouses do not have to be read.

use super::column_values::{
    aggregated_are_wide, aggregated_have, all_are_wide, all_have, joined_have,
    joined_have_of_second, projected_are_wide, projected_have,
};
use super::delay_cases::sums_of_cases;
use super::delay_counts::group_columns;
use super::delay_rows::{
    Query, are_date_keys, are_sale_rows, is_sale_row, is_shipped_on, joined_delays,
    no_sales_have_no_delays, sales_from_warehouses, sales_on_dates,
    sales_on_other_dates_do_not_matter, sales_with_names, with_days, with_short_names,
};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::group_lost_rows::{aggregate_returns_row_of_each_group, selection_has_all_but};
use super::keyed_rows::{equal_columns, has_key, is_row_with_key};
use super::kit_call::columns_and_call;
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_by_column::{aggregated_lose, is_lost_at, joined_lose, projected_lose};
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::c;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::sorted_rows::{
    can_be_compared, can_be_ordered, have_comparable_keys, rows_before, the_first_rows_are_enough,
};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{
    evaluate_each, filter, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::order::{SortKey, comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The order of the answer: by the three names, with NULL first.
pub open spec fn delay_order() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(2), is_descending: false, has_nulls_first: true },
    ]
}

/// The groups of the plan for some sales.
pub open spec fn groups_of_sales(query: Query, sales: Rows) -> Rows {
    aggregate(joined_delays(query, sales), group_columns(), sums_of_cases(query.constants))
}

pub open spec fn one_column() -> Seq<Expression> {
    seq![c(0)]
}

pub open spec fn two_columns() -> Seq<Expression> {
    seq![c(0), c(1)]
}

pub open spec fn eight_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(7)]
}

/// Whether the third column is NULL.
pub open spec fn has_no_third() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(2)))]
}

/// The name and the key of the warehouses whose short name is NULL.
pub open spec fn nameless(warehouses: Rows, shorten: PivotFunction) -> Rows {
    project(
        filter(
            project(warehouses, columns_and_call(2, shorten, seq![0usize])),
            has_no_third(),
        ),
        two_columns(),
    )
}

/// The query for the warehouses without a short name alone.
pub open spec fn first_query(query: Query) -> Query {
    Query { warehouses: nameless(query.warehouses, query.shorten), ..query }
}

/// The sales from these warehouses that were shipped in the months.
pub open spec fn first_sales(query: Query, sales: Rows) -> Rows {
    rows_with_keys(
        sales,
        seq![nameless(query.warehouses, query.shorten), query.ship_dates],
        seq![1usize, 0usize],
        seq![1usize, 0usize],
    )
}

/// The groups of the first run.
pub open spec fn first_groups(query: Query, sales: Rows) -> Rows {
    groups_of_sales(first_query(query), first_sales(query, sales))
}

/// The sales on some dates.
pub open spec fn sales_shipped_on(sales: Rows, dates: Rows) -> Rows {
    rows_with_keys(sales, seq![dates], seq![0usize], seq![0usize])
}

/// The dates that the plan is run for again: all of them if the first run has fewer than
/// `least` groups, and else none.
pub open spec fn dates_to_run_again(query: Query, sales: Rows, least: int) -> Rows {
    rows_through_gate(
        query.ship_dates,
        one_column(),
        gate_for(first_groups(query, sales), least, false),
    )
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(query: Query, sales: Rows, least: int) -> Rows {
    let found = first_groups(query, sales);
    union_all(
        rows_through_gate(found, eight_columns(), gate_for(found, least, true)),
        groups_of_sales(query, sales_shipped_on(sales, dates_to_run_again(query, sales, least))),
    )
}

/// True for a text and for NULL.
pub open spec fn is_text_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Text
}

/// True for NULL.
spec fn is_missing() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null
}

/// Whether the short name of a name is NULL.
spec fn has_no_short_name(shorten: PivotFunction) -> spec_fn(Value) -> bool {
    |name: Value| shorten.call(seq![name]) == Value::Null
}

/// What the tables say about the values that are read.
pub open spec fn has_values_of_tables(query: Query, sales: Rows) -> bool {
    &&& are_sale_rows(sales)
    &&& are_date_keys(query.ship_dates)
    &&& all_are_wide(query.warehouses, 2)
    &&& all_are_wide(query.ship_modes, 2)
    &&& all_have(query.ship_modes, 1, is_text_or_null())
    &&& all_are_wide(query.call_centers, 2)
    &&& all_have(query.call_centers, 1, is_text_or_null())
    &&& forall|warehouse: Row| #[trigger]
        query.warehouses.count(warehouse) > 0 ==> warehouse[1] is Integer || warehouse[1]
            == Value::Null
    &&& forall|name: Value| is_text_or_null()(#[trigger] query.shorten.call(seq![name]))
}

/// Computing columns, keeping rows by them, and dropping them again keeps rows of the input.
proof fn rows_are_kept_one_by_one(
    rows: Rows,
    inner: Seq<Expression>,
    conditions: Seq<Expression>,
    outer: Seq<Expression>,
    is_kept: spec_fn(Row) -> bool,
)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> passes_all(conditions, evaluate_each(inner, row)) == is_kept(
                row,
            ) && evaluate_each(outer, evaluate_each(inner, row)) == row,
    ensures
        project(filter(project(rows, inner), conditions), outer) == rows.filter(is_kept),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(project(nothing, inner) == nothing);
        assert(filter(nothing, conditions) =~= nothing);
        assert(project(nothing, outer) == nothing);
        assert(nothing.filter(is_kept) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rest.insert(row) =~= rows);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies rows.count(other)
            > 0 by {}
        rows_are_kept_one_by_one(rest, inner, conditions, outer, is_kept);
        let computed = evaluate_each(inner, row);
        let others = project(rest, inner);
        project_adds_a_row(rest, inner, row);
        if is_kept(row) {
            assert(filter(others.insert(computed), conditions) =~= filter(
                others,
                conditions,
            ).insert(computed));
            project_adds_a_row(filter(others, conditions), outer, computed);
            assert(rows.filter(is_kept) =~= rest.filter(is_kept).insert(row));
        } else {
            assert(filter(others.insert(computed), conditions) =~= filter(others, conditions));
            assert(rows.filter(is_kept) =~= rest.filter(is_kept));
        }
    }
}

proof fn name_is_shortened(shorten: PivotFunction, arguments: Seq<Expression>, row: Row)
    requires
        arguments =~= seq![c(0)],
    ensures
        evaluate(Expression::Call { function: shorten, arguments }, row) == shorten.call(
            seq![row[0]],
        ),
{
    reveal_with_fuel(evaluate, 2);
    reveal_with_fuel(sql_semantics::sql::expression::evaluate_operands, 3);
    assert(arguments[0] == c(0));
    assert(sql_semantics::sql::expression::evaluate_operands(arguments, row) =~= seq![row[0]]);
}

/// The warehouses without a short name are all but those with one.
proof fn nameless_lose_the_named(warehouses: Rows, shorten: PivotFunction)
    requires
        all_are_wide(warehouses, 2),
    ensures
        has_all_but(
            nameless(warehouses, shorten),
            warehouses,
            is_lost_at(0, has_no_short_name(shorten)),
        ),
        all_have(nameless(warehouses, shorten), 0, has_no_short_name(shorten)),
        all_are_wide(nameless(warehouses, shorten), 2),
{
    let inner = columns_and_call(2, shorten, seq![0usize]);
    let is_kept = |row: Row| has_no_short_name(shorten)(row[0]);
    assert forall|row: Row| #[trigger] warehouses.count(row) > 0 implies passes_all(
        has_no_third(),
        evaluate_each(inner, row),
    ) == is_kept(row) && evaluate_each(two_columns(), evaluate_each(inner, row)) == row by {
        let computed = evaluate_each(inner, row);
        assert(read_columns(seq![0usize]) =~= seq![c(0)]);
        name_is_shortened(shorten, read_columns(seq![0usize]), row);
        assert(computed[2] == evaluate(inner[2], row));
        assert(computed[0] == evaluate(inner[0], row));
        assert(computed[1] == evaluate(inner[1], row));
        assert(evaluate_each(two_columns(), computed) =~= row);
        assert(evaluate(has_no_third()[0], computed) == Value::Boolean(
            computed[2] == Value::Null,
        )) by {
            reveal_with_fuel(evaluate, 2);
        }
    }
    rows_are_kept_one_by_one(warehouses, inner, has_no_third(), two_columns(), is_kept);
}

/// The condition of a join of two number columns.
proof fn equal_columns_are_compared(left: int, right: int, pair: Row)
    requires
        passes_all(equal_columns(left, right), pair),
        pair[left] is Integer || pair[left] == Value::Null,
        pair[right] is Integer || pair[right] == Value::Null,
    ensures
        pair[left] == pair[right],
        pair[left] is Integer,
{
    let conditions = equal_columns(left, right);
    assert(evaluate(conditions[0], pair) == Value::Boolean(true));
    reveal_with_fuel(evaluate, 2);
}

/// Whether the warehouse of a sale has a short name, or is none.
spec fn is_from_no_nameless(query: Query) -> spec_fn(Row) -> bool {
    |sale: Row|
        !is_equal_to_a_key(sale[1], nameless(query.warehouses, query.shorten), 1)
}

spec fn six_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5)]
}

/// The first sales, with their dates, are all but those from other warehouses.
proof fn sales_on_dates_lose_others(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        has_all_but(
            sales_on_dates(first_sales(query, sales), query.ship_dates),
            sales_on_dates(sales, query.ship_dates),
            is_from_no_nameless(query),
        ),
{
    let first = nameless(query.warehouses, query.shorten);
    let dates = query.ship_dates;
    let key_rows = seq![first, dates];
    let key_columns = seq![1usize, 0usize];
    let filter_columns = seq![1usize, 0usize];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let kept = first_sales(query, sales);
    let conditions = equal_columns(0, 5);
    assert(key_rows[0] == first && key_rows[1] == dates);
    assert(has_all_but(kept, sales, is_lost)) by {
        assert forall|row: Row| #[trigger] kept.count(row) <= sales.count(row) by {}
        assert forall|row: Row| #[trigger] sales.count(row) > kept.count(row) implies is_lost(
            row,
        ) by {}
    }
    assert(has_all_but(dates, dates, is_never_lost()));
    assert forall|sale: Row, date: Row|
        #![trigger sales.count(sale), dates.count(date)]
        sales.count(sale) > 0 && dates.count(date) > 0 && (is_lost(sale) || is_never_lost()(date))
            && passes_all(conditions, sale + date) implies is_from_no_nameless(query)(
        evaluate_each(six_columns(), sale + date),
    ) by {
        let pair = sale + date;
        assert(is_sale_row(sale));
        assert(pair[0] == sale[0] && pair[1] == sale[1] && pair[5] == date[0]);
        equal_columns_are_compared(0, 5, pair);
        assert(are_equal(date[0], sale[0]));
        equal_values_have_a_key(dates, 0, date, sale[0]);
        assert(evaluate_each(six_columns(), pair)[1] == evaluate(six_columns()[1], pair));
        let place = choose|place: int|
            0 <= place < key_rows.len() && !is_equal_to_a_key(
                sale[filter_columns[place] as int],
                #[trigger] key_rows[place],
                key_columns[place] as int,
            );
        assert(place == 0 || place == 1);
    }
    joined_lose(
        (kept, sales, is_lost),
        (dates, dates, is_never_lost()),
        conditions,
        six_columns(),
        is_from_no_nameless(query),
    );
    assert(six_columns() =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]);
}

/// The sales on the dates still have a number or NULL as their warehouse.
proof fn sales_on_dates_have_warehouses(sales: Rows, dates: Rows)
    requires
        are_sale_rows(sales),
    ensures
        forall|sale: Row| #[trigger]
            sales_on_dates(sales, dates).count(sale) > 0 ==> sale.len() == 6 && (
            sale[1] is Integer || sale[1] == Value::Null),
{
    let is_good = |value: Value| value is Integer || value == Value::Null;
    let pairs = filter(product(sales, dates), equal_columns(0, 5));
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies 0 <= 1 < sale.len()
        && is_good(sale[1]) by {
        assert(is_sale_row(sale));
    }
    joined_have(sales, dates, equal_columns(0, 5), 1, is_good);
    projected_have(pairs, six_columns(), 1, 1, is_good);
    projected_are_wide(pairs, six_columns());
    assert(six_columns() =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]);
}

spec fn warehouse_outputs() -> Seq<Expression> {
    seq![c(0), c(2), c(4), c(5), c(6)]
}

spec fn name_outputs() -> Seq<Expression> {
    seq![c(0), c(1), c(3), c(4), c(6)]
}

/// With the names of their warehouses, the sales are all but those with a short name.
proof fn sales_from_warehouses_lose_others(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        ({
            let first = first_query(query);
            has_all_but(
                sales_from_warehouses(
                    first.warehouses,
                    sales_on_dates(first_sales(query, sales), query.ship_dates),
                ),
                sales_from_warehouses(
                    query.warehouses,
                    sales_on_dates(sales, query.ship_dates),
                ),
                is_lost_at(0, has_no_short_name(query.shorten)),
            )
        }),
{
    let first = nameless(query.warehouses, query.shorten);
    let all = query.warehouses;
    let is_good = has_no_short_name(query.shorten);
    let kept_sales = sales_on_dates(first_sales(query, sales), query.ship_dates);
    let all_sales = sales_on_dates(sales, query.ship_dates);
    let conditions = equal_columns(1, 3);
    nameless_lose_the_named(all, query.shorten);
    sales_on_dates_lose_others(query, sales);
    sales_on_dates_have_warehouses(sales, query.ship_dates);
    assert forall|warehouse: Row, sale: Row|
        #![trigger all.count(warehouse), all_sales.count(sale)]
        all.count(warehouse) > 0 && all_sales.count(sale) > 0 && (is_lost_at(0, is_good)(
            warehouse,
        ) || is_from_no_nameless(query)(sale)) && passes_all(
            conditions,
            warehouse + sale,
        ) implies is_lost_at(0, is_good)(
        evaluate_each(warehouse_outputs(), warehouse + sale),
    ) by {
        let pair = warehouse + sale;
        assert(warehouse.len() == 2);
        assert(pair[0] == warehouse[0] && pair[1] == warehouse[1] && pair[3] == sale[1]);
        equal_columns_are_compared(1, 3, pair);
        assert(evaluate_each(warehouse_outputs(), pair)[0] == evaluate(
            warehouse_outputs()[0],
            pair,
        ));
        if is_good(warehouse[0]) {
            assert(first.count(warehouse) > 0);
            assert(are_equal(warehouse[1], sale[1]));
            equal_values_have_a_key(first, 1, warehouse, sale[1]);
        }
    }
    joined_lose(
        (first, all, is_lost_at(0, is_good)),
        (kept_sales, all_sales, is_from_no_nameless(query)),
        conditions,
        warehouse_outputs(),
        is_lost_at(0, is_good),
    );
    assert(warehouse_outputs() =~= seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
    ]);
}

/// A join with the names of ship modes or call centers keeps the names of the warehouses.
proof fn sales_with_names_lose_others(
    kept: Rows,
    all: Rows,
    names: Rows,
    is_good: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_good)),
        all_are_wide(all, 5),
    ensures
        has_all_but(
            sales_with_names(kept, names),
            sales_with_names(all, names),
            is_lost_at(0, is_good),
        ),
{
    let conditions = equal_columns(2, 5);
    assert(has_all_but(names, names, is_never_lost()));
    assert forall|sale: Row, name: Row|
        #![trigger all.count(sale), names.count(name)]
        all.count(sale) > 0 && names.count(name) > 0 && (is_lost_at(0, is_good)(sale)
            || is_never_lost()(name)) && passes_all(conditions, sale + name) implies is_lost_at(
        0,
        is_good,
    )(evaluate_each(name_outputs(), sale + name)) by {
        let pair = sale + name;
        assert(pair[0] == sale[0]);
        assert(evaluate_each(name_outputs(), pair)[0] == evaluate(name_outputs()[0], pair));
    }
    joined_lose(
        (kept, all, is_lost_at(0, is_good)),
        (names, names, is_never_lost()),
        conditions,
        name_outputs(),
        is_lost_at(0, is_good),
    );
    names_are_the_outputs();
}

proof fn names_are_the_outputs()
    ensures
        name_outputs() == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(6),
        ],
{
}

/// The first five columns of a sale with its short name.
spec fn short_name_outputs(shorten: PivotFunction) -> Seq<Expression> {
    seq![
        Expression::Call { function: shorten, arguments: seq![Expression::Column(0)] },
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// Where a short name is NULL after it is computed, it was one of a name without a short name.
proof fn short_names_lose_others(kept: Rows, all: Rows, shorten: PivotFunction)
    requires
        has_all_but(kept, all, is_lost_at(0, has_no_short_name(shorten))),
        all_have(kept, 0, has_no_short_name(shorten)),
    ensures
        has_all_but(
            with_short_names(kept, shorten),
            with_short_names(all, shorten),
            is_lost_at(0, is_missing()),
        ),
        all_have(with_short_names(kept, shorten), 0, is_missing()),
{
    let outputs = short_name_outputs(shorten);
    let is_good = has_no_short_name(shorten);
    let no_conditions = Seq::<Expression>::empty();
    assert forall|row: Row| #[trigger] evaluate_each(outputs, row)[0] == shorten.call(
        seq![row[0]],
    ) by {
        name_is_shortened(shorten, seq![Expression::Column(0)], row);
        assert(evaluate_each(outputs, row)[0] == evaluate(outputs[0], row));
    }
    assert(filter(kept, no_conditions) =~= kept);
    assert(filter(all, no_conditions) =~= all);
    selection_has_all_but(
        kept,
        all,
        no_conditions,
        outputs,
        is_lost_at(0, is_good),
        is_lost_at(0, is_missing()),
    );
    let shortened = with_short_names(kept, shorten);
    projected_are_wide(kept, outputs);
    assert forall|row: Row| #[trigger] shortened.count(row) > 0 implies 0 <= 0 < row.len()
        && is_missing()(row[0]) by {
        sql_semantics::facts::projected_rows::projected_row_has_a_source(kept, outputs, row);
        let source = choose|source: Row| #[trigger]
            kept.count(source) > 0 && evaluate_each(outputs, source) == row;
        assert(is_good(source[0]));
    }
}

/// The sales with all their names, before the names of the warehouses are shortened.
spec fn sales_with_all_names(query: Query, sales: Rows) -> Rows {
    sales_with_names(
        sales_with_names(
            sales_from_warehouses(query.warehouses, sales_on_dates(sales, query.ship_dates)),
            query.ship_modes,
        ),
        query.call_centers,
    )
}

proof fn sales_with_all_names_lose_others(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        has_all_but(
            sales_with_all_names(first_query(query), first_sales(query, sales)),
            sales_with_all_names(query, sales),
            is_lost_at(0, has_no_short_name(query.shorten)),
        ),
{
    let first = first_query(query);
    let is_good = has_no_short_name(query.shorten);
    let kept_dates = sales_on_dates(first_sales(query, sales), query.ship_dates);
    let all_dates = sales_on_dates(sales, query.ship_dates);
    let kept = sales_from_warehouses(first.warehouses, kept_dates);
    let all = sales_from_warehouses(query.warehouses, all_dates);
    sales_from_warehouses_lose_others(query, sales);
    projected_are_wide(
        filter(product(query.warehouses, all_dates), equal_columns(1, 3)),
        warehouse_outputs(),
    );
    assert(all_are_wide(all, 5));
    sales_with_names_lose_others(kept, all, query.ship_modes, is_good);
    names_are_the_outputs();
    projected_are_wide(
        filter(product(all, query.ship_modes), equal_columns(2, 5)),
        name_outputs(),
    );
    sales_with_names_lose_others(
        sales_with_names(kept, query.ship_modes),
        sales_with_names(all, query.ship_modes),
        query.call_centers,
        is_good,
    );
}

/// The names of the first run have no short names.
proof fn first_names_have_no_short_names(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        all_have(
            sales_with_all_names(first_query(query), sales),
            0,
            has_no_short_name(query.shorten),
        ),
{
    let first = first_query(query);
    let is_good = has_no_short_name(query.shorten);
    let on_dates = sales_on_dates(sales, query.ship_dates);
    let from_warehouses = sales_from_warehouses(first.warehouses, on_dates);
    let with_modes = sales_with_names(from_warehouses, query.ship_modes);
    nameless_lose_the_named(query.warehouses, query.shorten);
    joined_have(first.warehouses, on_dates, equal_columns(1, 3), 0, is_good);
    projected_have(
        filter(product(first.warehouses, on_dates), equal_columns(1, 3)),
        warehouse_outputs(),
        0,
        0,
        is_good,
    );
    assert(all_have(from_warehouses, 0, is_good));
    names_are_the_outputs();
    joined_have(from_warehouses, query.ship_modes, equal_columns(2, 5), 0, is_good);
    projected_have(
        filter(product(from_warehouses, query.ship_modes), equal_columns(2, 5)),
        name_outputs(),
        0,
        0,
        is_good,
    );
    assert(all_have(with_modes, 0, is_good));
    joined_have(with_modes, query.call_centers, equal_columns(2, 5), 0, is_good);
    projected_have(
        filter(product(with_modes, query.call_centers), equal_columns(2, 5)),
        name_outputs(),
        0,
        0,
        is_good,
    );
}

spec fn day_outputs() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Arithmetic {
            left: Box::new(Expression::Column(1)),
            operator: sql_semantics::sql::number::ArithmeticOperator::Subtract,
            right: Box::new(Expression::Column(2)),
            result: sql_semantics::sql::number::NumberType::Integer {
                smallest: i32::MIN as int,
                largest: i32::MAX as int,
            },
        },
    ]
}

/// The groups of the first run have a NULL name, and all groups of the plan that it does not
/// have have another one.
proof fn first_groups_lose_the_named(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        has_all_but(
            first_groups(query, sales),
            groups_of_sales(query, sales),
            is_lost_at(0, is_missing()),
        ),
        all_have(first_groups(query, sales), 0, is_missing()),
{
    let first = first_query(query);
    let some = first_sales(query, sales);
    assert(are_sale_rows(some)) by {
        assert forall|sale: Row| #[trigger] some.count(sale) > 0 implies is_sale_row(sale) by {
            assert(sales.count(sale) > 0);
        }
    }
    let kept = sales_with_all_names(first, some);
    let all = sales_with_all_names(query, sales);
    sales_with_all_names_lose_others(query, sales);
    assert(has_values_of_tables(query, some));
    first_names_have_no_short_names(query, some);
    short_names_lose_others(kept, all, query.shorten);
    let (kept_short, all_short) = (
        with_short_names(kept, query.shorten),
        with_short_names(all, query.shorten),
    );
    projected_lose(kept_short, all_short, day_outputs(), 0, 0, is_missing());
    projected_have(kept_short, day_outputs(), 0, 0, is_missing());
    let (kept_days, all_days) = (with_days(kept_short), with_days(all_short));
    assert(kept_days == joined_delays(first, some));
    assert(all_days == joined_delays(query, sales));
    let functions = sums_of_cases(query.constants);
    aggregated_lose(kept_days, all_days, group_columns(), functions, 0, 0, is_missing());
    aggregated_have(kept_days, group_columns(), functions, 0, 0, is_missing());
}

/// The three names of the groups are texts or NULL.
proof fn groups_have_names(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        all_have(groups_of_sales(query, sales), 0, is_text_or_null()),
        all_have(groups_of_sales(query, sales), 1, is_text_or_null()),
        all_have(groups_of_sales(query, sales), 2, is_text_or_null()),
{
    let is_good = is_text_or_null();
    let on_dates = sales_on_dates(sales, query.ship_dates);
    let from_warehouses = sales_from_warehouses(query.warehouses, on_dates);
    let with_modes = sales_with_names(from_warehouses, query.ship_modes);
    let all = sales_with_names(with_modes, query.call_centers);
    names_are_the_outputs();
    projected_are_wide(
        filter(product(query.warehouses, on_dates), equal_columns(1, 3)),
        warehouse_outputs(),
    );
    let mode_pairs = filter(product(from_warehouses, query.ship_modes), equal_columns(2, 5));
    joined_have_of_second(
        from_warehouses,
        query.ship_modes,
        equal_columns(2, 5),
        5,
        1,
        is_good,
    );
    projected_have(mode_pairs, name_outputs(), 6, 4, is_good);
    projected_are_wide(mode_pairs, name_outputs());
    let center_pairs = filter(product(with_modes, query.call_centers), equal_columns(2, 5));
    joined_have(with_modes, query.call_centers, equal_columns(2, 5), 4, is_good);
    joined_have_of_second(with_modes, query.call_centers, equal_columns(2, 5), 5, 1, is_good);
    projected_have(center_pairs, name_outputs(), 4, 3, is_good);
    projected_have(center_pairs, name_outputs(), 6, 4, is_good);
    let outputs = short_name_outputs(query.shorten);
    let short = with_short_names(all, query.shorten);
    projected_have(all, outputs, 3, 3, is_good);
    projected_have(all, outputs, 4, 4, is_good);
    projected_are_wide(all, outputs);
    assert forall|row: Row| #[trigger] short.count(row) > 0 implies 0 <= 0 < row.len() && is_good(
        row[0],
    ) by {
        sql_semantics::facts::projected_rows::projected_row_has_a_source(all, outputs, row);
        let source = choose|source: Row| #[trigger]
            all.count(source) > 0 && evaluate_each(outputs, source) == row;
        name_is_shortened(query.shorten, seq![Expression::Column(0)], source);
        assert(evaluate_each(outputs, source)[0] == evaluate(outputs[0], source));
    }
    projected_have(short, day_outputs(), 0, 0, is_good);
    projected_have(short, day_outputs(), 3, 1, is_good);
    projected_have(short, day_outputs(), 4, 2, is_good);
    let days = with_days(short);
    let functions = sums_of_cases(query.constants);
    aggregated_have(days, group_columns(), functions, 0, 0, is_good);
    aggregated_have(days, group_columns(), functions, 1, 1, is_good);
    aggregated_have(days, group_columns(), functions, 2, 2, is_good);
}

/// The groups of the plan can be put in the order of the answer.
proof fn groups_can_be_ordered(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        can_be_ordered(groups_of_sales(query, sales), delay_order()),
{
    let keys = delay_order();
    let groups = groups_of_sales(query, sales);
    groups_have_names(query, sales);
    assert forall|row: Row, other: Row|
        #![trigger groups.count(row), groups.count(other)]
        groups.count(row) > 0 && groups.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert(is_text_or_null()(row[0]) && is_text_or_null()(other[0]));
        assert(is_text_or_null()(row[1]) && is_text_or_null()(other[1]));
        assert(is_text_or_null()(row[2]) && is_text_or_null()(other[2]));
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
}

/// The first groups of the first run are the first of the plan, if there are enough.
proof fn first_groups_are_enough(
    query: Query,
    sales: Rows,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_values_of_tables(query, sales),
        0 <= row_count,
        0 <= skipped,
        first_groups(query, sales).len() >= row_count + skipped,
        limit(
            sort(first_groups(query, sales), delay_order()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(groups_of_sales(query, sales), delay_order()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let keys = delay_order();
    let found = first_groups(query, sales);
    let all = groups_of_sales(query, sales);
    first_groups_lose_the_named(query, sales);
    groups_can_be_ordered(query, sales);
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(is_lost_at(0, is_missing())(row));
        assert forall|other: Row| #[trigger] found.count(other) <= before.count(other) by {
            if found.count(other) > 0 {
                assert(found.count(other) <= all.count(other));
                assert(is_missing()(other[0]));
                assert(evaluate(keys[0].expression, other) == other[0]);
                assert(evaluate(keys[0].expression, row) == row[0]);
                assert(comes_before(keys, other, row));
            }
        }
        assert(found.add(before.sub(found)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

/// Without dates there is no group.
proof fn no_dates_have_no_groups(query: Query, sales: Rows)
    ensures
        groups_of_sales(query, sales_shipped_on(sales, Multiset::empty())) == Multiset::<
            Row,
        >::empty(),
{
    let none = Multiset::<Row>::empty();
    let key_rows = seq![none];
    let shipped = sales_shipped_on(sales, none);
    assert forall|sale: Row| #[trigger] shipped.count(sale) == 0 by {
        assert(!is_equal_to_a_key(sale[seq![0usize][0] as int], key_rows[0], 0));
        assert(has_key_of_no_row(key_rows, seq![0usize], seq![0usize])(sale));
    }
    assert(shipped =~= none);
    no_sales_have_no_delays(query);
    let functions = sums_of_cases(query.constants);
    let groups = aggregate(none, group_columns(), functions);
    assert forall|row: Row| #[trigger] groups.count(row) == 0 by {
        aggregate_returns_row_of_each_group(none, group_columns(), functions, row);
    }
    assert(groups =~= none);
}

/// The sales on the dates of the months are all that the plan uses.
proof fn sales_on_all_dates_have_all_groups(query: Query, sales: Rows)
    requires
        has_values_of_tables(query, sales),
    ensures
        groups_of_sales(query, sales_shipped_on(sales, query.ship_dates)) == groups_of_sales(
            query,
            sales,
        ),
{
    let dates = query.ship_dates;
    let some = sales_shipped_on(sales, dates);
    let key_rows = seq![dates];
    let is_lost = has_key_of_no_row(key_rows, seq![0usize], seq![0usize]);
    assert(some.subset_of(sales));
    let shipped = sales.filter(is_shipped_on(dates));
    assert forall|sale: Row| #[trigger] shipped.count(sale) <= some.count(sale) by {
        if shipped.count(sale) > 0 {
            let key = sale[0]->Integer_0;
            assert(has_key(dates, 0, key));
            let date = choose|date: Row| is_row_with_key(dates, 0, key, date);
            assert(are_equal(date[0], sale[0]));
            equal_values_have_a_key(dates, 0, date, sale[0]);
            assert(!is_lost(sale));
        }
    }
    sales_on_other_dates_do_not_matter(query, some, sales);
}

/// The first of the rows that the chain sorts are the first of the plan.
pub proof fn sorted_rows_give_the_answer(
    query: Query,
    sales: Rows,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_values_of_tables(query, sales),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(rows_to_sort(query, sales, row_count + skipped), delay_order()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(groups_of_sales(query, sales), delay_order()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let found = first_groups(query, sales);
    let all = groups_of_sales(query, sales);
    let sorted = rows_to_sort(query, sales, least);
    one_gate_is_open(found, least, true);
    one_gate_is_open(found, least, false);
    if found.len() >= least {
        aggregated_are_wide(
            joined_delays(first_query(query), first_sales(query, sales)),
            group_columns(),
            sums_of_cases(query.constants),
        );
        open_gate_lets_rows_through(found, eight_columns());
        closed_gate_lets_no_row_through(query.ship_dates, one_column());
        no_dates_have_no_groups(query, sales);
        assert(sorted =~= found);
        first_groups_are_enough(query, sales, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, eight_columns());
        open_gate_lets_rows_through(query.ship_dates, one_column());
        sales_on_all_dates_have_all_groups(query, sales);
        assert(sorted =~= all);
    }
}

} // verus!
