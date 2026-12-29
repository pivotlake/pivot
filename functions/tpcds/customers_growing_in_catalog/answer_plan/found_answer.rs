//! What the chain sorts, and why the first of those rows are the first of the plan's rows: it
//! is the rows that were found for the first customers if those are enough, and the rows for
//! all customers if they are not. Either way the totals that were added up are right totals
//! of the plan, next to totals that the plan does not read.

use super::column_values::{all_are_wide, all_have};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::first_rows::found_rows_are_enough;
use super::growing_customers::{growing_customers, name_columns};
use super::kit_lost_rows::has_all_but;
use super::later_ids::{
    first_customers, first_customers_are_up_to_bound, first_customers_have_all_but, is_text,
    is_text_or_null, is_up_to, is_within,
};
use super::lost_by_column::is_lost_at;
use super::lost_ids::{
    growing_customers_are_wide, growing_customers_lose_ids, growing_have_texts, united_year_rows,
    united_year_rows_have_texts, united_year_rows_lose_ids,
};
use super::more_totals::{find_totals_of_all_years, is_named_year_row, year_rows_lose_other_ids};
use super::plan_parts::c;
use super::plan_shape::{
    by_names, customer_columns, customer_sales_of_tables, date_columns, sale_columns,
};
use super::possible_totals::is_right_output;
use super::six_families::{
    are_plan_constants, checked_type_of, constants_fit, divisor_of, needed, type_of, year_rows,
};
use super::sold_rows::{
    are_read_rows_typed, read_customers, read_dates, read_sales, sold_in_all_years,
    sold_in_two_years,
};
use super::year_row_chains::year_rows_are_united;
use super::year_rows::rows_of_type;
use super::year_totals::{by_customer_and_year, half_sums};
use sql_semantics::examples::scan_table::a_scan_is_a_projection;
use sql_semantics::facts::sorted_rows::{can_be_compared, can_be_ordered, have_comparable_keys};
use sql_semantics::query::table_rows;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{filter, union_all};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The eight columns of a customer.
pub open spec fn eight_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(7)]
}

/// The four columns of a row that the plan returns.
pub open spec fn four_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3)]
}

/// Whether `totals` has right totals of each kind of sale in the two years to `customers`.
pub open spec fn are_totals_of(
    totals: Seq<Rows>,
    customers: Rows,
    tables: Seq<Rows>,
    constants: Row,
) -> bool {
    &&& totals.len() == 3
    &&& forall|kind: int|
        0 <= kind < 3 ==> is_right_output(
            sold_in_two_years(customers, tables, constants, kind),
            by_customer_and_year(),
            half_sums(divisor_of(constants, kind)),
            #[trigger] totals[kind],
        )
}

/// Whether `totals` has right totals of each kind of sale, as the plan adds them up.
pub open spec fn are_totals_of_plan(totals: Seq<Rows>, tables: Seq<Rows>, constants: Row) -> bool {
    &&& totals.len() == 3
    &&& forall|kind: int|
        0 <= kind < 3 ==> is_right_output(
            sold_in_all_years(tables, kind),
            by_customer_and_year(),
            half_sums(divisor_of(constants, kind)),
            #[trigger] totals[kind],
        )
}

/// The customers that the plan returns for some totals.
pub open spec fn growing_by(totals: Seq<Rows>, constants: Row) -> Rows {
    growing_customers(year_rows(totals, constants), constants)
}

/// The year rows of a kind for some totals.
pub open spec fn year_rows_of_kind(totals: Rows, constants: Row, kind: int) -> Rows {
    rows_of_type(
        totals,
        type_of(constants, kind),
        checked_type_of(constants, kind),
        needed(constants, kind),
    )
}

/// Right totals of one kind as the plan adds them up, given right totals `found` of the sales
/// in the two years to the customers `kept`: their year rows have those of the totals that
/// were found, but for rows of ids that are not kept.
proof fn find_totals_of_kind(
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    tables: Seq<Rows>,
    constants: Row,
    kind: int,
    found: Rows,
) -> (all: Rows)
    requires
        are_read_rows_typed(tables),
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= kind < 3,
        has_all_but(kept, read_customers(tables), is_lost_at(1, is_kept)),
        all_have(kept, 1, is_kept),
        is_right_output(
            sold_in_two_years(kept, tables, constants, kind),
            by_customer_and_year(),
            half_sums(divisor_of(constants, kind)),
            found,
        ),
    ensures
        is_right_output(
            sold_in_all_years(tables, kind),
            by_customer_and_year(),
            half_sums(divisor_of(constants, kind)),
            all,
        ),
        has_all_but(
            year_rows_of_kind(found, constants, kind),
            year_rows_of_kind(all, constants, kind),
            is_lost_at(0, is_kept),
        ),
        forall|column: int|
            0 <= column < 4 ==> #[trigger] all_have(
                year_rows_of_kind(all, constants, kind),
                column,
                is_text_or_null(),
            ),
{
    let all = find_totals_of_all_years(
        read_customers(tables),
        kept,
        is_kept,
        read_sales(tables, kind),
        read_dates(tables),
        constants,
        divisor_of(constants, kind),
        found,
    );
    year_rows_lose_other_ids(found, all, is_kept, constants, kind);
    let rows = year_rows_of_kind(all, constants, kind);
    assert forall|column: int| 0 <= column < 4 implies #[trigger] all_have(
        rows,
        column,
        is_text_or_null(),
    ) by {
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies 0 <= column < row.len()
            && is_text_or_null()(row[column]) by {
            assert(is_named_year_row(row, type_of(constants, kind)));
        }
    }
    all
}

/// The plan's year rows for the totals that were found lack only rows of ids that are not
/// kept, if those of each kind do. The ids, the names and the flags of the plan's are texts or
/// NULL, if those of each kind are.
proof fn year_rows_of_found_lose_ids(
    found: Seq<Rows>,
    all: Seq<Rows>,
    is_kept: spec_fn(Value) -> bool,
    constants: Row,
)
    requires
        found.len() == 3,
        all.len() == 3,
        forall|kind: int|
            0 <= kind < 3 ==> has_all_but(
                #[trigger] year_rows_of_kind(found[kind], constants, kind),
                year_rows_of_kind(all[kind], constants, kind),
                is_lost_at(0, is_kept),
            ),
        forall|kind: int, column: int|
            0 <= kind < 3 && 0 <= column < 4 ==> #[trigger] all_have(
                year_rows_of_kind(all[kind], constants, kind),
                column,
                is_text_or_null(),
            ),
    ensures
        has_all_but(
            year_rows(found, constants),
            year_rows(all, constants),
            is_lost_at(0, is_kept),
        ),
        forall|column: int|
            0 <= column < 4 ==> #[trigger] all_have(
                year_rows(all, constants),
                column,
                is_text_or_null(),
            ),
{
    let found_rows = Seq::new(3, |kind: int| year_rows_of_kind(found[kind], constants, kind));
    let all_rows = Seq::new(3, |kind: int| year_rows_of_kind(all[kind], constants, kind));
    assert forall|kind: int| 0 <= kind < 3 implies has_all_but(
        #[trigger] found_rows[kind],
        all_rows[kind],
        is_lost_at(0, is_kept),
    ) by {
        assert(has_all_but(
            year_rows_of_kind(found[kind], constants, kind),
            year_rows_of_kind(all[kind], constants, kind),
            is_lost_at(0, is_kept),
        ));
    }
    united_year_rows_lose_ids(found_rows, all_rows, is_kept);
    year_rows_are_united(found, constants);
    year_rows_are_united(all, constants);
    let rows = year_rows(all, constants);
    assert(rows == united_year_rows(all_rows[0], all_rows[1], all_rows[2]));
    assert(year_rows(found, constants) == united_year_rows(
        found_rows[0],
        found_rows[1],
        found_rows[2],
    ));
    assert forall|column: int| 0 <= column < 4 implies #[trigger] all_have(
        rows,
        column,
        is_text_or_null(),
    ) by {
        assert forall|kind: int| 0 <= kind < 3 implies all_have(
            #[trigger] all_rows[kind],
            column,
            is_text_or_null(),
        ) by {
            assert(all_have(
                year_rows_of_kind(all[kind], constants, kind),
                column,
                is_text_or_null(),
            ));
        }
        united_year_rows_have_texts(all_rows, column);
    }
}

/// The rows that the plan returns can be put in the order of the query: each column that it
/// sorts by is a text or NULL.
proof fn growing_can_be_ordered(rows: Rows, constants: Row)
    requires
        forall|column: int| 0 <= column < 4 ==> #[trigger] all_have(rows, column, is_text_or_null()),
    ensures
        can_be_ordered(growing_customers(rows, constants), by_names()),
{
    let growing = growing_customers(rows, constants);
    let keys = by_names();
    assert forall|column: int| 0 <= column < 4 implies #[trigger] all_have(
        growing,
        column,
        is_text_or_null(),
    ) by {
        assert(all_have(rows, column, is_text_or_null()));
        growing_have_texts(rows, constants, column);
    }
    assert forall|row: Row, other: Row|
        #![trigger growing.count(row), growing.count(other)]
        growing.count(row) > 0 && growing.count(other) > 0 implies have_comparable_keys(
        keys,
        row,
        other,
    ) by {
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, row),
            evaluate(keys[i].expression, other),
        ) by {
            assert(all_have(growing, i, is_text_or_null()));
            assert(keys[i].expression == Expression::Column(i));
            assert(evaluate(keys[i].expression, row) == row[i]);
            assert(evaluate(keys[i].expression, other) == other[i]);
        }
    }
}

/// Right totals of the three kinds as the plan adds them up, given right totals `found` of the
/// sales in the two years to the customers `kept`: the plan returns for them what it returns
/// for the totals that were found, but for rows of ids that are not kept.
pub proof fn find_totals_of_plan(
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    tables: Seq<Rows>,
    constants: Row,
    found: Seq<Rows>,
) -> (all: Seq<Rows>)
    requires
        are_read_rows_typed(tables),
        are_plan_constants(constants),
        constants_fit(constants),
        has_all_but(kept, read_customers(tables), is_lost_at(1, is_kept)),
        all_have(kept, 1, is_kept),
        are_totals_of(found, kept, tables, constants),
    ensures
        are_totals_of_plan(all, tables, constants),
        has_all_but(
            growing_by(found, constants),
            growing_by(all, constants),
            is_lost_at(0, is_kept),
        ),
        all_have(growing_by(all, constants), 0, is_text()),
        all_are_wide(growing_by(all, constants), 4),
        all_are_wide(growing_by(found, constants), 4),
        can_be_ordered(growing_by(all, constants), by_names()),
{
    let store = find_totals_of_kind(kept, is_kept, tables, constants, 0, found[0]);
    let catalog = find_totals_of_kind(kept, is_kept, tables, constants, 1, found[1]);
    let web = find_totals_of_kind(kept, is_kept, tables, constants, 2, found[2]);
    let all = seq![store, catalog, web];
    assert(all[0] == store && all[1] == catalog && all[2] == web);
    year_rows_of_found_lose_ids(found, all, is_kept, constants);
    let rows = year_rows(all, constants);
    assert(all_have(rows, 0, is_text_or_null()));
    growing_customers_lose_ids(year_rows(found, constants), rows, constants, is_kept);
    growing_can_be_ordered(rows, constants);
    all
}

/// The customers that the plan runs for again if too few rows were found: all of them then,
/// and else none.
pub open spec fn customers_to_read_again(
    customers: Rows,
    found: Rows,
    bound: Seq<u8>,
    least: int,
) -> Rows {
    rows_through_gate(customers, eight_columns(), gate_for(found, bound, least, false))
}

/// The rows that the chain sorts: `found` if enough of them have an id up to the bound, and
/// else `found_again`.
pub open spec fn rows_to_sort(found: Rows, found_again: Rows, bound: Seq<u8>, least: int) -> Rows {
    union_all(
        rows_through_gate(found, four_columns(), gate_for(found, bound, least, true)),
        rows_through_gate(found_again, four_columns(), gate_for(found, bound, least, false)),
    )
}

/// True for every value.
pub open spec fn is_any_value() -> spec_fn(Value) -> bool {
    |value: Value| true
}

/// If enough of the rows that were found for the first customers have an id up to the bound,
/// the first of them are the first of the rows that the plan returns for some right totals.
proof fn found_rows_give_the_answer(
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    row_count: int,
    skipped: int,
    found_totals: Seq<Rows>,
    output: Seq<Row>,
) -> (all: Seq<Rows>)
    requires
        are_read_rows_typed(tables),
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= row_count,
        0 <= skipped,
        are_totals_of(
            found_totals,
            first_customers(read_customers(tables), bound),
            tables,
            constants,
        ),
        filter(growing_by(found_totals, constants), is_within(0, bound)).len() >= row_count
            + skipped,
        limit(
            sort(growing_by(found_totals, constants), by_names()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        are_totals_of_plan(all, tables, constants),
        all_are_wide(growing_by(all, constants), 4),
        all_are_wide(growing_by(found_totals, constants), 4),
        limit(
            sort(growing_by(all, constants), by_names()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let customers = read_customers(tables);
    let kept = first_customers(customers, bound);
    assert(all_have(customers, 0int + 1, is_text_or_null()));
    first_customers_have_all_but(customers, bound);
    first_customers_are_up_to_bound(customers, bound);
    let all = find_totals_of_plan(kept, is_up_to(bound), tables, constants, found_totals);
    found_rows_are_enough(
        growing_by(all, constants),
        growing_by(found_totals, constants),
        bound,
        by_names(),
        (row_count, skipped),
        output,
    );
    all
}

/// The rows that were found for all customers are the rows that the plan returns for some
/// right totals.
proof fn rows_of_all_customers_are_the_plans(
    tables: Seq<Rows>,
    constants: Row,
    again_totals: Seq<Rows>,
) -> (all: Seq<Rows>)
    requires
        are_read_rows_typed(tables),
        are_plan_constants(constants),
        constants_fit(constants),
        are_totals_of(again_totals, read_customers(tables), tables, constants),
    ensures
        are_totals_of_plan(all, tables, constants),
        all_are_wide(growing_by(all, constants), 4),
        growing_by(all, constants) == growing_by(again_totals, constants),
{
    let customers = read_customers(tables);
    assert(has_all_but(customers, customers, is_lost_at(1, is_any_value())));
    assert(all_have(customers, 1, is_any_value()));
    let all = find_totals_of_plan(customers, is_any_value(), tables, constants, again_totals);
    assert(growing_by(again_totals, constants) =~= growing_by(all, constants));
    all
}

/// The first of the rows that the chain sorts are the first of the rows that the plan returns
/// for some right totals, which are returned.
pub proof fn sorted_rows_give_the_answer(
    tables: Seq<Rows>,
    constants: Row,
    bound: Seq<u8>,
    row_count: int,
    skipped: int,
    found_totals: Seq<Rows>,
    again_totals: Seq<Rows>,
    output: Seq<Row>,
) -> (all: Seq<Rows>)
    requires
        are_read_rows_typed(tables),
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= row_count,
        0 <= skipped,
        are_totals_of(
            found_totals,
            first_customers(read_customers(tables), bound),
            tables,
            constants,
        ),
        are_totals_of(
            again_totals,
            customers_to_read_again(
                read_customers(tables),
                growing_by(found_totals, constants),
                bound,
                row_count + skipped,
            ),
            tables,
            constants,
        ),
        limit(
            sort(
                rows_to_sort(
                    growing_by(found_totals, constants),
                    growing_by(again_totals, constants),
                    bound,
                    row_count + skipped,
                ),
                by_names(),
            ),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        are_totals_of_plan(all, tables, constants),
        all_are_wide(growing_by(all, constants), 4),
        limit(
            sort(growing_by(all, constants), by_names()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let customers = read_customers(tables);
    let found = growing_by(found_totals, constants);
    let found_again = growing_by(again_totals, constants);
    let sorted = rows_to_sort(found, found_again, bound, least);
    one_gate_is_open(found, bound, least, true);
    one_gate_is_open(found, bound, least, false);
    if filter(found, is_within(0, bound)).len() >= least {
        closed_gate_lets_no_row_through(found_again, four_columns());
        growing_customers_are_wide(year_rows(found_totals, constants), constants);
        open_gate_lets_rows_through(found, four_columns());
        assert(sorted =~= found);
        found_rows_give_the_answer(tables, constants, bound, row_count, skipped, found_totals, output)
    } else {
        open_gate_lets_rows_through(customers, eight_columns());
        assert(customers_to_read_again(customers, found, bound, least) == customers);
        let all = rows_of_all_customers_are_the_plans(tables, constants, again_totals);
        closed_gate_lets_no_row_through(found, four_columns());
        growing_customers_are_wide(year_rows(again_totals, constants), constants);
        open_gate_lets_rows_through(found_again, four_columns());
        assert(sorted =~= found_again);
        all
    }
}

/// What the plan adds up for a kind of sale is the sales of all years with their customers,
/// as they are named here: the plan reads the customers and the dates once for each kind, from
/// the same tables.
pub proof fn plan_adds_up_sold_rows(row_groups: Seq<Seq<Seq<Row>>>, tables: Seq<Rows>, kind: int)
    requires
        row_groups.len() == 9,
        tables.len() == 9,
        forall|table: int|
            0 <= table < 9 ==> #[trigger] tables[table] == table_rows(row_groups[table]),
        row_groups[3] == row_groups[0],
        row_groups[6] == row_groups[0],
        row_groups[5] == row_groups[2],
        row_groups[8] == row_groups[2],
        0 <= kind < 3,
    ensures
        customer_sales_of_tables(row_groups, kind) == sold_in_all_years(tables, kind),
{
    a_scan_is_a_projection(row_groups[0], customer_columns());
    a_scan_is_a_projection(row_groups[2], date_columns());
    a_scan_is_a_projection(row_groups[3 * kind + 1], sale_columns(kind));
    assert(tables[0] == table_rows(row_groups[0]));
    assert(tables[2] == table_rows(row_groups[2]));
    assert(tables[3 * kind + 1] == table_rows(row_groups[3 * kind + 1]));
    assert(row_groups[3 * kind] == row_groups[0]);
    assert(row_groups[3 * kind + 2] == row_groups[2]);
}

} // verus!
