//! From right totals of the sales of the two years to some customers, to right totals of all
//! sales to all customers: the plan adds those up, and then reads only the totals of the two
//! years. The sales of other years and to other customers are in other groups, so any right
//! totals of them can be put next to the ones that were found. What the plan makes of the
//! totals is then the same, but for rows of the other customers.

use super::column_values::{all_are_wide, all_have, projected_are_wide};
use super::group_lost_rows::{find_source_of_projected_row, selection_has_all_but};
use super::half_amounts::half_amount;
use super::kit_lost_rows::has_all_but;
use super::later_ids::is_text_or_null;
use super::lost_by_column::{is_lost_at, projected_lose};
use super::possible_totals::{
    find_results_of_output, find_some_totals, find_source_of_output_row,
    group_keys_are_keys_of_rows, is_right_output, is_total_of_a_group, rows_with_results,
    separate_groups_have_separate_totals,
};
use super::sale_rows::{
    are_date_rows, are_sale_rows, dates_in_years, dates_of_other_years,
    sales_are_in_the_years_or_not, sales_in_years, sales_of_other_years_are_other_sales,
    sales_of_two_years_are_sales,
};
use super::conditions::year_after;
use super::six_families::{
    are_plan_constants, checked_type_of, constants_fit, needed, needed_is, second_year, type_of,
};
use super::sold_rows::{have_text_names, sold_rows_have_floats};
use super::year_rows::{
    all_seven_columns, has_type, is_total, is_year_row, rows_of_type, seven_columns_are_the_row,
    total_gets_its_type, type_goes_last, type_last_columns, typed_columns,
};
use super::year_totals::{
    are_other_sales, are_sales, by_customer_and_year, customer_sale_columns, customer_sales,
    find_customer_and_sale_of_row, half_sums, has_customer_key, is_sale, is_wanted_year,
};
use sql_semantics::facts::group_bags::share_no_group;
use sql_semantics::facts::joined_rows::{join, join_both_left, join_both_right};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::sql::aggregate::{
    AggregateFunction, are_right_results, can_return, evaluate_group_key, find_group_keys,
};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether the row can be a total: the id, the names and the flag of a customer, three more
/// columns, a year or none, and a float or NULL.
pub open spec fn is_typed_total(row: Row) -> bool {
    &&& row.len() == 9
    &&& is_text_or_null()(row[0]) && is_text_or_null()(row[1])
    &&& is_text_or_null()(row[2]) && is_text_or_null()(row[3])
    &&& row[7] == Value::Null || row[7] is Integer
    &&& is_total(row[8])
}

/// True for a total that is of a customer whose id is not kept, or of another year than the
/// two.
pub open spec fn is_lost_total(
    is_kept: spec_fn(Value) -> bool,
    first_year: Value,
    second_year: Value,
) -> spec_fn(Row) -> bool {
    |row: Row| !is_kept(row[0]) || !is_wanted_year(row[7], first_year, second_year)
}

/// Every row of a right output for a sum of floats is the key of a group with a float or NULL.
proof fn right_output_has_totals_of_groups(
    input: Rows,
    groups: Seq<Expression>,
    argument: Expression,
    output: Rows,
)
    requires
        groups.len() > 0,
        is_right_output(input, groups, seq![AggregateFunction::SumOfFloats(argument)], output),
    ensures
        forall|row: Row| #[trigger] output.count(row) > 0 ==> is_total_of_a_group(row, input, groups),
{
    let functions = seq![AggregateFunction::SumOfFloats(argument)];
    let results = find_results_of_output(input, groups, functions, output);
    assert forall|row: Row| #[trigger] output.count(row) > 0 implies is_total_of_a_group(
        row,
        input,
        groups,
    ) by {
        assert(rows_with_results(input, groups, results).contains(row));
        let source = find_source_of_output_row(input, groups, results, row);
        let key = evaluate_group_key(groups, source);
        group_keys_are_keys_of_rows(input, groups, key);
        assert(find_group_keys(input, groups).contains(key));
        assert(results(key).len() == functions.len());
        assert(can_return(
            functions[0],
            sql_semantics::sql::aggregate::select_group(input, groups, key),
            results(key)[0],
        ));
        assert(key.len() == groups.len());
        assert(row.take(groups.len() as int) =~= key);
        assert(row[groups.len() as int] == results(key)[0]);
    }
}

/// What a total of a group of sales with their customers is made of: a customer and a sale.
proof fn find_parts_of_total(customers: Rows, sales: Rows, row: Row) -> (found: (Row, Row))
    requires
        all_are_wide(customers, 8),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale(sale),
        is_total_of_a_group(row, customer_sales(customers, sales), by_customer_and_year()),
    ensures
        customers.count(found.0) > 0,
        sales.count(found.1) > 0,
        row.len() == 9,
        row[0] == found.0[1] && row[1] == found.0[2] && row[2] == found.0[3] && row[3]
            == found.0[4],
        row[7] == found.1[5],
        is_total(row[8]),
{
    let groups = by_customer_and_year();
    let sold = customer_sales(customers, sales);
    assert(groups.len() == 8);
    let source = choose|source: Row|
        {
            &&& #[trigger] sold.count(source) > 0
            &&& row.len() == groups.len() + 1
            &&& row.take(groups.len() as int) == evaluate_group_key(groups, source)
            &&& row[groups.len() as int] == Value::Null || row[groups.len() as int] is Float
        };
    let (customer, sale) = find_customer_and_sale_of_row(customers, sales, source);
    let key = row.take(8);
    assert(key[0] == row[0] && key[1] == row[1] && key[2] == row[2] && key[3] == row[3] && key[7]
        == row[7]);
    (customer, sale)
}

/// The sales with their customers that are not added up for the totals that were found: those
/// of other years to the customers that are kept, and all sales to the other customers.
pub open spec fn other_sold(customers: Rows, kept: Rows, in_years: Rows, in_others: Rows) -> Rows {
    customer_sales(kept, in_others).add(
        customer_sales(customers.sub(kept), in_years.add(in_others)),
    )
}

/// All sales with their customers are those that were added up and the others.
proof fn sold_are_found_and_others(customers: Rows, kept: Rows, in_years: Rows, in_others: Rows)
    requires
        kept.subset_of(customers),
    ensures
        customer_sales(customers, in_years.add(in_others)) == customer_sales(kept, in_years).add(
            other_sold(customers, kept, in_years, in_others),
        ),
{
    let lost = customers.sub(kept);
    let in_all = in_years.add(in_others);
    assert(customers =~= kept.add(lost));
    join_both_left(kept, lost, in_all, has_customer_key());
    project_both(
        join(kept, in_all, has_customer_key()),
        join(lost, in_all, has_customer_key()),
        customer_sale_columns(),
    );
    join_both_right(kept, in_years, in_others, has_customer_key());
    project_both(
        join(kept, in_years, has_customer_key()),
        join(kept, in_others, has_customer_key()),
        customer_sale_columns(),
    );
    let (found_of, other_years, other_customers) = (
        customer_sales(kept, in_years),
        customer_sales(kept, in_others),
        customer_sales(lost, in_all),
    );
    assert(customer_sales(customers, in_all) == customer_sales(kept, in_all).add(other_customers));
    assert(customer_sales(kept, in_all) == found_of.add(other_years));
    assert(found_of.add(other_years).add(other_customers) =~= found_of.add(
        other_years.add(other_customers),
    ));
}

/// Fewer customers have eight columns too.
proof fn fewer_customers_are_wide(customers: Rows, kept: Rows)
    requires
        all_are_wide(customers, 8),
        kept.subset_of(customers),
    ensures
        all_are_wide(kept, 8),
        all_are_wide(customers.sub(kept), 8),
{
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies row.len() == 8 by {
        assert(customers.count(row) > 0);
    }
    assert forall|row: Row| #[trigger] customers.sub(kept).count(row) > 0 implies row.len()
        == 8 by {
        assert(customers.count(row) > 0);
    }
}

/// The group of a sale that was added up is of a customer that is kept and of one of the two
/// years.
proof fn found_sale_is_in_a_kept_group(
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    in_years: Rows,
    (first, second): (Value, Value),
    row: Row,
)
    requires
        all_are_wide(kept, 8),
        all_have(kept, 1, is_kept),
        are_sales(in_years, first, second),
        customer_sales(kept, in_years).count(row) > 0,
    ensures
        ({
            let key = evaluate_group_key(by_customer_and_year(), row);
            is_kept(key[0]) && is_wanted_year(key[7], first, second)
        }),
{
    let (customer, sale) = find_customer_and_sale_of_row(kept, in_years, row);
    let key = evaluate_group_key(by_customer_and_year(), row);
    assert(key[0] == customer[1] && key[7] == sale[5]);
}

/// The group of another sale is of a customer that is not kept, or of another year.
proof fn other_sale_is_in_a_lost_group(
    customers: Rows,
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    (in_years, in_others): (Rows, Rows),
    (first, second): (Value, Value),
    row: Row,
)
    requires
        all_are_wide(customers, 8),
        has_all_but(kept, customers, is_lost_at(1, is_kept)),
        are_sales(in_years, first, second),
        are_other_sales(in_others, first, second),
        other_sold(customers, kept, in_years, in_others).count(row) > 0,
    ensures
        ({
            let key = evaluate_group_key(by_customer_and_year(), row);
            !is_kept(key[0]) || !is_wanted_year(key[7], first, second)
        }),
{
    let lost = customers.sub(kept);
    let in_all = in_years.add(in_others);
    fewer_customers_are_wide(customers, kept);
    let key = evaluate_group_key(by_customer_and_year(), row);
    if customer_sales(kept, in_others).count(row) > 0 {
        let (customer, sale) = find_customer_and_sale_of_row(kept, in_others, row);
        assert(key[7] == sale[5]);
        assert(!is_wanted_year(sale[5], first, second));
    } else {
        assert(customer_sales(lost, in_all).count(row) > 0);
        assert forall|sale: Row| #[trigger] in_all.count(sale) > 0 implies sale.len() == 6 by {
            assert(in_years.count(sale) > 0 || in_others.count(sale) > 0);
        }
        let (customer, sale) = find_customer_and_sale_of_row(lost, in_all, row);
        assert(key[0] == customer[1]);
        assert(customers.count(customer) > kept.count(customer));
        assert(is_lost_at(1, is_kept)(customer));
    }
}

/// A total of a group of the other sales is lost.
proof fn total_of_other_sales_is_lost(
    customers: Rows,
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    (in_years, in_others): (Rows, Rows),
    (first, second): (Value, Value),
    row: Row,
)
    requires
        all_are_wide(customers, 8),
        has_all_but(kept, customers, is_lost_at(1, is_kept)),
        are_sales(in_years, first, second),
        are_other_sales(in_others, first, second),
        is_total_of_a_group(
            row,
            other_sold(customers, kept, in_years, in_others),
            by_customer_and_year(),
        ),
    ensures
        is_lost_total(is_kept, first, second)(row),
{
    let groups = by_customer_and_year();
    let rest = other_sold(customers, kept, in_years, in_others);
    assert(groups.len() == 8);
    let source = choose|source: Row|
        {
            &&& #[trigger] rest.count(source) > 0
            &&& row.len() == groups.len() + 1
            &&& row.take(groups.len() as int) == evaluate_group_key(groups, source)
            &&& row[groups.len() as int] == Value::Null || row[groups.len() as int] is Float
        };
    let key = row.take(8);
    assert(key[0] == row[0] && key[7] == row[7]);
    other_sale_is_in_a_lost_group(customers, kept, is_kept, (in_years, in_others), (first, second), source);
}

/// The totals of the groups of sales with their customers are typed.
proof fn totals_of_groups_are_typed(customers: Rows, sales: Rows, totals: Rows)
    requires
        all_are_wide(customers, 8),
        have_text_names(customers),
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale(sale),
        forall|row: Row| #[trigger]
            totals.count(row) > 0 ==> is_total_of_a_group(
                row,
                customer_sales(customers, sales),
                by_customer_and_year(),
            ),
    ensures
        forall|row: Row| #[trigger] totals.count(row) > 0 ==> is_typed_total(row),
{
    assert forall|row: Row| #[trigger] totals.count(row) > 0 implies is_typed_total(row) by {
        let (customer, sale) = find_parts_of_total(customers, sales, row);
        assert(all_have(customers, 0int + 1, is_text_or_null()));
        assert(all_have(customers, 1int + 1, is_text_or_null()));
        assert(all_have(customers, 2int + 1, is_text_or_null()));
        assert(all_have(customers, 3int + 1, is_text_or_null()));
        assert(is_sale(sale));
    }
}

/// Right totals of all sales with their customers, given right totals `found` of the sales
/// that were added up: they have the totals that were found, and the others are lost.
proof fn find_totals_with_others(
    customers: Rows,
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    (in_years, in_others): (Rows, Rows),
    (first, second): (Value, Value),
    divisor: Value,
    found: Rows,
) -> (all: Rows)
    requires
        all_are_wide(customers, 8),
        have_text_names(customers),
        are_sales(in_years, first, second),
        are_other_sales(in_others, first, second),
        divisor is Float,
        has_all_but(kept, customers, is_lost_at(1, is_kept)),
        all_have(kept, 1, is_kept),
        is_right_output(
            customer_sales(kept, in_years),
            by_customer_and_year(),
            half_sums(divisor),
            found,
        ),
    ensures
        is_right_output(
            customer_sales(customers, in_years.add(in_others)),
            by_customer_and_year(),
            half_sums(divisor),
            all,
        ),
        has_all_but(found, all, is_lost_total(is_kept, first, second)),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> is_typed_total(row),
{
    let groups = by_customer_and_year();
    let argument = half_amount(7, divisor);
    let sums = half_sums(divisor);
    let in_all = in_years.add(in_others);
    let found_of = customer_sales(kept, in_years);
    let rest = other_sold(customers, kept, in_years, in_others);
    let whole = customer_sales(customers, in_all);
    let lost = customers.sub(kept);
    fewer_customers_are_wide(customers, kept);
    sold_are_found_and_others(customers, kept, in_years, in_others);
    assert forall|sale: Row| #[trigger] in_all.count(sale) > 0 implies is_sale(sale) by {
        assert(in_years.count(sale) > 0 || in_others.count(sale) > 0);
    }
    assert forall|a: Row, b: Row| #[trigger]
        found_of.count(a) > 0 && #[trigger] rest.count(b) > 0 implies evaluate_group_key(groups, a)
        != evaluate_group_key(groups, b) by {
        found_sale_is_in_a_kept_group(kept, is_kept, in_years, (first, second), a);
        other_sale_is_in_a_lost_group(customers, kept, is_kept, (in_years, in_others), (first, second), b);
    }
    assert(share_no_group(found_of, rest, groups));
    sold_rows_have_floats(kept, in_others, divisor);
    sold_rows_have_floats(lost, in_all, divisor);
    assert forall|row: Row| #[trigger] rest.count(row) > 0 implies {
        let value = sql_semantics::sql::expression::evaluate(argument, row);
        value == Value::Null || value is Float
    } by {
        assert(customer_sales(kept, in_others).count(row) > 0 || customer_sales(lost, in_all).count(
            row,
        ) > 0);
    }
    let more = find_some_totals(rest, groups, argument);
    assert(sums =~= seq![AggregateFunction::SumOfFloats(argument)]);
    separate_groups_have_separate_totals(found_of, rest, groups, sums, found, more);
    let all = found.add(more);
    let is_lost = is_lost_total(is_kept, first, second);
    assert forall|row: Row| #![trigger all.count(row)] #![trigger is_lost(row)]
        all.count(row) > found.count(row) implies is_lost(row) by {
        assert(more.count(row) > 0);
        total_of_other_sales_is_lost(customers, kept, is_kept, (in_years, in_others), (first, second), row);
    }
    right_output_has_totals_of_groups(whole, groups, argument, all);
    totals_of_groups_are_typed(customers, in_all, all);
    all
}

/// Right totals of all sales to all customers, given right totals `found` of the sales in the
/// two years to the customers `kept`: they have the totals that were found, and the others are
/// of customers that are not kept or of other years.
pub proof fn find_totals_of_all_years(
    customers: Rows,
    kept: Rows,
    is_kept: spec_fn(Value) -> bool,
    sales: Rows,
    dates: Rows,
    constants: Row,
    divisor: Value,
    found: Rows,
) -> (all: Rows)
    requires
        all_are_wide(customers, 8),
        have_text_names(customers),
        are_sale_rows(sales),
        are_date_rows(dates),
        are_plan_constants(constants),
        divisor is Float,
        has_all_but(kept, customers, is_lost_at(1, is_kept)),
        all_have(kept, 1, is_kept),
        is_right_output(
            customer_sales(
                kept,
                sales_in_years(sales, dates_in_years(dates, constants[0], Value::Integer(1))),
            ),
            by_customer_and_year(),
            half_sums(divisor),
            found,
        ),
    ensures
        is_right_output(
            customer_sales(customers, sales_in_years(sales, dates)),
            by_customer_and_year(),
            half_sums(divisor),
            all,
        ),
        has_all_but(found, all, is_lost_total(is_kept, constants[0], second_year(constants))),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> is_typed_total(row),
{
    let one = Value::Integer(1);
    let (first, second) = (constants[0], year_after(constants[0], one));
    let in_years = sales_in_years(sales, dates_in_years(dates, first, one));
    let in_others = sales_in_years(sales, dates_of_other_years(dates, first, one));
    sales_are_in_the_years_or_not(sales, dates, first, one);
    sales_of_two_years_are_sales(sales, dates, first);
    sales_of_other_years_are_other_sales(sales, dates, first);
    find_totals_with_others(
        customers,
        kept,
        is_kept,
        (in_years, in_others),
        (first, second),
        divisor,
        found,
    )
}

/// True for a total with its kind in front that is lost.
pub open spec fn is_lost_typed(
    is_kept: spec_fn(Value) -> bool,
    first_year: Value,
    second_year: Value,
) -> spec_fn(Row) -> bool {
    |row: Row| !is_kept(row[1]) || !is_wanted_year(row[5], first_year, second_year)
}

/// True for a year row that is lost.
pub open spec fn is_lost_year_row(
    is_kept: spec_fn(Value) -> bool,
    first_year: Value,
    second_year: Value,
) -> spec_fn(Row) -> bool {
    |row: Row| !is_kept(row[0]) || !is_wanted_year(row[4], first_year, second_year)
}

/// Whether the row is a year row of the kind, with the id, the names and the flag of a
/// customer.
pub open spec fn is_named_year_row(row: Row, sale_type: Value) -> bool {
    &&& is_year_row(row)
    &&& row[6] == sale_type
    &&& is_text_or_null()(row[0]) && is_text_or_null()(row[1])
    &&& is_text_or_null()(row[2]) && is_text_or_null()(row[3])
}

/// The year rows before the plan picks the ones that it needs.
pub open spec fn rows_with_type_last(totals: Rows, sale_type: Value, checked: Value) -> Rows {
    project(
        filter(project(totals, typed_columns(sale_type)), has_type(checked)),
        type_last_columns(),
    )
}

/// The totals with the kind of sale in front: lost totals stay lost.
proof fn typed_totals_lose(
    found: Rows,
    all: Rows,
    is_kept: spec_fn(Value) -> bool,
    (first, second): (Value, Value),
    sale_type: Value,
)
    requires
        has_all_but(found, all, is_lost_total(is_kept, first, second)),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> is_typed_total(row),
    ensures
        has_all_but(
            project(found, typed_columns(sale_type)),
            project(all, typed_columns(sale_type)),
            is_lost_typed(is_kept, first, second),
        ),
{
    let no_conditions = Seq::<Expression>::empty();
    let is_lost = is_lost_total(is_kept, first, second);
    let is_lost_after = is_lost_typed(is_kept, first, second);
    assert(filter(found, no_conditions) =~= found);
    assert(filter(all, no_conditions) =~= all);
    assert forall|row: Row|
        #![trigger all.count(row)]
        all.count(row) > 0 && is_lost(row) && passes_all(no_conditions, row) implies is_lost_after(
        evaluate_each(typed_columns(sale_type), row),
    ) by {
        assert(is_typed_total(row));
        total_gets_its_type(row, sale_type);
    }
    selection_has_all_but(found, all, no_conditions, typed_columns(sale_type), is_lost, is_lost_after);
}

/// A lost total with its kind in front that is moved to the end is a lost year row.
proof fn reordered_row_stays_lost(
    is_kept: spec_fn(Value) -> bool,
    first: Value,
    second: Value,
    row: Row,
)
    requires
        row.len() == 7,
        is_lost_typed(is_kept, first, second)(row),
    ensures
        is_lost_year_row(is_kept, first, second)(evaluate_each(type_last_columns(), row)),
{
    type_goes_last(row);
}

/// A year row of the plan's, before it picks the ones that it needs, is a year row of the kind
/// with the id, the names and the flag of a customer.
proof fn reordered_row_is_a_year_row(all: Rows, sale_type: Value, checked: Value, row: Row)
    requires
        forall|total: Row| #[trigger] all.count(total) > 0 ==> is_typed_total(total),
        sale_type is Text,
        rows_with_type_last(all, sale_type, checked).count(row) > 0,
    ensures
        is_named_year_row(row, sale_type),
{
    let all_typed = project(all, typed_columns(sale_type));
    let with_type = find_source_of_projected_row(
        filter(all_typed, has_type(checked)),
        type_last_columns(),
        row,
    );
    assert(all_typed.count(with_type) > 0);
    let total = find_source_of_projected_row(all, typed_columns(sale_type), with_type);
    assert(is_typed_total(total));
    total_gets_its_type(total, sale_type);
    type_goes_last(with_type);
}

/// The year rows before the plan picks the ones that it needs: lost totals make lost rows.
proof fn rows_with_type_last_lose(
    found: Rows,
    all: Rows,
    is_kept: spec_fn(Value) -> bool,
    first: Value,
    second: Value,
    sale_type: Value,
    checked: Value,
)
    requires
        has_all_but(found, all, is_lost_total(is_kept, first, second)),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> is_typed_total(row),
    ensures
        has_all_but(
            rows_with_type_last(found, sale_type, checked),
            rows_with_type_last(all, sale_type, checked),
            is_lost_year_row(is_kept, first, second),
        ),
{
    typed_totals_lose(found, all, is_kept, (first, second), sale_type);
    let (typed, all_typed) = (
        project(found, typed_columns(sale_type)),
        project(all, typed_columns(sale_type)),
    );
    let is_lost = is_lost_typed(is_kept, first, second);
    let is_lost_after = is_lost_year_row(is_kept, first, second);
    projected_are_wide(all, typed_columns(sale_type));
    assert forall|row: Row|
        #![trigger all_typed.count(row)]
        all_typed.count(row) > 0 && is_lost(row) && passes_all(has_type(checked), row)
            implies is_lost_after(evaluate_each(type_last_columns(), row)) by {
        reordered_row_stays_lost(is_kept, first, second, row);
    }
    selection_has_all_but(
        typed,
        all_typed,
        has_type(checked),
        type_last_columns(),
        is_lost,
        is_lost_after,
    );
}

/// The year rows that the plan needs: none of another year, so the lost ones are of customers
/// whose id is not kept.
proof fn needed_rows_lose_other_ids(
    reordered: Rows,
    all_reordered: Rows,
    is_kept: spec_fn(Value) -> bool,
    constants: Row,
    kind: int,
)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= kind < 3,
        has_all_but(
            reordered,
            all_reordered,
            is_lost_year_row(is_kept, constants[0], second_year(constants)),
        ),
        forall|row: Row| #[trigger]
            all_reordered.count(row) > 0 ==> is_named_year_row(row, type_of(constants, kind)),
    ensures
        ({
            let wanted = seq![needed(constants, kind)];
            &&& has_all_but(
                project(filter(reordered, wanted), all_seven_columns()),
                project(filter(all_reordered, wanted), all_seven_columns()),
                is_lost_at(0, is_kept),
            )
            &&& forall|row: Row| #[trigger]
                project(filter(all_reordered, wanted), all_seven_columns()).count(row) > 0
                    ==> is_named_year_row(row, type_of(constants, kind))
        }),
{
    let wanted = seq![needed(constants, kind)];
    let is_lost = is_lost_year_row(is_kept, constants[0], second_year(constants));
    let is_lost_by_id = is_lost_at(0, is_kept);
    assert forall|row: Row|
        #![trigger all_reordered.count(row)]
        all_reordered.count(row) > 0 && is_lost(row) && passes_all(wanted, row)
            implies is_lost_by_id(evaluate_each(all_seven_columns(), row)) by {
        assert(is_named_year_row(row, type_of(constants, kind)));
        needed_is(row, constants, kind);
        seven_columns_are_the_row(row);
    }
    selection_has_all_but(reordered, all_reordered, wanted, all_seven_columns(), is_lost, is_lost_by_id);
    let all_needed = project(filter(all_reordered, wanted), all_seven_columns());
    assert forall|row: Row| #[trigger] all_needed.count(row) > 0 implies is_named_year_row(
        row,
        type_of(constants, kind),
    ) by {
        let source = find_source_of_projected_row(
            filter(all_reordered, wanted),
            all_seven_columns(),
            row,
        );
        assert(all_reordered.count(source) > 0);
        seven_columns_are_the_row(source);
    }
}

/// What the plan makes of the totals of one kind that were found is what it makes of right
/// totals of all sales, but for rows of customers whose id is not kept: the plan drops the
/// totals of other years.
pub proof fn year_rows_lose_other_ids(
    found: Rows,
    all: Rows,
    is_kept: spec_fn(Value) -> bool,
    constants: Row,
    kind: int,
)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= kind < 3,
        has_all_but(found, all, is_lost_total(is_kept, constants[0], second_year(constants))),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> is_typed_total(row),
    ensures
        has_all_but(
            rows_of_type(
                found,
                type_of(constants, kind),
                checked_type_of(constants, kind),
                needed(constants, kind),
            ),
            rows_of_type(
                all,
                type_of(constants, kind),
                checked_type_of(constants, kind),
                needed(constants, kind),
            ),
            is_lost_at(0, is_kept),
        ),
        forall|row: Row| #[trigger]
            rows_of_type(
                all,
                type_of(constants, kind),
                checked_type_of(constants, kind),
                needed(constants, kind),
            ).count(row) > 0 ==> is_named_year_row(row, type_of(constants, kind)),
{
    let (first, second) = (constants[0], second_year(constants));
    let (sale_type, checked) = (type_of(constants, kind), checked_type_of(constants, kind));
    let wanted = seq![needed(constants, kind)];
    assert(sale_type is Text);
    rows_with_type_last_lose(found, all, is_kept, first, second, sale_type, checked);
    let (reordered, all_reordered) = (
        rows_with_type_last(found, sale_type, checked),
        rows_with_type_last(all, sale_type, checked),
    );
    assert forall|row: Row| #[trigger] all_reordered.count(row) > 0 implies is_named_year_row(
        row,
        sale_type,
    ) by {
        reordered_row_is_a_year_row(all, sale_type, checked, row);
    }
    needed_rows_lose_other_ids(reordered, all_reordered, is_kept, constants, kind);
    let (needed_rows, all_needed) = (
        project(filter(reordered, wanted), all_seven_columns()),
        project(filter(all_reordered, wanted), all_seven_columns()),
    );
    projected_lose(needed_rows, all_needed, all_seven_columns(), 0, 0, is_kept);
    let all_rows = rows_of_type(all, sale_type, checked, needed(constants, kind));
    assert(all_rows == project(all_needed, all_seven_columns()));
    assert forall|row: Row| #[trigger] all_rows.count(row) > 0 implies is_named_year_row(
        row,
        sale_type,
    ) by {
        let source = find_source_of_projected_row(all_needed, all_seven_columns(), row);
        seven_columns_are_the_row(source);
    }
}

} // verus!
