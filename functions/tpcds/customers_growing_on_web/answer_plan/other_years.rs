//! The plan adds up the sales of every year, and then reads the totals of two years only. What
//! it reads is the same when only the sales on the dates of those two years are added up, and
//! the other proofs are about those sales.

use super::customer_totals::{
    Sources, are_plan_constants, constants_fit, second_year, second_year_is_a_year_or_null,
    store_needed, store_needed_is, web_needed, web_needed_is, year_rows, year_rows_of_kinds,
};
use super::row_facts::find_rows_of_pair;
use super::sale_rows::{
    are_date_rows, are_sale_rows, date_is_in_years, dates_in_years, has_same_date, in_years,
    sale_in_year, sale_in_year_columns, sales_in_years, same_date_is_the_same_key,
};
use super::totals_by_year::{
    by_customer_and_year, customer_sale_columns, customer_sale_is_read, customer_sale_values,
    grouped_values, has_customer_key, paid_sums, year_totals,
};
use super::year_rows::{
    all_seven_columns, has_type, is_year_row, rows_of_type, rows_of_type_for_both,
    total_becomes_year_row, type_last_columns, typed_columns,
};
use sql_semantics::facts::group_bags::{separate_groups_add_up, share_no_group};
use sql_semantics::facts::joined_rows::{join, join_both_right};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `year` is one of the two years, which are not NULL then.
pub open spec fn is_one_of_years(year: Value, first_year: Value, second_year: Value) -> bool {
    year is Integer && (year == first_year || year == second_year)
}

/// The dates that are of neither of the two years.
pub open spec fn dates_of_other_years(dates: Rows, first_year: Value) -> Rows {
    dates.filter(|date: Row| !passes_all(in_years(first_year, Value::Integer(1)), date))
}

/// Each date is of the two years or of another one.
proof fn dates_are_of_two_kinds(dates: Rows, first_year: Value)
    ensures
        dates == dates_in_years(dates, first_year, Value::Integer(1)).add(
            dates_of_other_years(dates, first_year),
        ),
{
    assert(dates =~= dates_in_years(dates, first_year, Value::Integer(1)).add(
        dates_of_other_years(dates, first_year),
    ));
}

/// The sales on more dates are those on the dates before and those on the others.
proof fn sales_on_more_dates(sales: Rows, dates: Rows, more: Rows)
    ensures
        sales_in_years(sales, dates.add(more)) == sales_in_years(sales, dates).add(
            sales_in_years(sales, more),
        ),
{
    join_both_right(sales, dates, more, has_same_date());
    project_both(
        join(sales, dates, has_same_date()),
        join(sales, more, has_same_date()),
        sale_in_year_columns(),
    );
}

/// Whether each row has four values, of which the last is a year that `is_wanted`.
pub open spec fn have_years(sales: Rows, is_wanted: spec_fn(Value) -> bool) -> bool {
    forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 4 && is_wanted(row[3])
}

/// A sale on a date has the year of that date.
proof fn sales_have_the_years_of_their_dates(
    sales: Rows,
    dates: Rows,
    is_wanted: spec_fn(Value) -> bool,
)
    requires
        are_sale_rows(sales),
        are_date_rows(dates),
        forall|date: Row| #[trigger] dates.count(date) > 0 ==> is_wanted(date[1]),
    ensures
        have_years(sales_in_years(sales, dates), is_wanted),
{
    let found = sales_in_years(sales, dates);
    let joined = join(sales, dates, has_same_date());
    assert forall|row: Row| #[trigger] found.count(row) > 0 implies row.len() == 4 && is_wanted(
        row[3],
    ) by {
        projected_row_has_a_source(joined, sale_in_year_columns(), row);
        let pair = choose|pair: Row| #[trigger]
            joined.count(pair) > 0 && evaluate_each(sale_in_year_columns(), pair) == row;
        assert(product(sales, dates).count(pair) > 0);
        let (sale, date) = find_rows_of_pair(sales, dates, pair);
        same_date_is_the_same_key(sale, date);
        assert(row == sale_in_year(sale, date));
    }
}

/// The customer and the sale that a row of the customers with their sales was made from.
proof fn find_sale_of_joined_row(customers: Rows, sales: Rows, row: Row) -> (found: (Row, Row))
    requires
        forall|customer: Row| #[trigger] customers.count(customer) > 0 ==> customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 4,
        project(join(customers, sales, has_customer_key()), customer_sale_columns()).count(row) > 0,
    ensures
        customers.count(found.0) > 0,
        sales.count(found.1) > 0,
        row == customer_sale_values(found.0, found.1),
        evaluate_group_key(by_customer_and_year(), row) == grouped_values(found.0) + seq![
            found.1[3],
        ],
{
    let joined = join(customers, sales, has_customer_key());
    projected_row_has_a_source(joined, customer_sale_columns(), row);
    let pair = choose|pair: Row| #[trigger]
        joined.count(pair) > 0 && evaluate_each(customer_sale_columns(), pair) == row;
    assert(product(customers, sales).count(pair) > 0);
    let (customer, sale) = find_rows_of_pair(customers, sales, pair);
    customer_sale_is_read(customer, sale);
    assert(evaluate_group_key(by_customer_and_year(), row) =~= grouped_values(customer) + seq![
        sale[3],
    ]);
    (customer, sale)
}

/// Sales of different years are added up apart from each other.
proof fn totals_of_separate_years(customers: Rows, first: Rows, second: Rows)
    requires
        forall|customer: Row| #[trigger] customers.count(customer) > 0 ==> customer.len() == 8,
        forall|sale: Row| #[trigger] first.count(sale) > 0 ==> sale.len() == 4,
        forall|sale: Row| #[trigger] second.count(sale) > 0 ==> sale.len() == 4,
        forall|sale: Row, other: Row|
            #![trigger first.count(sale), second.count(other)]
            first.count(sale) > 0 && second.count(other) > 0 ==> sale[3] != other[3],
    ensures
        year_totals(customers, first.add(second)) == year_totals(customers, first).add(
            year_totals(customers, second),
        ),
{
    let (conditions, columns) = (has_customer_key(), customer_sale_columns());
    let groups = by_customer_and_year();
    let first_read = project(join(customers, first, conditions), columns);
    let second_read = project(join(customers, second, conditions), columns);
    join_both_right(customers, first, second, conditions);
    project_both(join(customers, first, conditions), join(customers, second, conditions), columns);
    assert(share_no_group(first_read, second_read, groups)) by {
        assert forall|a: Row, b: Row| #[trigger]
            first_read.count(a) > 0 && #[trigger] second_read.count(b) > 0 implies evaluate_group_key(
            groups,
            a,
        ) != evaluate_group_key(groups, b) by {
            let (customer, sale) = find_sale_of_joined_row(customers, first, a);
            let (other_customer, other) = find_sale_of_joined_row(customers, second, b);
            assert(evaluate_group_key(groups, a)[7] == sale[3]);
            assert(evaluate_group_key(groups, b)[7] == other[3]);
        }
    }
    separate_groups_add_up(first_read, second_read, groups, paid_sums());
}

/// The row that a row of `GROUP BY` has its key from.
proof fn find_row_of_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    output: Row,
) -> (row: Row)
    requires
        groups.len() > 0,
        aggregate(input, groups, functions).count(output) > 0,
    ensures
        input.count(row) > 0,
        output == evaluate_group_key(groups, row) + evaluate_aggregates(
            functions,
            select_group(input, groups, evaluate_group_key(groups, row)),
        ),
{
    broadcast use {
        vstd::multiset::Multiset::dom_ensures,
        vstd::set::group_set_lemmas,
        vstd::set::Set::lemma_map_contains,
    };

    let key_of = |row: Row| evaluate_group_key(groups, row);
    let output_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    let outputs = input.dom().map(key_of).map(output_row);
    assert(aggregate(input, groups, functions) == Multiset::from_set(outputs)) by {
        assert(input.dom().map(|row: Row| evaluate_group_key(groups, row)) =~= input.dom().map(
            key_of,
        ));
        assert(outputs =~= input.dom().map(key_of).map(
            |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
        ));
    }
    assert(Multiset::from_set(outputs).count(output) > 0);
    assert(outputs.contains(output));
    let key = choose|key: Row| input.dom().map(key_of).contains(key) && output_row(key) == output;
    assert(input.dom().map(key_of).contains(key) && output_row(key) == output);
    let row = choose|row: Row| input.dom().contains(row) && key_of(row) == key;
    assert(input.dom().contains(row) && key_of(row) == key);
    assert(input.count(row) > 0);
    row
}

/// A total has nine values, of which the eighth is the year of one of the sales, and the last
/// is NULL or an amount of money.
proof fn find_sale_of_total(customers: Rows, sales: Rows, total: Row) -> (sale: Row)
    requires
        forall|customer: Row| #[trigger] customers.count(customer) > 0 ==> customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 4,
        year_totals(customers, sales).count(total) > 0,
    ensures
        sales.count(sale) > 0,
        total.len() == 9,
        total[7] == sale[3],
        super::year_rows::is_total(total[8]),
{
    let read = project(join(customers, sales, has_customer_key()), customer_sale_columns());
    let groups = by_customer_and_year();
    let row = find_row_of_group(read, groups, paid_sums(), total);
    let (customer, sale) = find_sale_of_joined_row(customers, sales, row);
    let key = evaluate_group_key(groups, row);
    let sums = evaluate_aggregates(paid_sums(), select_group(read, groups, key));
    assert(key.len() == 8 && key[7] == sale[3]);
    assert(sums.len() == 1);
    assert(total == key + sums);
    assert(total[7] == key[7]);
    assert(total[8] == sums[0]);
    sale
}

/// The plan reads nothing of the totals of sales in years that it does not need.
proof fn other_totals_are_not_needed(
    customers: Rows,
    others: Rows,
    sale_type: Value,
    checked_type: Value,
    needed: Expression,
    first_year: Value,
    later_year: Value,
)
    requires
        sale_type is Text,
        forall|customer: Row| #[trigger] customers.count(customer) > 0 ==> customer.len() == 8,
        have_years(
            others,
            |year: Value|
                (year == Value::Null || year is Integer) && !is_one_of_years(
                    year,
                    first_year,
                    later_year,
                ),
        ),
        forall|row: Row|
            is_year_row(row) && row[6] == sale_type && !is_one_of_years(
                row[4],
                first_year,
                later_year,
            ) ==> !#[trigger] passes_all(seq![needed], row),
    ensures
        rows_of_type(year_totals(customers, others), sale_type, checked_type, needed)
            == Multiset::<Row>::empty(),
{
    let nothing = Multiset::<Row>::empty();
    let totals = year_totals(customers, others);
    let typed = project(totals, typed_columns(sale_type));
    let checked = filter(typed, has_type(checked_type));
    let last = project(checked, type_last_columns());
    let kept = filter(last, seq![needed]);
    assert forall|row: Row| kept.count(row) == 0 by {
        if last.count(row) > 0 {
            projected_row_has_a_source(checked, type_last_columns(), row);
            let with_type = choose|with_type: Row| #[trigger]
                checked.count(with_type) > 0 && evaluate_each(type_last_columns(), with_type)
                    == row;
            assert(typed.count(with_type) > 0);
            projected_row_has_a_source(totals, typed_columns(sale_type), with_type);
            let total = choose|total: Row| #[trigger]
                totals.count(total) > 0 && evaluate_each(typed_columns(sale_type), total)
                    == with_type;
            let sale = find_sale_of_total(customers, others, total);
            total_becomes_year_row(total, sale_type);
            assert(row == seq![
                total[0],
                total[1],
                total[2],
                total[3],
                total[7],
                total[8],
                sale_type,
            ]);
            assert(is_year_row(row));
            assert(!passes_all(seq![needed], row));
        }
    }
    assert(kept =~= nothing);
    assert(project(nothing, all_seven_columns()) =~= nothing);
}

/// What the plan reads of the totals of one kind of sale is the same when only the sales on the
/// dates of the two years are added up.
proof fn rows_of_type_need_two_years(
    customers: Rows,
    sales: Rows,
    dates: Rows,
    sale_type: Value,
    checked_type: Value,
    needed: Expression,
    first_year: Value,
    later_year: Value,
)
    requires
        sale_type is Text,
        first_year == Value::Null || (first_year matches Value::Integer(year) && i32::MIN <= year
            <= i32::MAX),
        later_year == super::conditions::year_after(first_year, Value::Integer(1)),
        forall|customer: Row| #[trigger] customers.count(customer) > 0 ==> customer.len() == 8,
        are_sale_rows(sales),
        are_date_rows(dates),
        forall|row: Row|
            is_year_row(row) && row[6] == sale_type && !is_one_of_years(
                row[4],
                first_year,
                later_year,
            ) ==> !#[trigger] passes_all(seq![needed], row),
    ensures
        rows_of_type(
            year_totals(customers, sales_in_years(sales, dates)),
            sale_type,
            checked_type,
            needed,
        ) == rows_of_type(
            year_totals(
                customers,
                sales_in_years(sales, dates_in_years(dates, first_year, Value::Integer(1))),
            ),
            sale_type,
            checked_type,
            needed,
        ),
{
    let one = Value::Integer(1);
    let (wanted_dates, other_dates) = (
        dates_in_years(dates, first_year, one),
        dates_of_other_years(dates, first_year),
    );
    let is_wanted = |year: Value| is_one_of_years(year, first_year, later_year);
    let is_other = |year: Value|
        (year == Value::Null || year is Integer) && !is_one_of_years(year, first_year, later_year);
    let (wanted, others) = (
        sales_in_years(sales, wanted_dates),
        sales_in_years(sales, other_dates),
    );
    dates_are_of_two_kinds(dates, first_year);
    sales_on_more_dates(sales, wanted_dates, other_dates);
    assert forall|date: Row| #[trigger] wanted_dates.count(date) > 0 implies is_wanted(date[1]) by {
        assert(dates.count(date) > 0);
        date_is_in_years(date, first_year, one);
    }
    assert forall|date: Row| #[trigger] other_dates.count(date) > 0 implies is_other(date[1]) by {
        assert(dates.count(date) > 0);
        date_is_in_years(date, first_year, one);
    }
    assert(are_date_rows(wanted_dates));
    assert(are_date_rows(other_dates));
    sales_have_the_years_of_their_dates(sales, wanted_dates, is_wanted);
    sales_have_the_years_of_their_dates(sales, other_dates, is_other);
    totals_of_separate_years(customers, wanted, others);
    rows_of_type_for_both(
        year_totals(customers, wanted),
        year_totals(customers, others),
        sale_type,
        checked_type,
        needed,
    );
    other_totals_are_not_needed(
        customers,
        others,
        sale_type,
        checked_type,
        needed,
        first_year,
        later_year,
    );
    let read = rows_of_type(year_totals(customers, wanted), sale_type, checked_type, needed);
    assert(read.add(Multiset::<Row>::empty()) =~= read);
}

/// The rows that the plan has of both kinds of sale are the same when only the sales on the
/// dates of the two years are added up.
pub proof fn year_rows_need_two_years(
    all: Sources,
    wanted: Sources,
    constants: Row,
    store_sales: Rows,
    store_dates: Rows,
    web_sales: Rows,
    web_dates: Rows,
)
    requires
        are_plan_constants(constants),
        constants_fit(constants),
        wanted.store_customers == all.store_customers,
        wanted.web_customers == all.web_customers,
        forall|customer: Row| #[trigger]
            all.store_customers.count(customer) > 0 ==> customer.len() == 8,
        forall|customer: Row| #[trigger] all.web_customers.count(customer) > 0 ==> customer.len() == 8,
        are_sale_rows(store_sales),
        are_date_rows(store_dates),
        are_sale_rows(web_sales),
        are_date_rows(web_dates),
        all.store_sales == sales_in_years(store_sales, store_dates),
        all.web_sales == sales_in_years(web_sales, web_dates),
        wanted.store_sales == sales_in_years(
            store_sales,
            dates_in_years(store_dates, constants[0], Value::Integer(1)),
        ),
        wanted.web_sales == sales_in_years(
            web_sales,
            dates_in_years(web_dates, constants[0], Value::Integer(1)),
        ),
    ensures
        year_rows(all, constants) == year_rows(wanted, constants),
{
    let (first_year, later_year) = (constants[0], second_year(constants));
    second_year_is_a_year_or_null(constants);
    assert forall|row: Row|
        is_year_row(row) && row[6] == constants[1] && !is_one_of_years(
            row[4],
            first_year,
            later_year,
        ) implies !#[trigger] passes_all(seq![store_needed(constants)], row) by {
        store_needed_is(row, constants);
    }
    assert forall|row: Row|
        is_year_row(row) && row[6] == constants[11] && !is_one_of_years(
            row[4],
            first_year,
            later_year,
        ) implies !#[trigger] passes_all(seq![web_needed(constants)], row) by {
        web_needed_is(row, constants);
    }
    rows_of_type_need_two_years(
        all.store_customers,
        store_sales,
        store_dates,
        constants[1],
        constants[2],
        store_needed(constants),
        first_year,
        later_year,
    );
    rows_of_type_need_two_years(
        all.web_customers,
        web_sales,
        web_dates,
        constants[11],
        constants[12],
        web_needed(constants),
        first_year,
        later_year,
    );
    assert(year_rows_of_kinds(all, constants) == year_rows_of_kinds(wanted, constants));
}

} // verus!
