//! What one kind of sale adds to the plan: for each customer and year, the total of the list
//! prices less the discounts. Each customer has at most one such row for a year, because a
//! customer has one key and one code.
//!
//! A customer is a row with its key, its code and six more values. A sale is a row with the key
//! of its customer, its list price, its discount and its year.

use super::conditions::{columns_are_compared, equals};
use super::customer_codes::{is_code_of, key_of_code};
use super::keyed_rows::{
    join_by_key, joined_by_key, optional_rows, rows_of_keys_are_two_optional_rows,
};
use super::row_facts::{
    aggregate_one_group, has_key_below, join_nothing_left, join_one_with_all, keys_below,
    one_or_none, projected_rows_are_as_many, rows_with_key, sum_of_projected_rows,
};
use sql_semantics::facts::group_bags::{
    groups_of_workers_add_up, have_key, separate_groups_add_up, share_no_group,
};
use sql_semantics::facts::joined_rows::{join, projections_of_parts_add_up};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, has_values, sum,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate};
use sql_semantics::sql::operator::{evaluate_each, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The keys of customers are below this.
pub open spec fn key_count() -> nat {
    0x8000_0000
}

/// Whether the row starts with a key and the code of that key, or has no key.
pub open spec fn has_code_of_key(row: Row) -> bool {
    &&& row.len() >= 2
    &&& row[0] == Value::Null || row[0] is Integer
    &&& row[0] matches Value::Integer(key) ==> {
        &&& 0 <= key < key_count()
        &&& row[1] matches Value::Text(code) && is_code_of(code, key)
    }
}

/// Whether each row has the code of its key, and no two rows have the same key.
pub open spec fn have_own_keys(rows: Rows) -> bool {
    &&& forall|row: Row| #[trigger] rows.count(row) > 0 ==> has_code_of_key(row)
    &&& forall|key: int|
        0 <= key < key_count() ==> (#[trigger] rows_with_key(rows, 0)(key)).len() <= 1
}

pub open spec fn are_customers(customers: Rows) -> bool {
    &&& have_own_keys(customers)
    &&& forall|row: Row| #[trigger] customers.count(row) > 0 ==> row.len() == 8
}

/// Whether the rows are sales in one of two years.
pub open spec fn are_sales(sales: Rows, first_year: Value, second_year: Value) -> bool {
    &&& forall|row: Row| #[trigger]
        sales.count(row) > 0 ==> {
            &&& row.len() == 4
            &&& row[0] == Value::Null || row[0] is Integer
            &&& row[3] is Integer
            &&& row[3] == first_year || row[3] == second_year
        }
    &&& first_year == second_year ==> sales.len() == 0
}

pub open spec fn has_customer(customers: Rows, key: int) -> bool {
    rows_with_key(customers, 0)(key).len() > 0
}

/// The customer with `key`, if there is one.
pub open spec fn customer_of(customers: Rows, key: int) -> Row {
    rows_with_key(customers, 0)(key).choose()
}

/// The sales to the customer with `key` in `year`.
pub open spec fn sales_of(sales: Rows, key: int, year: Value) -> Rows {
    sales.filter(|row: Row| row[0] == Value::Integer(key) && row[3] == year)
}

/// `ss_ext_list_price - ss_ext_discount_amt`, on a row with them in two columns.
pub open spec fn price_less_discount(list_column: int, discount_column: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(list_column)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(Expression::Column(discount_column)),
        result: NumberType::Decimal { precision: 8, scale: 2 },
    }
}

/// The list price less the discount of a sale.
pub open spec fn net_price() -> Expression {
    price_less_discount(1, 2)
}

/// The list price less the discount as the plan calculates it, which is NULL if one of them is.
pub open spec fn net_value(list: Value, discount: Value) -> Value {
    calculate(
        list,
        ArithmeticOperator::Subtract,
        discount,
        NumberType::Decimal { precision: 8, scale: 2 },
    )
}

/// What the difference of two columns is on a row.
pub proof fn price_less_discount_is(list_column: int, discount_column: int, row: Row)
    ensures
        evaluate(price_less_discount(list_column, discount_column), row) == net_value(
            row[list_column],
            row[discount_column],
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// The list prices less the discounts of `sales` in all, which is NULL if none of them has both.
pub open spec fn total_of(sales: Rows) -> Value {
    if has_values(net_price(), sales) {
        Value::Decimal { digits: sum(net_price(), sales), scale: 2 }
    } else {
        Value::Null
    }
}

/// `c_customer_sk = ss_customer_sk`, on a customer followed by a sale.
pub open spec fn has_customer_key() -> Seq<Expression> {
    seq![equals(Expression::Column(0), Expression::Column(8))]
}

/// What the plan groups by of a customer: all that is read of it but the key.
pub open spec fn grouped_values(customer: Row) -> Row {
    seq![
        customer[1],
        customer[2],
        customer[3],
        customer[4],
        customer[5],
        customer[6],
        customer[7],
    ]
}

/// The values of the customer that are grouped by, and the list price, the discount and the
/// year of the sale.
pub open spec fn customer_sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
    ]
}

/// The same columns of a sale alone, with the values of its customer written out.
pub open spec fn sale_columns_with(customer: Row) -> Seq<Expression> {
    seq![
        Expression::Constant(customer[1]),
        Expression::Constant(customer[2]),
        Expression::Constant(customer[3]),
        Expression::Constant(customer[4]),
        Expression::Constant(customer[5]),
        Expression::Constant(customer[6]),
        Expression::Constant(customer[7]),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// What both lists of columns give for a customer and a sale.
pub open spec fn customer_sale_values(customer: Row, sale: Row) -> Row {
    grouped_values(customer) + seq![sale[1], sale[2], sale[3]]
}

/// `GROUP BY` the seven values of the customer and `d_year`.
pub open spec fn by_customer_and_year() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(9),
    ]
}

/// `sum(ss_ext_list_price - ss_ext_discount_amt)`
pub open spec fn paid_sums() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: price_less_discount(7, 8), scale: 2 }]
}

/// For each customer and year, what the plan groups by of the customer, the year and the total.
pub open spec fn year_totals(customers: Rows, sales: Rows) -> Rows {
    aggregate(
        project(join(customers, sales, has_customer_key()), customer_sale_columns()),
        by_customer_and_year(),
        paid_sums(),
    )
}

/// Whether the customer with a key has a total for `year`.
pub open spec fn has_year_total(customers: Rows, sales: Rows, year: Value) -> spec_fn(int) -> bool {
    |key: int| has_customer(customers, key) && sales_of(sales, key, year).len() > 0
}

/// The row with that total.
pub open spec fn year_total_of(customers: Rows, sales: Rows, year: Value) -> spec_fn(int) -> Row {
    |key: int|
        {
            let customer = customer_of(customers, key);
            grouped_values(customer) + seq![year, total_of(sales_of(sales, key, year))]
        }
}

/// A bag with one row at most is that row or nothing.
pub proof fn one_row_at_most(rows: Rows)
    requires
        rows.len() <= 1,
    ensures
        rows == one_or_none(rows.len() > 0, rows.choose()),
        rows.len() > 0 ==> rows.count(rows.choose()) > 0,
{
    if rows.len() == 0 {
        assert(rows =~= Multiset::empty());
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rest.len() == 0);
        assert(rest =~= Multiset::empty());
        assert(rows =~= rest.insert(row));
        assert(rows =~= Multiset::singleton(row));
    }
}

/// The customer with a key is the only one with it.
pub proof fn customer_is_alone(customers: Rows, key: int)
    requires
        have_own_keys(customers),
        0 <= key < key_count(),
    ensures
        rows_with_key(customers, 0)(key) == one_or_none(
            has_customer(customers, key),
            customer_of(customers, key),
        ),
        has_customer(customers, key) ==> {
            let customer = customer_of(customers, key);
            &&& customers.count(customer) > 0
            &&& has_code_of_key(customer)
            &&& customer[0] == Value::Integer(key)
            &&& customer[1] matches Value::Text(code) && is_code_of(code, key)
        },
{
    let with_key = rows_with_key(customers, 0)(key);
    assert(with_key.len() <= 1);
    one_row_at_most(with_key);
    if has_customer(customers, key) {
        let customer = customer_of(customers, key);
        assert(with_key.count(customer) > 0);
        assert(customers.count(customer) > 0);
    }
}

/// What the columns that are read of a customer and a sale are.
pub proof fn customer_sale_is_read(customer: Row, sale: Row)
    requires
        customer.len() == 8,
        sale.len() == 4,
    ensures
        evaluate_each(customer_sale_columns(), customer + sale) == customer_sale_values(
            customer,
            sale,
        ),
        evaluate_each(sale_columns_with(customer), sale) == customer_sale_values(customer, sale),
        passes_all(has_customer_key(), customer + sale) == (compare(
            customer[0],
            CompareType::Equal,
            sale[0],
        ) == Value::Boolean(true)),
{
    let pair = customer + sale;
    assert(pair[0] == customer[0] && pair[1] == customer[1] && pair[2] == customer[2] && pair[3]
        == customer[3] && pair[4] == customer[4] && pair[5] == customer[5] && pair[6]
        == customer[6] && pair[7] == customer[7]);
    assert(pair[8] == sale[0] && pair[9] == sale[1] && pair[10] == sale[2] && pair[11] == sale[3]);
    assert(evaluate_each(customer_sale_columns(), pair) =~= customer_sale_values(customer, sale));
    assert(evaluate_each(sale_columns_with(customer), sale) =~= customer_sale_values(
        customer,
        sale,
    ));
    columns_are_compared(0, 8, pair);
    assert(has_customer_key()[0] == equals(Expression::Column(0), Expression::Column(8)));
}

/// The sales of each customer, with the values of the customer that are grouped by.
pub open spec fn customer_sales_of(customers: Rows, sales: Rows) -> spec_fn(int) -> Rows {
    |key: int|
        project(
            joined_by_key(customers, 0, sales, 0, has_customer_key())(key),
            customer_sale_columns(),
        )
}

/// The sales of one customer are its own sales, each with what is read of the customer.
proof fn sales_of_customer_are_read(customers: Rows, sales: Rows, key: int)
    requires
        are_customers(customers),
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 4,
        0 <= key < key_count(),
    ensures
        customer_sales_of(customers, sales)(key) == if has_customer(customers, key) {
            project(
                rows_with_key(sales, 0)(key),
                sale_columns_with(customer_of(customers, key)),
            )
        } else {
            Multiset::empty()
        },
{
    let own_sales = rows_with_key(sales, 0)(key);
    let customer = customer_of(customers, key);
    customer_is_alone(customers, key);
    if has_customer(customers, key) {
        assert forall|sale: Row| #[trigger] own_sales.count(sale) > 0 implies passes_all(
            has_customer_key(),
            customer + sale,
        ) && evaluate_each(customer_sale_columns(), customer + sale) == evaluate_each(
            sale_columns_with(customer),
            sale,
        ) by {
            assert(sales.count(sale) > 0);
            customer_sale_is_read(customer, sale);
        }
        join_one_with_all(
            customer,
            own_sales,
            has_customer_key(),
            customer_sale_columns(),
            sale_columns_with(customer),
        );
    } else {
        join_nothing_left(own_sales, has_customer_key());
        assert(project(Multiset::<Row>::empty(), customer_sale_columns()) =~= Multiset::<
            Row,
        >::empty());
    }
}

/// The sale that a row with what is read of a customer and a sale was made from.
proof fn find_sale_of_row(sales: Rows, customer: Row, row: Row) -> (sale: Row)
    requires
        project(sales, sale_columns_with(customer)).count(row) > 0,
        customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 4,
    ensures
        sales.count(sale) > 0,
        row == customer_sale_values(customer, sale),
        evaluate_group_key(by_customer_and_year(), row) == grouped_values(customer) + seq![sale[3]],
        evaluate(price_less_discount(7, 8), row) == evaluate(net_price(), sale),
{
    projected_row_has_a_source(sales, sale_columns_with(customer), row);
    let sale = choose|sale: Row| #[trigger]
        sales.count(sale) > 0 && evaluate_each(sale_columns_with(customer), sale) == row;
    customer_sale_is_read(customer, sale);
    assert(evaluate_group_key(by_customer_and_year(), row) =~= grouped_values(customer)
        + seq![sale[3]]);
    price_less_discount_is(7, 8, row);
    price_less_discount_is(1, 2, sale);
    sale
}

/// What the plan sums up of the sales to one customer is their total.
proof fn sum_of_customer_sales(sales: Rows, customer: Row)
    requires
        customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 4,
    ensures
        evaluate_aggregates(paid_sums(), project(sales, sale_columns_with(customer))) == seq![
            total_of(sales),
        ],
{
    let read = project(sales, sale_columns_with(customer));
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies evaluate(
        price_less_discount(7, 8),
        evaluate_each(sale_columns_with(customer), sale),
    ) == evaluate(net_price(), sale) by {
        customer_sale_is_read(customer, sale);
        price_less_discount_is(7, 8, customer_sale_values(customer, sale));
        price_less_discount_is(1, 2, sale);
    }
    sum_of_projected_rows(
        sales,
        sale_columns_with(customer),
        price_less_discount(7, 8),
        net_price(),
    );
    assert(evaluate_aggregates(paid_sums(), read) =~= seq![total_of(sales)]);
}

/// The total of the sales of one year to one customer.
proof fn total_of_one_year(sales: Rows, customer: Row, year: Value)
    requires
        customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 4 && sale[3] == year,
    ensures
        aggregate(
            project(sales, sale_columns_with(customer)),
            by_customer_and_year(),
            paid_sums(),
        ) == one_or_none(
            sales.len() > 0,
            grouped_values(customer) + seq![year, total_of(sales)],
        ),
{
    let read = project(sales, sale_columns_with(customer));
    let key = grouped_values(customer) + seq![year];
    assert(have_key(read, by_customer_and_year(), key)) by {
        assert forall|row: Row| #[trigger] read.count(row) > 0 implies evaluate_group_key(
            by_customer_and_year(),
            row,
        ) == key by {
            let sale = find_sale_of_row(sales, customer, row);
        }
    }
    aggregate_one_group(read, by_customer_and_year(), paid_sums(), key);
    projected_rows_are_as_many(sales, sale_columns_with(customer));
    sum_of_customer_sales(sales, customer);
    assert(key + seq![total_of(sales)] =~= grouped_values(customer) + seq![year, total_of(sales)]);
}

/// The sales to a customer are those of the two years.
proof fn sales_are_of_both_years(sales: Rows, first_year: Value, second_year: Value, key: int)
    requires
        are_sales(sales, first_year, second_year),
    ensures
        rows_with_key(sales, 0)(key) == sales_of(sales, key, first_year).add(
            sales_of(sales, key, second_year),
        ),
{
    if first_year == second_year {
        assert(sales =~= Multiset::<Row>::empty());
    }
    assert(rows_with_key(sales, 0)(key) =~= sales_of(sales, key, first_year).add(
        sales_of(sales, key, second_year),
    ));
}

/// The totals of the sales of two years to one customer.
proof fn totals_of_two_years(
    first: Rows,
    second: Rows,
    customer: Row,
    first_year: Value,
    second_year: Value,
)
    requires
        customer.len() == 8,
        forall|sale: Row| #[trigger]
            first.count(sale) > 0 ==> sale.len() == 4 && sale[3] == first_year,
        forall|sale: Row| #[trigger]
            second.count(sale) > 0 ==> sale.len() == 4 && sale[3] == second_year,
        first_year == second_year ==> first.len() == 0,
    ensures
        aggregate(
            project(first.add(second), sale_columns_with(customer)),
            by_customer_and_year(),
            paid_sums(),
        ) == one_or_none(
            first.len() > 0,
            grouped_values(customer) + seq![first_year, total_of(first)],
        ).add(
            one_or_none(
                second.len() > 0,
                grouped_values(customer) + seq![second_year, total_of(second)],
            ),
        ),
{
    let (groups, sums) = (by_customer_and_year(), paid_sums());
    let columns = sale_columns_with(customer);
    let (first_read, second_read) = (project(first, columns), project(second, columns));
    project_both(first, second, columns);
    assert(share_no_group(first_read, second_read, groups)) by {
        assert forall|a: Row, b: Row| #[trigger]
            first_read.count(a) > 0 && #[trigger] second_read.count(b) > 0 implies evaluate_group_key(
            groups,
            a,
        ) != evaluate_group_key(groups, b) by {
            let sale = find_sale_of_row(first, customer, a);
            let other = find_sale_of_row(second, customer, b);
            assert(evaluate_group_key(groups, a)[7] == first_year);
            assert(evaluate_group_key(groups, b)[7] == second_year);
            assert(first.len() > 0) by {
                if first.len() == 0 {
                    assert(first =~= Multiset::<Row>::empty());
                }
            }
        }
    }
    separate_groups_add_up(first_read, second_read, groups, sums);
    total_of_one_year(first, customer, first_year);
    total_of_one_year(second, customer, second_year);
}

/// The totals of one customer are one row for each year with a sale.
proof fn totals_of_customer(
    customers: Rows,
    sales: Rows,
    first_year: Value,
    second_year: Value,
    key: int,
)
    requires
        are_customers(customers),
        are_sales(sales, first_year, second_year),
        0 <= key < key_count(),
    ensures
        aggregate(
            customer_sales_of(customers, sales)(key),
            by_customer_and_year(),
            paid_sums(),
        ) == one_or_none(
            has_year_total(customers, sales, first_year)(key),
            year_total_of(customers, sales, first_year)(key),
        ).add(
            one_or_none(
                has_year_total(customers, sales, second_year)(key),
                year_total_of(customers, sales, second_year)(key),
            ),
        ),
{
    let nothing = Multiset::<Row>::empty();
    sales_of_customer_are_read(customers, sales, key);
    if has_customer(customers, key) {
        let customer = customer_of(customers, key);
        customer_is_alone(customers, key);
        let (first, second) = (
            sales_of(sales, key, first_year),
            sales_of(sales, key, second_year),
        );
        sales_are_of_both_years(sales, first_year, second_year, key);
        assert(first_year == second_year ==> first.len() == 0) by {
            if first_year == second_year {
                assert(sales =~= nothing);
                assert(first =~= nothing);
            }
        }
        assert forall|sale: Row| #[trigger] first.count(sale) > 0 implies sale.len() == 4 && sale[3]
            == first_year by {
            assert(sales.count(sale) > 0);
        }
        assert forall|sale: Row| #[trigger] second.count(sale) > 0 implies sale.len() == 4
            && sale[3] == second_year by {
            assert(sales.count(sale) > 0);
        }
        totals_of_two_years(first, second, customer, first_year, second_year);
    } else {
        aggregate_one_group(nothing, by_customer_and_year(), paid_sums(), Seq::empty());
        assert(nothing.add(nothing) =~= nothing);
    }
}

/// The key that the code in the first value of a group stands for.
pub open spec fn key_of_group(group: Row) -> int {
    key_of_code(group[0]->Text_0)
}

/// The totals of all customers are those of each customer: one row for each year with a sale.
pub proof fn year_totals_by_key(
    customers: Rows,
    sales: Rows,
    first_year: Value,
    second_year: Value,
)
    requires
        are_customers(customers),
        are_sales(sales, first_year, second_year),
    ensures
        year_totals(customers, sales) == optional_rows(
            key_count(),
            has_year_total(customers, sales, first_year),
            year_total_of(customers, sales, first_year),
        ).add(
            optional_rows(
                key_count(),
                has_year_total(customers, sales, second_year),
                year_total_of(customers, sales, second_year),
            ),
        ),
{
    let (conditions, columns) = (has_customer_key(), customer_sale_columns());
    let (groups, sums) = (by_customer_and_year(), paid_sums());
    let keys = keys_below(key_count());
    let joined_of = joined_by_key(customers, 0, sales, 0, conditions);
    let read_of = customer_sales_of(customers, sales);
    assert forall|row: Row, other: Row|
        #![trigger customers.count(row), sales.count(other)]
        customers.count(row) > 0 && sales.count(other) > 0 && passes_all(
            conditions,
            row + other,
        ) implies has_key_below(row, 0, key_count()) && other[0] == row[0] by {
        assert(has_code_of_key(row));
        customer_sale_is_read(row, other);
    }
    join_by_key(customers, 0, sales, 0, conditions, key_count());
    projections_of_parts_add_up(keys, joined_of, columns);
    assert(read_of =~= (|part: int| project(joined_of(part), columns)));
    assert forall|w: int, row: Row|
        0 <= w < keys.len() && #[trigger] read_of(keys[w]).count(row) > 0 implies key_of_group(
            evaluate_group_key(groups, row),
        ) == w by {
        assert(keys[w] == w);
        sales_of_customer_are_read(customers, sales, w);
        customer_is_alone(customers, w);
        let customer = customer_of(customers, w);
        let own_sales = rows_with_key(sales, 0)(w);
        assert forall|sale: Row| #[trigger] own_sales.count(sale) > 0 implies sale.len() == 4 by {
            assert(sales.count(sale) > 0);
        }
        let sale = find_sale_of_row(own_sales, customer, row);
    }
    let group_key_of = |group: Row| key_of_group(group);
    groups_of_workers_add_up(keys, read_of, group_key_of, groups, sums);
    let totals_of = |item: int| aggregate(read_of(item), groups, sums);
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] totals_of(key) == one_or_none(
        has_year_total(customers, sales, first_year)(key),
        year_total_of(customers, sales, first_year)(key),
    ).add(
        one_or_none(
            has_year_total(customers, sales, second_year)(key),
            year_total_of(customers, sales, second_year)(key),
        ),
    ) by {
        totals_of_customer(customers, sales, first_year, second_year, key);
    }
    rows_of_keys_are_two_optional_rows(
        key_count(),
        totals_of,
        has_year_total(customers, sales, first_year),
        year_total_of(customers, sales, first_year),
        has_year_total(customers, sales, second_year),
        year_total_of(customers, sales, second_year),
    );
}

} // verus!
