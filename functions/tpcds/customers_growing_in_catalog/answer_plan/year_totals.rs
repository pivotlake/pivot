//! What one kind of sale adds to the plan: for each customer and year, the total of the half
//! amounts of the sales. Each customer has at most one such row for a year, because a customer
//! has one key and one code. The plan adds floats up, so a total has several right values, and
//! the facts here hold for whichever of them are taken for the two years that the query asks for.
//!
//! A customer is a row with its key, its code, its two names, its flag, its country, its login
//! and its email address. A sale is a row with the key of its customer, its list price, its
//! wholesale cost, its discount, its sales price, and its year.

use super::conditions::{columns_are_compared, equals};
use super::customer_codes::{is_code_of, key_of_code};
use super::half_amounts::{half_amount, half_amount_is, half_amount_of, is_money};
use super::keyed_rows::{
    join_by_key, joined_by_key, optional_rows, rows_of_keys_are_two_optional_rows,
};
use super::possible_totals::{
    find_some_totals, floats_of_projected_rows, groups_of_items_have_their_totals,
    has_only_floats, is_float_sum, is_right_output, is_total_of_a_group, no_rows_have_no_totals,
    one_group_has_one_total, same_floats_have_the_same_sums, separate_groups_have_separate_totals,
};
use super::row_facts::{
    filter_projected_rows, find_rows_of_pair, has_key_below, join_nothing_left,
    join_one_with_all, keys_below, one_or_none, projected_rows_are_as_many, rows_with_key,
};
use sql_semantics::facts::group_bags::{have_key, share_no_group};
use sql_semantics::facts::joined_rows::{join, join_both_right, projections_of_parts_add_up};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::sql::aggregate::{
    AggregateFunction, can_return, evaluate_group_key,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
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

/// Whether the row can be a sale: it has the key of a customer or none, four amounts of money,
/// and a year or none.
pub open spec fn is_sale(row: Row) -> bool {
    &&& row.len() == 6
    &&& row[0] == Value::Null || row[0] is Integer
    &&& is_money(row[1]) && is_money(row[2]) && is_money(row[3]) && is_money(row[4])
    &&& row[5] == Value::Null || row[5] is Integer
}

/// Whether `year` is one of the two years that the query asks for.
pub open spec fn is_wanted_year(year: Value, first_year: Value, second_year: Value) -> bool {
    year is Integer && (year == first_year || year == second_year)
}

/// Whether the rows are sales in one of two years.
pub open spec fn are_sales(sales: Rows, first_year: Value, second_year: Value) -> bool {
    &&& forall|row: Row| #[trigger]
        sales.count(row) > 0 ==> is_sale(row) && is_wanted_year(row[5], first_year, second_year)
    &&& first_year == second_year ==> sales.len() == 0
}

/// Whether the rows are sales in other years than the two.
pub open spec fn are_other_sales(sales: Rows, first_year: Value, second_year: Value) -> bool {
    forall|row: Row| #[trigger]
        sales.count(row) > 0 ==> is_sale(row) && !is_wanted_year(row[5], first_year, second_year)
}

pub open spec fn has_customer(customers: Rows, key: int) -> bool {
    rows_with_key(customers, 0)(key).len() > 0
}

/// The customer with `key`, if there is one.
pub open spec fn customer_of(customers: Rows, key: int) -> Row {
    rows_with_key(customers, 0)(key).choose()
}

/// The customer, the half amount and the year of a sale.
pub open spec fn value_columns(divisor: Value) -> Seq<Expression> {
    seq![Expression::Column(0), half_amount(1, divisor), Expression::Column(5)]
}

/// For each sale, the key of its customer, its half amount and its year.
pub open spec fn value_rows(sales: Rows, divisor: Value) -> Rows {
    project(sales, value_columns(divisor))
}

/// The half amounts of the sales to the customer with `key` in `year`, each in a row with the
/// key and the year.
pub open spec fn sales_of(values: Rows, key: int, year: Value) -> Rows {
    values.filter(|row: Row| row[0] == Value::Integer(key) && row[2] == year)
}

/// The total of one kind of sale in one year, which is only there if there are sales.
pub struct YearTotal {
    pub has_sales: bool,
    pub total: Value,
}

/// Whether a total is a right one for these half amounts: one of the sums of them that adding
/// floats up can give.
pub open spec fn is_right_total(year_total: YearTotal, values: Rows) -> bool {
    &&& year_total.has_sales == (values.len() > 0)
    &&& is_float_sum(Expression::Column(1), values, year_total.total)
}

/// `c_customer_sk = ss_customer_sk`, on a customer followed by a sale.
pub open spec fn has_customer_key() -> Seq<Expression> {
    seq![equals(Expression::Column(0), Expression::Column(8))]
}

/// What is read of the customer, the four amounts and the year.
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
        Expression::Column(12),
        Expression::Column(13),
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
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// What is read of a customer and a sale.
pub open spec fn customer_sale(customer: Row, sale: Row) -> Row {
    seq![
        customer[1],
        customer[2],
        customer[3],
        customer[4],
        customer[5],
        customer[6],
        customer[7],
        sale[1],
        sale[2],
        sale[3],
        sale[4],
        sale[5],
    ]
}

/// The group of a customer and a year.
pub open spec fn group_of(customer: Row, year: Value) -> Row {
    seq![
        customer[1],
        customer[2],
        customer[3],
        customer[4],
        customer[5],
        customer[6],
        customer[7],
        year,
    ]
}

/// `GROUP BY` what is read of the customer, and the year.
pub open spec fn by_customer_and_year() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(11),
    ]
}

/// The sum of the half amounts.
pub open spec fn half_sums(divisor: Value) -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfFloats(half_amount(7, divisor))]
}

/// The sales with what is read of their customers.
pub open spec fn customer_sales(customers: Rows, sales: Rows) -> Rows {
    project(join(customers, sales, has_customer_key()), customer_sale_columns())
}

/// Whether the customer with a key has a total for a year.
pub open spec fn has_year_total(customers: Rows, total_of: spec_fn(int) -> YearTotal) -> spec_fn(
    int,
) -> bool {
    |key: int| has_customer(customers, key) && total_of(key).has_sales
}

/// The row with that total.
pub open spec fn year_total_of(
    customers: Rows,
    year: Value,
    total_of: spec_fn(int) -> YearTotal,
) -> spec_fn(int) -> Row {
    |key: int| group_of(customer_of(customers, key), year).push(total_of(key).total)
}

/// Whether the row can be the total of a customer in a year that the query does not ask for.
pub open spec fn is_other_total(row: Row, first_year: Value, second_year: Value) -> bool {
    &&& row.len() == 9
    &&& row[7] == Value::Null || row[7] is Integer
    &&& !is_wanted_year(row[7], first_year, second_year)
    &&& row[8] == Value::Null || row[8] is Float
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

/// The values of a customer followed by a sale.
proof fn pair_has_the_values(customer: Row, sale: Row)
    requires
        customer.len() == 8,
        sale.len() == 6,
    ensures
        ({
            let pair = customer + sale;
            &&& pair.len() == 14
            &&& pair[0] == customer[0] && pair[1] == customer[1] && pair[2] == customer[2]
            &&& pair[3] == customer[3] && pair[4] == customer[4] && pair[5] == customer[5]
            &&& pair[6] == customer[6] && pair[7] == customer[7]
            &&& pair[8] == sale[0] && pair[9] == sale[1] && pair[10] == sale[2]
            &&& pair[11] == sale[3] && pair[12] == sale[4] && pair[13] == sale[5]
        }),
{
}

/// What is read of a customer followed by a sale.
proof fn pair_is_read(pair: Row, customer: Row, sale: Row)
    requires
        pair.len() == 14,
        pair[1] == customer[1] && pair[2] == customer[2] && pair[3] == customer[3],
        pair[4] == customer[4] && pair[5] == customer[5] && pair[6] == customer[6],
        pair[7] == customer[7] && pair[9] == sale[1] && pair[10] == sale[2],
        pair[11] == sale[3] && pair[12] == sale[4] && pair[13] == sale[5],
    ensures
        evaluate_each(customer_sale_columns(), pair) == customer_sale(customer, sale),
{
    assert(evaluate_each(customer_sale_columns(), pair) =~= customer_sale(customer, sale));
}

/// What is read of a sale alone, with the values of its customer written out.
proof fn sale_is_read_with_customer(customer: Row, sale: Row)
    requires
        sale.len() == 6,
    ensures
        evaluate_each(sale_columns_with(customer), sale) == customer_sale(customer, sale),
{
    assert(evaluate_each(sale_columns_with(customer), sale) =~= customer_sale(customer, sale));
}

/// The group of a sale with its customer.
proof fn group_is_read(customer: Row, sale: Row)
    ensures
        evaluate_group_key(by_customer_and_year(), customer_sale(customer, sale)) == group_of(
            customer,
            sale[5],
        ),
{
    assert(evaluate_group_key(by_customer_and_year(), customer_sale(customer, sale)) =~= group_of(
        customer,
        sale[5],
    ));
}

/// What the columns that are read of a customer and a sale are.
proof fn customer_sale_is_read(customer: Row, sale: Row)
    requires
        customer.len() == 8,
        sale.len() == 6,
    ensures
        evaluate_each(customer_sale_columns(), customer + sale) == customer_sale(customer, sale),
        evaluate_each(sale_columns_with(customer), sale) == customer_sale(customer, sale),
        passes_all(has_customer_key(), customer + sale) == (compare(
            customer[0],
            CompareType::Equal,
            sale[0],
        ) == Value::Boolean(true)),
        evaluate_group_key(by_customer_and_year(), customer_sale(customer, sale)) == group_of(
            customer,
            sale[5],
        ),
{
    let pair = customer + sale;
    pair_has_the_values(customer, sale);
    pair_is_read(pair, customer, sale);
    sale_is_read_with_customer(customer, sale);
    group_is_read(customer, sale);
    columns_are_compared(0, 8, pair);
    assert(has_customer_key()[0] == equals(Expression::Column(0), Expression::Column(8)));
}

/// The half amount of a sale is the same when it is read with its customer.
pub proof fn half_amount_is_read(customer: Row, sale: Row, divisor: Value)
    requires
        customer.len() == 8,
        is_sale(sale),
        divisor is Float,
    ensures
        evaluate(half_amount(7, divisor), customer_sale(customer, sale)) == half_amount_of(
            sale,
            1,
            divisor->Float_0,
        ),
{
    half_amount_is(customer_sale(customer, sale), 7, divisor->Float_0);
}

/// What the key of the customer, the half amount and the year of a sale are.
pub proof fn value_columns_are_read(sale: Row, divisor: Value)
    requires
        is_sale(sale),
        divisor is Float,
    ensures
        evaluate(half_amount(1, divisor), sale) == half_amount_of(sale, 1, divisor->Float_0),
        evaluate_each(value_columns(divisor), sale) == seq![
            sale[0],
            half_amount_of(sale, 1, divisor->Float_0),
            sale[5],
        ],
{
    half_amount_is(sale, 1, divisor->Float_0);
    assert(evaluate_each(value_columns(divisor), sale) =~= seq![
        sale[0],
        half_amount_of(sale, 1, divisor->Float_0),
        sale[5],
    ]);
}

/// The sales of each customer, with what is read of the customer.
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
        forall|row: Row| #[trigger] sales.count(row) > 0 ==> row.len() == 6,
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
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 6,
    ensures
        sales.count(sale) > 0,
        row == customer_sale(customer, sale),
        evaluate_group_key(by_customer_and_year(), row) == group_of(customer, sale[5]),
{
    projected_row_has_a_source(sales, sale_columns_with(customer), row);
    let sale = choose|sale: Row| #[trigger]
        sales.count(sale) > 0 && evaluate_each(sale_columns_with(customer), sale) == row;
    customer_sale_is_read(customer, sale);
    sale
}

/// The customer and the sale that a row of the sales with their customers was made from.
pub proof fn find_customer_and_sale_of_row(customers: Rows, sales: Rows, row: Row) -> (found: (Row, Row))
    requires
        customer_sales(customers, sales).count(row) > 0,
        forall|customer: Row| #[trigger] customers.count(customer) > 0 ==> customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 6,
    ensures
        customers.count(found.0) > 0,
        sales.count(found.1) > 0,
        row == customer_sale(found.0, found.1),
        evaluate_group_key(by_customer_and_year(), row) == group_of(found.0, found.1[5]),
{
    let joined = join(customers, sales, has_customer_key());
    projected_row_has_a_source(joined, customer_sale_columns(), row);
    let pair = choose|pair: Row| #[trigger]
        joined.count(pair) > 0 && evaluate_each(customer_sale_columns(), pair) == row;
    assert(product(customers, sales).count(pair) > 0);
    let found = find_rows_of_pair(customers, sales, pair);
    customer_sale_is_read(found.0, found.1);
    found
}

/// The half amounts of the sales to one customer in one year, read of the sales themselves.
proof fn values_of_one_year(sales: Rows, divisor: Value, key: int, year: Value)
    requires
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale(sale),
        divisor is Float,
    ensures
        sales_of(value_rows(sales, divisor), key, year) == project(
            sales_in_year(sales, key, year),
            value_columns(divisor),
        ),
{
    let passes = |sale: Row| sale[0] == Value::Integer(key) && sale[5] == year;
    let passes_projected = |row: Row| row[0] == Value::Integer(key) && row[2] == year;
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies passes_projected(
        evaluate_each(value_columns(divisor), sale),
    ) == passes(sale) by {
        value_columns_are_read(sale, divisor);
    }
    filter_projected_rows(sales, value_columns(divisor), passes, passes_projected);
    assert(sales.filter(passes) =~= sales_in_year(sales, key, year));
    assert(value_rows(sales, divisor).filter(passes_projected) =~= sales_of(
        value_rows(sales, divisor),
        key,
        year,
    ));
}

/// A year in which a customer has sales is one of the two years, and the two differ.
pub proof fn year_with_sales_is_wanted(
    sales: Rows,
    divisor: Value,
    first_year: Value,
    second_year: Value,
    key: int,
    year: Value,
)
    requires
        are_sales(sales, first_year, second_year),
        divisor is Float,
        sales_of(value_rows(sales, divisor), key, year).len() > 0,
    ensures
        is_wanted_year(year, first_year, second_year),
        first_year != second_year,
{
    let found = sales_in_year(sales, key, year);
    values_of_one_year(sales, divisor, key, year);
    projected_rows_are_as_many(found, value_columns(divisor));
    let sale = found.choose();
    assert(found.count(sale) > 0);
    assert(sales.count(sale) > 0);
}

/// The total of the sales of one year to one customer.
proof fn total_of_one_year(
    sales: Rows,
    customer: Row,
    year: Value,
    divisor: Value,
    year_total: YearTotal,
)
    requires
        customer.len() == 8,
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> is_sale(sale) && sale[5] == year,
        divisor is Float,
        is_right_total(year_total, project(sales, value_columns(divisor))),
    ensures
        is_right_output(
            project(sales, sale_columns_with(customer)),
            by_customer_and_year(),
            half_sums(divisor), one_or_none(year_total.has_sales, group_of(customer, year).push(year_total.total))),
{
    let read = project(sales, sale_columns_with(customer));
    let values = project(sales, value_columns(divisor));
    let key = group_of(customer, year);
    let (groups, sums) = (by_customer_and_year(), half_sums(divisor));
    projected_rows_are_as_many(sales, sale_columns_with(customer));
    projected_rows_are_as_many(sales, value_columns(divisor));
    if sales.len() > 0 {
        assert(have_key(read, groups, key)) by {
            assert forall|row: Row| #[trigger] read.count(row) > 0 implies evaluate_group_key(
                groups,
                row,
            ) == key by {
                let sale = find_sale_of_row(sales, customer, row);
            }
        }
        let source = half_amount(1, divisor);
        assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies evaluate(
            half_amount(7, divisor),
            evaluate_each(sale_columns_with(customer), sale),
        ) == evaluate(source, sale) && evaluate(
            Expression::Column(1),
            evaluate_each(value_columns(divisor), sale),
        ) == evaluate(source, sale) by {
            customer_sale_is_read(customer, sale);
            half_amount_is_read(customer, sale, divisor);
            value_columns_are_read(sale, divisor);
        }
        floats_of_projected_rows(
            sales,
            sale_columns_with(customer),
            half_amount(7, divisor),
            source,
        );
        floats_of_projected_rows(sales, value_columns(divisor), Expression::Column(1), source);
        same_floats_have_the_same_sums(
            half_amount(7, divisor),
            read,
            Expression::Column(1),
            values,
            year_total.total,
        );
        let results = seq![year_total.total];
        assert(sums[0] == AggregateFunction::SumOfFloats(half_amount(7, divisor)));
        one_group_has_one_total(read, groups, sums, key, results);
        assert(key + results =~= key.push(year_total.total));
    } else {
        assert(read =~= Multiset::<Row>::empty());
        no_rows_have_no_totals(groups, sums);
    }
}

/// Groups of different years differ.
proof fn groups_of_years_differ(customer: Row, year: Value, other_customer: Row, other_year: Value)
    requires
        year != other_year,
    ensures
        group_of(customer, year) != group_of(other_customer, other_year),
{
    assert(group_of(customer, year)[7] == year);
    assert(group_of(other_customer, other_year)[7] == other_year);
}

/// The sales of one customer in two different years are in different groups.
proof fn years_are_other_groups(
    first: Rows,
    second: Rows,
    customer: Row,
    first_year: Value,
    second_year: Value,
)
    requires
        customer.len() == 8,
        forall|sale: Row| #[trigger]
            first.count(sale) > 0 ==> sale.len() == 6 && sale[5] == first_year,
        forall|sale: Row| #[trigger]
            second.count(sale) > 0 ==> sale.len() == 6 && sale[5] == second_year,
        first_year != second_year,
    ensures
        share_no_group(
            project(first, sale_columns_with(customer)),
            project(second, sale_columns_with(customer)),
            by_customer_and_year(),
        ),
{
    let groups = by_customer_and_year();
    let columns = sale_columns_with(customer);
    let (first_read, second_read) = (project(first, columns), project(second, columns));
    assert forall|a: Row, b: Row| #[trigger]
        first_read.count(a) > 0 && #[trigger] second_read.count(b) > 0 implies evaluate_group_key(
        groups,
        a,
    ) != evaluate_group_key(groups, b) by {
        let sale = find_sale_of_row(first, customer, a);
        let other = find_sale_of_row(second, customer, b);
        groups_of_years_differ(customer, first_year, customer, second_year);
    }
}

/// The totals of the sales of two years to one customer.
proof fn totals_of_two_years(
    first: Rows,
    second: Rows,
    customer: Row,
    first_year: Value,
    second_year: Value,
    divisor: Value,
    first_total: YearTotal,
    second_total: YearTotal,
)
    requires
        customer.len() == 8,
        forall|sale: Row| #[trigger]
            first.count(sale) > 0 ==> is_sale(sale) && sale[5] == first_year,
        forall|sale: Row| #[trigger]
            second.count(sale) > 0 ==> is_sale(sale) && sale[5] == second_year,
        first_year == second_year ==> first.len() == 0,
        divisor is Float,
        is_right_total(first_total, project(first, value_columns(divisor))),
        is_right_total(second_total, project(second, value_columns(divisor))),
    ensures
        is_right_output(
            project(first.add(second), sale_columns_with(customer)),
            by_customer_and_year(),
            half_sums(divisor), one_or_none(
                first_total.has_sales,
                group_of(customer, first_year).push(first_total.total),
            ).add(
                one_or_none(
                    second_total.has_sales,
                    group_of(customer, second_year).push(second_total.total),
                ),
            )),
{
    let (groups, sums) = (by_customer_and_year(), half_sums(divisor));
    let columns = sale_columns_with(customer);
    let (first_read, second_read) = (project(first, columns), project(second, columns));
    project_both(first, second, columns);
    if first.len() == 0 {
        assert(first =~= Multiset::<Row>::empty());
        assert(first_read =~= Multiset::<Row>::empty());
        assert(share_no_group(first_read, second_read, groups));
    } else {
        years_are_other_groups(first, second, customer, first_year, second_year);
    }
    total_of_one_year(first, customer, first_year, divisor, first_total);
    total_of_one_year(second, customer, second_year, divisor, second_total);
    separate_groups_have_separate_totals(
        first_read,
        second_read,
        groups,
        sums,
        one_or_none(first_total.has_sales, group_of(customer, first_year).push(first_total.total)),
        one_or_none(
            second_total.has_sales,
            group_of(customer, second_year).push(second_total.total),
        ),
    );
}

/// The sales to one customer in one year.
pub open spec fn sales_in_year(sales: Rows, key: int, year: Value) -> Rows {
    sales.filter(|sale: Row| sale[0] == Value::Integer(key) && sale[5] == year)
}

/// The sales to a customer are those of the two years.
proof fn sales_are_of_both_years(sales: Rows, first_year: Value, second_year: Value, key: int)
    requires
        are_sales(sales, first_year, second_year),
    ensures
        rows_with_key(sales, 0)(key) == sales_in_year(sales, key, first_year).add(
            sales_in_year(sales, key, second_year),
        ),
        first_year == second_year ==> sales_in_year(sales, key, first_year).len() == 0,
        forall|sale: Row| #[trigger]
            sales_in_year(sales, key, first_year).count(sale) > 0 ==> is_sale(sale) && sale[5]
                == first_year,
        forall|sale: Row| #[trigger]
            sales_in_year(sales, key, second_year).count(sale) > 0 ==> is_sale(sale) && sale[5]
                == second_year,
{
    if first_year == second_year {
        assert(sales =~= Multiset::<Row>::empty());
        assert(sales_in_year(sales, key, first_year) =~= Multiset::<Row>::empty());
    }
    assert(rows_with_key(sales, 0)(key) =~= sales_in_year(sales, key, first_year).add(
        sales_in_year(sales, key, second_year),
    ));
    assert forall|sale: Row| #[trigger]
        sales_in_year(sales, key, first_year).count(sale) > 0 implies is_sale(sale) && sale[5]
        == first_year by {
        assert(sales.count(sale) > 0);
    }
    assert forall|sale: Row| #[trigger]
        sales_in_year(sales, key, second_year).count(sale) > 0 implies is_sale(sale) && sale[5]
        == second_year by {
        assert(sales.count(sale) > 0);
    }
}

/// The totals of one customer are one row for each year with a sale.
proof fn totals_of_customer(
    customers: Rows,
    sales: Rows,
    divisor: Value,
    first_year: Value,
    second_year: Value,
    first_of: spec_fn(int) -> YearTotal,
    second_of: spec_fn(int) -> YearTotal,
    key: int,
)
    requires
        are_customers(customers),
        are_sales(sales, first_year, second_year),
        divisor is Float,
        0 <= key < key_count(),
        is_right_total(first_of(key), sales_of(value_rows(sales, divisor), key, first_year)),
        is_right_total(second_of(key), sales_of(value_rows(sales, divisor), key, second_year)),
    ensures
        is_right_output(
            customer_sales_of(customers, sales)(key),
            by_customer_and_year(),
            half_sums(divisor), one_or_none(
                has_year_total(customers, first_of)(key),
                year_total_of(customers, first_year, first_of)(key),
            ).add(
                one_or_none(
                    has_year_total(customers, second_of)(key),
                    year_total_of(customers, second_year, second_of)(key),
                ),
            )),
{
    let nothing = Multiset::<Row>::empty();
    assert forall|row: Row| #[trigger] sales.count(row) > 0 implies row.len() == 6 by {
        assert(is_sale(row));
    }
    sales_of_customer_are_read(customers, sales, key);
    if has_customer(customers, key) {
        let customer = customer_of(customers, key);
        customer_is_alone(customers, key);
        sales_are_of_both_years(sales, first_year, second_year, key);
        values_of_one_year(sales, divisor, key, first_year);
        values_of_one_year(sales, divisor, key, second_year);
        totals_of_two_years(
            sales_in_year(sales, key, first_year),
            sales_in_year(sales, key, second_year),
            customer,
            first_year,
            second_year,
            divisor,
            first_of(key),
            second_of(key),
        );
    } else {
        no_rows_have_no_totals(by_customer_and_year(), half_sums(divisor));
        assert(nothing.add(nothing) =~= nothing);
    }
}

/// The key that the code in the first value of a group stands for.
pub open spec fn key_of_group(group: Row) -> int {
    key_of_code(group[0]->Text_0)
}

/// The totals of the sales in the two years are those of each customer: one row for each year
/// with a sale.
proof fn wanted_totals_by_key(
    customers: Rows,
    sales: Rows,
    divisor: Value,
    first_year: Value,
    second_year: Value,
    first_of: spec_fn(int) -> YearTotal,
    second_of: spec_fn(int) -> YearTotal,
)
    requires
        are_customers(customers),
        are_sales(sales, first_year, second_year),
        divisor is Float,
        forall|key: int|
            0 <= key < key_count() ==> is_right_total(
                #[trigger] first_of(key),
                sales_of(value_rows(sales, divisor), key, first_year),
            ),
        forall|key: int|
            0 <= key < key_count() ==> is_right_total(
                #[trigger] second_of(key),
                sales_of(value_rows(sales, divisor), key, second_year),
            ),
    ensures
        is_right_output(customer_sales(customers, sales), by_customer_and_year(), half_sums(divisor), optional_rows(
                key_count(),
                has_year_total(customers, first_of),
                year_total_of(customers, first_year, first_of),
            ).add(
                optional_rows(
                    key_count(),
                    has_year_total(customers, second_of),
                    year_total_of(customers, second_year, second_of),
                ),
            )),
{
    let (conditions, columns) = (has_customer_key(), customer_sale_columns());
    let (groups, sums) = (by_customer_and_year(), half_sums(divisor));
    let keys = keys_below(key_count());
    let joined_of = joined_by_key(customers, 0, sales, 0, conditions);
    let read_of = customer_sales_of(customers, sales);
    assert forall|row: Row| #[trigger] sales.count(row) > 0 implies row.len() == 6 by {
        assert(is_sale(row));
    }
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
        assert forall|sale: Row| #[trigger] own_sales.count(sale) > 0 implies sale.len() == 6 by {
            assert(sales.count(sale) > 0);
        }
        let sale = find_sale_of_row(own_sales, customer, row);
    }
    let group_key_of = |group: Row| key_of_group(group);
    let outputs_of = |key: int|
        one_or_none(
            has_year_total(customers, first_of)(key),
            year_total_of(customers, first_year, first_of)(key),
        ).add(
            one_or_none(
                has_year_total(customers, second_of)(key),
                year_total_of(customers, second_year, second_of)(key),
            ),
        );
    assert forall|i: int| 0 <= i < keys.len() implies is_right_output(
        read_of(#[trigger] keys[i]),
        groups,
        sums, outputs_of(keys[i])) by {
        assert(keys[i] == i);
        totals_of_customer(
            customers,
            sales,
            divisor,
            first_year,
            second_year,
            first_of,
            second_of,
            i,
        );
    }
    groups_of_items_have_their_totals(keys, read_of, group_key_of, groups, sums, outputs_of);
    rows_of_keys_are_two_optional_rows(
        key_count(),
        outputs_of,
        has_year_total(customers, first_of),
        year_total_of(customers, first_year, first_of),
        has_year_total(customers, second_of),
        year_total_of(customers, second_year, second_of),
    );
}

/// Some right totals of the sales in other years.
proof fn find_other_totals(
    customers: Rows,
    other_sales: Rows,
    divisor: Value,
    first_year: Value,
    second_year: Value,
) -> (others: Rows)
    requires
        are_customers(customers),
        are_other_sales(other_sales, first_year, second_year),
        divisor is Float,
    ensures
        is_right_output(
            customer_sales(customers, other_sales),
            by_customer_and_year(),
            half_sums(divisor), others),
        forall|row: Row| #[trigger]
            others.count(row) > 0 ==> is_other_total(row, first_year, second_year),
{
    let (groups, sums) = (by_customer_and_year(), half_sums(divisor));
    let other_read = customer_sales(customers, other_sales);
    assert forall|sale: Row| #[trigger] other_sales.count(sale) > 0 implies sale.len() == 6 by {
        assert(is_sale(sale));
    }
    let argument = half_amount(7, divisor);
    assert(has_only_floats(argument, other_read)) by {
        assert forall|row: Row| #[trigger] other_read.count(row) > 0 implies evaluate(
            argument,
            row,
        ) == Value::Null || evaluate(argument, row) is Float by {
            let found = find_customer_and_sale_of_row(customers, other_sales, row);
            half_amount_is_read(found.0, found.1, divisor);
        }
    }
    let others = find_some_totals(other_read, groups, argument);
    assert(sums =~= seq![AggregateFunction::SumOfFloats(argument)]);
    assert forall|row: Row| #[trigger] others.count(row) > 0 implies is_other_total(
        row,
        first_year,
        second_year,
    ) by {
        assert(is_total_of_a_group(row, other_read, groups));
        let source = choose|source: Row|
            {
                &&& #[trigger] other_read.count(source) > 0
                &&& row.len() == groups.len() + 1
                &&& row.take(groups.len() as int) == evaluate_group_key(groups, source)
                &&& row[groups.len() as int] == Value::Null || row[groups.len() as int] is Float
            };
        let found = find_customer_and_sale_of_row(customers, other_sales, source);
        assert(row[7] == row.take(8)[7]);
        assert(is_sale(found.1));
    }
    others
}

/// The sales of the two years are in other groups than those of other years.
proof fn other_years_are_other_groups(
    customers: Rows,
    sales: Rows,
    other_sales: Rows,
    first_year: Value,
    second_year: Value,
)
    requires
        are_customers(customers),
        are_sales(sales, first_year, second_year),
        are_other_sales(other_sales, first_year, second_year),
    ensures
        share_no_group(
            customer_sales(customers, sales),
            customer_sales(customers, other_sales),
            by_customer_and_year(),
        ),
{
    let groups = by_customer_and_year();
    let wanted_read = customer_sales(customers, sales);
    let other_read = customer_sales(customers, other_sales);
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies sale.len() == 6 by {
        assert(is_sale(sale));
    }
    assert forall|sale: Row| #[trigger] other_sales.count(sale) > 0 implies sale.len() == 6 by {
        assert(is_sale(sale));
    }
    assert forall|a: Row, b: Row| #[trigger]
        wanted_read.count(a) > 0 && #[trigger] other_read.count(b) > 0 implies evaluate_group_key(
        groups,
        a,
    ) != evaluate_group_key(groups, b) by {
        let found = find_customer_and_sale_of_row(customers, sales, a);
        let other = find_customer_and_sale_of_row(customers, other_sales, b);
        groups_of_years_differ(found.0, found.1[5], other.0, other.1[5]);
    }
}

/// Right totals of all sales of one kind: the totals that are given for the two years, each of
/// them a right one, and some totals of the other years.
pub proof fn find_year_totals(
    customers: Rows,
    sales: Rows,
    other_sales: Rows,
    divisor: Value,
    first_year: Value,
    second_year: Value,
    first_of: spec_fn(int) -> YearTotal,
    second_of: spec_fn(int) -> YearTotal,
) -> (others: Rows)
    requires
        are_customers(customers),
        are_sales(sales, first_year, second_year),
        are_other_sales(other_sales, first_year, second_year),
        divisor is Float,
        forall|key: int|
            0 <= key < key_count() ==> is_right_total(
                #[trigger] first_of(key),
                sales_of(value_rows(sales, divisor), key, first_year),
            ),
        forall|key: int|
            0 <= key < key_count() ==> is_right_total(
                #[trigger] second_of(key),
                sales_of(value_rows(sales, divisor), key, second_year),
            ),
    ensures
        is_right_output(
            customer_sales(customers, sales.add(other_sales)),
            by_customer_and_year(),
            half_sums(divisor), optional_rows(
                key_count(),
                has_year_total(customers, first_of),
                year_total_of(customers, first_year, first_of),
            ).add(
                optional_rows(
                    key_count(),
                    has_year_total(customers, second_of),
                    year_total_of(customers, second_year, second_of),
                ),
            ).add(others)),
        forall|row: Row| #[trigger]
            others.count(row) > 0 ==> is_other_total(row, first_year, second_year),
{
    let (conditions, columns) = (has_customer_key(), customer_sale_columns());
    let (groups, sums) = (by_customer_and_year(), half_sums(divisor));
    join_both_right(customers, sales, other_sales, conditions);
    project_both(
        join(customers, sales, conditions),
        join(customers, other_sales, conditions),
        columns,
    );
    wanted_totals_by_key(customers, sales, divisor, first_year, second_year, first_of, second_of);
    let others = find_other_totals(customers, other_sales, divisor, first_year, second_year);
    other_years_are_other_groups(customers, sales, other_sales, first_year, second_year);
    separate_groups_have_separate_totals(
        customer_sales(customers, sales),
        customer_sales(customers, other_sales),
        groups,
        sums,
        optional_rows(
            key_count(),
            has_year_total(customers, first_of),
            year_total_of(customers, first_year, first_of),
        ).add(
            optional_rows(
                key_count(),
                has_year_total(customers, second_of),
                year_total_of(customers, second_year, second_of),
            ),
        ),
        others,
    );
    others
}

} // verus!
