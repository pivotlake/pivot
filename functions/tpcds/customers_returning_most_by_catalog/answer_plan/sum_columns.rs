//! What the columns of the sums can have in them, going by the types of the tables: customers
//! are numbers, and states are texts. So a sum that no wanted customer has a key for is in no
//! row of the join with the customers.

use super::address_states::join_with_states;
use super::averaged_totals::{are_states, is_state};
use super::kit_joined_keys::projected_row_has_all_columns;
use super::kit_lost_rows::has_all_but;
use super::plan_parts::*;
use super::split_returns::are_address_rows;
use super::state_totals::{of_state, stand_for, stand_for_state};
use super::sum_returns::{has_key, is_sum_of_key};
use super::sums_of_workers::{group_has_a_source, last_three, parts_of};
use super::worker_sums::{state_and_sum, sums_of};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::projected_rows::{all_columns_are_the_row, projected_row_has_a_source};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or};
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::{Table, has_types, rows_have_their_types};
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::multiset::Multiset::dom_ensures};

pub open spec fn is_number(value: Value) -> bool {
    value is Null || value is Integer
}

/// The key of a customer in the state.
pub open spec fn only_key_of_customer() -> Seq<Expression> {
    seq![Expression::Column(11)]
}

proof fn a_pair_has_two_rows(row: Row, others: Rows, pair: Row) -> (other: Row)
    requires
        pair_with_each(row, others).count(pair) > 0,
    ensures
        others.count(other) > 0,
        pair == row + other,
    decreases others.len(),
{
    let other = others.choose();
    assert(others.count(other) > 0);
    if pair == row + other {
        other
    } else {
        a_pair_has_two_rows(row, others.remove(other), pair)
    }
}

/// A row of a product is a row of the first and one of the second.
proof fn find_rows_of_pair(left: Rows, right: Rows, pair: Row) -> (rows: (Row, Row))
    requires
        product(left, right).count(pair) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        pair == rows.0 + rows.1,
    decreases left.len(),
{
    let row = left.choose();
    assert(left.count(row) > 0);
    if pair_with_each(row, right).count(pair) > 0 {
        (row, a_pair_has_two_rows(row, right, pair))
    } else {
        find_rows_of_pair(left.remove(row), right, pair)
    }
}

/// A row of a join was made from a row of the first and one of the second.
proof fn find_joined_rows(
    left: Rows,
    right: Rows,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
    row: Row,
) -> (rows: (Row, Row))
    requires
        project(filter(product(left, right), conditions), outputs).count(row) > 0,
    ensures
        left.count(rows.0) > 0,
        right.count(rows.1) > 0,
        row == evaluate_each(outputs, rows.0 + rows.1),
{
    let pairs = filter(product(left, right), conditions);
    projected_row_has_a_source(pairs, outputs, row);
    let pair = choose|pair: Row| #[trigger]
        pairs.count(pair) > 0 && evaluate_each(outputs, pair) == row;
    assert(product(left, right).count(pair) > 0);
    find_rows_of_pair(left, right, pair)
}

/// The columns that are read from a table have the types of the table.
pub proof fn read_columns_have_their_types(table: &ParquetTable, columns: Seq<usize>, row: Row)
    requires
        has_columns(table.column_types(), columns),
        project(table_rows(table.rows_by_row_group()), read_columns(columns)).count(row) > 0,
    ensures
        row.len() == columns.len(),
        forall|place: int|
            0 <= place < columns.len() && table.column_types()[(#[trigger] columns[place]) as int]
                == Type::Int32 ==> is_number(row[place]),
        forall|place: int|
            0 <= place < columns.len() && table.column_types()[(#[trigger] columns[place]) as int]
                == Type::Utf8 ==> is_state(row[place]),
{
    let groups = table.rows_by_row_group();
    a_scan_is_a_projection(groups, columns);
    scanned_rows_are_from_the_table(groups, columns, row);
    let (row_group, i) = choose|row_group: int, i: int|
        0 <= row_group < groups.len() && 0 <= i < groups[row_group].len() && row == pick_columns(
            #[trigger] groups[row_group][i],
            columns,
        );
    let source = groups[row_group][i];
    rows_have_their_types(table);
    assert(has_types(source, table.column_types()));
    assert forall|place: int|
        0 <= place < columns.len() && table.column_types()[(#[trigger] columns[place]) as int]
            == Type::Int32 implies is_number(row[place]) by {
        let column = columns[place] as int;
        assert(row[place] == source[column]);
        assert(is_null_or_value(source, column, table.column_types()[column]));
        assert(is_null_or::<i32>(source, column));
        if source[column] != Value::Null {
            let value = choose|value: i32| #[trigger] value.sql_value() == source[column];
            assert(source[column] == Value::Integer(value as int));
        }
    }
    assert forall|place: int|
        0 <= place < columns.len() && table.column_types()[(#[trigger] columns[place]) as int]
            == Type::Utf8 implies is_state(row[place]) by {
        let column = columns[place] as int;
        assert(row[place] == source[column]);
        assert(is_null_or_value(source, column, table.column_types()[column]));
        assert(is_null_or::<&[u8]>(source, column));
        if source[column] != Value::Null {
            let value = choose|value: &[u8]| #[trigger] value.sql_value() == source[column];
            assert(source[column] == Value::Text(value@));
        }
    }
}

/// The addresses of the plan have a number as key, and a state.
pub proof fn addresses_have_keys(table: &ParquetTable, tables: Seq<Rows>)
    requires
        tables.len() > 0,
        tables[0] == table_rows(table.rows_by_row_group()),
        has_columns(table.column_types(), seq![0usize, 8]),
        table.column_types()[0] == Type::Int32,
    ensures
        are_address_rows(states_of_addresses(tables)),
{
    let columns = seq![0usize, 8];
    assert(read_columns(columns) =~= key_and_state());
    assert forall|row: Row| #[trigger] states_of_addresses(tables).count(row) > 0 implies row.len()
        == 2 && (row[0] is Integer || row[0] is Null) by {
        read_columns_have_their_types(table, columns, row);
        assert(table.column_types()[columns[0] as int] == Type::Int32);
    }
}

/// The sums of the plan are the sums of the returns with their states.
pub proof fn sums_of_year_are_sums(tables: Seq<Rows>, constants: Row)
    ensures
        returns_with_states(tables, constants) == join_with_states(
            states_of_addresses(tables),
            returns_of_year(tables, constants),
        ),
        sums_of_year(tables, constants) == sums_of(returns_with_states(tables, constants)),
{
    let returned = returns_with_states(tables, constants);
    let sums = sums_of(returned);
    assert forall|row: Row| #[trigger] sums.count(row) > 0 implies evaluate_each(
        first_three(),
        row,
    ) == row by {
        let source = group_has_a_source(returned, customer_and_state(), sum_of_amounts(), row);
        assert(evaluate_each(first_three(), row) =~= row);
    }
    all_columns_are_the_row(sums, first_three());
}

/// Whether each sum has a customer, a state and a sum.
pub open spec fn are_sum_rows(sums: Rows) -> bool {
    forall|row: Row| #[trigger]
        sums.count(row) > 0 ==> row.len() == 3 && is_number(row[0]) && is_state(row[1])
}

pub proof fn sums_have_customers_and_states(
    (address_table, return_table): (&ParquetTable, &ParquetTable),
    tables: Seq<Rows>,
    constants: Row,
)
    requires
        tables.len() > 1,
        tables[0] == table_rows(address_table.rows_by_row_group()),
        tables[1] == table_rows(return_table.rows_by_row_group()),
        has_columns(address_table.column_types(), seq![0usize, 8]),
        address_table.column_types()[8] == Type::Utf8,
        has_columns(return_table.column_types(), seq![0usize, 10, 7, 20]),
        return_table.column_types()[7] == Type::Int32,
    ensures
        are_sum_rows(sums_of_year(tables, constants)),
{
    let sums = sums_of_year(tables, constants);
    let returned = returns_with_states(tables, constants);
    sums_of_year_are_sums(tables, constants);
    let (address_columns, return_columns) = (seq![0usize, 8], seq![0usize, 10, 7, 20]);
    assert(read_columns(address_columns) =~= key_and_state());
    assert(read_columns(return_columns) =~= columns_of_return());
    assert forall|row: Row| #[trigger] sums.count(row) > 0 implies row.len() == 3 && is_number(
        row[0],
    ) && is_state(row[1]) by {
        let source = group_has_a_source(returned, customer_and_state(), sum_of_amounts(), row);
        assert(row[0] == source[1] && row[1] == source[0]);
        let (address, of_year) = find_joined_rows(
            states_of_addresses(tables),
            returns_of_year(tables, constants),
            is_address_of_return(),
            state_customer_and_amount(),
            source,
        );
        read_columns_have_their_types(address_table, address_columns, address);
        assert(address_table.column_types()[address_columns[1] as int] == Type::Utf8);
        let (one_return, day) = find_joined_rows(
            all_returns(tables),
            days_of_year(tables, constants),
            is_day_of_return(),
            return_after_day(),
            of_year,
        );
        read_columns_have_their_types(return_table, return_columns, one_return);
        assert(return_table.column_types()[return_columns[2] as int] == Type::Int32);
        assert(source[0] == address[1]);
        assert(source[1] == of_year[1]);
        assert(of_year[1] == one_return[2]);
    }
}

/// Whether each customer has all columns, and a number as key.
pub open spec fn are_customer_rows(customers: Rows) -> bool {
    forall|row: Row| #[trigger] customers.count(row) > 0 ==> row.len() == 16 && is_number(row[11])
}

pub proof fn customers_have_keys(table: &ParquetTable, tables: Seq<Rows>, constants: Row)
    requires
        tables.len() > 4,
        tables[4] == table_rows(table.rows_by_row_group()),
        has_columns(table.column_types(), seq![4usize, 0, 1, 7, 8, 9]),
        table.column_types()[0] == Type::Int32,
    ensures
        are_customer_rows(customers_in_state(tables, constants)),
{
    let columns = seq![4usize, 0, 1, 7, 8, 9];
    assert(read_columns(columns) =~= columns_of_customer());
    let addresses = addresses_in_state(tables, constants);
    assert forall|row: Row| #[trigger]
        customers_in_state(tables, constants).count(row) > 0 implies row.len() == 16 && is_number(
        row[11],
    ) by {
        let (address, customer) = find_joined_rows(
            addresses,
            all_customers(tables),
            is_address_of_customer(),
            address_and_customer(),
            row,
        );
        assert(project(tables[3], columns_of_address()).count(address) > 0);
        projected_row_has_all_columns(tables[3], columns_of_address(), address);
        read_columns_have_their_types(table, columns, customer);
        assert(table.column_types()[columns[1] as int] == Type::Int32);
        assert(row[11] == customer[1]);
    }
}

/// Whether a sum is left out, because it is of no wanted customer.
pub open spec fn is_sum_left_out(customers: Rows) -> spec_fn(Row) -> bool {
    |row: Row| !is_sum_of_key(project(customers, only_key_of_customer()))(row)
}

pub proof fn wanted_sums_are_all_but_those_left_out(sums: Rows, customers: Rows)
    ensures
        has_all_but(
            sums.filter(is_sum_of_key(project(customers, only_key_of_customer()))),
            sums,
            is_sum_left_out(customers),
        ),
{
}

/// A sum that is left out is of none of the customers.
pub proof fn a_sum_left_out_is_of_no_customer(
    customers: Rows,
    sums: Rows,
    customer: Row,
    sum: Row,
)
    requires
        are_customer_rows(customers),
        are_sum_rows(sums),
        customers.count(customer) > 0,
        sums.count(sum) > 0,
        is_sum_left_out(customers)(sum),
    ensures
        !passes_all(is_customer_of_sum(), customer + sum),
{
    if passes_all(is_customer_of_sum(), customer + sum) {
        reveal_with_fuel(evaluate, 2);
        let pair = customer + sum;
        assert(evaluate(is_customer_of_sum()[0], pair) == Value::Boolean(true));
        assert(pair[11] == customer[11]);
        assert(pair[16] == sum[0]);
        assert(customer[11] == sum[0] && sum[0] is Integer);
        let keys = project(customers, only_key_of_customer());
        a_row_is_projected(customers, only_key_of_customer(), customer);
        let key = evaluate_each(only_key_of_customer(), customer);
        assert(keys.count(key) > 0 && key[0] == sum[0]);
        assert(has_key(keys, sum[0]));
    }
}

/// Every row is in the projection.
proof fn a_row_is_projected(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        rows.count(row) > 0,
    ensures
        project(rows, expressions).count(evaluate_each(expressions, row)) > 0,
{
    let rest = rows.remove(row);
    assert(rest.insert(row) =~= rows);
    sql_semantics::facts::properties::project_adds_a_row(rest, expressions, row);
}

/// The states that the plan averages are there once each.
pub proof fn averaged_states_are_states(customers: Rows, sums: Rows)
    requires
        are_customer_rows(customers),
        are_sum_rows(sums),
    ensures
        are_states(
            states_with_sums(
                project(
                    filter(product(customers, sums), is_customer_of_sum()),
                    customer_state_and_sum(),
                ),
            ),
        ),
{
    let of_customers = project(
        filter(product(customers, sums), is_customer_of_sum()),
        customer_state_and_sum(),
    );
    let states = states_with_sums(of_customers);
    let all_states = project(of_customers, only_state_of_sum());
    assert forall|state: Row| #[trigger] states.count(state) > 0 implies states.count(state) == 1
        && state.len() == 1 && is_state(state[0]) by {
        assert(all_states.dom().contains(state));
        assert(all_states.count(state) > 0);
        projected_row_has_a_source(of_customers, only_state_of_sum(), state);
        let source = choose|source: Row| #[trigger]
            of_customers.count(source) > 0 && evaluate_each(only_state_of_sum(), source) == state;
        let (customer, sum) = find_joined_rows(
            customers,
            sums,
            is_customer_of_sum(),
            customer_state_and_sum(),
            source,
        );
        assert(state[0] == source[15]);
        assert(source[15] == sum[1]);
    }
}

/// Totals that stand for the sums are of their states.
pub proof fn totals_have_states(sent: Rows, sums: Rows)
    requires
        stand_for(parts_of(sent), project(sums, state_and_sum())),
        are_sum_rows(sums),
    ensures
        forall|part: Row| #[trigger]
            parts_of(sent).count(part) > 0 ==> part.len() == 3 && is_state(part[0]),
{
    let parts = parts_of(sent);
    let of_sums = project(sums, state_and_sum());
    assert forall|part: Row| #[trigger] parts.count(part) > 0 implies part.len() == 3 && is_state(
        part[0],
    ) by {
        projected_row_has_all_columns(
            filter(sent, super::sums_of_workers::has_a_count()),
            last_three(),
            part,
        );
        let key = evaluate_group_key(only_first(), part);
        assert(of_state(parts, key).count(part) > 0);
        assert(stand_for_state(parts, of_sums, key));
        let own = of_state(of_sums, key).choose();
        assert(of_state(of_sums, key).count(own) > 0);
        assert(evaluate_group_key(only_first(), own)[0] == own[0]);
        assert(key[0] == part[0]);
        projected_row_has_a_source(sums, state_and_sum(), own);
        let sum = choose|sum: Row| #[trigger]
            sums.count(sum) > 0 && evaluate_each(state_and_sum(), sum) == own;
        assert(own[0] == sum[1]);
    }
}

} // verus!
