//! The totals of one kind of sale, for customers that are given as a chain, by the sales of
//! the two years alone. In place of the plan's scan of all sales of the kind there is a scan
//! that only sends the sales to one of these customers on a day of the two years, which is all
//! that the two joins keep then. The totals are sums of floats, which have several right
//! values: the chain is run once, and what it sent then is what the rest reads.

use super::column_values::all_are_wide;
use super::float_group_columns::float_sums_read_computed_columns;
use super::float_groups::{
    is_returned_as_it_is, sends_one_of, settle_rows, sum_floats_of_groups, sum_of_floats,
};
use super::half_amounts::half_amount;
use super::kit_compute::compute_rows;
use super::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views, or,
    read_constant,
};
use super::kit_filter::keep_rows;
use super::kit_group_columns::keys_of_expressions;
use super::kit_group_keys::can_be_group_keys;
use super::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use super::kit_join_sides::join_keeping_first;
use super::kit_lost_rows::{join_loses_no_other_rows, join_with_lost_misses_no_row, sends_all_but};
use super::kit_rows::sends_exactly;
use super::kit_scalar::ExecNumberType;
use super::kit_scan::scan_rows;
use super::kit_share::{run_with_source, share_rows};
use super::kit_value::{ExecValue, read_int32_constant};
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use super::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use super::plan_shape::{customer_columns, date_columns, sale_columns};
use super::possible_totals::{find_some_totals, is_right_output};
use super::sale_rows::{
    are_date_rows, are_sale_rows, dates_in_years_are_date_rows, has_same_date, in_years,
    sale_in_year_columns, sales_in_years,
};
use super::six_families::{are_plan_constants, divisor_of};
use super::sold_rows::{
    are_read_rows_typed, dates_of_two_years, find_sale_and_date_of_row, read_dates, read_sales,
    sales_with_years_are_sales, sold_in_two_years, sold_rows_have_floats,
};
use super::year_totals::{
    by_customer_and_year, customer_sale_columns, customer_sales, half_sums, has_customer_key,
};
use crate::{accepts_constant_types, accepts_table_types, table_count};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::query::{rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate_to_any};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The types of the key, the id, the names, and four more columns of a customer.
pub open spec fn customer_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]
}

/// The types of a sale to a customer: seven texts of the customer, the four amounts and the
/// year.
pub open spec fn sold_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The types of a total: seven texts of the customer, the year and the sum.
pub open spec fn total_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
    ]
}

/// The table that has the sales of a kind.
pub open spec fn sales_table(kind: int) -> int {
    3 * kind + 1
}

/// A sale that the scan leaves out, and that is on one of the days, is to none of the
/// customers: the row that the first join makes of it has a customer that is equal to the key
/// of no customer.
proof fn a_sale_left_out_is_to_no_customer(customers: Rows, days: Rows, sale: Row, day: Row)
    requires
        days.count(day) > 0,
        sale.len() == 6,
        day.len() == 2,
        has_key_of_no_row(seq![customers, days], seq![0usize, 0usize], seq![0usize, 1usize])(sale),
        passes_all(has_same_date(), sale + day),
    ensures
        !is_equal_to_a_key(evaluate_each(sale_in_year_columns(), sale + day)[0], customers, 0),
{
    let key_rows = seq![customers, days];
    let pair = sale + day;
    assert(pair[1] == sale[1] && pair[6] == day[0] && pair[0] == sale[0]);
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(has_same_date()[0], pair) == Value::Boolean(true));
    assert(are_equal(day[0], sale[1]));
    equal_values_have_a_key(days, 0, day, sale[1]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![0usize, 1usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize][f] as int,
        );
    assert(f == 0);
    assert(evaluate_each(sale_in_year_columns(), pair)[0] == evaluate(
        sale_in_year_columns()[0],
        pair,
    ));
}

/// A sale whose customer is equal to the key of no customer is not joined with any customer.
proof fn a_sale_to_no_customer_is_not_joined(customers: Rows, customer: Row, sold: Row)
    requires
        customers.count(customer) > 0,
        customer.len() == 8,
        sold.len() == 6,
        !is_equal_to_a_key(sold[0], customers, 0),
    ensures
        !passes_all(has_customer_key(), customer + sold),
{
    if passes_all(has_customer_key(), customer + sold) {
        let pair = customer + sold;
        assert(pair[0] == customer[0] && pair[8] == sold[0]);
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(has_customer_key()[0], pair) == Value::Boolean(true));
        assert(are_equal(customer[0], sold[0]));
        equal_values_have_a_key(customers, 0, customer, sold[0]);
    }
}

/// The sales of a kind in the two years to the customers that `customers` sends, each with
/// its year: the seven columns of the customer after the key, the four amounts and the year.
fn read_sold(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    kind: usize,
    customers: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
) -> (sold: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        kind < 3,
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        all_are_wide(customer_rows, 8),
        are_read_rows_typed(rows_of_tables(tables@)),
    ensures
        sold.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sold,
            sold_in_two_years(
                customer_rows,
                rows_of_tables(tables@),
                constants.rows()[0],
                kind as int,
            ),
            sold_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let sales_table: usize = 3 * kind + 1;
    let sale_columns: Vec<usize> = if kind == 0 {
        vec![3, 0, 17, 16, 14, 15]
    } else if kind == 1 {
        vec![3, 0, 25, 24, 22, 23]
    } else {
        vec![4, 0, 25, 24, 22, 23]
    };
    proof {
        assert(accepts_table_types(sales_table as int, tables[sales_table as int].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[sales_table as int] == table_rows(
            tables[sales_table as int].rows_by_row_group(),
        ));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(sale_columns@ =~= super::plan_shape::sale_columns(kind as int));
    }
    let types_of_customers = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ];
    assert(types_of_customers@ =~= customer_types());

    // The days of the two years.
    let columns = vec![0, 6];
    let day_types = vec![Type::Int32, Type::Int32];
    proof {
        assert(columns@ =~= date_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= day_types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let years = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(
            column(1),
            CompareType::Equal,
            arithmetic(
                constant(read_int32_constant(constants, 0)),
                ArithmeticOperator::Add,
                constant(ExecValue::Integer(1)),
                ExecNumberType::Integer { smallest: i32::MIN as i128, largest: i32::MAX as i128 },
            ),
        ),
    ];
    assert(expression_views(years@) =~= in_years(given[0], Value::Integer(1))[0]->Or_0);
    let conditions = vec![or(years)];
    assert(expression_views(conditions@) =~= in_years(given[0], Value::Integer(1)));
    let kept_days = keep_rows(all_days, conditions, &day_types);
    let ghost day_rows = dates_of_two_years(all_tables, given);
    assert(sends_exactly(kept_days, day_rows, day_types@));
    proof {
        dates_in_years_are_date_rows(read_dates(all_tables), given[0], Value::Integer(1));
    }

    // The customers and the days each have two readers: one for the join, and one for the scan
    // of the sales.
    let (mut day_readers, shared_days) = share_rows(kept_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, day_types@));
    assert(sends_exactly(day_keys, day_rows, day_types@));
    let (mut customer_readers, shared_customers) = share_rows(customers, 2);
    let ghost both_customer_readers = customer_readers@;
    let customer_keys = customer_readers.pop().unwrap();
    let customers = customer_readers.pop().unwrap();
    assert(customer_keys == both_customer_readers[1] && customers == both_customer_readers[0]);
    assert(sends_exactly(customers, customer_rows, types_of_customers@));
    assert(sends_exactly(customer_keys, customer_rows, types_of_customers@));

    // The sales to these customers.
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(pick_columns(tables[sales_table as int].column_types(), sale_columns@)
            =~= sale_types@);
    }
    let ghost key_rows = seq![customer_rows, day_rows];
    let ghost key_types = seq![types_of_customers@, day_types@];
    let ghost key_chains = seq![customer_keys, day_keys];
    let chains_with_keys = vec![customer_keys, day_keys];
    let (key_columns, filter_columns) = (vec![0, 0], vec![0, 1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![0usize, 1usize]);
    }
    let sales = select_rows_with_keys(
        dispatcher,
        &tables[sales_table],
        sale_columns,
        &sale_types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = read_sales(all_tables, kind as int);
    let ghost is_left_out = has_key_of_no_row(key_rows, seq![0usize, 0usize], seq![0usize, 1usize]);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales with the years of their days.
    let (keys, keys_of_days) = (vec![1], vec![0]);
    let (kept, kept_of_days) = (vec![0, 2, 3, 4, 5], vec![1]);
    let with_years_types = vec![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 6, keys_of_days@) =~= has_same_date());
        assert(joined_columns(kept@, 6, kept_of_days@) =~= sale_in_year_columns());
        assert(pick_columns(sale_types@, kept@) + pick_columns(day_types@, kept_of_days@)
            =~= with_years_types@);
    }
    let with_years = join_on_equal_columns(
        sales,
        days,
        (&sale_types, &day_types),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    let ghost with_years_rows = sales_in_years(sale_rows, day_rows);
    let ghost is_to_no_customer = |row: Row| !is_equal_to_a_key(row[0], customer_rows, 0);
    proof {
        assert(are_sale_rows(sale_rows));
        assert forall|sale: Row, day: Row|
            #![trigger sale_rows.count(sale), day_rows.count(day)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && day_rows.count(day) > 0
                && passes_all(has_same_date(), sale + day) implies is_to_no_customer(
            evaluate_each(sale_in_year_columns(), sale + day),
        ) by {
            a_sale_left_out_is_to_no_customer(customer_rows, day_rows, sale, day);
        }
        join_loses_no_other_rows(
            with_years,
            (sales, sale_rows, is_left_out, sale_types@),
            (days, day_rows, day_types@),
            has_same_date(),
            sale_in_year_columns(),
            is_to_no_customer,
            with_years_types@,
        );
    }
    assert(sends_all_but(with_years, with_years_rows, is_to_no_customer, with_years_types@));

    // The sales to the customers, who are the side that is kept in memory.
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1, 2, 3, 4, 5, 6, 7], vec![1, 2, 3, 4, 5]);
    proof {
        assert(equal_columns(keys@, 8, keys_of_sales@) =~= has_customer_key());
        assert(joined_columns(kept@, 8, kept_of_sales@) =~= customer_sale_columns());
        assert(pick_columns(types_of_customers@, kept@) + pick_columns(
            with_years_types@,
            kept_of_sales@,
        ) =~= sold_types());
    }
    let sold = join_keeping_first(
        customers,
        with_years,
        (&types_of_customers, &with_years_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    proof {
        assert forall|customer: Row, row: Row|
            #![trigger customer_rows.count(customer), with_years_rows.count(row)]
            with_years_rows.count(row) > 0 && is_to_no_customer(row) && customer_rows.count(
                customer,
            ) > 0 implies !passes_all(has_customer_key(), customer + row) by {
            find_sale_and_date_of_row(sale_rows, day_rows, row);
            a_sale_to_no_customer_is_not_joined(customer_rows, customer, row);
        }
        join_with_lost_misses_no_row(
            sold,
            (customers, customer_rows, types_of_customers@),
            (with_years, with_years_rows, is_to_no_customer, with_years_types@),
            has_customer_key(),
            customer_sale_columns(),
            sold_types(),
        );
    }
    assert(sends_exactly(sold, customer_sales(customer_rows, with_years_rows), sold_types()));
    let with_days = run_with_source(shared_days, sold);
    run_with_source(shared_customers, with_days)
}

/// The seven columns of the customer and the year, and then the half amount: what pivot's
/// `GROUP BY` reads.
pub open spec fn keys_and_half_amount(divisor: Value) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(11),
        half_amount(7, divisor),
    ]
}

/// The half amount of a sale to a customer, as the plan calculates it. `divisor` is the
/// constant that the plan divides by.
fn calculate_half_amount(constants: &RecordBatch, divisor: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        divisor < constants.column_types().len(),
        constants.column_types()[divisor as int] == Type::Float64,
    ensures
        result matches Ok(half) ==> half@ == half_amount(7, constants.rows()[0][divisor as int]),
{
    let ten_digits = ExecNumberType::Decimal { precision: 10, scale: 2 };
    let without_cost = arithmetic(
        column(7),
        ArithmeticOperator::Subtract,
        column(8),
        ExecNumberType::Decimal { precision: 8, scale: 2 },
    );
    let without_discount = arithmetic(
        without_cost,
        ArithmeticOperator::Subtract,
        column(9),
        ExecNumberType::Decimal { precision: 9, scale: 2 },
    );
    let amount = arithmetic(
        cast(without_discount, ten_digits),
        ArithmeticOperator::Add,
        cast(column(10), ExecNumberType::Decimal { precision: 10, scale: 2 }),
        ExecNumberType::Decimal { precision: 10, scale: 2 },
    );
    Ok(
        arithmetic(
            cast(amount, ExecNumberType::Double),
            ArithmeticOperator::Divide,
            read_constant(constants, divisor, &Type::Float64)?,
            ExecNumberType::Double,
        ),
    )
}

/// The seven columns of the customer, the year and the half amount of each sale that `sold`
/// sends.
fn compute_half_amounts(
    constants: &RecordBatch,
    divisor_column: usize,
    sold: RecordBatchOperatorSpec,
    Ghost(sold_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        divisor_column < constants.column_types().len(),
        constants.column_types()[divisor_column as int] == Type::Float64,
        sends_exactly(sold, sold_rows, sold_types()),
    ensures
        result matches Ok(computed) ==> {
            &&& computed.worker_count() == sold.worker_count()
            &&& sends_exactly(
                computed,
                project(
                    sold_rows,
                    keys_and_half_amount(constants.rows()[0][divisor_column as int]),
                ),
                total_types(),
            )
        },
{
    let types_of_sold = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    assert(types_of_sold@ =~= sold_types());
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(11),
        calculate_half_amount(constants, divisor_column)?,
    ];
    assert(expression_views(outputs@) =~= keys_and_half_amount(
        constants.rows()[0][divisor_column as int],
    ));
    let computed_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
    ];
    assert(computed_types@ =~= total_types());
    Ok(compute_rows(sold, outputs, &types_of_sold, &computed_types))
}

/// The eight columns that the sums are grouped by.
pub open spec fn eight_keys() -> Seq<usize> {
    seq![0usize, 1, 2, 3, 4, 5, 6, 7]
}

/// A right output of pivot's `GROUP BY` over the computed rows is a right output of the plan's
/// `GROUP BY` over the sales with their customers.
proof fn sums_of_computed_rows_are_right(sold_rows: Rows, divisor: Value, output: Rows)
    requires
        aggregate_to_any(
            project(sold_rows, keys_and_half_amount(divisor)),
            read_columns(eight_keys()),
            sum_of_floats(8),
        )(output),
    ensures
        is_right_output(sold_rows, by_customer_and_year(), half_sums(divisor), output),
{
    let expressions = keys_and_half_amount(divisor);
    assert(keys_of_expressions(eight_keys(), expressions) =~= by_customer_and_year());
    assert(seq![AggregateFunction::SumOfFloats(expressions[8])] =~= half_sums(divisor));
    assert(is_right_output(
        project(sold_rows, expressions),
        read_columns(eight_keys()),
        sum_of_floats(8),
        output,
    )) by {
        reveal(is_right_output);
    }
    float_sums_read_computed_columns(sold_rows, expressions, eight_keys(), 8, output);
}

/// There are right totals of the sales in the two years to some customers at all: every half
/// amount is a float or NULL.
proof fn find_right_totals(customer_rows: Rows, tables: Seq<Rows>, constants: Row, kind: int) -> (some:
    Rows)
    requires
        all_are_wide(customer_rows, 8),
        are_read_rows_typed(tables),
        are_plan_constants(constants),
        0 <= kind < 3,
    ensures
        is_right_output(
            sold_in_two_years(customer_rows, tables, constants, kind),
            by_customer_and_year(),
            half_sums(divisor_of(constants, kind)),
            some,
        ),
{
    let divisor = divisor_of(constants, kind);
    let sale_rows = read_sales(tables, kind);
    let day_rows = dates_of_two_years(tables, constants);
    dates_in_years_are_date_rows(read_dates(tables), constants[0], Value::Integer(1));
    sales_with_years_are_sales(sale_rows, day_rows);
    sold_rows_have_floats(customer_rows, sales_in_years(sale_rows, day_rows), divisor);
    find_some_totals(
        sold_in_two_years(customer_rows, tables, constants, kind),
        by_customer_and_year(),
        half_amount(7, divisor),
    )
}

/// The totals of the sales of kind `kind` in the two years to the customers that `customers`
/// sends: for each customer and year, a right sum of the half amounts. The totals that the
/// chain sends are returned too.
pub fn read_totals(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    kind: usize,
    customers: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
) -> (result: Result<(RecordBatchOperatorSpec, Ghost<Rows>), UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_plan_constants(constants.rows()[0]),
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        kind < 3,
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        all_are_wide(customer_rows, 8),
        are_read_rows_typed(rows_of_tables(tables@)),
    ensures
        result matches Ok((totals, total_rows)) ==> {
            &&& totals.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(totals, total_rows@, total_types())
            &&& is_right_output(
                sold_in_two_years(
                    customer_rows,
                    rows_of_tables(tables@),
                    constants.rows()[0],
                    kind as int,
                ),
                by_customer_and_year(),
                half_sums(divisor_of(constants.rows()[0], kind as int)),
                total_rows@,
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let divisor_column: usize = if kind == 0 {
        1
    } else if kind == 1 {
        16
    } else {
        29
    };
    let ghost divisor = divisor_of(given, kind as int);
    assert(divisor == given[divisor_column as int]);
    let sold = read_sold(dispatcher, constants, tables, kind, customers, Ghost(customer_rows));
    let ghost sold_rows = sold_in_two_years(customer_rows, all_tables, given, kind as int);
    let computed = compute_half_amounts(constants, divisor_column, sold, Ghost(sold_rows))?;
    let ghost computed_rows = project(sold_rows, keys_and_half_amount(divisor));
    let computed_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
    ];
    assert(computed_types@ =~= total_types());
    let keys = vec![0, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(keys@ =~= eight_keys());
        assert(can_be_group_keys(computed_types@, keys@));
        assert forall|i: int| 0 <= i < keys.len() implies is_returned_as_it_is(
            computed_types[#[trigger] keys[i] as int],
        ) by {}
        assert(pick_columns(computed_types@, keys@) + seq![Type::Float64] =~= total_types());
    }
    let groups = sum_floats_of_groups(computed, keys, 8, &computed_types);
    let ghost are_right = |output: Rows|
        is_right_output(sold_rows, by_customer_and_year(), half_sums(divisor), output);
    proof {
        assert(sends_one_of(
            groups,
            aggregate_to_any(computed_rows, read_columns(eight_keys()), sum_of_floats(8)),
        ));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            groups.can_send(sent, true) implies are_right(rows_of_workers(sent)) by {
            sums_of_computed_rows_are_right(sold_rows, divisor, rows_of_workers(sent));
        }
        let some = find_right_totals(customer_rows, all_tables, given, kind as int);
        assert(are_right(some));
    }
    let (totals, total_rows) = settle_rows(groups, Ghost(total_types()), Ghost(are_right));
    Ok((totals, total_rows))
}

} // verus!
