//! The year totals of one kind of sale, for customers that are given as a chain, by the sales
//! of the two years alone. In place of the plan's scan of all sales of the kind there is a scan
//! that only sends the sales to one of these customers on a day of the two years, which is all
//! that the two joins keep then. `two_years.rs` says why the sales of the two years are enough.

use super::kit_compute::compute_rows;
use super::kit_expression::{
    ExecExpression, arithmetic, column, compare, constant, expression_views, or, read_constant,
};
use super::kit_value::ExecValue;
use super::kit_filter::keep_rows;
use super::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use super::kit_group_columns::{
    aggregate_reads_computed_columns, functions_of_expressions, keys_of_expressions,
};
use super::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use super::kit_join_sides::join_keeping_first;
use super::kit_lost_rows::{join_loses_no_other_rows, join_with_lost_misses_no_row, sends_all_but};
use super::kit_pick::pick_columns_of;
use super::kit_rows::sends_exactly;
use super::kit_scalar::ExecNumberType;
use super::kit_scan::scan_rows;
use super::kit_share::{run_with_source, share_rows};
use super::kit_value::read_int32_constant;
use super::page_key_chains::{are_equal, is_equal_to_a_key};
use super::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use super::plan_parts::{
    Kind, c, customer_and_sale, customer_and_year, customer_prices_and_year, days_of_two_years,
    days_with_years, has_wanted_name, is_customer_of_sale, is_day_of_sale, is_in_two_years,
    key_and_year, kind_and_sum, paid, sales_among, sales_of_two_years, seven_columns, store_kind,
    sum_and_kind, sum_of_paid, web_kind, year_after, year_totals_from,
};
use crate::{accepts_constant_types, accepts_table_types, table_count};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::query::{rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The kind of sale with number `kind`: 0 is the sales in stores, and 1 those on the web.
pub open spec fn kind_of(kind: int, constants: Row) -> Kind {
    if kind == 0 {
        store_kind(constants)
    } else {
        web_kind(constants)
    }
}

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

/// The types of a year total: the id, the names, the flag, the year, the total and the name
/// of the kind.
pub open spec fn total_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ]
}

/// The first year and the constant `step` added to it.
pub fn add_to_first_year(constants: &RecordBatch, step: usize) -> (year: ExecExpression)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        step < constants.column_types().len(),
        constants.column_types()[step as int] == Type::Int32,
    ensures
        year@ == year_after(constants.rows()[0], step as int),
{
    arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, step)),
        ExecNumberType::Integer { smallest: i32::MIN as i128, largest: i32::MAX as i128 },
    )
}

/// A sale that the scan leaves out, and that is on one of the days, is to none of the
/// customers: the row that the first join makes of it has a customer that is equal to the key
/// of no customer.
proof fn a_sale_left_out_is_to_no_customer(customers: Rows, days: Rows, sale: Row, day: Row)
    requires
        days.count(day) > 0,
        sale.len() == 4,
        day.len() == 2,
        has_key_of_no_row(seq![customers, days], seq![0usize, 0usize], seq![0usize, 1usize])(sale),
        passes_all(is_day_of_sale(), sale + day),
    ensures
        !is_equal_to_a_key(evaluate_each(customer_prices_and_year(), sale + day)[0], customers, 0),
{
    let key_rows = seq![customers, days];
    let pair = sale + day;
    assert(pair[1] == sale[1] && pair[4] == day[0] && pair[0] == sale[0]);
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(is_day_of_sale()[0], pair) == Value::Boolean(true));
    assert(are_equal(day[0], sale[1]));
    equal_values_have_a_key(days, 0, day, sale[1]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![0usize, 1usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize][f] as int,
        );
    assert(f == 0);
    assert(evaluate_each(customer_prices_and_year(), pair)[0] == evaluate(
        customer_prices_and_year()[0],
        pair,
    ));
}

/// A sale whose customer is equal to the key of no customer is not joined with any customer.
proof fn a_sale_to_no_customer_is_not_joined(customers: Rows, customer: Row, sold: Row)
    requires
        customers.count(customer) > 0,
        customer.len() == 8,
        sold.len() == 4,
        !is_equal_to_a_key(sold[0], customers, 0),
    ensures
        !passes_all(is_customer_of_sale(), customer + sold),
{
    if passes_all(is_customer_of_sale(), customer + sold) {
        let pair = customer + sold;
        assert(pair[0] == customer[0] && pair[8] == sold[0]);
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_customer_of_sale()[0], pair) == Value::Boolean(true));
        assert(are_equal(customer[0], sold[0]));
        equal_values_have_a_key(customers, 0, customer, sold[0]);
    }
}

/// A day of the two years has a key and a year.
proof fn a_day_has_two_columns(tables: Seq<Rows>, constants: Row, kind: Kind, day: Row)
    requires
        days_of_two_years(tables, constants, kind).count(day) > 0,
    ensures
        day.len() == 2,
{
    broadcast use vstd::multiset::group_multiset_axioms;

    assert(days_with_years(tables, kind).count(day) > 0);
    projected_row_has_a_source(tables[kind.dates], key_and_year(), day);
}

/// The sales of the two years to the customers that `customers` sends, each with its year: the
/// seven columns of the customer after the key, the two prices and the year.
fn read_sales(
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
        kind < 2,
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        forall|customer: Row| #[trigger] customer_rows.count(customer) > 0 ==> customer.len() == 8,
    ensures
        sold.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sold,
            sales_among(
                customer_rows,
                sales_of_two_years(
                    rows_of_tables(tables@),
                    constants.rows()[0],
                    kind_of(kind as int, constants.rows()[0]),
                ),
            ),
            sold_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost parts = kind_of(kind as int, given);
    let sales_table: usize = if kind == 0 { 1 } else { 4 };
    let dates_table: usize = if kind == 0 { 2 } else { 5 };
    let sale_columns: Vec<usize> = if kind == 0 {
        vec![3, 0, 17, 14]
    } else {
        vec![4, 0, 25, 22]
    };
    proof {
        assert(accepts_table_types(sales_table as int, tables[sales_table as int].column_types()));
        assert(accepts_table_types(dates_table as int, tables[dates_table as int].column_types()));
        assert(all_tables[sales_table as int] == table_rows(
            tables[sales_table as int].rows_by_row_group(),
        ));
        assert(all_tables[dates_table as int] == table_rows(
            tables[dates_table as int].rows_by_row_group(),
        ));
        assert(parts.sales == sales_table && parts.dates == dates_table);
        assert(read_columns(sale_columns@) =~= parts.sale_columns);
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
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(tables[dates_table as int].column_types(), columns@) =~= day_types@);
    }
    let all_days = scan_rows(dispatcher, &tables[dates_table], columns);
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
    assert(expression_views(years@) =~= is_in_two_years(given)[0]->Or_0);
    let conditions = vec![or(years)];
    assert(expression_views(conditions@) =~= is_in_two_years(given));
    let kept_days = keep_rows(all_days, conditions, &day_types);
    let ghost day_rows = days_of_two_years(all_tables, given, parts);
    assert(sends_exactly(kept_days, day_rows, day_types@));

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
    let ghost sale_rows = project(all_tables[sales_table as int], parts.sale_columns);
    let ghost is_left_out = has_key_of_no_row(key_rows, seq![0usize, 0usize], seq![0usize, 1usize]);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales with the years of their days.
    let (keys, keys_of_days) = (vec![1], vec![0]);
    let (kept, kept_of_days) = (vec![0, 2, 3], vec![1]);
    let with_years_types = vec![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= customer_prices_and_year());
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
    let ghost with_years_rows = sales_of_two_years(all_tables, given, parts);
    let ghost is_to_no_customer = |row: Row| !is_equal_to_a_key(row[0], customer_rows, 0);
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger sale_rows.count(sale), day_rows.count(day)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && day_rows.count(day) > 0
                && passes_all(is_day_of_sale(), sale + day) implies is_to_no_customer(
            evaluate_each(customer_prices_and_year(), sale + day),
        ) by {
            projected_row_has_a_source(all_tables[sales_table as int], parts.sale_columns, sale);
            a_day_has_two_columns(all_tables, given, parts, day);
            a_sale_left_out_is_to_no_customer(customer_rows, day_rows, sale, day);
        }
        join_loses_no_other_rows(
            with_years,
            (sales, sale_rows, is_left_out, sale_types@),
            (days, day_rows, day_types@),
            is_day_of_sale(),
            customer_prices_and_year(),
            is_to_no_customer,
            with_years_types@,
        );
    }
    assert(sends_all_but(with_years, with_years_rows, is_to_no_customer, with_years_types@));

    // The sales to the customers, who are the side that is kept in memory.
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1, 2, 3, 4, 5, 6, 7], vec![1, 2, 3]);
    proof {
        assert(equal_columns(keys@, 8, keys_of_sales@) =~= is_customer_of_sale());
        assert(joined_columns(kept@, 8, kept_of_sales@) =~= customer_and_sale());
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
            ) > 0 implies !passes_all(is_customer_of_sale(), customer + row) by {
            let pairs = filter(product(sale_rows, day_rows), is_day_of_sale());
            projected_row_has_a_source(pairs, customer_prices_and_year(), row);
            a_sale_to_no_customer_is_not_joined(customer_rows, customer, row);
        }
        join_with_lost_misses_no_row(
            sold,
            (customers, customer_rows, types_of_customers@),
            (with_years, with_years_rows, is_to_no_customer, with_years_types@),
            is_customer_of_sale(),
            customer_and_sale(),
            sold_types(),
        );
    }
    assert(sends_exactly(sold, sales_among(customer_rows, with_years_rows), sold_types()));
    let with_days = run_with_source(shared_days, sold);
    run_with_source(shared_customers, with_days)
}

/// The types of a sale to a customer: seven texts of the customer, the two prices and the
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
        Type::Int32,
    ]
}

/// The seven columns of the customer and the year, and then what was paid: what the kit's
/// `GROUP BY` reads.
pub open spec fn keys_and_paid() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(9), paid()]
}

/// The year totals of the sales of kind `kind` in the two years to the customers that
/// `customers` sends. `wanted` says which totals are needed at all.
pub fn read_year_totals(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    kind: usize,
    customers: RecordBatchOperatorSpec,
    wanted: ExecExpression,
    Ghost(customer_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        kind < 2,
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        forall|customer: Row| #[trigger] customer_rows.count(customer) > 0 ==> customer.len() == 8,
        wanted@ == kind_of(kind as int, constants.rows()[0]).wanted,
    ensures
        result matches Ok(totals) ==> {
            &&& totals.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                totals,
                year_totals_from(
                    customer_rows,
                    sales_of_two_years(
                        rows_of_tables(tables@),
                        constants.rows()[0],
                        kind_of(kind as int, constants.rows()[0]),
                    ),
                    constants.rows()[0],
                    kind_of(kind as int, constants.rows()[0]),
                ),
                total_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost parts = kind_of(kind as int, given);
    let name: usize = if kind == 0 { 1 } else { 11 };
    let wanted_name: usize = if kind == 0 { 2 } else { 12 };
    assert(parts.name == name && parts.wanted_name == wanted_name);
    let sold = read_sales(dispatcher, constants, tables, kind, customers, Ghost(customer_rows));
    let ghost sold_rows = sales_among(customer_rows, sales_of_two_years(all_tables, given, parts));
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
        Type::Int32,
    ];
    assert(types_of_sold@ =~= sold_types());

    // What was paid for each sale, and then what each customer paid in each year.
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(9),
        arithmetic(
            column(7),
            ArithmeticOperator::Subtract,
            column(8),
            ExecNumberType::Decimal { precision: 8, scale: 2 },
        ),
    ];
    let ghost expressions = expression_views(outputs@);
    assert(expressions =~= keys_and_paid());
    // The kit writes every decimal that it calculates with room for 38 digits.
    let computed_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let computed = compute_rows(sold, outputs, &types_of_sold, &computed_types);
    assert(sends_exactly(computed, project(sold_rows, expressions), computed_types@));
    let keys = vec![0, 1, 2, 3, 4, 5, 6, 7];
    let sums = vec![GroupFunction::Sum(8)];
    let sum_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(keys@ =~= seq![0usize, 1, 2, 3, 4, 5, 6, 7]);
        assert(sums@ =~= seq![GroupFunction::Sum(8)]);
        assert(keys_of_expressions(keys@, expressions) =~= customer_and_year());
        assert(functions_of_expressions(sums@, expressions, computed_types@) =~= sum_of_paid());
        assert(group_types(computed_types@, keys@, sums@) =~= sum_types@);
        aggregate_reads_computed_columns(sold_rows, expressions, keys@, sums@, computed_types@);
    }
    let groups = group_rows(computed, keys, sums, &computed_types);
    let ghost group_rows = aggregate(sold_rows, customer_and_year(), sum_of_paid());
    assert(sends_exactly(groups, group_rows, sum_types@));

    // The name of the kind in front, as the plan has it, and the check of it.
    let named_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let outputs = vec![
        read_constant(constants, name, &Type::Utf8)?,
        column(0),
        column(1),
        column(2),
        column(3),
        column(7),
        column(8),
    ];
    assert(expression_views(outputs@) =~= kind_and_sum(given, parts));
    let named = compute_rows(groups, outputs, &sum_types, &named_types);
    let conditions = vec![
        compare(column(0), CompareType::Equal, read_constant(constants, wanted_name, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= has_wanted_name(given, parts));
    let of_kind = keep_rows(named, conditions, &named_types);
    let columns = vec![1, 2, 3, 4, 5, 6, 0];
    let types_of_totals = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    proof {
        assert(read_columns(columns@) =~= sum_and_kind());
        assert(pick_columns(named_types@, columns@) =~= types_of_totals@);
        assert(types_of_totals@ =~= total_types());
    }
    let reordered = pick_columns_of(of_kind, columns, Ghost(named_types@));
    let conditions = vec![wanted];
    assert(expression_views(conditions@) =~= seq![parts.wanted]);
    let needed = keep_rows(reordered, conditions, &types_of_totals);
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= seven_columns());
        assert(pick_columns(types_of_totals@, columns@) =~= types_of_totals@);
    }
    let once = pick_columns_of(needed, columns, Ghost(types_of_totals@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= seven_columns());
    }
    let totals = pick_columns_of(once, columns, Ghost(types_of_totals@));
    assert(sends_exactly(
        totals,
        year_totals_from(
            customer_rows,
            sales_of_two_years(all_tables, given, parts),
            given,
            parts,
        ),
        total_types(),
    ));
    Ok(totals)
}

} // verus!
