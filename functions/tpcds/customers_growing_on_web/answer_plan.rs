//! The chain that runs in place of the plan. The query returns the first hundred growing
//! customers by id, so the plan is first run for the customers with the first ids alone: its
//! scans of the sales only send the sales to the customers that they are given. If enough of
//! these customers are growing, they are the answer. If not, the plan runs for all customers.

mod column_values;
mod conditions;
mod customer_codes;
mod customer_totals;
mod date_bounds;
mod fallback_gate;
mod first_rows;
mod found_answer;
mod group_lost_rows;
mod growing;
mod keyed_rows;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_columns;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_union;
mod kit_value;
mod later_ids;
mod lost_by_column;
mod other_years;
mod page_column_rows;
mod page_differences;
mod page_key_chains;
mod page_key_rows;
mod page_key_tables;
mod page_level_counts;
mod page_levels;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_runs;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod page_sparse_keys;
mod plan_parts;
mod row_facts;
mod sale_rows;
mod sale_totals;
mod totals_by_year;
mod totals_of_first_customers;
mod two_years;
mod year_rows;

use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::customer_totals::{are_plan_constants, constants_fit};
use self::fallback_gate::{
    count_of, create_gate, has_mark_of_gate, let_through_gate, mark_types, rows_through_gate,
    with_mark,
};
use self::found_answer::{
    customers_to_read_again, eight_columns, growing_among, have_text_names, rows_to_sort,
    sorted_answers_are_right,
};
use self::growing::{name_types, pick_growing_customers};
use self::kit_expression::{
    ExecExpression, and, column, compare, constant, expression_views, or, read_constant, text,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::ExecValue;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::later_ids::{count_rows_up_to, gate_up_to, is_text_or_null, is_within, rows_up_to};
use self::plan_parts::{
    all_customers, by_names, customer_columns, first_growing_customers, four_columns,
    growing_customers, key_and_year, seven_columns, store_kind, web_kind, year_totals,
    year_totals_of_two_years,
};
use self::sale_rows::{is_date_row, is_sale_row};
use self::sale_totals::{
    add_to_first_year, customer_types, kind_of, read_year_totals, total_types,
};
use self::two_years::{are_read_rows_typed, check_constants_fit, two_years_are_enough};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, project, read_columns};
use sql_semantics::sql::order::{limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// The plan is the first growing customers.
proof fn plan_is_first_growing_customers(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    ensures
        plan_answers(tables, constants, functions) == first_growing_customers(tables, constants),
{
}

/// Which year totals of the sales in stores are needed at all.
fn want_store_totals(constants: &RecordBatch) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(wanted) ==> wanted@ == store_kind(constants.rows()[0]).wanted,
{
    let ghost plan = store_kind(constants.rows()[0]).wanted->Or_0;
    let decimal = Type::Decimal { precision: 38, scale: 2 };
    let first = vec![
        compare(column(4), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(5), CompareType::Greater, read_constant(constants, 3, &decimal)?),
        compare(column(6), CompareType::Equal, read_constant(constants, 4, &Type::Utf8)?),
    ];
    assert(expression_views(first@) =~= plan[0]->And_0);
    let second = vec![
        compare(column(4), CompareType::Equal, add_to_first_year(constants, 5)),
        compare(column(6), CompareType::Equal, read_constant(constants, 6, &Type::Utf8)?),
    ];
    assert(expression_views(second@) =~= plan[1]->And_0);
    let third = vec![
        compare(column(4), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(5), CompareType::Greater, read_constant(constants, 7, &decimal)?),
        compare(column(6), CompareType::Equal, read_constant(constants, 8, &Type::Utf8)?),
    ];
    assert(expression_views(third@) =~= plan[2]->And_0);
    let fourth = vec![
        compare(column(4), CompareType::Equal, add_to_first_year(constants, 9)),
        compare(column(6), CompareType::Equal, read_constant(constants, 10, &Type::Utf8)?),
    ];
    assert(expression_views(fourth@) =~= plan[3]->And_0);
    let any = vec![and(first), and(second), and(third), and(fourth)];
    assert(expression_views(any@) =~= plan);
    Ok(or(any))
}

/// Which year totals of the sales on the web are needed at all.
fn want_web_totals(constants: &RecordBatch) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(wanted) ==> wanted@ == web_kind(constants.rows()[0]).wanted,
{
    let ghost plan = web_kind(constants.rows()[0]).wanted->Or_0;
    let decimal = Type::Decimal { precision: 38, scale: 2 };
    let first = vec![
        compare(column(4), CompareType::Equal, add_to_first_year(constants, 13)),
        compare(column(6), CompareType::Equal, read_constant(constants, 14, &Type::Utf8)?),
    ];
    assert(expression_views(first@) =~= plan[0]->And_0);
    let second = vec![
        compare(column(4), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(5), CompareType::Greater, read_constant(constants, 15, &decimal)?),
        compare(column(6), CompareType::Equal, read_constant(constants, 16, &Type::Utf8)?),
    ];
    assert(expression_views(second@) =~= plan[1]->And_0);
    let third = vec![
        compare(column(4), CompareType::Equal, add_to_first_year(constants, 17)),
        compare(column(6), CompareType::Equal, read_constant(constants, 18, &Type::Utf8)?),
    ];
    assert(expression_views(third@) =~= plan[2]->And_0);
    let any = vec![and(first), and(second), and(third)];
    assert(expression_views(any@) =~= plan);
    Ok(or(any))
}

/// The key, the id, the names and four more columns of all customers of the table with number
/// `table`.
fn read_customers(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>], table: usize) -> (customers:
    RecordBatchOperatorSpec)
    requires
        tables.len() == table_count(),
        table == 0 || table == 3,
        accepts_table_types(table as int, tables[table as int].column_types()),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            all_customers(rows_of_tables(tables@), table as int),
            customer_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    assert(all_tables[table as int] == table_rows(tables[table as int].rows_by_row_group()));
    let columns = vec![0, 1, 8, 9, 10, 14, 15, 16];
    proof {
        assert(read_columns(columns@) =~= customer_columns());
        assert(pick_columns(tables[table as int].column_types(), columns@) =~= customer_types());
    }
    scan_rows(dispatcher, &tables[table], columns)
}

/// The customers whose web total grew more, from customers that are given as chains.
fn find_growing_customers(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    store_customers: RecordBatchOperatorSpec,
    web_customers: RecordBatchOperatorSpec,
    Ghost(store_rows): Ghost<Rows>,
    Ghost(web_rows): Ghost<Rows>,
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
        store_customers.worker_count() == worker_count(*dispatcher),
        web_customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(store_customers, store_rows, customer_types()),
        sends_exactly(web_customers, web_rows, customer_types()),
        forall|customer: Row| #[trigger] store_rows.count(customer) > 0 ==> customer.len() == 8,
        forall|customer: Row| #[trigger] web_rows.count(customer) > 0 ==> customer.len() == 8,
        are_plan_constants(constants.rows()[0]),
        constants_fit(constants.rows()[0]),
        are_read_rows_typed(rows_of_tables(tables@), constants.rows()[0]),
    ensures
        result matches Ok(growing) ==> {
            &&& growing.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                growing,
                growing_customers(
                    year_totals(
                        store_rows,
                        web_rows,
                        rows_of_tables(tables@),
                        constants.rows()[0],
                    ),
                    constants.rows()[0],
                ),
                name_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let wanted = want_store_totals(constants)?;
    let store_totals = read_year_totals(
        dispatcher,
        constants,
        tables,
        0,
        store_customers,
        wanted,
        Ghost(store_rows),
    )?;
    let wanted = want_web_totals(constants)?;
    let web_totals = read_year_totals(
        dispatcher,
        constants,
        tables,
        1,
        web_customers,
        wanted,
        Ghost(web_rows),
    )?;
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    assert(types@ =~= total_types());
    assert(kind_of(0, given) == store_kind(given) && kind_of(1, given) == web_kind(given));
    let both = unite_rows(store_totals, web_totals, &types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= seven_columns());
        assert(pick_columns(types@, columns@) =~= types@);
    }
    let once = pick_columns_of(both, columns, Ghost(types@));
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= seven_columns());
    }
    let totals = pick_columns_of(once, columns, Ghost(types@));
    let ghost total_rows = year_totals(store_rows, web_rows, all_tables, given);
    assert(sends_exactly(
        totals,
        year_totals_of_two_years(store_rows, web_rows, all_tables, given),
        total_types(),
    ));
    proof {
        two_years_are_enough(store_rows, web_rows, all_tables, given);
    }
    assert(sends_exactly(totals, total_rows, total_types()));
    pick_growing_customers(constants, totals, Ghost(total_rows))
}

/// The customers have eight columns, and their ids, names and flags are texts or NULL.
proof fn customers_have_text_names(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        have_text_names(all_customers(rows_of_tables(tables@), 0)),
        all_are_wide(all_customers(rows_of_tables(tables@), 0), 8),
{
    let table = tables[0].rows_by_row_group();
    let rows = rows_of_tables(tables@)[0];
    assert(rows == table_rows(table));
    let read = seq![1int, 8, 9, 10];
    assert forall|column: int| 0 <= column < 4 implies #[trigger] all_have(
        all_customers(rows_of_tables(tables@), 0),
        column + 1,
        is_text_or_null(),
    ) by {
        let source = read[column];
        let holds = |row: Row| source < row.len() && is_text_or_null()(row[source]);
        assert forall|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies holds(
            #[trigger] table[row_group][i],
        ) by {
            assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
        }
        each_row_is_in_a_row_group(table, holds);
        assert(all_have(rows, source, is_text_or_null()));
        assert(customer_columns()[column + 1] == self::plan_parts::c(source));
        projected_have(rows, customer_columns(), source, column + 1, is_text_or_null());
    }
    projected_are_wide(rows, customer_columns());
}

/// The sales and the days that the plan reads have the values of their types.
proof fn read_rows_are_typed(tables: &[Arc<ParquetTable>], constants: Row)
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        are_read_rows_typed(rows_of_tables(tables@), constants),
{
    let all_tables = rows_of_tables(tables@);
    assert forall|table: int, row: Row|
        0 <= table < 6 && #[trigger] all_tables[table].count(row) > 0 implies accepts_row(
        table,
        row,
    ) by {
        let row_groups = tables[table].rows_by_row_group();
        let holds = |row: Row| accepts_row(table, row);
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies holds(
            #[trigger] row_groups[row_group][i],
        ) by {
            assert(accepts_row(table, tables[table].rows_by_row_group()[row_group][i]));
        }
        each_row_is_in_a_row_group(row_groups, holds);
        assert(all_tables[table] == table_rows(row_groups));
    }
    let (store, web) = (store_kind(constants), web_kind(constants));
    assert forall|row: Row| #[trigger]
        project(all_tables[1], store.sale_columns).count(row) > 0 implies is_sale_row(row) by {
        projected_row_has_a_source(all_tables[1], store.sale_columns, row);
        let source = choose|source: Row| #[trigger]
            all_tables[1].count(source) > 0 && evaluate_each(store.sale_columns, source) == row;
        assert(accepts_row(1, source));
        assert(row[0] == source[3] && row[1] == source[0] && row[2] == source[17] && row[3]
            == source[14]);
    }
    assert forall|row: Row| #[trigger]
        project(all_tables[4], web.sale_columns).count(row) > 0 implies is_sale_row(row) by {
        projected_row_has_a_source(all_tables[4], web.sale_columns, row);
        let source = choose|source: Row| #[trigger]
            all_tables[4].count(source) > 0 && evaluate_each(web.sale_columns, source) == row;
        assert(accepts_row(4, source));
        assert(row[0] == source[4] && row[1] == source[0] && row[2] == source[25] && row[3]
            == source[22]);
    }
    assert forall|row: Row| #[trigger]
        project(all_tables[2], key_and_year()).count(row) > 0 implies is_date_row(row) by {
        projected_row_has_a_source(all_tables[2], key_and_year(), row);
        let source = choose|source: Row| #[trigger]
            all_tables[2].count(source) > 0 && evaluate_each(key_and_year(), source) == row;
        assert(accepts_row(2, source));
        assert(row[0] == source[0] && row[1] == source[6]);
    }
    assert forall|row: Row| #[trigger]
        project(all_tables[5], key_and_year()).count(row) > 0 implies is_date_row(row) by {
        projected_row_has_a_source(all_tables[5], key_and_year(), row);
        let source = choose|source: Row| #[trigger]
            all_tables[5].count(source) > 0 && evaluate_each(key_and_year(), source) == row;
        assert(accepts_row(5, source));
        assert(row[0] == source[0] && row[1] == source[6]);
    }
}

/// The customers that pass a filter still have eight columns, and so have those that went
/// through a gate.
proof fn fewer_customers_are_wide(customers: Rows, bound: Seq<u8>, gate: Rows)
    requires
        all_are_wide(customers, 8),
    ensures
        all_are_wide(rows_up_to(customers, 1, bound), 8),
        all_are_wide(rows_through_gate(customers, eight_columns(), gate), 8),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    assert forall|row: Row| #[trigger]
        rows_up_to(customers, 1, bound).count(row) > 0 implies row.len() == 8 by {
        assert(customers.count(row) > 0);
    }
    projected_are_wide(
        filter(
            product(project(customers, with_mark(eight_columns())), gate),
            has_mark_of_gate(8),
        ),
        eight_columns(),
    );
}

/// A copy of some bytes.
fn copy_bytes(bytes: &Vec<u8>) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy: Vec<u8> = Vec::new();
    for i in 0..bytes.len()
        invariant
            copy@ == bytes@.take(i as int),
    {
        copy.push(bytes[i]);
        assert(bytes@.take(i + 1) =~= bytes@.take(i as int).push(bytes@[i as int]));
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    copy
}

/// The id that the plan is first run up to, for a table of customers with this many row
/// groups. Any text is right here: the choice only decides how much is read.
///
/// The ids of the data that this function was written for are eight `A`s and then the key of
/// the customer in base 16, with the letters `A` to `P` as digits and the lowest digit first.
/// So the customers with the first ids are those whose keys end in the most zeros, and the bound
/// is chosen for about two thousand of them: several times as many as have to grow more on the
/// web for the query to return its hundred rows.
fn pick_bound(row_group_count: usize) -> (bound: Vec<u8>) {
    let groups: u64 = if row_group_count > 1_000_000 {
        1_000_000
    } else {
        row_group_count as u64
    };
    let mut with_zeros: u64 = groups * 131_072;
    let mut zeros: usize = 0;
    while zeros < 7 && with_zeros / 16 >= 2000
        invariant
            zeros <= 7,
        decreases 7 - zeros,
    {
        with_zeros = with_zeros / 16;
        zeros += 1;
    }
    let digit: u64 = if with_zeros == 0 || 32_000 / with_zeros > 15 {
        15
    } else {
        32_000 / with_zeros
    };
    let mut bound: Vec<u8> = Vec::new();
    while bound.len() < 8 + zeros
        invariant
            zeros <= 7,
        decreases 8 + zeros - bound.len(),
    {
        bound.push(65);
    }
    bound.push(65 + digit as u8);
    while bound.len() < 16
        decreases 16 - bound.len(),
    {
        bound.push(80);
    }
    bound
}

/// The first growing customers by id, names and flag, in order, with all four columns: from the customers
/// with the first ids if enough of them are growing, and else from all customers.
#[verifier::rlimit(40)]
fn find_first_growing_customers(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    row_count: usize,
    offset: usize,
) -> (result: Result<(RecordBatchOperatorSpec, Ghost<Seq<u8>>), UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        row_count + offset <= i64::MAX,
        are_plan_constants(constants.rows()[0]),
        constants_fit(constants.rows()[0]),
        are_read_rows_typed(rows_of_tables(tables@), constants.rows()[0]),
    ensures
        result matches Ok((sorted, bound)) ==> sends_in_order(
            sorted,
            limit(
                sort(
                    rows_to_sort(
                        all_customers(rows_of_tables(tables@), 0),
                        rows_of_tables(tables@),
                        constants.rows()[0],
                        bound@,
                        row_count + offset,
                    ),
                    by_names(),
                ),
                Value::Integer(row_count as int),
                Value::Integer(offset as int),
            ),
            name_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all_rows = all_customers(all_tables, 0);
    let least = row_count + offset;
    assert(accepts_table_types(0, tables[0].column_types()));
    let bound = pick_bound(tables[0].row_groups().len());
    let ghost limit_id = bound@;
    let types_of_names = vec![Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8];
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
    proof {
        assert(types_of_names@ =~= name_types());
        assert(types_of_customers@ =~= customer_types());
        assert(!types_of_names@.contains(Type::Variant));
        assert(!types_of_customers@.contains(Type::Variant));
        projected_are_wide(all_tables[0], customer_columns());
    }

    // The customers with the first ids, and the growing customers among them.
    let customers = read_customers(dispatcher, tables, 0);
    let conditions = vec![compare(column(1), CompareType::LessEqual, text(copy_bytes(&bound)))];
    assert(expression_views(conditions@) =~= is_within(1, limit_id));
    let first = keep_rows(customers, conditions, &types_of_customers);
    let ghost first_rows = rows_up_to(all_rows, 1, limit_id);
    assert(sends_exactly(first, first_rows, customer_types()));
    let (mut readers, shared_first) = share_rows(first, 2);
    let ghost both_readers = readers@;
    let web_first = readers.pop().unwrap();
    let store_first = readers.pop().unwrap();
    assert(web_first == both_readers[1] && store_first == both_readers[0]);
    proof {
        fewer_customers_are_wide(all_rows, limit_id, Multiset::empty());
    }
    let found = find_growing_customers(
        dispatcher,
        constants,
        tables,
        store_first,
        web_first,
        Ghost(first_rows),
        Ghost(first_rows),
    )?;
    let ghost found_rows = growing_among(first_rows, all_tables, given);
    assert(sends_exactly(found, found_rows, name_types()));

    // Whether enough of them have an id up to the bound: one gate for yes, and one for no.
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let counted = count_rows_up_to(
        found_to_count,
        copy_bytes(&bound),
        &types_of_names,
        Ghost(found_rows),
    );
    let ghost count_rows = count_of(filter(found_rows, is_within(0, limit_id)));
    let (mut readers, shared_count) = share_rows(counted, 2);
    let ghost both_readers = readers@;
    let count_for_too_few = readers.pop().unwrap();
    let count_for_enough = readers.pop().unwrap();
    assert(count_for_too_few == both_readers[1] && count_for_enough == both_readers[0]);
    let enough = create_gate(count_for_enough, least, true, Ghost(count_rows));
    let too_few = create_gate(count_for_too_few, least, false, Ghost(count_rows));
    let ghost enough_rows = gate_up_to(found_rows, limit_id, least as int, true);
    let ghost too_few_rows = gate_up_to(found_rows, limit_id, least as int, false);
    assert(sends_exactly(enough, enough_rows, mark_types()));
    assert(sends_exactly(too_few, too_few_rows, mark_types()));
    let (mut readers, shared_gate) = share_rows(too_few, 2);
    let ghost both_readers = readers@;
    let gate_of_rows = readers.pop().unwrap();
    let gate_of_customers = readers.pop().unwrap();
    assert(gate_of_rows == both_readers[1] && gate_of_customers == both_readers[0]);

    // The rows that were found, if they are enough.
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(kept@) =~= four_columns());
        assert(expression_views(outputs@) =~= with_mark(four_columns()));
    }
    let passed = let_through_gate(
        found_to_pass,
        enough,
        &types_of_names,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(enough_rows),
    );

    // The plan for all customers, if they are too few. It reads no sale otherwise.
    let all_customers = read_customers(dispatcher, tables, 0);
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(read_columns(kept@) =~= eight_columns());
        assert(expression_views(outputs@) =~= with_mark(eight_columns()));
    }
    let again = let_through_gate(
        all_customers,
        gate_of_customers,
        &types_of_customers,
        outputs,
        kept,
        Ghost(all_rows),
        Ghost(too_few_rows),
    );
    let ghost again_rows = customers_to_read_again(
        all_rows,
        all_tables,
        given,
        limit_id,
        least as int,
    );
    assert(sends_exactly(again, again_rows, customer_types()));
    proof {
        fewer_customers_are_wide(all_rows, limit_id, too_few_rows);
    }
    let (mut readers, shared_again) = share_rows(again, 2);
    let ghost both_readers = readers@;
    let web_again = readers.pop().unwrap();
    let store_again = readers.pop().unwrap();
    assert(web_again == both_readers[1] && store_again == both_readers[0]);
    let found_again = find_growing_customers(
        dispatcher,
        constants,
        tables,
        store_again,
        web_again,
        Ghost(again_rows),
        Ghost(again_rows),
    )?;
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(kept@) =~= four_columns());
        assert(expression_views(outputs@) =~= with_mark(four_columns()));
    }
    let passed_again = let_through_gate(
        found_again,
        gate_of_rows,
        &types_of_names,
        outputs,
        kept,
        Ghost(growing_among(again_rows, all_tables, given)),
        Ghost(too_few_rows),
    );

    // Both together are the rows to sort: one of the two has no rows.
    let both = unite_rows(passed, passed_again, &types_of_names);
    assert(sends_exactly(
        both,
        rows_to_sort(all_rows, all_tables, given, limit_id, least as int),
        name_types(),
    ));
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(3, false, true),
    ];
    assert(sort_keys(order@) =~= by_names());
    let sorted = sort_and_limit_rows(both, order, row_count, offset, Ghost(name_types()));
    let with_again = run_with_source(shared_again, sorted);
    let with_gate = run_with_source(shared_gate, with_again);
    let with_count = run_with_source(shared_count, with_gate);
    let with_found = run_with_source(shared_found, with_count);
    Ok((run_with_source(shared_first, with_found), Ghost(limit_id)))
}

/// Returns the rows that the plan returns.
pub fn answer_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        tables[3] == tables[0],
        tables[5] == tables[2],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all_rows = all_customers(all_tables, 0);
    let ghost plan = plan_answers(all_tables, given, functions@);
    proof {
        plan_is_first_growing_customers(all_tables, given, functions@);
        customers_have_text_names(tables);
        assert(all_tables[3] == all_tables[0]);
    }
    let row_count = read_count_constant(constants, 33);
    let offset = read_count_constant(constants, 34);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    if !check_constants_fit(constants) {
        return fail_plan(dispatcher, "the constants are not those of the query");
    }
    proof {
        read_rows_are_typed(tables, given);
    }
    let (sorted, bound) = match find_first_growing_customers(
        dispatcher,
        constants,
        tables,
        row_count,
        offset,
    ) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= four_columns());
        assert(pick_columns(name_types(), columns@) =~= name_types());
    }
    let picked = pick_columns_of(sorted, columns, Ghost(name_types()));
    let ghost found_answers = project_in_order(
        limit(
            sort(rows_to_sort(all_rows, all_tables, given, bound@, row_count + offset), by_names()),
            Value::Integer(row_count as int),
            Value::Integer(offset as int),
        ),
        four_columns(),
    );
    assert(sends_in_order(picked, found_answers, name_types()));
    let answer = return_in_order(picked, Ghost(found_answers), Ghost(name_types()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && found_answers(output);
            sorted_answers_are_right(
                all_rows,
                all_tables,
                given,
                bound@,
                (row_count as int, offset as int),
                output,
            );
            assert(plan(output));
        }
    }
    answer
}

} // verus!
