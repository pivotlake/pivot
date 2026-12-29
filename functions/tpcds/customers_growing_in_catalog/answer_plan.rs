//! The chain that runs in place of the plan. The query returns the first hundred growing
//! customers by id, so the plan is first run for the customers with the first ids alone: its
//! scans of the sales only send the sales of the two years to the customers that they are
//! given. If enough of these customers are growing, they are the answer. If not, the same runs
//! for all customers.
//!
//! The totals are sums of floats, which have several right values. The chain adds up the
//! sales of the two years to some customers; `more_totals.rs` says why any right totals of
//! those are part of right totals of the plan, and `found_answer.rs` why the first rows are
//! then the first of the plan's rows.

mod column_values;
mod conditions;
mod customer_codes;
mod date_bounds;
mod fallback_gate;
mod first_rows;
mod float_group_columns;
mod float_groups;
mod found_answer;
mod group_lost_rows;
mod growing_customers;
mod half_amounts;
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
mod lost_ids;
mod more_totals;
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
mod pick_growing;
mod plan_parts;
mod plan_shape;
mod plan_values;
mod possible_totals;
mod read_row_types;
mod read_totals;
mod row_facts;
mod sale_rows;
mod six_families;
mod sold_rows;
mod year_row_chains;
mod year_rows;
mod year_totals;

use self::column_values::{all_are_wide, projected_are_wide};
use self::fallback_gate::{
    count_first_rows, count_of, create_gate, gate_for, has_mark_of_gate, let_through_gate,
    mark_types, rows_through_gate, with_mark,
};
use self::found_answer::{
    are_totals_of, are_totals_of_plan, customers_to_read_again, eight_columns, four_columns,
    growing_by, plan_adds_up_sold_rows, rows_to_sort, sorted_rows_give_the_answer,
    year_rows_of_kind,
};
use self::kit_expression::{column, compare, constant, expression_views, text};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant};
use self::later_ids::{first_customers, is_within};
use self::pick_growing::{name_types, pick_growing_customers};
use self::plan_shape::{
    by_names, customer_columns, first_rows_are_first_customers,
    plan_returns_the_growing_customers,
};
use self::plan_values::{PlanValues, accepted_constants_are_plan_constants};
use self::read_row_types::read_rows_are_typed;
use self::read_totals::{customer_types, read_totals};
use self::six_families::{are_plan_constants, constants_fit};
use self::sold_rows::{are_read_rows_typed, read_customers};
use self::year_row_chains::{pick_year_rows, unite_year_rows, year_rows_are_united};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// The key, the id, the names and four more columns of all customers.
fn scan_customers(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (customers:
    RecordBatchOperatorSpec)
    requires
        tables.len() == table_count(),
        accepts_table_types(0, tables[0].column_types()),
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, read_customers(rows_of_tables(tables@)), customer_types()),
{
    let ghost all_tables = rows_of_tables(tables@);
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    let columns = vec![0, 1, 8, 9, 10, 14, 15, 16];
    proof {
        assert(columns@ =~= customer_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= customer_types());
    }
    scan_rows(dispatcher, &tables[0], columns)
}

/// The customers that the plan returns for totals of the sales in the two years to the
/// customers that `customers` sends. The totals that were added up are returned too.
fn find_growing_customers(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    customers: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
) -> (result: Result<(RecordBatchOperatorSpec, Ghost<Seq<Rows>>), UnaryError>)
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
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        all_are_wide(customer_rows, 8),
        are_read_rows_typed(rows_of_tables(tables@)),
    ensures
        result matches Ok((growing, totals)) ==> {
            &&& growing.worker_count() == worker_count(*dispatcher)
            &&& are_totals_of(totals@, customer_rows, rows_of_tables(tables@), constants.rows()[0])
            &&& sends_exactly(growing, growing_by(totals@, constants.rows()[0]), name_types())
        },
{
    let ghost given = constants.rows()[0];
    let (mut readers, shared) = share_rows(customers, 3);
    let ghost all_readers = readers@;
    let for_web = readers.pop().unwrap();
    let for_catalog = readers.pop().unwrap();
    let for_stores = readers.pop().unwrap();
    assert(for_web == all_readers[2] && for_catalog == all_readers[1] && for_stores
        == all_readers[0]);
    let (store_totals, store_rows) = read_totals(
        dispatcher,
        constants,
        tables,
        0,
        for_stores,
        Ghost(customer_rows),
    )?;
    let (catalog_totals, catalog_rows) = read_totals(
        dispatcher,
        constants,
        tables,
        1,
        for_catalog,
        Ghost(customer_rows),
    )?;
    let (web_totals, web_rows) = read_totals(
        dispatcher,
        constants,
        tables,
        2,
        for_web,
        Ghost(customer_rows),
    )?;
    let ghost totals = seq![store_rows@, catalog_rows@, web_rows@];
    assert(totals[0] == store_rows@ && totals[1] == catalog_rows@ && totals[2] == web_rows@);
    let of_stores = pick_year_rows(constants, 0, store_totals, Ghost(store_rows@))?;
    let by_catalog = pick_year_rows(constants, 1, catalog_totals, Ghost(catalog_rows@))?;
    let on_web = pick_year_rows(constants, 2, web_totals, Ghost(web_rows@))?;
    let ghost kinds = seq![
        year_rows_of_kind(totals[0], given, 0),
        year_rows_of_kind(totals[1], given, 1),
        year_rows_of_kind(totals[2], given, 2),
    ];
    let rows = unite_year_rows(of_stores, by_catalog, on_web, Ghost(kinds));
    proof {
        year_rows_are_united(totals, given);
    }
    assert(sends_exactly(rows, self::six_families::year_rows(totals, given), self::year_row_chains::year_row_types()));
    let growing = pick_growing_customers(constants, rows, Ghost(self::six_families::year_rows(totals, given)))?;
    Ok((run_with_source(shared, growing), Ghost(totals)))
}

/// The customers that pass a filter still have eight columns, and so have those that went
/// through a gate.
proof fn fewer_customers_are_wide(customers: Rows, bound: Seq<u8>, gate: Rows)
    requires
        all_are_wide(customers, 8),
    ensures
        all_are_wide(first_customers(customers, bound), 8),
        all_are_wide(rows_through_gate(customers, eight_columns(), gate), 8),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    assert forall|row: Row| #[trigger]
        first_customers(customers, bound).count(row) > 0 implies row.len() == 8 by {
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
/// is chosen for about two thousand of them: several times as many as have to be growing for
/// the query to return its hundred rows.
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

/// What `find_first_growing_customers` returns: the chain, and what its rows are made of.
struct FirstRows {
    /// The first rows by id, names and flag, in order.
    sorted: RecordBatchOperatorSpec,
    /// The id that the plan was first run up to.
    bound: Ghost<Seq<u8>>,
    /// The totals that were added up for the customers with the first ids.
    found_totals: Ghost<Seq<Rows>>,
    /// The totals that were added up for the customers that were read again.
    again_totals: Ghost<Seq<Rows>>,
}

/// The first growing customers by id, names and flag, in order: from the customers with the
/// first ids if enough of them are growing, and else from all customers.
fn find_first_growing_customers(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    row_count: usize,
    offset: usize,
) -> (result: Result<FirstRows, UnaryError>)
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
        row_count + offset <= i64::MAX,
        are_read_rows_typed(rows_of_tables(tables@)),
    ensures
        result matches Ok(first) ==> {
            let customers = read_customers(rows_of_tables(tables@));
            let given = constants.rows()[0];
            let found = growing_by(first.found_totals@, given);
            &&& are_totals_of(
                first.found_totals@,
                first_customers(customers, first.bound@),
                rows_of_tables(tables@),
                given,
            )
            &&& are_totals_of(
                first.again_totals@,
                customers_to_read_again(customers, found, first.bound@, row_count + offset),
                rows_of_tables(tables@),
                given,
            )
            &&& sends_in_order(
                first.sorted,
                limit(
                    sort(
                        rows_to_sort(
                            found,
                            growing_by(first.again_totals@, given),
                            first.bound@,
                            row_count + offset,
                        ),
                        by_names(),
                    ),
                    Value::Integer(row_count as int),
                    Value::Integer(offset as int),
                ),
                name_types(),
            )
        },
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all_rows = read_customers(all_tables);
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
    }

    // The customers with the first ids, and the growing customers among them.
    let customers = scan_customers(dispatcher, tables);
    let conditions = vec![compare(column(1), CompareType::LessEqual, text(copy_bytes(&bound)))];
    assert(expression_views(conditions@) =~= is_within(1, limit_id));
    let first = keep_rows(customers, conditions, &types_of_customers);
    let ghost first_rows = first_customers(all_rows, limit_id);
    assert(sends_exactly(first, first_rows, customer_types()));
    proof {
        fewer_customers_are_wide(all_rows, limit_id, Multiset::empty());
    }
    let (found, found_totals) = find_growing_customers(
        dispatcher,
        constants,
        tables,
        first,
        Ghost(first_rows),
    )?;
    let ghost found_rows = growing_by(found_totals@, given);
    assert(sends_exactly(found, found_rows, name_types()));

    // Whether enough of them have an id up to the bound: one gate for yes, and one for no.
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let counted = count_first_rows(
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
    let ghost enough_rows = gate_for(found_rows, limit_id, least as int, true);
    let ghost too_few_rows = gate_for(found_rows, limit_id, least as int, false);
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

    // The same for all customers, if they are too few. It reads no sale otherwise.
    let all_customers = scan_customers(dispatcher, tables);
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
    let ghost again_rows = customers_to_read_again(all_rows, found_rows, limit_id, least as int);
    assert(sends_exactly(again, again_rows, customer_types()));
    proof {
        fewer_customers_are_wide(all_rows, limit_id, too_few_rows);
    }
    let (found_again, again_totals) = find_growing_customers(
        dispatcher,
        constants,
        tables,
        again,
        Ghost(again_rows),
    )?;
    let ghost found_again_rows = growing_by(again_totals@, given);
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
        Ghost(found_again_rows),
        Ghost(too_few_rows),
    );

    // Both together are the rows to sort: one of the two has no rows.
    let both = unite_rows(passed, passed_again, &types_of_names);
    assert(sends_exactly(
        both,
        rows_to_sort(found_rows, found_again_rows, limit_id, least as int),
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
    let with_gate = run_with_source(shared_gate, sorted);
    let with_count = run_with_source(shared_count, with_gate);
    let with_found = run_with_source(shared_found, with_count);
    Ok(FirstRows { sorted: with_found, bound: Ghost(limit_id), found_totals, again_totals })
}

/// The first rows that the chain sorts are an answer of the plan.
proof fn sorted_rows_are_an_answer(
    tables: &[Arc<ParquetTable>],
    constants: Row,
    functions: Seq<PivotFunction>,
    bound: Seq<u8>,
    row_count: int,
    offset: int,
    found_totals: Seq<Rows>,
    again_totals: Seq<Rows>,
    output: Seq<Row>,
)
    requires
        tables.len() == table_count(),
        tables[3] == tables[0],
        tables[5] == tables[2],
        tables[6] == tables[0],
        tables[8] == tables[2],
        are_read_rows_typed(rows_of_tables(tables@)),
        are_plan_constants(constants),
        constants_fit(constants),
        0 <= row_count,
        0 <= offset,
        constants[58] == Value::Integer(row_count),
        constants[59] == Value::Integer(offset),
        are_totals_of(
            found_totals,
            first_customers(read_customers(rows_of_tables(tables@)), bound),
            rows_of_tables(tables@),
            constants,
        ),
        are_totals_of(
            again_totals,
            customers_to_read_again(
                read_customers(rows_of_tables(tables@)),
                growing_by(found_totals, constants),
                bound,
                row_count + offset,
            ),
            rows_of_tables(tables@),
            constants,
        ),
        limit(
            sort(
                rows_to_sort(
                    growing_by(found_totals, constants),
                    growing_by(again_totals, constants),
                    bound,
                    row_count + offset,
                ),
                by_names(),
            ),
            Value::Integer(row_count),
            Value::Integer(offset),
        )(output),
    ensures
        plan_answers(rows_of_tables(tables@), constants, functions)(output),
{
    let all_tables = rows_of_tables(tables@);
    let row_groups = Seq::new(9, |table: int| tables[table].rows_by_row_group());
    let all = sorted_rows_give_the_answer(
        all_tables,
        constants,
        bound,
        row_count,
        offset,
        found_totals,
        again_totals,
        output,
    );
    assert forall|table: int| 0 <= table < 9 implies #[trigger] all_tables[table] == table_rows(
        row_groups[table],
    ) by {}
    assert forall|kind: int| 0 <= kind < 3 implies self::possible_totals::is_right_output(
        self::plan_shape::customer_sales_of_tables(row_groups, kind),
        self::year_totals::by_customer_and_year(),
        self::year_totals::half_sums(self::six_families::divisor_of(constants, kind)),
        #[trigger] all[kind],
    ) by {
        plan_adds_up_sold_rows(row_groups, all_tables, kind);
    }
    first_rows_are_first_customers(growing_by(all, constants), constants, row_count, offset, output);
    plan_returns_the_growing_customers(row_groups, all_tables, constants, functions, all, output);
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
        tables[6] == tables[0],
        tables[8] == tables[2],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost plan = plan_answers(all_tables, given, functions@);
    proof {
        accepted_constants_are_plan_constants(given);
        read_rows_are_typed(tables);
    }
    let row_count = read_count_constant(constants, 58);
    let offset = read_count_constant(constants, 59);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let values = PlanValues::read(constants);
    if !(values.steps_fit && values.kinds_fit) {
        return fail_plan(dispatcher, "the constants are not those of the query");
    }
    let first = match find_first_growing_customers(dispatcher, constants, tables, row_count, offset) {
        Ok(first) => first,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let ghost bound = first.bound@;
    let ghost found_totals = first.found_totals@;
    let ghost again_totals = first.again_totals@;
    let ghost found_answers = limit(
        sort(
            rows_to_sort(
                growing_by(found_totals, given),
                growing_by(again_totals, given),
                bound,
                row_count + offset,
            ),
            by_names(),
        ),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    let answer = return_in_order(first.sorted, Ghost(found_answers), Ghost(name_types()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && found_answers(output);
            sorted_rows_are_an_answer(
                tables,
                given,
                functions@,
                bound,
                row_count as int,
                offset as int,
                found_totals,
                again_totals,
                output,
            );
            assert(plan(output));
        }
    }
    answer
}

} // verus!
