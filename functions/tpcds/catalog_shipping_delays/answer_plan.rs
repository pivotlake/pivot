//! The chain that runs in place of the plan: once the warehouses, the dates, the ship modes and
//! the call centers are read, every worker counts the sales that it reads in the group of their
//! three names, and one worker adds up the counts, and sends the first groups.

mod count_delays;
mod delay_cases;
mod delay_counts;
mod delay_rows;
mod key_groups;
mod keyed_rows;
mod lookups;
mod merge_counts;
mod scan_sales;
mod tag_batches;

use crate::answer_plan::count_delays::{
    CountDelays, PartialCounts, count_delays_is_proved, counts_delays, sales_counted,
};
use crate::answer_plan::delay_cases::sums_of_cases;
use crate::answer_plan::delay_counts::group_columns;
use crate::answer_plan::delay_rows::{
    Query, are_date_keys, are_sale_rows, dates_in_months, delay_of, in_months, is_shipped_on,
    joined_delays, no_sales_have_no_delays, plan_joins_each_sale,
    sales_on_other_dates_do_not_matter,
};
use crate::answer_plan::lookups::{
    CALL_CENTERS, DATES, LookupTables, SHIP_MODES, TableBatch, WAREHOUSES, are_tables_of, query_of,
    table_types,
};
use crate::answer_plan::merge_counts::{
    MergeCountsFactory, delay_types, delays_by_group, merge_counts_is_proved, merges_counts,
};
use crate::answer_plan::scan_sales::{
    DateBounds, is_at_least_all, is_at_most_all, sale_columns, sale_types, scan_sales_on_dates,
};
use crate::answer_plan::tag_batches::{all_tables_are_sent, tag_table};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, stealable_fifo};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::partial_results::received_rows_were_scanned;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scan_table, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
    rows_in_order_are_all_rows,
};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::projected_rows::{all_columns_are_the_row, projected_row_has_a_source};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, one_worker_can_send,
    operator_can_send, operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker, is_merged_from};
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, UnarySpec, all_rows, items_sent, items_taken,
};
use sql_semantics::pipeline::slots::{ValueSlot, create_boundary_slot};
use sql_semantics::pipeline::sort::{can_be_sorted, sort_all, sort_key};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::{FunctionEvaluator, PivotFunction};
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, read_columns};
use sql_semantics::sql::order::{SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    sql_semantics::pipeline::sources::a_vec_has_its_items,
};

/// The columns that are read of a warehouse: its name and its key.
spec fn warehouse_columns() -> Seq<usize> {
    seq![2, 0]
}

/// The columns that are read of a date: its month and its key.
spec fn date_columns() -> Seq<usize> {
    seq![3, 0]
}

/// The columns that are read of a ship mode: its key and its type.
spec fn ship_mode_columns() -> Seq<usize> {
    seq![0, 2]
}

/// The columns that are read of a call center: its key and its name.
spec fn call_center_columns() -> Seq<usize> {
    seq![0, 6]
}

/// What is read of the tables that the sales are looked up in.
spec fn tables_read(tables: Seq<Arc<ParquetTable>>) -> LookupTables {
    LookupTables {
        warehouses: rows_with_columns(tables[0].rows_by_row_group(), warehouse_columns()),
        dates: rows_with_columns(tables[2].rows_by_row_group(), date_columns()),
        ship_modes: rows_with_columns(tables[3].rows_by_row_group(), ship_mode_columns()),
        call_centers: rows_with_columns(tables[4].rows_by_row_group(), call_center_columns()),
    }
}

/// The order of the answer: by the three names, with NULL first.
spec fn delay_order() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: true },
        SortKey { expression: Expression::Column(2), is_descending: false, has_nulls_first: true },
    ]
}

/// What the counting operator of each worker does.
spec fn counting(query: Query, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, PartialCounts>,
> {
    Seq::new(worker_count, |w: int| counts_delays(query))
}

/// Reads the four tables that the sales are looked up in, through one chain.
fn scan_lookup_tables(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (batches:
    BoxedChain<TableBatch>)
    requires
        tables.len() == 5,
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        forall|items: Seq<TableBatch>| #[trigger]
            can_be_all_sent(batches, items) ==> are_tables_of(items, tables_read(tables@)),
{
    let ghost lookup_tables = tables_read(tables@);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(pick_columns(tables[0].column_types(), warehouse_columns()) =~= table_types(
            WAREHOUSES as int,
        ));
        assert(pick_columns(tables[2].column_types(), date_columns()) =~= table_types(DATES as int));
        assert(pick_columns(tables[3].column_types(), ship_mode_columns()) =~= table_types(
            SHIP_MODES as int,
        ));
        assert(pick_columns(tables[4].column_types(), call_center_columns()) =~= table_types(
            CALL_CENTERS as int,
        ));
    }
    let columns = vec![2, 0];
    assert(columns@ =~= warehouse_columns());
    let scan = scan_table(dispatcher, &tables[0], columns);
    let warehouses = tag_table(scan, WAREHOUSES, Ghost(lookup_tables.warehouses));
    let columns = vec![3, 0];
    assert(columns@ =~= date_columns());
    let scan = scan_table(dispatcher, &tables[2], columns);
    let dates = tag_table(scan, DATES, Ghost(lookup_tables.dates));
    let columns = vec![0, 2];
    assert(columns@ =~= ship_mode_columns());
    let scan = scan_table(dispatcher, &tables[3], columns);
    let ship_modes = tag_table(scan, SHIP_MODES, Ghost(lookup_tables.ship_modes));
    let columns = vec![0, 6];
    assert(columns@ =~= call_center_columns());
    let scan = scan_table(dispatcher, &tables[4], columns);
    let call_centers = tag_table(scan, CALL_CENTERS, Ghost(lookup_tables.call_centers));
    let ghost chains = seq![warehouses, dates, ship_modes, call_centers];
    let others = vec![dates, ship_modes, call_centers];
    let batches = warehouses.union_all(others).boxed();
    proof {
        assert(chains_of(warehouses, others) =~= chains);
        assert forall|items: Seq<TableBatch>| #[trigger]
            can_be_all_sent(batches, items) implies are_tables_of(items, lookup_tables) by {
            let sent = choose|sent: Seq<Seq<TableBatch>>|
                {
                    &&& sent.len() == batches.worker_count()
                    &&& #[trigger] batches.can_send(sent, true)
                    &&& items.to_multiset() == sent.flatten_alt().to_multiset()
                };
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<TableBatch>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, true)
                    &&& sent.flatten_alt().to_multiset() == from_chains
                };
            all_tables_are_sent(chains, sent_by_chain, items, lookup_tables);
        }
    }
    batches
}

/// Creates the operator that counts sales, once the tables are there.
fn count_delays_with_tables(
    constants: RecordBatch,
    evaluator: FunctionEvaluator,
    bounds: DateBounds,
    lookup_tables: Ghost<LookupTables>,
) -> (create: impl FnOnce(AllSent<TableBatch>) -> CountDelays)
    requires
        bounds.are_of(
            query_of(lookup_tables@, constants.rows()[0], evaluator.function()).ship_dates,
        ),
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        evaluator.function().argument_types() == seq![Type::Utf8],
        evaluator.function().result_type() == Type::Utf8,
    ensures
        forall|table_batches: AllSent<TableBatch>|
            are_tables_of(table_batches@, lookup_tables@) ==> #[trigger] creates_after(
                create,
                table_batches,
                counts_delays(
                    query_of(lookup_tables@, constants.rows()[0], evaluator.function()),
                ),
            ),
{
    let ghost query = query_of(lookup_tables@, constants.rows()[0], evaluator.function());
    move |table_batches: AllSent<TableBatch>| -> (operator: CountDelays)
        requires
            are_tables_of(table_batches@, lookup_tables@),
            bounds.are_of(query.ship_dates),
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            evaluator.function().argument_types() == seq![Type::Utf8],
            evaluator.function().result_type() == Type::Utf8,
            query == query_of(lookup_tables@, constants.rows()[0], evaluator.function()),
        ensures
            operator.invariant(),
            operator.definition() == counts_delays(query),
            operator.history() == Seq::<Taken<RecordBatch, PartialCounts>>::empty(),
        { CountDelays::create(table_batches, constants, evaluator, bounds, lookup_tables) }
}

/// All counts that are sent are right.
proof fn sent_counts_are_right(
    query: Query,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PartialCounts>>,
    is_finished: bool,
)
    requires
        operators_can_send(counting(query, received.len()), received, sent, is_finished),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(
                query,
            ),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(query) by {
        let definition = counting(query, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The batches that the merging operator sends have the columns of the answer.
proof fn merged_batches_have_types(
    query: Query,
    worker: int,
    partials: Seq<Seq<PartialCounts>>,
    merged: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        one_worker_can_send(merges_counts(query), worker, partials, merged, is_finished),
    ensures
        have_types(merged, delay_types()),
{
}

/// The rows that the merging operator sent are the groups of the query for the sales that were
/// read, and the tables have their keys once unless no sales were read.
proof fn merged_counts_are_the_groups(
    query: Query,
    sales: Rows,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    partials: Seq<Seq<PartialCounts>>,
    worker: int,
    merged: Seq<Seq<RecordBatch>>,
)
    requires
        rows_of_items(scanned.flatten_alt(), rows_in()) == sales,
        arrives_at_any_worker(scanned, received, true),
        operators_can_send(counting(query, received.len()), received, partials, true),
        one_worker_can_send(merges_counts(query), worker, partials, merged, true),
    ensures
        rows_of_workers(merged) == delays_by_group(query, sales),
        query.is_keyed() || sales == Multiset::<Row>::empty(),
{
    let all_partials = partials.flatten_alt();
    assert forall|w: int| 0 <= w < partials.len() implies rows_of_items(
        #[trigger] partials[w],
        sales_counted(),
    ) == rows_of_items(received[w], rows_in()) by {
        let definition = counting(query, received.len())[w];
        assert(operator_can_send(definition, received[w], partials[w], true));
    }
    same_rows_of_each(
        partials,
        |items: Seq<PartialCounts>| rows_of_items(items, sales_counted()),
        received,
        |items: Seq<RecordBatch>| rows_of_items(items, rows_in()),
    );
    rows_of_lists(partials, sales_counted());
    rows_of_lists(received, rows_in());
    let (all, all_received) = (scanned.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, rows_in());
    fewer_items_have_fewer_rows(all_received, all, rows_in());
    assert(rows_of_items(all, rows_in()) =~= rows_of_items(all_received, rows_in()));
    assert(rows_of_items(all_partials, sales_counted()) == sales);
    sent_counts_are_right(query, received, partials, true);
    if all_partials.len() > 0 {
        each_item_is_in_a_list(partials, 0);
        let (w, i) = choose|w: int, i: int|
            0 <= w < partials.len() && 0 <= i < partials[w].len() && #[trigger] partials[w][i]
                == all_partials[0];
        partials[w][i].lookups.names_are_those_of_the_query();
    }
    let (taken, sources) = choose|taken: Seq<PartialCounts>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(taken, partials, sources, true)
            &&& operator_can_send(merges_counts(query), taken, merged[worker], true)
        };
    merged_items_are_those_of_all_lists(taken, partials, sources, true);
    fewer_items_have_fewer_rows(taken, all_partials, sales_counted());
    fewer_items_have_fewer_rows(all_partials, taken, sales_counted());
    assert(rows_of_items(taken, sales_counted()) =~= sales);
    let output = all_rows(merged[worker]);
    assert(output.to_multiset() == delays_by_group(query, sales));
    assert forall|other: int| 0 <= other < merged.len() && other != worker implies all_rows(
        #[trigger] merged[other],
    ).len() == 0 by {
        assert(merged[other] =~= Seq::empty());
        assert(all_rows(merged[other]) =~= Seq::empty());
    }
    assert(arrive_in_order(merged, output));
    rows_in_order_are_all_rows(merged, output);
}

/// The keys of the dates in the months are numbers or NULL.
proof fn dates_in_months_are_keys(date_table: Seq<Seq<Row>>, constants: Row)
    requires
        forall|row_group: int, i: int|
            0 <= row_group < date_table.len() && 0 <= i < date_table[row_group].len()
                ==> accepts_row(2, #[trigger] date_table[row_group][i]),
    ensures
        are_date_keys(
            dates_in_months(rows_with_columns(date_table, date_columns()), constants),
        ),
{
    let dates = rows_with_columns(date_table, date_columns());
    let in_the_months = filter(dates, in_months(constants));
    let key = seq![Expression::Column(1)];
    assert forall|date: Row| #[trigger]
        dates_in_months(dates, constants).count(date) > 0 implies date.len() == 1 && (
    date[0] is Integer || date[0] == Value::Null) by {
        projected_row_has_a_source(in_the_months, key, date);
        let source = choose|source: Row| #[trigger]
            in_the_months.count(source) > 0 && evaluate_each(key, source) == date;
        scanned_rows_are_from_the_table(date_table, date_columns(), source);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < date_table.len() && 0 <= i < date_table[row_group].len() && source
                == pick_columns(#[trigger] date_table[row_group][i], date_columns());
        assert(accepts_row(2, date_table[row_group][i]));
        assert(date[0] == source[1]);
    }
}

/// Sorting the groups of the sales that were read, and taking the first of them, is what the
/// plan does with all sales.
proof fn plan_sorts_the_groups(
    row_groups: Seq<Seq<Seq<Row>>>,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    lookup_tables: LookupTables,
    sales: Rows,
    read: Rows,
)
    requires
        tables.len() == 5,
        row_groups.len() == 5,
        forall|table: int|
            0 <= table < 5 ==> #[trigger] tables[table] == sql_semantics::query::table_rows(
                row_groups[table],
            ),
        lookup_tables.warehouses == rows_with_columns(row_groups[0], warehouse_columns()),
        lookup_tables.dates == rows_with_columns(row_groups[2], date_columns()),
        lookup_tables.ship_modes == rows_with_columns(row_groups[3], ship_mode_columns()),
        lookup_tables.call_centers == rows_with_columns(row_groups[4], call_center_columns()),
        sales == rows_with_columns(row_groups[1], sale_columns()),
        are_sale_rows(sales),
        forall|row_group: int, i: int|
            0 <= row_group < row_groups[2].len() && 0 <= i < row_groups[2][row_group].len()
                ==> accepts_row(2, #[trigger] row_groups[2][row_group][i]),
        read.subset_of(sales),
        sales.filter(
            is_shipped_on(query_of(lookup_tables, constants, functions[0]).ship_dates),
        ).subset_of(read),
        query_of(lookup_tables, constants, functions[0]).is_keyed() || read == Multiset::<
            Row,
        >::empty(),
    ensures
        plan_answers(tables, constants, functions) == limit(
            sort(
                delays_by_group(query_of(lookup_tables, constants, functions[0]), read),
                delay_order(),
            ),
            constants[20],
            constants[21],
        ),
{
    let query = query_of(lookup_tables, constants, functions[0]);
    a_scan_is_a_projection(row_groups[0], warehouse_columns());
    a_scan_is_a_projection(row_groups[1], sale_columns());
    a_scan_is_a_projection(row_groups[2], date_columns());
    a_scan_is_a_projection(row_groups[3], ship_mode_columns());
    a_scan_is_a_projection(row_groups[4], call_center_columns());
    assert(read_columns(warehouse_columns()) =~= seq![
        Expression::Column(2),
        Expression::Column(0),
    ]);
    assert(read_columns(date_columns()) =~= seq![Expression::Column(3), Expression::Column(0)]);
    assert(read_columns(ship_mode_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(2),
    ]);
    assert(read_columns(call_center_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(6),
    ]);
    assert(read_columns(sale_columns()) =~= seq![
        Expression::Column(2),
        Expression::Column(14),
        Expression::Column(13),
        Expression::Column(11),
        Expression::Column(0),
    ]);
    let joined = joined_delays(query, sales);
    dates_in_months_are_keys(row_groups[2], constants);
    sales_on_other_dates_do_not_matter(query, read, sales);
    if query.is_keyed() {
        assert(are_sale_rows(read)) by {
            assert forall|sale: Row| #[trigger] read.count(sale) > 0 implies sales.count(sale)
                > 0 by {}
        }
        plan_joins_each_sale(query, read);
    } else {
        no_sales_have_no_delays(query);
    }
    assert(joined == for_each_row(read, delay_of(query)));
    let groups = aggregate(joined, group_columns(), sums_of_cases(constants));
    assert(groups == delays_by_group(query, read));
    let all_columns = seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ];
    assert forall|row: Row| #[trigger] groups.count(row) > 0 implies evaluate_each(all_columns, row)
        == row by {
        assert(row.len() == 8);
        assert(evaluate_each(all_columns, row) =~= row);
    }
    all_columns_are_the_row(groups, all_columns);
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
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost constant_row = constants.rows()[0];
    let ghost row_groups = tables@.map_values(
        |table: Arc<ParquetTable>| table.rows_by_row_group(),
    );
    let ghost lookup_tables = tables_read(tables@);
    let ghost sales = rows_with_columns(row_groups[1], sale_columns());
    let ghost query = query_of(lookup_tables, constant_row, functions[0]);
    let row_count = constants.read_column::<i64>(20).read(0).unwrap();
    let offset = constants.read_column::<i64>(21).read(0).unwrap();
    assert(constant_row[20] == Value::Integer(row_count as int));
    assert(constant_row[21] == Value::Integer(offset as int));
    let (row_count, offset) = (row_count as usize, offset as usize);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(pick_columns(tables[1].column_types(), sale_columns()) =~= sale_types());
        assert(are_sale_rows(sales)) by {
            assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies sale.len() == 5
                && forall|column: int|
                0 <= column < 5 ==> (#[trigger] sale[column]) is Integer || sale[column]
                    == Value::Null by {
                scanned_rows_are_from_the_table(row_groups[1], sale_columns(), sale);
                let (row_group, i) = choose|row_group: int, i: int|
                    0 <= row_group < row_groups[1].len() && 0 <= i < row_groups[1][row_group].len()
                        && sale == pick_columns(
                        #[trigger] row_groups[1][row_group][i],
                        sale_columns(),
                    );
                assert(accepts_row(1, tables[1].rows_by_row_group()[row_group][i]));
            }
        }
    }
    let table_batches = scan_lookup_tables(dispatcher, tables);
    let bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(query.ship_dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(query.ship_dates))),
    };
    let sale_batches = scan_sales_on_dates(
        dispatcher,
        &tables[1],
        &bounds,
        Ghost(query.ship_dates),
    );
    let worker_count = dispatcher.worker_count();
    let ghost count_definitions = counting(query, worker_count as nat);
    let ghost definitions_after = |items: Seq<TableBatch>| count_definitions;
    let mut counters = Vec::new();
    for worker in 0..worker_count
        invariant
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            accepts_functions(functions@),
            constant_row == constants.rows()[0],
            query == query_of(lookup_tables, constant_row, functions[0]),
            bounds.are_of(query.ship_dates),
            counters.len() == worker,
            forall|items: AllSent<TableBatch>, w: int|
                are_tables_of(items@, lookup_tables) && 0 <= w < counters.len()
                    ==> #[trigger] creates_after(counters[w], items, counts_delays(query)),
    {
        let evaluator = functions[0].create_evaluator();
        assert(functions[0].argument_types() =~= seq![Type::Utf8]);
        let worker_bounds = DateBounds { first: bounds.first.clone(), last: bounds.last.clone() };
        counters.push(
            count_delays_with_tables(
                constants.clone(),
                evaluator,
                worker_bounds,
                Ghost(lookup_tables),
            ),
        );
    }
    let sale_channels = stealable_fifo(sale_batches.dispatcher().topology());
    proof {
        assert forall|items: AllSent<TableBatch>, w: int|
            can_be_all_sent(table_batches, items@) && 0 <= w
                < counters.len() implies #[trigger] creates_after(
            counters[w],
            items,
            definitions_after(items@)[w],
        ) by {}
        assert forall|
            items: Seq<TableBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(table_batches, items) && sent.len() == worker_count
                && sale_batches.can_send(sent, false) && #[trigger] sale_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(items)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, sale_types());
        }
        count_delays_is_proved();
    }
    let partials = chain_after(
        sale_batches,
        table_batches,
        sale_channels,
        counters,
        Ghost(definitions_after),
    );
    let merge_worker = dispatcher.next_worker();
    proof {
        assert forall|sent: Seq<Seq<PartialCounts>>, is_finished: bool, w: int, i: int|
            #[trigger] partials.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies (#[trigger] sent[w][i]).is_right(query) by {
            if is_before_start(sent, is_finished) {
                a_list_is_part_of_all(sent, w, i);
            } else {
                let (items, scanned, received) = choose|
                    items: Seq<TableBatch>,
                    scanned: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(table_batches, items)
                        &&& scanned.len() == worker_count
                        &&& #[trigger] sale_batches.can_send(scanned, is_finished)
                        &&& #[trigger] sale_channels.can_deliver(scanned, received, is_finished)
                        &&& operators_can_send(
                            definitions_after(items),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                sent_counts_are_right(query, received, sent, is_finished);
            }
        }
        assert forall|
            sent: Seq<Seq<PartialCounts>>,
            received: Seq<PartialCounts>,
            sources: Seq<int>,
            i: int,
        |
            {
                &&& sent.len() == partials.worker_count()
                &&& partials.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (merges_counts(query).accepts)(received.take(i), #[trigger] received[i]) by {
            merged_items_are_those_of_all_lists(received, sent, sources, false);
            let partial = received[i];
            assert(received.to_multiset().contains(partial));
            let all = sent.flatten_alt();
            assert(all.to_multiset().contains(partial));
            each_item_is_in_a_list(sent, all.index_of(partial));
        }
        merge_counts_is_proved();
    }
    let merged = partials.chain_on_single_worker(
        merge_worker,
        MergeCountsFactory { query: Ghost(query) },
    );
    let groups = RecordBatchOperatorSpec::from_spec(merged);
    let order_by = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
    ];
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            groups.can_send(sent, is_finished) implies have_types(sent, delay_types()) by {
            let counted = choose|counted: Seq<Seq<PartialCounts>>|
                {
                    &&& #[trigger] partials.can_send(counted, is_finished)
                    &&& one_worker_can_send(
                        merges_counts(query),
                        merge_worker as int,
                        counted,
                        sent,
                        is_finished,
                    )
                };
            merged_batches_have_types(query, merge_worker as int, counted, sent, is_finished);
        }
        assert(sends_types(groups, delay_types()));
        assert(can_be_sorted(delay_types(), order_by@));
        assert(order_by@.map_values(|column: OrderBy| sort_key(column)) =~= delay_order());
    }
    let answer = groups.order_by_limit_offset(order_by, row_count, offset, None);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let (taken, output) = choose|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                {
                    &&& #[trigger] groups.can_send(taken, true)
                    &&& limit(
                        sort_all(taken, order_by@),
                        Value::Integer(row_count as int),
                        Value::Integer(offset as int),
                    )(output)
                    &&& #[trigger] arrive_in_order(sent, output)
                };
            let counted = choose|counted: Seq<Seq<PartialCounts>>|
                {
                    &&& #[trigger] partials.can_send(counted, true)
                    &&& one_worker_can_send(
                        merges_counts(query),
                        merge_worker as int,
                        counted,
                        taken,
                        true,
                    )
                };
            let (items, scanned, received) = choose|
                items: Seq<TableBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(table_batches, items)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] sale_batches.can_send(scanned, true)
                    &&& #[trigger] sale_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions_after(items), received, counted, true)
                };
            assert(arrives_at_any_worker(scanned, received, true));
            let read = rows_of_items(scanned.flatten_alt(), rows_in());
            merged_counts_are_the_groups(
                query,
                read,
                scanned,
                received,
                counted,
                merge_worker as int,
                taken,
            );
            plan_sorts_the_groups(
                row_groups,
                rows_of_tables(tables@),
                constant_row,
                functions@,
                lookup_tables,
                sales,
                read,
            );
        }
    }
    answer.into_spec()
}

} // verus!
