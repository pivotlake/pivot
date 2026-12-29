//! The chain that runs in place of the plan. The plan adds up the sales of every year and then
//! reads the totals of two years; here only the sales of those two years are read. Once all dates
//! are read, every worker reads the sales of both kinds in the row groups that can have a date of
//! the two years, and sends those of the two years to the worker that has their customer. Once
//! all customers are read, each worker sums up the list prices less the discounts of its
//! customers in each year, and sends the customers that the plan returns. A sort then keeps the
//! first of them. The plan reads the customers once for each kind of sale; they are one table,
//! which is read once here.

mod chain_facts;
mod checked_customers;
mod conditions;
mod customer_codes;
mod date_bounds;
mod growing_customers;
mod keyed_rows;
mod known_customers;
mod other_years;
mod pick_customers;
mod picked_keys;
mod picked_rows;
mod plan_shape;
mod plan_values;
mod routed_sales;
mod row_facts;
mod sale_rows;
mod sales_chunks;
mod scan_sales;
mod scanned_rows;
mod send_sales;
mod sent_sales;
mod worker_keys;
mod year_lookup;
mod year_rows;
mod year_sums;
mod year_totals;

use crate::answer_plan::chain_facts::items_of_two_chains_are_alike;
use crate::answer_plan::date_bounds::{DateBounds, is_at_least_all, is_at_most_all};
use crate::answer_plan::checked_customers::key_and_code;
use crate::answer_plan::growing_customers::{are_plan_constants, constants_fit};
use crate::answer_plan::pick_customers::{
    PickCustomers, are_customers_of, name_types, pick_customers_is_proved, picks_customers,
    plan_years, store_customer_types,
};
use crate::answer_plan::known_customers::customers_of_width;
use crate::answer_plan::other_years::year_rows_need_two_years;
use crate::answer_plan::picked_rows::{
    chunks_of_both_kinds_are_all_sales, picking, workers_pick_the_growing_customers,
};
use crate::answer_plan::plan_shape::{
    by_names, code_columns, customer_columns, customers_of_tables, date_columns,
    first_rows_are_an_answer, plan_returns_the_growing_customers, plan_sources,
    sources_of_tables, store_sale_columns, web_sale_columns,
};
use crate::answer_plan::plan_values::{
    PlanValues, accepted_constants_are_plan_constants, find_years,
};
use crate::answer_plan::row_facts::project_twice;
use crate::answer_plan::sale_rows::{
    are_date_rows, are_sale_rows, date_types, dates_in_years, is_date_row, is_sale_row,
    sale_types, sales_in_years, sales_of_two_years_are_sales, sales_on_other_dates_do_not_matter,
};
use crate::answer_plan::scan_sales::scan_sales_on_dates;
use crate::answer_plan::sales_chunks::SalesChunk;
use crate::answer_plan::scanned_rows::{has_rows_of, scanned_rows_are_read_rows};
use crate::answer_plan::send_sales::{SendSales, send_sales_is_proved, sends_sales, year_values};
use crate::answer_plan::sent_sales::{
    are_chunks_of_kind, is_chunk_of, sending, sent_chunks_are_right, sent_chunks_are_the_sales,
};
use crate::answer_plan::year_lookup::{are_dates_of, are_years_of};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use sql_semantics::examples::partial_results::received_rows_were_scanned;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns, scan_table};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, operator_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::slots::create_boundary_slot;
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec};
use sql_semantics::pipeline::sort::{can_be_sorted, sort_all, sort_key};
use sql_semantics::query::{
    arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers, table_rows,
};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::order::limit;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, return_to_worker_mpsc, stealable_fifo,
};
use parquet_engine::ParquetTable;
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    sql_semantics::pipeline::sources::an_array_has_its_items,
};

/// Creates the operator that sends the sales of one kind, once the dates are there.
fn send_sales_with_dates(
    years: Option<(i32, i32)>,
    kind: usize,
    worker_count: usize,
    bounds: DateBounds,
    all_dates: Ghost<Rows>,
    first_year: Ghost<Value>,
    step: Ghost<Value>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> SendSales)
    requires
        worker_count > 0,
        are_years_of(years, first_year@, step@),
        bounds.are_of(dates_in_years(all_dates@, first_year@, step@)),
    ensures
        forall|date_batches: AllSent<RecordBatch>|
            are_dates_of(date_batches@, all_dates@) ==> #[trigger] creates_after(
                create,
                date_batches,
                sends_sales(
                    dates_in_years(all_dates@, first_year@, step@),
                    year_values(first_year@, step@),
                    kind as int,
                    worker_count as int,
                ),
            ),
{
    move |date_batches: AllSent<RecordBatch>| -> (operator: SendSales)
        requires
            worker_count > 0,
            are_dates_of(date_batches@, all_dates@),
            are_years_of(years, first_year@, step@),
            bounds.are_of(dates_in_years(all_dates@, first_year@, step@)),
        ensures
            operator.invariant(),
            operator.definition() == sends_sales(
                dates_in_years(all_dates@, first_year@, step@),
                year_values(first_year@, step@),
                kind as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<RecordBatch, SalesChunk>>::empty(),
        {
            SendSales::create(
                date_batches,
                years,
                kind,
                worker_count,
                bounds,
                all_dates,
                first_year,
                step,
            )
        }
}

/// Creates the operator that picks the customers of a worker, once all customers are there.
fn pick_customers_of_worker(
    values: PlanValues,
    worker: usize,
    worker_count: usize,
    store_customers: Ghost<Rows>,
    web_customers: Ghost<Rows>,
    constants: Ghost<Row>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> PickCustomers)
    requires
        worker < worker_count,
        values.is_right(constants@),
        are_plan_constants(constants@),
    ensures
        forall|customer_batches: AllSent<RecordBatch>|
            are_customers_of(customer_batches@, store_customers@, web_customers@)
                ==> #[trigger] creates_after(
                create,
                customer_batches,
                picks_customers(
                    store_customers@,
                    web_customers@,
                    constants@,
                    worker as int,
                    worker_count as int,
                ),
            ),
{
    move |customer_batches: AllSent<RecordBatch>| -> (operator: PickCustomers)
        requires
            worker < worker_count,
            values.is_right(constants@),
            are_plan_constants(constants@),
            are_customers_of(customer_batches@, store_customers@, web_customers@),
        ensures
            operator.invariant(),
            operator.definition() == picks_customers(
                store_customers@,
                web_customers@,
                constants@,
                worker as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<SalesChunk, RecordBatch>>::empty(),
        {
            PickCustomers::create(
                customer_batches,
                values,
                worker,
                worker_count,
                store_customers,
                web_customers,
                constants,
            )
        }
}

/// Everything that the scan of the dates sent is all dates.
proof fn all_dates_are_sent(
    scan: BoxedChain<RecordBatch>,
    date_batches: Seq<RecordBatch>,
    dates: Rows,
)
    requires
        can_be_all_sent(scan, date_batches),
        sends_types(scan, date_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            scan.can_send(sent, true) ==> rows_of_items(sent.flatten_alt(), rows_in()) == dates,
        are_date_rows(dates),
    ensures
        are_dates_of(date_batches, dates),
{
    let sent = choose|sent: Seq<Seq<RecordBatch>>|
        {
            &&& sent.len() == scan.worker_count()
            &&& #[trigger] scan.can_send(sent, true)
            &&& date_batches.to_multiset() == sent.flatten_alt().to_multiset()
        };
    let all = sent.flatten_alt();
    assert(have_types(sent, date_types()));
    assert forall|b: int| 0 <= b < date_batches.len() implies (
    #[trigger] date_batches[b]).column_types() == date_types() by {
        let batch = date_batches[b];
        assert(date_batches.to_multiset().contains(batch));
        assert(all.to_multiset().contains(batch));
        each_item_is_in_a_list(sent, all.index_of(batch));
    }
    fewer_items_have_fewer_rows(date_batches, all, rows_in());
    fewer_items_have_fewer_rows(all, date_batches, rows_in());
    assert(rows_of_items(date_batches, rows_in()) =~= rows_of_items(all, rows_in()));
}

/// Everything that the scan of the customers sent is all customers with all that is read of
/// them, and the customers of the other kind of sale are what is read of their key and code.
proof fn all_customers_are_sent(
    scan: BoxedChain<RecordBatch>,
    batches: Seq<RecordBatch>,
    store_customers: Rows,
    web_customers: Rows,
)
    requires
        can_be_all_sent(scan, batches),
        sends_types(scan, store_customer_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            scan.can_send(sent, true) ==> rows_of_items(sent.flatten_alt(), rows_in())
                == store_customers,
        web_customers == project(store_customers, key_and_code()),
    ensures
        are_customers_of(batches, store_customers, web_customers),
{
    let sent = choose|sent: Seq<Seq<RecordBatch>>|
        {
            &&& sent.len() == scan.worker_count()
            &&& #[trigger] scan.can_send(sent, true)
            &&& batches.to_multiset() == sent.flatten_alt().to_multiset()
        };
    let all = sent.flatten_alt();
    assert(have_types(sent, store_customer_types()));
    assert forall|b: int| 0 <= b < batches.len() implies (#[trigger] batches[b]).column_types()
        == store_customer_types() by {
        let batch = batches[b];
        assert(batches.to_multiset().contains(batch));
        assert(all.to_multiset().contains(batch));
        each_item_is_in_a_list(sent, all.index_of(batch));
    }
    fewer_items_have_fewer_rows(batches, all, rows_in());
    fewer_items_have_fewer_rows(all, batches, rows_in());
    assert(rows_of_items(batches, rows_in()) =~= rows_of_items(all, rows_in()));
    assert(store_customer_types().len() == 8);
    same_rows_of_each(batches, customers_of_width(8), batches, rows_in());
}

/// The key and the code of the customers are what is read of them with more columns.
proof fn codes_are_read_of_customers(table: Seq<Seq<Row>>)
    ensures
        rows_with_columns(table, code_columns()) == project(
            rows_with_columns(table, customer_columns()),
            key_and_code(),
        ),
{
    let all = table_rows(table);
    let (wide, narrow) = (read_columns(customer_columns()), read_columns(code_columns()));
    a_scan_is_a_projection(table, code_columns());
    a_scan_is_a_projection(table, customer_columns());
    assert(narrow =~= seq![Expression::Column(0), Expression::Column(1)]);
    assert(wide =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
    ]);
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies evaluate_each(
        key_and_code(),
        evaluate_each(wide, row),
    ) == evaluate_each(narrow, row) by {
        let read = evaluate_each(wide, row);
        assert(read[0] == row[0] && read[1] == row[1]);
        assert(evaluate_each(key_and_code(), read) =~= evaluate_each(narrow, row));
    }
    project_twice(all, wide, key_and_code(), narrow);
}

/// Returns rows that the plan may return, in an order that it may return them in.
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
    let ghost query = constants.rows()[0];
    let ghost row_groups = Seq::new(6, |table: int| tables[table].rows_by_row_group());
    let ghost sources = sources_of_tables(row_groups, query);
    let ghost store_customers = rows_with_columns(row_groups[0], customer_columns());
    let ghost web_codes = rows_with_columns(row_groups[3], code_columns());
    let ghost store_sale_rows = rows_with_columns(row_groups[1], store_sale_columns());
    let ghost web_sale_rows = rows_with_columns(row_groups[4], web_sale_columns());
    let ghost store_dates = rows_with_columns(row_groups[2], date_columns());
    let ghost web_dates = rows_with_columns(row_groups[5], date_columns());
    let ghost store_year_dates = dates_in_years(store_dates, query[0], Value::Integer(1));
    let ghost web_year_dates = dates_in_years(web_dates, query[0], Value::Integer(1));
    let ghost store_years = year_values(query[0], Value::Integer(1));
    let ghost web_years = year_values(query[0], Value::Integer(1));
    proof {
        accepted_constants_are_plan_constants(query);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(pick_columns(tables[0].column_types(), customer_columns())
            =~= store_customer_types());
        assert(pick_columns(tables[1].column_types(), store_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[4].column_types(), web_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[2].column_types(), date_columns()) =~= date_types());
        assert(pick_columns(tables[5].column_types(), date_columns()) =~= date_types());
        let is_date = |row: Row| is_date_row(row);
        let is_sale = |row: Row| is_sale_row(row);
        let is_wide = |row: Row| row.len() == 8;
        assert(has_rows_of(row_groups[2], date_columns(), is_date)) by {
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups[2].len() && 0 <= i
                    < row_groups[2][row_group].len() implies is_date(
                pick_columns(#[trigger] row_groups[2][row_group][i], date_columns()),
            ) by {
                assert(accepts_row(2, tables[2].rows_by_row_group()[row_group][i]));
            }
        }
        assert(has_rows_of(row_groups[5], date_columns(), is_date)) by {
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups[5].len() && 0 <= i
                    < row_groups[5][row_group].len() implies is_date(
                pick_columns(#[trigger] row_groups[5][row_group][i], date_columns()),
            ) by {
                assert(accepts_row(5, tables[5].rows_by_row_group()[row_group][i]));
            }
        }
        assert(has_rows_of(row_groups[1], store_sale_columns(), is_sale)) by {
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups[1].len() && 0 <= i
                    < row_groups[1][row_group].len() implies is_sale(
                pick_columns(#[trigger] row_groups[1][row_group][i], store_sale_columns()),
            ) by {
                assert(accepts_row(1, tables[1].rows_by_row_group()[row_group][i]));
            }
        }
        assert(has_rows_of(row_groups[4], web_sale_columns(), is_sale)) by {
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups[4].len() && 0 <= i
                    < row_groups[4][row_group].len() implies is_sale(
                pick_columns(#[trigger] row_groups[4][row_group][i], web_sale_columns()),
            ) by {
                assert(accepts_row(4, tables[4].rows_by_row_group()[row_group][i]));
            }
        }
        assert(has_rows_of(row_groups[0], customer_columns(), is_wide));
        assert(has_rows_of(row_groups[3], customer_columns(), is_wide));
        scanned_rows_are_read_rows(row_groups[2], date_columns(), is_date);
        scanned_rows_are_read_rows(row_groups[5], date_columns(), is_date);
        scanned_rows_are_read_rows(row_groups[1], store_sale_columns(), is_sale);
        scanned_rows_are_read_rows(row_groups[4], web_sale_columns(), is_sale);
        scanned_rows_are_read_rows(row_groups[0], customer_columns(), is_wide);
        scanned_rows_are_read_rows(row_groups[3], customer_columns(), is_wide);
        assert(are_date_rows(store_dates));
        assert(are_date_rows(web_dates));
        assert(are_sale_rows(store_sale_rows));
        assert(are_sale_rows(web_sale_rows));
        codes_are_read_of_customers(row_groups[3]);
        assert(row_groups[3] == row_groups[0]);
        assert(web_codes == project(store_customers, key_and_code()));
    }
    let values = PlanValues::read(constants);
    let row_count = constants.read_column::<i64>(33).read(0).unwrap();
    let offset = constants.read_column::<i64>(34).read(0).unwrap();
    assert(query[33] == Value::Integer(row_count as int));
    assert(query[34] == Value::Integer(offset as int));
    let (row_count, offset) = (row_count as usize, offset as usize);
    let store_year_pair = find_years(values.first_year, 1);
    let web_year_pair = find_years(values.first_year, 1);

    let columns = vec![0, 1, 8, 9, 10, 14, 15, 16];
    assert(columns@ =~= customer_columns());
    let customers = scan_table(dispatcher, &tables[0], columns);
    let columns = vec![0, 6];
    assert(columns@ =~= date_columns());
    let store_date_batches = scan_table(dispatcher, &tables[2], columns);
    let columns = vec![0, 6];
    assert(columns@ =~= date_columns());
    let web_date_batches = scan_table(dispatcher, &tables[5], columns);
    let store_bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(store_year_dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(store_year_dates))),
    };
    let web_bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(web_year_dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(web_year_dates))),
    };
    let columns = vec![3, 0, 17, 14];
    assert(columns@ =~= store_sale_columns());
    let store_sale_batches = scan_sales_on_dates(
        dispatcher,
        &tables[1],
        columns,
        &store_bounds,
        Ghost(store_year_dates),
    );
    let columns = vec![4, 0, 25, 22];
    assert(columns@ =~= web_sale_columns());
    let web_sale_batches = scan_sales_on_dates(
        dispatcher,
        &tables[4],
        columns,
        &web_bounds,
        Ghost(web_year_dates),
    );

    let worker_count = dispatcher.worker_count();
    let ghost store_definitions = sending(store_year_dates, store_years, 0, worker_count as nat);
    let ghost web_definitions = sending(web_year_dates, web_years, 1, worker_count as nat);
    let ghost pick_definitions = picking(store_customers, web_codes, query, worker_count as nat);
    let ghost store_definitions_after = |all: Seq<RecordBatch>| store_definitions;
    let ghost web_definitions_after = |all: Seq<RecordBatch>| web_definitions;
    let ghost pick_definitions_after = |all: Seq<RecordBatch>| pick_definitions;
    let mut store_senders = Vec::new();
    let mut web_senders = Vec::new();
    let mut pickers = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            query == constants.rows()[0],
            are_plan_constants(query),
            are_years_of(store_year_pair, query[0], Value::Integer(1)),
            are_years_of(web_year_pair, query[0], Value::Integer(1)),
            store_bounds.are_of(dates_in_years(store_dates, query[0], Value::Integer(1))),
            web_bounds.are_of(dates_in_years(web_dates, query[0], Value::Integer(1))),
            store_senders.len() == worker,
            web_senders.len() == worker,
            pickers.len() == worker,
            forall|all_dates: AllSent<RecordBatch>, w: int|
                are_dates_of(all_dates@, store_dates) && 0 <= w < store_senders.len()
                    ==> #[trigger] creates_after(
                    store_senders[w],
                    all_dates,
                    sends_sales(
                        dates_in_years(store_dates, query[0], Value::Integer(1)),
                        year_values(query[0], Value::Integer(1)),
                        0,
                        worker_count as int,
                    ),
                ),
            forall|all_dates: AllSent<RecordBatch>, w: int|
                are_dates_of(all_dates@, web_dates) && 0 <= w < web_senders.len()
                    ==> #[trigger] creates_after(
                    web_senders[w],
                    all_dates,
                    sends_sales(
                        dates_in_years(web_dates, query[0], Value::Integer(1)),
                        year_values(query[0], Value::Integer(1)),
                        1,
                        worker_count as int,
                    ),
                ),
            forall|all_customers: AllSent<RecordBatch>, w: int|
                are_customers_of(all_customers@, store_customers, web_codes) && 0 <= w
                    < pickers.len() ==> #[trigger] creates_after(
                    pickers[w],
                    all_customers,
                    picks_customers(store_customers, web_codes, query, w, worker_count as int),
                ),
    {
        store_senders.push(
            send_sales_with_dates(
                store_year_pair,
                0,
                worker_count,
                store_bounds.share(),
                Ghost(store_dates),
                Ghost(query[0]),
                Ghost(Value::Integer(1)),
            ),
        );
        web_senders.push(
            send_sales_with_dates(
                web_year_pair,
                1,
                worker_count,
                web_bounds.share(),
                Ghost(web_dates),
                Ghost(query[0]),
                Ghost(Value::Integer(1)),
            ),
        );
        let values = PlanValues::read(constants);
        pickers.push(
            pick_customers_of_worker(
                values,
                worker,
                worker_count,
                Ghost(store_customers),
                Ghost(web_codes),
                Ghost(query),
            ),
        );
    }

    let store_sale_channels = stealable_fifo(store_sale_batches.dispatcher().topology());
    proof {
        assert forall|all_dates: AllSent<RecordBatch>, w: int|
            can_be_all_sent(store_date_batches, all_dates@) && 0 <= w
                < store_senders.len() implies #[trigger] creates_after(
            store_senders[w],
            all_dates,
            store_definitions_after(all_dates@)[w],
        ) by {
            all_dates_are_sent(store_date_batches, all_dates@, store_dates);
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(store_date_batches, all) && sent.len() == worker_count
                && store_sale_batches.can_send(sent, false)
                && #[trigger] store_sale_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (
        store_definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_rows_were_scanned(sent, received, store_sale_rows, w, i);
            received_batches_have_types(sent, received, sale_types());
        }
        send_sales_is_proved();
    }
    let store_chunks = chain_after(
        store_sale_batches,
        store_date_batches,
        store_sale_channels,
        store_senders,
        Ghost(store_definitions_after),
    );
    let web_sale_channels = stealable_fifo(web_sale_batches.dispatcher().topology());
    proof {
        assert forall|all_dates: AllSent<RecordBatch>, w: int|
            can_be_all_sent(web_date_batches, all_dates@) && 0 <= w
                < web_senders.len() implies #[trigger] creates_after(
            web_senders[w],
            all_dates,
            web_definitions_after(all_dates@)[w],
        ) by {
            all_dates_are_sent(web_date_batches, all_dates@, web_dates);
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(web_date_batches, all) && sent.len() == worker_count
                && web_sale_batches.can_send(sent, false)
                && #[trigger] web_sale_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (
        web_definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_rows_were_scanned(sent, received, web_sale_rows, w, i);
            received_batches_have_types(sent, received, sale_types());
        }
    }
    let web_chunks = chain_after(
        web_sale_batches,
        web_date_batches,
        web_sale_channels,
        web_senders,
        Ghost(web_definitions_after),
    );
    proof {
        assert forall|sent: Seq<Seq<SalesChunk>>, is_finished: bool| #[trigger]
            store_chunks.can_send(sent, is_finished) && sent.len()
                == worker_count implies are_chunks_of_kind(sent, 0, worker_count as int) by {
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies is_chunk_of(
                    #[trigger] sent[w][i],
                    0,
                    worker_count as int,
                ) by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, scanned, received) = choose|
                    all: Seq<RecordBatch>,
                    scanned: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(store_date_batches, all)
                        &&& scanned.len() == worker_count
                        &&& #[trigger] store_sale_batches.can_send(scanned, is_finished)
                        &&& #[trigger] store_sale_channels.can_deliver(
                            scanned,
                            received,
                            is_finished,
                        )
                        &&& operators_can_send(
                            store_definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                sent_chunks_are_right(
                    store_year_dates,
                    store_years,
                    0,
                    received,
                    sent,
                    is_finished,
                );
            }
        }
        assert forall|sent: Seq<Seq<SalesChunk>>, is_finished: bool| #[trigger]
            web_chunks.can_send(sent, is_finished) && sent.len()
                == worker_count implies are_chunks_of_kind(sent, 1, worker_count as int) by {
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies is_chunk_of(
                    #[trigger] sent[w][i],
                    1,
                    worker_count as int,
                ) by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, scanned, received) = choose|
                    all: Seq<RecordBatch>,
                    scanned: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(web_date_batches, all)
                        &&& scanned.len() == worker_count
                        &&& #[trigger] web_sale_batches.can_send(scanned, is_finished)
                        &&& #[trigger] web_sale_channels.can_deliver(scanned, received, is_finished)
                        &&& operators_can_send(
                            web_definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                sent_chunks_are_right(web_year_dates, web_years, 1, received, sent, is_finished);
            }
        }
    }

    let ghost chunk_chains = seq![store_chunks, web_chunks];
    let other_chunks = [web_chunks];
    let chunks = store_chunks.union_all(other_chunks).boxed();
    let pick_channels = return_to_worker_mpsc(chunks.dispatcher().worker_count());
    let ghost is_known_chunk = |chunk: SalesChunk|
        chunk.is_right(worker_count as int) && chunk.kind < 2;
    proof {
        assert(chains_of(store_chunks, other_chunks) =~= chunk_chains);
        assert forall|sent: Seq<Seq<SalesChunk>>, is_finished: bool, w: int, i: int|
            #![trigger chunks.can_send(sent, is_finished), sent[w][i]]
            chunks.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies is_known_chunk(sent[w][i]) by {
            let by_kind = choose|by_kind: Seq<Seq<Seq<SalesChunk>>>|
                {
                    let from_chains = by_kind.flatten_alt().flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chunk_chains, by_kind, is_finished)
                    &&& sent.flatten_alt().to_multiset().subset_of(from_chains)
                };
            assert forall|c: int, v: int, j: int|
                0 <= c < 2 && 0 <= v < by_kind[c].len() && 0 <= j
                    < by_kind[c][v].len() implies is_known_chunk(#[trigger] by_kind[c][v][j]) by {
                assert(chunk_chains[c].can_send(by_kind[c], is_finished));
                if c == 0 {
                    assert(store_chunks.can_send(by_kind[0], is_finished));
                    assert(is_chunk_of(by_kind[0][v][j], 0, worker_count as int));
                } else {
                    assert(web_chunks.can_send(by_kind[1], is_finished));
                    assert(is_chunk_of(by_kind[1][v][j], 1, worker_count as int));
                }
            }
            items_of_two_chains_are_alike(sent, by_kind, is_known_chunk);
        }
        assert forall|all_customers: AllSent<RecordBatch>, w: int|
            can_be_all_sent(customers, all_customers@) && 0 <= w
                < pickers.len() implies #[trigger] creates_after(
            pickers[w],
            all_customers,
            pick_definitions_after(all_customers@)[w],
        ) by {
            all_customers_are_sent(customers, all_customers@, store_customers, web_codes);
            assert(pick_definitions[w] == picks_customers(
                store_customers,
                web_codes,
                query,
                w,
                worker_count as int,
            ));
        }
        assert forall|sent: Seq<Seq<SalesChunk>>, w: int, i: int|
            sent.len() == worker_count && chunks.can_send(sent, false) && 0 <= w < sent.len() && 0
                <= i < sent[w].len() implies pick_channels.can_carry(#[trigger] sent[w][i]) by {
            assert(is_known_chunk(sent[w][i]));
            assert(sent[w][i].worker() == sent[w][i].owner);
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<SalesChunk>>,
            received: Seq<Seq<SalesChunk>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(customers, all) && sent.len() == worker_count
                && chunks.can_send(sent, false) && #[trigger] pick_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        pick_definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            let chunk = received[w][i];
            assert(received[w].to_multiset().contains(chunk));
            let all_chunks = sent.flatten_alt();
            assert(all_chunks.to_multiset().contains(chunk));
            assert(chunk.worker() == w);
            each_item_is_in_a_list(sent, all_chunks.index_of(chunk));
            let (v, j) = choose|v: int, j: int|
                0 <= v < sent.len() && 0 <= j < sent[v].len() && #[trigger] sent[v][j] == chunk;
            assert(is_known_chunk(sent[v][j]));
        }
        pick_customers_is_proved();
    }
    let picked = chain_after(
        chunks,
        customers,
        pick_channels,
        pickers,
        Ghost(pick_definitions_after),
    );
    let names = RecordBatchOperatorSpec::from_spec(picked);
    let order_by = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
        OrderBy::new(3, false, true),
    ];
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            names.can_send(sent, is_finished) implies have_types(sent, name_types()) by {
            assert(picked.can_send(sent, is_finished));
            assert forall|w: int, i: int|
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == name_types() by {
                if is_before_start(sent, is_finished) {
                    a_list_is_part_of_all(sent, w, i);
                } else {
                    let (all, chunks_sent, received) = choose|
                        all: Seq<RecordBatch>,
                        chunks_sent: Seq<Seq<SalesChunk>>,
                        received: Seq<Seq<SalesChunk>>,
                    |
                        {
                            &&& #[trigger] can_be_all_sent(customers, all)
                            &&& chunks_sent.len() == worker_count
                            &&& #[trigger] chunks.can_send(chunks_sent, is_finished)
                            &&& #[trigger] pick_channels.can_deliver(
                                chunks_sent,
                                received,
                                is_finished,
                            )
                            &&& operators_can_send(
                                pick_definitions_after(all),
                                received,
                                sent,
                                is_finished,
                            )
                        };
                    assert(operator_can_send(
                        pick_definitions[w],
                        received[w],
                        sent[w],
                        is_finished,
                    ));
                }
            }
        }
        assert(sends_types(names, name_types()));
        assert(can_be_sorted(name_types(), order_by@));
        assert(order_by@.map_values(|column: OrderBy| sort_key(column)) =~= by_names());
    }
    let answer = names.order_by_limit_offset(order_by, row_count, offset, None);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let (taken, output) = choose|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                {
                    &&& #[trigger] names.can_send(taken, true)
                    &&& limit(
                        sort_all(taken, order_by@),
                        Value::Integer(row_count as int),
                        Value::Integer(offset as int),
                    )(output)
                    &&& #[trigger] arrive_in_order(sent, output)
                };
            assert(picked.can_send(taken, true));
            let (all, chunks_sent, received) = choose|
                all: Seq<RecordBatch>,
                chunks_sent: Seq<Seq<SalesChunk>>,
                received: Seq<Seq<SalesChunk>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(customers, all)
                    &&& chunks_sent.len() == worker_count
                    &&& #[trigger] chunks.can_send(chunks_sent, true)
                    &&& #[trigger] pick_channels.can_deliver(chunks_sent, received, true)
                    &&& operators_can_send(pick_definitions_after(all), received, taken, true)
                };
            assert(arrives_at_its_worker(chunks_sent, received, true));
            let by_kind = choose|by_kind: Seq<Seq<Seq<SalesChunk>>>|
                {
                    let from_chains = by_kind.flatten_alt().flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chunk_chains, by_kind, true)
                    &&& chunks_sent.flatten_alt().to_multiset() == from_chains
                };
            assert(chunk_chains[0].can_send(by_kind[0], true));
            assert(chunk_chains[1].can_send(by_kind[1], true));
            assert(store_chunks.can_send(by_kind[0], true));
            assert(web_chunks.can_send(by_kind[1], true));
            let (store_all, store_scanned, store_received) = choose|
                all: Seq<RecordBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(store_date_batches, all)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] store_sale_batches.can_send(scanned, true)
                    &&& #[trigger] store_sale_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(
                        store_definitions_after(all),
                        received,
                        by_kind[0],
                        true,
                    )
                };
            let (web_all, web_scanned, web_received) = choose|
                all: Seq<RecordBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(web_date_batches, all)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] web_sale_batches.can_send(scanned, true)
                    &&& #[trigger] web_sale_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(web_definitions_after(all), received, by_kind[1], true)
                };
            assert(arrives_at_any_worker(store_scanned, store_received, true));
            assert(arrives_at_any_worker(web_scanned, web_received, true));
            sent_chunks_are_the_sales(
                store_year_dates,
                store_years,
                0,
                store_scanned,
                store_received,
                by_kind[0],
            );
            sent_chunks_are_the_sales(
                web_year_dates,
                web_years,
                1,
                web_scanned,
                web_received,
                by_kind[1],
            );
            sales_on_other_dates_do_not_matter(
                rows_of_items(store_scanned.flatten_alt(), rows_in()),
                store_sale_rows,
                store_year_dates,
            );
            sales_on_other_dates_do_not_matter(
                rows_of_items(web_scanned.flatten_alt(), rows_in()),
                web_sale_rows,
                web_year_dates,
            );
            if constants_fit(query) {
                assert(store_years =~= plan_years(query));
                assert(web_years =~= plan_years(query));
                chunks_of_both_kinds_are_all_sales(sources, query, chunks_sent, by_kind);
                sales_of_two_years_are_sales(store_sale_rows, store_dates, query[0]);
                sales_of_two_years_are_sales(web_sale_rows, web_dates, query[0]);
            }
            workers_pick_the_growing_customers(
                sources,
                web_codes,
                query,
                chunks_sent,
                received,
                taken,
            );
            year_rows_need_two_years(
                plan_sources(row_groups),
                sources,
                query,
                store_sale_rows,
                store_dates,
                web_sale_rows,
                web_dates,
            );
            plan_returns_the_growing_customers(
                row_groups,
                rows_of_tables(tables@),
                query,
                functions@,
            );
            first_rows_are_an_answer(
                customers_of_tables(row_groups, query),
                query,
                row_count as int,
                offset as int,
                sent,
                output,
            );
        }
    }
    answer.into_spec()
}

} // verus!
