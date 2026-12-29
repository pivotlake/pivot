//! The chain that runs in place of the plan. Once all dates are read, every worker reads the
//! sales of the three kinds in the row groups that can have a date of the two years, adds up the
//! half amounts of sales to one customer that it reads one after the other, and sends them to the
//! worker that has the customer. Once all customers are read, each worker adds up what it got for
//! its customers in each year, and sends the customers that the plan returns for these totals. A
//! sort then keeps the first of them.
//!
//! The plan adds up floats, so it has several right totals for a customer and a year. The totals
//! that the workers add up are right ones, and the plan returns what they send for them. The plan
//! also adds up the sales of every other year, which it then leaves out; they are not read here.
//! It reads the customers and the dates once for each kind of sale; each is one table, and the
//! customers are read once here.

mod chain_facts;
mod checked_customers;
mod conditions;
mod customer_codes;
mod date_bounds;
mod float_sums;
mod growing_customers;
mod half_amounts;
mod keyed_rows;
mod known_customers;
mod pick_customers;
mod picked_keys;
mod picked_rows;
mod plan_shape;
mod plan_values;
mod possible_totals;
mod routed_sales;
mod row_facts;
mod sale_rows;
mod sale_values;
mod sales_chunks;
mod scan_sales;
mod scanned_rows;
mod send_sales;
mod sent_sales;
mod several_chains;
mod six_families;
mod worker_keys;
mod year_lookup;
mod year_rows;
mod year_sums;
mod year_totals;

use crate::answer_plan::date_bounds::{DateBounds, is_at_least_all, is_at_most_all};
use crate::answer_plan::keyed_rows::rows_of_families;
use crate::answer_plan::known_customers::customers_of_width;
use crate::answer_plan::pick_customers::{
    PickCustomers, are_customers_of, customer_types, name_types, pick_customers_is_proved,
    picks_customers, plan_years,
};
use crate::answer_plan::picked_rows::{
    chunks_of_three_kinds_are_all_sales, picking, workers_pick_the_growing_customers,
};
use crate::answer_plan::plan_shape::{
    by_names, catalog_sale_columns, customer_columns, customer_sales_of_tables,
    customers_of_tables, date_columns, first_rows_are_first_customers,
    plan_returns_the_growing_customers, sale_columns, sales_of_tables, store_sale_columns,
    web_sale_columns,
};
use crate::answer_plan::plan_values::{
    PlanValues, accepted_constants_are_plan_constants, find_years,
};
use crate::answer_plan::sale_rows::{
    are_date_rows, are_sale_rows, date_types, dates_in_years, dates_in_years_are_date_rows,
    dates_of_other_years, is_date_row, is_sale_row, sale_types, sales_are_in_the_years_or_not,
    sales_in_years, sales_of_other_years_are_other_sales, sales_of_two_years_are_sales,
};
use crate::answer_plan::sale_values::{values_in_years, values_on_other_dates_do_not_matter};
use crate::answer_plan::sales_chunks::{SalesChunk, rows_in_chunk};
use crate::answer_plan::scan_sales::scan_sales_on_dates;
use crate::answer_plan::scanned_rows::{has_rows_of, scanned_rows_are_read_rows};
use crate::answer_plan::send_sales::{
    SendSales, is_for_a_customer, send_sales_is_proved, sends_sales, year_values,
};
use crate::answer_plan::sent_sales::{
    are_chunks_of_kind, is_chunk_of, sending, sent_chunks_are_right, sent_chunks_are_the_sales,
};
use crate::answer_plan::several_chains::items_of_chains_are_alike;
use crate::answer_plan::six_families::{
    are_plan_constants, constants_fit, divisor_of, find_totals,
};
use crate::answer_plan::year_lookup::{are_dates_of, are_years_of};
use crate::answer_plan::year_totals::{customer_sales, value_rows};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use sql_semantics::examples::scan_table::{rows_with_columns, scan_table};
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
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec};
use sql_semantics::pipeline::slots::create_boundary_slot;
use sql_semantics::pipeline::sort::{can_be_sorted, sort_all, sort_key};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers};
use sql_semantics::scan::parquet_table::{
    Table, has_readable_columns, has_types, rows_have_their_types,
};
use sql_semantics::sql::function::PivotFunction;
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
    divisor: f64,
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
                    Value::Float(divisor),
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
                Value::Float(divisor),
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
                divisor,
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
    customers: Ghost<Rows>,
    constants: Ghost<Row>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> PickCustomers)
    requires
        worker < worker_count,
        values.is_right(constants@),
        are_plan_constants(constants@),
    ensures
        forall|customer_batches: AllSent<RecordBatch>|
            are_customers_of(customer_batches@, customers@) ==> #[trigger] creates_after(
                create,
                customer_batches,
                picks_customers(customers@, constants@, worker as int, worker_count as int),
            ),
{
    move |customer_batches: AllSent<RecordBatch>| -> (operator: PickCustomers)
        requires
            worker < worker_count,
            values.is_right(constants@),
            are_plan_constants(constants@),
            are_customers_of(customer_batches@, customers@),
        ensures
            operator.invariant(),
            operator.definition() == picks_customers(
                customers@,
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
                customers,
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

/// Everything that the scan of the customers sent is all customers.
proof fn all_customers_are_sent(
    scan: BoxedChain<RecordBatch>,
    batches: Seq<RecordBatch>,
    customers: Rows,
)
    requires
        can_be_all_sent(scan, batches),
        sends_types(scan, customer_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            scan.can_send(sent, true) ==> rows_of_items(sent.flatten_alt(), rows_in()) == customers,
    ensures
        are_customers_of(batches, customers),
{
    let sent = choose|sent: Seq<Seq<RecordBatch>>|
        {
            &&& sent.len() == scan.worker_count()
            &&& #[trigger] scan.can_send(sent, true)
            &&& batches.to_multiset() == sent.flatten_alt().to_multiset()
        };
    let all = sent.flatten_alt();
    assert(have_types(sent, customer_types()));
    assert forall|b: int| 0 <= b < batches.len() implies (#[trigger] batches[b]).column_types()
        == customer_types() by {
        let batch = batches[b];
        assert(batches.to_multiset().contains(batch));
        assert(all.to_multiset().contains(batch));
        each_item_is_in_a_list(sent, all.index_of(batch));
    }
    fewer_items_have_fewer_rows(batches, all, rows_in());
    fewer_items_have_fewer_rows(all, batches, rows_in());
    assert(rows_of_items(batches, rows_in()) =~= rows_of_items(all, rows_in()));
    assert(customer_types().len() == 8);
    same_rows_of_each(batches, customers_of_width(8), batches, rows_in());
}

/// What a chain of chunks of one kind of sale sends: chunks of that kind for the workers, which
/// at the end have what the plan adds up of the sales in the two years that have the key of a
/// customer.
pub open spec fn sends_sales_of_kind(
    chunks: BoxedChain<SalesChunk>,
    sales: Rows,
    dates: Rows,
    first_year: Value,
    divisor: Value,
    kind: int,
) -> bool {
    let one = Value::Integer(1);
    &&& forall|sent: Seq<Seq<SalesChunk>>, is_finished: bool| #[trigger]
        chunks.can_send(sent, is_finished) && sent.len() == chunks.worker_count()
            ==> are_chunks_of_kind(sent, kind, sent.len() as int)
    &&& forall|sent: Seq<Seq<SalesChunk>>| #[trigger]
        chunks.can_send(sent, true) && sent.len() == chunks.worker_count() ==> rows_of_items(
            sent.flatten_alt(),
            rows_in_chunk(year_values(first_year, one)),
        ) == values_in_years(sales, dates_in_years(dates, first_year, one), divisor).filter(
            is_for_a_customer(),
        )
}

/// Reads the dates and the sales of one kind, and sends what the plan adds up of the sales in
/// the two years to the worker of each customer.
fn send_sales_of_kind(
    dispatcher: &DataFlowDispatcher,
    sales_table: &Arc<ParquetTable>,
    sale_columns: Vec<usize>,
    dates_table: &Arc<ParquetTable>,
    year_pair: Option<(i32, i32)>,
    kind: usize,
    divisor: f64,
    Ghost(first_year): Ghost<Value>,
) -> (chunks: BoxedChain<SalesChunk>)
    requires
        has_readable_columns(sales_table.column_types(), sale_columns@),
        sale_columns@.len() == 6,
        sale_columns@[1] == 0,
        sales_table.column_types()[0] == Type::Int32,
        pick_columns(sales_table.column_types(), sale_columns@) == sale_types(),
        has_readable_columns(dates_table.column_types(), date_columns()),
        pick_columns(dates_table.column_types(), date_columns()) == date_types(),
        are_sale_rows(rows_with_columns(sales_table.rows_by_row_group(), sale_columns@)),
        are_date_rows(rows_with_columns(dates_table.rows_by_row_group(), date_columns())),
        are_years_of(year_pair, first_year, Value::Integer(1)),
    ensures
        chunks.worker_count() == worker_count(*dispatcher),
        sends_sales_of_kind(
            chunks,
            rows_with_columns(sales_table.rows_by_row_group(), sale_columns@),
            rows_with_columns(dates_table.rows_by_row_group(), date_columns()),
            first_year,
            Value::Float(divisor),
            kind as int,
        ),
{
    let ghost sale_rows = rows_with_columns(sales_table.rows_by_row_group(), sale_columns@);
    let ghost dates = rows_with_columns(dates_table.rows_by_row_group(), date_columns());
    let ghost one = Value::Integer(1);
    let ghost year_dates = dates_in_years(dates, first_year, one);
    let ghost years = year_values(first_year, one);
    let ghost divisor_value = Value::Float(divisor);
    let columns = vec![0, 6];
    assert(columns@ =~= date_columns());
    let date_batches = scan_table(dispatcher, dates_table, columns);
    let bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(year_dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(year_dates))),
    };
    let sale_batches = scan_sales_on_dates(
        dispatcher,
        sales_table,
        sale_columns,
        &bounds,
        Ghost(year_dates),
    );
    let worker_count = dispatcher.worker_count();
    let ghost definitions = sending(
        year_dates,
        years,
        divisor_value,
        kind as int,
        worker_count as nat,
    );
    let ghost definitions_after = |all: Seq<RecordBatch>| definitions;
    let mut senders = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            are_years_of(year_pair, first_year, one),
            bounds.are_of(year_dates),
            year_dates == dates_in_years(dates, first_year, one),
            years == year_values(first_year, one),
            divisor_value == Value::Float(divisor),
            senders.len() == worker,
            forall|all_dates: AllSent<RecordBatch>, w: int|
                are_dates_of(all_dates@, dates) && 0 <= w < senders.len()
                    ==> #[trigger] creates_after(
                    senders[w],
                    all_dates,
                    sends_sales(year_dates, years, divisor_value, kind as int, worker_count as int),
                ),
    {
        senders.push(
            send_sales_with_dates(
                year_pair,
                kind,
                worker_count,
                divisor,
                bounds.share(),
                Ghost(dates),
                Ghost(first_year),
                Ghost(one),
            ),
        );
    }
    let sale_channels = stealable_fifo(sale_batches.dispatcher().topology());
    proof {
        assert forall|all_dates: AllSent<RecordBatch>, w: int|
            can_be_all_sent(date_batches, all_dates@) && 0 <= w
                < senders.len() implies #[trigger] creates_after(
            senders[w],
            all_dates,
            definitions_after(all_dates@)[w],
        ) by {
            all_dates_are_sent(date_batches, all_dates@, dates);
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(date_batches, all) && sent.len() == worker_count
                && sale_batches.can_send(sent, false) && #[trigger] sale_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, sale_types());
        }
        send_sales_is_proved();
    }
    let chunks = chain_after(
        sale_batches,
        date_batches,
        sale_channels,
        senders,
        Ghost(definitions_after),
    );
    proof {
        assert forall|sent: Seq<Seq<SalesChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) && sent.len()
                == chunks.worker_count() implies are_chunks_of_kind(
            sent,
            kind as int,
            sent.len() as int,
        ) by {
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies is_chunk_of(
                    #[trigger] sent[w][i],
                    kind as int,
                    sent.len() as int,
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
                        &&& #[trigger] can_be_all_sent(date_batches, all)
                        &&& scanned.len() == worker_count
                        &&& #[trigger] sale_batches.can_send(scanned, is_finished)
                        &&& #[trigger] sale_channels.can_deliver(scanned, received, is_finished)
                        &&& operators_can_send(definitions_after(all), received, sent, is_finished)
                    };
                sent_chunks_are_right(
                    year_dates,
                    years,
                    divisor_value,
                    kind as int,
                    received,
                    sent,
                    is_finished,
                );
            }
        }
        assert forall|sent: Seq<Seq<SalesChunk>>| #[trigger]
            chunks.can_send(sent, true) && sent.len() == chunks.worker_count() implies rows_of_items(
            sent.flatten_alt(),
            rows_in_chunk(years),
        ) == values_in_years(sale_rows, year_dates, divisor_value).filter(is_for_a_customer()) by {
            let (all, scanned, received) = choose|
                all: Seq<RecordBatch>,
                scanned: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(date_batches, all)
                    &&& scanned.len() == worker_count
                    &&& #[trigger] sale_batches.can_send(scanned, true)
                    &&& #[trigger] sale_channels.can_deliver(scanned, received, true)
                    &&& operators_can_send(definitions_after(all), received, sent, true)
                };
            assert(arrives_at_any_worker(scanned, received, true));
            sent_chunks_are_the_sales(
                year_dates,
                years,
                divisor_value,
                kind as int,
                scanned,
                received,
                sent,
            );
            dates_in_years_are_date_rows(dates, first_year, one);
            values_on_other_dates_do_not_matter(
                rows_of_items(scanned.flatten_alt(), rows_in()),
                sale_rows,
                year_dates,
                divisor_value,
            );
        }
    }
    chunks
}

/// What is read of a table of sales are sales: each value has the type of its column.
proof fn read_sales_are_sale_rows(table: &ParquetTable, columns: Seq<usize>)
    requires
        columns.len() == 6,
        forall|c: int| 0 <= c < 6 ==> #[trigger] columns[c] < table.column_types().len(),
        pick_columns(table.column_types(), columns) == sale_types(),
    ensures
        are_sale_rows(rows_with_columns(table.rows_by_row_group(), columns)),
{
    rows_have_their_types(table);
    let is_sale = |row: Row| is_sale_row(row);
    let row_groups = table.rows_by_row_group();
    let types = table.column_types();
    assert(has_rows_of(row_groups, columns, is_sale)) by {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies is_sale(
            pick_columns(#[trigger] row_groups[row_group][i], columns),
        ) by {
            let row = row_groups[row_group][i];
            let read = pick_columns(row, columns);
            assert(has_types(row, types));
            assert forall|c: int| 0 <= c < 6 implies is_null_or_value(
                read,
                c,
                #[trigger] sale_types()[c],
            ) by {
                let column = columns[c] as int;
                assert(pick_columns(types, columns)[c] == types[column]);
                assert(is_null_or_value(row, column, types[column]));
                assert(read[c] == row[column]);
            }
            assert(is_null_or_value(read, 0, sale_types()[0]));
            assert(is_null_or_value(read, 1, sale_types()[1]));
            assert(is_null_or_value(read, 2, sale_types()[2]));
            assert(is_null_or_value(read, 3, sale_types()[3]));
            assert(is_null_or_value(read, 4, sale_types()[4]));
            assert(is_null_or_value(read, 5, sale_types()[5]));
        }
    }
    scanned_rows_are_read_rows(row_groups, columns, is_sale);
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
        tables[6] == tables[0],
        tables[8] == tables[2],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost query = constants.rows()[0];
    let ghost row_groups = Seq::new(9, |table: int| tables[table].rows_by_row_group());
    let ghost customers = rows_with_columns(row_groups[0], customer_columns());
    let ghost dates = rows_with_columns(row_groups[2], date_columns());
    let ghost one = Value::Integer(1);
    let ghost year_dates = dates_in_years(dates, query[0], one);
    let ghost other_dates = dates_of_other_years(dates, query[0], one);
    let ghost store_rows = rows_with_columns(row_groups[1], store_sale_columns());
    let ghost catalog_rows = rows_with_columns(row_groups[4], catalog_sale_columns());
    let ghost web_rows = rows_with_columns(row_groups[7], web_sale_columns());
    let ghost sales = seq![
        sales_in_years(store_rows, year_dates),
        sales_in_years(catalog_rows, year_dates),
        sales_in_years(web_rows, year_dates),
    ];
    let ghost other_sales = seq![
        sales_in_years(store_rows, other_dates),
        sales_in_years(catalog_rows, other_dates),
        sales_in_years(web_rows, other_dates),
    ];
    let ghost years = year_values(query[0], one);
    proof {
        accepted_constants_are_plan_constants(query);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(7, tables[7].column_types()));
        assert(pick_columns(tables[0].column_types(), customer_columns()) =~= customer_types());
        assert(pick_columns(tables[1].column_types(), store_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[4].column_types(), catalog_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[7].column_types(), web_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[2].column_types(), date_columns()) =~= date_types());
        let is_date = |row: Row| is_date_row(row);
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
        assert(has_rows_of(row_groups[0], customer_columns(), is_wide));
        scanned_rows_are_read_rows(row_groups[2], date_columns(), is_date);
        scanned_rows_are_read_rows(row_groups[0], customer_columns(), is_wide);
        assert(are_date_rows(dates));
        read_sales_are_sale_rows(&*tables[1], store_sale_columns());
        read_sales_are_sale_rows(&*tables[4], catalog_sale_columns());
        read_sales_are_sale_rows(&*tables[7], web_sale_columns());
    }
    let values = PlanValues::read(constants);
    let row_count = constants.read_column::<i64>(58).read(0).unwrap();
    let offset = constants.read_column::<i64>(59).read(0).unwrap();
    assert(query[58] == Value::Integer(row_count as int));
    assert(query[59] == Value::Integer(offset as int));
    let (row_count, offset) = (row_count as usize, offset as usize);
    let year_pair = find_years(values.first_year, 1);

    let columns = vec![0, 1, 8, 9, 10, 14, 15, 16];
    assert(columns@ =~= customer_columns());
    let customer_batches = scan_table(dispatcher, &tables[0], columns);
    let columns = vec![3, 0, 17, 16, 14, 15];
    assert(columns@ =~= store_sale_columns());
    let store_chunks = send_sales_of_kind(
        dispatcher,
        &tables[1],
        columns,
        &tables[2],
        year_pair,
        0,
        values.divisors.0,
        Ghost(query[0]),
    );
    let columns = vec![3, 0, 25, 24, 22, 23];
    assert(columns@ =~= catalog_sale_columns());
    let catalog_chunks = send_sales_of_kind(
        dispatcher,
        &tables[4],
        columns,
        &tables[2],
        year_pair,
        1,
        values.divisors.1,
        Ghost(query[0]),
    );
    let columns = vec![4, 0, 25, 24, 22, 23];
    assert(columns@ =~= web_sale_columns());
    let web_chunks = send_sales_of_kind(
        dispatcher,
        &tables[7],
        columns,
        &tables[2],
        year_pair,
        2,
        values.divisors.2,
        Ghost(query[0]),
    );

    let worker_count = dispatcher.worker_count();
    let ghost pick_definitions = picking(customers, query, worker_count as nat);
    let ghost pick_definitions_after = |all: Seq<RecordBatch>| pick_definitions;
    let mut pickers = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            values.is_right(query),
            are_plan_constants(query),
            pickers.len() == worker,
            forall|all_customers: AllSent<RecordBatch>, w: int|
                are_customers_of(all_customers@, customers) && 0 <= w
                    < pickers.len() ==> #[trigger] creates_after(
                    pickers[w],
                    all_customers,
                    picks_customers(customers, query, w, worker_count as int),
                ),
    {
        pickers.push(
            pick_customers_of_worker(
                values,
                worker,
                worker_count,
                Ghost(customers),
                Ghost(query),
            ),
        );
    }

    let ghost chunk_chains = seq![store_chunks, catalog_chunks, web_chunks];
    let ghost sale_rows = seq![store_rows, catalog_rows, web_rows];
    let ghost divisors = seq![
        Value::Float(values.divisors.0),
        Value::Float(values.divisors.1),
        Value::Float(values.divisors.2),
    ];
    proof {
        assert forall|kind: int| 0 <= kind < 3 implies sends_sales_of_kind(
            #[trigger] chunk_chains[kind],
            sale_rows[kind],
            dates,
            query[0],
            divisors[kind],
            kind,
        ) && chunk_chains[kind].worker_count() == worker_count by {
            assert(kind == 0 || kind == 1 || kind == 2);
        }
    }
    let other_chunks = [catalog_chunks, web_chunks];
    let chunks = store_chunks.union_all(other_chunks).boxed();
    let pick_channels = return_to_worker_mpsc(chunks.dispatcher().worker_count());
    let ghost is_known_chunk = |chunk: SalesChunk|
        chunk.is_right(worker_count as int) && chunk.kind < 3;
    proof {
        assert(chains_of(chunk_chains[0], other_chunks) =~= chunk_chains);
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
                0 <= c < by_kind.len() && 0 <= v < by_kind[c].len() && 0 <= j
                    < by_kind[c][v].len() implies is_known_chunk(#[trigger] by_kind[c][v][j]) by {
                assert(chunk_chains[c].can_send(by_kind[c], is_finished));
                assert(sends_sales_of_kind(
                    chunk_chains[c],
                    sale_rows[c],
                    dates,
                    query[0],
                    divisors[c],
                    c,
                ));
                assert(are_chunks_of_kind(by_kind[c], c, worker_count as int));
                assert(is_chunk_of(by_kind[c][v][j], c, worker_count as int));
            }
            items_of_chains_are_alike(sent, by_kind, is_known_chunk);
        }
        assert forall|all_customers: AllSent<RecordBatch>, w: int|
            can_be_all_sent(customer_batches, all_customers@) && 0 <= w
                < pickers.len() implies #[trigger] creates_after(
            pickers[w],
            all_customers,
            pick_definitions_after(all_customers@)[w],
        ) by {
            all_customers_are_sent(customer_batches, all_customers@, customers);
            assert(pick_definitions[w] == picks_customers(
                customers,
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
            #[trigger] can_be_all_sent(customer_batches, all) && sent.len() == worker_count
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
        customer_batches,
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
                            &&& #[trigger] can_be_all_sent(customer_batches, all)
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
                    &&& #[trigger] can_be_all_sent(customer_batches, all)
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
            assert forall|kind: int| 0 <= kind < 3 implies are_chunks_of_kind(
                #[trigger] by_kind[kind],
                kind,
                worker_count as int,
            ) && rows_of_items(by_kind[kind].flatten_alt(), rows_in_chunk(years))
                == values_in_years(sale_rows[kind], year_dates, divisors[kind]).filter(
                is_for_a_customer(),
            ) by {
                assert(chunk_chains[kind].can_send(by_kind[kind], true));
                assert(sends_sales_of_kind(
                    chunk_chains[kind],
                    sale_rows[kind],
                    dates,
                    query[0],
                    divisors[kind],
                    kind,
                ));
            }
            if constants_fit(query) {
                assert(years =~= plan_years(query));
                assert forall|kind: int| 0 <= kind < 3 implies rows_of_items(
                    (#[trigger] by_kind[kind]).flatten_alt(),
                    rows_in_chunk(plan_years(query)),
                ) == value_rows(sales[kind], divisor_of(query, kind)).filter(
                    is_for_a_customer(),
                ) by {
                    assert(kind == 0 || kind == 1 || kind == 2);
                    assert(divisors[kind] == divisor_of(query, kind));
                    assert(sales[kind] == sales_in_years(sale_rows[kind], year_dates));
                }
                chunks_of_three_kinds_are_all_sales(sales, query, chunks_sent, by_kind);
                sales_of_two_years_are_sales(store_rows, dates, query[0]);
                sales_of_two_years_are_sales(catalog_rows, dates, query[0]);
                sales_of_two_years_are_sales(web_rows, dates, query[0]);
                sales_of_other_years_are_other_sales(store_rows, dates, query[0]);
                sales_of_other_years_are_other_sales(catalog_rows, dates, query[0]);
                sales_of_other_years_are_other_sales(web_rows, dates, query[0]);
            }
            let inputs = workers_pick_the_growing_customers(
                customers,
                sales,
                other_sales,
                query,
                chunks_sent,
                received,
                taken,
            );
            let totals = find_totals(inputs);
            sales_are_in_the_years_or_not(store_rows, dates, query[0], one);
            sales_are_in_the_years_or_not(catalog_rows, dates, query[0], one);
            sales_are_in_the_years_or_not(web_rows, dates, query[0], one);
            assert(row_groups[3] == row_groups[0] && row_groups[6] == row_groups[0]);
            assert(row_groups[5] == row_groups[2] && row_groups[8] == row_groups[2]);
            assert forall|kind: int| 0 <= kind < 3 implies customer_sales_of_tables(
                row_groups,
                kind,
            ) == customer_sales(
                customers,
                sales[kind].add(other_sales[kind]),
            ) by {
                assert(kind == 0 || kind == 1 || kind == 2);
                assert(customers_of_tables(row_groups, kind) == customers);
                assert(sales_of_tables(row_groups, kind) == sales_in_years(sale_rows[kind], dates));
            }
            let picked_rows = rows_of_workers(taken);
            first_rows_are_first_customers(
                picked_rows,
                query,
                row_count as int,
                offset as int,
                output,
            );
            plan_returns_the_growing_customers(
                row_groups,
                rows_of_tables(tables@),
                query,
                functions@,
                totals,
                output,
            );
        }
    }
    answer.into_spec()
}

} // verus!
