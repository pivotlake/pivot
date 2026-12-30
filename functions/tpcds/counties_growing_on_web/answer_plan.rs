//! The chain that runs in place of the plan. Once all dates are read, every worker reads the
//! sales of both kinds in the row groups that can have a date of the quarters whose sums the
//! plan reads, and sends those of these quarters to the worker that has their address. Once all
//! addresses are read, each worker adds up the sales that it gets by the county of the address
//! and the quarter, and sends its sums to one worker. That worker adds up the sums of each
//! county, and sends the ratios of the counties that the plan returns. A sort puts them in the
//! order of their names. The plan reads the addresses and the dates once for each kind of sale;
//! each is one table, and the addresses are read once here.

mod address_counties;
mod chain_facts;
mod conditions;
mod county_groups;
mod county_joins;
mod county_names;
mod county_sums;
mod county_tail;
mod date_bounds;
mod growth_values;
mod keyed_rows;
mod merge_counties;
mod plan_shape;
mod plan_values;
mod quarter_lookup;
mod row_facts;
mod sale_rows;
mod sales_chunks;
mod scan_sales;
mod scanned_rows;
mod send_sales;
mod sent_sales;
mod sum_counties;
mod summed_sales;
mod worker_keys;

use crate::answer_plan::address_counties::{address_types, are_addresses_of};
use crate::answer_plan::chain_facts::items_of_two_chains_are_alike;
use crate::answer_plan::date_bounds::{DateBounds, is_at_least_all, is_at_most_all};
use crate::answer_plan::merge_counties::{
    MergeCountiesFactory, merge_counties_is_proved, merges_counties, ratio_types,
};
use crate::answer_plan::plan_shape::{
    address_columns, by_county, counties_of_tables, date_columns,
    plan_returns_the_growing_counties, sorted_rows_are_an_answer, store_sale_columns,
    web_sale_columns,
};
use crate::answer_plan::plan_values::PlanValues;
use crate::answer_plan::quarter_lookup::are_dates_of;
use crate::answer_plan::sale_rows::{
    QuarterChoice, are_date_rows, are_sale_rows, date_types, is_date_row, is_sale_row, sale_types,
    sales_on_other_dates_do_not_matter,
};
use crate::answer_plan::sales_chunks::SalesChunk;
use crate::answer_plan::scan_sales::{sale_positions, scan_sales_on_dates};
use crate::answer_plan::scanned_rows::{has_rows_of, scanned_rows_are_read_rows};
use crate::answer_plan::send_sales::{SendSales, send_sales_is_proved, sends_sales};
use crate::answer_plan::sent_sales::{
    are_chunks_of_kind, is_chunk_of, sending, sent_chunks_are_right, sent_chunks_are_the_sales,
};
use crate::answer_plan::sum_counties::{
    CountyPart, SumCounties, sum_counties_is_proved, sums_counties,
};
use crate::answer_plan::summed_sales::{
    Sources, merged_batches_have_types, sent_parts_are_summed, summing,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, return_to_worker_mpsc, stealable_fifo,
};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::partial_results::received_rows_were_scanned;
use sql_semantics::examples::scan_table::{rows_with_columns, scan_table};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::row_bags::{fewer_items_have_fewer_rows, rows_of_items};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, one_worker_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker, is_merged_from,
};
use sql_semantics::pipeline::operator::{Taken, UnarySpec};
use sql_semantics::pipeline::slots::create_boundary_slot;
use sql_semantics::pipeline::sort::{can_be_sorted, sort_all, sort_key};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::value::{Row, Rows};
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
    choice: QuarterChoice,
    kind: usize,
    worker_count: usize,
    bounds: DateBounds,
    all_dates: Ghost<Rows>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> SendSales)
    requires
        worker_count > 0,
        bounds.are_of(choice.read_dates(all_dates@)),
    ensures
        forall|date_batches: AllSent<RecordBatch>|
            are_dates_of(date_batches@, all_dates@) ==> #[trigger] creates_after(
                create,
                date_batches,
                sends_sales(
                    choice.read_dates(all_dates@),
                    choice.quarters(),
                    kind as int,
                    worker_count as int,
                ),
            ),
{
    move |date_batches: AllSent<RecordBatch>| -> (operator: SendSales)
        requires
            worker_count > 0,
            are_dates_of(date_batches@, all_dates@),
            bounds.are_of(choice.read_dates(all_dates@)),
        ensures
            operator.invariant(),
            operator.definition() == sends_sales(
                choice.read_dates(all_dates@),
                choice.quarters(),
                kind as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<RecordBatch, SalesChunk>>::empty(),
        { SendSales::create(date_batches, choice, kind, worker_count, bounds, all_dates) }
}

/// Creates the operator that adds up the sales to the addresses of a worker, once all addresses
/// are there.
fn sum_counties_of_worker(
    store: QuarterChoice,
    web: QuarterChoice,
    worker: usize,
    worker_count: usize,
    addresses: Ghost<Rows>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> SumCounties)
    requires
        worker < worker_count,
    ensures
        forall|address_batches: AllSent<RecordBatch>|
            are_addresses_of(address_batches@, addresses@) ==> #[trigger] creates_after(
                create,
                address_batches,
                sums_counties(
                    addresses@,
                    store.quarters(),
                    web.quarters(),
                    worker as int,
                    worker_count as int,
                ),
            ),
{
    move |address_batches: AllSent<RecordBatch>| -> (operator: SumCounties)
        requires
            worker < worker_count,
            are_addresses_of(address_batches@, addresses@),
        ensures
            operator.invariant(),
            operator.definition() == sums_counties(
                addresses@,
                store.quarters(),
                web.quarters(),
                worker as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<SalesChunk, CountyPart>>::empty(),
        { SumCounties::create(address_batches, store, web, worker, worker_count, addresses) }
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

/// Everything that the scan of the addresses sent is all addresses.
proof fn all_addresses_are_sent(
    scan: BoxedChain<RecordBatch>,
    address_batches: Seq<RecordBatch>,
    addresses: Rows,
)
    requires
        can_be_all_sent(scan, address_batches),
        sends_types(scan, address_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            scan.can_send(sent, true) ==> rows_of_items(sent.flatten_alt(), rows_in())
                == addresses,
    ensures
        are_addresses_of(address_batches, addresses),
{
    let sent = choose|sent: Seq<Seq<RecordBatch>>|
        {
            &&& sent.len() == scan.worker_count()
            &&& #[trigger] scan.can_send(sent, true)
            &&& address_batches.to_multiset() == sent.flatten_alt().to_multiset()
        };
    let all = sent.flatten_alt();
    assert(have_types(sent, address_types()));
    assert forall|b: int| 0 <= b < address_batches.len() implies (
    #[trigger] address_batches[b]).column_types() == address_types() by {
        let batch = address_batches[b];
        assert(address_batches.to_multiset().contains(batch));
        assert(all.to_multiset().contains(batch));
        each_item_is_in_a_list(sent, all.index_of(batch));
    }
    fewer_items_have_fewer_rows(address_batches, all, rows_in());
    fewer_items_have_fewer_rows(all, address_batches, rows_in());
    assert(rows_of_items(address_batches, rows_in()) =~= rows_of_items(all, rows_in()));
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
    let ghost addresses = rows_with_columns(row_groups[0], address_columns());
    let ghost store_sale_rows = rows_with_columns(row_groups[1], store_sale_columns());
    let ghost web_sale_rows = rows_with_columns(row_groups[4], web_sale_columns());
    let ghost dates = rows_with_columns(row_groups[2], date_columns());
    let values = PlanValues::read(constants);
    let ghost store_read_dates = values.store.read_dates(dates);
    let ghost web_read_dates = values.web.read_dates(dates);
    let ghost store_quarters = values.store.quarters();
    let ghost web_quarters = values.web.quarters();
    let ghost sources = Sources { addresses, store_sales: store_sale_rows, web_sales: web_sale_rows, dates, values };
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(pick_columns(tables[0].column_types(), address_columns()) =~= address_types());
        assert(pick_columns(tables[1].column_types(), store_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[4].column_types(), web_sale_columns()) =~= sale_types());
        assert(pick_columns(tables[2].column_types(), date_columns()) =~= date_types());
        assert(pick_columns(tables[5].column_types(), date_columns()) =~= date_types());
        let is_date = |row: Row| is_date_row(row);
        let is_sale = |row: Row| is_sale_row(row);
        assert(has_rows_of(row_groups[2], date_columns(), is_date)) by {
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups[2].len() && 0 <= i
                    < row_groups[2][row_group].len() implies is_date(
                pick_columns(#[trigger] row_groups[2][row_group][i], date_columns()),
            ) by {
                assert(accepts_row(2, tables[2].rows_by_row_group()[row_group][i]));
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
        scanned_rows_are_read_rows(row_groups[2], date_columns(), is_date);
        scanned_rows_are_read_rows(row_groups[1], store_sale_columns(), is_sale);
        scanned_rows_are_read_rows(row_groups[4], web_sale_columns(), is_sale);
        assert(are_date_rows(dates));
        assert(are_sale_rows(store_sale_rows));
        assert(are_sale_rows(web_sale_rows));
        assert(row_groups[3] == row_groups[0]);
        assert(row_groups[5] == row_groups[2]);
        values.store.read_dates_are_known(dates);
        values.web.read_dates_are_known(dates);
    }

    let columns = vec![0, 7];
    assert(columns@ =~= address_columns());
    let address_batches = scan_table(dispatcher, &tables[0], columns);
    let columns = vec![0, 10, 6];
    assert(columns@ =~= date_columns());
    let store_date_batches = scan_table(dispatcher, &tables[2], columns);
    let columns = vec![0, 10, 6];
    assert(columns@ =~= date_columns());
    let web_date_batches = scan_table(dispatcher, &tables[5], columns);
    let store_bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(store_read_dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(store_read_dates))),
    };
    let web_bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(web_read_dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(web_read_dates))),
    };
    assert(sale_positions(6, 15) =~= store_sale_columns());
    assert(sale_positions(7, 23) =~= web_sale_columns());
    let store_sale_batches = scan_sales_on_dates(
        dispatcher,
        &tables[1],
        6,
        15,
        &store_bounds,
        Ghost(store_read_dates),
    );
    let web_sale_batches = scan_sales_on_dates(
        dispatcher,
        &tables[4],
        7,
        23,
        &web_bounds,
        Ghost(web_read_dates),
    );

    let worker_count = dispatcher.worker_count();
    let ghost store_definitions = sending(store_read_dates, store_quarters, 0, worker_count as nat);
    let ghost web_definitions = sending(web_read_dates, web_quarters, 1, worker_count as nat);
    let ghost sum_definitions = summing(addresses, store_quarters, web_quarters, worker_count as nat);
    let ghost store_definitions_after = |all: Seq<RecordBatch>| store_definitions;
    let ghost web_definitions_after = |all: Seq<RecordBatch>| web_definitions;
    let ghost sum_definitions_after = |all: Seq<RecordBatch>| sum_definitions;
    let mut store_senders = Vec::new();
    let mut web_senders = Vec::new();
    let mut summers = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            store_bounds.are_of(values.store.read_dates(dates)),
            web_bounds.are_of(values.web.read_dates(dates)),
            store_senders.len() == worker,
            web_senders.len() == worker,
            summers.len() == worker,
            forall|all_dates: AllSent<RecordBatch>, w: int|
                are_dates_of(all_dates@, dates) && 0 <= w < store_senders.len()
                    ==> #[trigger] creates_after(
                    store_senders[w],
                    all_dates,
                    sends_sales(
                        values.store.read_dates(dates),
                        values.store.quarters(),
                        0,
                        worker_count as int,
                    ),
                ),
            forall|all_dates: AllSent<RecordBatch>, w: int|
                are_dates_of(all_dates@, dates) && 0 <= w < web_senders.len()
                    ==> #[trigger] creates_after(
                    web_senders[w],
                    all_dates,
                    sends_sales(
                        values.web.read_dates(dates),
                        values.web.quarters(),
                        1,
                        worker_count as int,
                    ),
                ),
            forall|all_addresses: AllSent<RecordBatch>, w: int|
                are_addresses_of(all_addresses@, addresses) && 0 <= w < summers.len()
                    ==> #[trigger] creates_after(
                    summers[w],
                    all_addresses,
                    sums_counties(
                        addresses,
                        values.store.quarters(),
                        values.web.quarters(),
                        w,
                        worker_count as int,
                    ),
                ),
    {
        store_senders.push(
            send_sales_with_dates(
                values.store,
                0,
                worker_count,
                store_bounds.share(),
                Ghost(dates),
            ),
        );
        web_senders.push(
            send_sales_with_dates(values.web, 1, worker_count, web_bounds.share(), Ghost(dates)),
        );
        summers.push(
            sum_counties_of_worker(
                values.store,
                values.web,
                worker,
                worker_count,
                Ghost(addresses),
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
            all_dates_are_sent(store_date_batches, all_dates@, dates);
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
            all_dates_are_sent(web_date_batches, all_dates@, dates);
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
                    store_read_dates,
                    store_quarters,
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
                sent_chunks_are_right(web_read_dates, web_quarters, 1, received, sent, is_finished);
            }
        }
    }

    let ghost chunk_chains = seq![store_chunks, web_chunks];
    let other_chunks = [web_chunks];
    let chunks = store_chunks.union_all(other_chunks).boxed();
    let sum_channels = return_to_worker_mpsc(chunks.dispatcher().worker_count());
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
        assert forall|all_addresses: AllSent<RecordBatch>, w: int|
            can_be_all_sent(address_batches, all_addresses@) && 0 <= w
                < summers.len() implies #[trigger] creates_after(
            summers[w],
            all_addresses,
            sum_definitions_after(all_addresses@)[w],
        ) by {
            all_addresses_are_sent(address_batches, all_addresses@, addresses);
            assert(sum_definitions[w] == sums_counties(
                addresses,
                store_quarters,
                web_quarters,
                w,
                worker_count as int,
            ));
        }
        assert forall|sent: Seq<Seq<SalesChunk>>, w: int, i: int|
            sent.len() == worker_count && chunks.can_send(sent, false) && 0 <= w < sent.len() && 0
                <= i < sent[w].len() implies sum_channels.can_carry(#[trigger] sent[w][i]) by {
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
            #[trigger] can_be_all_sent(address_batches, all) && sent.len() == worker_count
                && chunks.can_send(sent, false) && #[trigger] sum_channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        sum_definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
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
        sum_counties_is_proved();
    }
    let parts = chain_after(
        chunks,
        address_batches,
        sum_channels,
        summers,
        Ghost(sum_definitions_after),
    );
    let merge_worker = dispatcher.next_worker();
    proof {
        assert forall|sent: Seq<Seq<CountyPart>>, is_finished: bool, w: int, i: int|
            #![trigger parts.can_send(sent, is_finished), sent[w][i]]
            parts.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies sent[w][i].is_summed() by {
            if is_before_start(sent, is_finished) {
                a_list_is_part_of_all(sent, w, i);
            } else {
                let (all, chunks_sent, received) = choose|
                    all: Seq<RecordBatch>,
                    chunks_sent: Seq<Seq<SalesChunk>>,
                    received: Seq<Seq<SalesChunk>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(address_batches, all)
                        &&& chunks_sent.len() == worker_count
                        &&& #[trigger] chunks.can_send(chunks_sent, is_finished)
                        &&& #[trigger] sum_channels.can_deliver(chunks_sent, received, is_finished)
                        &&& operators_can_send(
                            sum_definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                sent_parts_are_summed(
                    addresses,
                    store_quarters,
                    web_quarters,
                    received,
                    sent,
                    is_finished,
                );
            }
        }
        assert forall|
            sent: Seq<Seq<CountyPart>>,
            received: Seq<CountyPart>,
            lists: Seq<int>,
            i: int,
        |
            {
                &&& sent.len() == parts.worker_count()
                &&& parts.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, lists, false)
                &&& 0 <= i < received.len()
            } implies (merges_counties(query).accepts)(received.take(i), #[trigger] received[i]) by {
            merged_items_are_those_of_all_lists(received, sent, lists, false);
            let part = received[i];
            assert(received.to_multiset().contains(part));
            let all = sent.flatten_alt();
            assert(all.to_multiset().contains(part));
            each_item_is_in_a_list(sent, all.index_of(part));
            let (v, j) = choose|v: int, j: int|
                0 <= v < sent.len() && 0 <= j < sent[v].len() && #[trigger] sent[v][j] == part;
            assert(sent[v][j].is_summed());
        }
        merge_counties_is_proved();
    }
    let merged = parts.chain_on_single_worker(
        merge_worker,
        MergeCountiesFactory { values, constants: Ghost(query) },
    );
    let ratios = RecordBatchOperatorSpec::from_spec(merged);
    let order_by = vec![OrderBy::new(0, false, false)];
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            ratios.can_send(sent, is_finished) implies have_types(sent, ratio_types()) by {
            let summed = choose|summed: Seq<Seq<CountyPart>>|
                {
                    &&& #[trigger] parts.can_send(summed, is_finished)
                    &&& one_worker_can_send(
                        merges_counties(query),
                        merge_worker as int,
                        summed,
                        sent,
                        is_finished,
                    )
                };
            merged_batches_have_types(query, merge_worker as int, summed, sent, is_finished);
        }
        assert(sends_types(ratios, ratio_types()));
        assert(can_be_sorted(ratio_types(), order_by@));
        assert(!ratio_types().contains(Type::Variant));
        assert(order_by@.map_values(|column: OrderBy| sort_key(column)) =~= by_county());
    }
    let answer = ratios.order_by(order_by);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let (taken, output, sent_rows) = choose|
                taken: Seq<Seq<RecordBatch>>,
                output: Seq<Row>,
                sent_rows: Seq<Row>,
            |
                {
                    &&& taken.len() == ratios.worker_count()
                    &&& #[trigger] ratios.can_send(taken, true)
                    &&& sort_all(taken, order_by@)(output)
                    &&& #[trigger] sent_rows.is_prefix_of(output)
                    &&& sent_rows == output
                    &&& #[trigger] arrive_in_order(sent, sent_rows)
                };
            assert(merged.can_send(taken, true));
            let summed = choose|summed: Seq<Seq<CountyPart>>|
                {
                    &&& #[trigger] parts.can_send(summed, true)
                    &&& one_worker_can_send(
                        merges_counties(query),
                        merge_worker as int,
                        summed,
                        taken,
                        true,
                    )
                };
            let (all, chunks_sent, received) = choose|
                all: Seq<RecordBatch>,
                chunks_sent: Seq<Seq<SalesChunk>>,
                received: Seq<Seq<SalesChunk>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(address_batches, all)
                    &&& chunks_sent.len() == worker_count
                    &&& #[trigger] chunks.can_send(chunks_sent, true)
                    &&& #[trigger] sum_channels.can_deliver(chunks_sent, received, true)
                    &&& operators_can_send(sum_definitions_after(all), received, summed, true)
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
                store_read_dates,
                store_quarters,
                0,
                store_scanned,
                store_received,
                by_kind[0],
            );
            sent_chunks_are_the_sales(
                web_read_dates,
                web_quarters,
                1,
                web_scanned,
                web_received,
                by_kind[1],
            );
            sales_on_other_dates_do_not_matter(
                rows_of_items(store_scanned.flatten_alt(), rows_in()),
                store_sale_rows,
                store_read_dates,
            );
            sales_on_other_dates_do_not_matter(
                rows_of_items(web_scanned.flatten_alt(), rows_in()),
                web_sale_rows,
                web_read_dates,
            );
            sources.merged_rows_are_the_growing_counties(
                query,
                chunks_sent,
                by_kind,
                received,
                summed,
                merge_worker as int,
                taken,
            );
            plan_returns_the_growing_counties(
                row_groups,
                rows_of_tables(tables@),
                query,
                functions@,
            );
            let counties = counties_of_tables(row_groups, query);
            assert(rows_of_workers(taken) == counties);
            sorted_rows_are_an_answer(counties, sent, output);
        }
    }
    answer.into_spec()
}

} // verus!
