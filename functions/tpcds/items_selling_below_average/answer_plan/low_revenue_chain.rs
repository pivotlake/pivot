//! The chain for the part of the plan that finds the low revenues. The plan reads the sales and
//! the dates twice: the revenues of the sales of the one scan are compared with the averages of
//! the sales of the other. For each scan, the dates are read first, and then every worker sends
//! the sales it gets that are on a date in the months and have a store to the worker of that
//! store. That worker sums up the sales of both scans for each of its stores and items, and
//! sends the low revenues at the end.

use super::chain_facts::{
    find_item_in_lists, items_of_two_chains_are_alike, rows_of_two_chains_of_items,
};
use super::kit_rows::sends_exactly;
use super::month_lookup::{
    DateBounds, are_dates_of, are_months_of, find_months, is_at_least_all, is_at_most_all,
};
use super::pick_low_revenues::{
    PickLowRevenuesFactory, low_revenue_types, pick_low_revenues_is_proved, picks_low_revenues,
};
use super::plan_parts::{
    date_columns, dates_in_months, first_column, in_months, low_revenues_of,
    low_revenues_of_plan, sale_columns, sold_in_months,
};
use super::price_chunks::{PriceChunk, rows_in_chunk, rows_of_kind};
use super::revenue_parts::{
    are_of_class, has_store, low_revenues_of_parts, sales_without_a_store_do_not_matter,
};
use super::scan_sales::{accepts_all, sale_positions, scan_sales_on_dates};
use super::send_prices::{SendPrices, send_prices_is_proved, sends_prices};
use super::sold_rows::{
    are_date_keys, are_sale_rows, are_sold_rows, date_types, is_key, is_on_one_of, is_sale_row,
    sale_types, sales_on_other_dates_do_not_matter, sold_rows_have_keys,
};
use super::stored_sales::{stored_sales, stored_sales_in, stored_sales_of_batches_add_up};
use crate::{
    accepts_constant_types, accepts_constants, accepts_row, accepts_table_types, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, return_to_worker_mpsc, stealable_fifo};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scan_table, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, all_items_arrive, each_item_is_in_a_list, received_batches_have_types,
    received_items_are_for_the_worker, rows_in, rows_of_workers_are_rows_of_items,
};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, find_item_with_row, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, definitions_of, have_types, operator_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec, all_rows, builds};
use sql_semantics::pipeline::slots::create_boundary_slot;
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::query::{rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::operator::{evaluate_each, filter, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    an_array_has_its_items,
};

/// The columns that are read of a date: its key and its month.
spec fn date_positions() -> Seq<usize> {
    seq![0, 3]
}

/// What the operator of each worker does that sends the sales on.
spec fn splitting(dates: Rows, is_for_averages: bool, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, PriceChunk>,
> {
    Seq::new(worker_count, |w: int| sends_prices(dates, is_for_averages, worker_count as int))
}

/// What the operator of each worker does that picks the low revenues.
spec fn picking(factor: Value, worker_count: nat) -> Seq<
    OperatorDefinition<PriceChunk, RecordBatch>,
> {
    Seq::new(worker_count, |w: int| picks_low_revenues(factor, worker_count as int))
}

/// The worker that sums up the sales of a store.
spec fn worker_of_store(worker_count: int) -> spec_fn(Value) -> int {
    |store: Value| store->Integer_0 % worker_count
}

/// Whether the workers can have sent these chunks of the sales `stored` of one scan.
spec fn are_chunks_of(
    sent: Seq<Seq<PriceChunk>>,
    stored: Rows,
    is_for_averages: bool,
    worker_count: int,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(
            worker_count,
        ) && sent[w][i].is_for_averages == is_for_averages
    &&& is_finished ==> rows_of_items(sent.flatten_alt(), rows_in_chunk()) == stored
}

/// Whether the workers can have sent these chunks of the sales of both scans.
spec fn are_chunks_of_both(
    sent: Seq<Seq<PriceChunk>>,
    compared: Rows,
    averaged: Rows,
    worker_count: int,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(
            worker_count,
        )
    &&& is_finished ==> {
        &&& rows_of_items(sent.flatten_alt(), rows_of_kind(false)) == compared
        &&& rows_of_items(sent.flatten_alt(), rows_of_kind(true)) == averaged
    }
}

/// What the plan joins is what is read of the two tables, and the sales that have a store are
/// those that are sent on.
proof fn stored_sales_are_those_of_the_plan(
    number: int,
    sales_table: Seq<Seq<Row>>,
    date_table: Seq<Seq<Row>>,
    first_month: Value,
    months_after: Value,
)
    requires
        number == 2 || number == 4,
        accepts_all(number, sales_table),
        accepts_all(number + 1, date_table),
    ensures
        ({
            let all_sales = rows_with_columns(sales_table, sale_positions());
            let dates = dates_in_months(
                rows_with_columns(date_table, date_positions()),
                first_month,
                months_after,
            );
            let sold = sold_in_months(
                table_rows(sales_table),
                table_rows(date_table),
                first_month,
                months_after,
            );
            &&& are_sale_rows(all_sales)
            &&& are_date_keys(dates)
            &&& are_sold_rows(sold)
            &&& stored_sales(all_sales, dates) == sold.filter(has_store())
        }),
{
    let all_sales = rows_with_columns(sales_table, sale_positions());
    let all_dates = rows_with_columns(date_table, date_positions());
    let dates = dates_in_months(all_dates, first_month, months_after);
    let in_the_months = filter(all_dates, in_months(first_month, months_after));
    a_scan_is_a_projection(sales_table, sale_positions());
    a_scan_is_a_projection(date_table, date_positions());
    assert(read_columns(sale_positions()) =~= sale_columns());
    assert(read_columns(date_positions()) =~= date_columns());
    assert forall|sale: Row| #[trigger] all_sales.count(sale) > 0 implies is_sale_row(sale) by {
        scanned_rows_are_from_the_table(sales_table, sale_positions(), sale);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < sales_table.len() && 0 <= i < sales_table[row_group].len() && sale
                == pick_columns(#[trigger] sales_table[row_group][i], sale_positions());
        assert(accepts_row(number, sales_table[row_group][i]));
    }
    assert forall|date: Row| #[trigger] dates.count(date) > 0 implies date.len() == 1 && is_key(
        date[0],
    ) by {
        projected_row_has_a_source(in_the_months, first_column(), date);
        let source = choose|source: Row| #[trigger]
            in_the_months.count(source) > 0 && evaluate_each(first_column(), source) == date;
        scanned_rows_are_from_the_table(date_table, date_positions(), source);
        let (row_group, i) = choose|row_group: int, i: int|
            0 <= row_group < date_table.len() && 0 <= i < date_table[row_group].len() && source
                == pick_columns(#[trigger] date_table[row_group][i], date_positions());
        assert(accepts_row(number + 1, date_table[row_group][i]));
        assert(date[0] == source[0]);
    }
    sold_rows_have_keys(all_sales, dates);
}

/// Scans the table of dates.
fn scan_dates(dispatcher: &DataFlowDispatcher, table: &Arc<ParquetTable>, number: Ghost<int>) -> (dates:
    BoxedChain<RecordBatch>)
    requires
        number@ == 3 || number@ == 5,
        accepts_table_types(number@, table.column_types()),
    ensures
        dates.worker_count() == worker_count(*dispatcher),
        forall|batches: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(dates, batches) ==> are_dates_of(
                batches,
                rows_with_columns(table.rows_by_row_group(), date_positions()),
            ),
{
    let ghost all = rows_with_columns(table.rows_by_row_group(), date_positions());
    let columns = vec![0, 3];
    assert(columns@ =~= date_positions());
    assert(pick_columns(table.column_types(), date_positions()) =~= date_types());
    let dates = scan_table(dispatcher, table, columns);
    proof {
        assert forall|batches: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(dates, batches) implies are_dates_of(batches, all) by {
            let sent = choose|sent: Seq<Seq<RecordBatch>>|
                {
                    &&& sent.len() == dates.worker_count()
                    &&& #[trigger] dates.can_send(sent, true)
                    &&& batches.to_multiset() == sent.flatten_alt().to_multiset()
                };
            fewer_items_have_fewer_rows(batches, sent.flatten_alt(), rows_in());
            fewer_items_have_fewer_rows(sent.flatten_alt(), batches, rows_in());
            assert(rows_of_items(batches, rows_in()) =~= all);
            assert(have_types(sent, date_types()));
            assert forall|b: int| 0 <= b < batches.len() implies (#[trigger] batches[b]).column_types()
                == date_types() by {
                let batch = batches[b];
                let all_sent = sent.flatten_alt();
                assert(batches.to_multiset().contains(batch));
                assert(all_sent.to_multiset().contains(batch));
                each_item_is_in_a_list(sent, all_sent.index_of(batch));
            }
        }
    }
    dates
}

/// Creates the operator that sends the sales on, once the dates are there.
fn send_prices_with_dates(
    months: Option<(i32, i32)>,
    is_for_averages: bool,
    worker_count: usize,
    bounds: DateBounds,
    all_dates: Ghost<Rows>,
    first_month: Ghost<Value>,
    months_after: Ghost<Value>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> SendPrices)
    requires
        worker_count > 0,
        are_months_of(months, first_month@, months_after@),
        bounds.are_of(dates_in_months(all_dates@, first_month@, months_after@)),
    ensures
        forall|batches: AllSent<RecordBatch>|
            are_dates_of(batches@, all_dates@) ==> #[trigger] creates_after(
                create,
                batches,
                sends_prices(
                    dates_in_months(all_dates@, first_month@, months_after@),
                    is_for_averages,
                    worker_count as int,
                ),
            ),
{
    let ghost dates = dates_in_months(all_dates@, first_month@, months_after@);
    move |batches: AllSent<RecordBatch>| -> (operator: SendPrices)
        requires
            worker_count > 0,
            are_dates_of(batches@, all_dates@),
            are_months_of(months, first_month@, months_after@),
            bounds.are_of(dates),
            dates == dates_in_months(all_dates@, first_month@, months_after@),
        ensures
            operator.invariant(),
            operator.definition() == sends_prices(dates, is_for_averages, worker_count as int),
            operator.history() == Seq::<Taken<RecordBatch, PriceChunk>>::empty(),
        {
            SendPrices::create(
                batches,
                months,
                is_for_averages,
                worker_count,
                bounds,
                all_dates,
                first_month,
                months_after,
            )
        }
}

/// All chunks that are sent are right, and of the scan.
proof fn sent_chunks_are_right(
    dates: Rows,
    is_for_averages: bool,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PriceChunk>>,
    is_finished: bool,
)
    requires
        operators_can_send(
            splitting(dates, is_for_averages, received.len()),
            received,
            sent,
            is_finished,
        ),
    ensures
        forall|w: int, i: int|
            0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(
                sent.len() as int,
            ) && sent[w][i].is_for_averages == is_for_averages,
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(sent.len() as int) && sent[w][i].is_for_averages
        == is_for_averages by {
        let definition = splitting(dates, is_for_averages, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The chunks that are sent in the end have the sales on the dates that have a store.
proof fn chunks_have_the_stored_sales(
    dates: Rows,
    is_for_averages: bool,
    all_sales: Rows,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<PriceChunk>>,
)
    requires
        are_sale_rows(all_sales),
        are_date_keys(dates),
        rows_of_items(scanned.flatten_alt(), rows_in()).subset_of(all_sales),
        all_sales.filter(is_on_one_of(dates)).subset_of(
            rows_of_items(scanned.flatten_alt(), rows_in()),
        ),
        arrives_at_any_worker(scanned, received, true),
        operators_can_send(splitting(dates, is_for_averages, received.len()), received, sent, true),
    ensures
        rows_of_items(sent.flatten_alt(), rows_in_chunk()) == stored_sales(all_sales, dates),
{
    let stored_in = stored_sales_in(dates);
    assert forall|w: int| 0 <= w < sent.len() implies rows_of_items(
        #[trigger] sent[w],
        rows_in_chunk(),
    ) == rows_of_items(received[w], stored_in) by {
        let definition = splitting(dates, is_for_averages, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], true));
    }
    same_rows_of_each(
        sent,
        |items: Seq<PriceChunk>| rows_of_items(items, rows_in_chunk()),
        received,
        |items: Seq<RecordBatch>| rows_of_items(items, stored_in),
    );
    rows_of_lists(sent, rows_in_chunk());
    rows_of_lists(received, stored_in);
    let (all, all_received) = (scanned.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, stored_in);
    fewer_items_have_fewer_rows(all_received, all, stored_in);
    assert(rows_of_items(all, stored_in) =~= rows_of_items(all_received, stored_in));
    stored_sales_of_batches_add_up(all, dates);
    sales_on_other_dates_do_not_matter(rows_of_items(all, rows_in()), all_sales, dates);
}

/// The chain that sends the sales of one scan that are on a date in the months and have a
/// store, in chunks for the workers of the stores.
fn send_price_chunks(
    dispatcher: &DataFlowDispatcher,
    sales_table: &Arc<ParquetTable>,
    date_table: &Arc<ParquetTable>,
    months: Option<(i32, i32)>,
    is_for_averages: bool,
    number: Ghost<int>,
    first_month: Ghost<Value>,
    months_after: Ghost<Value>,
) -> (chunks: BoxedChain<PriceChunk>)
    requires
        number@ == 2 || number@ == 4,
        accepts_table_types(number@, sales_table.column_types()),
        accepts_all(number@, sales_table.rows_by_row_group()),
        accepts_table_types(number@ + 1, date_table.column_types()),
        accepts_all(number@ + 1, date_table.rows_by_row_group()),
        are_months_of(months, first_month@, months_after@),
    ensures
        chunks.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<PriceChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) ==> are_chunks_of(
                sent,
                sold_in_months(
                    table_rows(sales_table.rows_by_row_group()),
                    table_rows(date_table.rows_by_row_group()),
                    first_month@,
                    months_after@,
                ).filter(has_store()),
                is_for_averages,
                worker_count(*dispatcher) as int,
                is_finished,
            ),
{
    let ghost all_dates = rows_with_columns(date_table.rows_by_row_group(), date_positions());
    let ghost dates = dates_in_months(all_dates, first_month@, months_after@);
    let ghost all_sales = rows_with_columns(sales_table.rows_by_row_group(), sale_positions());
    let ghost stored = sold_in_months(
        table_rows(sales_table.rows_by_row_group()),
        table_rows(date_table.rows_by_row_group()),
        first_month@,
        months_after@,
    ).filter(has_store());
    proof {
        stored_sales_are_those_of_the_plan(
            number@,
            sales_table.rows_by_row_group(),
            date_table.rows_by_row_group(),
            first_month@,
            months_after@,
        );
    }
    let date_batches = scan_dates(dispatcher, date_table, Ghost(number@ + 1));
    let bounds = DateBounds {
        first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(dates))),
        last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(dates))),
    };
    let sale_batches = scan_sales_on_dates(dispatcher, sales_table, &bounds, Ghost(dates), number);
    let worker_count = dispatcher.worker_count();
    let ghost definitions = splitting(dates, is_for_averages, worker_count as nat);
    let ghost definitions_after = |items: Seq<RecordBatch>| definitions;
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            are_months_of(months, first_month@, months_after@),
            bounds.are_of(dates),
            dates == dates_in_months(all_dates, first_month@, months_after@),
            create.len() == worker,
            forall|all: AllSent<RecordBatch>, w: int|
                are_dates_of(all@, all_dates) && 0 <= w < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all,
                    sends_prices(dates, is_for_averages, worker_count as int),
                ),
    {
        let worker_bounds = DateBounds { first: bounds.first.clone(), last: bounds.last.clone() };
        create.push(
            send_prices_with_dates(
                months,
                is_for_averages,
                worker_count,
                worker_bounds,
                Ghost(all_dates),
                first_month,
                months_after,
            ),
        );
    }
    let sale_channels = stealable_fifo(dispatcher.topology());
    proof {
        assert forall|all: AllSent<RecordBatch>, w: int|
            can_be_all_sent(date_batches, all@) && 0 <= w
                < create.len() implies #[trigger] creates_after(
            create[w],
            all,
            definitions_after(all@)[w],
        ) by {}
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
        send_prices_is_proved();
    }
    let chunks = chain_after(
        sale_batches,
        date_batches,
        sale_channels,
        create,
        Ghost(definitions_after),
    );
    proof {
        assert forall|sent: Seq<Seq<PriceChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) implies are_chunks_of(
            sent,
            stored,
            is_for_averages,
            worker_count as int,
            is_finished,
        ) by {
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).is_right(worker_count as int) && sent[w][i].is_for_averages
                    == is_for_averages by {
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
                        &&& operators_can_send(
                            definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                assert(splitting(dates, is_for_averages, received.len()) == definitions);
                sent_chunks_are_right(dates, is_for_averages, received, sent, is_finished);
                if is_finished {
                    assert(arrives_at_any_worker(scanned, received, true));
                    chunks_have_the_stored_sales(
                        dates,
                        is_for_averages,
                        all_sales,
                        scanned,
                        received,
                        sent,
                    );
                }
            }
        }
    }
    chunks
}

/// The sales of chunks of one scan are those of that scan, and there are none of the other.
proof fn rows_of_one_kind(chunks: Seq<PriceChunk>, is_for_averages: bool)
    requires
        forall|i: int|
            0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_for_averages == is_for_averages,
    ensures
        rows_of_items(chunks, rows_of_kind(is_for_averages)) == rows_of_items(
            chunks,
            rows_in_chunk(),
        ),
        rows_of_items(chunks, rows_of_kind(!is_for_averages)) == Multiset::<Row>::empty(),
    decreases chunks.len(),
{
    if chunks.len() > 0 {
        let earlier = chunks.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies (#[trigger] earlier[i]).is_for_averages
            == is_for_averages by {
            assert(earlier[i] == chunks[i]);
        }
        rows_of_one_kind(earlier, is_for_averages);
        assert(chunks.last() == chunks[chunks.len() - 1]);
        assert(Multiset::<Row>::empty().add(Multiset::<Row>::empty()) =~= Multiset::<Row>::empty());
    }
}

/// What the chains of the two scans send together.
proof fn chunks_of_both_scans(
    sent: Seq<Seq<PriceChunk>>,
    sent_by_chain: Seq<Seq<Seq<PriceChunk>>>,
    compared: Rows,
    averaged: Rows,
    worker_count: int,
    is_finished: bool,
)
    requires
        sent_by_chain.len() == 2,
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        is_finished ==> sent.flatten_alt().to_multiset()
            == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        are_chunks_of(sent_by_chain[0], compared, false, worker_count, is_finished),
        are_chunks_of(sent_by_chain[1], averaged, true, worker_count, is_finished),
    ensures
        are_chunks_of_both(sent, compared, averaged, worker_count, is_finished),
{
    let holds = |chunk: PriceChunk| chunk.is_right(worker_count);
    let (from_compared, from_averaged) = (sent_by_chain[0], sent_by_chain[1]);
    assert forall|c: int, w: int, i: int|
        0 <= c < 2 && 0 <= w < sent_by_chain[c].len() && 0 <= i
            < sent_by_chain[c][w].len() implies holds(#[trigger] sent_by_chain[c][w][i]) by {
        if c == 0 {
            assert(from_compared[w][i].is_right(worker_count));
        } else {
            assert(from_averaged[w][i].is_right(worker_count));
        }
    }
    items_of_two_chains_are_alike(sent, sent_by_chain, holds);
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
    #[trigger] sent[w][i]).is_right(worker_count) by {
        assert(holds(sent[w][i]));
    }
    if is_finished {
        let (first, second) = (from_compared.flatten_alt(), from_averaged.flatten_alt());
        assert forall|i: int| 0 <= i < first.len() implies (#[trigger] first[i]).is_for_averages
            == false by {
            let (w, j) = find_item_in_lists(from_compared, i);
            assert(from_compared[w][j].is_for_averages == false);
        }
        assert forall|i: int| 0 <= i < second.len() implies (#[trigger] second[i]).is_for_averages
            == true by {
            let (w, j) = find_item_in_lists(from_averaged, i);
            assert(from_averaged[w][j].is_for_averages == true);
        }
        rows_of_one_kind(first, false);
        rows_of_one_kind(second, true);
        rows_of_two_chains_of_items(sent, sent_by_chain, rows_of_kind(false), true);
        rows_of_two_chains_of_items(sent, sent_by_chain, rows_of_kind(true), true);
        assert(compared.add(Multiset::<Row>::empty()) =~= compared);
        assert(Multiset::<Row>::empty().add(averaged) =~= averaged);
    }
}

/// The sales of chunks that are right and for one worker are of stores of that worker.
proof fn chunk_rows_are_of_the_worker(
    chunks: Seq<PriceChunk>,
    is_for_averages: bool,
    worker_count: int,
    worker: int,
)
    requires
        forall|i: int|
            0 <= i < chunks.len() ==> (#[trigger] chunks[i]).is_right(worker_count)
                && chunks[i].worker() == worker,
    ensures
        are_of_class(
            rows_of_items(chunks, rows_of_kind(is_for_averages)),
            worker_of_store(worker_count),
            worker,
        ),
{
    let rows = rows_of_items(chunks, rows_of_kind(is_for_averages));
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies is_key(row[0])
        && worker_of_store(worker_count)(row[0]) == worker by {
        let i = find_item_with_row(chunks, rows_of_kind(is_for_averages), row);
        let chunk = chunks[i];
        assert(chunk.is_right(worker_count));
        assert(chunk.rows@.to_multiset().count(row) > 0);
        assert(chunk.rows@.contains(row));
        let j = chunk.rows@.index_of(row);
        assert(super::price_sums::is_entry_of(chunk.entries@[j], chunk.rows@[j], chunk.store as int));
        assert(row[0] == Value::Integer(chunk.store as int));
    }
}

/// What the workers send in the end are the low revenues of the sales of all chunks.
proof fn picked_revenues_are_those_of_all(
    factor: Value,
    compared: Rows,
    averaged: Rows,
    chunks: Seq<Seq<PriceChunk>>,
    received: Seq<Seq<PriceChunk>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        are_chunks_of_both(chunks, compared, averaged, chunks.len() as int, true),
        arrives_at_its_worker(chunks, received, true),
        operators_can_send(picking(factor, chunks.len()), received, answer, true),
    ensures
        rows_of_workers(answer) == low_revenues_of(compared, averaged, factor),
{
    let worker_count = chunks.len() as int;
    let first_of = |items: Seq<PriceChunk>| rows_of_items(items, rows_of_kind(false));
    let second_of = |items: Seq<PriceChunk>| rows_of_items(items, rows_of_kind(true));
    let class_of = worker_of_store(worker_count);
    let all = chunks.flatten_alt();
    rows_of_workers_are_rows_of_items(answer);
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == low_revenues_of(first_of(received[w]), second_of(received[w]), factor) by {
        let definition = picking(factor, chunks.len())[w];
        assert(operator_can_send(definition, received[w], answer[w], true));
    }
    same_rows_of_each(
        answer,
        |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        received,
        |part: Seq<PriceChunk>| low_revenues_of(first_of(part), second_of(part), factor),
    );
    assert forall|p: int|
        #![trigger received[p]]
        0 <= p < received.len() implies are_of_class(first_of(received[p]), class_of, p)
        && are_of_class(second_of(received[p]), class_of, p) by {
        received_items_are_for_the_worker(chunks, received, p, true);
        assert forall|i: int| 0 <= i < received[p].len() implies (#[trigger] received[p][i]).is_right(
            worker_count,
        ) by {
            let chunk = received[p][i];
            assert(received[p].to_multiset().contains(chunk));
            assert(all.to_multiset().contains(chunk));
            each_item_is_in_a_list(chunks, all.index_of(chunk));
        }
        chunk_rows_are_of_the_worker(received[p], false, worker_count, p);
        chunk_rows_are_of_the_worker(received[p], true, worker_count, p);
    }
    low_revenues_of_parts(received, first_of, second_of, class_of, factor);
    rows_of_lists(received, rows_of_kind(false));
    rows_of_lists(received, rows_of_kind(true));
    assert forall|i: int| 0 <= i < all.len() implies 0 <= (#[trigger] all[i]).worker()
        < chunks.len() by {
        let (w, j) = find_item_in_lists(chunks, i);
        assert(chunks[w][j].is_right(worker_count));
    }
    all_items_arrive(chunks, received);
    let all_received = received.flatten_alt();
    fewer_items_have_fewer_rows(all, all_received, rows_of_kind(false));
    fewer_items_have_fewer_rows(all_received, all, rows_of_kind(false));
    fewer_items_have_fewer_rows(all, all_received, rows_of_kind(true));
    fewer_items_have_fewer_rows(all_received, all, rows_of_kind(true));
    assert(rows_of_items(all_received, rows_of_kind(false)) =~= compared);
    assert(rows_of_items(all_received, rows_of_kind(true)) =~= averaged);
}

/// The chain that sends `low_revenues_of_plan`: the item, the revenue and the store of each.
pub fn send_low_revenues(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (low: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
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
        low.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            low,
            low_revenues_of_plan(rows_of_tables(tables@), constants.rows()[0]),
            low_revenue_types(),
        ),
{
    let ghost constant_row = constants.rows()[0];
    let ghost table_values = rows_of_tables(tables@);
    let ghost sold = sold_in_months(
        table_values[2],
        table_values[3],
        constant_row[0],
        constant_row[1],
    );
    let ghost sold_again = sold_in_months(
        table_values[4],
        table_values[5],
        constant_row[0],
        constant_row[2],
    );
    let ghost compared = sold.filter(has_store());
    let ghost averaged = sold_again.filter(has_store());
    let ghost expected = low_revenues_of_plan(table_values, constant_row);
    let first_month = constants.read_column::<i32>(0).read(0);
    let months_compared = constants.read_column::<i32>(1).read(0).unwrap();
    let months_averaged = constants.read_column::<i32>(2).read(0).unwrap();
    let factor = constants.read_column::<f64>(3).read(0).unwrap();
    let ghost factor_value = Value::Float(factor);
    assert(constant_row[0] == value_or_null(first_month));
    assert(constant_row[1] == Value::Integer(months_compared as int));
    assert(constant_row[2] == Value::Integer(months_averaged as int));
    assert(constant_row[3] == factor_value);
    proof {
        assert(accepts_all(2, tables[2].rows_by_row_group()));
        assert(accepts_all(3, tables[3].rows_by_row_group()));
        assert(accepts_all(4, tables[4].rows_by_row_group()));
        assert(accepts_all(5, tables[5].rows_by_row_group()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        stored_sales_are_those_of_the_plan(
            2,
            tables[2].rows_by_row_group(),
            tables[3].rows_by_row_group(),
            constant_row[0],
            constant_row[1],
        );
        stored_sales_are_those_of_the_plan(
            4,
            tables[4].rows_by_row_group(),
            tables[5].rows_by_row_group(),
            constant_row[0],
            constant_row[2],
        );
        sales_without_a_store_do_not_matter(sold, sold_again, factor_value);
        assert(low_revenues_of(compared, averaged, factor_value) == expected);
    }
    let compared_chunks = send_price_chunks(
        dispatcher,
        &tables[2],
        &tables[3],
        find_months(first_month, months_compared),
        false,
        Ghost(2),
        Ghost(constant_row[0]),
        Ghost(constant_row[1]),
    );
    let averaged_chunks = send_price_chunks(
        dispatcher,
        &tables[4],
        &tables[5],
        find_months(first_month, months_averaged),
        true,
        Ghost(4),
        Ghost(constant_row[0]),
        Ghost(constant_row[2]),
    );
    let worker_count = dispatcher.worker_count();
    let ghost chains = seq![compared_chunks, averaged_chunks];
    let others = [averaged_chunks];
    let chunks = compared_chunks.union_all(others).boxed();
    proof {
        assert(chains_of(compared_chunks, others) =~= chains);
        assert forall|sent: Seq<Seq<PriceChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) implies sent.len() == worker_count
            && are_chunks_of_both(sent, compared, averaged, worker_count as int, is_finished) by {
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<PriceChunk>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, is_finished)
                    &&& sent.len() == compared_chunks.worker_count()
                    &&& sent_on.subset_of(from_chains)
                    &&& is_finished ==> sent_on == from_chains
                };
            assert(chains[0].can_send(sent_by_chain[0], is_finished));
            assert(chains[1].can_send(sent_by_chain[1], is_finished));
            chunks_of_both_scans(
                sent,
                sent_by_chain,
                compared,
                averaged,
                worker_count as int,
                is_finished,
            );
        }
    }
    let ghost pick_definitions = picking(factor_value, worker_count as nat);
    let mut pickers: Vec<PickLowRevenuesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            pickers.len() == worker,
            factor_value == Value::Float(factor),
            pick_definitions == picking(factor_value, worker_count as nat),
            forall|w: int|
                0 <= w < pickers.len() ==> builds(#[trigger] pickers[w], pick_definitions[w]),
    {
        pickers.push(
            PickLowRevenuesFactory { factor, worker_count: Ghost(worker_count as int) },
        );
    }
    let chunk_channels = return_to_worker_mpsc(worker_count);
    proof {
        assert forall|sent: Seq<Seq<PriceChunk>>, w: int, i: int|
            sent.len() == worker_count && chunks.can_send(sent, false) && 0 <= w < sent.len() && 0
                <= i < sent[w].len() implies chunk_channels.can_carry(#[trigger] sent[w][i]) by {
            assert(sent[w][i].is_right(worker_count as int));
        }
        assert forall|
            sent: Seq<Seq<PriceChunk>>,
            received: Seq<Seq<PriceChunk>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && chunks.can_send(sent, false)
                && #[trigger] chunk_channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (pick_definitions[w].accepts)(
            received[w].take(i),
            #[trigger] received[w][i],
        ) by {
            assert(arrives_at_its_worker(sent, received, false));
            let chunk = received[w][i];
            assert(received[w].to_multiset().contains(chunk));
            let all = sent.flatten_alt();
            assert(all.to_multiset().contains(chunk));
            each_item_is_in_a_list(sent, all.index_of(chunk));
        }
        pick_low_revenues_is_proved();
        assert(definitions_of(pickers@) =~= pick_definitions);
    }
    let low = chunks.chain(chunk_channels, pickers);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            low.can_send(sent, is_finished) implies have_types(sent, low_revenue_types()) by {
            let (sent_chunks, received) = choose|
                sent_chunks: Seq<Seq<PriceChunk>>,
                received: Seq<Seq<PriceChunk>>,
            |
                {
                    &&& sent_chunks.len() == worker_count
                    &&& #[trigger] chunks.can_send(sent_chunks, is_finished)
                    &&& #[trigger] chunk_channels.can_deliver(sent_chunks, received, is_finished)
                    &&& operators_can_send(pick_definitions, received, sent, is_finished)
                };
            assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == low_revenue_types() by {
                assert(operator_can_send(pick_definitions[w], received[w], sent[w], is_finished));
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] low.can_send(sent, true) implies rows_of_workers(
            sent,
        ) == expected by {
            let (sent_chunks, received) = choose|
                sent_chunks: Seq<Seq<PriceChunk>>,
                received: Seq<Seq<PriceChunk>>,
            |
                {
                    &&& sent_chunks.len() == worker_count
                    &&& #[trigger] chunks.can_send(sent_chunks, true)
                    &&& #[trigger] chunk_channels.can_deliver(sent_chunks, received, true)
                    &&& operators_can_send(pick_definitions, received, sent, true)
                };
            assert(arrives_at_its_worker(sent_chunks, received, true));
            picked_revenues_are_those_of_all(
                factor_value,
                compared,
                averaged,
                sent_chunks,
                received,
                sent,
            );
        }
    }
    RecordBatchOperatorSpec::from_spec(low)
}

} // verus!
