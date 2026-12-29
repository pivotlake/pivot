//! The chain for the two rankings of the query. The sales of the store are scanned once, with
//! an operator on every worker that sums the profits of the sales that each of the two scans of
//! the query keeps, and one operator on one worker that adds up the sums and sends the items
//! above the threshold. For each ranking, pivot's own window then ranks them by their average
//! and keeps the first ranks.

use super::profit_rows::{
    a_scanned_sale_passes_as_its_sale, answers, conditions, first_and_count, is_above,
    item_averages, item_types, items_above, kept_of_scanned, sale_of_scanned, sale_row,
    scanned_conditions, scanned_types, store_averages, three_columns, thresholds, two_columns,
};
use super::ranked_rows::{
    is_at_most, rank_only, ranked_rows_end_with_a_rank, rows_within_the_limit_pass,
};
use super::send_items::{SendItemsFactory, are_constants, send_items_is_proved, sends_items};
use super::store_sales::{sale_positions, scan_sales_of_store};
use super::sum_profits::{
    Partial, SumProfitsFactory, kept_sales_in, rows_of_scan, sum_profits_is_proved, sums_profits,
};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, WindowRowLimit, WindowSpec,
    stealable_fifo,
};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::arrivals::{
    each_item_is_in_a_list, received_batches_have_types, rows_in, rows_in_order_are_all_rows,
};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::projected_rows::{
    filters_after_other_calculations_agree, project_both, projected_row_has_a_source,
};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, definitions_of, have_types, one_worker_can_send, operator_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker, is_merged_from};
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::operator::{
    Taken, UnaryFactorySpec, all_rows, builds, items_sent, items_taken,
};
use sql_semantics::pipeline::sort::{can_be_sorted, sort_key};
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::pipeline::window::{
    are_window_results, can_compute_window, compute_window, is_within_limit, meaning_of,
    result_type,
};
use sql_semantics::query::{arrive_in_order, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::aggregate_to_any;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{
    evaluate_each, filter, holds_for_one_of, passes_all, project, read_columns,
};
use sql_semantics::sql::order::SortKey;
use sql_semantics::sql::value::{Row, Rows, Value};
use sql_semantics::sql::window::window;
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    an_array_has_its_items,
};

/// The columns of a sale that are scanned: its store, its item, its address and its profit.
pub open spec fn scanned_positions() -> Seq<usize> {
    seq![7usize, 2, 6, 22]
}

/// The columns of a sale that the scan for the items reads: its store, its item and its profit.
pub open spec fn item_sale_positions() -> Seq<usize> {
    seq![7usize, 2, 22]
}

/// The columns that the scan for the store's average reads: the store, the address and the
/// profit.
pub open spec fn store_sale_positions() -> Seq<usize> {
    seq![7usize, 6, 22]
}

/// The columns that one of the two scans of the query reads.
pub open spec fn positions_of_scan(only_null_keys: bool) -> Seq<usize> {
    if only_null_keys {
        store_sale_positions()
    } else {
        item_sale_positions()
    }
}

/// The sales that one of the two scans of the query keeps of a table, which is given by the
/// rows of its row groups.
pub open spec fn kept_sales(table: Seq<Seq<Row>>, only_null_keys: bool, store: Value) -> Rows {
    filter(
        rows_with_columns(table, positions_of_scan(only_null_keys)),
        conditions(only_null_keys, store),
    )
}

/// What a scan of the query keeps of a table is what it keeps of the scanned sales of that
/// table, which have the columns of both scans.
proof fn one_scan_has_the_sales_of_both(table: Seq<Seq<Row>>, only_null_keys: bool, store: Value)
    ensures
        kept_of_scanned(rows_with_columns(table, scanned_positions()), only_null_keys, store)
            == kept_sales(table, only_null_keys, store),
{
    let all = table_rows(table);
    let scanned = read_columns(scanned_positions());
    let read = read_columns(positions_of_scan(only_null_keys));
    a_scan_is_a_projection(table, scanned_positions());
    a_scan_is_a_projection(table, positions_of_scan(only_null_keys));
    assert forall|row: Row| #[trigger] all.count(row) > 0 implies {
        let between = evaluate_each(scanned, row);
        let read_row = evaluate_each(read, row);
        &&& passes_all(scanned_conditions(only_null_keys, store), between) == passes_all(
            conditions(only_null_keys, store),
            read_row,
        )
        &&& evaluate_each(sale_of_scanned(only_null_keys), between) == read_row
    } by {
        reveal_with_fuel(evaluate, 1);
        let between = evaluate_each(scanned, row);
        assert(between =~= seq![row[7], row[2], row[6], row[22]]);
        a_scanned_sale_passes_as_its_sale(between, only_null_keys, store);
        assert(evaluate_each(read, row) =~= sale_row(between, only_null_keys));
    }
    filters_after_other_calculations_agree(
        all,
        (scanned, scanned_conditions(only_null_keys, store), sale_of_scanned(only_null_keys)),
        (read, conditions(only_null_keys, store)),
    );
}

/// It does not matter whether a scan of the query keeps sales of each batch or of all batches
/// together.
proof fn kept_sales_of_all_batches(batches: Seq<RecordBatch>, only_null_keys: bool, store: Value)
    ensures
        rows_of_items(batches, kept_sales_in(only_null_keys, store)) == kept_of_scanned(
            rows_of_items(batches, rows_in()),
            only_null_keys,
            store,
        ),
    decreases batches.len(),
{
    let conditions = scanned_conditions(only_null_keys, store);
    let columns = sale_of_scanned(only_null_keys);
    if batches.len() == 0 {
        assert(filter(Multiset::<Row>::empty(), conditions) =~= Multiset::<Row>::empty());
    } else {
        kept_sales_of_all_batches(batches.drop_last(), only_null_keys, store);
        let earlier = rows_of_items(batches.drop_last(), rows_in());
        let last = rows_in()(batches.last());
        assert(filter(earlier.add(last), conditions) =~= filter(earlier, conditions).add(
            filter(last, conditions),
        ));
        project_both(filter(earlier, conditions), filter(last, conditions), columns);
    }
}

/// If each worker took into account the rows that `rows_taken` says of its batches, then
/// together they did so for all batches, whichever worker got which batch.
proof fn rows_of_all_batches_are_used<P>(
    batches: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    partials: Seq<Seq<P>>,
    rows_used: spec_fn(P) -> Rows,
    rows_taken: spec_fn(RecordBatch) -> Rows,
)
    requires
        arrives_at_any_worker(batches, received, true),
        partials.len() == received.len(),
        forall|w: int|
            0 <= w < partials.len() ==> rows_of_items(#[trigger] partials[w], rows_used)
                == rows_of_items(received[w], rows_taken),
    ensures
        rows_of_items(partials.flatten_alt(), rows_used) == rows_of_items(
            batches.flatten_alt(),
            rows_taken,
        ),
{
    same_rows_of_each(
        partials,
        |items: Seq<P>| rows_of_items(items, rows_used),
        received,
        |items: Seq<RecordBatch>| rows_of_items(items, rows_taken),
    );
    rows_of_lists(partials, rows_used);
    rows_of_lists(received, rows_taken);
    same_items_have_the_same_rows(batches.flatten_alt(), received.flatten_alt(), rows_taken);
}

/// The same items have the same rows, whatever order they are in.
proof fn same_items_have_the_same_rows<T, V>(
    first: Seq<T>,
    second: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        first.to_multiset() == second.to_multiset(),
    ensures
        rows_of_items(first, rows_of) == rows_of_items(second, rows_of),
{
    fewer_items_have_fewer_rows(first, second, rows_of);
    fewer_items_have_fewer_rows(second, first, rows_of);
    assert(rows_of_items(first, rows_of) =~= rows_of_items(second, rows_of));
}

/// What the workers summed for a scan of the query, once all scanned sales of a table have
/// arrived, is of all sales of the table that this scan keeps.
proof fn sums_are_of_all_kept_sales(
    table: Seq<Seq<Row>>,
    batches: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<Partial>>,
    only_null_keys: bool,
    store: Value,
)
    requires
        arrives_at_any_worker(batches, received, true),
        sent.len() == received.len(),
        forall|w: int|
            0 <= w < sent.len() ==> rows_of_items(#[trigger] sent[w], rows_of_scan(only_null_keys))
                == rows_of_items(received[w], kept_sales_in(only_null_keys, store)),
        kept_of_scanned(rows_of_items(batches.flatten_alt(), rows_in()), only_null_keys, store)
            == kept_of_scanned(
            rows_with_columns(table, scanned_positions()),
            only_null_keys,
            store,
        ),
    ensures
        rows_of_items(sent.flatten_alt(), rows_of_scan(only_null_keys)) == kept_sales(
            table,
            only_null_keys,
            store,
        ),
{
    rows_of_all_batches_are_used(
        batches,
        received,
        sent,
        rows_of_scan(only_null_keys),
        kept_sales_in(only_null_keys, store),
    );
    kept_sales_of_all_batches(batches.flatten_alt(), only_null_keys, store);
    one_scan_has_the_sales_of_both(table, only_null_keys, store);
}

/// Whether the sums that the workers sent are right, and once they are finished, of all sales
/// that each scan of the query keeps.
pub open spec fn are_sums_of_both_scans(
    sent: Seq<Seq<Partial>>,
    store: Value,
    kept_items: Rows,
    kept_of_store: Rows,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(store)
    &&& is_finished ==> {
        &&& rows_of_items(sent.flatten_alt(), rows_of_scan(false)) == kept_items
        &&& rows_of_items(sent.flatten_alt(), rows_of_scan(true)) == kept_of_store
    }
}

/// Scans the store, the item, the address and the profit of the sales of the store once, and
/// sums on every worker the profits of the sales that each of the two scans of the query keeps.
/// `key_table` is a small table that the scan reads to make the row with the key of the store.
fn sum_on_all_workers(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    key_table: &Arc<ParquetTable>,
    store: Option<i32>,
) -> (sums: BoxedChain<Partial>)
    requires
        has_readable_columns(table.column_types(), scanned_positions()),
        pick_columns(table.column_types(), scanned_positions()) == scanned_types(),
        has_readable_columns(key_table.column_types(), seq![0usize]),
        pick_columns(key_table.column_types(), seq![0usize]) == seq![Type::Int32],
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) ==> are_sums_of_both_scans(
                sent,
                value_or_null(store),
                kept_sales(table.rows_by_row_group(), false, value_or_null(store)),
                kept_sales(table.rows_by_row_group(), true, value_or_null(store)),
                is_finished,
            ),
{
    let ghost store_value = value_or_null(store);
    let ghost all_sales = table.rows_by_row_group();
    assert(scanned_positions() =~= sale_positions());
    let batches = scan_sales_of_store(dispatcher, table, key_table, store);
    let worker_count = batches.dispatcher().worker_count();
    let ghost definition = sums_profits(store_value);
    let ghost definitions = Seq::new(worker_count as nat, |w: int| definition);
    let mut summers: Vec<SumProfitsFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            summers.len() == worker,
            definition == sums_profits(store_value),
            store_value == value_or_null(store),
            forall|w: int| 0 <= w < summers.len() ==> builds(#[trigger] summers[w], definition),
    {
        summers.push(SumProfitsFactory { store });
    }
    let channels = stealable_fifo(batches.dispatcher().topology());
    proof {
        assert forall|
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (
        summers[w].definition().accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, scanned_types());
            assert(builds(summers[w], definition));
        }
        sum_profits_is_proved();
        assert(definitions_of(summers@) =~= definitions);
    }
    let sums = batches.chain(channels, summers).boxed();
    proof {
        assert forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) implies are_sums_of_both_scans(
            sent,
            store_value,
            kept_sales(all_sales, false, store_value),
            kept_sales(all_sales, true, store_value),
            is_finished,
        ) by {
            let (scanned_batches, received) = choose|
                scanned_batches: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& scanned_batches.len() == worker_count
                    &&& #[trigger] batches.can_send(scanned_batches, is_finished)
                    &&& #[trigger] channels.can_deliver(scanned_batches, received, is_finished)
                    &&& operators_can_send(definitions, received, sent, is_finished)
                };
            assert(arrives_at_any_worker(scanned_batches, received, is_finished));
            assert forall|w: int, i: int|
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (#[trigger] sent[w][i]).is_right(
                store_value,
            ) by {
                assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
            }
            if is_finished {
                assert forall|w: int| 0 <= w < sent.len() implies {
                    &&& rows_of_items(#[trigger] sent[w], rows_of_scan(false)) == rows_of_items(
                        received[w],
                        kept_sales_in(false, store_value),
                    )
                    &&& rows_of_items(sent[w], rows_of_scan(true)) == rows_of_items(
                        received[w],
                        kept_sales_in(true, store_value),
                    )
                } by {
                    assert(operator_can_send(definitions[w], received[w], sent[w], true));
                }
                sums_are_of_all_kept_sales(
                    all_sales,
                    scanned_batches,
                    received,
                    sent,
                    false,
                    store_value,
                );
                sums_are_of_all_kept_sales(
                    all_sales,
                    scanned_batches,
                    received,
                    sent,
                    true,
                    store_value,
                );
            }
        }
    }
    sums
}

/// The one worker that gets all sums sends the items above the threshold for the sales they
/// are of, and the others send nothing. It only finishes if it can.
proof fn one_worker_sends_the_items(
    constants: Row,
    can_finish: bool,
    kept_items: Rows,
    kept_of_store: Rows,
    worker: int,
    sums: Seq<Seq<Partial>>,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        are_sums_of_both_scans(sums, constants[0], kept_items, kept_of_store, true),
        one_worker_can_send(sends_items(constants, can_finish), worker, sums, sent, true),
    ensures
        can_finish,
        answers(kept_items, kept_of_store, constants)(rows_of_workers(sent)),
{
    let definition = sends_items(constants, can_finish);
    let (received, sources) = choose|received: Seq<Partial>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(received, sums, sources, true)
            &&& operator_can_send(definition, received, sent[worker], true)
        };
    merged_items_are_those_of_all_lists(received, sums, sources, true);
    same_items_have_the_same_rows(received, sums.flatten_alt(), rows_of_scan(false));
    same_items_have_the_same_rows(received, sums.flatten_alt(), rows_of_scan(true));
    let history = choose|history: Seq<Taken<Partial, RecordBatch>>|
        {
            &&& #[trigger] (definition.allows)(history, true)
            &&& items_taken(history) == received
            &&& items_sent(history) == sent[worker]
        };
    let output = all_rows(sent[worker]);
    assert forall|other: int| 0 <= other < sent.len() && other != worker implies all_rows(
        #[trigger] sent[other],
    ).len() == 0 by {
        assert(sent[other] =~= Seq::empty());
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
    }
    assert(arrive_in_order(sent, output));
    rows_in_order_are_all_rows(sent, output);
}

/// All batches that the one worker sends have an item and its average.
proof fn sent_items_have_types(
    constants: Row,
    can_finish: bool,
    worker: int,
    sums: Seq<Seq<Partial>>,
    sent: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        one_worker_can_send(sends_items(constants, can_finish), worker, sums, sent, is_finished),
    ensures
        have_types(sent, item_types()),
{
}

/// The store, how many averages it can have, and what its average is multiplied with.
pub open spec fn constants_of(store: Option<i32>, limit: i64, factor: f64) -> Row {
    seq![value_or_null(store), Value::Integer(limit as int), Value::Float(factor)]
}

/// Scans the sales of the store once, and sends from one worker each item of the store whose
/// average profit is above the threshold, with that average. The chain fails with `refusal`
/// instead of finishing, if there is one. `key_table` is a small table that the scan reads to
/// make the row with the key of the store.
pub fn send_items_above(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    key_table: &Arc<ParquetTable>,
    store: Option<i32>,
    limit: i64,
    factor: f64,
    refusal: Option<&'static str>,
) -> (items: BoxedChain<RecordBatch>)
    requires
        has_readable_columns(table.column_types(), scanned_positions()),
        pick_columns(table.column_types(), scanned_positions()) == scanned_types(),
        has_readable_columns(key_table.column_types(), seq![0usize]),
        pick_columns(key_table.column_types(), seq![0usize]) == seq![Type::Int32],
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_types(items, item_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            items.can_send(sent, true) ==> refusal is None && answers(
                kept_sales(table.rows_by_row_group(), false, value_or_null(store)),
                kept_sales(table.rows_by_row_group(), true, value_or_null(store)),
                constants_of(store, limit, factor),
            )(rows_of_workers(sent)),
{
    let ghost constants = constants_of(store, limit, factor);
    let ghost store_value = value_or_null(store);
    let ghost kept_items = kept_sales(table.rows_by_row_group(), false, store_value);
    let ghost kept_of_store = kept_sales(table.rows_by_row_group(), true, store_value);
    let sums = sum_on_all_workers(dispatcher, table, key_table, store);
    let worker_count = dispatcher.worker_count();
    let worker = dispatcher.next_worker();
    let ghost definition = sends_items(constants, refusal is None);
    proof {
        send_items_is_proved();
        assert(are_constants(constants));
        assert forall|
            sent: Seq<Seq<Partial>>,
            received: Seq<Partial>,
            sources: Seq<int>,
            i: int,
        |
            {
                &&& sent.len() == worker_count
                &&& sums.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (definition.accepts)(received.take(i), #[trigger] received[i]) by {
            merged_items_are_those_of_all_lists(received, sent, sources, false);
            let all = sent.flatten_alt();
            assert(received.to_multiset().count(received[i]) > 0);
            assert(all.to_multiset().contains(received[i]));
            each_item_is_in_a_list(sent, all.index_of(received[i]));
        }
    }
    let items = sums.chain_on_single_worker(
        worker,
        SendItemsFactory { limit, factor, refusal, constants: Ghost(constants) },
    ).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            items.can_send(sent, is_finished) implies have_types(sent, item_types()) by {
            let summed = choose|summed: Seq<Seq<Partial>>|
                {
                    &&& #[trigger] sums.can_send(summed, is_finished)
                    &&& one_worker_can_send(definition, worker as int, summed, sent, is_finished)
                };
            sent_items_have_types(
                constants,
                refusal is None,
                worker as int,
                summed,
                sent,
                is_finished,
            );
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            items.can_send(sent, true) implies refusal is None && answers(
            kept_items,
            kept_of_store,
            constants,
        )(rows_of_workers(sent)) by {
            let summed = choose|summed: Seq<Seq<Partial>>|
                {
                    &&& #[trigger] sums.can_send(summed, true)
                    &&& one_worker_can_send(definition, worker as int, summed, sent, true)
                };
            one_worker_sends_the_items(
                constants,
                refusal is None,
                kept_items,
                kept_of_store,
                worker as int,
                summed,
                sent,
            );
        }
    }
    items
}

/// What the window orders the items by: their average, which is in column 1.
pub open spec fn by_average(is_descending: bool) -> Seq<SortKey> {
    seq![SortKey { expression: Expression::Column(1), is_descending, has_nulls_first: false }]
}

/// The types of an item, its average and its rank.
pub open spec fn ranked_types() -> Seq<Type> {
    seq![Type::Int32, Type::Float64, Type::Int64]
}

/// Whether `rows` are what the query keeps of a ranking: the items above the threshold that
/// their rank by average is at most `rank_limit`, each with its average and that rank.
pub open spec fn are_ranked_items(
    rows: Rows,
    kept_items: Rows,
    kept_of_store: Rows,
    constants: Row,
    is_descending: bool,
    rank_limit: Value,
) -> bool {
    &&& forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == 3
    &&& holds_for_one_of(
        aggregate_to_any(store_averages(kept_of_store), seq![], first_and_count()),
        |read: Rows|
            holds_for_one_of(
                window(
                    items_above(item_averages(kept_items), thresholds(read, constants)),
                    seq![],
                    by_average(is_descending),
                    rank_only(),
                ),
                |ranked: Rows| rows == filter(ranked, is_at_most(2, rank_limit)),
            ),
    )
}

/// Each of the items above the threshold comes with its average.
proof fn items_above_have_two_columns(averages: Rows, thresholds: Rows)
    ensures
        forall|row: Row| #[trigger]
            items_above(averages, thresholds).count(row) > 0 ==> row.len() == 2,
{
    let joined = project(filter(product(averages, thresholds), is_above()), three_columns());
    assert forall|row: Row| #[trigger]
        items_above(averages, thresholds).count(row) > 0 implies row.len() == 2 by {
        projected_row_has_a_source(joined, two_columns(), row);
    }
}

/// What pivot's window sends for the items above the threshold is what the query keeps of the
/// ranking.
proof fn window_results_are_ranked_items(
    items: Rows,
    kept_items: Rows,
    kept_of_store: Rows,
    constants: Row,
    is_descending: bool,
    spec: WindowSpec,
    rows: Rows,
)
    requires
        answers(kept_items, kept_of_store, constants)(items),
        are_window_results(rows, items, item_types(), spec),
        spec.partition_by@.len() == 0,
        spec.order_by@.len() == 1,
        sort_key(spec.order_by@[0]) == by_average(is_descending)[0],
        spec.functions@.len() == 1,
        spec.functions@[0] == dispatch::WindowFunction::Rank,
        spec.row_limit matches Some(row_limit) && row_limit.function_index == 0,
    ensures
        are_ranked_items(
            rows,
            kept_items,
            kept_of_store,
            constants,
            is_descending,
            Value::Integer(spec.row_limit->Some_0.limit as int),
        ),
{
    let row_limit = spec.row_limit->Some_0;
    let rank_limit = Value::Integer(row_limit.limit as int);
    let outputs = aggregate_to_any(store_averages(kept_of_store), seq![], first_and_count());
    let read = choose|read: Rows| #[trigger]
        outputs(read) && items == items_above(
            item_averages(kept_items),
            thresholds(read, constants),
        );
    let all = choose|all: Rows|
        {
            &&& #[trigger] compute_window(items, item_types(), spec)(all)
            &&& rows == match spec.row_limit {
                None => all,
                Some(row_limit) => all.filter(
                    |row: Row| is_within_limit(row, item_types().len() as int, row_limit),
                ),
            }
        };
    assert(read_columns(spec.partition_by@) =~= Seq::<Expression>::empty());
    assert(spec.order_by@.map_values(|column: OrderBy| sort_key(column)) =~= by_average(
        is_descending,
    ));
    assert(spec.functions@.map_values(
        |function: dispatch::WindowFunction| meaning_of(function, item_types()),
    ) =~= rank_only());
    let ranked_outputs = window(items, seq![], by_average(is_descending), rank_only());
    assert(ranked_outputs(all));
    items_above_have_two_columns(item_averages(kept_items), thresholds(read, constants));
    ranked_rows_end_with_a_rank(items, seq![], by_average(is_descending), all, 2);
    let keeps = |row: Row| is_within_limit(row, 2, row_limit);
    rows_within_the_limit_pass(all, 2, row_limit, keeps);
    assert(rows =~= all.filter(keeps));
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies row.len() == 3 by {
        assert(all.count(row) > 0);
    }
    assert(holds_for_one_of(
        ranked_outputs,
        |ranked: Rows| rows == filter(ranked, is_at_most(2, rank_limit)),
    ));
    assert(outputs(read));
}

/// Sends the items that `items` sends whose rank by their average is at most `rank_limit`, each
/// with its average and its rank. The lowest average has the first rank, or the highest one if
/// `is_descending`. `items` sends the items of the store whose average profit is above the
/// threshold, and only finishes if `can_finish`.
pub fn rank_items(
    items: RecordBatchOperatorSpec,
    is_descending: bool,
    rank_limit: i64,
    Ghost(can_finish): Ghost<bool>,
    Ghost(kept_items): Ghost<Rows>,
    Ghost(kept_of_store): Ghost<Rows>,
    Ghost(constants): Ghost<Row>,
) -> (ranked: RecordBatchOperatorSpec)
    requires
        sends_types(items, item_types()),
        0 <= rank_limit,
        can_finish ==> 0 < rank_limit,
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            items.can_send(sent, true) ==> can_finish && answers(
                kept_items,
                kept_of_store,
                constants,
            )(rows_of_workers(sent)),
    ensures
        ranked.worker_count() == items.worker_count(),
        sends_types(ranked, ranked_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            ranked.can_send(sent, true) ==> can_finish && are_ranked_items(
                rows_of_workers(sent),
                kept_items,
                kept_of_store,
                constants,
                is_descending,
                Value::Integer(rank_limit as int),
            ),
{
    // pivot's window cannot keep no rank at all. The chain of the items never finishes then.
    let kept_ranks = if rank_limit == 0 {
        1
    } else {
        rank_limit as u64
    };
    let spec = WindowSpec {
        partition_by: Vec::new(),
        order_by: vec![OrderBy::new(1, is_descending, false)],
        functions: vec![dispatch::WindowFunction::Rank],
        row_limit: Some(WindowRowLimit { function_index: 0, limit: kept_ranks }),
    };
    proof {
        assert(!item_types().contains(Type::Variant));
        assert(can_be_sorted(item_types(), spec.order_by@));
        assert(can_compute_window(items, item_types(), spec));
    }
    let ranked = items.window(spec);
    proof {
        assert(item_types() + spec.functions@.map_values(
            |function: dispatch::WindowFunction| result_type(function, item_types()),
        ) =~= ranked_types());
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            ranked.can_send(sent, true) implies can_finish && are_ranked_items(
            rows_of_workers(sent),
            kept_items,
            kept_of_store,
            constants,
            is_descending,
            Value::Integer(rank_limit as int),
        ) by {
            let (taken, all) = choose|taken: Seq<Seq<RecordBatch>>, all: Rows|
                {
                    &&& #[trigger] items.can_send(taken, true)
                    &&& #[trigger] are_window_results(
                        all,
                        rows_of_workers(taken),
                        item_types(),
                        spec,
                    )
                    &&& rows_of_workers(sent) == all
                };
            window_results_are_ranked_items(
                rows_of_workers(taken),
                kept_items,
                kept_of_store,
                constants,
                is_descending,
                spec,
                rows_of_workers(sent),
            );
        }
    }
    ranked
}

} // verus!
