//! The chain for one of the two rankings of the query: each of its two scans, with an operator
//! on every worker that sums the profits of the sales that the scan keeps, one operator on one
//! worker that adds up the sums of both and sends the items above the threshold, and pivot's
//! own window that ranks them by their average and keeps the first ranks.

use super::profit_rows::{
    answers, conditions, first_and_count, is_above, item_averages, item_types, items_above,
    sale_types, store_averages, three_columns, thresholds, two_columns,
};
use super::ranked_rows::{
    is_at_most, rank_only, ranked_rows_end_with_a_rank, rows_within_the_limit_pass,
};
use super::send_items::{SendItemsFactory, are_constants, send_items_is_proved, sends_items};
use super::sum_profits::{
    Partial, SumProfitsFactory, passes, rows_of_scan, rows_summed, sum_profits_is_proved,
    sums_profits,
};
use super::united::{
    find_item_of_united_chains, rows_of_chain, rows_of_two_items, rows_of_united_chains,
    same_items_have_the_same_rows,
};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, WindowRowLimit, WindowSpec,
    stealable_fifo,
};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::partial_results::all_passing_rows_are_used;
use sql_semantics::examples::scan_table::{rows_with_columns, scan_table};
use sql_semantics::facts::arrivals::{
    each_item_is_in_a_list, received_batches_have_types, rows_in_order_are_all_rows,
};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, definitions_of, have_types, one_worker_can_send,
    operator_can_send, operators_can_send, sends_types, worker_count,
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
use sql_semantics::query::{arrive_in_order, rows_of_workers};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::aggregate_to_any;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, holds_for_one_of, project, read_columns};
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

/// Whether the sums that the workers sent are right and of one scan, and once they are
/// finished, of all sales that it keeps.
pub open spec fn are_sums_of_scan(
    sent: Seq<Seq<Partial>>,
    only_null_keys: bool,
    store: Value,
    kept: Rows,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right(store)
            && sent[w][i].only_null_keys == only_null_keys
    &&& is_finished ==> rows_of_items(sent.flatten_alt(), rows_summed()) == kept
}

/// Scans the store, the key and the profit of every sale, which are the `columns`, and sums on
/// every worker the profits of the sales that the scan of the query keeps.
fn sum_on_all_workers(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    only_null_keys: bool,
    store: Option<i32>,
) -> (sums: BoxedChain<Partial>)
    requires
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == sale_types(),
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) ==> are_sums_of_scan(
                sent,
                only_null_keys,
                value_or_null(store),
                filter(
                    rows_with_columns(table.rows_by_row_group(), columns@),
                    conditions(only_null_keys, value_or_null(store)),
                ),
                is_finished,
            ),
{
    let ghost store_value = value_or_null(store);
    let ghost scanned = rows_with_columns(table.rows_by_row_group(), columns@);
    let batches = scan_table(dispatcher, table, columns);
    let worker_count = batches.dispatcher().worker_count();
    let ghost definition = sums_profits(only_null_keys, store_value);
    let ghost definitions = Seq::new(worker_count as nat, |w: int| definition);
    let mut summers: Vec<SumProfitsFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            summers.len() == worker,
            definition == sums_profits(only_null_keys, store_value),
            store_value == value_or_null(store),
            forall|w: int| 0 <= w < summers.len() ==> builds(#[trigger] summers[w], definition),
    {
        summers.push(SumProfitsFactory { only_null_keys, store });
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
            received_batches_have_types(sent, received, sale_types());
            assert(builds(summers[w], definition));
        }
        sum_profits_is_proved();
        assert(definitions_of(summers@) =~= definitions);
    }
    let sums = batches.chain(channels, summers).boxed();
    proof {
        let is_kept = passes(only_null_keys, store_value);
        assert forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) implies are_sums_of_scan(
            sent,
            only_null_keys,
            store_value,
            filter(scanned, conditions(only_null_keys, store_value)),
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
            ) && sent[w][i].only_null_keys == only_null_keys by {
                assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
            }
            if is_finished {
                assert forall|w: int| 0 <= w < sent.len() implies rows_of_items(
                    #[trigger] sent[w],
                    rows_summed(),
                ) == rows_of_items(
                    received[w],
                    sql_semantics::examples::partial_results::passing_rows_in(is_kept),
                ) by {
                    assert(operator_can_send(definitions[w], received[w], sent[w], true));
                }
                all_passing_rows_are_used(scanned_batches, received, sent, rows_summed(), is_kept);
                assert(scanned.filter(is_kept) =~= filter(
                    scanned,
                    conditions(only_null_keys, store_value),
                ));
            }
        }
    }
    sums
}

/// The sales of one scan among sums that are all of the scan `own`.
proof fn rows_of_one_scan(items: Seq<Partial>, own: bool, only_null_keys: bool)
    requires
        forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).only_null_keys == own,
    ensures
        rows_of_items(items, rows_of_scan(only_null_keys)) == if only_null_keys == own {
            rows_of_items(items, rows_summed())
        } else {
            Multiset::empty()
        },
    decreases items.len(),
{
    if items.len() > 0 {
        rows_of_one_scan(items.drop_last(), own, only_null_keys);
        assert(items.last() == items[items.len() - 1]);
        if only_null_keys != own {
            let nothing = Multiset::<Row>::empty();
            assert(nothing.add(nothing) =~= nothing);
        }
    }
}

/// Whether the sums of both scans are right, and once the workers are finished, of all sales
/// that each scan keeps.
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

/// The sums of both scans, in one chain.
fn unite_sums(
    items: BoxedChain<Partial>,
    of_store: BoxedChain<Partial>,
    store: Ghost<Value>,
    kept_items: Ghost<Rows>,
    kept_of_store: Ghost<Rows>,
) -> (sums: BoxedChain<Partial>)
    requires
        of_store.worker_count() == items.worker_count(),
        forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            items.can_send(sent, is_finished) ==> are_sums_of_scan(
                sent,
                false,
                store@,
                kept_items@,
                is_finished,
            ),
        forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            of_store.can_send(sent, is_finished) ==> are_sums_of_scan(
                sent,
                true,
                store@,
                kept_of_store@,
                is_finished,
            ),
    ensures
        sums.worker_count() == items.worker_count(),
        forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) ==> are_sums_of_both_scans(
                sent,
                store@,
                kept_items@,
                kept_of_store@,
                is_finished,
            ),
{
    let ghost chains = seq![items, of_store];
    let others = [of_store];
    let sums = items.union_all(others).boxed();
    proof {
        assert(chains_of(items, others) =~= chains);
        assert forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) implies are_sums_of_both_scans(
            sent,
            store@,
            kept_items@,
            kept_of_store@,
            is_finished,
        ) by {
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<Partial>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, is_finished)
                    &&& sent_on.subset_of(from_chains)
                    &&& is_finished ==> sent_on == from_chains
                };
            let (of_items, of_the_store) = (sent_by_chain[0], sent_by_chain[1]);
            assert(chains[0].can_send(of_items, is_finished));
            assert(chains[1].can_send(of_the_store, is_finished));
            assert forall|w: int, i: int|
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (#[trigger] sent[w][i]).is_right(
                store@,
            ) by {
                let place = find_item_of_united_chains(sent, sent_by_chain, w, i);
                assert(sent_by_chain[place.0][place.1][place.2].is_right(store@));
            }
            if is_finished {
                assert forall|i: int| 0 <= i < of_items.flatten_alt().len() implies (
                #[trigger] of_items.flatten_alt()[i]).only_null_keys == false by {
                    each_item_is_in_a_list(of_items, i);
                }
                assert forall|i: int| 0 <= i < of_the_store.flatten_alt().len() implies (
                #[trigger] of_the_store.flatten_alt()[i]).only_null_keys == true by {
                    each_item_is_in_a_list(of_the_store, i);
                }
                let nothing = Multiset::<Row>::empty();
                rows_of_united_chains(sent, sent_by_chain, rows_of_scan(false));
                rows_of_two_items(sent_by_chain, rows_of_chain(rows_of_scan(false)));
                rows_of_one_scan(of_items.flatten_alt(), false, false);
                rows_of_one_scan(of_the_store.flatten_alt(), true, false);
                assert(kept_items@.add(nothing) =~= kept_items@);
                rows_of_united_chains(sent, sent_by_chain, rows_of_scan(true));
                rows_of_two_items(sent_by_chain, rows_of_chain(rows_of_scan(true)));
                rows_of_one_scan(of_items.flatten_alt(), false, true);
                rows_of_one_scan(of_the_store.flatten_alt(), true, true);
                assert(nothing.add(kept_of_store@) =~= kept_of_store@);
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

/// The columns of a sale that the scan for the items reads: its store, its item and its profit.
pub open spec fn item_sale_positions() -> Seq<usize> {
    seq![7usize, 2, 22]
}

/// The columns that the scan for the store's average reads: the store, the address and the
/// profit.
pub open spec fn store_sale_positions() -> Seq<usize> {
    seq![7usize, 6, 22]
}

/// The sales of the store in a table, with the columns of one of the scans.
pub open spec fn kept_sales(
    table: &ParquetTable,
    columns: Seq<usize>,
    only_null_keys: bool,
    store: Value,
) -> Rows {
    filter(
        rows_with_columns(table.rows_by_row_group(), columns),
        conditions(only_null_keys, store),
    )
}

/// The store, how many averages it can have, and what its average is multiplied with.
pub open spec fn constants_of(store: Option<i32>, limit: i64, factor: f64) -> Row {
    seq![value_or_null(store), Value::Integer(limit as int), Value::Float(factor)]
}

/// Scans the sales of both tables, and sends from one worker each item of the store whose
/// average profit is above the threshold, with that average. The chain fails with `refusal`
/// instead of finishing, if there is one.
fn send_items_above(
    dispatcher: &DataFlowDispatcher,
    items_table: &Arc<ParquetTable>,
    store_table: &Arc<ParquetTable>,
    store: Option<i32>,
    limit: i64,
    factor: f64,
    refusal: Option<&'static str>,
) -> (items: BoxedChain<RecordBatch>)
    requires
        has_readable_columns(items_table.column_types(), item_sale_positions()),
        pick_columns(items_table.column_types(), item_sale_positions()) == sale_types(),
        has_readable_columns(store_table.column_types(), store_sale_positions()),
        pick_columns(store_table.column_types(), store_sale_positions()) == sale_types(),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_types(items, item_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            items.can_send(sent, true) ==> refusal is None && answers(
                kept_sales(&**items_table, item_sale_positions(), false, value_or_null(store)),
                kept_sales(&**store_table, store_sale_positions(), true, value_or_null(store)),
                constants_of(store, limit, factor),
            )(rows_of_workers(sent)),
{
    let ghost constants = constants_of(store, limit, factor);
    let ghost store_value = value_or_null(store);
    let ghost kept_items = kept_sales(&**items_table, item_sale_positions(), false, store_value);
    let ghost kept_of_store = kept_sales(&**store_table, store_sale_positions(), true, store_value);
    let columns = vec![7, 2, 22];
    assert(columns@ =~= item_sale_positions());
    let of_items = sum_on_all_workers(dispatcher, items_table, columns, false, store);
    let columns = vec![7, 6, 22];
    assert(columns@ =~= store_sale_positions());
    let of_store = sum_on_all_workers(dispatcher, store_table, columns, true, store);
    let sums = unite_sums(
        of_items,
        of_store,
        Ghost(store_value),
        Ghost(kept_items),
        Ghost(kept_of_store),
    );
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

/// Sends the items of the store whose average profit is above the threshold and whose rank by
/// that average is at most `rank_limit`, each with its average and its rank. The lowest
/// average has the first rank, or the highest one if `is_descending`.
pub fn rank_items(
    dispatcher: &DataFlowDispatcher,
    items_table: &Arc<ParquetTable>,
    store_table: &Arc<ParquetTable>,
    store: Option<i32>,
    (limit, factor): (i64, f64),
    is_descending: bool,
    rank_limit: i64,
) -> (ranked: RecordBatchOperatorSpec)
    requires
        has_readable_columns(items_table.column_types(), item_sale_positions()),
        pick_columns(items_table.column_types(), item_sale_positions()) == sale_types(),
        has_readable_columns(store_table.column_types(), store_sale_positions()),
        pick_columns(store_table.column_types(), store_sale_positions()) == sale_types(),
        0 <= rank_limit,
    ensures
        ranked.worker_count() == worker_count(*dispatcher),
        sends_types(ranked, ranked_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            ranked.can_send(sent, true) ==> are_ranked_items(
                rows_of_workers(sent),
                kept_sales(&**items_table, item_sale_positions(), false, value_or_null(store)),
                kept_sales(&**store_table, store_sale_positions(), true, value_or_null(store)),
                constants_of(store, limit, factor),
                is_descending,
                Value::Integer(rank_limit as int),
            ),
{
    let ghost constants = constants_of(store, limit, factor);
    let ghost store_value = value_or_null(store);
    let ghost kept_items = kept_sales(&**items_table, item_sale_positions(), false, store_value);
    let ghost kept_of_store = kept_sales(&**store_table, store_sale_positions(), true, store_value);
    // pivot's window cannot keep no rank at all.
    let (refusal, kept_ranks) = if rank_limit == 0 {
        (Some("the query keeps the items up to rank zero, which this function cannot do"), 1)
    } else {
        (None, rank_limit as u64)
    };
    let items = RecordBatchOperatorSpec::from_spec(
        send_items_above(dispatcher, items_table, store_table, store, limit, factor, refusal),
    );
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
            ranked.can_send(sent, true) implies are_ranked_items(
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
