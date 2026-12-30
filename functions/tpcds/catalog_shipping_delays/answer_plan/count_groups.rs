//! The chain that finds the groups of the plan for some sales: once the warehouses, the dates,
//! the ship modes and the call centers are read, every worker counts the sales that it gets in
//! the group of their three names, and one worker adds up the counts.

use super::count_delays::{
    CountDelays, PartialCounts, count_delays_is_proved, counts_delays, sales_counted,
};
use super::delay_rows::{
    Query, are_sale_rows, delay_of, joined_delays, no_sales_have_no_delays, plan_joins_each_sale,
    sale_types,
};
use super::delays_of_warehouses::groups_of_sales;
use super::kit_rows::sends_exactly;
use super::lookups::{
    CALL_CENTERS, DATES, LookupTables, SHIP_MODES, TableBatch, WAREHOUSES, are_tables_of, query_of,
    table_types,
};
use super::merge_counts::{
    MergeCountsFactory, delay_types, delays_by_group, merge_counts_is_proved, merges_counts,
};
use super::tag_batches::{all_tables_are_sent, tag_table};
use crate::{accepts_constant_types, accepts_constants};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec, stealable_fifo};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
    rows_in_order_are_all_rows, rows_of_workers_are_rows_of_batches,
};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, one_worker_can_send,
    operator_can_send, operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker, is_merged_from};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, UnarySpec, all_rows, items_sent, items_taken,
};
use sql_semantics::query::{arrive_in_order, rows_of_workers};
use sql_semantics::sql::function::{FunctionEvaluator, PivotFunction};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    sql_semantics::pipeline::sources::a_vec_has_its_items,
};

/// The chains that send the tables that the sales are looked up in.
pub struct LookupChains {
    /// The name and the key of each warehouse.
    pub warehouses: RecordBatchOperatorSpec,
    /// The month and the key of each date.
    pub dates: RecordBatchOperatorSpec,
    /// The key and the type of each ship mode.
    pub ship_modes: RecordBatchOperatorSpec,
    /// The key and the name of each call center.
    pub call_centers: RecordBatchOperatorSpec,
}

impl LookupChains {
    /// Whether each chain sends the rows of its table.
    pub open spec fn send_tables(self, tables: LookupTables, worker_count: nat) -> bool {
        &&& self.warehouses.worker_count() == worker_count
        &&& self.dates.worker_count() == worker_count
        &&& self.ship_modes.worker_count() == worker_count
        &&& self.call_centers.worker_count() == worker_count
        &&& sends_exactly(self.warehouses, tables.warehouses, table_types(WAREHOUSES as int))
        &&& sends_exactly(self.dates, tables.dates, table_types(DATES as int))
        &&& sends_exactly(self.ship_modes, tables.ship_modes, table_types(SHIP_MODES as int))
        &&& sends_exactly(self.call_centers, tables.call_centers, table_types(CALL_CENTERS as int))
    }
}

/// What the counting operator of each worker does.
spec fn counting(query: Query, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, PartialCounts>,
> {
    Seq::new(worker_count, |w: int| counts_delays(query))
}

/// Sends the batches of the four tables through one chain.
fn unite_tables(chains: LookupChains, Ghost(tables): Ghost<LookupTables>, Ghost(count): Ghost<nat>) -> (batches:
    BoxedChain<TableBatch>)
    requires
        chains.send_tables(tables, count),
    ensures
        batches.worker_count() == count,
        forall|items: Seq<TableBatch>| #[trigger]
            can_be_all_sent(batches, items) ==> are_tables_of(items, tables),
{
    let warehouses = tag_table(chains.warehouses, WAREHOUSES, Ghost(tables.warehouses));
    let dates = tag_table(chains.dates, DATES, Ghost(tables.dates));
    let ship_modes = tag_table(chains.ship_modes, SHIP_MODES, Ghost(tables.ship_modes));
    let call_centers = tag_table(chains.call_centers, CALL_CENTERS, Ghost(tables.call_centers));
    let ghost all_chains = seq![warehouses, dates, ship_modes, call_centers];
    let others = vec![dates, ship_modes, call_centers];
    let batches = warehouses.union_all(others).boxed();
    proof {
        assert(chains_of(warehouses, others) =~= all_chains);
        assert forall|items: Seq<TableBatch>| #[trigger]
            can_be_all_sent(batches, items) implies are_tables_of(items, tables) by {
            let sent = choose|sent: Seq<Seq<TableBatch>>|
                {
                    &&& sent.len() == batches.worker_count()
                    &&& #[trigger] batches.can_send(sent, true)
                    &&& items.to_multiset() == sent.flatten_alt().to_multiset()
                };
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<TableBatch>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(all_chains, sent_by_chain, true)
                    &&& sent.flatten_alt().to_multiset() == from_chains
                };
            all_tables_are_sent(all_chains, sent_by_chain, items, tables);
        }
    }
    batches
}

/// Creates the operator that counts sales, once the tables are there.
fn count_delays_with_tables(
    constants: RecordBatch,
    evaluator: FunctionEvaluator,
    lookup_tables: Ghost<LookupTables>,
) -> (create: impl FnOnce(AllSent<TableBatch>) -> CountDelays)
    requires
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
        { CountDelays::create(table_batches, constants, evaluator, lookup_tables) }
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

/// The groups that are counted are those of the plan.
proof fn counted_groups_are_those_of_the_plan(query: Query, sales: Rows)
    requires
        are_sale_rows(sales),
        query.is_keyed() || sales == Multiset::<Row>::empty(),
    ensures
        delays_by_group(query, sales) == groups_of_sales(query, sales),
{
    if query.is_keyed() {
        plan_joins_each_sale(query, sales);
    } else {
        no_sales_have_no_delays(query);
        assert(sql_semantics::sql::operator::for_each_row(sales, delay_of(query)) =~= Multiset::<
            Row,
        >::empty());
    }
}

/// Sends the groups of the plan for the sales that `sale_chain` sends.
pub fn count_groups(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    shorten: &PivotFunction,
    chains: LookupChains,
    sale_chain: RecordBatchOperatorSpec,
    Ghost(lookup_tables): Ghost<LookupTables>,
    Ghost(sales): Ghost<Rows>,
) -> (groups: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        shorten.argument_types() == seq![Type::Utf8],
        shorten.result_type() == Type::Utf8,
        chains.send_tables(lookup_tables, worker_count(*dispatcher)),
        sale_chain.worker_count() == worker_count(*dispatcher),
        sends_exactly(sale_chain, sales, sale_types()),
        are_sale_rows(sales),
    ensures
        groups.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            groups,
            groups_of_sales(query_of(lookup_tables, constants.rows()[0], *shorten), sales),
            delay_types(),
        ),
{
    let ghost query = query_of(lookup_tables, constants.rows()[0], *shorten);
    let table_batches = unite_tables(
        chains,
        Ghost(lookup_tables),
        Ghost(worker_count(*dispatcher)),
    );
    let sale_batches = sale_chain.into_spec();
    let worker_count = dispatcher.worker_count();
    let ghost count_definitions = counting(query, worker_count as nat);
    let ghost definitions_after = |items: Seq<TableBatch>| count_definitions;
    let mut counters = Vec::new();
    for worker in 0..worker_count
        invariant
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            shorten.argument_types() == seq![Type::Utf8],
            shorten.result_type() == Type::Utf8,
            query == query_of(lookup_tables, constants.rows()[0], *shorten),
            counters.len() == worker,
            forall|items: AllSent<TableBatch>, w: int|
                are_tables_of(items@, lookup_tables) && 0 <= w < counters.len()
                    ==> #[trigger] creates_after(counters[w], items, counts_delays(query)),
    {
        let evaluator = shorten.create_evaluator();
        counters.push(
            count_delays_with_tables(constants.clone(), evaluator, Ghost(lookup_tables)),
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
            assert(have_types(sent, sale_types()));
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
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            groups.can_send(sent, true) implies rows_of_workers(sent) == groups_of_sales(
            query,
            sales,
        ) by {
            let counted = choose|counted: Seq<Seq<PartialCounts>>|
                {
                    &&& #[trigger] partials.can_send(counted, true)
                    &&& one_worker_can_send(
                        merges_counts(query),
                        merge_worker as int,
                        counted,
                        sent,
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
            rows_of_workers_are_rows_of_batches(scanned);
            assert(rows_of_workers(scanned) == sales);
            merged_counts_are_the_groups(
                query,
                sales,
                scanned,
                received,
                counted,
                merge_worker as int,
                sent,
            );
            counted_groups_are_those_of_the_plan(query, sales);
        }
    }
    groups
}

} // verus!
