//! The chains that the operators run in: those that keep the keys of the small tables, and the
//! one that counts the sales once all keys are there.

use super::count_visits::{
    CountVisits, HOUSEHOLDS, PartialCount, STORES, TIMES, are_keys_of, count_visits_is_proved,
    counts_visits, rows_counted, rows_joined, sale_types,
};
use super::key_counts::rows_of_table;
use super::keys::{
    KeepKeysFactory, KeyFilter, PassingKeys, keep_keys_is_proved, keeps_keys, passes, rows_kept,
    rows_to_keep,
};
use super::united::{
    find_item_of_united_chains, rows_of_chain, rows_of_three_items, rows_of_two_items,
    rows_of_united_chains, same_items_have_the_same_rows,
};
use super::visits::JoinedRows;
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, stealable_fifo, values_input};
use parquet_engine::ParquetTable;
use sql_semantics::examples::partial_results::all_passing_rows_are_used;
use sql_semantics::examples::scan_table::{rows_with_columns, scan_table};
use sql_semantics::pipeline::chain::sends_types;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
};
use sql_semantics::facts::row_bags::{
    rows_of_items, rows_of_lists, rows_of_one_item, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, definitions_of, operator_can_send,
    operators_can_send, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, UnaryFactorySpec, UnarySpec, builds,
};
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::operator::filter;
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    an_array_has_its_items,
};

/// Whether the keys that the workers sent are right and of `table`, and once they are finished,
/// of all `rows`.
pub open spec fn are_keys_of_table(
    sent: Seq<Seq<PassingKeys>>,
    table: u8,
    rows: Rows,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < sent.len() && 0 <= i < sent[w].len() ==> (#[trigger] sent[w][i]).is_right()
            && sent[w][i].table == table
    &&& is_finished ==> rows_of_items(sent.flatten_alt(), rows_kept()) == rows
}

/// Keeps the keys of the rows of `table` that pass `key_filter`. The first of `columns` is the
/// key, and the others are what the filter reads.
pub fn keep_keys_on_all_workers(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    number: u8,
    key_filter: KeyFilter,
) -> (keys: BoxedChain<PassingKeys>)
    requires
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == key_filter.column_types(),
    ensures
        keys.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<PassingKeys>>, is_finished: bool| #[trigger]
            keys.can_send(sent, is_finished) ==> are_keys_of_table(
                sent,
                number,
                filter(
                    rows_with_columns(table.rows_by_row_group(), columns@),
                    key_filter.conditions(),
                ),
                is_finished,
            ),
{
    let ghost conditions = key_filter.conditions();
    let ghost types = key_filter.column_types();
    let ghost scanned = rows_with_columns(table.rows_by_row_group(), columns@);
    let batches = scan_table(dispatcher, table, columns);
    let worker_count = batches.dispatcher().worker_count();
    let ghost definition = keeps_keys(number, types, conditions);
    let ghost definitions = Seq::new(worker_count as nat, |w: int| definition);
    let mut keepers: Vec<KeepKeysFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            keepers.len() == worker,
            key_filter.conditions() == conditions,
            key_filter.column_types() == types,
            definition == keeps_keys(number, types, conditions),
            forall|w: int| 0 <= w < keepers.len() ==> builds(#[trigger] keepers[w], definition),
    {
        keepers.push(KeepKeysFactory { table: number, filter: key_filter.copy() });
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
        keepers[w].definition().accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, types);
            assert(builds(keepers[w], definition));
        }
        keep_keys_is_proved();
        assert(definitions_of(keepers@) =~= definitions);
    }
    let keys = batches.chain(channels, keepers).boxed();
    proof {
        assert forall|sent: Seq<Seq<PassingKeys>>, is_finished: bool| #[trigger]
            keys.can_send(sent, is_finished) implies are_keys_of_table(
            sent,
            number,
            filter(scanned, conditions),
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
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).is_right() && sent[w][i].table == number by {
                assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
            }
            if is_finished {
                assert forall|w: int| 0 <= w < sent.len() implies rows_of_items(
                    #[trigger] sent[w],
                    rows_kept(),
                ) == rows_of_items(received[w], rows_to_keep(conditions)) by {
                    assert(operator_can_send(definitions[w], received[w], sent[w], true));
                }
                all_passing_rows_are_used(
                    scanned_batches,
                    received,
                    sent,
                    rows_kept(),
                    passes(conditions),
                );
                assert(scanned.filter(passes(conditions)) =~= filter(scanned, conditions));
            }
        }
    }
    keys
}

/// The rows of one table among items that are all of table `own`.
proof fn rows_of_one_table(items: Seq<PassingKeys>, own: u8, table: u8)
    requires
        forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).table == own,
    ensures
        rows_of_items(items, rows_of_table(table)) == if table == own {
            rows_of_items(items, rows_kept())
        } else {
            Multiset::empty()
        },
    decreases items.len(),
{
    if items.len() > 0 {
        rows_of_one_table(items.drop_last(), own, table);
        assert(items.last() == items[items.len() - 1]);
        if table != own {
            let nothing = Multiset::<Row>::empty();
            assert(nothing.add(nothing) =~= nothing);
        }
    }
}

/// The rows of `table` among the keys of three chains, where chain `c` sent those of table `c`.
proof fn rows_of_table_in_united_keys(
    items: Seq<PassingKeys>,
    sent: Seq<Seq<PassingKeys>>,
    sent_by_chain: Seq<Seq<Seq<PassingKeys>>>,
    table: u8,
)
    requires
        items.to_multiset() == sent.flatten_alt().to_multiset(),
        sent.flatten_alt().to_multiset() == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        sent_by_chain.len() == 3,
        table < 3,
        forall|c: int, w: int, i: int|
            0 <= c < 3 && 0 <= w < sent_by_chain[c].len() && 0 <= i < sent_by_chain[c][w].len() ==> (
            #[trigger] sent_by_chain[c][w][i]).table == c,
    ensures
        rows_of_items(items, rows_of_table(table)) == rows_of_items(
            sent_by_chain[table as int].flatten_alt(),
            rows_kept(),
        ),
{
    let of_table = rows_of_table(table);
    same_items_have_the_same_rows(items, sent.flatten_alt(), of_table);
    rows_of_united_chains(sent, sent_by_chain, of_table);
    rows_of_three_items(sent_by_chain, rows_of_chain(of_table));
    assert forall|c: int| 0 <= c < 3 implies rows_of_chain(of_table)(
        #[trigger] sent_by_chain[c],
    ) == if table == c {
        rows_of_items(sent_by_chain[c].flatten_alt(), rows_kept())
    } else {
        Multiset::empty()
    } by {
        let all = sent_by_chain[c].flatten_alt();
        assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).table == c by {
            each_item_is_in_a_list(sent_by_chain[c], i);
        }
        rows_of_one_table(all, c as u8, table);
    }
    let nothing = Multiset::<Row>::empty();
    let kept = rows_of_items(sent_by_chain[table as int].flatten_alt(), rows_kept());
    assert(kept.add(nothing).add(nothing) =~= kept);
    assert(nothing.add(kept).add(nothing) =~= kept);
    assert(nothing.add(nothing).add(kept) =~= kept);
}

/// The keys of three chains together are those of all rows that are joined.
proof fn united_keys_are_of_all_tables(
    items: Seq<PassingKeys>,
    sent: Seq<Seq<PassingKeys>>,
    sent_by_chain: Seq<Seq<Seq<PassingKeys>>>,
    joined: JoinedRows,
)
    requires
        items.to_multiset() == sent.flatten_alt().to_multiset(),
        sent.flatten_alt().to_multiset() == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        sent_by_chain.len() == 3,
        are_keys_of_table(sent_by_chain[STORES as int], STORES, joined.stores, true),
        are_keys_of_table(sent_by_chain[HOUSEHOLDS as int], HOUSEHOLDS, joined.households, true),
        are_keys_of_table(sent_by_chain[TIMES as int], TIMES, joined.times, true),
    ensures
        are_keys_of(items, joined),
{
    assert forall|i: int| 0 <= i < items.len() implies (#[trigger] items[i]).is_right() by {
        let item = items[i];
        let all = sent.flatten_alt();
        assert(items.to_multiset().contains(item));
        assert(all.to_multiset().contains(item));
        each_item_is_in_a_list(sent, all.index_of(item));
        let (w, j) = choose|w: int, j: int|
            0 <= w < sent.len() && 0 <= j < sent[w].len() && #[trigger] sent[w][j] == item;
        let place = find_item_of_united_chains(sent, sent_by_chain, w, j);
        assert(sent_by_chain[place.0][place.1][place.2].is_right());
    }
    rows_of_table_in_united_keys(items, sent, sent_by_chain, STORES);
    rows_of_table_in_united_keys(items, sent, sent_by_chain, HOUSEHOLDS);
    rows_of_table_in_united_keys(items, sent, sent_by_chain, TIMES);
}

/// The keys of all three tables, in one chain.
pub fn unite_keys(
    stores: BoxedChain<PassingKeys>,
    households: BoxedChain<PassingKeys>,
    times: BoxedChain<PassingKeys>,
    joined: Ghost<JoinedRows>,
) -> (keys: BoxedChain<PassingKeys>)
    requires
        households.worker_count() == stores.worker_count(),
        times.worker_count() == stores.worker_count(),
        forall|sent: Seq<Seq<PassingKeys>>| #[trigger]
            stores.can_send(sent, true) ==> are_keys_of_table(sent, STORES, joined@.stores, true),
        forall|sent: Seq<Seq<PassingKeys>>| #[trigger]
            households.can_send(sent, true) ==> are_keys_of_table(
                sent,
                HOUSEHOLDS,
                joined@.households,
                true,
            ),
        forall|sent: Seq<Seq<PassingKeys>>| #[trigger]
            times.can_send(sent, true) ==> are_keys_of_table(sent, TIMES, joined@.times, true),
    ensures
        keys.worker_count() == stores.worker_count(),
        forall|items: Seq<PassingKeys>| #[trigger]
            can_be_all_sent(keys, items) ==> are_keys_of(items, joined@),
{
    let ghost chains = seq![stores, households, times];
    let others = [households, times];
    let keys = stores.union_all(others).boxed();
    proof {
        assert(chains_of(stores, others) =~= chains);
        assert forall|items: Seq<PassingKeys>| #[trigger]
            can_be_all_sent(keys, items) implies are_keys_of(items, joined@) by {
            let sent = choose|sent: Seq<Seq<PassingKeys>>|
                {
                    &&& sent.len() == keys.worker_count()
                    &&& #[trigger] keys.can_send(sent, true)
                    &&& items.to_multiset() == sent.flatten_alt().to_multiset()
                };
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<PassingKeys>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, true)
                    &&& sent_on.subset_of(from_chains)
                    &&& sent_on == from_chains
                };
            assert(chains[0].can_send(sent_by_chain[0], true));
            assert(chains[1].can_send(sent_by_chain[1], true));
            assert(chains[2].can_send(sent_by_chain[2], true));
            united_keys_are_of_all_tables(items, sent, sent_by_chain, joined@);
        }
    }
    keys
}

/// Whether the counts of all workers are right, and once they are finished, of all `sales`.
pub open spec fn are_partial_counts_of(
    counts: Seq<Seq<PartialCount>>,
    joined: JoinedRows,
    sales: Rows,
    is_finished: bool,
) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < counts.len() && 0 <= i < counts[w].len() ==> (#[trigger] counts[w][i]).is_right(
            joined,
        )
    &&& is_finished ==> rows_of_items(counts.flatten_alt(), rows_counted()) == sales
}

/// Creates the operator that counts visits, once the keys are there.
fn count_visits_with_keys(joined: Ghost<JoinedRows>) -> (create: impl FnOnce(
    AllSent<PassingKeys>,
) -> CountVisits)
    ensures
        forall|keys: AllSent<PassingKeys>|
            are_keys_of(keys@, joined@) ==> #[trigger] creates_after(
                create,
                keys,
                counts_visits(joined@),
            ),
{
    move |keys: AllSent<PassingKeys>| -> (operator: CountVisits)
        requires
            are_keys_of(keys@, joined@),
        ensures
            operator.invariant(),
            operator.definition() == counts_visits(joined@),
            operator.history() == Seq::<Taken<RecordBatch, PartialCount>>::empty(),
        { CountVisits::create(keys, joined) }
}

/// Whatever worker got which batch, together they counted the sales of all batches.
proof fn sent_counts_are_right(
    joined: JoinedRows,
    batches: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    counts: Seq<Seq<PartialCount>>,
    definitions: Seq<OperatorDefinition<RecordBatch, PartialCount>>,
    is_finished: bool,
)
    requires
        arrives_at_any_worker(batches, received, is_finished),
        forall|w: int| 0 <= w < definitions.len() ==> #[trigger] definitions[w] == counts_visits(joined),
        operators_can_send(definitions, received, counts, is_finished),
    ensures
        are_partial_counts_of(
            counts,
            joined,
            rows_of_items(batches.flatten_alt(), rows_in()),
            is_finished,
        ),
{
    assert forall|w: int, i: int| 0 <= w < counts.len() && 0 <= i < counts[w].len() implies (
    #[trigger] counts[w][i]).is_right(joined) by {
        assert(operator_can_send(definitions[w], received[w], counts[w], is_finished));
    }
    if is_finished {
        let counted = |items: Seq<PartialCount>| rows_of_items(items, rows_counted());
        let taken = |items: Seq<RecordBatch>| rows_of_items(items, rows_in());
        assert forall|w: int| 0 <= w < counts.len() implies counted(#[trigger] counts[w]) == taken(
            received[w],
        ) by {
            assert(operator_can_send(definitions[w], received[w], counts[w], true));
        }
        same_rows_of_each(counts, counted, received, taken);
        rows_of_lists(counts, rows_counted());
        rows_of_lists(received, rows_in());
        same_items_have_the_same_rows(received.flatten_alt(), batches.flatten_alt(), rows_in());
    }
}

/// Counts how often the sales in `batches` are joined with the rows that `keys` are of. The
/// columns of a batch are the keys of a sale: of its time, its household and its store. Once
/// they are finished, the batches have the `sales`.
pub fn count_on_all_workers(
    batches: BoxedChain<RecordBatch>,
    keys: BoxedChain<PassingKeys>,
    joined: Ghost<JoinedRows>,
    sales: Ghost<Rows>,
) -> (counts: BoxedChain<PartialCount>)
    requires
        sends_types(batches, sale_types()),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            batches.can_send(sent, true) ==> rows_of_items(sent.flatten_alt(), rows_in())
                == sales@,
        keys.worker_count() == batches.worker_count(),
        forall|items: Seq<PassingKeys>| #[trigger]
            can_be_all_sent(keys, items) ==> are_keys_of(items, joined@),
    ensures
        counts.worker_count() == batches.worker_count(),
        forall|sent: Seq<Seq<PartialCount>>, is_finished: bool| #[trigger]
            counts.can_send(sent, is_finished) ==> are_partial_counts_of(
                sent,
                joined@,
                sales@,
                is_finished,
            ),
{
    let ghost scanned = sales@;
    let worker_count = batches.dispatcher().worker_count();
    let ghost definition = counts_visits(joined@);
    let ghost definitions = |all: Seq<PassingKeys>| Seq::new(worker_count as nat, |w: int| definition);
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            create.len() == worker,
            forall|all_keys: AllSent<PassingKeys>, w: int|
                are_keys_of(all_keys@, joined@) && 0 <= w < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all_keys,
                    counts_visits(joined@),
                ),
    {
        create.push(count_visits_with_keys(Ghost(joined@)));
    }
    let channels = stealable_fifo(batches.dispatcher().topology());
    proof {
        assert forall|
            all: Seq<PassingKeys>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(keys, all) && sent.len() == worker_count && batches.can_send(
                sent,
                false,
            ) && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w < received.len()
                && 0 <= i < received[w].len() implies (definitions(all)[w].accepts)(
            received[w].take(i),
            #[trigger] received[w][i],
        ) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, sale_types());
        }
        count_visits_is_proved();
    }
    let counts = chain_after(batches, keys, channels, create, Ghost(definitions));
    proof {
        assert forall|sent: Seq<Seq<PartialCount>>, is_finished: bool| #[trigger]
            counts.can_send(sent, is_finished) implies are_partial_counts_of(
            sent,
            joined@,
            scanned,
            is_finished,
        ) by {
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).is_right(joined@) by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, scanned_batches, received) = choose|
                    all: Seq<PassingKeys>,
                    scanned_batches: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(keys, all)
                        &&& scanned_batches.len() == worker_count
                        &&& #[trigger] batches.can_send(scanned_batches, is_finished)
                        &&& #[trigger] channels.can_deliver(scanned_batches, received, is_finished)
                        &&& operators_can_send(definitions(all), received, sent, is_finished)
                    };
                assert(arrives_at_any_worker(scanned_batches, received, is_finished));
                sent_counts_are_right(
                    joined@,
                    scanned_batches,
                    received,
                    sent,
                    definitions(all),
                    is_finished,
                );
            }
        }
    }
    counts
}

/// Adds a count of no sales to those of the workers, so that there is a count to send on even
/// if the table of sales is empty.
pub fn add_count_of_no_sales(
    dispatcher: &DataFlowDispatcher,
    counts: BoxedChain<PartialCount>,
    joined: Ghost<JoinedRows>,
    sales: Ghost<Rows>,
) -> (all_counts: BoxedChain<PartialCount>)
    requires
        counts.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<PartialCount>>, is_finished: bool| #[trigger]
            counts.can_send(sent, is_finished) ==> are_partial_counts_of(
                sent,
                joined@,
                sales@,
                is_finished,
            ),
    ensures
        all_counts.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<PartialCount>>, is_finished: bool| #[trigger]
            all_counts.can_send(sent, is_finished) ==> are_partial_counts_of(
                sent,
                joined@,
                sales@,
                is_finished,
            ),
{
    let count_of_no_sales = PartialCount { count: 0, rows: Ghost(Multiset::empty()) };
    let ghost empty_count = count_of_no_sales;
    let listed_counts = [count_of_no_sales];
    let ghost listed = listed_counts@;
    assert(listed =~= seq![empty_count]);
    let no_sales = values_input(dispatcher, listed_counts).boxed();
    let ghost chains = seq![counts, no_sales];
    let others = [no_sales];
    let all_counts = counts.union_all(others).boxed();
    proof {
        assert(chains_of(counts, others) =~= chains);
        assert forall|sent: Seq<Seq<PartialCount>>, is_finished: bool| #[trigger]
            all_counts.can_send(sent, is_finished) implies are_partial_counts_of(
            sent,
            joined@,
            sales@,
            is_finished,
        ) by {
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<PartialCount>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, is_finished)
                    &&& sent_on.subset_of(from_chains)
                    &&& is_finished ==> sent_on == from_chains
                };
            let (from_workers, from_list) = (sent_by_chain[0], sent_by_chain[1]);
            assert(chains[0].can_send(from_workers, is_finished));
            assert(chains[1].can_send(from_list, is_finished));
            let listed_items = from_list.flatten_alt();
            assert(listed_items.to_multiset().subset_of(listed.to_multiset()));
            assert forall|w: int, i: int|
                0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).is_right(joined@) by {
                let place = find_item_of_united_chains(sent, sent_by_chain, w, i);
                if place.0 == 1 {
                    a_list_is_part_of_all(from_list, place.1, place.2);
                    assert(listed_items.to_multiset().contains(sent[w][i]));
                    assert(listed.to_multiset().contains(sent[w][i]));
                    assert(listed.contains(sent[w][i]));
                    assert(sent[w][i] == empty_count);
                }
            }
            if is_finished {
                rows_of_united_chains(sent, sent_by_chain, rows_counted());
                rows_of_two_items(sent_by_chain, rows_of_chain(rows_counted()));
                same_items_have_the_same_rows(listed_items, listed, rows_counted());
                rows_of_one_item(empty_count, rows_counted());
                assert(sales@.add(Multiset::empty()) =~= sales@);
            }
        }
    }
    all_counts
}

} // verus!
