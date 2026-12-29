//! The operator that marks each batch with the number of the table that it is from, so that
//! the batches of several tables can come through one chain.

use super::lookups::{LookupTables, TableBatch, are_tables_of, rows_of_table, table_types};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    stealable_fifo,
};
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, received_batches_have_types, rows_in,
    taking_in_and_sending_goes_on,
};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, definitions_of, have_types, operator_can_send,
    operators_can_send, sends_types,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnaryFactorySpec, UnarySpec, is_proved, items_sent,
    items_taken, maps_each, nothing_was_sent, sent_between,
};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A batch as one of `table`.
pub open spec fn mark_with(table: usize) -> spec_fn(RecordBatch) -> TableBatch {
    |batch: RecordBatch| TableBatch { table, batch }
}

/// Sends each batch on, marked with the table.
pub open spec fn tags_batches(table: usize) -> OperatorDefinition<RecordBatch, TableBatch> {
    maps_each(|batch: RecordBatch| true, mark_with(table))
}

pub struct TagBatches {
    table: usize,
    history: Ghost<Seq<Taken<RecordBatch, TableBatch>>>,
}

impl operator::UnarySpecImpl<RecordBatch, TableBatch> for TagBatches {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, TableBatch> {
        tags_batches(self.table)
    }

    closed spec fn invariant(&self) -> bool {
        forall|i: int|
            0 <= i < self.history@.len() ==> (#[trigger] self.history@[i]).sent == seq![
                mark_with(self.table)(self.history@[i].item),
            ]
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, TableBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, TableBatch> for TagBatches {
    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<TableBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let ghost taken = batch;
        let marked = TableBatch { table: self.table, batch };
        sender.send(marked)?;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![marked]);
            self.history = Ghost(before.push(Taken { item: taken, sent }));
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<TableBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

/// Creates the operator that marks the batches of a table, on the worker that runs it.
pub struct TagBatchesFactory {
    pub table: usize,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, TableBatch> for TagBatchesFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, TableBatch> {
        tags_batches(self.table)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, TableBatch> for TagBatchesFactory {
    type Unary = TagBatches;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<TagBatches> {
        Built::new(TagBatches { table: self.table, history: Ghost(Seq::empty()) })
    }
}

pub proof fn tag_batches_is_proved()
    ensures
        is_proved::<RecordBatch, TableBatch, TagBatches>(),
{
    assert forall|operator: TagBatches| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// Whether the items are of one table.
pub open spec fn are_of_table(items: Seq<TableBatch>, table: usize) -> bool {
    forall|i: int|
        0 <= i < items.len() ==> (#[trigger] items[i]).table == table && items[i].batch.column_types()
            == table_types(table as int)
}

/// Whether `chain` sends batches of `table` only, and by the end all its `rows`.
pub open spec fn sends_table<C: Chain<TableBatch>>(chain: C, table: usize, rows: Rows) -> bool {
    forall|sent: Seq<Seq<TableBatch>>, is_finished: bool| #[trigger]
        chain.can_send(sent, is_finished) ==> {
            let all = sent.flatten_alt();
            &&& are_of_table(all, table)
            &&& is_finished ==> rows_of_items(all, rows_of_table(table as int)) == rows
        }
}

/// Batches of one table have no rows of another.
pub proof fn other_tables_have_no_rows(items: Seq<TableBatch>, table: usize, other: int)
    requires
        are_of_table(items, table),
        other != table,
    ensures
        rows_of_items(items, rows_of_table(other)) == Multiset::<Row>::empty(),
    decreases items.len(),
{
    if items.len() > 0 {
        other_tables_have_no_rows(items.drop_last(), table, other);
        assert(items.last() == items[items.len() - 1]);
    }
}

/// What an operator sent is the batches that it took in, marked, with the same rows.
proof fn marked_batches_have_the_rows(
    history: Seq<Taken<RecordBatch, TableBatch>>,
    table: usize,
    is_finished: bool,
)
    requires
        forall|i: int|
            0 <= i < history.len() ==> {
                ||| (#[trigger] history[i]).sent == seq![mark_with(table)(history[i].item)]
                ||| history[i].sent.len() == 0 && i == history.len() - 1 && !is_finished
            },
    ensures
        forall|j: int|
            0 <= j < items_sent(history).len() ==> {
                let item = #[trigger] items_sent(history)[j];
                item.table == table && items_taken(history).contains(item.batch)
            },
        is_finished ==> rows_of_items(items_sent(history), rows_of_table(table as int))
            == rows_of_items(items_taken(history), rows_in()),
    decreases history.len(),
{
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::empty());
        assert(items_taken(history) =~= Seq::empty());
    } else {
        let earlier = history.drop_last();
        let last = history.last();
        marked_batches_have_the_rows(earlier, table, true);
        taking_in_and_sending_goes_on(earlier, last.item, last.sent);
        assert(history =~= earlier.push(Taken { item: last.item, sent: last.sent }));
        let sent = items_sent(history);
        let taken = items_taken(history);
        assert(taken.drop_last() =~= items_taken(earlier));
        assert(taken.last() == last.item);
        assert forall|j: int| 0 <= j < sent.len() implies {
            let item = #[trigger] sent[j];
            item.table == table && taken.contains(item.batch)
        } by {
            if j < items_sent(earlier).len() {
                let batch = items_sent(earlier)[j].batch;
                let i = items_taken(earlier).index_of(batch);
                assert(taken[i] == batch);
            } else {
                assert(sent[j] == mark_with(table)(last.item));
                assert(taken[taken.len() - 1] == last.item);
            }
        }
        if is_finished {
            let marked = mark_with(table)(last.item);
            assert(sent =~= items_sent(earlier).push(marked));
            assert(sent.drop_last() =~= items_sent(earlier));
            assert(rows_of_table(table as int)(marked) == rows_in()(last.item));
        }
    }
}

/// Marks the batches of a scan of a table.
pub fn tag_table(scan: BoxedChain<RecordBatch>, table: usize, rows: Ghost<Rows>) -> (tagged:
    BoxedChain<TableBatch>)
    requires
        sends_types(scan, table_types(table as int)),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            scan.can_send(sent, is_finished) ==> sent.len() == scan.worker_count() && (is_finished
                ==> rows_of_items(sent.flatten_alt(), rows_in()) == rows@),
    ensures
        tagged.worker_count() == scan.worker_count(),
        sends_table(tagged, table, rows@),
{
    let worker_count = scan.dispatcher().worker_count();
    let channels = stealable_fifo::<RecordBatch>(scan.dispatcher().topology());
    let mut factories: Vec<TagBatchesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            factories.len() == worker,
            forall|w: int| 0 <= w < factories.len() ==> (#[trigger] factories[w]).table == table,
    {
        factories.push(TagBatchesFactory { table });
    }
    proof {
        tag_batches_is_proved();
    }
    let ghost definitions = definitions_of(factories@);
    let tagged = scan.chain(channels, factories).boxed();
    proof {
        let rows_of = rows_of_table(table as int);
        assert forall|marked: Seq<Seq<TableBatch>>, is_finished: bool| #[trigger]
            tagged.can_send(marked, is_finished) implies {
            let all = marked.flatten_alt();
            &&& are_of_table(all, table)
            &&& is_finished ==> rows_of_items(all, rows_of) == rows@
        } by {
            let (sent, received) = choose|
                sent: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& sent.len() == scan.worker_count()
                    &&& #[trigger] scan.can_send(sent, is_finished)
                    &&& #[trigger] channels.can_deliver(sent, received, is_finished)
                    &&& operators_can_send(definitions, received, marked, is_finished)
                };
            assert(arrives_at_any_worker(sent, received, is_finished));
            assert(have_types(sent, table_types(table as int)));
            received_batches_have_types(sent, received, table_types(table as int));
            let all = marked.flatten_alt();
            assert forall|w: int| 0 <= w < marked.len() implies {
                &&& are_of_table(#[trigger] marked[w], table)
                &&& is_finished ==> rows_of_items(marked[w], rows_of) == rows_of_items(
                    received[w],
                    rows_in(),
                )
            } by {
                assert(definitions[w] == tags_batches(table));
                assert(operator_can_send(definitions[w], received[w], marked[w], is_finished));
                let history = choose|history: Seq<Taken<RecordBatch, TableBatch>>|
                    {
                        &&& #[trigger] (definitions[w].allows)(history, is_finished)
                        &&& items_taken(history) == received[w]
                        &&& items_sent(history) == marked[w]
                    };
                marked_batches_have_the_rows(history, table, is_finished);
                assert forall|j: int| 0 <= j < marked[w].len() implies (
                #[trigger] marked[w][j]).batch.column_types() == table_types(table as int) by {
                    let batch = marked[w][j].batch;
                    let i = received[w].index_of(batch);
                    assert(received[w][i] == batch);
                }
            }
            assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).table == table
                && all[i].batch.column_types() == table_types(table as int) by {
                each_item_is_in_a_list(marked, i);
            }
            if is_finished {
                same_rows_of_each(
                    marked,
                    |items: Seq<TableBatch>| rows_of_items(items, rows_of),
                    received,
                    |items: Seq<RecordBatch>| rows_of_items(items, rows_in()),
                );
                rows_of_lists(marked, rows_of);
                rows_of_lists(received, rows_in());
                let (scanned, arrived) = (sent.flatten_alt(), received.flatten_alt());
                fewer_items_have_fewer_rows(scanned, arrived, rows_in());
                fewer_items_have_fewer_rows(arrived, scanned, rows_in());
                assert(rows_of_items(scanned, rows_in()) =~= rows_of_items(arrived, rows_in()));
            }
        }
    }
    tagged
}

/// Everything that the four chains of the tables sent together is all rows of each table.
pub proof fn all_tables_are_sent(
    chains: Seq<BoxedChain<TableBatch>>,
    sent_by_chain: Seq<Seq<Seq<TableBatch>>>,
    items: Seq<TableBatch>,
    tables: LookupTables,
)
    requires
        chains.len() == 4,
        sends_table(chains[0], 0, tables.warehouses),
        sends_table(chains[1], 1, tables.dates),
        sends_table(chains[2], 2, tables.ship_modes),
        sends_table(chains[3], 3, tables.call_centers),
        can_send_each(chains, sent_by_chain, true),
        items.to_multiset() == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
    ensures
        are_tables_of(items, tables),
{
    let lists = sent_by_chain.flatten_alt();
    let all = lists.flatten_alt();
    let of_chain = |chain: int| sent_by_chain[chain].flatten_alt();
    assert forall|chain: int| 0 <= chain < 4 implies are_of_table(
        #[trigger] of_chain(chain),
        chain as usize,
    ) by {
        assert(chains[chain].can_send(sent_by_chain[chain], true));
    }
    assert forall|i: int| 0 <= i < items.len() implies (#[trigger] items[i]).table < 4
        && items[i].batch.column_types() == table_types(items[i].table as int) by {
        let item = items[i];
        assert(items.to_multiset().contains(item));
        assert(all.to_multiset().contains(item));
        each_item_is_in_a_list(lists, all.index_of(item));
        let (l, j) = choose|l: int, j: int|
            0 <= l < lists.len() && 0 <= j < lists[l].len() && #[trigger] lists[l][j] == item;
        assert(lists.contains(lists[l]));
        each_item_is_in_a_list(sent_by_chain, lists.index_of(lists[l]));
        let (chain, w) = choose|chain: int, w: int|
            0 <= chain < sent_by_chain.len() && 0 <= w < sent_by_chain[chain].len()
                && #[trigger] sent_by_chain[chain][w] == lists[l];
        a_list_is_part_of_all(sent_by_chain[chain], w, j);
        let k = of_chain(chain).index_of(item);
        assert(of_chain(chain)[k] == item);
    }
    assert forall|table: int| 0 <= table < 4 implies #[trigger] rows_of_items(
        items,
        rows_of_table(table),
    ) == rows_of_items(of_chain(table), rows_of_table(table)) by {
        let rows_of = rows_of_table(table);
        let rows_of_list = |items: Seq<TableBatch>| rows_of_items(items, rows_of);
        let rows_of_chain = |lists: Seq<Seq<TableBatch>>| rows_of_items(lists, rows_of_list);
        fewer_items_have_fewer_rows(items, all, rows_of);
        fewer_items_have_fewer_rows(all, items, rows_of);
        assert(rows_of_items(items, rows_of) =~= rows_of_items(all, rows_of));
        rows_of_lists(lists, rows_of);
        rows_of_lists(sent_by_chain, rows_of_list);
        assert forall|chain: int| 0 <= chain < 4 implies #[trigger] rows_of_chain(
            sent_by_chain[chain],
        ) == if chain == table {
            rows_of_items(of_chain(table), rows_of)
        } else {
            Multiset::<Row>::empty()
        } by {
            rows_of_lists(sent_by_chain[chain], rows_of);
            if chain != table {
                other_tables_have_no_rows(of_chain(chain), chain as usize, table);
            }
        }
        let three = sent_by_chain.drop_last();
        let two = three.drop_last();
        let one = two.drop_last();
        assert(one.drop_last() =~= Seq::empty());
        assert(rows_of_items(one.drop_last(), rows_of_chain) =~= Multiset::empty());
        assert(rows_of_items(one, rows_of_chain) =~= rows_of_chain(sent_by_chain[0]));
        assert(rows_of_items(two, rows_of_chain) =~= rows_of_chain(sent_by_chain[0]).add(
            rows_of_chain(sent_by_chain[1]),
        ));
        assert(rows_of_items(three, rows_of_chain) =~= rows_of_items(two, rows_of_chain).add(
            rows_of_chain(sent_by_chain[2]),
        ));
        assert(rows_of_items(sent_by_chain, rows_of_chain) =~= rows_of_items(
            three,
            rows_of_chain,
        ).add(rows_of_chain(sent_by_chain[3])));
        assert(rows_of_items(sent_by_chain, rows_of_chain) =~= rows_of_items(
            of_chain(table),
            rows_of,
        ));
    }
    assert(chains[0].can_send(sent_by_chain[0], true));
    assert(chains[1].can_send(sent_by_chain[1], true));
    assert(chains[2].can_send(sent_by_chain[2], true));
    assert(chains[3].can_send(sent_by_chain[3], true));
    assert(rows_of_items(items, rows_of_table(0)) == tables.warehouses);
    assert(rows_of_items(items, rows_of_table(1)) == tables.dates);
    assert(rows_of_items(items, rows_of_table(2)) == tables.ship_modes);
    assert(rows_of_items(items, rows_of_table(3)) == tables.call_centers);
}

} // verus!
