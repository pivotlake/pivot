//! The first half of both chains: every worker reads row groups of a table and splits the rows
//! by the worker of their key.

#[cfg(verus_only)]
use super::super::partial_results::received_rows_were_scanned;
use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{rows_with_columns, scanned_rows_are_from_the_table};
#[cfg(verus_only)]
use super::keyed_rows::rows_in_item;
use super::keyed_rows::{KeyedRow, RowsForWorker};
#[cfg(verus_only)]
use super::split_by_key::{SplitByKey, are_split_rows, has_key, rows_with_key, splits_by_key};
use crate::examples::request_teams::split_by_key::SplitByKeyFactory;
#[cfg(verus_only)]
use crate::examples::request_teams::split_by_key::split_by_key_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::{each_item_is_in_a_list, received_batches_have_types, rows_in};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, definitions_of, operator_can_send, operators_can_send, worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels::{Channels, arrives_at_any_worker};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, builds};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, has_readable_columns};
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, stealable_fifo};
use parquet_engine::ParquetTable;
use std::marker::PhantomData;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether every row of the table can be read once only `columns` are left.
pub open spec fn has_rows_to_join<R: KeyedRow>(table: Seq<Seq<Row>>, columns: Seq<usize>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> {
            let row = #[trigger] table[row_group][i];
            &&& has_columns(row, columns)
            &&& R::is_readable(pick_columns(row, columns))
        }
}

pub proof fn scanned_rows_are_readable<R: KeyedRow>(table: Seq<Seq<Row>>, columns: Seq<usize>)
    requires
        has_rows_to_join::<R>(table, columns),
    ensures
        forall|row: Row| #[trigger]
            rows_with_columns(table, columns).count(row) > 0 ==> R::is_readable(row),
{
    assert forall|row: Row| #[trigger]
        rows_with_columns(table, columns).count(row) > 0 implies R::is_readable(row) by {
        scanned_rows_are_from_the_table(table, columns, row);
    }
}

/// What the splitting operator of each worker does.
spec fn splitting<R: KeyedRow>(
    worker_count: nat,
) -> Seq<OperatorDefinition<RecordBatch, RowsForWorker<R>>> {
    Seq::new(
        worker_count,
        |w: int| splits_by_key(worker_count as int),
    )
}

proof fn all_rows_are_split<R: KeyedRow>(
    batches: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    items: Seq<Seq<RowsForWorker<R>>>,
    is_finished: bool,
)
    requires
        arrives_at_any_worker(batches, received, is_finished),
        operators_can_send(splitting::<R>(received.len()), received, items, is_finished),
    ensures
        forall|i: int|
            0 <= i < items.flatten_alt().len() ==> (#[trigger] items.flatten_alt()[i]).is_right(
                received.len() as int,
            ),
        is_finished ==> rows_of_items(items.flatten_alt(), rows_in_item()) == rows_of_items(
            batches.flatten_alt(),
            rows_in(),
        ).filter(has_key()),
{
    let worker_count = received.len() as int;
    let definitions = splitting::<R>(received.len());
    let with_key = rows_with_key();
    assert forall|w: int| 0 <= w < items.len() implies are_split_rows::<R>(
        #[trigger] items[w],
        rows_of_items(received[w], with_key),
        worker_count,
    ) by {
        assert(operator_can_send(definitions[w], received[w], items[w], is_finished));
    }
    assert forall|i: int| 0 <= i < items.flatten_alt().len() implies (
    #[trigger] items.flatten_alt()[i]).is_right(worker_count) by {
        each_item_is_in_a_list(items, i);
    }
    if is_finished {
        same_rows_of_each(
            items,
            |list: Seq<RowsForWorker<R>>| rows_of_items(list, rows_in_item()),
            received,
            |list: Seq<RecordBatch>| rows_of_items(list, with_key),
        );
        rows_of_lists(items, rows_in_item());
        rows_of_lists(received, with_key);
        let (all, all_received) = (batches.flatten_alt(), received.flatten_alt());
        fewer_items_have_fewer_rows(all, all_received, with_key);
        fewer_items_have_fewer_rows(all_received, all, with_key);
        assert(rows_of_items(all, with_key) =~= rows_of_items(all_received, with_key));
        filtering_each_item_filters_all(all, rows_in(), has_key());
    }
}

/// Returns the rows of `table` that have a key, split by the worker of it.
pub fn split_on_all_workers<R: KeyedRow>(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
) -> (items:
    BoxedChain<RowsForWorker<R>>)
    requires
        columns.len() > 0,
        has_rows_to_join::<R>(table.rows_by_row_group(), columns@),
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == R::row_types(),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<RowsForWorker<R>>>, is_finished: bool|
            sent.len() == items.worker_count() && #[trigger] items.can_send(sent, is_finished) ==> {
                let all = sent.flatten_alt();
                &&& forall|i: int|
                    0 <= i < all.len() ==> (#[trigger] all[i]).is_right(
                        worker_count(*dispatcher) as int,
                    )
                &&& is_finished ==> rows_of_items(all, rows_in_item()) == rows_with_columns(
                    table.rows_by_row_group(),
                    columns@,
                ).filter(has_key())
            },
{
    let ghost row_groups = table.rows_by_row_group();
    let ghost scanned = rows_with_columns(row_groups, columns@);
    let worker_count = dispatcher.worker_count();
    proof {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i
                < row_groups[row_group].len() implies has_columns(
            #[trigger] row_groups[row_group][i],
            columns@,
        ) by {
        }
    }
    let batches = scan_table(dispatcher, table, columns);
    let ghost definitions = splitting::<R>(worker_count as nat);
    let mut splitters: Vec<SplitByKeyFactory<R>> = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            splitters.len() == worker,
            definitions == splitting::<R>(worker_count as nat),
            forall|w: int|
                0 <= w < splitters.len() ==> builds(#[trigger] splitters[w], definitions[w]),
    {
        splitters.push(SplitByKeyFactory { worker_count, table: PhantomData });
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
                < received.len() && 0 <= i < received[w].len() implies (definitions[w].accepts)(
                    received[w].take(i),
                    #[trigger] received[w][i],
                ) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_rows_were_scanned(sent, received, scanned, w, i);
            received_batches_have_types(sent, received, R::row_types());
            scanned_rows_are_readable::<R>(row_groups, columns@);
        }
    }
    proof {
        split_by_key_is_proved::<R>();
        assert(definitions_of(splitters@) =~= definitions);
    }
    let items = batches.chain(channels, splitters).boxed();
    proof {
        assert forall|sent: Seq<Seq<RowsForWorker<R>>>, is_finished: bool|
            sent.len() == worker_count && #[trigger] items.can_send(sent, is_finished) implies {
            let all = sent.flatten_alt();
            &&& forall|i: int|
                0 <= i < all.len() ==> (#[trigger] all[i]).is_right(worker_count as int)
            &&& is_finished ==> rows_of_items(all, rows_in_item()) == scanned.filter(has_key())
        } by {
            let (batches_sent, received) = choose|
                batches_sent: Seq<Seq<RecordBatch>>,
                received: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& batches_sent.len() == worker_count
                    &&& #[trigger] batches.can_send(batches_sent, is_finished)
                    &&& #[trigger] channels.can_deliver(batches_sent, received, is_finished)
                    &&& operators_can_send(definitions, received, sent, is_finished)
                };
            assert(arrives_at_any_worker(batches_sent, received, is_finished));
            all_rows_are_split::<R>(batches_sent, received, sent, is_finished);
        }
    }
    items
}

} // verus!
