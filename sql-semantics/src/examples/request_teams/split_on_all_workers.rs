//! The first half of the chain: every worker reads row groups of a table and sends each row
//! to the worker that joins it.

#[cfg(verus_only)]
use super::super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::super::partial_results::received_rows_were_scanned;
use super::super::scan_table::scan_table;
#[cfg(verus_only)]
use super::super::scan_table::{rows_in, rows_with_columns, scanned_rows_are_from_the_table};
use super::keyed_rows::{RowToJoin, RowsForWorker};
use super::split_by_key::SplitByKey;
#[cfg(verus_only)]
use super::split_by_key::{SplitByKeyDefinition, are_split_rows, has_key, rows_with_key};
#[cfg(verus_only)]
use crate::facts::arrivals::each_item_is_in_a_list;
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{arrives_at_any_worker, operator_can_send, operators_can_send};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::OperatorDefinition;
use crate::scan::scan_operators::Table;
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use std::marker::PhantomData;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether every row of the table can be read once only `columns` are left.
pub open spec fn has_rows_to_join<R: RowToJoin>(table: Seq<Seq<Row>>, columns: Seq<usize>) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> {
            let row = #[trigger] table[row_group][i];
            &&& has_columns(row, columns)
            &&& R::is_readable(pick_columns(row, columns))
        }
}

pub proof fn scanned_rows_are_readable<R: RowToJoin>(table: Seq<Seq<Row>>, columns: Seq<usize>)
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
spec fn splitting<R>(worker_count: nat) -> Seq<SplitByKeyDefinition<R>> {
    Seq::new(
        worker_count,
        |w: int| SplitByKeyDefinition { worker_count: worker_count as int, table: PhantomData },
    )
}

proof fn all_rows_are_split<B: Batch, R: RowToJoin>(
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    items: Seq<Seq<RowsForWorker>>,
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
        rows_of_items(items.flatten_alt(), R::other_rows_in()) == Multiset::<Row>::empty(),
        is_finished ==> rows_of_items(items.flatten_alt(), R::rows_in()) == rows_of_items(
            batches.flatten_alt(),
            rows_in::<B>(),
        ).filter(has_key()),
{
    let worker_count = received.len() as int;
    let definitions = splitting::<R>(received.len());
    let with_key = rows_with_key::<B>();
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
    rows_of_lists(items, R::other_rows_in());
    no_rows_in_any(items, |list: Seq<RowsForWorker>| rows_of_items(list, R::other_rows_in()));
    if is_finished {
        same_rows_of_each(
            items,
            |list: Seq<RowsForWorker>| rows_of_items(list, R::rows_in()),
            received,
            |list: Seq<LocatedBatch<B>>| rows_of_items(list, with_key),
        );
        rows_of_lists(items, R::rows_in());
        rows_of_lists(received, with_key);
        let (all, all_received) = (batches.flatten_alt(), received.flatten_alt());
        fewer_items_have_fewer_rows(all, all_received, with_key);
        fewer_items_have_fewer_rows(all_received, all, with_key);
        assert(rows_of_items(all, with_key) =~= rows_of_items(all_received, with_key));
        filtering_each_item_filters_all(all, rows_in::<B>(), has_key());
    }
}

proof fn no_rows_in_any<T>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<Row>)
    requires
        forall|i: int|
            0 <= i < items.len() ==> rows_of(#[trigger] items[i]) == Multiset::<Row>::empty(),
    ensures
        rows_of_items(items, rows_of) == Multiset::<Row>::empty(),
    decreases items.len(),
{
    if items.len() > 0 {
        no_rows_in_any(items.drop_last(), rows_of);
        assert(rows_of(items[items.len() - 1]) == Multiset::<Row>::empty());
        assert(rows_of_items(items, rows_of) =~= Multiset::empty());
    }
}

/// Sends the rows of `table` that have a key to the workers that join them.
pub fn split_on_all_workers<T: Table, R: RowToJoin>(table: &T, columns: Vec<usize>) -> (items:
    Chain<RowsForWorker>)
    requires
        columns.len() > 0,
        has_rows_to_join::<R>(table.row_groups(), columns@),
    ensures
        items.worker_count() == table.worker_count(),
        forall|sent: Seq<Seq<RowsForWorker>>, is_finished: bool|
            sent.len() == items.worker_count() && #[trigger] items.can_send(sent, is_finished) ==> {
                let all = sent.flatten_alt();
                &&& forall|i: int|
                    0 <= i < all.len() ==> (#[trigger] all[i]).is_right(
                        table.worker_count() as int,
                    )
                &&& rows_of_items(all, R::other_rows_in()) == Multiset::<Row>::empty()
                &&& is_finished ==> rows_of_items(all, R::rows_in()) == rows_with_columns(
                    table.row_groups(),
                    columns@,
                ).filter(has_key())
            },
{
    let ghost row_groups = table.row_groups();
    let ghost scanned = rows_with_columns(row_groups, columns@);
    let worker_count = table.count_workers();
    proof {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i
                < row_groups[row_group].len() implies has_columns(
            #[trigger] row_groups[row_group][i],
            columns@,
        ) by {
        }
    }
    let batches = scan_table(table, columns);
    let ghost definitions = splitting::<R>(worker_count as nat);
    let mut splitters: Vec<VerifiedOperatorFactory<SplitByKey<T::Batch, R>>> = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            splitters.len() == worker,
            definitions == splitting::<R>(worker_count as nat),
            forall|w: int|
                0 <= w < splitters.len() ==> (#[trigger] splitters[w]).creates(definitions[w]),
    {
        splitters.push(VerifiedOperatorFactory::from_operator(SplitByKey::create(worker_count)));
    }
    let channels = batches.stealable_fifo();
    proof {
        assert forall|
            sent: Seq<Seq<LocatedBatch<T::Batch>>>,
            received: Seq<Seq<LocatedBatch<T::Batch>>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && batches.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            LocatedBatch<T::Batch>,
            RowsForWorker,
        >::accepts(&definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_rows_were_scanned(sent, received, scanned, w, i);
            scanned_rows_are_readable::<R>(row_groups, columns@);
        }
    }
    let items = batches.chain(channels, splitters, Ghost(definitions));
    proof {
        assert forall|sent: Seq<Seq<RowsForWorker>>, is_finished: bool|
            sent.len() == worker_count && #[trigger] items.can_send(sent, is_finished) implies {
            let all = sent.flatten_alt();
            &&& forall|i: int|
                0 <= i < all.len() ==> (#[trigger] all[i]).is_right(worker_count as int)
            &&& rows_of_items(all, R::other_rows_in()) == Multiset::<Row>::empty()
            &&& is_finished ==> rows_of_items(all, R::rows_in()) == scanned.filter(has_key())
        } by {
            let (batches_sent, received) = choose|
                batches_sent: Seq<Seq<LocatedBatch<T::Batch>>>,
                received: Seq<Seq<LocatedBatch<T::Batch>>>,
            |
                {
                    &&& batches_sent.len() == worker_count
                    &&& #[trigger] batches.can_send(batches_sent, is_finished)
                    &&& #[trigger] channels.can_deliver(batches_sent, received, is_finished)
                    &&& operators_can_send(definitions, received, sent, is_finished)
                };
            assert(arrives_at_any_worker(batches_sent, received, is_finished));
            all_rows_are_split::<T::Batch, R>(batches_sent, received, sent, is_finished);
        }
    }
    items
}

} // verus!
