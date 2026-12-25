//! The operator that sends the rows of a table to the workers of their keys.

use super::super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::super::scan_table::rows_in;
use super::keyed_rows::{RowToJoin, RowsForWorker};
#[cfg(verus_only)]
use super::keyed_rows::{are_rows_for, is_row_for, view_rows};
#[cfg(verus_only)]
use crate::facts::arrivals::taking_in_and_sending_goes_on;
#[cfg(verus_only)]
use crate::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
use crate::pipeline::batch::Batch;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{items_sent, items_taken, nothing_was_sent, sent_between};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use std::marker::PhantomData;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A row without a key has no match.
pub open spec fn has_key() -> spec_fn(Row) -> bool {
    |row: Row| row[0] != Value::Null
}

/// The rows of a batch that can have a match.
pub open spec fn rows_with_key<B: Batch>() -> spec_fn(LocatedBatch<B>) -> Rows {
    |batch: LocatedBatch<B>| rows_in::<B>()(batch).filter(has_key())
}

/// Sends every row that has a key once.
pub ghost struct SplitByKeyDefinition<R> {
    pub worker_count: int,
    pub table: PhantomData<R>,
}

impl<B: Batch, R: RowToJoin> OperatorDefinition<LocatedBatch<B>, RowsForWorker> for SplitByKeyDefinition<R> {
    open spec fn accepts(&self, earlier: Seq<LocatedBatch<B>>, item: LocatedBatch<B>) -> bool {
        forall|i: int|
            0 <= i < item.batch.rows().len() ==> R::is_readable(#[trigger] item.batch.rows()[i])
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<LocatedBatch<B>, RowsForWorker>>,
        is_finished: bool,
    ) -> bool {
        are_split_rows::<R>(
            items_sent(history),
            rows_of_items(items_taken(history), rows_with_key::<B>()),
            self.worker_count,
        )
    }
}

/// Whether `items` have the rows `rows` of one table and none of the other.
pub open spec fn are_split_rows<R: RowToJoin>(
    items: Seq<RowsForWorker>,
    rows: Rows,
    worker_count: int,
) -> bool {
    &&& forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).is_right(worker_count)
    &&& rows_of_items(items, R::rows_in()) == rows
    &&& rows_of_items(items, R::other_rows_in()) == Multiset::<Row>::empty()
}

pub struct SplitByKey<B: Batch, R: RowToJoin> {
    worker_count: usize,
    table: PhantomData<R>,
    history: Ghost<Seq<Taken<LocatedBatch<B>, RowsForWorker>>>,
}

spec fn rows_in_part<R: RowToJoin>() -> spec_fn(Vec<R>) -> Rows {
    |part: Vec<R>| view_rows(part@).to_multiset()
}

/// Whether part `w` has only rows for worker `w`.
spec fn are_parts<R: RowToJoin>(parts: Seq<Vec<R>>, worker_count: int) -> bool {
    forall|w: int|
        0 <= w < parts.len() ==> are_rows_for(
            rows_in_part::<R>()(#[trigger] parts[w]),
            w,
            worker_count,
        )
}

/// Splits the rows of a batch into a part for each worker.
fn split_rows<B: Batch, R: RowToJoin>(batch: &B, worker_count: usize) -> (parts: Vec<Vec<R>>)
    requires
        worker_count > 0,
        forall|i: int| 0 <= i < batch.rows().len() ==> R::is_readable(#[trigger] batch.rows()[i]),
    ensures
        parts.len() == worker_count,
        are_parts(parts@, worker_count as int),
        rows_of_items(parts@, rows_in_part::<R>()) == batch.rows().to_multiset().filter(has_key()),
{
    let ghost rows = batch.rows();
    let mut parts: Vec<Vec<R>> = Vec::with_capacity(worker_count);
    for worker in 0..worker_count
        invariant
            parts.len() == worker,
            rows_of_items(parts@, rows_in_part::<R>()) == Multiset::<Row>::empty(),
            are_parts(parts@, worker_count as int),
    {
        let ghost before = parts@;
        let part: Vec<R> = Vec::new();
        assert(view_rows(part@) =~= Seq::empty());
        parts.push(part);
        assert(parts@.drop_last() =~= before);
        assert(rows_of_items(parts@, rows_in_part::<R>()) =~= Multiset::empty());
    }
    let row_count = batch.count_rows();
    assert(rows.take(0).to_multiset().filter(has_key()) =~= Multiset::empty());
    for i in 0..row_count
        invariant
            worker_count > 0,
            rows == batch.rows(),
            row_count == rows.len(),
            forall|i: int| 0 <= i < rows.len() ==> R::is_readable(#[trigger] rows[i]),
            parts.len() == worker_count,
            are_parts(parts@, worker_count as int),
            rows_of_items(parts@, rows_in_part::<R>()) == rows.take(i as int).to_multiset().filter(
                has_key(),
            ),
    {
        let ghost row = rows[i as int];
        let ghost before = parts@;
        assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
        let Some(keyed) = R::read(batch, i) else {
            assert(rows.take(i + 1).to_multiset().filter(has_key()) =~= rows.take(
                i as int,
            ).to_multiset().filter(has_key()));
            continue;
        };
        proof {
            keyed.starts_with_key();
        }
        let worker = (keyed.read_key() as u64 % worker_count as u64) as usize;
        let ghost part = parts@[worker as int]@;
        parts[worker].push(keyed);
        proof {
            let more = Multiset::singleton(row);
            assert(view_rows(part.push(keyed)) =~= view_rows(part).push(row));
            assert(rows_in_part::<R>()(parts@[worker as int]) =~= rows_in_part::<R>()(
                before[worker as int],
            ).add(more));
            one_item_gets_more(before, parts@, worker as int, rows_in_part::<R>(), more);
            assert(rows_of_items(parts@, rows_in_part::<R>()) =~= rows.take(
                i + 1,
            ).to_multiset().filter(has_key()));
            assert forall|w: int| 0 <= w < parts.len() implies are_rows_for(
                rows_in_part::<R>()(#[trigger] parts[w]),
                w,
                worker_count as int,
            ) by {
                assert(are_rows_for(rows_in_part::<R>()(before[w]), w, worker_count as int));
                assert(is_row_for(row, worker as int, worker_count as int));
            }
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    parts
}

impl<B: Batch, R: RowToJoin> SplitByKey<B, R> {
    pub fn create(worker_count: usize) -> (operator: Self)
        requires
            worker_count > 0,
        ensures
            operator.invariant(),
            operator.definition() == (SplitByKeyDefinition::<R> {
                worker_count: worker_count as int,
                table: PhantomData,
            }),
            operator.history() == Seq::<Taken<LocatedBatch<B>, RowsForWorker>>::empty(),
    {
        let operator = SplitByKey { worker_count, table: PhantomData, history: Ghost(Seq::empty()) };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

impl<B: Batch, R: RowToJoin> VerifiedOperator<LocatedBatch<B>, RowsForWorker, SplitByKeyDefinition<R>> for SplitByKey<
    B,
    R,
> {
    closed spec fn definition(&self) -> SplitByKeyDefinition<R> {
        SplitByKeyDefinition { worker_count: self.worker_count as int, table: PhantomData }
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.worker_count > 0
        &&& OperatorDefinition::<LocatedBatch<B>, RowsForWorker>::allows(
            &self.definition(),
            self.history@,
            true,
        )
    }

    closed spec fn history(&self) -> Seq<Taken<LocatedBatch<B>, RowsForWorker>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }

    proof fn sends_what_is_defined(&self) {
    }

    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume<S: Sender<RowsForWorker>>(
        &mut self,
        located: LocatedBatch<B>,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost worker_count = self.worker_count as int;
        let ghost rows = rows_with_key::<B>()(located);
        let mut parts = split_rows::<B, R>(&located.batch, self.worker_count);
        let ghost mut sent = Seq::<RowsForWorker>::empty();
        assert(rows_of_items(sent, R::rows_in()).add(
            rows_of_items(parts@, rows_in_part::<R>()),
        ) =~= rows);
        while let Some(part) = parts.pop()
            invariant
                worker_count == self.worker_count,
                *self == before,
                parts.len() <= worker_count,
                are_parts(parts@, worker_count),
                sender.identity() == old(sender).identity(),
                sender.sent() == sent_before + sent,
                are_split_rows::<R>(sent, rows_of_items(sent, R::rows_in()), worker_count),
                rows_of_items(sent, R::rows_in()).add(rows_of_items(parts@, rows_in_part::<R>()))
                    == rows,
            ensures
                parts.len() == 0,
            decreases parts.len(),
        {
            let ghost parts_before = parts@.push(part);
            assert(parts_before.drop_last() =~= parts@);
            assert(parts_before.last() == part);
            assert(are_parts(parts@, worker_count)) by {
                assert forall|w: int| 0 <= w < parts.len() implies are_rows_for(
                    rows_in_part::<R>()(#[trigger] parts[w]),
                    w,
                    worker_count,
                ) by {
                    assert(parts[w] == parts_before[w]);
                }
            }
            let ghost part_rows = rows_in_part::<R>()(part);
            assert(are_rows_for(part_rows, parts.len() as int, worker_count));
            if part.is_empty() {
                assert(view_rows(part@) =~= Seq::empty());
                assert(part_rows =~= Multiset::empty());
                assert(rows_of_items(sent, R::rows_in()).add(
                    rows_of_items(parts@, rows_in_part::<R>()),
                ) =~= rows);
                continue;
            }
            let item = R::send_to(parts.len(), part);
            sender.send(item)?;
            proof {
                R::one_table_and_the_other(item, worker_count);
                let sent_earlier = sent;
                sent = sent.push(item);
                assert(sent.drop_last() =~= sent_earlier);
                assert(sender.sent() =~= sent_before + sent);
                assert(rows_of_items(sent, R::other_rows_in()) =~= Multiset::empty());
                assert(rows_of_items(sent, R::rows_in()).add(
                    rows_of_items(parts@, rows_in_part::<R>()),
                ) =~= rows);
            }
        }
        self.history = Ghost(before.history@.push(Taken { item: located, sent }));
        proof {
            assert(rows_of_items(parts@, rows_in_part::<R>()) == Multiset::<Row>::empty());
            assert(rows_of_items(sent, R::rows_in()) =~= rows);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before.history@, located, sent);
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            rows_of_both(sent_earlier, sent, R::rows_in());
            rows_of_both(sent_earlier, sent, R::other_rows_in());
            assert(taken.push(located).drop_last() =~= taken);
            assert(rows_of_items(sent_earlier + sent, R::other_rows_in()) =~= Multiset::empty());
            assert(rows_of_items(sent_earlier + sent, R::rows_in()) =~= rows_of_items(
                taken.push(located),
                rows_with_key::<B>(),
            ));
        }
        Ok(())
    }

    fn run<S: Sender<RowsForWorker>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<RowsForWorker>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

} // verus!
