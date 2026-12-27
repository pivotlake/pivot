//! The operator that sends the rows of a table to the workers of their keys.

#[cfg(verus_only)]
use super::super::scan_table::rows_in;
use super::keyed_rows::{KeyedRow, RowsForWorker};
#[cfg(verus_only)]
use super::keyed_rows::{are_read_from, are_rows_for, is_row_for, rows_in_item, view_rows};
#[cfg(verus_only)]
use crate::facts::arrivals::taking_in_and_sending_goes_on;
#[cfg(verus_only)]
use crate::facts::row_bags::{one_item_gets_more, rows_of_both, rows_of_items};
#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{items_sent, items_taken, nothing_was_sent, sent_between};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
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
pub open spec fn rows_with_key() -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| rows_in()(batch).filter(has_key())
}

/// Sends every row that has a key once.
pub ghost struct SplitByKeyDefinition<R> {
    pub worker_count: int,
    pub table: PhantomData<R>,
}

impl<R: KeyedRow> OperatorDefinition<RecordBatch, RowsForWorker<R>> for SplitByKeyDefinition<R> {
    open spec fn accepts(&self, earlier: Seq<RecordBatch>, item: RecordBatch) -> bool {
        &&& item.column_types() == R::row_types()
        &&& forall|i: int|
            0 <= i < item.rows().len() ==> R::is_readable(#[trigger] item.rows()[i])
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<RecordBatch, RowsForWorker<R>>>,
        is_finished: bool,
    ) -> bool {
        are_split_rows::<R>(
            items_sent(history),
            rows_of_items(items_taken(history), rows_with_key()),
            self.worker_count,
        )
    }
}

/// Whether `items` have the rows `rows`, each in an item for the worker of its key.
pub open spec fn are_split_rows<R: KeyedRow>(
    items: Seq<RowsForWorker<R>>,
    rows: Rows,
    worker_count: int,
) -> bool {
    &&& forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).is_right(worker_count)
    &&& rows_of_items(items, rows_in_item()) == rows
}

pub struct SplitByKey<R: KeyedRow> {
    worker_count: usize,
    table: PhantomData<R>,
    history: Ghost<Seq<Taken<RecordBatch, RowsForWorker<R>>>>,
}

spec fn rows_in_part<R: KeyedRow>() -> spec_fn(Vec<R>) -> Rows {
    |part: Vec<R>| view_rows(part@).to_multiset()
}

/// Whether part `w` has only rows for worker `w`.
spec fn are_parts<R: KeyedRow>(parts: Seq<Vec<R>>, worker_count: int) -> bool {
    forall|w: int|
        0 <= w < parts.len() ==> are_rows_for(
            rows_in_part::<R>()(#[trigger] parts[w]),
            w,
            worker_count,
        )
}

/// Splits the rows of a batch into a part for each worker.
fn split_rows<R: KeyedRow>(batch: &RecordBatch, worker_count: usize) -> (parts: Vec<Vec<R>>)
    requires
        worker_count > 0,
        batch.column_types() == R::row_types(),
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
    let ghost mut count = 0;
    assert(rows.take(0).to_multiset().filter(has_key()) =~= Multiset::empty());
    for read in iter: R::read_all(batch)
        invariant
            worker_count > 0,
            are_read_from(iter.seq(), rows),
            count == iter.index@,
            parts.len() == worker_count,
            are_parts(parts@, worker_count as int),
            rows_of_items(parts@, rows_in_part::<R>()) == rows.take(count).to_multiset().filter(
                has_key(),
            ),
    {
        let ghost i = count;
        proof {
            count = count + 1;
        }
        let ghost row = rows[i];
        let ghost before = parts@;
        assert(rows.take(i + 1) =~= rows.take(i).push(row));
        let Some(keyed) = read else {
            assert(rows.take(i + 1).to_multiset().filter(has_key()) =~= rows.take(i).to_multiset().filter(has_key()));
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

impl<R: KeyedRow> SplitByKey<R> {
    pub fn create(worker_count: usize) -> (operator: Self)
        requires
            worker_count > 0,
        ensures
            operator.invariant(),
            operator.definition() == (SplitByKeyDefinition::<R> {
                worker_count: worker_count as int,
                table: PhantomData,
            }),
            operator.history() == Seq::<Taken<RecordBatch, RowsForWorker<R>>>::empty(),
    {
        let operator = SplitByKey { worker_count, table: PhantomData, history: Ghost(Seq::empty()) };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

impl<R: KeyedRow> VerifiedOperator<RecordBatch, RowsForWorker<R>, SplitByKeyDefinition<R>> for SplitByKey<R> {
    closed spec fn definition(&self) -> SplitByKeyDefinition<R> {
        SplitByKeyDefinition { worker_count: self.worker_count as int, table: PhantomData }
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.worker_count > 0
        &&& OperatorDefinition::<RecordBatch, RowsForWorker<R>>::allows(
            &self.definition(),
            self.history@,
            true,
        )
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RowsForWorker<R>>> {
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

    fn consume<S: Sender<RowsForWorker<R>>>(
        &mut self,
        batch: RecordBatch,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost worker_count = self.worker_count as int;
        let ghost rows = rows_with_key()(batch);
        let mut parts = split_rows::<R>(&batch, self.worker_count);
        let ghost mut sent = Seq::<RowsForWorker<R>>::empty();
        assert(rows_of_items(sent, rows_in_item()).add(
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
                are_split_rows::<R>(sent, rows_of_items(sent, rows_in_item()), worker_count),
                rows_of_items(sent, rows_in_item()).add(rows_of_items(parts@, rows_in_part::<R>()))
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
                assert(rows_of_items(sent, rows_in_item()).add(
                    rows_of_items(parts@, rows_in_part::<R>()),
                ) =~= rows);
                continue;
            }
            let item = RowsForWorker { worker: parts.len(), rows: part };
            sender.send(item)?;
            proof {
                let sent_earlier = sent;
                sent = sent.push(item);
                assert(sent.drop_last() =~= sent_earlier);
                assert(sender.sent() =~= sent_before + sent);
                assert(rows_of_items(sent, rows_in_item()).add(
                    rows_of_items(parts@, rows_in_part::<R>()),
                ) =~= rows);
            }
        }
        self.history = Ghost(before.history@.push(Taken { item: batch, sent }));
        proof {
            assert(rows_of_items(parts@, rows_in_part::<R>()) == Multiset::<Row>::empty());
            assert(rows_of_items(sent, rows_in_item()) =~= rows);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before.history@, batch, sent);
            let (taken, sent_earlier) = (items_taken(before.history@), items_sent(before.history@));
            rows_of_both(sent_earlier, sent, rows_in_item());
            assert(taken.push(batch).drop_last() =~= taken);
            assert(rows_of_items(sent_earlier + sent, rows_in_item()) =~= rows_of_items(
                taken.push(batch),
                rows_with_key(),
            ));
        }
        Ok(())
    }

    fn run<S: Sender<RowsForWorker<R>>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<RowsForWorker<R>>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

} // verus!
