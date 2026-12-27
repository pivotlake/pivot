//! An operator that works on one batch over several turns, as the page decoder does.

#[cfg(verus_only)]
use crate::facts::row_bags::rows_at;
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::operator;
use crate::pipeline::operator::Taken;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, continue_history, is_proved,
    nothing_was_sent, sends_rows, sent_between,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::value::Row;
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use vstd::prelude::*;

verus! {

/// Sends each batch in pieces of at most `piece_rows` rows, one a turn.
pub struct SplitRows {
    allocator: SlabAllocator,
    piece_rows: u32,
    /// The batch being split, and how many of its rows were sent.
    active: Option<(RecordBatch, u32)>,
    history: Ghost<Seq<Taken<RecordBatch, RecordBatch>>>,
}

/// Whether the columns of all `pieces` have the types of those of `batch`.
spec fn have_the_types_of(pieces: Seq<RecordBatch>, batch: RecordBatch) -> bool {
    forall|j: int|
        0 <= j < pieces.len() ==> (#[trigger] pieces[j]).column_types() == batch.column_types()
}

impl SplitRows {
    pub fn create(piece_rows: u32) -> (operator: Self)
        requires
            piece_rows > 0,
        ensures
            operator.invariant(),
            operator.history() == Seq::<Taken<RecordBatch, RecordBatch>>::empty(),
    {
        SplitRows { allocator: SlabAllocator::new(false), piece_rows, active: None, history: Ghost(Seq::empty()) }
    }

    /// Sends the next piece of the active batch.
    fn send_piece(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).invariant(),
            old(self).active is Some,
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(sender).sent().len() == old(sender).sent().len() + 1
                &&& old(sender).sent().is_prefix_of(final(sender).sent())
                &&& final(self).history() == continue_history(
                    old(self).history(),
                    sent_between(old(sender).sent(), final(sender).sent()),
                )
            },
    {
        let ghost before = self.history@.last();
        let ghost sent_before = sender.sent();
        let Some((batch, start)) = self.active.take() else {
            return Ok(());
        };
        let row_count = batch.count_rows();
        let left = row_count - start;
        let end = if left > self.piece_rows { start + self.piece_rows } else { row_count };
        let mut positions: Vec<u32> = Vec::new();
        let mut row = start;
        while row < end
            invariant
                start <= row <= end,
                positions.len() == row - start,
                forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] == start + i,
            decreases end - row,
        {
            positions.push(row);
            row += 1;
        }
        let piece = batch.select_rows(&mut self.allocator, &positions)?;
        sender.send(piece)?;
        self.history = Ghost(continue_history(self.history@, seq![piece]));
        proof {
            let rows = |batches: Seq<RecordBatch>| batches.map_values(|batch: RecordBatch| batch.rows());
            assert(sent_between(sent_before, sender.sent()) =~= seq![piece]);
            assert(before.sent + seq![piece] =~= before.sent.push(piece));
            assert(rows(before.sent.push(piece)).drop_last() =~= rows(before.sent));
            assert(all_rows(before.sent.push(piece)) =~= all_rows(before.sent) + piece.rows());
            assert(all_rows(before.sent.push(piece)) =~= batch.rows().take(end as int));
            assert(batch.rows().take(row_count as int) =~= batch.rows());
        }
        if end < row_count {
            self.active = Some((batch, end));
        }
        Ok(())
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<RecordBatch, RecordBatch> for SplitRows {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, RecordBatch> {
        sends_rows(
            |batch: RecordBatch| true,
            |batch: RecordBatch| batch.rows(),
            |batch: RecordBatch| batch.column_types(),
        )
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.piece_rows > 0
        &&& forall|i: int|
            0 <= i < self.history@.len() ==> have_the_types_of(
                (#[trigger] self.history@[i]).sent,
                self.history@[i].item,
            )
        &&& forall|i: int|
            0 <= i < self.history@.len() - 1 ==> all_rows((#[trigger] self.history@[i]).sent)
                == self.history@[i].item.rows()
        &&& match self.active {
            Some((batch, start)) => {
                let taken = self.history@.last();
                &&& self.history@.len() > 0
                &&& start <= batch.rows().len()
                &&& batch.rows() == taken.item.rows()
                &&& batch.column_types() == taken.item.column_types()
                &&& all_rows(taken.sent) == batch.rows().take(start as int)
            },
            None => self.history@.len() > 0 ==> all_rows(self.history@.last().sent)
                == self.history@.last().item.rows(),
        }
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.active is None
    }
}

impl Unary<RecordBatch, RecordBatch> for SplitRows {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        self.active.is_none()
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost earlier = self.history@;
        self.history = Ghost(earlier.push(Taken { item: batch, sent: Seq::empty() }));
        self.active = Some((batch, 0));
        proof {
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= batch.rows().take(0));
        }
        self.send_piece(sender)?;
        proof {
            let sent = sent_between(old(sender).sent(), sender.sent());
            assert(Seq::<RecordBatch>::empty() + sent =~= sent);
            assert(self.history@ =~= earlier.push(Taken { item: batch, sent }));
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        if self.active.is_none() {
            proof {
                nothing_was_sent(self.history@, sender.sent());
            }
            return Ok(WorkStatus::Pending);
        }
        self.send_piece(sender)?;
        Ok(WorkStatus::Ran)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(self.active.is_none())
    }
}

pub proof fn split_rows_is_proved()
    ensures
        is_proved::<RecordBatch, RecordBatch, SplitRows>(),
{
}

} // verus!
