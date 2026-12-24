//! A step that works on one batch over several turns, as the page decoder does.

use crate::batch::Batch;
#[cfg(verus_only)]
use crate::row_bags::rows_at;
use crate::step::{Sender, SendsRows, Step, Taken};
#[cfg(verus_only)]
use crate::step::{StepDefinition, all_rows, sent_between};
#[cfg(verus_only)]
use crate::value::Row;
use vstd::prelude::*;

verus! {

/// Sends each batch in pieces of at most `piece_rows` rows, one a turn.
pub struct SplitRows<B: Batch> {
    piece_rows: u32,
    /// The batch being split, and how many of its rows were sent.
    active: Option<(B, u32)>,
    taken: Ghost<Option<Taken<B, B>>>,
}

impl<B: Batch> SplitRows<B> {
    pub fn create(piece_rows: u32) -> (step: Self)
        requires
            piece_rows > 0,
        ensures
            step.invariant(),
            step.current() is None,
    {
        SplitRows { piece_rows, active: None, taken: Ghost(None) }
    }

    /// Sends the next piece of the active batch.
    fn send_piece<S: Sender<B>>(&mut self, sender: &mut S)
        requires
            old(self).invariant(),
            old(self).active is Some,
        ensures
            final(self).invariant(),
            final(sender).identity() == old(sender).identity(),
            final(sender).sent().len() == old(sender).sent().len() + 1,
            old(sender).sent().is_prefix_of(final(sender).sent()),
            final(self).current() == Some(
                Taken {
                    item: old(self).current().unwrap().item,
                    sent: old(self).current().unwrap().sent + sent_between(
                        old(sender).sent(),
                        final(sender).sent(),
                    ),
                },
            ),
    {
        let ghost before = self.taken@.unwrap();
        let ghost sent_before = sender.sent();
        let Some((batch, start)) = self.active.take() else {
            return ;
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
        let piece = batch.select_rows(&positions);
        sender.send(piece);
        self.taken = Ghost(Some(Taken { item: before.item, sent: before.sent.push(piece) }));
        proof {
            let rows = |batches: Seq<B>| batches.map_values(|batch: B| batch.rows());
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
    }
}

impl<B: Batch> Step<B, B, SendsRows<B>> for SplitRows<B> {
    open spec fn definition(&self) -> SendsRows<B> {
        SendsRows { domain: |batch: B| true, rows_of: |batch: B| batch.rows() }
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.piece_rows > 0
        &&& match (self.active, self.taken@) {
            (Some((batch, start)), Some(taken)) => {
                &&& start <= batch.rows().len()
                &&& batch.rows() == taken.item.rows()
                &&& all_rows(taken.sent) == batch.rows().take(start as int)
            },
            (Some(_), None) => false,
            (None, Some(taken)) => all_rows(taken.sent) == taken.item.rows(),
            (None, None) => true,
        }
    }

    closed spec fn current(&self) -> Option<Taken<B, B>> {
        self.taken@
    }

    closed spec fn is_ready(&self) -> bool {
        self.active is None
    }

    proof fn sends_what_is_defined(&self) {
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.active.is_none()
    }

    fn consume<S: Sender<B>>(&mut self, batch: B, sender: &mut S) {
        self.taken = Ghost(Some(Taken { item: batch, sent: Seq::empty() }));
        self.active = Some((batch, 0));
        proof {
            assert(all_rows(Seq::<B>::empty()) =~= batch.rows().take(0));
        }
        self.send_piece(sender);
        proof {
            let sent = sent_between(old(sender).sent(), sender.sent());
            assert(Seq::<B>::empty() + sent =~= sent);
        }
    }

    fn run<S: Sender<B>>(&mut self, sender: &mut S) -> bool {
        if self.active.is_none() {
            proof {
                nothing_was_sent(self.taken@, sender.sent());
            }
            return false;
        }
        self.send_piece(sender);
        true
    }

    fn finish<S: Sender<B>>(&mut self, sender: &mut S) -> bool {
        proof {
            nothing_was_sent(self.taken@, sender.sent());
        }
        self.active.is_none()
    }
}

proof fn nothing_was_sent<B>(taken: Option<Taken<B, B>>, sent: Seq<B>)
    ensures
        taken matches Some(taken) ==> taken.sent + sent_between(sent, sent) == taken.sent,
{
    if let Some(taken) = taken {
        assert(taken.sent + sent_between(sent, sent) =~= taken.sent);
    }
}

} // verus!
