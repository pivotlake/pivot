//! An operator that decodes the pages of a scan itself. It takes the place of pivot's decoder in
//! the chain.

pub mod column_readers;
pub mod column_writers;
pub mod columns;
pub mod dictionaries;
pub mod held_values;
pub mod open_page;
pub mod page_values;
pub mod ranges;
pub mod row_groups;
pub mod table;
pub mod value_reader;
pub mod variants;

use self::ranges::{KeptParts, read_rows};
#[cfg(verus_only)]
use self::ranges::{are_all_valid, types_of};
#[cfg(verus_only)]
use crate::facts::arrivals::rows_of_two_lists;
#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::Taken;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    self, OperatorDefinition, SenderSpec, UnarySpec, all_rows, is_proved, nothing_was_sent,
    sends_rows, sent_between,
};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::scan::scan_operators::RowsToDecode;
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult, WorkStatus,
};
use parquet_engine::DecodeRange;
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Whether the columns of the range have `types`. If it has no rows, that does not matter.
pub open spec fn has_rows_of_types(range: DecodeRange, types: Seq<Type>) -> bool {
    range.requested_rows().len() > 0 ==> types_of(range) == types
}

/// Sends the rows of each range, whose columns have `types`.
pub open spec fn decodes_ranges_with(types: Seq<Type>) -> OperatorDefinition<
    DecodeRange,
    RecordBatch,
> {
    sends_rows(
        |range: DecodeRange| has_rows_of_types(range, types),
        |range: DecodeRange| range.requested_rows(),
        |range: DecodeRange| types,
    )
}

/// Whether what was sent are the rows of the range in columns of `types`.
spec fn has_rows_of_range(taken: Taken<DecodeRange, RecordBatch>, types: Seq<Type>) -> bool {
    let Taken { item: range, sent } = taken;
    &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == types
    &&& all_rows(sent) == range.requested_rows()
}

pub struct ReadPages {
    column_types: Vec<Type>,
    /// What is kept of each column for the next range.
    kept: Vec<KeptParts>,
    allocator: SlabAllocator,
    history: Ghost<Seq<Taken<DecodeRange, RecordBatch>>>,
}

impl ReadPages {
    /// Only a worker can create one.
    fn create(column_types: Vec<Type>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == decodes_ranges_with(column_types@),
            operator.history() == Seq::<Taken<DecodeRange, RecordBatch>>::empty(),
    {
        let mut kept: Vec<KeptParts> = Vec::new();
        for column in 0..column_types.len()
            invariant
                kept.len() == column,
                are_all_valid(kept@),
        {
            kept.push(KeptParts::create());
        }
        ReadPages {
            column_types,
            kept,
            allocator: SlabAllocator::new(false),
            history: Ghost(Seq::empty()),
        }
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<DecodeRange, RecordBatch> for ReadPages {
    closed spec fn definition(&self) -> OperatorDefinition<DecodeRange, RecordBatch> {
        decodes_ranges_with(self.column_types@)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.kept.len() == self.column_types.len()
        &&& are_all_valid(self.kept@)
        &&& forall|i: int|
            0 <= i < self.history@.len() ==> has_rows_of_range(
                #[trigger] self.history@[i],
                self.column_types@,
            )
    }

    closed spec fn history(&self) -> Seq<Taken<DecodeRange, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<DecodeRange, RecordBatch> for ReadPages {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        range: DecodeRange,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost sent_before = sender.sent();
        let ghost types = self.column_types@;
        let ghost mut sent = Seq::<RecordBatch>::empty();
        let rows = range.rows_of_request();
        let row_count = (rows.end - rows.start) as usize;
        let mut start = 0;
        proof {
            assert(all_rows(sent) =~= Seq::empty()) by {
                assert(sent.map_values(|batch: RecordBatch| batch.rows()) =~= Seq::empty());
            }
            assert(sent_before + sent =~= sent_before);
        }
        while start < row_count
            invariant
                start <= row_count == range.requested_rows().len(),
                has_rows_of_types(range, types),
                self.column_types@ == types,
                self.kept.len() == types.len(),
                are_all_valid(self.kept@),
                self.history@ == old(self).history@,
                sender.sent() == sent_before + sent,
                forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == types,
                all_rows(sent) == range.requested_rows().take(start as int),
            decreases row_count - start,
        {
            let left = row_count - start;
            let count = if left < MAX_NEW_ROWS {
                left
            } else {
                MAX_NEW_ROWS
            };
            let batch = read_rows(
                &mut self.allocator,
                &mut self.kept,
                &range,
                &self.column_types,
                start,
                count,
            )?;
            sender.send(batch)?;
            proof {
                let one = seq![batch];
                assert(all_rows(one) =~= batch.rows()) by {
                    let rows = one.map_values(|batch: RecordBatch| batch.rows());
                    assert(rows.drop_last() =~= Seq::empty());
                    reveal_with_fuel(Seq::flatten_alt, 2);
                }
                rows_of_two_lists(sent, one);
                assert((sent_before + sent).push(batch) =~= sent_before + (sent + one));
                assert(range.requested_rows().take(start + count) =~= range.requested_rows().take(
                    start as int,
                ) + batch.rows());
                sent = sent + one;
            }
            start += count;
        }
        self.history = Ghost(self.history@.push(Taken { item: range, sent }));
        proof {
            assert(range.requested_rows().take(row_count as int) =~= range.requested_rows());
            assert(sent_between(sent_before, sender.sent()) =~= sent);
        }
        range.decoded();
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> UnaryResult<bool> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

pub proof fn read_pages_is_proved()
    ensures
        is_proved::<DecodeRange, RecordBatch, ReadPages>(),
{
    assert forall|operator: ReadPages, is_finished: bool|
        #![trigger (operator.definition().allows)(operator.history(), is_finished)]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        is_finished,
    ) by {
        let history = operator.history@;
        assert forall|i: int| 0 <= i < history.len() implies has_rows_of_range(
            #[trigger] history[i],
            operator.column_types@,
        ) by {}
    }
}

/// Creates a `ReadPages` for ranges whose columns have `column_types`. The ranges need their
/// dictionary pages, see `RangeCutterFactory::keep_dictionary_pages`.
pub struct ReadPagesFactory {
    pub column_types: Vec<Type>,
}

#[cfg(verus_only)]
impl operator::UnaryFactorySpecImpl<DecodeRange, RecordBatch> for ReadPagesFactory {
    open spec fn definition(&self) -> OperatorDefinition<DecodeRange, RecordBatch> {
        decodes_ranges_with(self.column_types@)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<DecodeRange, RecordBatch> for ReadPagesFactory {
    type Unary = ReadPages;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<ReadPages> {
        Built { inner: ReadPages::create(self.column_types), evictor: None }
    }
}

} // verus!
