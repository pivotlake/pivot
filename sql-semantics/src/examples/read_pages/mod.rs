//! An operator that decodes the pages of a scan itself. It takes the place of pivot's decoder in
//! the chain, and gives that the ranges with pages that it cannot read.

pub mod columns;
pub mod plain_values;
pub mod ranges;
pub mod row_groups;
pub mod table;

use self::ranges::read_range;
#[cfg(verus_only)]
use self::ranges::types_of;
#[cfg(verus_only)]
use crate::facts::arrivals::rows_of_two_lists;
use crate::pipeline::batch::Batch;
use crate::pipeline::collected_items::CollectedItems;
#[cfg(verus_only)]
use crate::pipeline::collected_items::all_was_collected;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    self, OperatorDefinition, SenderSpec, UnarySpec, all_rows, can_say_ready, continue_history,
    is_proved, nothing_was_sent, sends_rows, sent_between,
};
use crate::pipeline::operator::{Taken, create_error};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::scan::scan_operators::{RowsToDecode, decoder_is_proved, decodes_ranges};
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult, WorkStatus,
};
use parquet_engine::{DecodeRange, Decoder, DecoderFactory, WorkerAllocator};
use planner::types::Type;
use std::sync::Arc;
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

/// Whether all that was sent are rows of the range in columns of `types`, and the last
/// `rows_left` are missing.
spec fn is_part_of_range(
    taken: Taken<DecodeRange, RecordBatch>,
    types: Seq<Type>,
    rows_left: int,
) -> bool {
    let Taken { item: range, sent } = taken;
    let rows = all_rows(sent);
    &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == types
    &&& rows.is_prefix_of(range.requested_rows())
    &&& rows.len() + rows_left == range.requested_rows().len()
}

pub struct ReadPages {
    column_types: Vec<Type>,
    allocator: SlabAllocator,
    /// Decodes the ranges that are not read here.
    decoder: Decoder,
    /// How many rows it still has to send of the last range.
    rows_left: usize,
    history: Ghost<Seq<Taken<DecodeRange, RecordBatch>>>,
}

/// Sends all `batches`, and returns how many rows they have.
fn send_batches(batches: Vec<RecordBatch>, sender: &mut dyn Sender<RecordBatch>) -> (result:
    UnaryResult<usize>)
    ensures
        result matches Ok(row_count) ==> {
            &&& final(sender).sent() == old(sender).sent() + batches@
            &&& row_count == all_rows(batches@).len()
        },
{
    let ghost before = sender.sent();
    let mut row_count: usize = 0;
    proof {
        assert(batches@.take(0) =~= Seq::empty());
        assert(before + batches@.take(0) =~= before);
    }
    for batch in iter: batches
        invariant
            iter.seq() == batches@,
            sender.sent() == before + batches@.take(iter.index() as int),
            row_count == all_rows(batches@.take(iter.index() as int)).len(),
    {
        let ghost earlier = batches@.take(iter.index() as int);
        proof {
            let rows = seq![batch].map_values(|batch: RecordBatch| batch.rows());
            assert(rows.drop_last() =~= Seq::empty());
            reveal_with_fuel(Seq::flatten_alt, 2);
            assert(all_rows(seq![batch]) =~= batch.rows());
            assert(batches@.take(iter.index() as int + 1) =~= earlier + seq![batch]);
            rows_of_two_lists(earlier, seq![batch]);
            assert((before + earlier).push(batch) =~= before + (earlier + seq![batch]));
        }
        let Some(more_rows) = row_count.checked_add(batch.count_rows() as usize) else {
            return Err(create_error("a range has more rows than there can be"));
        };
        row_count = more_rows;
        sender.send(batch)?;
    }
    proof {
        assert(batches@.take(batches@.len() as int) =~= batches@);
    }
    Ok(row_count)
}

impl ReadPages {
    pub closed spec fn decoder(&self) -> Decoder {
        self.decoder
    }

    pub closed spec fn rows_left(&self) -> nat {
        self.rows_left as nat
    }

    /// Only a worker can create one.
    fn create(column_types: Vec<Type>, decoder: Decoder) -> (operator: Self)
        requires
            decoder.invariant(),
            decoder.definition() == decodes_ranges(),
        ensures
            operator.invariant(),
            operator.definition() == decodes_ranges_with(column_types@),
            operator.history() == Seq::<Taken<DecodeRange, RecordBatch>>::empty(),
    {
        ReadPages {
            column_types,
            allocator: SlabAllocator::new(false),
            decoder,
            rows_left: 0,
            history: Ghost(Seq::empty()),
        }
    }

    /// Sends on what pivot's decoder sent since the last call. There was a range that it had rows
    /// left of.
    fn send_decoded(
        &mut self,
        batches: Vec<RecordBatch>,
        sender: &mut dyn Sender<RecordBatch>,
    ) -> (result: UnaryResult<()>)
        requires
            old(self).decoder.invariant(),
            old(self).decoder.definition() == decodes_ranges(),
            old(self).history@.len() > 0,
            old(self).decoder.history().len() > 0,
            old(self).has_parts(old(self).history@, old(self).rows_left as int),
            types_of(old(self).history@.last().item) == old(self).column_types@,
            old(self).decoder.history().last() == continue_history(
                old(self).history@,
                batches@,
            ).last(),
        ensures
            result is Ok ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& final(self).decoder == old(self).decoder
                &&& final(sender).sent() == old(sender).sent() + batches@
                &&& final(self).history() == continue_history(old(self).history(), batches@)
            },
    {
        let ghost earlier = self.history@;
        let ghost after = continue_history(earlier, batches@);
        let row_count = send_batches(batches, sender)?;
        if row_count > self.rows_left {
            return Err(create_error("a range has more rows than it says"));
        }
        self.rows_left -= row_count;
        self.history = Ghost(after);
        proof {
            decoder_is_proved();
            rows_of_two_lists(earlier.last().sent, batches@);
            let decoded = self.decoder.history();
            assert((self.decoder.definition().allows)(decoded, false));
            assert(decoded[decoded.len() - 1] == after.last());
            assert forall|i: int| 0 <= i < after.len() - 1 implies is_part_of_range(
                #[trigger] after[i],
                self.column_types@,
                0,
            ) by {
                assert(after[i] == earlier[i]);
            }
        }
        Ok(())
    }

    /// Whether only the last range has rows left, and how many.
    spec fn has_parts(
        &self,
        history: Seq<Taken<DecodeRange, RecordBatch>>,
        rows_left: int,
    ) -> bool {
        forall|i: int|
            0 <= i < history.len() ==> is_part_of_range(
                #[trigger] history[i],
                self.column_types@,
                if i == history.len() - 1 {
                    rows_left
                } else {
                    0
                },
            )
    }
}

#[cfg(verus_only)]
impl operator::UnarySpecImpl<DecodeRange, RecordBatch> for ReadPages {
    closed spec fn definition(&self) -> OperatorDefinition<DecodeRange, RecordBatch> {
        decodes_ranges_with(self.column_types@)
    }

    closed spec fn invariant(&self) -> bool {
        let history = self.history@;
        &&& self.decoder.invariant()
        &&& self.decoder.definition() == decodes_ranges()
        &&& self.has_parts(history, self.rows_left as int)
        &&& self.rows_left > 0 ==> {
            &&& history.len() > 0
            &&& self.decoder.history().len() > 0
            &&& self.decoder.history().last() == history.last()
            &&& types_of(history.last().item) == self.column_types@
        }
    }

    closed spec fn history(&self) -> Seq<Taken<DecodeRange, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.rows_left == 0 && self.decoder.is_ready()
    }
}

impl Unary<DecodeRange, RecordBatch> for ReadPages {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).rows_left() == 0 && can_say_ready::<
                DecodeRange,
                RecordBatch,
                Decoder,
            >(old(self).decoder(), is_ready, final(self).decoder()),
    {
        if self.rows_left > 0 {
            return false;
        }
        self.decoder.ready_for_more_work()
    }

    fn consume(
        &mut self,
        range: DecodeRange,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost earlier = self.history@;
        let ghost sent_before = sender.sent();
        let ghost taken_in = range;
        let rows = range.rows_of_request();
        if rows.start == rows.end {
            range.decoded();
            self.history = Ghost(earlier.push(Taken { item: taken_in, sent: Seq::empty() }));
            proof {
                nothing_was_sent(earlier, sent_before);
                assert(all_rows(Seq::empty()) =~= Seq::empty()) by {
                    let none = Seq::<RecordBatch>::empty();
                    assert(none.map_values(|batch: RecordBatch| batch.rows()) =~= Seq::empty());
                }
                assert(sent_between(sent_before, sender.sent()) =~= Seq::empty());
            }
            return Ok(());
        }
        let read = read_range(&mut self.allocator, &range, &self.column_types)?;
        if let Some(batch) = read {
            range.decoded();
            sender.send(batch)?;
            self.history = Ghost(earlier.push(Taken { item: taken_in, sent: seq![batch] }));
            proof {
                let rows = seq![batch].map_values(|batch: RecordBatch| batch.rows());
                assert(rows.drop_last() =~= Seq::empty());
                reveal_with_fuel(Seq::flatten_alt, 2);
                assert(all_rows(seq![batch]) =~= batch.rows());
                assert(sent_between(sent_before, sender.sent()) =~= seq![batch]);
            }
            return Ok(());
        }
        let mut collected = CollectedItems { items: Vec::new() };
        self.decoder.consume(range, &mut collected, io)?;
        self.rows_left = (rows.end - rows.start) as usize;
        self.history = Ghost(earlier.push(Taken { item: taken_in, sent: Seq::empty() }));
        proof {
            let sent = collected.items@;
            all_was_collected(sent);
            let none = Seq::<RecordBatch>::empty();
            assert(none.map_values(|batch: RecordBatch| batch.rows()) =~= Seq::empty());
            assert(all_rows(none) =~= Seq::empty());
            assert(none + sent =~= sent);
            assert(continue_history(self.history@, sent) =~= earlier.push(
                Taken { item: taken_in, sent },
            ));
        }
        self.send_decoded(collected.items, sender)?;
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= collected.items@);
        }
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
        if self.rows_left == 0 {
            return Ok(WorkStatus::Pending);
        }
        let ghost sent_before = sender.sent();
        let mut collected = CollectedItems { items: Vec::new() };
        let status = self.decoder.run(&mut collected, io)?;
        proof {
            all_was_collected(collected.items@);
        }
        self.send_decoded(collected.items, sender)?;
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= collected.items@);
        }
        Ok(status)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result matches Ok(is_done) ==> is_done ==> final(self).rows_left() == 0,
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.rows_left == 0 {
            return Ok(true);
        }
        let ghost sent_before = sender.sent();
        let mut collected = CollectedItems { items: Vec::new() };
        let is_done = self.decoder.finish(&mut collected)?;
        proof {
            all_was_collected(collected.items@);
        }
        self.send_decoded(collected.items, sender)?;
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= collected.items@);
        }
        if is_done && self.rows_left > 0 {
            return Err(create_error("a range has less rows than it says"));
        }
        Ok(is_done)
    }
}

pub proof fn read_pages_is_proved()
    ensures
        is_proved::<DecodeRange, RecordBatch, ReadPages>(),
{
    decoder_is_proved();
    assert forall|operator: ReadPages, is_finished: bool|
        #![trigger (operator.definition().allows)(operator.history(), is_finished)]
        operator.invariant() && (is_finished ==> operator.rows_left == 0) implies (
    operator.definition().allows)(operator.history(), is_finished) by {
        let history = operator.history@;
        assert forall|i: int| 0 <= i < history.len() implies {
            let Taken { item: range, sent } = #[trigger] history[i];
            &&& forall|j: int|
                0 <= j < sent.len() ==> (#[trigger] sent[j]).column_types()
                    == operator.column_types@
            &&& all_rows(sent) == range.requested_rows() || all_rows(sent).is_prefix_of(
                range.requested_rows(),
            ) && i == history.len() - 1 && !is_finished
        } by {
            let Taken { item: range, sent } = history[i];
            if all_rows(sent).len() == range.requested_rows().len() {
                assert(all_rows(sent) =~= range.requested_rows());
            }
        }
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
        let decoder = DecoderFactory {
            batch_size: 8192,
            add_row_group_metadata: false,
            drop_failing_rows: false,
            allocator: Arc::new(WorkerAllocator::new()),
        };
        let Built { inner, evictor } = decoder.build_unary(context);
        Built { inner: ReadPages::create(self.column_types, inner), evictor }
    }
}

} // verus!
