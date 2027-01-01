//! An operator that decodes the pages of a scan itself. It takes the place of pivot's decoder in
//! the chain.

pub mod column_readers;
pub mod column_writers;
pub mod columns;
pub mod dictionaries;
pub mod held_values;
pub mod object_rows;
pub mod open_page;
pub mod page_values;
pub mod picked_numbers;
pub mod picked_positions;
pub mod picked_rows;
pub mod ranges;
pub mod row_groups;
pub mod row_marks;
pub mod selected_rows;
pub mod stored_differences;
pub mod table;
pub mod text_stretches;
pub mod texts_after_lengths;
pub mod value_reader;
pub mod variant_nodes;
pub mod variants;

use self::column_readers::DecoderMemory;
use self::ranges::{KeptParts, read_rows};
#[cfg(verus_only)]
use self::ranges::{are_all_valid, types_of};
#[cfg(verus_only)]
use crate::facts::arrivals::rows_of_two_lists;
#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::operator::Taken;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    self, OperatorDefinition, SenderSpec, UnarySpec, all_rows, continue_history, is_continued,
    is_proved, nothing_was_sent, sends_rows, sent_between,
};
#[cfg(verus_only)]
use crate::scan::scan_operators::RowsToDecode;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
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

/// How many rows a batch has at most. The columns of a batch should fit in the cache of the worker,
/// but each batch also has a cost of its own.
const BATCH_LEN: usize = 16_384;

/// Whether what was sent are the first `row_count` rows of the range in columns of `types`.
spec fn has_first_rows(
    taken: Taken<DecodeRange, RecordBatch>,
    row_count: int,
    types: Seq<Type>,
) -> bool {
    let Taken { item: range, sent } = taken;
    &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == types
    &&& all_rows(sent) == range.requested_rows().take(row_count)
}

/// Whether what was sent are the rows of the range in columns of `types`.
spec fn has_all_rows(taken: Taken<DecodeRange, RecordBatch>, types: Seq<Type>) -> bool {
    has_first_rows(taken, taken.item.requested_rows().len() as int, types)
}

/// A range that has rows left to read.
struct OpenRange {
    range: DecodeRange,
    row_count: usize,
    /// How many rows were sent.
    done: usize,
}

impl OpenRange {
    spec fn is_valid(&self, types: Seq<Type>) -> bool {
        &&& self.done < self.row_count == self.range.requested_rows().len()
        &&& types_of(self.range) == types
    }
}

/// Sends one batch each time that it runs. So the memory of a batch is often free when it writes
/// the next one.
pub struct ReadPages {
    column_types: Vec<Type>,
    /// What is kept of each column for the next batch.
    kept: Vec<KeptParts>,
    last_schema: Option<SchemaRef>,
    memory: DecoderMemory,
    open: Option<OpenRange>,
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
            last_schema: None,
            memory: DecoderMemory::create(),
            open: None,
            history: Ghost(Seq::empty()),
        }
    }

    /// Whether the last range of `history` is `open`, and all rows of the others were sent.
    spec fn has_history(&self, history: Seq<Taken<DecodeRange, RecordBatch>>) -> bool {
        let types = self.column_types@;
        &&& self.open matches Some(open) ==> {
            &&& open.is_valid(types)
            &&& history.len() > 0
            &&& history.last().item == open.range
            &&& has_first_rows(history.last(), open.done as int, types)
        }
        &&& forall|i: int|
            0 <= i < history.len() && (self.open is None || i < history.len() - 1) ==> has_all_rows(
                #[trigger] history[i],
                types,
            )
    }

    /// Sends the next rows of the open range, if there is one. Returns whether there was one.
    fn send_batch(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        requires
            old(self).invariant(),
        ensures
            result matches Ok(was_open) ==> {
                &&& final(self).invariant()
                &&& final(self).definition() == old(self).definition()
                &&& is_continued(
                    old(self).history(),
                    final(self).history(),
                    old(sender).sent(),
                    final(sender).sent(),
                )
                &&& !was_open ==> final(self).open is None
            },
    {
        let ghost sent_before = sender.sent();
        let ghost history = self.history@;
        let Some(mut open) = self.open.take() else {
            proof {
                nothing_was_sent(history, sender.sent());
            }
            return Ok(false);
        };
        let left = open.row_count - open.done;
        let count = if left < BATCH_LEN {
            left
        } else {
            BATCH_LEN
        };
        let batch = read_rows(
            &mut self.memory,
            &mut self.kept,
            &mut self.last_schema,
            &open.range,
            &self.column_types,
            open.done,
            count,
        )?;
        sender.send(batch)?;
        let ghost done = open.done;
        open.done += count;
        proof {
            let types = self.column_types@;
            let rows = open.range.requested_rows();
            let one = seq![batch];
            assert(all_rows(one) =~= batch.rows()) by {
                let rows = one.map_values(|batch: RecordBatch| batch.rows());
                assert(rows.drop_last() =~= Seq::empty());
                reveal_with_fuel(Seq::flatten_alt, 2);
            }
            assert(sent_between(sent_before, sender.sent()) =~= one);
            let last = history.last();
            rows_of_two_lists(last.sent, one);
            assert(rows.take(done + count) =~= rows.take(done as int) + batch.rows());
            let continued = continue_history(history, one);
            assert(has_first_rows(continued.last(), done + count, types));
            assert forall|i: int| 0 <= i < history.len() - 1 implies #[trigger] continued[i]
                == history[i] by {}
            self.history@ = continued;
        }
        if open.done < open.row_count {
            self.open = Some(open);
        } else {
            open.range.decoded();
        }
        Ok(true)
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
        &&& self.has_history(self.history@)
    }

    closed spec fn history(&self) -> Seq<Taken<DecodeRange, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.open is None
    }
}

impl Unary<DecodeRange, RecordBatch> for ReadPages {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready == final(self).is_ready(),
    {
        self.open.is_none()
    }

    fn consume(
        &mut self,
        range: DecodeRange,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost history = self.history@;
        let ghost sent_before = sender.sent();
        let rows = range.rows_of_request();
        let row_count = (rows.end - rows.start) as usize;
        let ghost taken = Taken { item: range, sent: Seq::<RecordBatch>::empty() };
        proof {
            assert(all_rows(taken.sent) =~= range.requested_rows().take(0)) by {
                assert(taken.sent.map_values(|batch: RecordBatch| batch.rows()) =~= Seq::empty());
            }
            self.history@ = history.push(taken);
        }
        if row_count > 0 {
            self.open = Some(OpenRange { range, row_count, done: 0 });
        } else {
            range.decoded();
        }
        self.send_batch(sender)?;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(taken.sent + sent =~= sent);
            assert(history.push(taken).drop_last() =~= history);
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        if self.send_batch(sender)? {
            Ok(WorkStatus::Ran)
        } else {
            Ok(WorkStatus::Pending)
        }
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result matches Ok(is_finished) && is_finished ==> final(self).is_ready(),
    {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(self.open.is_none())
    }
}

pub proof fn read_pages_is_proved()
    ensures
        is_proved::<DecodeRange, RecordBatch, ReadPages>(),
{
    assert forall|operator: ReadPages, is_finished: bool|
        #![trigger (operator.definition().allows)(operator.history(), is_finished)]
        operator.invariant() && (is_finished ==> operator.open is None) implies (
    operator.definition().allows)(operator.history(), is_finished) by {
        let history = operator.history@;
        let types = operator.column_types@;
        assert forall|i: int| 0 <= i < history.len() implies {
            let Taken { item: range, sent } = #[trigger] history[i];
            let rows = range.requested_rows();
            &&& forall|j: int| 0 <= j < sent.len() ==> (#[trigger] sent[j]).column_types() == types
            &&& {
                ||| all_rows(sent) == rows
                ||| all_rows(sent).is_prefix_of(rows) && i == history.len() - 1 && !is_finished
            }
        } by {
            let rows = history[i].item.requested_rows();
            assert(rows.take(rows.len() as int) =~= rows);
            if operator.open is None || i < history.len() - 1 {
                assert(has_all_rows(history[i], types));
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
        Built { inner: ReadPages::create(self.column_types), evictor: None }
    }
}

} // verus!
