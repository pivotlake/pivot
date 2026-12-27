//! A wrapper around the page decoder that says which rows are in each batch.
//!
//! The decoder sends the rows of a range in order, in any number of batches. So it is
//! enough to count the rows it sent since it took in the range.

use super::carry_info::WithInfo;
use super::return_rows::Reader;
#[cfg(verus_only)]
use crate::facts::arrivals::rows_of_two_lists;
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
#[cfg(verus_only)]
use crate::pipeline::chain::WorkerIdOutputSpec;
use crate::pipeline::collected_items::CollectedItems;
#[cfg(verus_only)]
use crate::pipeline::collected_items::all_was_collected;
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, SenderSpec, UnarySpec, all_rows, builds, can_finish, can_say_ready,
    continue_history, is_proved, sent_between,
};
use crate::pipeline::operator::{Taken, create_error};
#[cfg(verus_only)]
use crate::pipeline::{chain, operator};
use crate::scan::request_injector::AnsweredRequest;
use crate::scan::scan_operators::DecodeRange;
#[cfg(verus_only)]
use crate::scan::scan_operators::{decodes_ranges, rows_of_range};
#[cfg(verus_only)]
use crate::scan::table_reads::{RequestedRow, number_rows};
#[cfg(verus_only)]
use crate::sql::value::Row;
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::UnaryError;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult, WorkStatus,
    WorkerIdOutput,
};
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Where the next rows of a request go, and which they are.
pub struct Location {
    /// The worker that read them.
    pub worker: usize,
    pub request: AnsweredRequest,
    pub first_row: u32,
}

/// The requested rows `first_row`, `first_row + 1`, and so on.
pub struct LocatedBatch {
    pub location: Location,
    pub batch: RecordBatch,
}

impl Location {
    /// Whether both are for the same worker and request.
    pub open spec fn has_same_request(&self, other: Location) -> bool {
        &&& self.worker == other.worker
        &&& self.request@ == other.request@
    }
}

#[cfg(verus_only)]
impl chain::WorkerIdOutputSpecImpl for LocatedBatch {
    open spec fn worker(&self) -> int {
        self.location.worker as int
    }
}

impl WorkerIdOutput for LocatedBatch {
    fn worker_id(&self) -> usize {
        self.location.worker
    }
}

pub open spec fn rows_of_batch(located: LocatedBatch) -> Seq<RequestedRow> {
    number_rows(
        located.location.request@,
        located.location.first_row as int,
        located.batch.rows(),
    )
}

pub open spec fn rows_of_batches(located: Seq<LocatedBatch>) -> Seq<RequestedRow> {
    located.map_values(|located: LocatedBatch| rows_of_batch(located)).flatten_alt()
}

/// Whether all batches are for `worker`.
pub open spec fn are_located_for(located: Seq<LocatedBatch>, worker: int) -> bool {
    forall|i: int|
        0 <= i < located.len() ==> (#[trigger] located[i]).worker() == worker
}

/// Whether the columns of a batch have the types that the requested ones have in a table with
/// `column_types`.
pub open spec fn has_requested_types(
    located: LocatedBatch,
    column_types: Seq<Type>,
) -> bool {
    located.batch.column_types() == pick_columns(column_types, located.location.request@.columns)
}

/// Sends the rows of each range, and says which they are.
pub open spec fn locates_rows<R: DecodeRange>(
    column_types: Seq<Type>,
) -> OperatorDefinition<WithInfo<Reader, R>, LocatedBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<WithInfo<Reader, R>>, range: WithInfo<Reader, R>| true,
        allows: |history: Seq<Taken<WithInfo<Reader, R>, LocatedBatch>>, is_finished: bool|
            forall|i: int|
                0 <= i < history.len() ==> {
                    let Taken { item: range, sent } = #[trigger] history[i];
                    let rows = rows_of_batches(sent);
                    &&& are_located_for(sent, range.worker())
                    &&& forall|j: int|
                        0 <= j < sent.len() ==> has_requested_types(
                            #[trigger] sent[j],
                            column_types,
                        )
                    &&& rows == rows_of_range(range.item) || rows.is_prefix_of(
                        rows_of_range(range.item),
                    ) && i == history.len() - 1 && !is_finished
                },
    }
}

spec fn without_locations(located: Seq<LocatedBatch>) -> Seq<RecordBatch> {
    located.map_values(|located: LocatedBatch| located.batch)
}

/// Whether `located` holds the batches `plain`, with `start` as the location of the
/// first row.
spec fn is_located(
    located: Seq<LocatedBatch>,
    plain: Seq<RecordBatch>,
    start: Location,
) -> bool {
    &&& without_locations(located) == plain
    &&& rows_of_batches(located) == number_rows(
        start.request@,
        start.first_row as int,
        all_rows(plain),
    )
    &&& forall|i: int|
        0 <= i < located.len() ==> (#[trigger] located[i]).location.has_same_request(start)
}

pub proof fn rows_of_two_located_lists(
    first: Seq<LocatedBatch>,
    second: Seq<LocatedBatch>,
)
    ensures
        rows_of_batches(first + second) == rows_of_batches(first) + rows_of_batches(second),
    decreases second.len(),
{
    let rows = |batches: Seq<LocatedBatch>|
        batches.map_values(|located: LocatedBatch| rows_of_batch(located));
    if second.len() == 0 {
        assert(first + second =~= first);
        assert(rows_of_batches(first) =~= rows_of_batches(first) + rows_of_batches(second));
    } else {
        rows_of_two_located_lists(first, second.drop_last());
        assert(rows(first + second).drop_last() =~= rows(first + second.drop_last()));
        assert(rows(second).drop_last() =~= rows(second.drop_last()));
        assert(rows_of_batches(first + second) =~= rows_of_batches(first) + rows_of_batches(
            second,
        ));
    }
}

pub proof fn rows_of_one_batch(located: LocatedBatch)
    ensures
        rows_of_batches(seq![located]) == rows_of_batch(located),
{
    let rows = seq![located].map_values(|located: LocatedBatch| rows_of_batch(located));
    assert(rows.drop_last() =~= Seq::empty());
    reveal_with_fuel(Seq::flatten_alt, 2);
    assert(rows_of_batches(seq![located]) =~= rows_of_batch(located));
}

proof fn no_batches_are_located(start: Location)
    ensures
        is_located(Seq::<LocatedBatch>::empty(), Seq::empty(), start),
{
    let none = Seq::<LocatedBatch>::empty();
    assert(without_locations(none) =~= Seq::empty());
    assert(rows_of_batches(none) =~= number_rows(
        start.request@,
        start.first_row as int,
        all_rows(Seq::<RecordBatch>::empty()),
    ));
}

/// Batches located one after the other are located.
proof fn locations_continue(
    first: Seq<LocatedBatch>,
    first_plain: Seq<RecordBatch>,
    second: Seq<LocatedBatch>,
    second_plain: Seq<RecordBatch>,
    start: Location,
    middle: Location,
)
    requires
        is_located(first, first_plain, start),
        is_located(second, second_plain, middle),
        middle.has_same_request(start),
        middle.first_row == start.first_row + all_rows(first_plain).len(),
    ensures
        is_located(first + second, first_plain + second_plain, start),
{
    rows_of_two_lists(first_plain, second_plain);
    rows_of_two_located_lists(first, second);
    let all = first + second;
    assert(without_locations(all) =~= first_plain + second_plain);
    assert(rows_of_batches(all) =~= number_rows(
        start.request@,
        start.first_row as int,
        all_rows(first_plain + second_plain),
    ));
    assert forall|i: int| 0 <= i < all.len() implies (
    #[trigger] all[i]).location.has_same_request(start) by {
        if i >= first.len() {
            assert(second[i - first.len()].location.has_same_request(middle));
        }
    }
}

/// Sends `batches` on with their locations, and returns the location of what comes next. `start` is
/// the location of the first row.
fn send_located(
    start: Location,
    batches: Vec<RecordBatch>,
    sender: &mut dyn Sender<LocatedBatch>,
) -> (result: UnaryResult<Location>)
    ensures
        result matches Ok(next) ==> {
            &&& old(sender).sent().is_prefix_of(final(sender).sent())
            &&& batches.len() == 0 ==> final(sender).sent() == old(sender).sent()
            &&& is_located(
                sent_between(old(sender).sent(), final(sender).sent()),
                batches@,
                start,
            )
            &&& next.has_same_request(start)
            &&& next.first_row == start.first_row + all_rows(batches@).len()
        },
{
    let ghost first = start;
    let ghost sent_before = sender.sent();
    let ghost mut located: Seq<LocatedBatch> = Seq::empty();
    let mut next = start;
    proof {
        no_batches_are_located(first);
        assert(batches@.take(0) =~= Seq::empty());
        assert(sent_before + located =~= sent_before);
    }
    for batch in iter: batches
        invariant
            iter.seq() == batches@,
            sender.sent() == sent_before + located,
            batches.len() == 0 ==> located.len() == 0,
            is_located(located, batches@.take(iter.index() as int), first),
            next.has_same_request(first),
            next.first_row == first.first_row + all_rows(
                batches@.take(iter.index() as int),
            ).len(),
    {
        let ghost middle = next;
        let ghost plain = batches@.take(iter.index() as int);
        let first_row = next.first_row;
        let row_count = batch.count_rows();
        let Some(next_row) = first_row.checked_add(row_count) else {
            return Err(create_error("a range has more rows than its row group"));
        };
        let location = Location {
            worker: next.worker,
            request: next.request.clone(),
            first_row,
        };
        let ghost sent = LocatedBatch { location, batch };
        sender.send(LocatedBatch { location, batch })?;
        next.first_row = next_row;
        proof {
            rows_of_one_batch(sent);
            let rows = seq![batch].map_values(|batch: RecordBatch| batch.rows());
            assert(rows.drop_last() =~= Seq::empty());
            reveal_with_fuel(Seq::flatten_alt, 2);
            assert(all_rows(seq![batch]) =~= batch.rows());
            assert(without_locations(seq![sent]) =~= seq![batch]);
            assert(is_located(seq![sent], seq![batch], middle));
            locations_continue(located, plain, seq![sent], seq![batch], first, middle);
            assert(batches@.take(iter.index() as int + 1) =~= plain + seq![batch]);
            rows_of_two_lists(plain, seq![batch]);
            assert((sent_before + located).push(sent) =~= sent_before + (located + seq![sent]));
            located = located + seq![sent];
        }
    }
    proof {
        assert(batches@.take(batches@.len() as int) =~= batches@);
        assert(sent_between(sent_before, sent_before + located) =~= located);
    }
    Ok(next)
}

type LocatedHistory<R> = Seq<Taken<WithInfo<Reader, R>, LocatedBatch>>;

/// What the decoder has done, which sees neither readers nor locations.
spec fn hide_locations<R>(history: LocatedHistory<R>) -> Seq<Taken<R, RecordBatch>> {
    history.map_values(
        |taken: Taken<WithInfo<Reader, R>, LocatedBatch>|
            Taken { item: taken.item.item, sent: without_locations(taken.sent) },
    )
}

/// The location of the first row of a range.
spec fn is_start_of<R: DecodeRange>(start: Location, range: WithInfo<Reader, R>) -> bool {
    &&& start.worker == range.info.worker
    &&& start.request@ == range.item.request()
    &&& start.first_row == range.item.first_row()
}

spec fn is_located_history<R: DecodeRange>(taken: Taken<WithInfo<Reader, R>, LocatedBatch>) -> bool {
    exists|start: Location|
        {
            &&& #[trigger] is_start_of(start, taken.item)
            &&& is_located(taken.sent, without_locations(taken.sent), start)
        }
}

/// Says which rows are in each batch `decoder` sends.
pub struct LocateRows<R, Decoder> {
    decoder: Decoder,
    /// Of the next batch, once a range was taken in.
    next: Option<Location>,
    /// Of the first batch for the range taken in last.
    start: Ghost<Location>,
    /// The types of the columns of the table.
    column_types: Ghost<Seq<Type>>,
    history: Ghost<LocatedHistory<R>>,
}

impl<R: DecodeRange, Decoder: Unary<R, RecordBatch>> LocateRows<R, Decoder> {
    pub closed spec fn wrapped(&self) -> Decoder {
        self.decoder
    }

    pub fn wrap(decoder: Decoder, column_types: Ghost<Seq<Type>>) -> (wrapped: Self)
        requires
            decoder.invariant(),
            decoder.definition() == decodes_ranges::<R>(column_types@),
            decoder.history() == Seq::<Taken<R, RecordBatch>>::empty(),
        ensures
            wrapped.invariant(),
            wrapped.definition() == locates_rows(column_types@),
            wrapped.history() == Seq::<Taken<WithInfo<Reader, R>, LocatedBatch>>::empty(),
    {
        let wrapped = LocateRows {
            decoder,
            next: None,
            start: Ghost(arbitrary()),
            column_types,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(hide_locations(wrapped.history@) =~= decoder.history());
        }
        wrapped
    }

    /// Notes what the decoder sent since it took in the last range.
    proof fn continue_locations(
        history: LocatedHistory<R>,
        start: Location,
        middle: Location,
        sent: Seq<LocatedBatch>,
        plain: Seq<RecordBatch>,
    )
        requires
            history.len() > 0,
            forall|i: int| 0 <= i < history.len() ==> is_located_history(#[trigger] history[i]),
            is_start_of(start, history.last().item),
            is_located(history.last().sent, without_locations(history.last().sent), start),
            is_located(sent, plain, middle),
            middle.has_same_request(start),
            middle.first_row == start.first_row + all_rows(
                without_locations(history.last().sent),
            ).len(),
        ensures
            ({
                let after = continue_history(history, sent);
                &&& hide_locations(after) == continue_history(hide_locations(history), plain)
                &&& after.len() == history.len()
                &&& after.last().item == history.last().item
                &&& is_located(after.last().sent, without_locations(after.last().sent), start)
                &&& all_rows(without_locations(after.last().sent)).len() == all_rows(
                    without_locations(history.last().sent),
                ).len() + all_rows(plain).len()
                &&& forall|i: int|
                    0 <= i < after.len() ==> is_located_history(#[trigger] after[i])
            }),
    {
        let after = continue_history(history, sent);
        let before_plain = without_locations(history.last().sent);
        locations_continue(history.last().sent, before_plain, sent, plain, start, middle);
        rows_of_two_lists(before_plain, plain);
        assert(without_locations(after.last().sent) == before_plain + plain);
        assert(hide_locations(after) =~= continue_history(hide_locations(history), plain));
        assert forall|i: int| 0 <= i < after.len() implies is_located_history(
            #[trigger] after[i],
        ) by {
            if i < history.len() - 1 {
                assert(after[i] == history[i]);
            } else {
                assert(is_start_of(start, after[i].item));
            }
        }
    }

    /// What the decoder is defined to do with the ranges is also right for the located
    /// batches.
    proof fn located_rows_are_right(
        history: LocatedHistory<R>,
        column_types: Seq<Type>,
        is_finished: bool,
    )
        requires
            (decodes_ranges::<R>(column_types).allows)(hide_locations(history), is_finished),
            forall|i: int| 0 <= i < history.len() ==> is_located_history(#[trigger] history[i]),
        ensures
            (locates_rows::<R>(column_types).allows)(history, is_finished),
    {
        let hidden = hide_locations(history);
        assert forall|i: int| 0 <= i < history.len() implies {
            let Taken { item: range, sent } = #[trigger] history[i];
            let rows = rows_of_batches(sent);
            &&& are_located_for(sent, range.worker())
            &&& forall|j: int|
                0 <= j < sent.len() ==> has_requested_types(#[trigger] sent[j], column_types)
            &&& rows == rows_of_range(range.item) || rows.is_prefix_of(rows_of_range(range.item))
                && i == history.len() - 1 && !is_finished
        } by {
            let Taken { item: range, sent } = history[i];
            assert(is_located_history(history[i]));
            let start = choose|start: Location|
                {
                    &&& #[trigger] is_start_of(start, range)
                    &&& is_located(sent, without_locations(sent), start)
                };
            assert(hidden[i].sent == without_locations(sent));
            assert(hidden[i].item == range.item);
            assert forall|j: int| 0 <= j < sent.len() implies has_requested_types(
                #[trigger] sent[j],
                column_types,
            ) by {
                assert(hidden[i].sent[j] == sent[j].batch);
                assert(sent[j].location.has_same_request(start));
            }
            let plain = all_rows(without_locations(sent));
            if plain != range.item.rows() {
                assert(plain.is_prefix_of(range.item.rows()));
                assert(rows_of_batches(sent) =~= rows_of_range(range.item).take(
                    plain.len() as int,
                ));
            }
        }
    }
}

#[cfg(verus_only)]
impl<R: DecodeRange, Decoder: Unary<R, RecordBatch>> operator::UnarySpecImpl<
    WithInfo<Reader, R>,
    LocatedBatch,
> for LocateRows<R, Decoder> {
    closed spec fn definition(&self) -> OperatorDefinition<WithInfo<Reader, R>, LocatedBatch> {
        locates_rows(self.column_types@)
    }

    closed spec fn invariant(&self) -> bool {
        let history = self.history@;
        &&& self.decoder.invariant()
        &&& self.decoder.definition() == decodes_ranges::<R>(self.column_types@)
        &&& self.decoder.history() == hide_locations(history)
        &&& forall|i: int| 0 <= i < history.len() ==> is_located_history(#[trigger] history[i])
        &&& match self.next {
            Some(next) => {
                let sent = history.last().sent;
                let start = self.start@;
                &&& history.len() > 0
                &&& is_start_of(start, history.last().item)
                &&& is_located(sent, without_locations(sent), start)
                &&& next.has_same_request(start)
                &&& next.first_row == start.first_row + all_rows(without_locations(sent)).len()
            },
            None => history.len() == 0,
        }
    }

    closed spec fn history(&self) -> LocatedHistory<R> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.decoder.is_ready()
    }
}

impl<R: DecodeRange, Decoder: Unary<R, RecordBatch>> Unary<WithInfo<Reader, R>, LocatedBatch>
for LocateRows<R, Decoder> {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            can_say_ready::<R, RecordBatch, Decoder>(
                old(self).wrapped(),
                is_ready,
                final(self).wrapped(),
            ),
    {
        self.decoder.ready_for_more_work()
    }

    fn consume(
        &mut self,
        range: WithInfo<Reader, R>,
        sender: &mut dyn Sender<LocatedBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost earlier = self.history@;
        let ghost sent_before = sender.sent();
        let ghost taken_in = range;
        let WithInfo { info: Reader { worker }, item: range } = range;
        let start = Location {
            worker,
            request: range.read_request(),
            first_row: range.read_first_row(),
        };
        let ghost first = start;
        let mut collected = CollectedItems { items: Vec::new() };
        self.decoder.consume(range, &mut collected, io)?;
        let ghost plain = collected.items@;
        self.next = Some(send_located(start, collected.items, sender)?);
        proof {
            all_was_collected(plain);
            let sent = sent_between(sent_before, sender.sent());
            let taken = Taken { item: taken_in, sent };
            self.start@ = first;
            self.history@ = earlier.push(taken);
            assert(is_start_of(first, taken.item) && is_located(
                taken.sent,
                without_locations(taken.sent),
                first,
            ));
            assert(is_located_history::<R>(taken));
            assert(hide_locations(self.history@) =~= hide_locations(earlier).push(
                Taken { item: range, sent: plain },
            ));
            assert forall|i: int| 0 <= i < self.history@.len() implies is_located_history(
                #[trigger] self.history@[i],
            ) by {
                if i < earlier.len() {
                    assert(self.history@[i] == earlier[i]);
                }
            }
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<LocatedBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        // Before the first range there is nothing to go on with.
        let Some(next) = self.next.take() else {
            proof {
                assert(self.history@ =~= Seq::empty());
            }
            return Ok(WorkStatus::Pending);
        };
        let ghost earlier = self.history@;
        let ghost sent_before = sender.sent();
        let ghost middle = next;
        let mut collected = CollectedItems { items: Vec::new() };
        let status = self.decoder.run(&mut collected, io)?;
        let ghost plain = collected.items@;
        self.next = Some(send_located(next, collected.items, sender)?);
        proof {
            all_was_collected(plain);
            let sent = sent_between(sent_before, sender.sent());
            Self::continue_locations(earlier, self.start@, middle, sent, plain);
            self.history@ = continue_history(earlier, sent);
        }
        Ok(status)
    }

    fn finish(&mut self, sender: &mut dyn Sender<LocatedBatch>) -> (result: UnaryResult<bool>)
        ensures
            result is Ok ==> final(self).history().len() == 0 || can_finish::<
                R,
                RecordBatch,
                Decoder,
            >(old(self).wrapped(), result, final(self).wrapped()),
    {
        let Some(next) = self.next.take() else {
            proof {
                assert(self.history@ =~= Seq::empty());
            }
            return Ok(true);
        };
        let ghost earlier = self.history@;
        let ghost sent_before = sender.sent();
        let ghost middle = next;
        let mut collected = CollectedItems { items: Vec::new() };
        let is_done = self.decoder.finish(&mut collected)?;
        let ghost plain = collected.items@;
        self.next = Some(send_located(next, collected.items, sender)?);
        proof {
            all_was_collected(plain);
            let sent = sent_between(sent_before, sender.sent());
            Self::continue_locations(earlier, self.start@, middle, sent, plain);
            self.history@ = continue_history(earlier, sent);
        }
        Ok(is_done)
    }
}

pub proof fn locate_rows_is_proved<R: DecodeRange, Decoder: Unary<R, RecordBatch>>()
    requires
        is_proved::<R, RecordBatch, Decoder>(),
    ensures
        is_proved::<WithInfo<Reader, R>, LocatedBatch, LocateRows<R, Decoder>>(),
{
    assert forall|operator: LocateRows<R, Decoder>, is_finished: bool|
        #![trigger (operator.definition().allows)(operator.history(), is_finished)]
        operator.invariant() && (operator.decoder.definition().allows)(
            operator.decoder.history(),
            is_finished,
        ) implies (operator.definition().allows)(operator.history(), is_finished) by {
        LocateRows::<R, Decoder>::located_rows_are_right(
            operator.history@,
            operator.column_types@,
            is_finished,
        );
    }
}

/// Creates what `decoder` creates, to say which rows are in each batch it sends.
pub struct LocateRowsFactory<F> {
    pub decoder: F,
    /// The types of the columns of the table.
    pub column_types: Ghost<Seq<Type>>,
}

#[cfg(verus_only)]
impl<
    R: DecodeRange + 'static,
    F: UnaryFactory<R, RecordBatch>,
> operator::UnaryFactorySpecImpl<WithInfo<Reader, R>, LocatedBatch> for LocateRowsFactory<F> {
    open spec fn definition(&self) -> OperatorDefinition<WithInfo<Reader, R>, LocatedBatch> {
        locates_rows(self.column_types@)
    }

    #[verifier::prophetic]
    open spec fn can_build(&self) -> bool {
        builds(self.decoder, decodes_ranges::<R>(self.column_types@))
    }
}

impl<
    R: DecodeRange + 'static,
    F: UnaryFactory<R, RecordBatch>,
> UnaryFactory<WithInfo<Reader, R>, LocatedBatch> for LocateRowsFactory<F> {
    type Unary = LocateRows<R, F::Unary>;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<Self::Unary> {
        let Built { inner, evictor } = self.decoder.build_unary(context);
        Built { inner: LocateRows::wrap(inner, self.column_types), evictor }
    }
}

} // verus!
