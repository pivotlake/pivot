//! A wrapper around the page decoder that says which rows are in each batch.
//!
//! The decoder sends the rows of a range in order, in any number of batches. So it is
//! enough to count the rows it sent since it took in the range.

use super::carry_info::WithInfo;
use super::return_rows::Reader;
use crate::batch::Batch;
use crate::chain::ReturnsToWorker;
use crate::request_injector::HoldsRows;
use crate::scan_steps::DecodeRange;
#[cfg(verus_only)]
use crate::scan_steps::{decodes_ranges, rows_of_range};
use crate::step::{
    OperatorIO, Sender, SendsRows, Step, StepDefinition, StepError, Taken, create_error,
};
#[cfg(verus_only)]
use crate::step::{all_rows, continue_history, is_continued, items_taken, sent_between};
use crate::table_reads::Request;
#[cfg(verus_only)]
use crate::table_reads::{RequestedRow, number_rows};
#[cfg(verus_only)]
use crate::value::Row;
use vstd::prelude::*;

verus! {

/// Where the next rows of a request go, and which they are.
pub struct Location {
    /// The worker that read them.
    pub worker: usize,
    pub request: Ghost<Request>,
    pub row_group: usize,
    /// The first column the request asks for.
    pub first_column: usize,
    pub requested_count: u32,
    pub first_row: u32,
}

/// The requested rows `first_row`, `first_row + 1`, and so on.
pub struct LocatedBatch<B> {
    pub location: Location,
    pub batch: B,
}

impl Location {
    /// Whether what runs can see of the request is right.
    pub open spec fn is_right(&self) -> bool {
        let request = self.request@;
        &&& self.row_group == request.row_group
        &&& request.columns.len() > 0 ==> self.first_column == request.columns[0]
        &&& self.requested_count == request.positions.len()
    }

    /// Whether both are for the same worker and request.
    pub open spec fn has_same_request(&self, other: Location) -> bool {
        &&& self.worker == other.worker
        &&& self.request == other.request
        &&& self.row_group == other.row_group
        &&& self.first_column == other.first_column
        &&& self.requested_count == other.requested_count
    }
}

impl<B> ReturnsToWorker for LocatedBatch<B> {
    open spec fn worker(&self) -> int {
        self.location.worker as int
    }

    fn worker_id(&self) -> usize {
        self.location.worker
    }
}

impl<B: Batch> HoldsRows for LocatedBatch<B> {
    fn count_rows(&self) -> u32 {
        self.batch.count_rows()
    }
}

pub open spec fn rows_of_batch<B: Batch>(located: LocatedBatch<B>) -> Seq<RequestedRow> {
    number_rows(
        located.location.request@,
        located.location.first_row as int,
        located.batch.rows(),
    )
}

pub open spec fn rows_of_batches<B: Batch>(located: Seq<LocatedBatch<B>>) -> Seq<RequestedRow> {
    located.map_values(|located: LocatedBatch<B>| rows_of_batch(located)).flatten_alt()
}

/// Whether all batches are for `worker`, and their locations are right.
pub open spec fn are_located_for<B>(located: Seq<LocatedBatch<B>>, worker: int) -> bool {
    forall|i: int|
        0 <= i < located.len() ==> {
            &&& (#[trigger] located[i]).worker() == worker
            &&& located[i].location.is_right()
        }
}

/// Sends the rows of each range, and says which they are.
pub ghost struct LocatesRows {}

impl<R: DecodeRange, B: Batch> StepDefinition<
    WithInfo<Reader, R>,
    LocatedBatch<B>,
> for LocatesRows {
    open spec fn accepts(
        &self,
        earlier: Seq<WithInfo<Reader, R>>,
        range: WithInfo<Reader, R>,
    ) -> bool {
        true
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<WithInfo<Reader, R>, LocatedBatch<B>>>,
        is_finished: bool,
    ) -> bool {
        forall|i: int|
            0 <= i < history.len() ==> {
                let Taken { item: range, sent } = #[trigger] history[i];
                let rows = rows_of_batches(sent);
                &&& are_located_for(sent, range.worker())
                &&& rows == rows_of_range(range.item) || rows.is_prefix_of(
                    rows_of_range(range.item),
                ) && i == history.len() - 1 && !is_finished
            }
    }
}

spec fn without_locations<B>(located: Seq<LocatedBatch<B>>) -> Seq<B> {
    located.map_values(|located: LocatedBatch<B>| located.batch)
}

/// Whether `located` holds the batches `plain`, with `start` as the location of the
/// first row.
spec fn is_located<B: Batch>(
    located: Seq<LocatedBatch<B>>,
    plain: Seq<B>,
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

proof fn rows_of_two_lists<B: Batch>(first: Seq<B>, second: Seq<B>)
    ensures
        all_rows(first + second) == all_rows(first) + all_rows(second),
    decreases second.len(),
{
    let rows = |batches: Seq<B>| batches.map_values(|batch: B| batch.rows());
    if second.len() == 0 {
        assert(first + second =~= first);
        assert(all_rows(first) =~= all_rows(first) + all_rows(second));
    } else {
        rows_of_two_lists(first, second.drop_last());
        assert(rows(first + second).drop_last() =~= rows(first + second.drop_last()));
        assert(rows(second).drop_last() =~= rows(second.drop_last()));
        assert(all_rows(first + second) =~= all_rows(first) + all_rows(second));
    }
}

pub proof fn rows_of_two_located_lists<B: Batch>(
    first: Seq<LocatedBatch<B>>,
    second: Seq<LocatedBatch<B>>,
)
    ensures
        rows_of_batches(first + second) == rows_of_batches(first) + rows_of_batches(second),
    decreases second.len(),
{
    let rows = |batches: Seq<LocatedBatch<B>>|
        batches.map_values(|located: LocatedBatch<B>| rows_of_batch(located));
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

pub proof fn rows_of_one_batch<B: Batch>(located: LocatedBatch<B>)
    ensures
        rows_of_batches(seq![located]) == rows_of_batch(located),
{
    let rows = seq![located].map_values(|located: LocatedBatch<B>| rows_of_batch(located));
    assert(rows.drop_last() =~= Seq::empty());
    reveal_with_fuel(Seq::flatten_alt, 2);
    assert(rows_of_batches(seq![located]) =~= rows_of_batch(located));
}

proof fn no_batches_are_located<B: Batch>(start: Location)
    ensures
        is_located(Seq::<LocatedBatch<B>>::empty(), Seq::empty(), start),
{
    let none = Seq::<LocatedBatch<B>>::empty();
    assert(without_locations(none) =~= Seq::empty());
    assert(rows_of_batches(none) =~= number_rows(
        start.request@,
        start.first_row as int,
        all_rows(Seq::<B>::empty()),
    ));
}

/// Batches located one after the other are located.
proof fn locations_continue<B: Batch>(
    first: Seq<LocatedBatch<B>>,
    first_plain: Seq<B>,
    second: Seq<LocatedBatch<B>>,
    second_plain: Seq<B>,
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

/// Sends each batch on through `sender`, with its location.
struct LocatingSender<'a, B, S: Sender<LocatedBatch<B>>> {
    next: Location,
    sender: &'a mut S,
    /// The location when this was created.
    start: Ghost<Location>,
    /// What `sender` had sent when this was created.
    sent_before: Ghost<Seq<LocatedBatch<B>>>,
    /// What was sent through this one.
    plain: Ghost<Seq<B>>,
    /// Whether the locations went wrong. They never do.
    is_broken: Ghost<bool>,
}

#[verifier::reject_recursive_types(S)]
ghost struct LocatingSenderIdentity<B, S: Sender<LocatedBatch<B>>> {
    start: Location,
    sent_before: Seq<LocatedBatch<B>>,
    sender: S::Identity,
    sender_afterwards: S,
    is_right: bool,
}

impl<'a, B: Batch, S: Sender<LocatedBatch<B>>> LocatingSender<'a, B, S> {
    spec fn is_right(&self) -> bool {
        let before = self.sent_before@;
        let start = self.start@;
        let sent = sent_between(before, self.sender.sent());
        &&& !self.is_broken@
        &&& before.is_prefix_of(self.sender.sent())
        &&& is_located(sent, self.plain@, start)
        &&& self.next.has_same_request(start)
        &&& self.next.first_row == start.first_row + all_rows(self.plain@).len()
    }

    fn new(next: Location, sender: &'a mut S) -> (created: Self)
        ensures
            created.start@ == next,
            created.sent_before@ == old(sender).sent(),
            *created.sender == *old(sender),
            *final(created.sender) == *final(sender),
            created.sent() == Seq::<B>::empty(),
            created.is_right(),
    {
        let ghost sent_before = sender.sent();
        let ghost start = next;
        proof {
            assert(sent_between(sent_before, sent_before) =~= Seq::empty());
            no_batches_are_located::<B>(start);
        }
        LocatingSender {
            next,
            sender,
            start: Ghost(start),
            sent_before: Ghost(sent_before),
            plain: Ghost(Seq::empty()),
            is_broken: Ghost(false),
        }
    }
}

impl<'a, B: Batch, S: Sender<LocatedBatch<B>>> Sender<B> for LocatingSender<'a, B, S> {
    type Identity = LocatingSenderIdentity<B, S>;

    closed spec fn sent(&self) -> Seq<B> {
        self.plain@
    }

    #[verifier::prophetic]
    closed spec fn identity(&self) -> LocatingSenderIdentity<B, S> {
        LocatingSenderIdentity {
            start: self.start@,
            sent_before: self.sent_before@,
            sender: self.sender.identity(),
            sender_afterwards: *final(self.sender),
            is_right: self.is_right(),
        }
    }

    fn send(&mut self, batch: B) -> Result<(), StepError> {
        let ghost was_right = self.is_right();
        let ghost sent_before = sent_between(self.sent_before@, self.sender.sent());
        let ghost plain = self.plain@;
        let ghost middle = self.next;
        let Location {
            worker,
            request,
            row_group,
            first_column,
            requested_count,
            first_row,
        } = self.next;
        let row_count = batch.count_rows();
        let Some(next_row) = first_row.checked_add(row_count) else {
            return Err(create_error("a range has more rows than its row group"));
        };
        let location = Location {
            worker,
            request,
            row_group,
            first_column,
            requested_count,
            first_row,
        };
        let ghost located = LocatedBatch { location, batch };
        self.sender.send(LocatedBatch { location, batch })?;
        self.next.first_row = next_row;
        self.plain = Ghost(plain.push(batch));
        self.is_broken = Ghost(!was_right);
        proof {
            if was_right {
                rows_of_one_batch(located);
                let rows = seq![batch].map_values(|batch: B| batch.rows());
                assert(rows.drop_last() =~= Seq::empty());
                reveal_with_fuel(Seq::flatten_alt, 2);
                assert(all_rows(seq![batch]) =~= batch.rows());
                assert(without_locations(seq![located]) =~= seq![batch]);
                assert(is_located(seq![located], seq![batch], middle));
                locations_continue(
                    sent_before,
                    plain,
                    seq![located],
                    seq![batch],
                    self.start@,
                    middle,
                );
                assert(plain.push(batch) =~= plain + seq![batch]);
                rows_of_two_lists(plain, seq![batch]);
                assert(sent_between(self.sent_before@, self.sender.sent()) =~= sent_before
                    + seq![located]);
            }
        }
        Ok(())
    }
}

type LocatedHistory<R, B> = Seq<Taken<WithInfo<Reader, R>, LocatedBatch<B>>>;

/// What the decoder has done, which sees neither readers nor locations.
spec fn hide_locations<R, B>(history: LocatedHistory<R, B>) -> Seq<Taken<R, B>> {
    history.map_values(
        |taken: Taken<WithInfo<Reader, R>, LocatedBatch<B>>|
            Taken { item: taken.item.item, sent: without_locations(taken.sent) },
    )
}

/// The location of the first row of a range.
spec fn is_start_of<R: DecodeRange>(start: Location, range: WithInfo<Reader, R>) -> bool {
    &&& start.is_right()
    &&& start.worker == range.info.worker
    &&& start.request@ == range.item.request()
    &&& start.first_row == range.item.first_row()
}

spec fn is_located_history<R: DecodeRange, B: Batch>(taken: Taken<WithInfo<Reader, R>, LocatedBatch<B>>) -> bool {
    exists|start: Location|
        {
            &&& #[trigger] is_start_of(start, taken.item)
            &&& is_located(taken.sent, without_locations(taken.sent), start)
        }
}

/// Says which rows are in each batch `decoder` sends.
pub struct LocateRows<R, B, Decoder> {
    decoder: Decoder,
    /// Of the next batch, once a range was taken in.
    next: Option<Location>,
    /// Of the first batch for the range taken in last.
    start: Ghost<Location>,
    history: Ghost<LocatedHistory<R, B>>,
}

impl<R: DecodeRange, B: Batch, Decoder: Step<R, B, SendsRows<R>>> LocateRows<R, B, Decoder> {
    pub fn wrap(decoder: Decoder) -> (wrapped: Self)
        requires
            decoder.invariant(),
            decoder.definition() == decodes_ranges::<R>(),
            decoder.history() == Seq::<Taken<R, B>>::empty(),
        ensures
            wrapped.invariant(),
            wrapped.definition() == (LocatesRows {  }),
            wrapped.history() == Seq::<Taken<WithInfo<Reader, R>, LocatedBatch<B>>>::empty(),
    {
        let wrapped = LocateRows {
            decoder,
            next: None,
            start: Ghost(arbitrary()),
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(hide_locations(wrapped.history@) =~= decoder.history());
        }
        wrapped
    }

    /// Notes what the decoder sent since it took in the last range.
    proof fn continue_locations(
        history: LocatedHistory<R, B>,
        start: Location,
        middle: Location,
        sent: Seq<LocatedBatch<B>>,
        plain: Seq<B>,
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
    proof fn located_rows_are_right(history: LocatedHistory<R, B>, is_finished: bool)
        requires
            decodes_ranges::<R>().allows(hide_locations(history), is_finished),
            forall|i: int| 0 <= i < history.len() ==> is_located_history(#[trigger] history[i]),
        ensures
            (LocatesRows {  }).allows(history, is_finished),
    {
        let hidden = hide_locations(history);
        assert forall|i: int| 0 <= i < history.len() implies {
            let Taken { item: range, sent } = #[trigger] history[i];
            let rows = rows_of_batches(sent);
            &&& are_located_for(sent, range.worker())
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

impl<R: DecodeRange, B: Batch, Decoder: Step<R, B, SendsRows<R>>> Step<
    WithInfo<Reader, R>,
    LocatedBatch<B>,
    LocatesRows,
> for LocateRows<R, B, Decoder> {
    closed spec fn definition(&self) -> LocatesRows {
        LocatesRows {  }
    }

    closed spec fn invariant(&self) -> bool {
        let history = self.history@;
        &&& self.decoder.invariant()
        &&& self.decoder.definition() == decodes_ranges::<R>()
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

    closed spec fn history(&self) -> LocatedHistory<R, B> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        self.decoder.is_ready()
    }

    proof fn sends_what_is_defined(&self) {
        self.decoder.sends_what_is_defined();
        Self::located_rows_are_right(self.history@, false);
    }

    fn ready_for_more_work(&mut self) -> bool {
        self.decoder.ready_for_more_work()
    }

    fn consume<S: Sender<LocatedBatch<B>>>(
        &mut self,
        range: WithInfo<Reader, R>,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), StepError> {
        let ghost earlier = self.history@;
        let ghost taken_in = range;
        let WithInfo { info: Reader { worker }, item: range } = range;
        let next = Location {
            worker,
            request: Ghost(range.request()),
            row_group: range.read_row_group(),
            first_column: range.read_first_column(),
            requested_count: range.count_requested_rows(),
            first_row: range.read_first_row(),
        };
        let ghost start = next;
        let mut locating_sender = LocatingSender::new(next, sender);
        self.decoder.consume(range, &mut locating_sender, io)?;
        proof {
            let plain = locating_sender.sent();
            let sent = sent_between(locating_sender.sent_before@, locating_sender.sender.sent());
            assert(sent_between(Seq::<B>::empty(), plain) =~= plain);
            let taken = Taken { item: taken_in, sent };
            self.start@ = start;
            self.history@ = earlier.push(taken);
            assert(is_start_of(start, taken_in));
            assert(locating_sender.is_right());
            assert(is_start_of(start, taken.item) && is_located(
                taken.sent,
                without_locations(taken.sent),
                start,
            ));
            assert(is_located_history::<R, B>(taken));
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
        self.next = Some(locating_sender.next);
        Ok(())
    }

    fn run<S: Sender<LocatedBatch<B>>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, StepError> {
        // Before the first range there is nothing to go on with.
        let Some(next) = self.next.take() else {
            proof {
                assert(self.history@ =~= Seq::empty());
            }
            return Ok(false);
        };
        let ghost earlier = self.history@;
        let ghost middle = next;
        let mut locating_sender = LocatingSender::new(next, sender);
        let did_work = self.decoder.run(&mut locating_sender, io)?;
        proof {
            let plain = locating_sender.sent();
            let sent = sent_between(locating_sender.sent_before@, locating_sender.sender.sent());
            assert(sent_between(Seq::<B>::empty(), plain) =~= plain);
            Self::continue_locations(earlier, self.start@, middle, sent, plain);
            self.history@ = continue_history(earlier, sent);
        }
        self.next = Some(locating_sender.next);
        Ok(did_work)
    }

    fn finish<S: Sender<LocatedBatch<B>>>(&mut self, sender: &mut S) -> Result<bool, StepError> {
        let Some(next) = self.next.take() else {
            proof {
                assert(self.history@ =~= Seq::empty());
            }
            return Ok(true);
        };
        let ghost earlier = self.history@;
        let ghost middle = next;
        let mut locating_sender = LocatingSender::new(next, sender);
        let is_done = self.decoder.finish(&mut locating_sender)?;
        proof {
            let plain = locating_sender.sent();
            let sent = sent_between(locating_sender.sent_before@, locating_sender.sender.sent());
            assert(sent_between(Seq::<B>::empty(), plain) =~= plain);
            Self::continue_locations(earlier, self.start@, middle, sent, plain);
            self.history@ = continue_history(earlier, sent);
            if is_done {
                Self::located_rows_are_right(self.history@, true);
            }
        }
        self.next = Some(locating_sender.next);
        Ok(is_done)
    }
}

} // verus!
