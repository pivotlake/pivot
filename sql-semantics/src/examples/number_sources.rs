//! Chains of numbers that are not in any table.

#[cfg(verus_only)]
use crate::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, rows_of_one, rows_of_two_lists,
};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, can_send_each, chains_of};
#[cfg(verus_only)]
use crate::pipeline::channels::{self, Channels, NodeIdOutputSpec, node_of_worker, workers_in};
use crate::pipeline::new_column::ColumnBuilder;
#[cfg(verus_only)]
use crate::pipeline::operator::{SenderSpec, all_rows, sent_between};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::sources::{
    self, ItemRule, NullaryFactorySpec, NullarySpec, SourceDefinition, is_proved_source,
};
use crate::pipeline::sources::{create_channel_input, create_source_error};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::NullaryError;
use dispatch::{
    Built, ChannelInputSender, DataFlowDispatcher, NodeIdOutput, NodeWorkQueueChannelFactory,
    Nullary, NullaryFactory, NullaryResult, OperatorIO, RecordBatchOperatorSpec, Sender, Topology,
    UnaryResult, WorkStatus, node_work_queue, values_input,
};
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    crate::pipeline::sources::a_vec_has_its_items,
    crate::pipeline::sources::an_array_has_its_items,
};

const BATCH_ROWS: i64 = 8192;

/// The rows with the integers from `start` on that are less than `end`.
pub open spec fn integers(start: int, end: int) -> Seq<Row> {
    let count = if start < end { (end - start) as nat } else { 0 };
    Seq::new(count, |i: int| seq![Value::Integer(start + i)])
}

/// Sends the integers in order, in any number of batches.
pub open spec fn makes_integers(start: int, end: int) -> SourceDefinition<RecordBatch> {
    |sent: Seq<RecordBatch>, is_finished: bool|
        exists|next: int|
            {
                &&& start <= next <= end
                &&& all_rows(sent) == #[trigger] integers(start, next)
                &&& is_finished ==> next == end
            }
}

/// Makes the integers, one batch after the other.
pub struct MakeIntegers {
    allocator: SlabAllocator,
    next: i64,
    end: i64,
    start: Ghost<int>,
    sent: Ghost<Seq<RecordBatch>>,
}

#[cfg(verus_only)]
impl sources::NullarySpecImpl<RecordBatch> for MakeIntegers {
    closed spec fn definition(&self) -> SourceDefinition<RecordBatch> {
        makes_integers(self.start@, self.end as int)
    }

    closed spec fn invariant(&self) -> bool {
        &&& self.start@ <= self.next <= self.end
        &&& all_rows(self.sent@) == integers(self.start@, self.next as int)
    }

    closed spec fn sent(&self) -> Seq<RecordBatch> {
        self.sent@
    }
}

impl Nullary<RecordBatch> for MakeIntegers {
    fn run(&mut self, sender: &mut dyn Sender<RecordBatch>, io: &mut OperatorIO) -> NullaryResult<
        WorkStatus,
    > {
        let ghost sent_before = sender.sent();
        if self.next == self.end {
            assert(sent_between(sent_before, sent_before) =~= Seq::empty());
            assert(self.sent@ + Seq::<RecordBatch>::empty() =~= self.sent@);
            return Ok(WorkStatus::Pending);
        }
        let first = self.next;
        let end = if self.end as i128 - first as i128 > BATCH_ROWS as i128 {
            first + BATCH_ROWS
        } else {
            self.end
        };
        let batch = match create_integers(&mut self.allocator, first, end) {
            Ok(batch) => batch,
            Err(error) => return Err(create_source_error(error)),
        };
        sender.send(batch)?;
        self.next = end;
        self.sent = Ghost(self.sent@.push(batch));
        proof {
            let earlier = old(self).sent@;
            assert(sent_between(sent_before, sender.sent()) =~= seq![batch]);
            assert(earlier + seq![batch] =~= earlier.push(batch));
            rows_of_two_lists(earlier, seq![batch]);
            rows_of_one(batch);
            assert(integers(self.start@, first as int) + integers(first as int, end as int)
                =~= integers(self.start@, end as int));
        }
        Ok(WorkStatus::Ran)
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: NullaryResult<bool>)
        ensures
            result == Ok::<bool, NullaryError>(true) ==> (final(self).definition())(
                final(self).sent(),
                true,
            ),
    {
        assert(sent_between(sender.sent(), sender.sent()) =~= Seq::empty());
        assert(self.sent@ + Seq::<RecordBatch>::empty() =~= self.sent@);
        Ok(self.next == self.end)
    }
}

/// Creates a batch with the integers from `first` on that are less than `end`.
fn create_integers(allocator: &mut SlabAllocator, first: i64, end: i64) -> (batch: UnaryResult<
    RecordBatch,
>)
    requires
        first < end,
        end - first <= BATCH_ROWS,
    ensures
        batch matches Ok(batch) ==> batch.rows() == integers(first as int, end as int),
{
    let mut numbers = ColumnBuilder::<i64>::new(allocator, (end - first) as usize);
    for number in first..end
        invariant
            numbers.capacity() == end - first,
            numbers@.len() == number - first,
            forall|i: int|
                0 <= i < numbers@.len() ==> #[trigger] numbers@[i] == Value::Integer(first + i),
    {
        numbers.push(allocator, Some(number))?;
    }
    let columns = vec![numbers.finish()];
    let ghost created = columns@;
    let batch = RecordBatch::create(columns);
    proof {
        assert forall|i: int| 0 <= i < end - first implies #[trigger] batch.rows()[i]
            == integers(first as int, end as int)[i] by {
            assert(batch.rows()[i] =~= seq![created[0].values()[i]]);
        }
        assert(batch.rows() =~= integers(first as int, end as int));
    }
    Ok(batch)
}

pub struct MakeIntegersFactory {
    start: i64,
    end: i64,
}

#[cfg(verus_only)]
impl sources::NullaryFactorySpecImpl<RecordBatch> for MakeIntegersFactory {
    closed spec fn definition(&self) -> SourceDefinition<RecordBatch> {
        makes_integers(self.start as int, self.end as int)
    }

    closed spec fn can_build(&self) -> bool {
        self.start <= self.end
    }
}

impl NullaryFactory<RecordBatch> for MakeIntegersFactory {
    type Nullary = MakeIntegers;

    fn build_nullary(self) -> Built<MakeIntegers> {
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
        assert(integers(self.start as int, self.start as int) =~= Seq::empty());
        Built::new(
            MakeIntegers {
                allocator: SlabAllocator::new(false),
                next: self.start,
                end: self.end,
                start: Ghost(self.start as int),
                sent: Ghost(Seq::empty()),
            },
        )
    }
}

proof fn make_integers_is_proved()
    ensures
        is_proved_source::<RecordBatch, MakeIntegers>(),
{
}

/// Whether `factory` makes the integers of `worker`. Its share is between two of the `cuts`.
spec fn is_share(factory: MakeIntegersFactory, cuts: Seq<int>, worker: int) -> bool {
    &&& factory.start == cuts[worker]
    &&& factory.end == cuts[worker + 1]
    &&& cuts[worker] <= cuts[worker + 1]
}

/// Gives each worker its share of the integers from `start` on that are less than `end`.
fn share_integers(worker_count: usize, start: i64, end: i64) -> (shares: (
    Vec<MakeIntegersFactory>,
    Ghost<Seq<int>>,
))
    requires
        worker_count > 0,
        start <= end,
        end - start <= i64::MAX,
    ensures
        shares.0.len() == worker_count,
        shares.1@.len() == worker_count + 1,
        shares.1@[0] == start,
        shares.1@.last() == end,
        forall|w: int| 0 <= w < worker_count ==> is_share(#[trigger] shares.0[w], shares.1@, w),
{
    let mut factories: Vec<MakeIntegersFactory> = Vec::new();
    let mut next = start;
    let ghost mut cuts: Seq<int> = seq![start as int];
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            start <= next <= end,
            end - start <= i64::MAX,
            worker == worker_count ==> next == end,
            factories.len() == worker,
            cuts.len() == worker + 1,
            cuts[0] == start,
            cuts[worker as int] == next,
            forall|w: int| 0 <= w < worker ==> is_share(#[trigger] factories[w], cuts, w),
    {
        let workers_left = (worker_count - worker) as u64;
        let left = (end - next) as u64;
        let share = left / workers_left;
        assert(share <= left && (workers_left == 1 ==> share == left)) by (nonlinear_arith)
            requires
                share == left / workers_left,
                workers_left > 0,
        ;
        let share_end = next + share as i64;
        let ghost (earlier, earlier_cuts) = (factories@, cuts);
        factories.push(MakeIntegersFactory { start: next, end: share_end });
        next = share_end;
        proof {
            cuts = cuts.push(next as int);
            assert forall|w: int| 0 <= w < worker + 1 implies is_share(
                #[trigger] factories[w],
                cuts,
                w,
            ) by {
                if w < worker {
                    assert(is_share(earlier[w], earlier_cuts, w));
                }
            }
        }
    }
    (factories, Ghost(cuts))
}

/// The integers from `start` on that are less than `end`. Each worker makes its share of them.
pub fn make_integers(dispatcher: &DataFlowDispatcher, start: i64, end: i64) -> (numbers:
    RecordBatchOperatorSpec)
    requires
        start <= end,
        end - start <= i64::MAX,
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            numbers.can_send(sent, true) ==> rows_of_workers(sent) == integers(
                start as int,
                end as int,
            ).to_multiset(),
{
    let (factories, Ghost(cuts)) = share_integers(dispatcher.worker_count(), start, end);
    proof {
        make_integers_is_proved();
    }
    let ghost made = factories@;
    let numbers = RecordBatchOperatorSpec::from_nullary(dispatcher, factories);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] numbers.can_send(sent, true) implies
            rows_of_workers(sent) == integers(start as int, end as int).to_multiset() by {
            assert forall|w: int| 0 <= w < sent.len() implies sends_share(
                #[trigger] sent[w],
                cuts,
                w,
            ) by {
                assert(is_share(made[w], cuts, w));
                assert((made[w].definition())(sent[w], true));
            }
            shares_are_all_integers(sent, cuts);
        }
    }
    numbers
}

/// Whether `worker` sent the integers of its share.
spec fn sends_share(sent: Seq<RecordBatch>, cuts: Seq<int>, worker: int) -> bool {
    &&& all_rows(sent) == integers(cuts[worker], cuts[worker + 1])
    &&& cuts[worker] <= cuts[worker + 1]
}

proof fn shares_are_all_integers(sent: Seq<Seq<RecordBatch>>, cuts: Seq<int>)
    requires
        cuts.len() == sent.len() + 1,
        forall|w: int| 0 <= w < sent.len() ==> sends_share(#[trigger] sent[w], cuts, w),
    ensures
        cuts[0] <= cuts.last(),
        rows_of_workers(sent) == integers(cuts[0], cuts.last()).to_multiset(),
    decreases sent.len(),
{
    if sent.len() == 0 {
        assert(integers(cuts[0], cuts[0]) =~= Seq::empty());
    } else {
        let (earlier, earlier_cuts) = (sent.drop_last(), cuts.drop_last());
        assert forall|w: int| 0 <= w < earlier.len() implies sends_share(
            #[trigger] earlier[w],
            earlier_cuts,
            w,
        ) by {
            assert(sends_share(sent[w], cuts, w));
        }
        shares_are_all_integers(earlier, earlier_cuts);
        let cut = earlier_cuts.last();
        assert(sends_share(sent[sent.len() - 1], cuts, sent.len() - 1));
        assert(integers(cuts[0], cut) + integers(cut, cuts.last()) =~= integers(
            cuts[0],
            cuts.last(),
        ));
        vstd::seq_lib::lemma_multiset_commutative(
            integers(cuts[0], cut),
            integers(cut, cuts.last()),
        );
    }
}

/// The numbers in `listed`, and those that are put into the returned sender while the chain runs.
/// All of them are positive.
pub fn collect_positive_numbers(
    dispatcher: &DataFlowDispatcher,
    listed: Vec<i64>,
    capacity: usize,
) -> (result: (ChannelInputSender<i64>, BoxedChain<i64>))
    requires
        capacity > 0,
        forall|i: int| 0 <= i < listed.len() ==> #[trigger] listed[i] > 0,
    ensures
        forall|number: i64| number > 0 ==> #[trigger] result.0.allows(number),
        forall|sent: Seq<Seq<i64>>, is_finished: bool, w: int, i: int|
            #![trigger result.1.can_send(sent, is_finished), sent[w][i]]
            result.1.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i < sent[w].len()
                ==> sent[w][i] > 0,
{
    let (sender, queued) = create_channel_input(
        dispatcher,
        capacity,
        || {  },
        Ghost(|number: i64| number > 0),
    );
    let ghost all_listed = listed@;
    let listed = values_input(dispatcher, listed).boxed();
    let ghost chains = seq![listed, queued];
    let others = [queued];
    let numbers = listed.union_all(others).boxed();
    proof {
        assert(chains_of(listed, others) =~= chains);
        assert forall|sent: Seq<Seq<i64>>, is_finished: bool, w: int, i: int|
            #![trigger numbers.can_send(sent, is_finished), sent[w][i]]
            numbers.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies sent[w][i] > 0 by {
            let number = sent[w][i];
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<i64>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, is_finished)
                    &&& sent.flatten_alt().to_multiset().subset_of(from_chains)
                };
            a_list_is_part_of_all(sent, w, i);
            assert(sent.flatten_alt().to_multiset().contains(number));
            let by_worker = sent_by_chain.flatten_alt();
            let all = by_worker.flatten_alt();
            assert(all.to_multiset().contains(number));
            each_item_is_in_a_list(by_worker, all.index_of(number));
            let (l, j) = choose|l: int, j: int|
                0 <= l < by_worker.len() && 0 <= j < by_worker[l].len() && #[trigger]
                    by_worker[l][j] == number;
            each_item_is_in_a_list(sent_by_chain, l);
            let (c, k) = choose|c: int, k: int|
                0 <= c < sent_by_chain.len() && 0 <= k < sent_by_chain[c].len() && #[trigger]
                    sent_by_chain[c][k] == by_worker[l];
            assert(chains[c].can_send(sent_by_chain[c], is_finished));
            if c == 0 {
                a_list_is_part_of_all(sent_by_chain[0], k, j);
                assert(sent_by_chain[0].flatten_alt().to_multiset().contains(number));
                assert(all_listed.to_multiset().contains(number));
                assert(all_listed[all_listed.index_of(number)] == number);
            } else {
                assert(sent_by_chain[1][k][j] == number);
            }
        }
    }
    (sender, numbers)
}

/// A number that is in the memory of `node`.
pub struct NumberOnNode {
    pub number: i64,
    pub node: usize,
}

#[cfg(verus_only)]
impl channels::NodeIdOutputSpecImpl for NumberOnNode {
    open spec fn node(&self) -> int {
        self.node as int
    }
}

impl NodeIdOutput for NumberOnNode {
    fn node_id(&self) -> usize {
        self.node
    }
}

/// Channels that bring a number to a worker on its node.
pub fn create_channels_to_nodes(topology: Topology) -> (channels: Vec<
    NodeWorkQueueChannelFactory<NumberOnNode>,
>)
    ensures
        channels.len() == workers_in(topology),
        channels.are_connected(),
        forall|number: NumberOnNode|
            number.node < topology.node_count ==> #[trigger] channels.can_carry(number),
        forall|
            sent: Seq<Seq<NumberOnNode>>,
            received: Seq<Seq<NumberOnNode>>,
            is_finished: bool,
            w: int,
            i: int,
        |
            #![trigger channels.can_deliver(sent, received, is_finished), received[w][i]]
            channels.can_deliver(sent, received, is_finished) && 0 <= w < received.len() && 0 <= i
                < received[w].len() ==> received[w][i].node == node_of_worker(topology, w),
{
    let channels = node_work_queue(topology);
    assert forall|
        sent: Seq<Seq<NumberOnNode>>,
        received: Seq<Seq<NumberOnNode>>,
        is_finished: bool,
        w: int,
        i: int,
    |
        #![trigger channels.can_deliver(sent, received, is_finished), received[w][i]]
        channels.can_deliver(sent, received, is_finished) && 0 <= w < received.len() && 0 <= i
            < received[w].len() implies received[w][i].node == node_of_worker(topology, w) by {
        assert(received[w][i].node() == node_of_worker(topology, w));
    }
    channels
}

} // verus!
