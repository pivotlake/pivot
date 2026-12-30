//! A chain of the numbers from one to a bound, which are the first keys of the customers.
//!
//! One worker makes them. Before that, it publishes the number one in a slot, for a scan that
//! leaves out row groups without a smaller number. Both need memory of the ring, which only a
//! worker can get, so neither can be made while the plan is put together.

use super::kit_rows::sends_exactly;
use arrow_array::RecordBatch;
use dispatch::{
    BoundarySlot, Built, DataFlowDispatcher, NullaryError, Nullary, NullaryFactory, NullaryResult,
    OperatorIO, RecordBatchOperatorSpec, Sender, UnaryResult, WorkStatus,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_of_one, rows_of_two_lists};
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::chain::{Chain, have_types, sends_types, worker_count};
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator::{SenderSpec, all_rows, sent_between};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::ValueSlot;
use sql_semantics::pipeline::sources::{
    self, NullaryFactorySpec, NullarySpec, SourceDefinition, a_vec_has_its_items,
    create_source_error, is_proved_source,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::value::{Row, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The largest bound: so many keys fit into one batch.
pub const MOST_CUSTOMERS: i32 = 100_000;

/// The rows with the numbers from one to `last`.
pub open spec fn numbers_up_to(last: int) -> Seq<Row> {
    Seq::new(last as nat, |i: int| seq![Value::Integer(i + 1)])
}

/// Whether the slot is for the number one and no other.
pub open spec fn is_slot_of_one(slot: BoundarySlot) -> bool {
    &&& slot.value_type() == Type::Int32
    &&& forall|value: Value| #[trigger] slot.allows(value) == (value == Value::Integer(1))
}

/// Sends the numbers from one to `last`.
pub open spec fn makes_numbers(last: int) -> SourceDefinition<RecordBatch> {
    |sent: Seq<RecordBatch>, is_finished: bool|
        {
            &&& forall|i: int|
                0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == seq![Type::Int32]
            &&& is_finished ==> all_rows(sent) == numbers_up_to(last)
        }
}

fn create_numbers(last: i32) -> (batch: UnaryResult<RecordBatch>)
    requires
        0 <= last <= MOST_CUSTOMERS,
    ensures
        batch matches Ok(batch) ==> batch.rows() == numbers_up_to(last as int)
            && batch.column_types() == seq![Type::Int32],
{
    let mut allocator = SlabAllocator::new(false);
    let mut numbers = ColumnBuilder::<i32>::new(&mut allocator, last as usize);
    for i in 0..last
        invariant
            0 <= last <= MOST_CUSTOMERS,
            numbers.capacity() == last,
            numbers.column_type() == Type::Int32,
            numbers@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] numbers@[j] == Value::Integer(j + 1),
    {
        numbers.push(&mut allocator, Some(i + 1))?;
    }
    let columns = vec![numbers.finish()];
    let ghost created = columns@;
    let batch = RecordBatch::create(columns);
    proof {
        assert forall|i: int| 0 <= i < last implies #[trigger] batch.rows()[i] == numbers_up_to(
            last as int,
        )[i] by {
            assert(batch.rows()[i] =~= seq![created[0].values()[i]]);
        }
        assert(batch.rows() =~= numbers_up_to(last as int));
        assert(batch.column_types() =~= seq![Type::Int32]);
    }
    Ok(batch)
}

fn publish_one(slot: &BoundarySlot) -> (result: UnaryResult<()>)
    requires
        is_slot_of_one(*slot),
{
    let mut allocator = SlabAllocator::new(false);
    let mut one = ColumnBuilder::<i32>::new(&mut allocator, 1);
    one.push(&mut allocator, Some(1))?;
    let one = one.finish();
    assert(one.values() =~= seq![Value::Integer(1)]);
    slot.publish_value(one);
    Ok(())
}

/// Makes the numbers in one batch.
pub struct MakeNumbers {
    last: i32,
    slot: Arc<BoundarySlot>,
    is_done: bool,
    sent: Ghost<Seq<RecordBatch>>,
}

impl sources::NullarySpecImpl<RecordBatch> for MakeNumbers {
    closed spec fn definition(&self) -> SourceDefinition<RecordBatch> {
        makes_numbers(self.last as int)
    }

    closed spec fn invariant(&self) -> bool {
        &&& 0 <= self.last <= MOST_CUSTOMERS
        &&& is_slot_of_one(*self.slot)
        &&& makes_numbers(self.last as int)(self.sent@, self.is_done)
        &&& !self.is_done ==> self.sent@.len() == 0
    }

    closed spec fn sent(&self) -> Seq<RecordBatch> {
        self.sent@
    }
}

impl Nullary<RecordBatch> for MakeNumbers {
    fn run(&mut self, sender: &mut dyn Sender<RecordBatch>, io: &mut OperatorIO) -> NullaryResult<
        WorkStatus,
    > {
        let ghost sent_before = sender.sent();
        if self.is_done {
            assert(sent_between(sent_before, sent_before) =~= Seq::empty());
            assert(self.sent@ + Seq::<RecordBatch>::empty() =~= self.sent@);
            return Ok(WorkStatus::Pending);
        }
        if let Err(error) = publish_one(&self.slot) {
            return Err(create_source_error(error));
        }
        let batch = match create_numbers(self.last) {
            Ok(batch) => batch,
            Err(error) => return Err(create_source_error(error)),
        };
        sender.send(batch)?;
        self.is_done = true;
        self.sent = Ghost(self.sent@.push(batch));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![batch]);
            assert(old(self).sent@ + seq![batch] =~= seq![batch]);
            assert(old(self).sent@.push(batch) =~= seq![batch]);
            rows_of_one(batch);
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
        Ok(self.is_done)
    }
}

pub struct MakeNumbersFactory {
    last: i32,
    /// Whether another worker makes the numbers.
    is_idle: bool,
    slot: Arc<BoundarySlot>,
}

impl sources::NullaryFactorySpecImpl<RecordBatch> for MakeNumbersFactory {
    closed spec fn definition(&self) -> SourceDefinition<RecordBatch> {
        makes_numbers(self.last as int)
    }

    closed spec fn can_build(&self) -> bool {
        &&& 0 <= self.last <= MOST_CUSTOMERS
        &&& self.is_idle ==> self.last == 0
        &&& is_slot_of_one(*self.slot)
    }
}

impl NullaryFactory<RecordBatch> for MakeNumbersFactory {
    type Nullary = MakeNumbers;

    fn build_nullary(self) -> Built<MakeNumbers> {
        proof {
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
            assert(numbers_up_to(0) =~= Seq::empty());
        }
        Built::new(
            MakeNumbers {
                last: self.last,
                slot: self.slot,
                is_done: self.is_idle,
                sent: Ghost(Seq::empty()),
            },
        )
    }
}

proof fn make_numbers_is_proved()
    ensures
        is_proved_source::<RecordBatch, MakeNumbers>(),
{
}

/// If only the first worker sent rows, they are all rows.
proof fn rows_of_the_first_worker(sent: Seq<Seq<RecordBatch>>, rows: Seq<Row>)
    requires
        sent.len() > 0,
        all_rows(sent[0]) == rows,
        forall|w: int| 1 <= w < sent.len() ==> all_rows(#[trigger] sent[w]).len() == 0,
    ensures
        rows_of_workers(sent) == rows.to_multiset(),
    decreases sent.len(),
{
    let earlier = sent.drop_last();
    if sent.len() == 1 {
        assert(rows_of_workers(earlier) =~= Multiset::<Row>::empty());
        assert(rows_of_workers(sent) =~= rows.to_multiset());
    } else {
        assert forall|w: int| 1 <= w < earlier.len() implies all_rows(#[trigger] earlier[w]).len()
            == 0 by {
            assert(earlier[w] == sent[w]);
        }
        rows_of_the_first_worker(earlier, rows);
        assert(all_rows(sent.last()) =~= Seq::<Row>::empty());
        assert(rows_of_workers(sent) =~= rows.to_multiset());
    }
}

/// The numbers from one to `last`. The number one is in `slot` before they are sent.
pub fn send_numbers(dispatcher: &DataFlowDispatcher, last: i32, slot: &Arc<BoundarySlot>) -> (
    numbers: RecordBatchOperatorSpec)
    requires
        0 <= last <= MOST_CUSTOMERS,
        is_slot_of_one(**slot),
    ensures
        numbers.worker_count() == worker_count(*dispatcher),
        sends_exactly(numbers, numbers_up_to(last as int).to_multiset(), seq![Type::Int32]),
{
    let workers = dispatcher.worker_count();
    let mut factories: Vec<MakeNumbersFactory> = Vec::new();
    for worker in 0..workers
        invariant
            factories.len() == worker,
            0 <= last <= MOST_CUSTOMERS,
            is_slot_of_one(**slot),
            forall|w: int|
                0 <= w < worker ==> {
                    &&& (#[trigger] factories[w]).can_build()
                    &&& factories[w].last == if w == 0 { last } else { 0 }
                },
    {
        let is_idle = worker != 0;
        let last_of_worker = if is_idle { 0 } else { last };
        factories.push(MakeNumbersFactory { last: last_of_worker, is_idle, slot: slot.clone() });
    }
    proof {
        make_numbers_is_proved();
        a_vec_has_its_items(factories);
    }
    let ghost made = factories@;
    let numbers = RecordBatchOperatorSpec::from_nullary(dispatcher, factories);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            numbers.can_send(sent, is_finished) implies have_types(sent, seq![Type::Int32]) by {
            assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
            #[trigger] sent[w][i]).column_types() == seq![Type::Int32] by {
                assert((made[w].definition())(sent[w], is_finished));
            }
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            numbers.can_send(sent, true) implies rows_of_workers(sent) == numbers_up_to(
            last as int,
        ).to_multiset() by {
            assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w])
                == numbers_up_to(made[w].last as int) by {
                assert((made[w].definition())(sent[w], true));
            }
            assert(all_rows(sent[0]) == numbers_up_to(last as int));
            rows_of_the_first_worker(sent, numbers_up_to(last as int));
        }
    }
    numbers
}

} // verus!
