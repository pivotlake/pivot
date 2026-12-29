//! The operator that adds up what all workers summed, and sends each item whose average profit
//! is above the threshold that the store's average gives, with that average.

use super::answer_rows::{
    items_above_are_those_of_each_key, output_of_key, output_of_one_slot,
    rows_without_keys_are_one_group, store_average, the_store_has_one_threshold,
};
use super::key_sums::{
    KeySums, MAX_SLOTS, Slot, a_group_without_a_slot_is_empty, a_row_is_in_the_group_of_its_slot,
    group_of_slot, is_slot_of, key_groups, key_of_slot, slot_of_row,
};
use super::profit_rows::{
    answers, average_value, first_and_count, is_kept_row, is_value_above, item_averages,
    item_types, items_above, store_averages, threshold_row, thresholds,
};
use super::sum_profits::{Partial, rows_of_scan};
use arrow_array::RecordBatch;
use planner::types::Type;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkStatus,
};
use sql_semantics::calculations::convert_decimal;
use sql_semantics::facts::arrivals::{
    rows_of_one, rows_of_two_lists, sending_goes_on, taking_in_goes_on,
};
use sql_semantics::facts::group_bags::are_group_keys;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::{aggregate_to_any, evaluate_group_key, select_group};
use sql_semantics::sql::float::{divide_floats, multiply_floats, round_to_float};
use sql_semantics::sql::operator::holds_for_one_of;
use sql_semantics::sql::value::{Row, Rows, Value, find_place_of_float};
use vstd::float::FloatBitsProperties;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether these are the constants of the query: the store, how many averages a store can have,
/// and what its average is multiplied with.
pub open spec fn are_constants(constants: Row) -> bool {
    &&& constants.len() == 3
    &&& constants[0] is Null || constants[0] is Integer
    &&& constants[1] is Integer
    &&& constants[2] is Float
}

/// Once all sums are there, it sends the items above the threshold for the sales they are of,
/// in batches with the item and its average. It never finishes if `can_finish` is false.
pub open spec fn sends_items(
    constants: Row,
    can_finish: bool,
) -> OperatorDefinition<Partial, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<Partial>, partial: Partial| partial.is_right(constants[0]),
        allows: |history: Seq<Taken<Partial, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == item_types()
                &&& is_finished ==> can_finish && answers(
                    rows_of_items(items_taken(history), rows_of_scan(false)),
                    rows_of_items(items_taken(history), rows_of_scan(true)),
                    constants,
                )(all_rows(sent).to_multiset())
            },
    }
}

/// The average profit of a group, where `None` is NULL.
fn compute_average(slot: Slot) -> (average: Option<f64>)
    ensures
        value_or_null(average) == average_value(slot),
{
    if slot.count == 0 {
        None
    } else {
        Some(divide_floats(convert_decimal(slot.total as i128, 2), round_to_float(slot.count as i128)))
    }
}

/// Where SQL has a float among all of them.
fn find_place(value: f64) -> (place: i128)
    ensures
        place == find_place_of_float(value),
{
    let bits = value.to_bits();
    if bits >= 0x8000_0000_0000_0000 {
        -1 - ((bits - 0x8000_0000_0000_0000) as i128)
    } else {
        bits as i128
    }
}

/// Whether an average is above the threshold, as SQL compares them. `None` is NULL, which
/// is above nothing and has nothing above it.
fn is_average_above(average: Option<f64>, threshold: Option<f64>) -> (is_above: bool)
    ensures
        is_above == is_value_above(value_or_null(average), value_or_null(threshold)),
{
    match (average, threshold) {
        (Some(average), Some(threshold)) => find_place(average) > find_place(threshold),
        _ => false,
    }
}

/// The key that a row of the group of slot `i` has: none if it is the first slot.
pub open spec fn slot_of_key(key: Row) -> int {
    match key[0] {
        Value::Integer(key) => key + 1,
        _ => 0,
    }
}

/// Whether `keys` are those of the slots before `end` whose groups have a row, each once.
pub open spec fn are_keys_of_slots(keys: Seq<Row>, slots: Seq<Slot>, end: int) -> bool {
    &&& keys.no_duplicates()
    &&& forall|i: int|
        0 <= i < end && slots[i].rows > 0 ==> keys.contains(#[trigger] key_of_slot(i))
    &&& forall|j: int|
        0 <= j < keys.len() ==> {
            let i = slot_of_key(#[trigger] keys[j]);
            &&& 0 <= i < end
            &&& keys[j] == key_of_slot(i)
            &&& slots[i].rows > 0
        }
}

/// The group of the next slot has a key that no slot before it has, if it has a row.
proof fn the_next_slot_has_a_new_key(keys: Seq<Row>, slots: Seq<Slot>, i: int)
    requires
        are_keys_of_slots(keys, slots, i),
        0 <= i < slots.len(),
    ensures
        slots[i].rows == 0 ==> are_keys_of_slots(keys, slots, i + 1),
        slots[i].rows > 0 ==> are_keys_of_slots(keys.push(key_of_slot(i)), slots, i + 1),
{
    let key = key_of_slot(i);
    if slots[i].rows > 0 {
        let more = keys.push(key);
        assert(slot_of_key(key) == i);
        assert(!keys.contains(key)) by {
            if keys.contains(key) {
                let j = keys.index_of(key);
                assert(slot_of_key(keys[j]) < i);
            }
        }
        assert forall|j: int| 0 <= j <= i && slots[j].rows > 0 implies more.contains(
            #[trigger] key_of_slot(j),
        ) by {
            if j < i {
                let at = keys.index_of(key_of_slot(j));
                assert(more[at] == key_of_slot(j));
            } else {
                assert(more[more.len() - 1] == key);
            }
        }
    }
}

/// The keys of the groups that have a row are those of the slots that count one.
proof fn slots_with_rows_are_the_groups(sums: &KeySums, keys: Seq<Row>)
    requires
        sums.is_right(),
        are_keys_of_slots(keys, sums.slots@, sums.slots@.len() as int),
    ensures
        are_group_keys(keys, sums.rows@, key_groups()),
{
    let rows = sums.rows@;
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
        evaluate_group_key(key_groups(), row),
    ) by {
        a_row_is_in_the_group_of_its_slot(row);
        let i = slot_of_row(row);
        let group = group_of_slot(rows, i);
        assert(group.count(row) > 0);
        assert(is_slot_of(sums.slots@[i], group));
        assert(group.len() > 0);
        assert(keys.contains(key_of_slot(i)));
    }
    assert forall|j: int| 0 <= j < keys.len() implies select_group(
        rows,
        key_groups(),
        #[trigger] keys[j],
    ).len() > 0 by {
        let i = slot_of_key(keys[j]);
        assert(is_slot_of(sums.slots@[i], group_of_slot(rows, i)));
    }
}

/// The rows of one more key.
proof fn rows_of_one_more_key(keys: Seq<Row>, key: Row, rows_of: spec_fn(Row) -> Rows)
    ensures
        rows_of_items(keys.push(key), rows_of) == rows_of_items(keys, rows_of).add(rows_of(key)),
{
    assert(keys.push(key).drop_last() =~= keys);
}

/// One more row that is waiting to be sent.
proof fn one_more_row_waits(sent: Seq<Row>, unsent: Seq<Row>, row: Row)
    ensures
        (sent + unsent.push(row)).to_multiset() == (sent + unsent).to_multiset().add(
            Multiset::singleton(row),
        ),
{
    assert(sent + unsent.push(row) =~= (sent + unsent).push(row));
    let earlier = (sent + unsent).to_multiset();
    assert(earlier.insert(row) =~= earlier.add(Multiset::singleton(row)));
}

/// The rows of the batches once those that were waiting are sent as one more batch.
proof fn the_waiting_rows_are_sent(batches: Seq<RecordBatch>, batch: RecordBatch)
    ensures
        all_rows(batches.push(batch)) + Seq::<Row>::empty() == all_rows(batches) + batch.rows(),
{
    rows_of_two_lists(batches, seq![batch]);
    rows_of_one(batch);
    assert(batches + seq![batch] =~= batches.push(batch));
    assert(all_rows(batches.push(batch)) + Seq::<Row>::empty() =~= all_rows(batches)
        + batch.rows());
}

/// Sends a batch with the items and their averages in the two columns.
fn send_batch(
    item_column: ColumnBuilder<'static, i32>,
    average_column: ColumnBuilder<'static, f64>,
    sender: &mut dyn Sender<RecordBatch>,
    rows: Ghost<Seq<Row>>,
) -> (result: UnaryResult<Ghost<RecordBatch>>)
    requires
        0 < rows@.len() <= MAX_NEW_ROWS,
        item_column@.len() == rows@.len(),
        average_column@.len() == rows@.len(),
        item_column.column_type() == Type::Int32,
        average_column.column_type() == Type::Float64,
        forall|j: int|
            0 <= j < rows@.len() ==> #[trigger] rows@[j] == seq![
                item_column@[j],
                average_column@[j],
            ],
    ensures
        result matches Ok(batch) ==> {
            &&& final(sender).sent() == old(sender).sent().push(batch@)
            &&& batch@.rows() == rows@
            &&& batch@.column_types() == item_types()
        },
{
    let columns = vec![item_column.finish(), average_column.finish()];
    let batch = RecordBatch::create(columns);
    proof {
        assert(batch.column_types() =~= item_types());
        assert forall|j: int| 0 <= j < rows@.len() implies batch.rows()[j] == rows@[j] by {
            assert(batch.rows()[j] =~= rows@[j]);
        }
        assert(batch.rows() =~= rows@);
    }
    let ghost sent_batch = batch;
    sender.send(batch)?;
    Ok(Ghost(sent_batch))
}

/// The rows that were sent are an answer of the query.
proof fn sent_rows_are_an_answer(
    items: &KeySums,
    of_store: &KeySums,
    store_slot: Slot,
    constants: Row,
    keys: Seq<Row>,
    output: Rows,
)
    requires
        are_constants(constants),
        items.is_right(),
        are_keys_of_slots(keys, items.slots@, items.slots@.len() as int),
        is_slot_of(store_slot, of_store.rows@),
        forall|row: Row| #[trigger]
            of_store.rows@.count(row) > 0 ==> is_kept_row(row, true, constants[0]),
        store_slot.rows > 0 ==> 1 <= constants[1]->Integer_0,
        0 <= constants[1]->Integer_0,
        output == rows_of_items(
            keys,
            output_of_key(
                items.rows@,
                threshold_row(store_average(store_slot), constants[2]),
            ),
        ),
    ensures
        answers(items.rows@, of_store.rows@, constants)(output),
{
    let threshold_row = threshold_row(store_average(store_slot), constants[2]);
    slots_with_rows_are_the_groups(items, keys);
    items_above_are_those_of_each_key(items.rows@, keys, threshold_row);
    let read = the_store_has_one_threshold(of_store.rows@, constants, store_slot);
    let outputs = aggregate_to_any(store_averages(of_store.rows@), seq![], first_and_count());
    assert(outputs(read));
    assert(output == items_above(item_averages(items.rows@), thresholds(read, constants)));
}

pub struct SendItems {
    allocator: SlabAllocator,
    /// How many averages the store can have without the query failing.
    limit: i64,
    /// What the store's average is multiplied with.
    factor: f64,
    /// The sums of each item, for the sales of the store.
    items: KeySums,
    /// The sums of the sales of the store without an address, which are one group.
    of_store: KeySums,
    is_sent: bool,
    /// Why the chain with this operator cannot answer the query, if it cannot. The operator
    /// then fails with this instead of finishing.
    refusal: Option<&'static str>,
    constants: Ghost<Row>,
    history: Ghost<Seq<Taken<Partial, RecordBatch>>>,
}

impl SendItems {
    fn create(
        limit: i64,
        factor: f64,
        refusal: Option<&'static str>,
        constants: Ghost<Row>,
    ) -> (operator: Self)
        requires
            are_constants(constants@),
            constants@[1] == Value::Integer(limit as int),
            constants@[2] == Value::Float(factor),
        ensures
            operator.invariant(),
            operator.definition() == sends_items(constants@, refusal is None),
            operator.history() == Seq::<Taken<Partial, RecordBatch>>::empty(),
    {
        let operator = SendItems {
            allocator: SlabAllocator::new(false),
            limit,
            factor,
            items: KeySums::new(),
            of_store: KeySums::new(),
            is_sent: false,
            refusal,
            constants,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<Partial, RecordBatch> for SendItems {
    closed spec fn definition(&self) -> OperatorDefinition<Partial, RecordBatch> {
        sends_items(self.constants@, self.refusal is None)
    }

    closed spec fn invariant(&self) -> bool {
        let constants = self.constants@;
        let taken = items_taken(self.history@);
        &&& are_constants(constants)
        &&& constants[1] == Value::Integer(self.limit as int)
        &&& constants[2] == Value::Float(self.factor)
        &&& if self.is_sent {
            (sends_items(constants, self.refusal is None).allows)(self.history@, true)
        } else {
            &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            &&& self.items.is_right()
            &&& self.items.rows@ == rows_of_items(taken, rows_of_scan(false))
            &&& self.of_store.is_right()
            &&& self.of_store.rows@ == rows_of_items(taken, rows_of_scan(true))
            &&& forall|row: Row| #[trigger]
                self.of_store.rows@.count(row) > 0 ==> is_kept_row(row, true, constants[0])
            &&& self.history@.len() == 0 ==> self.items.slots@.len() == 0
        }
    }

    closed spec fn history(&self) -> Seq<Taken<Partial, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<Partial, RecordBatch> for SendItems {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        partial: Partial,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let merged = if partial.only_null_keys {
            self.of_store.merge(&partial.sums)
        } else {
            self.items.merge(&partial.sums)
        };
        if let Err(message) = merged {
            return Err(create_error(message));
        }
        self.history = Ghost(before.history@.push(Taken { item: partial, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(before.history@, partial);
            let taken = items_taken(before.history@);
            assert(taken.push(partial).drop_last() =~= taken);
            let nothing = Multiset::<Row>::empty();
            assert(before.items.rows@.add(nothing) =~= before.items.rows@);
            assert(before.of_store.rows@.add(nothing) =~= before.of_store.rows@);
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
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
        Ok(WorkStatus::Pending)
    }

    /// Sends the items above the threshold with their averages, in batches that are not
    /// larger than a new column can be. Fails if the store has more averages than the query
    /// allows.
    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost constants = self.constants@;
        let ghost kept_items = self.items.rows@;
        let ghost kept_of_store = self.of_store.rows@;
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if let Some(reason) = self.refusal {
            return Err(create_error(reason));
        }
        let store_slot = if self.of_store.slots.len() > 0 {
            self.of_store.slots[0]
        } else {
            Slot { rows: 0, count: 0, total: 0 }
        };
        proof {
            rows_without_keys_are_one_group(kept_of_store, constants[0]);
            if self.of_store.slots@.len() == 0 {
                a_group_without_a_slot_is_empty(kept_of_store, 0, 0);
            }
            assert(is_slot_of(store_slot, kept_of_store));
        }
        let average_count: i64 = if store_slot.rows > 0 {
            1
        } else {
            0
        };
        if average_count > self.limit {
            return Err(create_error("the store has more averages than the query allows"));
        }
        let of_store = if store_slot.rows > 0 {
            compute_average(store_slot)
        } else {
            None
        };
        let threshold = match of_store {
            Some(of_store) => Some(multiply_floats(self.factor, of_store)),
            None => None,
        };
        let ghost threshold_row = threshold_row(store_average(store_slot), constants[2]);
        assert(threshold_row[1] == value_or_null(threshold));
        let ghost output_of = output_of_key(kept_items, threshold_row);

        let slot_count = self.items.slots.len();
        let mut item_column = ColumnBuilder::<i32>::new(&mut self.allocator, MAX_NEW_ROWS);
        let mut average_column = ColumnBuilder::<f64>::new(&mut self.allocator, MAX_NEW_ROWS);
        let mut unsent: usize = 0;
        let ghost mut keys = Seq::<Row>::empty();
        let ghost mut batches = Seq::<RecordBatch>::empty();
        let ghost mut unsent_rows = Seq::<Row>::empty();
        proof {
            assert(all_rows(batches) =~= Seq::<Row>::empty());
            assert((all_rows(batches) + unsent_rows).to_multiset() =~= Multiset::<Row>::empty());
            assert(sent_before + batches =~= sent_before);
        }
        for i in 0..slot_count
            invariant
                slot_count == self.items.slots@.len(),
                self.items == before.items,
                self.constants == before.constants,
                self.history == before.history,
                self.limit == before.limit,
                self.factor == before.factor,
                self.of_store == before.of_store,
                self.refusal == before.refusal,
                !self.is_sent,
                self.items.is_right(),
                kept_items == self.items.rows@,
                slot_count == 0 ==> batches.len() == 0 && unsent == 0,
                threshold_row.len() == 2,
                threshold_row[1] == value_or_null(threshold),
                output_of == output_of_key(kept_items, threshold_row),
                sender.sent() == sent_before + batches,
                unsent <= MAX_NEW_ROWS,
                unsent == unsent_rows.len(),
                item_column@.len() == unsent,
                average_column@.len() == unsent,
                item_column.capacity() == MAX_NEW_ROWS,
                average_column.capacity() == MAX_NEW_ROWS,
                item_column.column_type() == Type::Int32,
                average_column.column_type() == Type::Float64,
                forall|j: int|
                    0 <= j < batches.len() ==> (#[trigger] batches[j]).column_types() == item_types(),
                forall|j: int|
                    0 <= j < unsent ==> #[trigger] unsent_rows[j] == seq![
                        item_column@[j],
                        average_column@[j],
                    ],
                (all_rows(batches) + unsent_rows).to_multiset() == rows_of_items(keys, output_of),
                are_keys_of_slots(keys, self.items.slots@, i as int),
        {
            let slot = self.items.slots[i];
            proof {
                the_next_slot_has_a_new_key(keys, self.items.slots@, i as int);
            }
            if slot.rows > 0 {
                let ghost key = key_of_slot(i as int);
                let average = compute_average(slot);
                proof {
                    assert(is_slot_of(slot, group_of_slot(kept_items, i as int)));
                    output_of_one_slot(kept_items, i as int, slot, threshold_row);
                    rows_of_one_more_key(keys, key, output_of);
                    keys = keys.push(key);
                }
                if is_average_above(average, threshold) {
                    if unsent == MAX_NEW_ROWS {
                        let batch = send_batch(
                            item_column,
                            average_column,
                            sender,
                            Ghost(unsent_rows),
                        )?;
                        proof {
                            the_waiting_rows_are_sent(batches, batch@);
                            assert(sent_before + batches.push(batch@) =~= (sent_before
                                + batches).push(batch@));
                            batches = batches.push(batch@);
                            unsent_rows = Seq::empty();
                        }
                        item_column = ColumnBuilder::<i32>::new(&mut self.allocator, MAX_NEW_ROWS);
                        average_column = ColumnBuilder::<f64>::new(&mut self.allocator, MAX_NEW_ROWS);
                        unsent = 0;
                    }
                    let item = if i == 0 {
                        None
                    } else {
                        Some((i - 1) as i32)
                    };
                    item_column.push(&mut self.allocator, item)?;
                    average_column.push(&mut self.allocator, average)?;
                    unsent = unsent + 1;
                    proof {
                        let row = seq![key[0], average_value(slot)];
                        one_more_row_waits(all_rows(batches), unsent_rows, row);
                        unsent_rows = unsent_rows.push(row);
                    }
                } else {
                    proof {
                        let earlier = (all_rows(batches) + unsent_rows).to_multiset();
                        assert(earlier.add(Multiset::empty()) =~= earlier);
                    }
                }
            }
        }
        if unsent > 0 {
            let batch = send_batch(item_column, average_column, sender, Ghost(unsent_rows))?;
            proof {
                the_waiting_rows_are_sent(batches, batch@);
                assert(sent_before + batches.push(batch@) =~= (sent_before + batches).push(batch@));
                batches = batches.push(batch@);
                unsent_rows = Seq::empty();
            }
        }
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, batches));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= batches);
            assert(all_rows(batches) + Seq::<Row>::empty() =~= all_rows(batches));
            if before.history@.len() > 0 {
                sending_goes_on(before.history@, batches);
                assert(Seq::<RecordBatch>::empty() + batches =~= batches);
            } else {
                assert(batches =~= Seq::<RecordBatch>::empty());
            }
            assert(items_sent(self.history@) == batches);
            sent_rows_are_an_answer(
                &self.items,
                &self.of_store,
                store_slot,
                constants,
                keys,
                all_rows(batches).to_multiset(),
            );
        }
        Ok(true)
    }
}

pub proof fn send_items_is_proved()
    ensures
        is_proved::<Partial, RecordBatch, SendItems>(),
{
}

/// Creates the operator, on the worker that runs it.
pub struct SendItemsFactory {
    pub limit: i64,
    pub factor: f64,
    pub refusal: Option<&'static str>,
    pub constants: Ghost<Row>,
}

impl operator::UnaryFactorySpecImpl<Partial, RecordBatch> for SendItemsFactory {
    open spec fn definition(&self) -> OperatorDefinition<Partial, RecordBatch> {
        sends_items(self.constants@, self.refusal is None)
    }

    open spec fn can_build(&self) -> bool {
        &&& are_constants(self.constants@)
        &&& self.constants@[1] == Value::Integer(self.limit as int)
        &&& self.constants@[2] == Value::Float(self.factor)
    }
}

impl UnaryFactory<Partial, RecordBatch> for SendItemsFactory {
    type Unary = SendItems;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<SendItems> {
        Built::new(SendItems::create(self.limit, self.factor, self.refusal, self.constants))
    }
}

} // verus!
