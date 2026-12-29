//! The operator that sums up the prices of the sales of the stores of one worker, for each store
//! and item, and that sends the low revenues once all sales are there: for each store, the
//! average of its revenues is computed from the sales of one scan, and the revenues of the sales
//! of the other scan that are at most a part of that average are sent.

use super::plan_parts::{averages, low_revenues, low_revenues_of, revenues};
use super::price_chunks::{PriceChunk, are_entries_of, rows_if_kind, rows_of_kind};
use super::price_sums::{
    HAS_PRICES, NO_SALES, PriceSums, are_keys_of_slots, group_of_slot, is_row_of_store,
    is_slot_of, item_of_slot, key_of_slot, revenue_of, the_next_slot_has_a_new_key,
};
use super::revenue_parts::{are_of_class, low_revenues_of_parts};
use super::send_prices::MAX_STORES;
use super::waiting_sums::{PartEntries, WaitingSums, are_empty_parts, create_parts};
use super::store_revenues::{
    RevenueCounts, average_value, compute_average, count_revenues, find_place, is_low_value,
    is_revenue_low, low_revenues_are_rows_of_keys, low_row_of_a_slot, low_rows,
    no_average_has_no_low_revenues, rows_of_one_more_key, the_store_has_one_average,
};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkStatus,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    rows_of_one, rows_of_two_lists, sending_goes_on, taking_in_goes_on,
};
use sql_semantics::facts::row_bags::{one_item_gets_more, rows_of_items, same_rows_of_each};
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::float::{float_product, multiply_floats};
use sql_semantics::sql::value::{Row, Rows, Value, find_place_of_float};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The types of the columns of a low revenue: the item, the revenue and the store.
pub open spec fn low_revenue_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32]
}

/// The sums of the sales of one store.
pub struct StoreSums {
    /// Of the sales whose revenues are compared with the average.
    pub compared: WaitingSums,
    /// Of the sales that the average is computed of.
    pub averaged: WaitingSums,
}

impl StoreSums {
    /// Whether every sale was added to the sums.
    pub open spec fn has_all_added(&self) -> bool {
        self.compared.has_all_added() && self.averaged.has_all_added()
    }
}

pub open spec fn rows_compared() -> spec_fn(StoreSums) -> Rows {
    |sums: StoreSums| sums.compared.rows()
}

pub open spec fn rows_averaged() -> spec_fn(StoreSums) -> Rows {
    |sums: StoreSums| sums.averaged.rows()
}

/// Whether the sums at each place are of sales of the store with that key.
pub open spec fn are_stores(stores: Seq<StoreSums>) -> bool {
    &&& stores.len() <= MAX_STORES
    &&& forall|s: int|
        0 <= s < stores.len() ==> (#[trigger] stores[s]).compared.is_right(s)
            && stores[s].averaged.is_right(s)
}

/// The low revenues of the sales of one store.
pub open spec fn low_revenues_of_store(factor: Value) -> spec_fn(StoreSums) -> Rows {
    |sums: StoreSums| low_revenues_of(sums.compared.rows(), sums.averaged.rows(), factor)
}

/// Once all sales are there, it sends the low revenues of the sales that it took in, where
/// those of the one scan are compared with the averages of those of the other.
pub open spec fn picks_low_revenues(factor: Value, worker_count: int) -> OperatorDefinition<
    PriceChunk,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<PriceChunk>, chunk: PriceChunk| chunk.is_right(worker_count),
        allows: |history: Seq<Taken<PriceChunk, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                let taken = items_taken(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types()
                        == low_revenue_types()
                &&& is_finished ==> all_rows(sent).to_multiset() == low_revenues_of(
                    rows_of_items(taken, rows_of_kind(false)),
                    rows_of_items(taken, rows_of_kind(true)),
                    factor,
                )
            },
    }
}

/// One more store without sales adds nothing.
proof fn a_store_without_sales_adds_nothing(stores: Seq<StoreSums>, sums: StoreSums)
    requires
        sums.compared.rows() == Multiset::<Row>::empty(),
        sums.averaged.rows() == Multiset::<Row>::empty(),
    ensures
        rows_of_items(stores.push(sums), rows_compared()) == rows_of_items(stores, rows_compared()),
        rows_of_items(stores.push(sums), rows_averaged()) == rows_of_items(stores, rows_averaged()),
{
    assert(stores.push(sums).drop_last() =~= stores);
    let compared = rows_of_items(stores, rows_compared());
    let averaged = rows_of_items(stores, rows_averaged());
    assert(compared.add(Multiset::<Row>::empty()) =~= compared);
    assert(averaged.add(Multiset::<Row>::empty()) =~= averaged);
}

/// Takes in the sales of a chunk for the sums of their store. Fails with what is wrong if the key
/// of the store or of an item is too large, or if a sum gets too large.
fn add_chunk(
    stores: &mut Vec<StoreSums>,
    parts: &mut Vec<PartEntries>,
    chunk: PriceChunk,
    Ghost(worker_count): Ghost<int>,
) -> (result: Result<(), &'static str>)
    requires
        are_stores(old(stores)@),
        are_empty_parts(old(parts)@),
        chunk.is_right(worker_count),
    ensures
        result is Ok ==> {
            &&& are_stores(final(stores)@)
            &&& are_empty_parts(final(parts)@)
            &&& final(stores)@.len() > 0
            &&& rows_of_items(final(stores)@, rows_compared()) == rows_of_items(
                old(stores)@,
                rows_compared(),
            ).add(rows_if_kind(chunk, false))
            &&& rows_of_items(final(stores)@, rows_averaged()) == rows_of_items(
                old(stores)@,
                rows_averaged(),
            ).add(rows_if_kind(chunk, true))
        },
{
    let ghost given = stores@;
    let ghost nothing = Multiset::<Row>::empty();
    let store = chunk.store as usize;
    if store >= MAX_STORES {
        return Err("the key of a store is too large for its sums");
    }
    while stores.len() <= store
        invariant
            store < MAX_STORES,
            are_stores(stores@),
            rows_of_items(stores@, rows_compared()) == rows_of_items(given, rows_compared()),
            rows_of_items(stores@, rows_averaged()) == rows_of_items(given, rows_averaged()),
        decreases store + 1 - stores.len(),
    {
        let ghost earlier = stores@;
        let sums = StoreSums { compared: WaitingSums::new(), averaged: WaitingSums::new() };
        proof {
            a_store_without_sales_adds_nothing(earlier, sums);
        }
        stores.push(sums);
        assert forall|s: int| 0 <= s < stores.len() implies (#[trigger] stores[s]).compared.is_right(s)
            && stores[s].averaged.is_right(s) by {
            if s < earlier.len() {
                assert(stores[s] == earlier[s]);
            }
        }
    }
    let ghost before = stores@;
    let ghost more = chunk.rows@.to_multiset();
    let is_for_averages = chunk.is_for_averages;
    assert(before[store as int].compared.is_right(store as int));
    assert(before[store as int].averaged.is_right(store as int));
    if is_for_averages {
        stores[store].averaged.add_chunk(chunk, parts, Ghost(store as int))?;
    } else {
        stores[store].compared.add_chunk(chunk, parts, Ghost(store as int))?;
    }
    proof {
        let after = stores@;
        assert(after =~= before.update(store as int, after[store as int]));
        let (compared, averaged) = (
            rows_of_items(before, rows_compared()),
            rows_of_items(before, rows_averaged()),
        );
        if is_for_averages {
            one_item_gets_more(before, after, store as int, rows_averaged(), more);
            assert(rows_compared()(after[store as int]) =~= rows_compared()(
                before[store as int],
            ).add(nothing));
            one_item_gets_more(before, after, store as int, rows_compared(), nothing);
            assert(compared.add(nothing) =~= compared);
        } else {
            one_item_gets_more(before, after, store as int, rows_compared(), more);
            assert(rows_averaged()(after[store as int]) =~= rows_averaged()(
                before[store as int],
            ).add(nothing));
            one_item_gets_more(before, after, store as int, rows_averaged(), nothing);
            assert(averaged.add(nothing) =~= averaged);
        }
        assert forall|s: int| 0 <= s < after.len() implies (#[trigger] after[s]).compared.is_right(s)
            && after[s].averaged.is_right(s) by {
            if s != store {
                assert(after[s] == before[s]);
            }
        }
    }
    Ok(())
}

/// One more row that is waiting to be sent.
proof fn one_more_row_waits(sent: Seq<Row>, unsent: Seq<Row>, row: Row)
    ensures
        (sent + unsent.push(row)).to_multiset() == (sent + unsent).to_multiset().insert(row),
{
    assert(sent + unsent.push(row) =~= (sent + unsent).push(row));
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

/// The low revenues that are written: those of the batches that were sent, and those that wait
/// in the columns of the next batch.
struct Output {
    items: ColumnBuilder<'static, i32>,
    revenues: ColumnBuilder<'static, Decimal>,
    stores: ColumnBuilder<'static, i32>,
    /// How many rows wait.
    unsent: usize,
    batches: Ghost<Seq<RecordBatch>>,
    unsent_rows: Ghost<Seq<Row>>,
}

impl Output {
    spec fn is_right(&self) -> bool {
        &&& self.unsent <= MAX_NEW_ROWS
        &&& self.unsent == self.unsent_rows@.len()
        &&& self.items@.len() == self.unsent
        &&& self.revenues@.len() == self.unsent
        &&& self.stores@.len() == self.unsent
        &&& self.items.capacity() == MAX_NEW_ROWS
        &&& self.revenues.capacity() == MAX_NEW_ROWS
        &&& self.stores.capacity() == MAX_NEW_ROWS
        &&& self.items.column_type() == Type::Int32
        &&& self.revenues.column_type() == (Type::Decimal { precision: 38, scale: 2 })
        &&& self.stores.column_type() == Type::Int32
        &&& forall|j: int|
            0 <= j < self.batches@.len() ==> (#[trigger] self.batches@[j]).column_types()
                == low_revenue_types()
        &&& forall|j: int|
            0 <= j < self.unsent ==> #[trigger] self.unsent_rows@[j] == seq![
                self.items@[j],
                self.revenues@[j],
                self.stores@[j],
            ]
    }

    /// All rows that were written.
    spec fn rows(&self) -> Rows {
        (all_rows(self.batches@) + self.unsent_rows@).to_multiset()
    }

    fn new(allocator: &mut SlabAllocator) -> (output: Self)
        ensures
            output.is_right(),
            output.batches@ == Seq::<RecordBatch>::empty(),
            output.unsent == 0,
            output.rows() == Multiset::<Row>::empty(),
    {
        let output = Output {
            items: ColumnBuilder::<i32>::new(allocator, MAX_NEW_ROWS),
            revenues: ColumnBuilder::<Decimal>::with_scale(allocator, MAX_NEW_ROWS, 2),
            stores: ColumnBuilder::<i32>::new(allocator, MAX_NEW_ROWS),
            unsent: 0,
            batches: Ghost(Seq::empty()),
            unsent_rows: Ghost(Seq::empty()),
        };
        proof {
            assert(all_rows(output.batches@) =~= Seq::<Row>::empty());
            assert((all_rows(output.batches@) + output.unsent_rows@).to_multiset()
                =~= Multiset::<Row>::empty());
        }
        output
    }

    /// Sends the rows that wait as a batch.
    fn send(
        &mut self,
        allocator: &mut SlabAllocator,
        sender: &mut dyn Sender<RecordBatch>,
        Ghost(sent_before): Ghost<Seq<RecordBatch>>,
    ) -> (result: UnaryResult<()>)
        requires
            old(self).is_right(),
            old(self).unsent > 0,
            old(sender).sent() == sent_before + old(self).batches@,
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).unsent == 0
                &&& final(sender).sent() == sent_before + final(self).batches@
                &&& final(self).rows() == old(self).rows()
            },
    {
        let ghost rows = self.unsent_rows@;
        let ghost batches = self.batches@;
        let mut items = ColumnBuilder::<i32>::new(allocator, MAX_NEW_ROWS);
        let mut revenues = ColumnBuilder::<Decimal>::with_scale(allocator, MAX_NEW_ROWS, 2);
        let mut stores = ColumnBuilder::<i32>::new(allocator, MAX_NEW_ROWS);
        core::mem::swap(&mut self.items, &mut items);
        core::mem::swap(&mut self.revenues, &mut revenues);
        core::mem::swap(&mut self.stores, &mut stores);
        let columns: Vec<ArrayRef> = vec![items.finish(), revenues.finish(), stores.finish()];
        let batch = RecordBatch::create(columns);
        proof {
            assert(batch.column_types() =~= low_revenue_types());
            assert forall|j: int| 0 <= j < rows.len() implies batch.rows()[j] == rows[j] by {
                assert(batch.rows()[j] =~= rows[j]);
            }
            assert(batch.rows() =~= rows);
        }
        let ghost sent_batch = batch;
        sender.send(batch)?;
        self.batches = Ghost(batches.push(sent_batch));
        self.unsent_rows = Ghost(Seq::empty());
        self.unsent = 0;
        proof {
            the_waiting_rows_are_sent(batches, sent_batch);
            assert(sent_before + batches.push(sent_batch) =~= (sent_before + batches).push(
                sent_batch,
            ));
        }
        Ok(())
    }

    /// Writes one low revenue. A batch is sent first, if there is no room for more rows.
    fn add(
        &mut self,
        allocator: &mut SlabAllocator,
        item: Option<i32>,
        total: i64,
        store: i32,
        sender: &mut dyn Sender<RecordBatch>,
        Ghost(sent_before): Ghost<Seq<RecordBatch>>,
    ) -> (result: UnaryResult<()>)
        requires
            old(self).is_right(),
            old(sender).sent() == sent_before + old(self).batches@,
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(sender).sent() == sent_before + final(self).batches@
                &&& final(self).rows() == old(self).rows().insert(
                    seq![
                        value_or_null(item),
                        Value::Decimal { digits: total as int, scale: 2 },
                        Value::Integer(store as int),
                    ],
                )
            },
    {
        if self.unsent == MAX_NEW_ROWS {
            self.send(allocator, sender, Ghost(sent_before))?;
        }
        let ghost before = *self;
        let ghost row = seq![
            value_or_null(item),
            Value::Decimal { digits: total as int, scale: 2 },
            Value::Integer(store as int),
        ];
        self.items.push(allocator, item)?;
        self.revenues.push(allocator, Some(Decimal { digits: total as i128, scale: 2 }))?;
        self.stores.push(allocator, Some(store))?;
        self.unsent = self.unsent + 1;
        self.unsent_rows = Ghost(before.unsent_rows@.push(row));
        proof {
            one_more_row_waits(all_rows(before.batches@), before.unsent_rows@, row);
        }
        Ok(())
    }
}

/// Writes the low revenues of the sales of one store.
fn write_low_revenues(
    sums: &StoreSums,
    store: usize,
    factor: f64,
    output: &mut Output,
    allocator: &mut SlabAllocator,
    sender: &mut dyn Sender<RecordBatch>,
    Ghost(sent_before): Ghost<Seq<RecordBatch>>,
) -> (result: UnaryResult<()>)
    requires
        store < MAX_STORES,
        sums.compared.is_right(store as int),
        sums.averaged.is_right(store as int),
        sums.has_all_added(),
        old(output).is_right(),
        old(sender).sent() == sent_before + old(output).batches@,
    ensures
        result is Ok ==> {
            &&& final(output).is_right()
            &&& final(sender).sent() == sent_before + final(output).batches@
            &&& final(output).rows() == old(output).rows().add(
                low_revenues_of(sums.compared.rows(), sums.averaged.rows(), Value::Float(factor)),
            )
        },
{
    let compared = &sums.compared.sums;
    let ghost sold = compared.rows@;
    let ghost sold_again = sums.averaged.sums.rows@;
    proof {
        sums.compared.nothing_waits();
        sums.averaged.nothing_waits();
    }
    let ghost factor_value = Value::Float(factor);
    let ghost store_key = store as int;
    let ghost given = output.rows();
    let ghost nothing = Multiset::<Row>::empty();
    let counts = match count_revenues(&sums.averaged.sums, Ghost(store_key)) {
        Ok(counts) => counts,
        Err(message) => {
            return Err(create_error(message));
        },
    };
    proof {
        the_store_has_one_average(sold_again, store_key, counts);
    }
    if counts.rows == 0 {
        proof {
            no_average_has_no_low_revenues(revenues(sold), factor_value);
            assert(given.add(nothing) =~= given);
        }
        return Ok(());
    }
    let threshold_place: Option<i128> = match compute_average(counts) {
        Some(average) => Some(find_place(multiply_floats(factor, average))),
        None => None,
    };
    let ghost average = average_value(counts);
    let ghost average_row = seq![Value::Integer(store_key), average];
    let ghost low_of = low_rows(sold, average_row, factor_value);
    let slot_count = compared.states.len();
    let ghost mut keys = Seq::<Row>::empty();
    proof {
        assert(given.add(nothing) =~= given);
    }
    for i in 0..slot_count
        invariant
            slot_count == compared.states@.len(),
            compared.is_right(store_key),
            sold == compared.rows@,
            store < MAX_STORES,
            store_key == store,
            factor_value == Value::Float(factor),
            average is Null || average is Float,
            threshold_place is None ==> average == Value::Null,
            threshold_place matches Some(place) ==> average matches Value::Float(of_store) && place
                == find_place_of_float(float_product(factor, of_store)),
            average_row == seq![Value::Integer(store_key), average],
            low_of == low_rows(sold, average_row, factor_value),
            output.is_right(),
            sender.sent() == sent_before + output.batches@,
            are_keys_of_slots(keys, compared.states@, store_key, i as int),
            output.rows() == given.add(rows_of_items(keys, low_of)),
    {
        let state = compared.states[i];
        proof {
            the_next_slot_has_a_new_key(keys, compared.states@, store_key, i as int);
        }
        if state != NO_SALES {
            let total = compared.totals[i];
            let ghost key = key_of_slot(store_key, i as int);
            let ghost written = rows_of_items(keys, low_of);
            proof {
                assert(is_slot_of(state, total, group_of_slot(sold, store_key, i as int)));
                low_row_of_a_slot(sold, store_key, i as int, state, total, average, factor_value);
                rows_of_one_more_key(keys, key, low_of);
                keys = keys.push(key);
            }
            let is_low = state == HAS_PRICES && match threshold_place {
                Some(place) => is_revenue_low(total, place),
                None => false,
            };
            assert(is_low == is_low_value(revenue_of(state, total), factor_value, average));
            if is_low {
                let item = if i == 0 {
                    None
                } else {
                    Some((i - 1) as i32)
                };
                output.add(allocator, item, total, store as i32, sender, Ghost(sent_before))?;
                proof {
                    let row = seq![
                        item_of_slot(i as int),
                        revenue_of(state, total),
                        Value::Integer(store_key),
                    ];
                    assert(given.add(written).insert(row) =~= given.add(
                        written.add(Multiset::singleton(row)),
                    ));
                }
            } else {
                proof {
                    assert(written.add(Multiset::<Row>::empty()) =~= written);
                }
            }
        }
    }
    proof {
        compared.slots_with_sales_are_the_groups(store_key, keys);
        low_revenues_are_rows_of_keys(sold, keys, average_row, factor_value);
    }
    Ok(())
}

/// The sales of the stores are in classes by the key of their store.
proof fn low_revenues_of_stores_add_up(stores: Seq<StoreSums>, factor: Value)
    requires
        are_stores(stores),
        forall|s: int| 0 <= s < stores.len() ==> (#[trigger] stores[s]).has_all_added(),
    ensures
        rows_of_items(stores, low_revenues_of_store(factor)) == low_revenues_of(
            rows_of_items(stores, rows_compared()),
            rows_of_items(stores, rows_averaged()),
            factor,
        ),
{
    let class_of = |store: Value| store->Integer_0;
    let (first_of, second_of) = (rows_compared(), rows_averaged());
    assert forall|p: int|
        #![trigger stores[p]]
        0 <= p < stores.len() implies are_of_class(first_of(stores[p]), class_of, p)
        && are_of_class(second_of(stores[p]), class_of, p) by {
        assert(stores[p].compared.is_right(p) && stores[p].averaged.is_right(p));
        assert(stores[p].has_all_added());
        stores[p].compared.nothing_waits();
        stores[p].averaged.nothing_waits();
        assert forall|row: Row| #[trigger] first_of(stores[p]).count(row) > 0 implies row[0]
            == Value::Integer(p) by {
            assert(is_row_of_store(row, p));
        }
        assert forall|row: Row| #[trigger] second_of(stores[p]).count(row) > 0 implies row[0]
            == Value::Integer(p) by {
            assert(is_row_of_store(row, p));
        }
    }
    low_revenues_of_parts(stores, first_of, second_of, class_of, factor);
    same_rows_of_each(
        stores,
        low_revenues_of_store(factor),
        stores,
        |part: StoreSums| low_revenues_of(first_of(part), second_of(part), factor),
    );
}

/// The low revenues of one more store.
proof fn rows_of_one_more_store(stores: Seq<StoreSums>, s: int, factor: Value)
    requires
        0 <= s < stores.len(),
    ensures
        rows_of_items(stores.take(s + 1), low_revenues_of_store(factor)) == rows_of_items(
            stores.take(s),
            low_revenues_of_store(factor),
        ).add(low_revenues_of_store(factor)(stores[s])),
{
    assert(stores.take(s + 1).drop_last() =~= stores.take(s));
    assert(stores.take(s + 1).last() == stores[s]);
}

/// Adds the sales of all chunks that wait to the sums of their stores.
fn add_all_waiting(stores: &mut Vec<StoreSums>, parts: &mut Vec<PartEntries>) -> (result: Result<
    (),
    &'static str,
>)
    requires
        are_stores(old(stores)@),
        are_empty_parts(old(parts)@),
    ensures
        result is Ok ==> {
            &&& are_stores(final(stores)@)
            &&& final(stores)@.len() == old(stores)@.len()
            &&& forall|s: int|
                0 <= s < final(stores)@.len() ==> (#[trigger] final(stores)@[s]).has_all_added()
            &&& rows_of_items(final(stores)@, rows_compared()) == rows_of_items(
                old(stores)@,
                rows_compared(),
            )
            &&& rows_of_items(final(stores)@, rows_averaged()) == rows_of_items(
                old(stores)@,
                rows_averaged(),
            )
        },
{
    let ghost given = stores@;
    let store_count = stores.len();
    for store in 0..store_count
        invariant
            store_count == stores@.len(),
            store_count == given.len(),
            are_stores(stores@),
            are_empty_parts(parts@),
            forall|s: int|
                0 <= s < store_count ==> rows_compared()(#[trigger] stores@[s]) == rows_compared()(
                    given[s],
                ) && rows_averaged()(stores@[s]) == rows_averaged()(given[s]),
            forall|s: int| 0 <= s < store ==> (#[trigger] stores@[s]).has_all_added(),
    {
        let ghost before = stores@;
        assert(before[store as int].compared.is_right(store as int));
        assert(before[store as int].averaged.is_right(store as int));
        stores[store].compared.add_waiting(parts, Ghost(store as int))?;
        stores[store].averaged.add_waiting(parts, Ghost(store as int))?;
        proof {
            let after = stores@;
            assert(after =~= before.update(store as int, after[store as int]));
            assert forall|s: int| 0 <= s < after.len() implies (#[trigger] after[s]).compared.is_right(s)
                && after[s].averaged.is_right(s) by {
                if s != store {
                    assert(after[s] == before[s]);
                }
            }
            assert forall|s: int| 0 <= s < store_count implies rows_compared()(#[trigger] after[s])
                == rows_compared()(given[s]) && rows_averaged()(after[s]) == rows_averaged()(
                given[s],
            ) by {
                if s != store {
                    assert(after[s] == before[s]);
                }
            }
            assert forall|s: int| 0 <= s < store + 1 implies (#[trigger] after[s]).has_all_added() by {
                if s != store {
                    assert(after[s] == before[s]);
                }
            }
        }
    }
    proof {
        same_rows_of_each(stores@, rows_compared(), given, rows_compared());
        same_rows_of_each(stores@, rows_averaged(), given, rows_averaged());
    }
    Ok(())
}

pub struct PickLowRevenues {
    allocator: SlabAllocator,
    /// The part of the average of its store that a low revenue is at most.
    factor: f64,
    /// The sums of each store, at the place that its key gives.
    stores: Vec<StoreSums>,
    /// The lists that sales are put in before they are added to the sums.
    parts: Vec<PartEntries>,
    is_sent: bool,
    worker_count: Ghost<int>,
    history: Ghost<Seq<Taken<PriceChunk, RecordBatch>>>,
}

impl PickLowRevenues {
    fn create(factor: f64, worker_count: Ghost<int>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == picks_low_revenues(Value::Float(factor), worker_count@),
            operator.history() == Seq::<Taken<PriceChunk, RecordBatch>>::empty(),
    {
        let operator = PickLowRevenues {
            allocator: SlabAllocator::new(false),
            factor,
            stores: Vec::new(),
            parts: create_parts(),
            is_sent: false,
            worker_count,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        operator
    }

    spec fn own_definition(&self) -> OperatorDefinition<PriceChunk, RecordBatch> {
        picks_low_revenues(Value::Float(self.factor), self.worker_count@)
    }
}

impl operator::UnarySpecImpl<PriceChunk, RecordBatch> for PickLowRevenues {
    closed spec fn definition(&self) -> OperatorDefinition<PriceChunk, RecordBatch> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let taken = items_taken(self.history@);
        if self.is_sent {
            (self.own_definition().allows)(self.history@, true)
        } else {
            &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            &&& are_stores(self.stores@)
            &&& are_empty_parts(self.parts@)
            &&& rows_of_items(self.stores@, rows_compared()) == rows_of_items(
                taken,
                rows_of_kind(false),
            )
            &&& rows_of_items(self.stores@, rows_averaged()) == rows_of_items(
                taken,
                rows_of_kind(true),
            )
            &&& self.history@.len() == 0 ==> self.stores@.len() == 0
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PriceChunk, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<PriceChunk, RecordBatch> for PickLowRevenues {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        chunk: PriceChunk,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken_chunk = chunk;
        if let Err(message) = add_chunk(&mut self.stores, &mut self.parts, chunk, self.worker_count) {
            return Err(create_error(message));
        }
        self.history = Ghost(before.history@.push(Taken { item: taken_chunk, sent: Seq::empty() }));
        proof {
            taking_in_goes_on(before.history@, taken_chunk);
            let taken = items_taken(before.history@);
            assert(taken.push(taken_chunk).drop_last() =~= taken);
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

    /// Sends the low revenues, in batches that are not larger than a new column can be.
    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost factor = Value::Float(self.factor);
        let ghost low_of = low_revenues_of_store(factor);
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if let Err(message) = add_all_waiting(&mut self.stores, &mut self.parts) {
            return Err(create_error(message));
        }
        let ghost stores = self.stores@;
        let store_count = self.stores.len();
        let mut output = Output::new(&mut self.allocator);
        proof {
            assert(sent_before + output.batches@ =~= sent_before);
            assert(self.stores@.take(0) =~= Seq::<StoreSums>::empty());
        }
        for store in 0..store_count
            invariant
                store_count == self.stores@.len(),
                self.stores@ == stores,
                forall|s: int| 0 <= s < stores.len() ==> (#[trigger] stores[s]).has_all_added(),
                self.history == before.history,
                self.factor == before.factor,
                self.worker_count == before.worker_count,
                !self.is_sent,
                are_stores(self.stores@),
                factor == Value::Float(self.factor),
                low_of == low_revenues_of_store(factor),
                output.is_right(),
                store_count == 0 ==> output.batches@.len() == 0 && output.unsent == 0,
                sender.sent() == sent_before + output.batches@,
                output.rows() == rows_of_items(self.stores@.take(store as int), low_of),
        {
            proof {
                rows_of_one_more_store(self.stores@, store as int, factor);
                assert(self.stores@[store as int].compared.is_right(store as int));
                assert(self.stores@[store as int].has_all_added());
            }
            write_low_revenues(
                &self.stores[store],
                store,
                self.factor,
                &mut output,
                &mut self.allocator,
                sender,
                Ghost(sent_before),
            )?;
        }
        if output.unsent > 0 {
            output.send(&mut self.allocator, sender, Ghost(sent_before))?;
        }
        let ghost batches = output.batches@;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, batches));
        proof {
            assert(self.stores@.take(store_count as int) =~= self.stores@);
            assert(sent_between(sent_before, sender.sent()) =~= batches);
            assert(all_rows(batches) + Seq::<Row>::empty() =~= all_rows(batches));
            if before.history@.len() > 0 {
                sending_goes_on(before.history@, batches);
                assert(Seq::<RecordBatch>::empty() + batches =~= batches);
            } else {
                assert(batches =~= Seq::<RecordBatch>::empty());
            }
            assert(items_sent(self.history@) == batches);
            low_revenues_of_stores_add_up(self.stores@, factor);
        }
        Ok(true)
    }
}

pub proof fn pick_low_revenues_is_proved()
    ensures
        is_proved::<PriceChunk, RecordBatch, PickLowRevenues>(),
{
}

/// Creates the operator, on the worker that runs it.
pub struct PickLowRevenuesFactory {
    pub factor: f64,
    pub worker_count: Ghost<int>,
}

impl operator::UnaryFactorySpecImpl<PriceChunk, RecordBatch> for PickLowRevenuesFactory {
    open spec fn definition(&self) -> OperatorDefinition<PriceChunk, RecordBatch> {
        picks_low_revenues(Value::Float(self.factor), self.worker_count@)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<PriceChunk, RecordBatch> for PickLowRevenuesFactory {
    type Unary = PickLowRevenues;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<PickLowRevenues> {
        Built::new(PickLowRevenues::create(self.factor, self.worker_count))
    }
}

} // verus!
