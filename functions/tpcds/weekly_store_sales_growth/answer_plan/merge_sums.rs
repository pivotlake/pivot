//! The operator that merges the sums of all workers, and sends a batch for each week with the
//! rows of its stores.

use super::group_sums::{
    PartialSums, WeekSums, group_of, has_slots, is_day_summed, is_group_summed, marks_at, sum_at,
};
use super::sale_rows::{DAY_COUNT, by_week_and_store, key_is_week_and_store, sums_by_day};
use super::slots::{
    MAX_SLOT_COUNT, find_value_of_slot, key_of, nothing_is_marked, slot_of,
    slots_have_their_own_keys,
};
use super::sum_sales::rows_summed;
use sql_semantics::facts::arrivals::{
    rows_of_one, rows_of_two_lists, sending_goes_on, taking_in_goes_on,
};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys, no_rows_have_no_groups,
};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column::is_marked;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::{
    aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::{ArrayRef, RecordBatch};
use planner::types::Type;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The types of the columns of a row of sums: the week, the store, and then the sum of each of
/// the days.
pub open spec fn week_sum_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// Whether the columns of all `batches` have the types of a row of sums.
pub open spec fn are_week_sums(batches: Seq<RecordBatch>) -> bool {
    forall|i: int| 0 <= i < batches.len() ==> (#[trigger] batches[i]).column_types() == week_sum_types()
}

/// Returns a row for each week and store with a sale, with the sums of all its sales.
pub open spec fn merges_sums(days: Seq<Value>) -> OperatorDefinition<PartialSums, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<PartialSums>, item: PartialSums| item.is_right(days),
        allows: |history: Seq<Taken<PartialSums, RecordBatch>>, is_finished: bool|
            {
                &&& are_week_sums(items_sent(history))
                &&& is_finished ==> all_rows(items_sent(history)).to_multiset() == aggregate(
                    rows_of_items(items_taken(history), rows_summed()),
                    by_week_and_store(),
                    sums_by_day(days),
                )
            },
    }
}

/// What the answer has for the sum of a day.
pub open spec fn sum_value(marks: u8, total: int, day: int) -> Value {
    if is_marked(marks, day) {
        Value::Decimal { digits: total, scale: 2 }
    } else {
        Value::Null
    }
}

/// The row of the answer for a store in a week.
pub open spec fn week_row(week: WeekSums, week_slot: int, store: int) -> Row {
    key_of(week_slot, store) + Seq::new(
        DAY_COUNT as nat,
        |day: int| sum_value(week.marks_of(store), week.sum_of(store, day), day),
    )
}

/// The row of the answer for a group.
pub open spec fn answer_row(weeks: Seq<WeekSums>, group: (int, int)) -> Row {
    week_row(weeks[group.0], group.0, group.1)
}

/// The row has the sums of the days for the sales of the group.
proof fn answer_row_is_right(partial: PartialSums, days: Seq<Value>, group: (int, int))
    requires
        partial.is_right(days),
        0 <= group.0 < partial.weeks.len(),
        0 <= group.1,
    ensures
        answer_row(partial.weeks@, group) == key_of(group.0, group.1) + evaluate_aggregates(
            sums_by_day(days),
            group_of(partial.rows@, group.0, group.1),
        ),
{
    let (week, store) = group;
    let rows = group_of(partial.rows@, week, store);
    let functions = sums_by_day(days);
    let values = evaluate_aggregates(functions, rows);
    let marks = marks_at(partial.weeks@, week, store);
    assert(is_group_summed(partial.weeks@, week, store, partial.rows@, days));
    let sums = Seq::new(
        DAY_COUNT as nat,
        |day: int|
            sum_value(
                partial.weeks[week].marks_of(store),
                partial.weeks[week].sum_of(store, day),
                day,
            ),
    );
    assert forall|day: int| 0 <= day < 7 implies sums[day] == values[day] by {
        assert(is_day_summed(marks, sum_at(partial.weeks@, week, store, day), day, rows, days));
        assert(values[day] == evaluate_aggregate(functions[day], rows));
    }
    assert(sums =~= values);
}

/// Whether `shown` are the stores before `end` that have a sale, in order.
spec fn are_stores_with_sales(shown: Seq<int>, week: WeekSums, end: int) -> bool {
    &&& forall|k: int|
        0 <= k < shown.len() ==> 0 <= #[trigger] shown[k] < end && is_marked(
            week.marks_of(shown[k]),
            7,
        )
    &&& forall|k: int, l: int| 0 <= k < l < shown.len() ==> shown[k] < shown[l]
    &&& forall|store: int|
        0 <= store < end && is_marked(#[trigger] week.marks_of(store), 7) ==> shown.contains(store)
}

/// The columns of a batch of the answer, by row.
struct AnswerColumns {
    weeks: ColumnBuilder<'static, i32>,
    stores: ColumnBuilder<'static, i32>,
    /// One for each day.
    sums: Vec<ColumnBuilder<'static, Decimal>>,
}

impl AnswerColumns {
    spec fn len(&self) -> nat {
        self.weeks@.len()
    }

    spec fn has_shape(&self, capacity: nat) -> bool {
        &&& self.weeks.capacity() == capacity
        &&& self.stores.capacity() == capacity
        &&& self.stores@.len() == self.len()
        &&& self.sums.len() == DAY_COUNT
        &&& forall|day: int|
            0 <= day < DAY_COUNT ==> (#[trigger] self.sums[day]).capacity() == capacity
                && self.sums[day]@.len() == self.len()
        &&& self.weeks.column_type() == Type::Int32
        &&& self.stores.column_type() == Type::Int32
        &&& forall|day: int|
            0 <= day < DAY_COUNT ==> (#[trigger] self.sums[day]).column_type() == (Type::Decimal {
                precision: 38,
                scale: 2,
            })
    }

    /// The row at `k`.
    spec fn row(&self, k: int) -> Row {
        seq![self.weeks@[k], self.stores@[k]] + Seq::new(
            DAY_COUNT as nat,
            |day: int| self.sums[day]@[k],
        )
    }

    fn create(allocator: &mut SlabAllocator, capacity: usize) -> (columns: Self)
        requires
            capacity <= MAX_SLOT_COUNT,
        ensures
            columns.has_shape(capacity as nat),
            columns.len() == 0,
    {
        let weeks = ColumnBuilder::new(allocator, capacity);
        let stores = ColumnBuilder::new(allocator, capacity);
        let mut sums: Vec<ColumnBuilder<'static, Decimal>> = Vec::with_capacity(DAY_COUNT);
        for day in 0..DAY_COUNT
            invariant
                capacity <= MAX_SLOT_COUNT,
                sums.len() == day,
                forall|i: int|
                    0 <= i < day ==> (#[trigger] sums[i]).capacity() == capacity && sums[i]@.len()
                        == 0,
                forall|i: int|
                    0 <= i < day ==> (#[trigger] sums[i]).column_type() == (Type::Decimal {
                        precision: 38,
                        scale: 2,
                    }),
        {
            sums.push(ColumnBuilder::<Decimal>::with_scale(allocator, capacity, 2));
        }
        AnswerColumns { weeks, stores, sums }
    }

    /// Adds the row of a store.
    fn add_row(
        &mut self,
        allocator: &mut SlabAllocator,
        week: &WeekSums,
        week_slot: usize,
        store: usize,
        capacity: Ghost<nat>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).has_shape(capacity@),
            old(self).len() < capacity@,
            week.has_shape(),
            week_slot < MAX_SLOT_COUNT,
            store < week.marks.len(),
        ensures
            result is Ok ==> {
                &&& final(self).has_shape(capacity@)
                &&& final(self).len() == old(self).len() + 1
                &&& final(self).row(old(self).len() as int) == week_row(
                    *week,
                    week_slot as int,
                    store as int,
                )
                &&& forall|k: int|
                    0 <= k < old(self).len() ==> #[trigger] final(self).row(k) == old(self).row(k)
            },
    {
        let ghost before = *self;
        let ghost count = self.len() as int;
        self.weeks.push(allocator, find_value_of_slot(week_slot))?;
        self.stores.push(allocator, find_value_of_slot(store))?;
        let marks = week.marks[store];
        for day in 0..DAY_COUNT
            invariant
                before.has_shape(capacity@),
                count == before.len(),
                count < capacity@,
                week.has_shape(),
                store < week.marks.len(),
                marks == week.marks[store as int],
                self.weeks@ == before.weeks@.push(key_of(week_slot as int, store as int)[0]),
                self.stores@ == before.stores@.push(key_of(week_slot as int, store as int)[1]),
                self.weeks.capacity() == capacity@,
                self.stores.capacity() == capacity@,
                self.weeks.column_type() == Type::Int32,
                self.stores.column_type() == Type::Int32,
                self.sums.len() == DAY_COUNT,
                forall|i: int|
                    0 <= i < DAY_COUNT ==> (#[trigger] self.sums[i]).capacity() == capacity@,
                forall|i: int|
                    0 <= i < DAY_COUNT ==> (#[trigger] self.sums[i]).column_type() == (Type::Decimal {
                        precision: 38,
                        scale: 2,
                    }),
                forall|i: int|
                    0 <= i < day ==> (#[trigger] self.sums[i])@ == before.sums[i]@.push(
                        sum_value(marks, week.sum_of(store as int, i), i),
                    ),
                forall|i: int| day <= i < DAY_COUNT ==> (#[trigger] self.sums[i]) == before.sums[i],
        {
            let sum = if (marks >> (day as u8)) & 1 == 1 {
                Some(Decimal { digits: week.sums[store * 7 + day] as i128, scale: 2 })
            } else {
                None
            };
            assert(value_or_null(sum) == sum_value(
                marks,
                week.sum_of(store as int, day as int),
                day as int,
            ));
            self.sums[day].push(allocator, sum)?;
        }
        proof {
            let row = week_row(*week, week_slot as int, store as int);
            assert(self.row(count) =~= row);
            assert forall|k: int| 0 <= k < count implies #[trigger] self.row(k) == before.row(
                k,
            ) by {
                assert(self.row(k) =~= before.row(k));
            }
        }
        Ok(())
    }

    /// The batch with the rows.
    fn finish(self, capacity: Ghost<nat>) -> (batch: RecordBatch)
        requires
            self.has_shape(capacity@),
            self.len() <= MAX_SLOT_COUNT,
        ensures
            batch.rows() == Seq::new(self.len(), |k: int| self.row(k)),
            batch.column_types() == week_sum_types(),
    {
        let ghost count = self.len();
        let AnswerColumns { weeks, stores, mut sums } = self;
        let ghost builders = sums@;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(2 + DAY_COUNT);
        columns.push(weeks.finish());
        columns.push(stores.finish());
        for day in 0..DAY_COUNT
            invariant
                builders.len() == DAY_COUNT,
                count <= MAX_SLOT_COUNT,
                weeks@.len() == count,
                stores@.len() == count,
                forall|i: int| 0 <= i < DAY_COUNT ==> (#[trigger] builders[i])@.len() == count,
                forall|i: int|
                    0 <= i < DAY_COUNT ==> (#[trigger] builders[i]).column_type() == (Type::Decimal {
                        precision: 38,
                        scale: 2,
                    }),
                sums@ == builders.skip(day as int),
                columns.len() == 2 + day,
                columns[0].values() == weeks@,
                columns[1].values() == stores@,
                columns[0].column_type() == Type::Int32,
                columns[1].column_type() == Type::Int32,
                forall|i: int|
                    0 <= i < day ==> (#[trigger] columns[2 + i]).values() == builders[i]@,
                forall|i: int|
                    0 <= i < day ==> (#[trigger] columns[2 + i]).column_type() == (Type::Decimal {
                        precision: 38,
                        scale: 2,
                    }),
        {
            let builder = sums.remove(0);
            assert(builder == builders[day as int]);
            assert(sums@ =~= builders.skip(day + 1));
            columns.push(builder.finish());
        }
        let ghost created = columns@;
        proof {
            assert forall|i: int| 0 <= i < created.len() implies (#[trigger] created[i]).values().len()
                == count by {
                if i >= 2 {
                    assert(created[2 + (i - 2)].values() == builders[i - 2]@);
                }
            }
        }
        let batch = RecordBatch::create(columns);
        proof {
            let rows = Seq::new(count, |k: int| self.row(k));
            assert forall|k: int| 0 <= k < count implies batch.rows()[k] == #[trigger] rows[k] by {
                assert forall|i: int| 0 <= i < 9 implies batch.rows()[k][i] == self.row(k)[i] by {
                    if i >= 2 {
                        assert(created[2 + (i - 2)].values() == builders[i - 2]@);
                    }
                }
                assert(batch.rows()[k] =~= self.row(k));
            }
            assert(batch.rows() =~= rows);
            assert forall|i: int| 0 <= i < 9 implies batch.column_types()[i] == week_sum_types()[i] by {
                if i >= 2 {
                    assert(created[2 + (i - 2)].column_type() == (Type::Decimal {
                        precision: 38,
                        scale: 2,
                    }));
                }
            }
            assert(batch.column_types() =~= week_sum_types());
        }
        batch
    }
}

/// Creates a batch with a row for each store that has a sale in the week.
fn create_week_answer(allocator: &mut SlabAllocator, week: &WeekSums, week_slot: usize) -> (answer:
    Result<(RecordBatch, Ghost<Seq<int>>), UnaryError>)
    requires
        week.has_shape(),
        week_slot < MAX_SLOT_COUNT,
    ensures
        answer matches Ok((batch, shown)) ==> {
            &&& are_stores_with_sales(shown@, *week, week.marks.len() as int)
            &&& batch.rows() == shown@.map_values(
                |store: int| week_row(*week, week_slot as int, store),
            )
            &&& batch.column_types() == week_sum_types()
        },
{
    let ghost mut shown = Seq::<int>::empty();
    let store_count = week.marks.len();
    let mut columns = AnswerColumns::create(allocator, store_count);
    for store in 0..store_count
        invariant
            week.has_shape(),
            week_slot < MAX_SLOT_COUNT,
            store_count == week.marks.len(),
            columns.has_shape(store_count as nat),
            columns.len() == shown.len(),
            shown.len() <= store,
            are_stores_with_sales(shown, *week, store as int),
            forall|k: int|
                0 <= k < shown.len() ==> #[trigger] columns.row(k) == week_row(
                    *week,
                    week_slot as int,
                    shown[k],
                ),
    {
        if (week.marks[store] >> 7u8) & 1 == 1 {
            let ghost earlier = shown;
            let ghost columns_before = columns;
            columns.add_row(allocator, week, week_slot, store, Ghost(store_count as nat))?;
            proof {
                shown = earlier.push(store as int);
                assert(shown[earlier.len() as int] == store);
                assert forall|other: int|
                    0 <= other < store + 1 && is_marked(
                        #[trigger] week.marks_of(other),
                        7,
                    ) implies shown.contains(other) by {
                    if other < store {
                        assert(shown[earlier.index_of(other)] == other);
                    }
                }
                assert forall|k: int| 0 <= k < shown.len() implies #[trigger] columns.row(k)
                    == week_row(*week, week_slot as int, shown[k]) by {
                    if k < earlier.len() {
                        assert(shown[k] == earlier[k]);
                        assert(columns.row(k) == columns_before.row(k));
                    }
                }
            }
        }
    }
    let batch = columns.finish(Ghost(store_count as nat));
    proof {
        assert(batch.rows() =~= shown.map_values(
            |store: int| week_row(*week, week_slot as int, store),
        ));
    }
    Ok((batch, Ghost(shown)))
}

/// Whether `shown` are the groups of the first `end` weeks that have a sale, each once.
spec fn are_groups_with_sales(shown: Seq<(int, int)>, weeks: Seq<WeekSums>, end: int) -> bool {
    &&& forall|k: int|
        0 <= k < shown.len() ==> {
            &&& 0 <= (#[trigger] shown[k]).0 < end
            &&& 0 <= shown[k].1
            &&& is_marked(marks_at(weeks, shown[k].0, shown[k].1), 7)
        }
    &&& shown.no_duplicates()
    &&& forall|week: int, store: int|
        0 <= week < end && 0 <= store && is_marked(#[trigger] marks_at(weeks, week, store), 7)
            ==> shown.contains((week, store))
}

/// The groups of one more week.
proof fn groups_of_week_are_shown(
    earlier: Seq<(int, int)>,
    weeks: Seq<WeekSums>,
    week: int,
    stores: Seq<int>,
)
    requires
        0 <= week < weeks.len(),
        are_groups_with_sales(earlier, weeks, week),
        are_stores_with_sales(stores, weeks[week], weeks[week].marks.len() as int),
    ensures
        are_groups_with_sales(
            earlier + stores.map_values(|store: int| (week, store)),
            weeks,
            week + 1,
        ),
{
    let added = stores.map_values(|store: int| (week, store));
    let shown = earlier + added;
    nothing_is_marked();
    assert forall|k: int, l: int|
        0 <= k < shown.len() && 0 <= l < shown.len() && k != l implies shown[k] != shown[l] by {
        if k >= earlier.len() && l >= earlier.len() {
            let (i, j) = (k - earlier.len(), l - earlier.len());
            assert(i < j ==> stores[i] < stores[j]);
            assert(j < i ==> stores[j] < stores[i]);
        }
    }
    assert forall|other: int, store: int|
        0 <= other < week + 1 && 0 <= store && is_marked(
            #[trigger] marks_at(weeks, other, store),
            7,
        ) implies shown.contains((other, store)) by {
        if other < week {
            assert(shown[earlier.index_of((other, store))] == (other, store));
        } else {
            assert(is_marked(weeks[week].marks_of(store), 7));
            assert(store < weeks[week].marks.len());
            let i = stores.index_of(store);
            assert(shown[earlier.len() + i] == (week, store));
        }
    }
}

/// The groups with a sale are the groups of the rows.
proof fn shown_groups_are_the_groups(partial: PartialSums, days: Seq<Value>, shown: Seq<(int, int)>)
    requires
        partial.is_right(days),
        are_groups_with_sales(shown, partial.weeks@, partial.weeks.len() as int),
    ensures
        are_group_keys(
            shown.map_values(|group: (int, int)| key_of(group.0, group.1)),
            partial.rows@,
            by_week_and_store(),
        ),
{
    let keys = shown.map_values(|group: (int, int)| key_of(group.0, group.1));
    let rows = partial.rows@;
    let weeks = partial.weeks@;
    nothing_is_marked();
    assert forall|k: int, l: int|
        0 <= k < keys.len() && 0 <= l < keys.len() && k != l implies keys[k] != keys[l] by {
        if keys[k] == keys[l] {
            slots_have_their_own_keys(shown[k].0, shown[k].1, shown[l].0, shown[l].1);
        }
    }
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
        evaluate_group_key(by_week_and_store(), row),
    ) by {
        assert(has_slots(row));
        key_is_week_and_store(row);
        let (week, store) = (slot_of(row[0]), slot_of(row[2]));
        assert(evaluate_group_key(by_week_and_store(), row) =~= key_of(week, store));
        assert(group_of(rows, week, store).count(row) > 0);
        assert(is_group_summed(weeks, week, store, rows, days));
        assert(is_marked(marks_at(weeks, week, store), 7));
        assert(keys[shown.index_of((week, store))] == key_of(week, store));
    }
    assert forall|k: int| 0 <= k < keys.len() implies select_group(
        rows,
        by_week_and_store(),
        #[trigger] keys[k],
    ).len() > 0 by {
        assert(is_group_summed(weeks, shown[k].0, shown[k].1, rows, days));
    }
}

/// Sends a batch for each week, with a row for each of its stores that has a sale.
fn send_answer(
    allocator: &mut SlabAllocator,
    merged: &PartialSums,
    sender: &mut dyn Sender<RecordBatch>,
    days: Ghost<Seq<Value>>,
) -> (sent: Result<Ghost<Seq<RecordBatch>>, UnaryError>)
    requires
        merged.is_right(days@),
    ensures
        sent matches Ok(sent) ==> {
            &&& final(sender).sent() == old(sender).sent() + sent@
            &&& are_week_sums(sent@)
            &&& all_rows(sent@).to_multiset() == aggregate(
                merged.rows@,
                by_week_and_store(),
                sums_by_day(days@),
            )
        },
{
    let ghost sent_before = sender.sent();
    let ghost weeks = merged.weeks@;
    let ghost mut batches = Seq::<RecordBatch>::empty();
    let ghost mut shown = Seq::<(int, int)>::empty();
    proof {
        assert(sent_before + batches =~= sent_before);
        assert(all_rows(batches) =~= Seq::empty());
    }
    for week_slot in 0..merged.weeks.len()
        invariant
            merged.is_right(days@),
            weeks == merged.weeks@,
            sender.sent() == sent_before + batches,
            are_week_sums(batches),
            are_groups_with_sales(shown, weeks, week_slot as int),
            all_rows(batches) == shown.map_values(|group: (int, int)| answer_row(weeks, group)),
    {
        let week = &merged.weeks[week_slot];
        let (batch, stores) = create_week_answer(allocator, week, week_slot)?;
        if batch.count_rows() > 0 {
            sender.send(batch)?;
            proof {
                let added = stores@.map_values(|store: int| (week_slot as int, store));
                rows_of_two_lists(batches, seq![batch]);
                rows_of_one(batch);
                assert(batches + seq![batch] =~= batches.push(batch));
                assert(sent_before + batches.push(batch) =~= (sent_before + batches).push(batch));
                groups_of_week_are_shown(shown, weeks, week_slot as int, stores@);
                assert(all_rows(batches.push(batch)) =~= (shown + added).map_values(
                    |group: (int, int)| answer_row(weeks, group),
                ));
                batches = batches.push(batch);
                shown = shown + added;
            }
        } else {
            proof {
                let added = stores@.map_values(|store: int| (week_slot as int, store));
                assert(stores@.len() == 0);
                groups_of_week_are_shown(shown, weeks, week_slot as int, stores@);
                assert(shown + added =~= shown);
            }
        }
    }
    proof {
        let keys = shown.map_values(|group: (int, int)| key_of(group.0, group.1));
        let expected = aggregate_each(keys, merged.rows@, by_week_and_store(), sums_by_day(days@));
        assert forall|k: int| 0 <= k < shown.len() implies all_rows(batches)[k] == #[trigger]
            expected[k] by {
            answer_row_is_right(*merged, days@, shown[k]);
        }
        assert(all_rows(batches) =~= expected);
        shown_groups_are_the_groups(*merged, days@, shown);
        a_row_for_each_key_is_the_aggregate(
            keys,
            merged.rows@,
            by_week_and_store(),
            sums_by_day(days@),
        );
    }
    Ok(Ghost(batches))
}

pub struct MergeSums {
    allocator: SlabAllocator,
    /// `None` until the first sums, and after the answer was sent.
    merged: Option<PartialSums>,
    is_sent: bool,
    days: Ghost<Seq<Value>>,
    history: Ghost<Seq<Taken<PartialSums, RecordBatch>>>,
}

impl MergeSums {
    pub fn create(days: Ghost<Seq<Value>>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == merges_sums(days@),
            operator.history() == Seq::<Taken<PartialSums, RecordBatch>>::empty(),
    {
        MergeSums {
            allocator: SlabAllocator::new(false),
            merged: None,
            is_sent: false,
            days,
            history: Ghost(Seq::empty()),
        }
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.definition().allows)(self.history(), false),
            self.history().len() == 0 ==> (self.definition().allows)(self.history(), true),
    {
        if self.history@.len() == 0 {
            assert(items_sent(self.history@) =~= Seq::empty());
            assert(items_taken(self.history@) =~= Seq::empty());
            no_rows_have_no_groups(by_week_and_store(), sums_by_day(self.days@));
        }
        assert(are_week_sums(items_sent(self.history@)));
    }
}

impl operator::UnarySpecImpl<PartialSums, RecordBatch> for MergeSums {
    closed spec fn definition(&self) -> OperatorDefinition<PartialSums, RecordBatch> {
        merges_sums(self.days@)
    }

    closed spec fn invariant(&self) -> bool {
        match self.merged {
            Some(merged) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& merged.is_right(self.days@)
                &&& merged.rows@ == rows_of_items(items_taken(self.history@), rows_summed())
                &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (merges_sums(self.days@).allows)(self.history@, true)
            },
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PartialSums, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<PartialSums, RecordBatch> for MergeSums {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        partial: PartialSums,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        proof {
            taking_in_goes_on(before.history@, partial);
            assert(taken.push(partial).drop_last() =~= taken);
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
                assert(items_sent(self.history@) =~= Seq::empty());
                assert(taken.push(partial) =~= seq![partial]);
                rows_of_one_item(partial, rows_summed());
            }
        }
        self.history = Ghost(before.history@.push(Taken { item: partial, sent: Seq::empty() }));
        let merged = match self.merged.take() {
            Some(mut merged) => {
                merged.merge(&partial, self.days)?;
                merged
            },
            None => partial,
        };
        self.merged = Some(merged);
        assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        proof {
            nothing_was_sent(self.history@, sender.sent());
            self.sends_what_is_defined();
        }
        let Some(merged) = self.merged.take() else {
            return Ok(true);
        };
        let answer = send_answer(&mut self.allocator, &merged, sender, self.days)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, answer@));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= answer@);
            sending_goes_on(before.history@, answer@);
            assert(Seq::<RecordBatch>::empty() + answer@ =~= answer@);
        }
        Ok(true)
    }
}

/// Creates the operator that merges, on the worker that runs it.
pub struct MergeSumsFactory {
    pub days: Ghost<Seq<Value>>,
}

impl operator::UnaryFactorySpecImpl<PartialSums, RecordBatch> for MergeSumsFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialSums, RecordBatch> {
        merges_sums(self.days@)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<PartialSums, RecordBatch> for MergeSumsFactory {
    type Unary = MergeSums;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<MergeSums> {
        Built::new(MergeSums::create(self.days))
    }
}

pub proof fn merge_sums_is_proved()
    ensures
        is_proved::<PartialSums, RecordBatch, MergeSums>(),
{
    assert forall|operator: MergeSums| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
