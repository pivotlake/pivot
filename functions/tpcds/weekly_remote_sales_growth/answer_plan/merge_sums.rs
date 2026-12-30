//! The operator that merges the sums of all workers, and sends a row for each week with a sale.

use super::date_lookup::{DayNames, Weeks};
use super::sales_by_day::{are_day_names, by_week, day_class, sum_of_day, sums_of_days};
use super::week_sums::{
    PartialSums, Slot, class_of, has_group, is_slot_of, rows_of_slot, rows_summed,
    slot_has_the_sum_of_its_day, slot_rows,
};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys, no_rows_have_no_groups,
};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item};
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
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
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The types of the columns of a row of sums: the week, and then the sum of each of the days.
pub open spec fn week_sum_types() -> Seq<Type> {
    seq![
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

/// Returns a row for each week with a sale, with the sum of the prices of each of the days.
pub open spec fn merges_sums(names: Seq<Value>) -> OperatorDefinition<PartialSums, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<PartialSums>, item: PartialSums| item.is_right(names),
        allows: |history: Seq<Taken<PartialSums, RecordBatch>>, is_finished: bool|
            {
                &&& are_week_sums(items_sent(history))
                &&& is_finished ==> all_rows(items_sent(history)).to_multiset() == aggregate(
                    rows_of_items(items_taken(history), rows_summed()),
                    by_week(),
                    sums_of_days(names),
                )
            },
    }
}

/// The slot of a class in a group.
spec fn slot_of(slots: Seq<Slot>, group: int, class: int) -> Slot {
    slots[group * 8 + class]
}

/// Whether one of the slots of a group has a sale.
spec fn has_sales(slots: Seq<Slot>, group: int) -> bool {
    exists|class: int| 0 <= class < 8 && (#[trigger] slot_of(slots, group, class)).count > 0
}

/// What `sum` returns for the prices of a slot: NULL if it has none.
spec fn sum_value(slot: Slot) -> Value {
    if slot.count > 0 {
        Value::Decimal { digits: slot.total as int, scale: 2 }
    } else {
        Value::Null
    }
}

/// The slots that have the sums of the seven days: the one of the class of each name.
spec fn are_classes_of_names(classes: Seq<usize>, names: Seq<Value>) -> bool {
    &&& classes.len() == 7
    &&& forall|k: int| 0 <= k < 7 ==> #[trigger] classes[k] == day_class(names, names[k])
}

/// The row of a group that has a sale.
spec fn answer_row(weeks: Weeks, slots: Seq<Slot>, classes: Seq<usize>, group: int) -> Row {
    seq![
        weeks.week_of(group),
        sum_value(slot_of(slots, group, classes[0] as int)),
        sum_value(slot_of(slots, group, classes[1] as int)),
        sum_value(slot_of(slots, group, classes[2] as int)),
        sum_value(slot_of(slots, group, classes[3] as int)),
        sum_value(slot_of(slots, group, classes[4] as int)),
        sum_value(slot_of(slots, group, classes[5] as int)),
        sum_value(slot_of(slots, group, classes[6] as int)),
    ]
}

/// A slot of a group has the sales of its class in the week of the group.
proof fn slot_has_its_rows(partial: PartialSums, names: Seq<Value>, group: int, class: int)
    requires
        partial.is_right(names),
        0 <= group < partial.weeks.group_count(),
        0 <= class < 8,
    ensures
        is_slot_of(
            slot_of(partial.slots@, group, class),
            slot_rows(partial.sales@, partial.weeks.key_of(group), names, class),
        ),
{
    let i = group * 8 + class;
    assert(i / 8 == group && i % 8 == class);
    assert(is_slot_of(partial.slots@[i], rows_of_slot(partial.weeks, partial.sales@, names, i)));
}

/// The sum of one of the seven days is in the slot of the class of its name.
proof fn slot_has_the_sum_of_the_week(partial: PartialSums, names: Seq<Value>, group: int, k: int)
    requires
        partial.is_right(names),
        are_day_names(names),
        0 <= group < partial.weeks.group_count(),
        0 <= k < 7,
    ensures
        0 <= day_class(names, names[k]) < 7,
        evaluate_aggregate(
            sum_of_day(names[k]),
            select_group(partial.sales@, by_week(), partial.weeks.key_of(group)),
        ) == sum_value(slot_of(partial.slots@, group, day_class(names, names[k]))),
{
    let key = partial.weeks.key_of(group);
    slot_has_the_sum_of_its_day(partial.sales@, key, names, k);
    slot_has_its_rows(partial, names, group, day_class(names, names[k]));
}

/// The sum of each of the seven days over the sales of one week.
#[verifier::opaque]
spec fn sums_of_week(names: Seq<Value>, sales: Rows) -> Seq<Value> {
    Seq::new(7, |k: int| evaluate_aggregate(sum_of_day(names[k]), sales))
}

/// The functions of the query return the sum of each day.
proof fn functions_return_the_sums_of_the_week(names: Seq<Value>, sales: Rows)
    ensures
        evaluate_aggregates(sums_of_days(names), sales) == sums_of_week(names, sales),
        sums_of_week(names, sales).len() == 7,
{
    reveal(sums_of_week);
    let functions = sums_of_days(names);
    let values = evaluate_aggregates(functions, sales);
    assert(values.len() == 7);
    assert forall|k: int| 0 <= k < 7 implies #[trigger] values[k] == sums_of_week(names, sales)[k] by {
        assert(functions[k] == sum_of_day(names[k]));
    }
    assert(values =~= sums_of_week(names, sales));
}

/// The sum of a day over the sales of a week is in the slot of the class of the day's name.
proof fn sum_of_week_is_in_its_slot(partial: PartialSums, names: Seq<Value>, group: int, k: int)
    requires
        partial.is_right(names),
        are_day_names(names),
        0 <= group < partial.weeks.group_count(),
        0 <= k < 7,
    ensures
        sums_of_week(
            names,
            select_group(partial.sales@, by_week(), partial.weeks.key_of(group)),
        )[k] == sum_value(slot_of(partial.slots@, group, day_class(names, names[k]))),
{
    reveal(sums_of_week);
    slot_has_the_sum_of_the_week(partial, names, group, k);
}

/// The row has the values of the functions for the sales of the week.
proof fn answer_row_is_right(partial: PartialSums, names: Seq<Value>, classes: Seq<usize>, group: int)
    requires
        partial.is_right(names),
        are_day_names(names),
        are_classes_of_names(classes, names),
        0 <= group < partial.weeks.group_count(),
    ensures
        answer_row(partial.weeks, partial.slots@, classes, group) == partial.weeks.key_of(group)
            + evaluate_aggregates(
            sums_of_days(names),
            select_group(partial.sales@, by_week(), partial.weeks.key_of(group)),
        ),
{
    let key = partial.weeks.key_of(group);
    let sales = select_group(partial.sales@, by_week(), key);
    let sums = sums_of_week(names, sales);
    let row = answer_row(partial.weeks, partial.slots@, classes, group);
    functions_return_the_sums_of_the_week(names, sales);
    sum_of_week_is_in_its_slot(partial, names, group, 0);
    sum_of_week_is_in_its_slot(partial, names, group, 1);
    sum_of_week_is_in_its_slot(partial, names, group, 2);
    sum_of_week_is_in_its_slot(partial, names, group, 3);
    sum_of_week_is_in_its_slot(partial, names, group, 4);
    sum_of_week_is_in_its_slot(partial, names, group, 5);
    sum_of_week_is_in_its_slot(partial, names, group, 6);
    assert(key.len() == 1 && key[0] == partial.weeks.week_of(group));
    assert(row.len() == 8);
    assert forall|c: int| 0 <= c < 8 implies row[c] == #[trigger] (key + sums)[c] by {
        if c > 0 {
            assert((key + sums)[c] == sums[c - 1]);
            assert(classes[c - 1] == day_class(names, names[c - 1]));
        }
    }
    assert(row =~= key + sums);
}

/// A group has a sale in one of its slots if there is a sale in its week.
proof fn group_with_sales_has_rows(partial: PartialSums, names: Seq<Value>, group: int)
    requires
        partial.is_right(names),
        0 <= group < partial.weeks.group_count(),
    ensures
        has_sales(partial.slots@, group) == (select_group(
            partial.sales@,
            by_week(),
            partial.weeks.key_of(group),
        ).len() > 0),
{
    let key = partial.weeks.key_of(group);
    let sales = select_group(partial.sales@, by_week(), key);
    if has_sales(partial.slots@, group) {
        let class = choose|class: int|
            0 <= class < 8 && (#[trigger] slot_of(partial.slots@, group, class)).count > 0;
        slot_has_its_rows(partial, names, group, class);
        let rows = slot_rows(partial.sales@, key, names, class);
        let sale = rows.choose();
        assert(rows.count(sale) > 0);
        assert(sales.count(sale) > 0);
    }
    if sales.len() > 0 {
        let sale = sales.choose();
        assert(sales.count(sale) > 0);
        let class = class_of(names, sale);
        slot_has_its_rows(partial, names, group, class);
        assert(slot_rows(partial.sales@, key, names, class).count(sale) > 0);
        assert(slot_of(partial.slots@, group, class).count > 0);
    }
}

/// Whether `shown` are the groups before `end` with a sale, each once.
spec fn are_groups_with_sales(shown: Seq<int>, slots: Seq<Slot>, end: int) -> bool {
    &&& forall|k: int| 0 <= k < shown.len() ==> 0 <= #[trigger] shown[k] < end && has_sales(slots, shown[k])
    &&& forall|k: int, l: int| 0 <= k < l < shown.len() ==> shown[k] < shown[l]
    &&& forall|group: int| 0 <= group < end && #[trigger] has_sales(slots, group) ==> shown.contains(group)
}

proof fn shown_groups_are_the_weeks(partial: PartialSums, names: Seq<Value>, shown: Seq<int>)
    requires
        partial.is_right(names),
        are_groups_with_sales(shown, partial.slots@, partial.weeks.group_count()),
    ensures
        are_group_keys(
            shown.map_values(|group: int| partial.weeks.key_of(group)),
            partial.sales@,
            by_week(),
        ),
{
    let weeks = partial.weeks;
    let sales = partial.sales@;
    let keys = shown.map_values(|group: int| weeks.key_of(group));
    assert forall|k: int, l: int| 0 <= k < keys.len() && 0 <= l < keys.len() && k != l implies keys[k]
        != keys[l] by {
        if keys[k] == keys[l] {
            weeks.groups_have_their_own_keys(shown[k], shown[l]);
        }
    }
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies keys.contains(
        evaluate_group_key(by_week(), sale),
    ) by {
        assert(has_group(weeks, sale));
        let group = choose|group: int|
            0 <= group < weeks.group_count() && evaluate_group_key(by_week(), sale)
                == #[trigger] weeks.key_of(group);
        assert(select_group(sales, by_week(), weeks.key_of(group)).count(sale) > 0);
        group_with_sales_has_rows(partial, names, group);
        assert(keys[shown.index_of(group)] == weeks.key_of(group));
    }
    assert forall|k: int| 0 <= k < keys.len() implies select_group(
        sales,
        by_week(),
        #[trigger] keys[k],
    ).len() > 0 by {
        group_with_sales_has_rows(partial, names, shown[k]);
    }
}

/// Whether one of the slots of the group has a sale.
fn has_any_sale(slots: &Vec<Slot>, group: usize) -> (has_one: bool)
    requires
        (group + 1) * 8 <= slots.len(),
    ensures
        has_one == has_sales(slots@, group as int),
{
    for class in 0..8usize
        invariant
            (group + 1) * 8 <= slots.len(),
            forall|other: int| 0 <= other < class ==> (#[trigger] slot_of(slots@, group as int, other)).count == 0,
    {
        if slots[group * 8 + class].count > 0 {
            assert(slot_of(slots@, group as int, class as int).count > 0);
            return true;
        }
    }
    false
}

/// Creates a batch with a row for each week that has a sale.
fn create_answer(allocator: &mut SlabAllocator, partial: PartialSums, names: &DayNames) -> (answer:
    Result<RecordBatch, UnaryError>)
    requires
        names.is_right(),
        partial.is_right(names.values()),
    ensures
        answer matches Ok(answer) ==> {
            &&& answer.column_types() == week_sum_types()
            &&& answer.rows().to_multiset() == aggregate(
                partial.sales@,
                by_week(),
                sums_of_days(names.values()),
            )
        },
{
    let ghost name_values = names.values();
    let ghost slots = partial.slots@;
    let weeks = partial.weeks;
    let group_count = weeks.count + 1;
    let mut classes: Vec<usize> = Vec::with_capacity(7);
    for k in 0..7usize
        invariant
            names.is_right(),
            name_values == names.values(),
            classes.len() == k,
            forall|j: int| 0 <= j < k ==> #[trigger] classes[j] == day_class(name_values, name_values[j]),
            forall|j: int| 0 <= j < k ==> #[trigger] classes[j] < 7,
    {
        assert(name_values[k as int] == Value::Text(names.names[k as int]@));
        let class = names.find_class(Some(names.names[k].as_slice()));
        proof {
            names.values_are_day_names();
            assert(day_class(name_values, name_values[k as int]) < 7);
        }
        classes.push(class as usize);
    }
    proof {
        names.values_are_day_names();
    }
    let mut shown: Vec<usize> = Vec::new();
    let ghost mut shown_groups = Seq::<int>::empty();
    for group in 0..group_count
        invariant
            group_count == weeks.group_count(),
            slots == partial.slots@,
            slots.len() == group_count * 8,
            shown.len() == shown_groups.len(),
            shown.len() <= group,
            forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] == shown_groups[k],
            are_groups_with_sales(shown_groups, slots, group as int),
    {
        if has_any_sale(&partial.slots, group) {
            let ghost earlier = shown_groups;
            shown.push(group);
            proof {
                shown_groups = earlier.push(group as int);
                assert(shown_groups[earlier.len() as int] == group);
                assert forall|other: int|
                    0 <= other < group + 1 && #[trigger] has_sales(slots, other) implies shown_groups.contains(
                    other,
                ) by {
                    if other < group {
                        assert(shown_groups[earlier.index_of(other)] == other);
                    }
                }
                assert forall|k: int| 0 <= k < shown_groups.len() implies 0 <= #[trigger] shown_groups[k]
                    < group + 1 && has_sales(slots, shown_groups[k]) by {
                    if k < earlier.len() {
                        assert(shown_groups[k] == earlier[k]);
                    }
                }
            }
        }
    }
    let row_count = shown.len();
    assert(row_count <= MAX_NEW_ROWS);
    let mut week_column = ColumnBuilder::<i32>::new(allocator, row_count);
    for k in 0..row_count
        invariant
            weeks.is_right(),
            row_count == shown.len(),
            shown.len() == shown_groups.len(),
            forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] == shown_groups[k],
            are_groups_with_sales(shown_groups, slots, weeks.group_count()),
            week_column.capacity() == row_count,
            week_column.column_type() == Type::Int32,
            week_column@.len() == k,
            forall|j: int| 0 <= j < k ==> #[trigger] week_column@[j] == weeks.week_of(shown_groups[j]),
    {
        let group = shown[k];
        assert(0 <= shown_groups[k as int] < weeks.group_count());
        let week = weeks.find_week(group);
        assert(weeks.key_of(group as int)[0] == weeks.week_of(group as int));
        week_column.push(allocator, week)?;
    }
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(8);
    columns.push(week_column.finish());
    for c in 0..7usize
        invariant
            row_count == shown.len(),
            row_count <= MAX_NEW_ROWS,
            shown.len() == shown_groups.len(),
            forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] == shown_groups[k],
            are_groups_with_sales(shown_groups, slots, weeks.group_count()),
            slots == partial.slots@,
            slots.len() == weeks.group_count() * 8,
            classes.len() == 7,
            forall|j: int| 0 <= j < 7 ==> #[trigger] classes[j] < 7,
            columns.len() == c + 1,
            columns[0].column_type() == Type::Int32,
            forall|j: int|
                1 <= j <= c ==> (#[trigger] columns[j]).column_type() == (Type::Decimal {
                    precision: 38,
                    scale: 2,
                }),
            forall|j: int| 0 <= j <= c ==> (#[trigger] columns[j]).values().len() == row_count,
            forall|j: int| 0 <= j < row_count ==> #[trigger] columns[0].values()[j] == weeks.week_of(shown_groups[j]),
            forall|d: int, j: int|
                1 <= d <= c && 0 <= j < row_count ==> #[trigger] columns[d].values()[j]
                    == sum_value(slot_of(slots, shown_groups[j], classes[d - 1] as int)),
    {
        let class = classes[c];
        let mut sum_column = ColumnBuilder::<Decimal>::with_scale(allocator, row_count, 2);
        for k in 0..row_count
            invariant
                row_count == shown.len(),
                shown.len() == shown_groups.len(),
                forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] == shown_groups[k],
                are_groups_with_sales(shown_groups, slots, weeks.group_count()),
                slots == partial.slots@,
                slots.len() == weeks.group_count() * 8,
                class < 7,
                sum_column.capacity() == row_count,
                sum_column.column_type() == (Type::Decimal { precision: 38, scale: 2 }),
                sum_column@.len() == k,
                forall|j: int|
                    0 <= j < k ==> #[trigger] sum_column@[j] == sum_value(
                        slot_of(slots, shown_groups[j], class as int),
                    ),
        {
            let group = shown[k];
            assert(0 <= shown_groups[k as int] < weeks.group_count());
            let slot = partial.slots[group * 8 + class];
            assert(slot == slot_of(slots, group as int, class as int));
            let value = if slot.count > 0 {
                Some(Decimal { digits: slot.total as i128, scale: 2 })
            } else {
                None
            };
            assert(value_or_null(value) == sum_value(slot));
            sum_column.push(allocator, value)?;
        }
        let ghost earlier = columns@;
        columns.push(sum_column.finish());
        proof {
            assert forall|d: int, j: int| 1 <= d <= c + 1 && 0 <= j < row_count implies #[trigger] columns[d].values()[j]
                == sum_value(slot_of(slots, shown_groups[j], classes[d - 1] as int)) by {
                if d <= c {
                    assert(columns[d] == earlier[d]);
                }
            }
            assert(columns[0] == earlier[0]);
            assert forall|j: int| 1 <= j <= c + 1 implies (#[trigger] columns[j]).column_type() == (
            Type::Decimal { precision: 38, scale: 2 }) by {
                if j <= c {
                    assert(columns[j] == earlier[j]);
                }
            }
            assert forall|j: int| 0 <= j <= c + 1 implies (#[trigger] columns[j]).values().len()
                == row_count by {
                if j <= c {
                    assert(columns[j] == earlier[j]);
                }
            }
        }
    }
    let ghost created = columns@;
    let answer = RecordBatch::create(columns);
    proof {
        assert(answer.column_types() =~= week_sum_types());
        let keys = shown_groups.map_values(|group: int| weeks.key_of(group));
        let expected = aggregate_each(keys, partial.sales@, by_week(), sums_of_days(name_values));
        assert(are_classes_of_names(classes@, name_values));
        assert forall|k: int| 0 <= k < shown_groups.len() implies answer.rows()[k] == #[trigger]
            expected[k] by {
            let group = shown_groups[k];
            assert(created[1].values()[k] == sum_value(slot_of(slots, group, classes[0] as int)));
            assert(created[2].values()[k] == sum_value(slot_of(slots, group, classes[1] as int)));
            assert(created[3].values()[k] == sum_value(slot_of(slots, group, classes[2] as int)));
            assert(created[4].values()[k] == sum_value(slot_of(slots, group, classes[3] as int)));
            assert(created[5].values()[k] == sum_value(slot_of(slots, group, classes[4] as int)));
            assert(created[6].values()[k] == sum_value(slot_of(slots, group, classes[5] as int)));
            assert(created[7].values()[k] == sum_value(slot_of(slots, group, classes[6] as int)));
            assert(answer.rows()[k] =~= answer_row(weeks, slots, classes@, group));
            answer_row_is_right(partial, name_values, classes@, group);
        }
        assert(answer.rows() =~= expected);
        shown_groups_are_the_weeks(partial, name_values, shown_groups);
        a_row_for_each_key_is_the_aggregate(
            keys,
            partial.sales@,
            by_week(),
            sums_of_days(name_values),
        );
    }
    Ok(answer)
}

pub struct MergeSums {
    allocator: SlabAllocator,
    names: DayNames,
    /// `None` until the first sums, and after the answer was sent.
    merged: Option<PartialSums>,
    is_sent: bool,
    history: Ghost<Seq<Taken<PartialSums, RecordBatch>>>,
}

impl MergeSums {
    pub fn create(names: DayNames) -> (operator: Self)
        requires
            names.is_right(),
        ensures
            operator.invariant(),
            operator.definition() == merges_sums(names.values()),
            operator.history() == Seq::<Taken<PartialSums, RecordBatch>>::empty(),
    {
        MergeSums {
            allocator: SlabAllocator::new(false),
            names,
            merged: None,
            is_sent: false,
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
            no_rows_have_no_groups(by_week(), sums_of_days(self.names.values()));
        }
    }
}

impl operator::UnarySpecImpl<PartialSums, RecordBatch> for MergeSums {
    closed spec fn definition(&self) -> OperatorDefinition<PartialSums, RecordBatch> {
        merges_sums(self.names.values())
    }

    closed spec fn invariant(&self) -> bool {
        let names = self.names.values();
        &&& self.names.is_right()
        &&& match self.merged {
            Some(merged) => {
                &&& self.history@.len() > 0
                &&& !self.is_sent
                &&& merged.is_right(names)
                &&& merged.sales@ == rows_of_items(items_taken(self.history@), rows_summed())
                &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            },
            None => {
                &&& self.is_sent == (self.history@.len() > 0)
                &&& self.is_sent ==> (merges_sums(names).allows)(self.history@, true)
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
        let ghost names = self.names.values();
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
                merged.merge(&partial, Ghost(names))?;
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
            result == Ok::<bool, UnaryError>(true) ==>
                (final(self).definition().allows)(final(self).history(), true),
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
        let answer = create_answer(&mut self.allocator, merged, &self.names)?;
        sender.send(answer)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![answer]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![answer]);
            sending_goes_on(before.history@, seq![answer]);
            assert(Seq::<RecordBatch>::empty() + seq![answer] =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

/// Creates the operator that merges, on the worker that runs it.
pub struct MergeSumsFactory {
    pub names: DayNames,
}

impl operator::UnaryFactorySpecImpl<PartialSums, RecordBatch> for MergeSumsFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialSums, RecordBatch> {
        merges_sums(self.names.values())
    }

    open spec fn can_build(&self) -> bool {
        self.names.is_right()
    }
}

impl UnaryFactory<PartialSums, RecordBatch> for MergeSumsFactory {
    type Unary = MergeSums;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<MergeSums> {
        Built::new(MergeSums::create(self.names))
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
