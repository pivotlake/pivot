//! The operator that merges the sums of all workers, sorts the groups of stores with a sale by
//! name and id, and sends the rows of those that the limit and the offset of the query leave.

use super::date_lookup::DayNames;
use super::group_sums::{
    PartialSums, Slot, class_of, has_group, is_slot_of, rows_of_slot, rows_summed,
    slot_has_the_sum_of_its_day, slot_rows,
};
use super::sales_by_day::{are_day_names, by_store, day_class, sum_of_day, sums_of_days};
use super::sort_groups::{
    are_sorted, by_name_and_id, is_before_is_the_order_of_the_plan, sort_positions,
};
use super::store_lookup::{GroupKey, MAX_STORE_COUNT, group_keys, text_value};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
};
use sql_semantics::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys, no_rows_have_no_groups,
};
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item, values_of_the_same_items};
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
use sql_semantics::sql::order::{Answers, comes_before, limit, sort, take_rows};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The lists of rows that can be returned for `sales`: a row for each group of stores with a
/// sale, with the sum of the prices of each of the days, in the order of the names and the ids,
/// without the first `skipped` rows and then at most `row_count` of them.
pub open spec fn page_of_groups(
    sales: Rows,
    names: Seq<Value>,
    row_count: int,
    skipped: int,
) -> Answers {
    limit(
        sort(aggregate(sales, by_store(), sums_of_days(names)), by_name_and_id()),
        Value::Integer(row_count),
        Value::Integer(skipped),
    )
}

/// Returns such a list for the sales of all sums it took in.
pub open spec fn merges_sums(names: Seq<Value>, row_count: int, skipped: int) -> OperatorDefinition<
    PartialSums,
    RecordBatch,
> {
    OperatorDefinition {
        accepts: |earlier: Seq<PartialSums>, item: PartialSums| item.is_right(names),
        allows: |history: Seq<Taken<PartialSums, RecordBatch>>, is_finished: bool|
            is_finished ==> page_of_groups(
                rows_of_items(items_taken(history), rows_summed()),
                names,
                row_count,
                skipped,
            )(all_rows(items_sent(history))),
    }
}

/// Without sales, nothing is returned.
proof fn no_sales_have_no_page(names: Seq<Value>, row_count: int, skipped: int)
    requires
        row_count >= 0,
        skipped >= 0,
    ensures
        page_of_groups(Multiset::empty(), names, row_count, skipped)(Seq::<Row>::empty()),
{
    let none = Seq::<Row>::empty();
    no_rows_have_no_groups(by_store(), sums_of_days(names));
    assert(all_rows(Seq::<RecordBatch>::empty()) =~= none);
    assert(sort(
        aggregate(Multiset::empty(), by_store(), sums_of_days(names)),
        by_name_and_id(),
    )(none));
    assert(take_rows(none, row_count, skipped) =~= none);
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
spec fn answer_row(keys: Seq<Row>, slots: Seq<Slot>, classes: Seq<usize>, group: int) -> Row {
    seq![
        keys[group][0],
        keys[group][1],
        sum_value(slot_of(slots, group, classes[0] as int)),
        sum_value(slot_of(slots, group, classes[1] as int)),
        sum_value(slot_of(slots, group, classes[2] as int)),
        sum_value(slot_of(slots, group, classes[3] as int)),
        sum_value(slot_of(slots, group, classes[4] as int)),
        sum_value(slot_of(slots, group, classes[5] as int)),
        sum_value(slot_of(slots, group, classes[6] as int)),
    ]
}

/// A slot of a group has the sales of its class in the stores of the group.
proof fn slot_has_its_rows(partial: PartialSums, names: Seq<Value>, group: int, class: int)
    requires
        partial.is_right(names),
        0 <= group < partial.keys().len(),
        0 <= class < 8,
    ensures
        is_slot_of(
            slot_of(partial.slots@, group, class),
            slot_rows(partial.sales@, partial.keys()[group], names, class),
        ),
{
    let i = group * 8 + class;
    assert(i / 8 == group && i % 8 == class);
    assert(is_slot_of(partial.slots@[i], rows_of_slot(partial.keys(), partial.sales@, names, i)));
}

/// The sum of each of the seven days over the sales of one group.
#[verifier::opaque]
spec fn sums_of_group(names: Seq<Value>, sales: Rows) -> Seq<Value> {
    Seq::new(7, |k: int| evaluate_aggregate(sum_of_day(names[k]), sales))
}

/// The functions of the query return the sum of each day.
proof fn functions_return_the_sums_of_the_group(names: Seq<Value>, sales: Rows)
    ensures
        evaluate_aggregates(sums_of_days(names), sales) == sums_of_group(names, sales),
        sums_of_group(names, sales).len() == 7,
{
    reveal(sums_of_group);
    let functions = sums_of_days(names);
    let values = evaluate_aggregates(functions, sales);
    assert(values.len() == 7);
    assert forall|k: int| 0 <= k < 7 implies #[trigger] values[k] == sums_of_group(names, sales)[k] by {
        assert(functions[k] == sum_of_day(names[k]));
    }
    assert(values =~= sums_of_group(names, sales));
}

/// The sum of a day over the sales of a group is in the slot of the class of the day's name.
proof fn sum_of_group_is_in_its_slot(partial: PartialSums, names: Seq<Value>, group: int, k: int)
    requires
        partial.is_right(names),
        are_day_names(names),
        0 <= group < partial.keys().len(),
        0 <= k < 7,
    ensures
        0 <= day_class(names, names[k]) < 7,
        sums_of_group(
            names,
            select_group(partial.sales@, by_store(), partial.keys()[group]),
        )[k] == sum_value(slot_of(partial.slots@, group, day_class(names, names[k]))),
{
    reveal(sums_of_group);
    let key = partial.keys()[group];
    slot_has_the_sum_of_its_day(partial.sales@, key, names, k);
    slot_has_its_rows(partial, names, group, day_class(names, names[k]));
}

/// The row has the values of the functions for the sales of the group.
proof fn answer_row_is_right(partial: PartialSums, names: Seq<Value>, classes: Seq<usize>, group: int)
    requires
        partial.is_right(names),
        are_day_names(names),
        are_classes_of_names(classes, names),
        0 <= group < partial.keys().len(),
    ensures
        answer_row(partial.keys(), partial.slots@, classes, group) == partial.keys()[group]
            + evaluate_aggregates(
            sums_of_days(names),
            select_group(partial.sales@, by_store(), partial.keys()[group]),
        ),
{
    let key = partial.keys()[group];
    let sales = select_group(partial.sales@, by_store(), key);
    let sums = sums_of_group(names, sales);
    let row = answer_row(partial.keys(), partial.slots@, classes, group);
    functions_return_the_sums_of_the_group(names, sales);
    sum_of_group_is_in_its_slot(partial, names, group, 0);
    sum_of_group_is_in_its_slot(partial, names, group, 1);
    sum_of_group_is_in_its_slot(partial, names, group, 2);
    sum_of_group_is_in_its_slot(partial, names, group, 3);
    sum_of_group_is_in_its_slot(partial, names, group, 4);
    sum_of_group_is_in_its_slot(partial, names, group, 5);
    sum_of_group_is_in_its_slot(partial, names, group, 6);
    assert(key == partial.groups@[group].key());
    assert(key.len() == 2);
    assert(row.len() == 9);
    assert forall|c: int| 0 <= c < 9 implies row[c] == #[trigger] (key + sums)[c] by {
        if c > 1 {
            assert((key + sums)[c] == sums[c - 2]);
            assert(classes[c - 2] == day_class(names, names[c - 2]));
        }
    }
    assert(row =~= key + sums);
}

/// A group has a sale in one of its slots if there is a sale in its stores.
proof fn group_with_sales_has_rows(partial: PartialSums, names: Seq<Value>, group: int)
    requires
        partial.is_right(names),
        0 <= group < partial.keys().len(),
    ensures
        has_sales(partial.slots@, group) == (select_group(
            partial.sales@,
            by_store(),
            partial.keys()[group],
        ).len() > 0),
{
    let key = partial.keys()[group];
    let sales = select_group(partial.sales@, by_store(), key);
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

proof fn shown_groups_are_the_groups(partial: PartialSums, names: Seq<Value>, shown: Seq<int>)
    requires
        partial.is_right(names),
        are_groups_with_sales(shown, partial.slots@, partial.keys().len() as int),
    ensures
        are_group_keys(
            shown.map_values(|group: int| partial.keys()[group]),
            partial.sales@,
            by_store(),
        ),
{
    let all_keys = partial.keys();
    let sales = partial.sales@;
    let keys = shown.map_values(|group: int| all_keys[group]);
    assert forall|k: int, l: int| 0 <= k < keys.len() && 0 <= l < keys.len() && k != l implies keys[k]
        != keys[l] by {
        assert(shown[k] != shown[l]);
        assert(all_keys[shown[k]] != all_keys[shown[l]]);
    }
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies keys.contains(
        evaluate_group_key(by_store(), sale),
    ) by {
        assert(has_group(all_keys, sale));
        let group = choose|group: int|
            0 <= group < all_keys.len() && evaluate_group_key(by_store(), sale)
                == #[trigger] all_keys[group];
        assert(select_group(sales, by_store(), all_keys[group]).count(sale) > 0);
        group_with_sales_has_rows(partial, names, group);
        assert(keys[shown.index_of(group)] == all_keys[group]);
    }
    assert forall|k: int| 0 <= k < keys.len() implies select_group(
        sales,
        by_store(),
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

/// Whether the name is first, or the id.
spec fn text_of(key: GroupKey, is_name: bool) -> Value {
    if is_name {
        text_value(key.name)
    } else {
        text_value(key.id)
    }
}

/// Creates the column with the names of the shown groups, or the one with their ids.
fn create_text_column(
    allocator: &mut SlabAllocator,
    groups: &Vec<GroupKey>,
    shown: &Vec<usize>,
    is_name: bool,
) -> (column: Result<ArrayRef, UnaryError>)
    requires
        shown.len() <= MAX_NEW_ROWS,
        forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] < groups.len(),
    ensures
        column matches Ok(column) ==> {
            &&& column.values().len() == shown.len()
            &&& forall|k: int|
                0 <= k < shown.len() ==> #[trigger] column.values()[k] == text_of(
                    groups[shown[k] as int],
                    is_name,
                )
        },
{
    let row_count = shown.len();
    let mut column = ColumnBuilder::<&[u8]>::new(allocator, row_count);
    for k in 0..row_count
        invariant
            row_count == shown.len(),
            forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] < groups.len(),
            column.capacity() == row_count,
            column@.len() == k,
            forall|j: int|
                0 <= j < k ==> #[trigger] column@[j] == text_of(groups[shown[j] as int], is_name),
    {
        let key = &groups[shown[k]];
        let text = if is_name {
            &key.name
        } else {
            &key.id
        };
        let value: Option<&[u8]> = match text {
            Some(text) => Some(text.as_slice()),
            None => None,
        };
        assert(value_or_null(value) == text_of(*key, is_name));
        column.push(allocator, value)?;
    }
    Ok(column.finish())
}

/// The row of the group at a position: its name and its id, and then what the functions of the
/// query return for its sales.
spec fn row_of_group(keys: Seq<Row>, sales: Rows, names: Seq<Value>) -> spec_fn(usize) -> Row {
    |group: usize|
        keys[group as int] + evaluate_aggregates(
            sums_of_days(names),
            select_group(sales, by_store(), keys[group as int]),
        )
}

/// The groups with a sale, in the order in which they come.
fn find_groups_with_sales(partial: &PartialSums, names: Ghost<Seq<Value>>) -> (shown: Vec<usize>)
    requires
        partial.is_right(names@),
    ensures
        shown.len() <= partial.groups.len(),
        forall|k: int| 0 <= k < shown.len() ==> #[trigger] shown[k] < partial.groups.len(),
        shown@.map_values(row_of_group(partial.keys(), partial.sales@, names@)).to_multiset()
            == aggregate(partial.sales@, by_store(), sums_of_days(names@)),
{
    let ghost slots = partial.slots@;
    let ghost all_keys = partial.keys();
    let group_count = partial.groups.len();
    let mut shown: Vec<usize> = Vec::new();
    let ghost mut shown_groups = Seq::<int>::empty();
    for group in 0..group_count
        invariant
            group_count == all_keys.len(),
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
    proof {
        let sales = partial.sales@;
        let functions = sums_of_days(names@);
        let keys = shown_groups.map_values(|group: int| all_keys[group]);
        let expected = aggregate_each(keys, sales, by_store(), functions);
        let row_of = row_of_group(all_keys, sales, names@);
        assert forall|k: int| 0 <= k < shown.len() implies #[trigger] shown[k]
            < partial.groups.len() by {
            assert(0 <= shown_groups[k] < group_count);
        }
        shown_groups_are_the_groups(*partial, names@, shown_groups);
        a_row_for_each_key_is_the_aggregate(keys, sales, by_store(), functions);
        assert(expected =~= shown@.map_values(row_of)) by {
            assert forall|k: int| 0 <= k < shown.len() implies #[trigger] expected[k] == row_of(
                shown[k],
            ) by {
                assert(shown[k] == shown_groups[k]);
            }
        }
    }
    shown
}

/// The groups whose rows are returned: those with a sale in the order of their names and ids,
/// without the first `skipped` of them and then at most `row_count`.
fn select_groups(
    partial: &PartialSums,
    names: Ghost<Seq<Value>>,
    row_count: usize,
    skipped: usize,
) -> (selected: Vec<usize>)
    requires
        partial.is_right(names@),
    ensures
        selected.len() <= MAX_NEW_ROWS,
        forall|k: int| 0 <= k < selected.len() ==> #[trigger] selected[k] < partial.groups.len(),
        page_of_groups(partial.sales@, names@, row_count as int, skipped as int)(
            selected@.map_values(row_of_group(partial.keys(), partial.sales@, names@)),
        ),
{
    let ghost all_keys = partial.keys();
    let shown = find_groups_with_sales(partial, names);
    let sorted = sort_positions(&partial.groups, &shown, 0, shown.len());
    proof {
        assert(shown@.subrange(0, shown.len() as int) =~= shown@);
        assert(sorted@.to_multiset().len() == sorted.len());
        assert(shown@.to_multiset().len() == shown.len());
    }
    let start = if skipped <= sorted.len() {
        skipped
    } else {
        sorted.len()
    };
    let rest = sorted.len() - start;
    let page_length = if row_count <= rest {
        row_count
    } else {
        rest
    };
    let mut selected: Vec<usize> = Vec::with_capacity(page_length);
    for k in 0..page_length
        invariant
            start + page_length <= sorted.len(),
            selected.len() == k,
            forall|j: int| 0 <= j < k ==> #[trigger] selected[j] == sorted[start + j],
    {
        selected.push(sorted[start + k]);
    }
    proof {
        let sales = partial.sales@;
        let functions = sums_of_days(names@);
        let row_of = row_of_group(all_keys, sales, names@);
        let rows = sorted@.map_values(row_of);
        values_of_the_same_items(sorted@, shown@, row_of);
        assert forall|i: int, j: int| 0 <= i < j < rows.len() implies !comes_before(
            by_name_and_id(),
            #[trigger] rows[j],
            #[trigger] rows[i],
        ) by {
            let (first, second) = (sorted[i] as int, sorted[j] as int);
            let (first_key, second_key) = (partial.groups@[first], partial.groups@[second]);
            assert(all_keys[first] == first_key.key());
            assert(all_keys[second] == second_key.key());
            assert(rows[i] == row_of(sorted[i]));
            assert(rows[j] == row_of(sorted[j]));
            is_before_is_the_order_of_the_plan(second_key, first_key, rows[j], rows[i]);
        }
        assert(sort(aggregate(sales, by_store(), functions), by_name_and_id())(rows));
        assert(selected@.map_values(row_of) =~= take_rows(
            rows,
            row_count as int,
            skipped as int,
        ));
        assert forall|k: int| 0 <= k < selected.len() implies #[trigger] selected[k]
            < partial.groups.len() by {
            assert(sorted[start + k] < partial.groups.len());
        }
    }
    selected
}

/// Creates a batch with the rows of the groups that have a sale, in the order of their names
/// and ids, without the first `skipped` of them and then at most `row_count`.
fn create_answer(
    allocator: &mut SlabAllocator,
    partial: PartialSums,
    names: &DayNames,
    row_count: usize,
    skipped: usize,
) -> (answer: Result<RecordBatch, UnaryError>)
    requires
        names.is_right(),
        partial.is_right(names.values()),
    ensures
        answer matches Ok(answer) ==> page_of_groups(
            partial.sales@,
            names.values(),
            row_count as int,
            skipped as int,
        )(answer.rows()),
{
    let ghost name_values = names.values();
    let ghost slots = partial.slots@;
    let ghost all_keys = partial.keys();
    let group_count = partial.groups.len();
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
    let selected = select_groups(&partial, Ghost(name_values), row_count, skipped);
    let page_length = selected.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(9);
    columns.push(create_text_column(allocator, &partial.groups, &selected, true)?);
    columns.push(create_text_column(allocator, &partial.groups, &selected, false)?);
    for c in 0..7usize
        invariant
            page_length == selected.len(),
            page_length <= MAX_NEW_ROWS,
            forall|k: int| 0 <= k < selected.len() ==> #[trigger] selected[k] < group_count,
            slots == partial.slots@,
            slots.len() == group_count * 8,
            group_count == partial.groups.len(),
            group_count <= MAX_STORE_COUNT,
            classes.len() == 7,
            forall|j: int| 0 <= j < 7 ==> #[trigger] classes[j] < 7,
            columns.len() == c + 2,
            forall|j: int| 0 <= j < c + 2 ==> (#[trigger] columns[j]).values().len() == page_length,
            forall|j: int|
                0 <= j < page_length ==> #[trigger] columns[0].values()[j] == text_of(
                    partial.groups[selected[j] as int],
                    true,
                ),
            forall|j: int|
                0 <= j < page_length ==> #[trigger] columns[1].values()[j] == text_of(
                    partial.groups[selected[j] as int],
                    false,
                ),
            forall|d: int, j: int|
                2 <= d < c + 2 && 0 <= j < page_length ==> #[trigger] columns[d].values()[j]
                    == sum_value(slot_of(slots, selected[j] as int, classes[d - 2] as int)),
    {
        let class = classes[c];
        let mut sum_column = ColumnBuilder::<Decimal>::with_scale(allocator, page_length, 2);
        for k in 0..page_length
            invariant
                page_length == selected.len(),
                forall|k: int| 0 <= k < selected.len() ==> #[trigger] selected[k] < group_count,
                slots == partial.slots@,
                slots.len() == group_count * 8,
                group_count <= MAX_STORE_COUNT,
                class < 7,
                sum_column.capacity() == page_length,
                sum_column@.len() == k,
                forall|j: int|
                    0 <= j < k ==> #[trigger] sum_column@[j] == sum_value(
                        slot_of(slots, selected[j] as int, class as int),
                    ),
        {
            let group = selected[k];
            assert(selected[k as int] < group_count);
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
            assert forall|d: int, j: int| 2 <= d < c + 3 && 0 <= j < page_length implies #[trigger] columns[d].values()[j]
                == sum_value(slot_of(slots, selected[j] as int, classes[d - 2] as int)) by {
                if d < c + 2 {
                    assert(columns[d] == earlier[d]);
                }
            }
            assert(columns[0] == earlier[0]);
            assert(columns[1] == earlier[1]);
            assert forall|j: int| 0 <= j < c + 3 implies (#[trigger] columns[j]).values().len()
                == page_length by {
                if j < c + 2 {
                    assert(columns[j] == earlier[j]);
                }
            }
        }
    }
    let ghost created = columns@;
    let answer = RecordBatch::create(columns);
    proof {
        let row_of = row_of_group(all_keys, partial.sales@, name_values);
        assert(are_classes_of_names(classes@, name_values));
        assert forall|k: int| 0 <= k < selected.len() implies #[trigger] answer.rows()[k] == row_of(
            selected[k],
        ) by {
            let group = selected[k] as int;
            let key = partial.groups@[group];
            assert(all_keys[group] == key.key());
            assert(created[0].values()[k] == text_of(key, true));
            assert(created[1].values()[k] == text_of(key, false));
            assert(created[2].values()[k] == sum_value(slot_of(slots, group, classes[0] as int)));
            assert(created[3].values()[k] == sum_value(slot_of(slots, group, classes[1] as int)));
            assert(created[4].values()[k] == sum_value(slot_of(slots, group, classes[2] as int)));
            assert(created[5].values()[k] == sum_value(slot_of(slots, group, classes[3] as int)));
            assert(created[6].values()[k] == sum_value(slot_of(slots, group, classes[4] as int)));
            assert(created[7].values()[k] == sum_value(slot_of(slots, group, classes[5] as int)));
            assert(created[8].values()[k] == sum_value(slot_of(slots, group, classes[6] as int)));
            assert(answer.rows()[k] =~= answer_row(all_keys, slots, classes@, group));
            answer_row_is_right(partial, name_values, classes@, group);
        }
        assert(answer.rows() =~= selected@.map_values(row_of));
    }
    Ok(answer)
}

pub struct MergeSums {
    allocator: SlabAllocator,
    names: DayNames,
    /// How many rows to return at most.
    row_count: usize,
    /// How many of the first rows to leave out.
    skipped: usize,
    /// `None` until the first sums, and after the answer was sent.
    merged: Option<PartialSums>,
    is_sent: bool,
    history: Ghost<Seq<Taken<PartialSums, RecordBatch>>>,
}

impl MergeSums {
    pub fn create(names: DayNames, row_count: usize, skipped: usize) -> (operator: Self)
        requires
            names.is_right(),
        ensures
            operator.invariant(),
            operator.definition() == merges_sums(names.values(), row_count as int, skipped as int),
            operator.history() == Seq::<Taken<PartialSums, RecordBatch>>::empty(),
    {
        MergeSums {
            allocator: SlabAllocator::new(false),
            names,
            row_count,
            skipped,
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
            no_sales_have_no_page(
                self.names.values(),
                self.row_count as int,
                self.skipped as int,
            );
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
        }
    }
}

impl operator::UnarySpecImpl<PartialSums, RecordBatch> for MergeSums {
    closed spec fn definition(&self) -> OperatorDefinition<PartialSums, RecordBatch> {
        merges_sums(self.names.values(), self.row_count as int, self.skipped as int)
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
                &&& self.is_sent ==> (merges_sums(
                    names,
                    self.row_count as int,
                    self.skipped as int,
                ).allows)(self.history@, true)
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
        let answer = create_answer(
            &mut self.allocator,
            merged,
            &self.names,
            self.row_count,
            self.skipped,
        )?;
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
    pub row_count: usize,
    pub skipped: usize,
}

impl operator::UnaryFactorySpecImpl<PartialSums, RecordBatch> for MergeSumsFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialSums, RecordBatch> {
        merges_sums(self.names.values(), self.row_count as int, self.skipped as int)
    }

    open spec fn can_build(&self) -> bool {
        self.names.is_right()
    }
}

impl UnaryFactory<PartialSums, RecordBatch> for MergeSumsFactory {
    type Unary = MergeSums;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<MergeSums> {
        Built::new(MergeSums::create(self.names, self.row_count, self.skipped))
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
