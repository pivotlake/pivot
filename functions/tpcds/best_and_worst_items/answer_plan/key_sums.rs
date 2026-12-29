//! The sum and the count of a column of decimals for each group of rows with the same key. The
//! keys are integers from zero on that are not large, so a list has a slot for each of them, and
//! one for the rows without a key.
//!
//! A row has its key in column 1 and its decimal in column 2.

use sql_semantics::facts::aggregated_values::{sum_adds_a_row, sums_add_up};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::aggregate::{
    AggregateFunction, evaluate_aggregate, evaluate_aggregates, evaluate_group_key, find_summand,
    has_values, select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `GROUP BY` the key.
pub open spec fn key_groups() -> Seq<Expression> {
    seq![Expression::Column(1)]
}

/// The sum of the decimals, which have two digits after the point, and how many there are.
pub open spec fn sum_and_count() -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 },
        AggregateFunction::Count(Expression::Column(2)),
    ]
}

/// The decimal with these digits, where `None` is NULL.
pub open spec fn decimal_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
}

/// Whether a row has a key that a slot can be for, or none, and a decimal or none.
pub open spec fn is_keyed_row(row: Row) -> bool {
    &&& row.len() == 3
    &&& match row[1] {
        Value::Null => true,
        Value::Integer(key) => 0 <= key,
        _ => false,
    }
    &&& match row[2] {
        Value::Null => true,
        Value::Decimal { .. } => true,
        _ => false,
    }
}

/// The slot for the group that a row is in. The first one is for the rows without a key.
pub open spec fn slot_of_row(row: Row) -> int {
    match row[1] {
        Value::Integer(key) => key + 1,
        _ => 0,
    }
}

/// The key of the group that slot `i` is for.
pub open spec fn key_of_slot(i: int) -> Row {
    if i == 0 {
        seq![Value::Null]
    } else {
        seq![Value::Integer(i - 1)]
    }
}

/// The rows of the group that slot `i` is for.
pub open spec fn group_of_slot(rows: Rows, i: int) -> Rows {
    select_group(rows, key_groups(), key_of_slot(i))
}

/// How many rows of a group have a decimal.
pub open spec fn count_values(group: Rows) -> nat {
    group.filter(|row: Row| row[2] != Value::Null).len()
}

/// What is known of one group.
#[derive(Clone, Copy)]
pub struct Slot {
    /// How many rows the group has.
    pub rows: u64,
    /// How many of them have a decimal.
    pub count: u64,
    /// The digits of the sum of those.
    pub total: i64,
}

pub open spec fn is_slot_of(slot: Slot, group: Rows) -> bool {
    &&& slot.rows == group.len()
    &&& slot.count == count_values(group)
    &&& slot.total == sum(Expression::Column(2), group)
}

/// What `sum` returns for the group of a slot.
pub open spec fn sum_value(slot: Slot) -> Value {
    if slot.count > 0 {
        Value::Decimal { digits: slot.total as int, scale: 2 }
    } else {
        Value::Null
    }
}

/// How many slots there can be: one for each key that 32 bits have, and one for no key.
pub const MAX_SLOTS: usize = 0x8000_0001;

/// A row is in the group of its slot, and in no other.
pub proof fn a_row_is_in_the_group_of_its_slot(row: Row)
    requires
        is_keyed_row(row),
    ensures
        0 <= slot_of_row(row),
        evaluate_group_key(key_groups(), row) == key_of_slot(slot_of_row(row)),
        forall|i: int|
            0 <= i && i != slot_of_row(row) ==> evaluate_group_key(key_groups(), row)
                != #[trigger] key_of_slot(i),
{
    let key = evaluate_group_key(key_groups(), row);
    assert(key =~= seq![row[1]]);
    assert(key =~= key_of_slot(slot_of_row(row)));
    assert forall|i: int| 0 <= i && i != slot_of_row(row) implies key != #[trigger] key_of_slot(
        i,
    ) by {
        assert(key[0] != key_of_slot(i)[0]);
    }
}

/// A new row is one more of its group, and the other groups stay as they are.
pub proof fn a_row_is_added_to_its_group(rows: Rows, row: Row)
    requires
        is_keyed_row(row),
    ensures
        group_of_slot(rows.insert(row), slot_of_row(row)) == group_of_slot(
            rows,
            slot_of_row(row),
        ).insert(row),
        forall|i: int|
            0 <= i && i != slot_of_row(row) ==> #[trigger] group_of_slot(rows.insert(row), i)
                == group_of_slot(rows, i),
{
    a_row_is_in_the_group_of_its_slot(row);
    let own = slot_of_row(row);
    assert(group_of_slot(rows.insert(row), own) =~= group_of_slot(rows, own).insert(row));
    assert forall|i: int| 0 <= i && i != own implies #[trigger] group_of_slot(rows.insert(row), i)
        == group_of_slot(rows, i) by {
        assert(evaluate_group_key(key_groups(), row) != key_of_slot(i));
        assert(group_of_slot(rows.insert(row), i) =~= group_of_slot(rows, i));
    }
}

/// The group of each slot of two lists of rows together is that of both.
pub proof fn groups_of_both(first: Rows, second: Rows, i: int)
    ensures
        group_of_slot(first.add(second), i) == group_of_slot(first, i).add(
            group_of_slot(second, i),
        ),
{
    assert(group_of_slot(first.add(second), i) =~= group_of_slot(first, i).add(
        group_of_slot(second, i),
    ));
}

/// No row is in a group that there is no slot for.
pub proof fn a_group_without_a_slot_is_empty(rows: Rows, slot_count: int, i: int)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> is_keyed_row(row) && slot_of_row(row) < slot_count,
        slot_count <= i,
    ensures
        group_of_slot(rows, i) == Multiset::<Row>::empty(),
        is_slot_of(Slot { rows: 0, count: 0, total: 0 }, group_of_slot(rows, i)),
{
    let group = group_of_slot(rows, i);
    assert forall|row: Row| group.count(row) == 0 by {
        if rows.count(row) > 0 {
            a_row_is_in_the_group_of_its_slot(row);
        }
    }
    assert(group =~= Multiset::<Row>::empty());
    assert(group.filter(|row: Row| row[2] != Value::Null) =~= Multiset::<Row>::empty());
}

/// What a slot has once its group has one more row.
pub proof fn a_slot_takes_a_row(slot: Slot, group: Rows, row: Row, after: Slot)
    requires
        is_slot_of(slot, group),
        row.len() == 3,
        after.rows == slot.rows + 1,
        after.count == slot.count + if row[2] == Value::Null {
            0int
        } else {
            1
        },
        after.total == slot.total + find_summand(row[2]),
    ensures
        is_slot_of(after, group.insert(row)),
{
    let has_value = |row: Row| row[2] != Value::Null;
    if row[2] == Value::Null {
        assert(group.insert(row).filter(has_value) =~= group.filter(has_value));
    } else {
        assert(group.insert(row).filter(has_value) =~= group.filter(has_value).insert(row));
    }
    sum_adds_a_row(Expression::Column(2), group, row);
}

/// What a slot has for two groups together.
pub proof fn slots_add_up(first: Slot, first_group: Rows, second: Slot, second_group: Rows, both: Slot)
    requires
        is_slot_of(first, first_group),
        is_slot_of(second, second_group),
        both.rows == first.rows + second.rows,
        both.count == first.count + second.count,
        both.total == first.total + second.total,
    ensures
        is_slot_of(both, first_group.add(second_group)),
{
    let has_value = |row: Row| row[2] != Value::Null;
    assert(first_group.add(second_group).filter(has_value) =~= first_group.filter(has_value).add(
        second_group.filter(has_value),
    ));
    sums_add_up(Expression::Column(2), first_group, second_group);
}

/// The sum and the count that SQL has for the group of a slot.
pub proof fn a_slot_has_the_aggregates(slot: Slot, group: Rows)
    requires
        is_slot_of(slot, group),
    ensures
        evaluate_aggregates(sum_and_count(), group) == seq![
            sum_value(slot),
            Value::Integer(slot.count as int),
        ],
{
    let argument = Expression::Column(2);
    let has_value = |row: Row| row[2] != Value::Null;
    let with_values = group.filter(has_value);
    assert(group.filter(|row: Row| evaluate(argument, row) != Value::Null) =~= with_values);
    if has_values(argument, group) {
        let row = choose|row: Row| #[trigger]
            group.count(row) > 0 && evaluate(argument, row) != Value::Null;
        assert(with_values.count(row) > 0);
        assert(with_values.len() > 0);
    }
    if with_values.len() > 0 {
        let row = with_values.choose();
        assert(with_values.count(row) > 0);
        assert(group.count(row) > 0 && evaluate(argument, row) != Value::Null);
        assert(has_values(argument, group));
    }
    let functions = sum_and_count();
    assert(evaluate_aggregate(functions[0], group) == sum_value(slot));
    assert(evaluate_aggregate(functions[1], group) == Value::Integer(slot.count as int));
    assert(evaluate_aggregates(functions, group) =~= seq![
        sum_value(slot),
        Value::Integer(slot.count as int),
    ]);
}

/// The slots of the groups of some rows.
pub struct KeySums {
    pub slots: Vec<Slot>,
    /// The rows that the slots are for.
    pub rows: Ghost<Rows>,
}

impl KeySums {
    /// Whether each slot has what its group has, and every row has a slot.
    pub open spec fn is_right(&self) -> bool {
        &&& self.slots@.len() <= MAX_SLOTS
        &&& forall|i: int|
            0 <= i < self.slots@.len() ==> is_slot_of(
                #[trigger] self.slots@[i],
                group_of_slot(self.rows@, i),
            )
        &&& forall|row: Row| #[trigger]
            self.rows@.count(row) > 0 ==> is_keyed_row(row) && slot_of_row(row) < self.slots@.len()
    }

    pub fn new() -> (sums: Self)
        ensures
            sums.is_right(),
            sums.rows@ == Multiset::<Row>::empty(),
            sums.slots@.len() == 0,
    {
        KeySums { slots: Vec::new(), rows: Ghost(Multiset::empty()) }
    }

    /// Adds slots of groups without rows, until there are `slot_count` of them.
    fn grow(&mut self, slot_count: usize)
        requires
            old(self).is_right(),
            slot_count <= MAX_SLOTS,
        ensures
            final(self).is_right(),
            final(self).rows@ == old(self).rows@,
            final(self).slots@.len() >= slot_count,
            final(self).slots@.len() >= old(self).slots@.len(),
    {
        while self.slots.len() < slot_count
            invariant
                self.is_right(),
                self.rows@ == old(self).rows@,
                self.slots@.len() >= old(self).slots@.len(),
                slot_count <= MAX_SLOTS,
            decreases slot_count - self.slots.len(),
        {
            proof {
                let slot_count = self.slots@.len() as int;
                a_group_without_a_slot_is_empty(self.rows@, slot_count, slot_count);
            }
            self.slots.push(Slot { rows: 0, count: 0, total: 0 });
        }
    }

    /// Adds a row with this key and these digits of its decimal, where `None` is NULL. Fails
    /// with what is wrong if the key is negative, or if a count or a sum gets too large.
    pub fn add_row(&mut self, key: Option<i32>, digits: Option<i64>, row: Ghost<Row>) -> (result:
        Result<(), &'static str>)
        requires
            old(self).is_right(),
            row@.len() == 3,
            row@[1] == value_or_null(key),
            row@[2] == decimal_value(digits),
        ensures
            result is Ok ==> final(self).is_right() && final(self).rows@ == old(self).rows@.insert(
                row@,
            ),
    {
        let slot_index: usize = match key {
            None => 0,
            Some(key) => {
                if key < 0 {
                    return Err("a key that sums are kept for is negative");
                }
                key as usize + 1
            },
        };
        self.grow(slot_index + 1);
        let ghost grown = *self;
        let slot = self.slots[slot_index];
        if slot.rows == u64::MAX || slot.count == u64::MAX {
            return Err("a group has more rows than a count has room for");
        }
        let (count, total) = match digits {
            None => (slot.count, slot.total),
            Some(digits) => match slot.total.checked_add(digits) {
                Some(total) => (slot.count + 1, total),
                None => {
                    return Err("a sum has more digits than there is room for");
                },
            },
        };
        let after = Slot { rows: slot.rows + 1, count, total };
        self.slots.set(slot_index, after);
        self.rows = Ghost(grown.rows@.insert(row@));
        proof {
            assert(is_keyed_row(row@));
            assert(slot_of_row(row@) == slot_index);
            a_row_is_added_to_its_group(grown.rows@, row@);
            a_slot_takes_a_row(slot, group_of_slot(grown.rows@, slot_index as int), row@, after);
            assert forall|i: int| 0 <= i < self.slots@.len() implies is_slot_of(
                #[trigger] self.slots@[i],
                group_of_slot(self.rows@, i),
            ) by {
                if i != slot_index {
                    assert(self.slots@[i] == grown.slots@[i]);
                    assert(group_of_slot(self.rows@, i) == group_of_slot(grown.rows@, i));
                }
            }
        }
        Ok(())
    }

    /// Adds what `other` has for its rows. Fails with what is wrong if a count or a sum gets
    /// too large.
    pub fn merge(&mut self, other: &KeySums) -> (result: Result<(), &'static str>)
        requires
            old(self).is_right(),
            other.is_right(),
        ensures
            result is Ok ==> final(self).is_right() && final(self).rows@ == old(self).rows@.add(
                other.rows@,
            ),
    {
        let other_count = other.slots.len();
        self.grow(other_count);
        let ghost grown = *self;
        let ghost both = grown.rows@.add(other.rows@);
        for i in 0..other_count
            invariant
                other_count == other.slots@.len(),
                other.is_right(),
                grown.is_right(),
                both == grown.rows@.add(other.rows@),
                self.rows@ == grown.rows@,
                self.slots@.len() == grown.slots@.len(),
                self.slots@.len() >= other_count,
                forall|j: int|
                    0 <= j < i ==> is_slot_of(#[trigger] self.slots@[j], group_of_slot(both, j)),
                forall|j: int|
                    i <= j < self.slots@.len() ==> #[trigger] self.slots@[j] == grown.slots@[j],
        {
            let (own, added) = (self.slots[i], other.slots[i]);
            if added.rows > u64::MAX - own.rows || added.count > u64::MAX - own.count {
                return Err("a group has more rows than a count has room for");
            }
            let total = match own.total.checked_add(added.total) {
                Some(total) => total,
                None => {
                    return Err("a sum has more digits than there is room for");
                },
            };
            let after = Slot { rows: own.rows + added.rows, count: own.count + added.count, total };
            self.slots.set(i, after);
            proof {
                groups_of_both(grown.rows@, other.rows@, i as int);
                slots_add_up(
                    own,
                    group_of_slot(grown.rows@, i as int),
                    added,
                    group_of_slot(other.rows@, i as int),
                    after,
                );
            }
        }
        self.rows = Ghost(both);
        proof {
            assert forall|j: int| 0 <= j < self.slots@.len() implies is_slot_of(
                #[trigger] self.slots@[j],
                group_of_slot(both, j),
            ) by {
                if j >= other_count {
                    groups_of_both(grown.rows@, other.rows@, j);
                    a_group_without_a_slot_is_empty(other.rows@, other_count as int, j);
                    assert(group_of_slot(both, j) =~= group_of_slot(grown.rows@, j));
                }
            }
        }
        Ok(())
    }
}

} // verus!
