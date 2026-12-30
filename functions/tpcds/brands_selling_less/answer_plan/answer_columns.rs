//! The columns of the rows that a worker sends: for the ids of a brand that sold less, the two
//! years, the ids, the quantities of both years and how much the quantity and the amount
//! changed.

use super::detail_sums::GroupSum;
use super::entries::{amount_or_null, number_or_null};
use super::tables::Ids;
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::Decimal;
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, add_zeros, calculate};
use sql_semantics::sql::value::{Row, Value};
use vstd::arithmetic::power::lemma_pow0;
use vstd::prelude::*;

verus! {

pub open spec fn answer_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int128,
        Type::Int128,
        Type::Int128,
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The sum of the quantities as the plan has it.
pub open spec fn count_of(group_sum: GroupSum) -> Value {
    number_or_null(group_sum.has_count, group_sum.count as int)
}

/// The sum of the amounts as the plan has it.
pub open spec fn amount_of(group_sum: GroupSum) -> Value {
    amount_or_null(group_sum.has_amount, group_sum.amount as int)
}

/// The row for four ids with these sums in the later and in the earlier year.
pub open spec fn answer_row(
    later: Value,
    earlier: Value,
    ids: Seq<Value>,
    now: GroupSum,
    before: GroupSum,
) -> Row {
    seq![
        earlier,
        later,
        ids[0],
        ids[1],
        ids[2],
        ids[3],
        count_of(before),
        count_of(now),
        calculate(
            count_of(now),
            ArithmeticOperator::Subtract,
            count_of(before),
            NumberType::HugeInteger,
        ),
        calculate(
            amount_of(now),
            ArithmeticOperator::Subtract,
            amount_of(before),
            NumberType::Decimal { precision: 38, scale: 2 },
        ),
    ]
}

/// The amount of the later year less that of the earlier one, as the plan calculates it.
proof fn amounts_are_subtracted(now: int, before: int)
    ensures
        calculate(
            amount_or_null(true, now),
            ArithmeticOperator::Subtract,
            amount_or_null(true, before),
            NumberType::Decimal { precision: 38, scale: 2 },
        ) == (Value::Decimal { digits: now - before, scale: 2 }),
{
    lemma_pow0(10);
    assert(add_zeros(now, 0) == now);
    assert(add_zeros(before, 0) == before);
}

/// The columns of the rows that are written.
pub struct AnswerColumns {
    earlier_years: ColumnBuilder<'static, i32>,
    later_years: ColumnBuilder<'static, i32>,
    brands: ColumnBuilder<'static, i32>,
    classes: ColumnBuilder<'static, i32>,
    categories: ColumnBuilder<'static, i32>,
    manufacturers: ColumnBuilder<'static, i32>,
    counts_before: ColumnBuilder<'static, i128>,
    counts_now: ColumnBuilder<'static, i128>,
    count_changes: ColumnBuilder<'static, i128>,
    amount_changes: ColumnBuilder<'static, Decimal>,
    row_count: usize,
    capacity: usize,
    rows: Ghost<Seq<Row>>,
}

impl AnswerColumns {
    /// The rows that are written.
    pub closed spec fn rows(&self) -> Seq<Row> {
        self.rows@
    }

    /// How many rows there is room for.
    pub closed spec fn room(&self) -> int {
        self.capacity as int
    }

    pub closed spec fn is_right(&self) -> bool {
        &&& self.row_count == self.rows@.len()
        &&& self.row_count <= self.capacity <= MAX_NEW_ROWS
        &&& self.earlier_years@.len() == self.row_count
        &&& self.later_years@.len() == self.row_count
        &&& self.brands@.len() == self.row_count
        &&& self.classes@.len() == self.row_count
        &&& self.categories@.len() == self.row_count
        &&& self.manufacturers@.len() == self.row_count
        &&& self.counts_before@.len() == self.row_count
        &&& self.counts_now@.len() == self.row_count
        &&& self.count_changes@.len() == self.row_count
        &&& self.amount_changes@.len() == self.row_count
        &&& self.earlier_years.capacity() == self.capacity
        &&& self.later_years.capacity() == self.capacity
        &&& self.brands.capacity() == self.capacity
        &&& self.classes.capacity() == self.capacity
        &&& self.categories.capacity() == self.capacity
        &&& self.manufacturers.capacity() == self.capacity
        &&& self.counts_before.capacity() == self.capacity
        &&& self.counts_now.capacity() == self.capacity
        &&& self.count_changes.capacity() == self.capacity
        &&& self.amount_changes.capacity() == self.capacity
        &&& self.earlier_years.column_type() == Type::Int32
        &&& self.later_years.column_type() == Type::Int32
        &&& self.brands.column_type() == Type::Int32
        &&& self.classes.column_type() == Type::Int32
        &&& self.categories.column_type() == Type::Int32
        &&& self.manufacturers.column_type() == Type::Int32
        &&& self.counts_before.column_type() == Type::Int128
        &&& self.counts_now.column_type() == Type::Int128
        &&& self.count_changes.column_type() == Type::Int128
        &&& self.amount_changes.column_type() == (Type::Decimal { precision: 38, scale: 2 })
        &&& forall|j: int|
            0 <= j < self.row_count ==> #[trigger] self.rows@[j] == seq![
                self.earlier_years@[j],
                self.later_years@[j],
                self.brands@[j],
                self.classes@[j],
                self.categories@[j],
                self.manufacturers@[j],
                self.counts_before@[j],
                self.counts_now@[j],
                self.count_changes@[j],
                self.amount_changes@[j],
            ]
    }

    /// Columns without rows, with room for `capacity` rows.
    pub fn new(allocator: &mut SlabAllocator, capacity: usize) -> (columns: Self)
        requires
            capacity <= MAX_NEW_ROWS,
        ensures
            columns.is_right(),
            columns.room() == capacity,
            columns.rows() == Seq::<Row>::empty(),
    {
        AnswerColumns {
            earlier_years: ColumnBuilder::<i32>::new(allocator, capacity),
            later_years: ColumnBuilder::<i32>::new(allocator, capacity),
            brands: ColumnBuilder::<i32>::new(allocator, capacity),
            classes: ColumnBuilder::<i32>::new(allocator, capacity),
            categories: ColumnBuilder::<i32>::new(allocator, capacity),
            manufacturers: ColumnBuilder::<i32>::new(allocator, capacity),
            counts_before: ColumnBuilder::<i128>::new(allocator, capacity),
            counts_now: ColumnBuilder::<i128>::new(allocator, capacity),
            count_changes: ColumnBuilder::<i128>::new(allocator, capacity),
            amount_changes: ColumnBuilder::<Decimal>::with_scale(allocator, capacity, 2),
            row_count: 0,
            capacity,
            rows: Ghost(Seq::empty()),
        }
    }

    /// Writes the row for four ids with these sums in the later and in the earlier year.
    pub fn add(
        &mut self,
        allocator: &mut SlabAllocator,
        later: i32,
        earlier: i32,
        ids: Ids,
        now: &GroupSum,
        before: &GroupSum,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
            old(self).rows().len() < old(self).room(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).room() == old(self).room()
                &&& final(self).rows() == old(self).rows().push(
                    answer_row(
                        Value::Integer(later as int),
                        Value::Integer(earlier as int),
                        ids.values(),
                        *now,
                        *before,
                    ),
                )
            },
    {
        let ghost earlier_columns = *self;
        let ghost row = answer_row(
            Value::Integer(later as int),
            Value::Integer(earlier as int),
            ids.values(),
            *now,
            *before,
        );
        let count_before = if before.has_count {
            Some(before.count as i128)
        } else {
            None
        };
        let count_now = if now.has_count {
            Some(now.count as i128)
        } else {
            None
        };
        let count_change = if now.has_count && before.has_count {
            Some(now.count as i128 - before.count as i128)
        } else {
            None
        };
        let amount_change = if now.has_amount && before.has_amount {
            Some(Decimal { digits: now.amount as i128 - before.amount as i128, scale: 2 })
        } else {
            None
        };
        proof {
            if now.has_amount && before.has_amount {
                amounts_are_subtracted(now.amount as int, before.amount as int);
            }
        }
        self.earlier_years.push(allocator, Some(earlier))?;
        self.later_years.push(allocator, Some(later))?;
        self.brands.push(allocator, Some(ids.brand))?;
        self.classes.push(allocator, Some(ids.class))?;
        self.categories.push(allocator, Some(ids.category))?;
        self.manufacturers.push(allocator, Some(ids.manufacturer))?;
        self.counts_before.push(allocator, count_before)?;
        self.counts_now.push(allocator, count_now)?;
        self.count_changes.push(allocator, count_change)?;
        self.amount_changes.push(allocator, amount_change)?;
        self.row_count = self.row_count + 1;
        self.rows = Ghost(earlier_columns.rows@.push(row));
        proof {
            let last = earlier_columns.row_count as int;
            assert(self.rows@[last] =~= seq![
                self.earlier_years@[last],
                self.later_years@[last],
                self.brands@[last],
                self.classes@[last],
                self.categories@[last],
                self.manufacturers@[last],
                self.counts_before@[last],
                self.counts_now@[last],
                self.count_changes@[last],
                self.amount_changes@[last],
            ]);
            assert forall|j: int| 0 <= j < self.row_count implies #[trigger] self.rows@[j] == seq![
                self.earlier_years@[j],
                self.later_years@[j],
                self.brands@[j],
                self.classes@[j],
                self.categories@[j],
                self.manufacturers@[j],
                self.counts_before@[j],
                self.counts_now@[j],
                self.count_changes@[j],
                self.amount_changes@[j],
            ] by {
                if j < last {
                    assert(self.rows@[j] == earlier_columns.rows@[j]);
                }
            }
        }
        Ok(())
    }

    pub fn count_rows(&self) -> (count: usize)
        requires
            self.is_right(),
        ensures
            count == self.rows().len(),
    {
        self.row_count
    }

    /// A batch with the rows that are written.
    pub fn finish(self) -> (batch: RecordBatch)
        requires
            self.is_right(),
        ensures
            batch.rows() == self.rows(),
            batch.column_types() == answer_types(),
    {
        let ghost rows = self.rows@;
        let columns: Vec<ArrayRef> = vec![
            self.earlier_years.finish(),
            self.later_years.finish(),
            self.brands.finish(),
            self.classes.finish(),
            self.categories.finish(),
            self.manufacturers.finish(),
            self.counts_before.finish(),
            self.counts_now.finish(),
            self.count_changes.finish(),
            self.amount_changes.finish(),
        ];
        let batch = RecordBatch::create(columns);
        proof {
            assert(batch.column_types() =~= answer_types());
            assert forall|j: int| 0 <= j < rows.len() implies batch.rows()[j] == rows[j] by {
                assert(batch.rows()[j] =~= rows[j]);
            }
            assert(batch.rows() =~= rows);
        }
        batch
    }
}

} // verus!
