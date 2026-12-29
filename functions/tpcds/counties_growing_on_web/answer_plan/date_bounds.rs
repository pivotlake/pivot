//! The first and the last key of some dates, published so that a scan can leave out the row
//! groups that only have sales on other dates. The key of a date is its first value.

use dispatch::{BoundarySlot, UnaryError};
use planner::types::Type;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::{ValueSlot, can_be_published};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Whether `value` is a number that no key of `dates` is below.
pub open spec fn is_at_most_all(dates: Rows) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|date: Row|
            #![trigger dates.count(date)]
            dates.count(date) > 0 && date[0] is Integer ==> value->Integer_0 <= date[0]->Integer_0
}

/// Whether `value` is a number that no key of `dates` is above.
pub open spec fn is_at_least_all(dates: Rows) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|date: Row|
            #![trigger dates.count(date)]
            dates.count(date) > 0 && date[0] is Integer ==> value->Integer_0 >= date[0]->Integer_0
}

/// Whether one of `dates` has the key `key`, which is a number.
pub open spec fn is_key_of_one(dates: Rows, key: Value) -> bool {
    key is Integer && exists|date: Row| #[trigger] dates.count(date) > 0 && date[0] == key
}

/// Whether a row has the key of one of `dates` in `column`.
pub open spec fn is_on_one_of(dates: Rows, column: int) -> spec_fn(Row) -> bool {
    |row: Row| is_key_of_one(dates, row[column])
}

/// Where the first and the last key of some dates are published.
pub struct DateBounds {
    pub first: Arc<BoundarySlot>,
    pub last: Arc<BoundarySlot>,
}

impl DateBounds {
    /// Whether the first slot is for a number that no key of `dates` is below, and the last one
    /// for a number that none is above.
    pub open spec fn are_of(&self, dates: Rows) -> bool {
        &&& self.first.value_type() == Type::Int32
        &&& self.last.value_type() == Type::Int32
        &&& forall|value: Value| #[trigger]
            self.first.allows(value) == is_at_most_all(dates)(value)
        &&& forall|value: Value| #[trigger] self.last.allows(value) == is_at_least_all(dates)(value)
    }

    /// The same slots, for another worker.
    pub fn share(&self) -> (shared: Self)
        ensures
            shared.first == self.first,
            shared.last == self.last,
    {
        DateBounds { first: self.first.clone(), last: self.last.clone() }
    }

    /// Publishes `first` and `last`, so that a scan can leave out the sales before and after
    /// them.
    pub fn publish(&self, first: i32, last: i32, Ghost(dates): Ghost<Rows>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            self.are_of(dates),
            is_at_most_all(dates)(Value::Integer(first as int)),
            is_at_least_all(dates)(Value::Integer(last as int)),
    {
        let mut allocator = SlabAllocator::new(false);
        let mut first_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        first_key.push(&mut allocator, Some(first))?;
        let first_key = first_key.finish();
        let mut last_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        last_key.push(&mut allocator, Some(last))?;
        let last_key = last_key.finish();
        proof {
            assert(first_key.values() =~= seq![Value::Integer(first as int)]);
            assert(last_key.values() =~= seq![Value::Integer(last as int)]);
            assert(self.first.allows(Value::Integer(first as int)));
            assert(self.last.allows(Value::Integer(last as int)));
            assert(can_be_published(*self.first, first_key));
            assert(can_be_published(*self.last, last_key));
        }
        self.first.publish_value(first_key);
        self.last.publish_value(last_key);
        Ok(())
    }
}

} // verus!
