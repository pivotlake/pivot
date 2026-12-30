//! Publishes the first and the last of the dates that were looked up.

use super::joins_by_key::has_key;
use super::lookups::{Lookups, MAX_KEYS};
use super::scan_sales::{DateBounds, is_at_least_all, is_at_most_all};
use dispatch::UnaryError;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::ValueSlot;
use sql_semantics::sql::value::Value;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Publishes the first and the last key of the dates, so that a scan can leave out the sales
/// that were shipped before or after them.
pub fn publish_dates(lookups: &Lookups, bounds: &DateBounds) -> (result: Result<(), UnaryError>)
    requires
        lookups.is_right(),
        bounds.are_of(lookups.query@.ship_dates),
{
    let ghost dates = lookups.query@.ship_dates;
    let key_count = lookups.ship_dates.groups.len();
    if key_count > MAX_KEYS {
        return Err(create_error("the keys of the dates are too far apart"));
    }
    // Without dates, any two numbers are bounds. These leave out every sale.
    let (first, last) = if key_count == 0 {
        (i32::MAX as i64, i32::MIN as i64)
    } else {
        let first = lookups.ship_dates.first_key as i64;
        (first, first + key_count as i64 - 1)
    };
    if last > i32::MAX as i64 {
        return Err(create_error("the last key of the dates is too large"));
    }
    proof {
        assert forall|key: int| #[trigger] has_key(dates, 0, key) implies first <= key
            <= last by {
            assert(lookups.ship_dates.group_of(key) is Some);
        }
    }
    let mut allocator = SlabAllocator::new(false);
    let mut first_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
    first_key.push(&mut allocator, Some(first as i32))?;
    let first_key = first_key.finish();
    let mut last_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
    last_key.push(&mut allocator, Some(last as i32))?;
    let last_key = last_key.finish();
    proof {
        assert(first_key.values() =~= seq![Value::Integer(first as int)]);
        assert(last_key.values() =~= seq![Value::Integer(last as int)]);
        assert(is_at_most_all(dates)(Value::Integer(first as int)));
        assert(is_at_least_all(dates)(Value::Integer(last as int)));
    }
    bounds.first.publish_value(first_key);
    bounds.last.publish_value(last_key);
    Ok(())
}

} // verus!
