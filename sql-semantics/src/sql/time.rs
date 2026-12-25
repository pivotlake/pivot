//! Which stretch of time a point in time is in.

use crate::sql::value::Value;
use vstd::prelude::*;

verus! {

/// `%` is never negative here, so this rounds down before 1970 as well.
pub open spec fn find_time_bucket(width: Value, origin: Value, time: Value) -> Value {
    match (width, origin, time) {
        (Value::Integer(width), Value::Integer(origin), Value::Timestamp(time)) => {
            if width <= 0 {
                arbitrary()
            } else if is_infinite(time) {
                Value::Timestamp(time)
            } else {
                Value::Timestamp(time - (time - origin * 1000) % (width * 1000))
            }
        },
        (Value::Integer(_), Value::Integer(_), Value::Null) => Value::Null,
        _ => arbitrary(),
    }
}

/// The largest number of microseconds and its negative stand for `infinity` and
/// `-infinity`, which are in no bucket.
pub open spec fn is_infinite(time: int) -> bool {
    time == i64::MAX * 1000 || time == -(i64::MAX * 1000)
}

/// The start of the second, hour or other `unit` that `time` is in, for a unit that starts with
/// 1970. It is given in microseconds. The query fails if the start is too early for a timestamp.
pub open spec fn truncate_time(unit: Value, time: Value) -> Value {
    match (unit, time) {
        (Value::Integer(unit), Value::Timestamp(time)) => {
            if unit <= 0 || time - time % (unit * 1000) < i64::MIN * 1000 {
                arbitrary()
            } else {
                Value::Timestamp(time - time % (unit * 1000))
            }
        },
        (Value::Integer(_), Value::Null) => Value::Null,
        _ => arbitrary(),
    }
}

} // verus!
