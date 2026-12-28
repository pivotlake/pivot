//! The range of time that a panel shows.

use sql_semantics::pipeline::column_value::Microseconds;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// The rows with `start <= time < end`, where the time is their first column.
#[derive(Clone, Copy)]
pub struct TimeRange {
    pub start: Microseconds,
    pub end: Microseconds,
}

impl TimeRange {
    pub open spec fn contains_row(&self, row: Row) -> bool {
        match row[0] {
            Value::Timestamp(time) => {
                self.start.sql_value()->Timestamp_0 <= time < self.end.sql_value()->Timestamp_0
            },
            _ => false,
        }
    }

    pub fn contains(&self, time: Option<Microseconds>) -> (is_contained: bool)
        ensures
            is_contained == (time matches Some(time) && self.start.0 <= time.0 < self.end.0),
    {
        match time {
            Some(time) => self.start.0 <= time.0 && time.0 < self.end.0,
            None => false,
        }
    }
}

/// What a plan compares with the time of a row.
pub open spec fn comparisons(
    start: Option<Microseconds>,
    end: Option<Microseconds>,
) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(Expression::Constant(value_or_null(start))),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Less,
            right: Box::new(Expression::Constant(value_or_null(end))),
        },
    ]
}

/// The range that the comparisons select. It is empty if the start or the end is NULL.
pub fn create_range(start: Option<Microseconds>, end: Option<Microseconds>) -> (range: TimeRange)
    ensures
        forall|row: Row|
            row.len() > 0 && is_null_or::<Microseconds>(row, 0) ==> #[trigger] passes_all(
                comparisons(start, end),
                row,
            ) == range.contains_row(row),
{
    let range = match (start, end) {
        (Some(start), Some(end)) => TimeRange { start, end },
        _ => TimeRange { start: Microseconds(0), end: Microseconds(0) },
    };
    proof {
        let conditions = comparisons(start, end);
        assert forall|row: Row|
            row.len() > 0 && is_null_or::<Microseconds>(row, 0) implies #[trigger] passes_all(
            conditions,
            row,
        ) == range.contains_row(row) by {
            reveal_with_fuel(evaluate, 2);
            assert(row[0] == Value::Null || row[0] is Timestamp);
            let _ = evaluate(conditions[0], row);
            let _ = evaluate(conditions[1], row);
        }
    }
    range
}

} // verus!
