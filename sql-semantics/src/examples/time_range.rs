//! The range of time that a panel shows.

use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or};
#[cfg(verus_only)]
use crate::sql::expression::{CompareType, Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::operator::passes_all;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// The rows with `start <= time < end`, where the time is their first column.
#[derive(Clone, Copy)]
pub struct TimeRange {
    pub start: Microseconds,
    pub end: Microseconds,
}

impl TimeRange {
    /// How a plan writes the range down.
    pub open spec fn conditions(&self) -> Seq<Expression> {
        seq![
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::GreaterEqual,
                right: Box::new(Expression::Constant(self.start.sql_value())),
            },
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Less,
                right: Box::new(Expression::Constant(self.end.sql_value())),
            },
        ]
    }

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

/// Selecting the rows in the range is what the two comparisons of a plan do.
pub proof fn comparisons_select_the_range(range: TimeRange, row: Row)
    requires
        row.len() > 0,
        is_null_or::<Microseconds>(row, 0),
    ensures
        passes_all(range.conditions(), row) == range.contains_row(row),
{
    let conditions = range.conditions();
    reveal_with_fuel(evaluate, 2);
    assert(row[0] == Value::Null || row[0] is Timestamp);
    let _ = evaluate(conditions[0], row);
    let _ = evaluate(conditions[1], row);
}

} // verus!
