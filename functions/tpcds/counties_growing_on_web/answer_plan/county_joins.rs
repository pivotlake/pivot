//! Joins on the county, of rows that begin with the name of a county. Each county has at most one
//! row on each side, so a join is known county by county.

use super::conditions::{columns_are_compared, is_true};
use super::county_tail::{are_county_names, has_same_county};
use super::keyed_rows::{join_optional_rows, optional_rows, project_optional_rows};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// Whether the row begins with the name of `county`.
pub open spec fn starts_with_county(row: Row, names: Seq<Value>, county: int) -> bool {
    &&& row.len() > 0
    &&& row[0] == names[county]
}

/// Two rows that begin with the names of counties are joined on the county if both are of the
/// same county, and its name is a text. A name that is NULL is not equal to itself.
pub proof fn counties_are_compared(
    names: Seq<Value>,
    left: Row,
    county: int,
    right: Row,
    other: int,
)
    requires
        are_county_names(names),
        0 <= county < names.len(),
        0 <= other < names.len(),
        starts_with_county(left, names, county),
        starts_with_county(right, names, other),
    ensures
        is_true(evaluate(has_same_county(left.len() as int), left + right)) == (county == other
            && names[county] is Text),
{
    let pair = left + right;
    columns_are_compared(0, left.len() as int, pair);
    assert(pair[0] == left[0] && pair[left.len() as int] == right[0]);
    assert(names[county] == Value::Null || names[county] is Text);
    assert(names[other] == Value::Null || names[other] is Text);
    if county < other {
        assert(names[county] != names[other]);
    }
    if other < county {
        assert(names[other] != names[county]);
    }
}

/// A join on the county, of which `columns` are read. `others` are more conditions of the join.
/// A county is in the result if it has a row on both sides, its name is a text, and its two rows
/// pass the other conditions.
pub proof fn join_on_county_and_read(
    names: Seq<Value>,
    left_has: spec_fn(int) -> bool,
    left_of: spec_fn(int) -> Row,
    right_has: spec_fn(int) -> bool,
    right_of: spec_fn(int) -> Row,
    column: int,
    others: Seq<Expression>,
    joined_has: spec_fn(int) -> bool,
    columns: Seq<Expression>,
    read_of: spec_fn(int) -> Row,
)
    requires
        are_county_names(names),
        forall|county: int|
            0 <= county < names.len() && #[trigger] left_has(county) ==> left_of(county).len()
                == column && starts_with_county(left_of(county), names, county),
        forall|county: int|
            0 <= county < names.len() && #[trigger] right_has(county) ==> starts_with_county(
                right_of(county),
                names,
                county,
            ),
        forall|county: int|
            0 <= county < names.len() ==> #[trigger] joined_has(county) == (left_has(county)
                && right_has(county) && names[county] is Text && passes_all(
                others,
                left_of(county) + right_of(county),
            )),
        forall|county: int|
            0 <= county < names.len() && #[trigger] joined_has(county) ==> read_of(county)
                == evaluate_each(columns, left_of(county) + right_of(county)),
    ensures
        project(
            filter(
                product(
                    optional_rows(names.len(), left_has, left_of),
                    optional_rows(names.len(), right_has, right_of),
                ),
                seq![has_same_county(column)] + others,
            ),
            columns,
        ) == optional_rows(names.len(), joined_has, read_of),
{
    let count = names.len();
    let conditions = seq![has_same_county(column)] + others;
    let joined_of = |county: int| left_of(county) + right_of(county);
    assert(conditions[0] == has_same_county(column));
    assert forall|county: int, other: int|
        #![trigger left_of(county), right_of(other)]
        0 <= county < count && 0 <= other < count && county != other && left_has(county)
            && right_has(other) implies !passes_all(conditions, left_of(county) + right_of(other)) by {
        counties_are_compared(names, left_of(county), county, right_of(other), other);
        assert(!is_true(evaluate(conditions[0], left_of(county) + right_of(other))));
    }
    assert forall|county: int| 0 <= county < count implies #[trigger] joined_has(county) == (left_has(
        county,
    ) && right_has(county) && passes_all(conditions, left_of(county) + right_of(county))) by {
        let row = left_of(county) + right_of(county);
        if left_has(county) && right_has(county) {
            counties_are_compared(names, left_of(county), county, right_of(county), county);
            assert(is_true(evaluate(conditions[0], row)) == (names[county] is Text));
            if names[county] is Text && passes_all(others, row) {
                assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
                    conditions[i],
                    row,
                ) == Value::Boolean(true) by {
                    if i > 0 {
                        assert(conditions[i] == others[i - 1]);
                    }
                }
            }
            if passes_all(conditions, row) {
                assert(is_true(evaluate(conditions[0], row)));
                assert forall|i: int| 0 <= i < others.len() implies #[trigger] evaluate(
                    others[i],
                    row,
                ) == Value::Boolean(true) by {
                    assert(conditions[i + 1] == others[i]);
                }
            }
        }
    }
    join_optional_rows(
        count,
        left_has,
        left_of,
        right_has,
        right_of,
        conditions,
        joined_has,
        joined_of,
    );
    project_optional_rows(count, joined_has, joined_of, columns, read_of);
}

} // verus!
