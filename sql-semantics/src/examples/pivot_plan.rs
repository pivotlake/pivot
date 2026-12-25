//! Which rows a plan of pivot returns. Written by pivot, and not to be changed.

use sql_semantics::batch::is_null_or;
use sql_semantics::expression::{CompareType, Expression};
use sql_semantics::operator::{filter, project};
use sql_semantics::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// How many tables the plan scans.
pub open spec fn table_count() -> nat {
    1
}

/// What pivot knows about each row of a table, which is given by its number.
pub open spec fn accepts_row(table: int, row: Row) -> bool {
    &&& table == 0 ==> {
        &&& row.len() == 3
        &&& is_null_or::<i64>(row, 1)
        &&& is_null_or::<i64>(row, 0)
        &&& is_null_or::<&[u8]>(row, 2)
    }
}

/// What pivot knows about the constants of the query.
pub open spec fn accepts_constants(constants: Row) -> bool {
    &&& constants.len() == 1
    &&& is_null_or::<i64>(constants, 0)
    &&& constants[0] != Value::Null
}

pub open spec fn plan_output(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        filter(
            project(
                tables[0],
                seq![
                    Expression::Column(1),
                    Expression::Column(0),
                    Expression::Column(2),
                ],
            ),
            seq![
                Expression::Compare {
                    left: Box::new(Expression::Column(0)),
                    compare_type: CompareType::Equal,
                    right: Box::new(Expression::Constant(constants[0])),
                },
            ],
        ),
        seq![
            Expression::Column(1),
            Expression::Column(0),
            Expression::Column(2),
        ],
    )
}

} // verus!
