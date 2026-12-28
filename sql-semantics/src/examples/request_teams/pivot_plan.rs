//! Which rows a plan of pivot returns. Written by pivot, and not to be changed.

use planner::types::Type;
use sql_semantics::pipeline::column_value::*;
// `vstd::prelude` has a `Decimal` as well.
use sql_semantics::pipeline::column_value::Decimal;
#[cfg(verus_only)]
use sql_semantics::sql::aggregate::*;
use sql_semantics::sql::expression::*;
use sql_semantics::sql::function::*;
#[cfg(verus_only)]
use sql_semantics::sql::join::*;
use sql_semantics::sql::number::*;
#[cfg(verus_only)]
use sql_semantics::sql::operator::*;
#[cfg(verus_only)]
use sql_semantics::sql::order::*;
use sql_semantics::sql::text::*;
use sql_semantics::sql::value::*;
#[cfg(verus_only)]
use sql_semantics::sql::window::*;
use vstd::prelude::*;

verus! {

/// How many tables the plan scans.
pub open spec fn table_count() -> nat {
    2
}

/// What pivot knows about each row of a table, which is given by its number.
pub open spec fn accepts_row(table: int, row: Row) -> bool {
    &&& table == 0 ==> {
        &&& row.len() == 2
        &&& is_null_or::<i64>(row, 1)
        &&& is_null_or::<i64>(row, 0)
    }
    &&& table == 1 ==> {
        &&& row.len() == 2
        &&& is_null_or::<i64>(row, 0)
        &&& is_null_or::<&[u8]>(row, 1)
    }
}

/// What pivot knows about the types of the columns of a table.
pub open spec fn accepts_table_types(table: int, types: Seq<Type>) -> bool {
    &&& table == 0 ==> {
        &&& types.len() == 2
        &&& types[1] == Type::Int64
        &&& types[0] == Type::Int64
    }
    &&& table == 1 ==> {
        &&& types.len() == 2
        &&& types[0] == Type::Int64
        &&& types[1] == Type::Utf8
    }
}

/// What pivot knows about the constants of the query.
pub open spec fn accepts_constants(constants: Row) -> bool {
    &&& constants.len() == 0
}

/// What pivot knows about the types of the constants.
pub open spec fn accepts_constant_types(types: Seq<Type>) -> bool {
    &&& types.len() == 0
}

/// What pivot knows about the functions that the query calls.
pub open spec fn accepts_functions(functions: Seq<PivotFunction>) -> bool {
    &&& functions.len() == 0
}

/// The rows that the plan returns, in any order.
pub open spec fn plan_output(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Rows {
    project(
        project(
            filter(
                product(
                    project(
                        tables[0],
                        seq![
                            Expression::Column(1),
                            Expression::Column(0),
                        ],
                    ),
                    project(
                        tables[1],
                        seq![
                            Expression::Column(0),
                            Expression::Column(1),
                        ],
                    ),
                ),
                seq![
                    Expression::Compare {
                        left: Box::new(Expression::Column(0)),
                        compare_type: CompareType::Equal,
                        right: Box::new(Expression::Column(2)),
                    },
                ],
            ),
            seq![
                Expression::Column(1),
                Expression::Column(3),
            ],
        ),
        seq![
            Expression::Column(0),
            Expression::Column(1),
        ],
    )
}

} // verus!
