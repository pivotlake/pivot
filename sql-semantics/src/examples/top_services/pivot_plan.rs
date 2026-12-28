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
    1
}

/// What pivot knows about each row of a table, which is given by its number.
pub open spec fn accepts_row(table: int, row: Row) -> bool {
    &&& table == 0 ==> {
        &&& row.len() == 3
        &&& is_null_or::<Microseconds>(row, 2)
        &&& is_null_or::<&[u8]>(row, 1)
    }
}

/// What pivot knows about the types of the columns of a table.
pub open spec fn accepts_table_types(table: int, types: Seq<Type>) -> bool {
    &&& table == 0 ==> {
        &&& types.len() == 3
        &&& types[2] == Type::Timestamp
        &&& types[1] == Type::Utf8
    }
}

/// What pivot knows about the constants of the query.
pub open spec fn accepts_constants(constants: Row) -> bool {
    &&& constants.len() == 4
    &&& is_null_or::<Microseconds>(constants, 0)
    &&& constants[0] != Value::Null
    &&& is_null_or::<Microseconds>(constants, 1)
    &&& constants[1] != Value::Null
    &&& is_null_or::<i64>(constants, 2)
    &&& constants[2] != Value::Null
    &&& constants[2]->Integer_0 >= 0
    &&& is_null_or::<i64>(constants, 3)
    &&& constants[3] != Value::Null
    &&& constants[3]->Integer_0 >= 0
}

/// What pivot knows about the types of the constants.
pub open spec fn accepts_constant_types(types: Seq<Type>) -> bool {
    &&& types.len() == 4
    &&& types[0] == Type::Timestamp
    &&& types[1] == Type::Timestamp
    &&& types[2] == Type::Int64
    &&& types[3] == Type::Int64
}

/// What pivot knows about the functions that the query calls.
pub open spec fn accepts_functions(functions: Seq<PivotFunction>) -> bool {
    &&& functions.len() == 0
}

/// Which lists of rows the plan may return.
pub open spec fn plan_answers(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> Answers {
    limit(
        sort(
            project(
                aggregate(
                    filter(
                        project(
                            tables[0],
                            seq![
                                Expression::Column(2),
                                Expression::Column(1),
                            ],
                        ),
                        seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(0)),
                                compare_type: CompareType::GreaterEqual,
                                right: Box::new(Expression::Constant(constants[0])),
                            },
                            Expression::Compare {
                                left: Box::new(Expression::Column(0)),
                                compare_type: CompareType::Less,
                                right: Box::new(Expression::Constant(constants[1])),
                            },
                        ],
                    ),
                    seq![
                        Expression::Column(1),
                    ],
                    seq![
                        AggregateFunction::CountStar,
                    ],
                ),
                seq![
                    Expression::Column(0),
                    Expression::Column(1),
                ],
            ),
            seq![
                SortKey {
                    expression: Expression::Column(1),
                    is_descending: true,
                    has_nulls_first: false,
                },
                SortKey {
                    expression: Expression::Column(0),
                    is_descending: false,
                    has_nulls_first: false,
                },
            ],
        ),
        constants[2],
        constants[3],
    )
}

} // verus!
