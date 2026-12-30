//! The parts of the plan, as pivot wrote them in the definition of the query: the sums of the
//! sales of each week and store, and what the plan makes of them.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The value of a column.
pub open spec fn c(column: int) -> Expression {
    Expression::Column(column)
}

/// Whether the column is equal to `other`.
pub open spec fn is_equal(column: int, other: Expression) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type: CompareType::Equal,
        right: Box::new(other),
    }
}

/// For each week and store with a sale, the sum of the prices of the sales of each day of the
/// week.
pub open spec fn weekly_sums(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(
            project(
                filter(
                    product(
                        project(
                            tables[0],
                            seq![
                                Expression::Column(0),
                                Expression::Column(4),
                                Expression::Column(14),
                            ],
                        ),
                        project(
                            tables[1],
                            seq![
                                Expression::Column(0),
                                Expression::Column(7),
                                Expression::Column(13),
                            ],
                        ),
                    ),
                    seq![
                        Expression::Compare {
                            left: Box::new(Expression::Column(0)),
                            compare_type: CompareType::Equal,
                            right: Box::new(Expression::Column(3)),
                        },
                    ],
                ),
                seq![
                    Expression::Column(1),
                    Expression::Column(2),
                    Expression::Column(4),
                    Expression::Column(5),
                ],
            ),
            seq![
                Expression::Column(0),
                Expression::Column(2),
            ],
            seq![
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[1])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[2])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[3])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[4])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[5])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[6])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(1)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[7])),
                            },
                        ],
                        results: seq![
                            Expression::Column(3),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
            ],
        ),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
        ],
    )
}

/// The week and the month of a date.
pub open spec fn week_and_month() -> Seq<Expression> {
    seq![
        Expression::Column(4),
        Expression::Column(3),
    ]
}

/// The first column of a row.
pub open spec fn first_column() -> Seq<Expression> {
    seq![
        Expression::Column(0),
    ]
}

/// The first ten columns of a row.
pub open spec fn first_ten_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

/// Whether the month of a date is one of the twelve months that begin with the month of the
/// query.
pub open spec fn is_in_first_months(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(Expression::Constant(constants[0])),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::LessEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[0])),
                    operator: ArithmeticOperator::Add,
                    right: Box::new(Expression::Constant(constants[11])),
                    result: NumberType::Integer {
                        smallest: i32::MIN as int,
                        largest: i32::MAX as int,
                    },
                },
            ),
        },
    ]
}

/// Whether the month of a date is one of the twelve months after those.
pub open spec fn is_in_later_months(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[0])),
                    operator: ArithmeticOperator::Add,
                    right: Box::new(Expression::Constant(constants[8])),
                    result: NumberType::Integer {
                        smallest: i32::MIN as int,
                        largest: i32::MAX as int,
                    },
                },
            ),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::LessEqual,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[0])),
                    operator: ArithmeticOperator::Add,
                    right: Box::new(Expression::Constant(constants[9])),
                    result: NumberType::Integer {
                        smallest: i32::MIN as int,
                        largest: i32::MAX as int,
                    },
                },
            ),
        },
    ]
}

/// The week of each date that passes `conditions`.
pub open spec fn weeks_of_dates(dates: Rows, conditions: Seq<Expression>) -> Rows {
    project(filter(project(dates, week_and_month()), conditions), first_column())
}

/// Whether the week of the sums is the week of the date after them.
pub open spec fn is_week_of_date() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(9)),
        },
    ]
}

/// The sums of each week, once for each of `weeks` that is that week, with that week after
/// them.
pub open spec fn sums_of_weeks(sums: Rows, weeks: Rows) -> Rows {
    project(filter(product(sums, weeks), is_week_of_date()), first_ten_columns())
}

/// The key and the id of a store.
pub open spec fn store_key_and_id() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
    ]
}

/// Whether the store of the sums is the store after them.
pub open spec fn is_store_of_sums() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(10)),
        },
    ]
}

/// The week, the sums, and the id of the store.
pub open spec fn sums_and_store_id() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(11),
    ]
}

/// The week, the id of the store, and the sums.
pub open spec fn week_store_id_and_sums() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(8),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

/// The week, the id of the store, the sums, and the week that is a year earlier.
pub open spec fn sums_and_week_before(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Arithmetic {
            left: Box::new(Expression::Column(0)),
            operator: ArithmeticOperator::Subtract,
            right: Box::new(Expression::Constant(constants[10])),
            result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
        },
    ]
}

/// The sums of the weeks with a date in the later months, once for each such date: the week,
/// the id of the store, the sums, and the week a year earlier.
pub open spec fn later_sums(sums: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        project(
            project(
                filter(
                    product(
                        sums_of_weeks(
                            sums,
                            weeks_of_dates(tables[2], is_in_later_months(constants)),
                        ),
                        project(tables[3], store_key_and_id()),
                    ),
                    is_store_of_sums(),
                ),
                sums_and_store_id(),
            ),
            week_store_id_and_sums(),
        ),
        sums_and_week_before(constants),
    )
}

/// The sums of the weeks with a date in the first months, once for each such date.
pub open spec fn first_sums(sums: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    sums_of_weeks(sums, weeks_of_dates(tables[4], is_in_first_months(constants)))
}

/// Whether the week a year before the later sums is the week of the first sums after them.
pub open spec fn is_week_before() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(9)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(10)),
        },
    ]
}

/// The id of the store and the later sums, and then the week, the store and the first sums.
pub open spec fn sums_of_both_weeks() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
    ]
}

/// The key, the name and the id of a store.
pub open spec fn store_key_name_and_id() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(5),
        Expression::Column(1),
    ]
}

/// Whether the store after the sums is the store of the first sums, and has the id of the
/// store of the later sums.
pub open spec fn is_same_store() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(9)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(17)),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(19)),
        },
    ]
}

/// The id of the store and the later sums, the week and the first sums, and the name of the
/// store.
pub open spec fn sums_and_store_name() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(18),
    ]
}

/// The later and the first sums of the same store that are a year apart, with the name of the
/// store.
pub open spec fn sums_of_same_store(later: Rows, first: Rows, stores: Rows) -> Rows {
    project(
        filter(
            product(
                project(filter(product(later, first), is_week_before()), sums_of_both_weeks()),
                stores,
            ),
            is_same_store(),
        ),
        sums_and_store_name(),
    )
}

/// The name and the id of the store, the week, and for each day how much its first sum is of
/// its later sum.
pub open spec fn store_and_growth() -> Seq<Expression> {
    seq![
        Expression::Column(16),
        Expression::Column(0),
        Expression::Column(8),
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(9)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(1)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(10)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(2)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(11)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(3)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(12)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(4)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(13)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(5)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(14)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(6)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
        Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(15)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(7)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        },
    ]
}

/// The order of the answer: by the name of the store, its id, and the week.
pub open spec fn by_store_and_week() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: true,
        },
        SortKey {
            expression: Expression::Column(1),
            is_descending: false,
            has_nulls_first: true,
        },
        SortKey {
            expression: Expression::Column(2),
            is_descending: false,
            has_nulls_first: true,
        },
    ]
}

/// The same order for the rows before the ratios are calculated, where the name of the store,
/// its id and the week are in other columns.
pub open spec fn by_store_and_week_of_sums() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(16),
            is_descending: false,
            has_nulls_first: true,
        },
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: true,
        },
        SortKey {
            expression: Expression::Column(8),
            is_descending: false,
            has_nulls_first: true,
        },
    ]
}

/// The answers of the plan, given the sums of the weeks: for each store and week of the first
/// months whose week a year later has sums as well, how much the sums of the first are of the
/// sums of the second, in the order of the stores and weeks, and only as many as the query asks
/// for.
pub open spec fn growth_of_sums(sums: Rows, tables: Seq<Rows>, constants: Row) -> Answers {
    project_in_order(
        limit(
            sort(
                project(
                    sums_of_same_store(
                        later_sums(sums, tables, constants),
                        first_sums(sums, tables, constants),
                        project(tables[5], store_key_name_and_id()),
                    ),
                    store_and_growth(),
                ),
                by_store_and_week(),
            ),
            constants[12],
            constants[13],
        ),
        first_ten_columns(),
    )
}

} // verus!
