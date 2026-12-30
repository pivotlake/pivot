//! The two parts of the plan, as pivot wrote them in the definition of the query: the sums of
//! the sales of each week, and what the plan makes of them.

use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{filter, project, union_all};
use sql_semantics::sql::order::{Answers, SortKey, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// For each week with a sale, the sum of the prices of the sales of each day of the week.
pub open spec fn weekly_sums(tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        aggregate(
            project(
                filter(
                    product(
                        union_all(
                            project(
                                project(
                                    tables[0],
                                    seq![
                                        Expression::Column(0),
                                        Expression::Column(23),
                                    ],
                                ),
                                seq![
                                    Expression::Column(0),
                                    Expression::Column(1),
                                ],
                            ),
                            project(
                                project(
                                    tables[1],
                                    seq![
                                        Expression::Column(0),
                                        Expression::Column(23),
                                    ],
                                ),
                                seq![
                                    Expression::Column(0),
                                    Expression::Column(1),
                                ],
                            ),
                        ),
                        project(
                            tables[2],
                            seq![
                                Expression::Column(0),
                                Expression::Column(4),
                                Expression::Column(14),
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
                    Expression::Column(4),
                ],
            ),
            seq![
                Expression::Column(1),
            ],
            seq![
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[1])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[2])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[3])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[4])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[5])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[6])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
                        ],
                        otherwise: Box::new(Expression::Constant(Value::Null)),
                    },
                    scale: 2,
                },
                AggregateFunction::SumOfDecimals {
                    argument: Expression::Case {
                        conditions: seq![
                            Expression::Compare {
                                left: Box::new(Expression::Column(2)),
                                compare_type: CompareType::Equal,
                                right: Box::new(Expression::Constant(constants[7])),
                            },
                        ],
                        results: seq![
                            Expression::Column(0),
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
        ],
    )
}

/// The week and the year of a date.
pub open spec fn week_and_year() -> Seq<Expression> {
    seq![
        Expression::Column(4),
        Expression::Column(6),
    ]
}

/// The first column of a row.
pub open spec fn first_column() -> Seq<Expression> {
    seq![
        Expression::Column(0),
    ]
}

/// The first eight columns of a row: a week and its seven sums.
pub open spec fn week_and_sums() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

/// The first nine columns of a row.
pub open spec fn first_nine_columns() -> Seq<Expression> {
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
    ]
}

/// Whether the year of a date is the one after the year of the query.
pub open spec fn is_in_year_after(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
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
    ]
}

/// Whether the year of a date is the year of the query.
pub open spec fn is_in_year(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(constants[0])),
        },
    ]
}

/// The week of each date that passes `conditions`.
pub open spec fn weeks_of_dates(dates: Rows, conditions: Seq<Expression>) -> Rows {
    project(filter(project(dates, week_and_year()), conditions), first_column())
}

/// Whether the week of the sums is the week of the date after them.
pub open spec fn is_week_of_date() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(8)),
        },
    ]
}

/// A week, its sums, and the week that is a year earlier.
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
        Expression::Arithmetic {
            left: Box::new(Expression::Column(0)),
            operator: ArithmeticOperator::Subtract,
            right: Box::new(Expression::Constant(constants[9])),
            result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
        },
    ]
}

/// Whether the week a year earlier is the week of the date after it.
pub open spec fn is_week_before_of_date() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(8)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(9)),
        },
    ]
}

/// A week, its sums, and the week of the date.
pub open spec fn sums_and_week_of_date() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
    ]
}

/// A week, its sums, the week of the date, and the week that is a year earlier.
pub open spec fn sums_and_both_weeks(constants: Row) -> Seq<Expression> {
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

/// Whether the sums after the row are the ones of the week a year earlier, and of the week of
/// the date.
pub open spec fn are_sums_of_week_before() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(9)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(10)),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(8)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(10)),
        },
    ]
}

/// The sums of the later week, then the earlier week and its sums.
pub open spec fn sums_of_both_weeks() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
    ]
}

/// The earlier week, and for each day how much its sum is of the sum of the later week.
pub open spec fn week_and_growth() -> Seq<Expression> {
    seq![
        Expression::Column(7),
        Expression::Round {
            input: Box::new(
                Expression::Arithmetic {
                    left: Box::new(
                        Expression::Cast {
                            input: Box::new(Expression::Column(8)),
                            target: NumberType::Double,
                        },
                    ),
                    operator: ArithmeticOperator::Divide,
                    right: Box::new(
                        Expression::Cast {
                            input: Box::new(Expression::Column(0)),
                            target: NumberType::Double,
                        },
                    ),
                    result: NumberType::Double,
                },
            ),
            places: 2,
            result: NumberType::Double,
        },
        Expression::Round {
            input: Box::new(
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
            ),
            places: 2,
            result: NumberType::Double,
        },
        Expression::Round {
            input: Box::new(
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
            ),
            places: 2,
            result: NumberType::Double,
        },
        Expression::Round {
            input: Box::new(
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
            ),
            places: 2,
            result: NumberType::Double,
        },
        Expression::Round {
            input: Box::new(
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
            ),
            places: 2,
            result: NumberType::Double,
        },
        Expression::Round {
            input: Box::new(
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
            ),
            places: 2,
            result: NumberType::Double,
        },
        Expression::Round {
            input: Box::new(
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
            ),
            places: 2,
            result: NumberType::Double,
        },
    ]
}

/// The order of the answer: by week.
pub open spec fn in_order_of_weeks() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: true,
        },
    ]
}

/// The sums of the weeks that have a date in the year after the year of the query, once for
/// each such date, each with the week a year earlier.
pub open spec fn sums_of_year_after(sums: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        project(
            project(
                filter(
                    product(sums, weeks_of_dates(tables[3], is_in_year_after(constants))),
                    is_week_of_date(),
                ),
                first_nine_columns(),
            ),
            week_and_sums(),
        ),
        sums_and_week_before(constants),
    )
}

/// Of those, the ones whose week a year earlier has a date in the year of the query, once for
/// each such date.
pub open spec fn sums_with_week_before(sums: Rows, tables: Seq<Rows>, constants: Row) -> Rows {
    project(
        project(
            filter(
                product(
                    sums_of_year_after(sums, tables, constants),
                    weeks_of_dates(tables[4], is_in_year(constants)),
                ),
                is_week_before_of_date(),
            ),
            sums_and_week_of_date(),
        ),
        sums_and_both_weeks(constants),
    )
}

/// The answers of the plan, given the sums of the weeks: for each week of the year whose week
/// of the next year has sums as well, how much the sums of the first are of the sums of the
/// second, in the order of the weeks.
pub open spec fn growth_of_sums(sums: Rows, tables: Seq<Rows>, constants: Row) -> Answers {
    project_in_order(
        sort(
            project(
                project(
                    filter(
                        product(sums_with_week_before(sums, tables, constants), sums),
                        are_sums_of_week_before(),
                    ),
                    sums_of_both_weeks(),
                ),
                week_and_growth(),
            ),
            in_order_of_weeks(),
        ),
        week_and_sums(),
    )
}

} // verus!
