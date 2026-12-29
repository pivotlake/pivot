//! The end of the plan. Its input is the sums by county, quarter and year of each kind of sale.
//! Three quarters of one year are read of each, the six lists are joined on the county, and the
//! counties are kept whose sales on the web grew more than those in stores from each quarter to
//! the next. Four ratios are returned for each.
//!
//! A row of sums is the county, the quarter, the year and the sum.

use super::conditions::{equals, exceeds, exceeds_value, is_true};
use super::county_groups::in_quarter;
use super::county_joins::{join_on_county_and_read, starts_with_county};
use super::growth_values::{grows_more_is, passes_one_condition, quotient_is};
use super::keyed_rows::{optional_rows, project_optional_rows, same_optional_rows};
use sql_semantics::sql::expression::{CompareType, Expression, compare};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, cast};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The county, the year and the sum of a row of sums.
pub open spec fn county_year_and_sum() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// The county and the sum of a row of sums.
pub open spec fn county_and_sum() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(3)]
}

/// `left.ca_county = right.ca_county`, where the left row has `column` values.
pub open spec fn has_same_county(column: int) -> Expression {
    equals(Expression::Column(0), Expression::Column(column))
}

/// One sum times `factor`, divided by another, both as floats.
pub open spec fn quotient(later_column: int, factor: Value, first_column: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast {
                input: Box::new(
                    Expression::Arithmetic {
                        left: Box::new(Expression::Column(later_column)),
                        operator: ArithmeticOperator::Multiply,
                        right: Box::new(Expression::Constant(factor)),
                        result: NumberType::Decimal { precision: 38, scale: 6 },
                    },
                ),
                target: NumberType::Double,
            },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(first_column)),
                target: NumberType::Double,
            },
        ),
        result: NumberType::Double,
    }
}

/// `CASE WHEN first > floor THEN (later * factor) / first ELSE NULL END`
pub open spec fn growth(first_column: int, later_column: int, floor: Value, factor: Value) -> Expression {
    Expression::Case {
        conditions: seq![
            exceeds(Expression::Column(first_column), Expression::Constant(floor)),
        ],
        results: seq![quotient(later_column, factor, first_column)],
        otherwise: Box::new(Expression::Constant(Value::Null)),
    }
}

/// Whether the sales on the web grew more than those in stores, from one quarter to a later one.
/// Each kind of sale has the columns of its two sums, and the constants of its growth.
pub open spec fn grows_more(
    web_first: int,
    web_later: int,
    web_floor: Value,
    web_factor: Value,
    store_first: int,
    store_later: int,
    store_floor: Value,
    store_factor: Value,
) -> Expression {
    Expression::Compare {
        left: Box::new(growth(web_first, web_later, web_floor, web_factor)),
        compare_type: CompareType::Greater,
        right: Box::new(growth(store_first, store_later, store_floor, store_factor)),
    }
}

/// The county, the year and the four ratios, of a row with the county, the year, and the sums
/// in stores of the first two quarters, on the web of the first two, in stores of the third and
/// on the web of the third.
pub open spec fn ratio_columns(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        quotient(5, constants[21], 4),
        quotient(3, constants[22], 2),
        quotient(7, constants[23], 5),
        quotient(6, constants[24], 3),
    ]
}

/// The rows that the plan sorts, given the sums of the sales in stores and of those on the web.
pub open spec fn growing_counties(store_sums: Rows, web_sums: Rows, constants: Row) -> Rows {
    let year = constants[0];
    let first_store = project(
        filter(store_sums, in_quarter(year, constants[7])),
        county_year_and_sum(),
    );
    let second_store = project(filter(store_sums, in_quarter(year, constants[8])), county_and_sum());
    let first_web = project(filter(web_sums, in_quarter(year, constants[9])), county_and_sum());
    let second_web = project(filter(web_sums, in_quarter(year, constants[10])), county_and_sum());
    let third_store = project(filter(store_sums, in_quarter(year, constants[15])), county_and_sum());
    let third_web = project(filter(web_sums, in_quarter(year, constants[16])), county_and_sum());
    let two_sums = project(
        filter(product(first_store, second_store), seq![has_same_county(3)]),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(4),
        ],
    );
    let three_sums = project(
        filter(product(two_sums, first_web), seq![has_same_county(4)]),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(5),
        ],
    );
    let four_sums = project(
        filter(
            product(three_sums, second_web),
            seq![
                has_same_county(5),
                grows_more(
                    4,
                    6,
                    constants[11],
                    constants[12],
                    2,
                    3,
                    constants[13],
                    constants[14],
                ),
            ],
        ),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(6),
        ],
    );
    let five_sums = project(
        filter(product(four_sums, third_store), seq![has_same_county(6)]),
        seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(7),
        ],
    );
    let six_sums = project(
        filter(
            product(five_sums, third_web),
            seq![
                has_same_county(7),
                grows_more(
                    5,
                    8,
                    constants[17],
                    constants[18],
                    3,
                    6,
                    constants[19],
                    constants[20],
                ),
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
            Expression::Column(8),
        ],
    );
    project(six_sums, ratio_columns(constants))
}

/// The sum of one kind of sale in one quarter, which is only there if there are sales.
pub struct QuarterTotal {
    pub has_sales: bool,
    pub total: Value,
}

/// What a county has in all: the sums of three quarters in stores, and of three on the web.
pub struct CountyTotals {
    pub store: Seq<QuarterTotal>,
    pub web: Seq<QuarterTotal>,
}

/// The sum of one kind of sale (0 in stores, 1 on the web) in one of the three quarters.
pub open spec fn quarter_total(totals: CountyTotals, kind: int, quarter: int) -> QuarterTotal {
    if kind == 0 {
        totals.store[quarter]
    } else {
        totals.web[quarter]
    }
}

/// The rows of sums of one kind of sale in one quarter, if the counties are `names` and each
/// has `totals`.
pub open spec fn sums_of_quarter(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    kind: int,
    quarter: int,
    year: Value,
    quarter_value: Value,
) -> Rows {
    optional_rows(
        names.len(),
        |county: int| quarter_total(totals(county), kind, quarter).has_sales,
        |county: int|
            seq![
                names[county],
                quarter_value,
                year,
                quarter_total(totals(county), kind, quarter).total,
            ],
    )
}

/// A sum times `factor`, as the plan calculates it.
pub open spec fn scaled_total(later: Value, factor: Value) -> Value {
    calculate(
        later,
        ArithmeticOperator::Multiply,
        factor,
        NumberType::Decimal { precision: 38, scale: 6 },
    )
}

/// The later sum times `factor`, divided by the first sum, both as floats.
pub open spec fn quotient_of(later: Value, factor: Value, first: Value) -> Value {
    calculate(
        cast(scaled_total(later, factor), NumberType::Double),
        ArithmeticOperator::Divide,
        cast(first, NumberType::Double),
        NumberType::Double,
    )
}

/// How much the sum grew from the first quarter, or NULL if the first sum is not above `floor`.
pub open spec fn growth_of(later: Value, first: Value, floor: Value, factor: Value) -> Value {
    if exceeds_value(first, floor) {
        quotient_of(later, factor, first)
    } else {
        Value::Null
    }
}

/// Whether the plan returns a county with this name and these sums.
pub open spec fn is_growing(county: Value, totals: CountyTotals, constants: Row) -> bool {
    let (store, web) = (totals.store, totals.web);
    &&& county is Text
    &&& store[0].has_sales && store[1].has_sales && store[2].has_sales
    &&& web[0].has_sales && web[1].has_sales && web[2].has_sales
    &&& is_true(
        compare(
            growth_of(web[1].total, web[0].total, constants[11], constants[12]),
            CompareType::Greater,
            growth_of(store[1].total, store[0].total, constants[13], constants[14]),
        ),
    )
    &&& is_true(
        compare(
            growth_of(web[2].total, web[1].total, constants[17], constants[18]),
            CompareType::Greater,
            growth_of(store[2].total, store[1].total, constants[19], constants[20]),
        ),
    )
}

/// The row that the plan returns for a county with this name and these sums.
pub open spec fn ratios_of(county: Value, totals: CountyTotals, constants: Row) -> Row {
    let (store, web) = (totals.store, totals.web);
    seq![
        county,
        constants[0],
        quotient_of(web[1].total, constants[21], web[0].total),
        quotient_of(store[1].total, constants[22], store[0].total),
        quotient_of(web[2].total, constants[23], web[1].total),
        quotient_of(store[2].total, constants[24], store[1].total),
    ]
}

/// Whether each county has another name, which is a text or NULL.
pub open spec fn are_county_names(names: Seq<Value>) -> bool {
    &&& forall|county: int|
        0 <= county < names.len() ==> (#[trigger] names[county]) == Value::Null
            || names[county] is Text
    &&& forall|county: int, other: int|
        0 <= county < other < names.len() ==> #[trigger] names[county] != #[trigger] names[other]
}

/// Whether the six lists of sums that the plan reads are those of counties with `names` and
/// `totals`.
pub open spec fn are_sums_of_counties(
    store_sums: Rows,
    web_sums: Rows,
    constants: Row,
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
) -> bool {
    let year = constants[0];
    &&& filter(store_sums, in_quarter(year, constants[7])) == sums_of_quarter(
        names,
        totals,
        0,
        0,
        year,
        constants[7],
    )
    &&& filter(store_sums, in_quarter(year, constants[8])) == sums_of_quarter(
        names,
        totals,
        0,
        1,
        year,
        constants[8],
    )
    &&& filter(store_sums, in_quarter(year, constants[15])) == sums_of_quarter(
        names,
        totals,
        0,
        2,
        year,
        constants[15],
    )
    &&& filter(web_sums, in_quarter(year, constants[9])) == sums_of_quarter(
        names,
        totals,
        1,
        0,
        year,
        constants[9],
    )
    &&& filter(web_sums, in_quarter(year, constants[10])) == sums_of_quarter(
        names,
        totals,
        1,
        1,
        year,
        constants[10],
    )
    &&& filter(web_sums, in_quarter(year, constants[16])) == sums_of_quarter(
        names,
        totals,
        1,
        2,
        year,
        constants[16],
    )
}

/// Whether each county has a sum of one kind of sale (0 in stores, 1 on the web) in one of the
/// three quarters.
pub open spec fn has_sales_in(totals: spec_fn(int) -> CountyTotals, kind: int, quarter: int) -> spec_fn(
    int,
) -> bool {
    |county: int| quarter_total(totals(county), kind, quarter).has_sales
}

/// The name of each county and its sum of one kind of sale in one of the three quarters.
pub open spec fn name_and_sum_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    kind: int,
    quarter: int,
) -> spec_fn(int) -> Row {
    |county: int| seq![names[county], quarter_total(totals(county), kind, quarter).total]
}

/// The name of each county, the year and its sum of one kind of sale in one of the three
/// quarters.
pub open spec fn name_year_and_sum_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    kind: int,
    quarter: int,
    year: Value,
) -> spec_fn(int) -> Row {
    |county: int| seq![names[county], year, quarter_total(totals(county), kind, quarter).total]
}

/// The columns of the first join that the plan keeps: all but the county of the right row.
pub open spec fn two_sum_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(4),
    ]
}

/// The columns of the second join that the plan keeps: all but the county of the right row.
pub open spec fn three_sum_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(5),
    ]
}

/// The columns of the third join that the plan keeps: all but the county of the right row.
pub open spec fn four_sum_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
    ]
}

/// The columns of the fourth join that the plan keeps: all but the county of the right row.
pub open spec fn five_sum_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(7),
    ]
}

/// The columns of the fifth join that the plan keeps: all but the county of the right row.
pub open spec fn six_sum_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(8),
    ]
}

/// Whether the sales on the web grew more than those in stores from the first quarter to the
/// second, on a row with three sums followed by the row of the second quarter on the web.
pub open spec fn grows_more_to_second_quarter(constants: Row) -> Expression {
    grows_more(4, 6, constants[11], constants[12], 2, 3, constants[13], constants[14])
}

/// Whether the sales on the web grew more than those in stores from the second quarter to the
/// third, on a row with five sums followed by the row of the third quarter on the web.
pub open spec fn grows_more_to_third_quarter(constants: Row) -> Expression {
    grows_more(5, 8, constants[17], constants[18], 3, 6, constants[19], constants[20])
}

/// Whether the sums on the web of a county grew more than those in stores from the first quarter
/// to the second.
pub open spec fn is_growing_to_second_quarter(totals: CountyTotals, constants: Row) -> bool {
    is_true(
        compare(
            growth_of(totals.web[1].total, totals.web[0].total, constants[11], constants[12]),
            CompareType::Greater,
            growth_of(totals.store[1].total, totals.store[0].total, constants[13], constants[14]),
        ),
    )
}

/// Whether the sums on the web of a county grew more than those in stores from the second
/// quarter to the third.
pub open spec fn is_growing_to_third_quarter(totals: CountyTotals, constants: Row) -> bool {
    is_true(
        compare(
            growth_of(totals.web[2].total, totals.web[1].total, constants[17], constants[18]),
            CompareType::Greater,
            growth_of(totals.store[2].total, totals.store[1].total, constants[19], constants[20]),
        ),
    )
}

/// Whether each county is in the first join: its name is a text, and it has sums in stores of
/// the first two quarters.
pub open spec fn has_two_sums(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals) -> spec_fn(
    int,
) -> bool {
    |county: int|
        names[county] is Text && totals(county).store[0].has_sales && totals(
            county,
        ).store[1].has_sales
}

/// The name of each county, the year and its sums in stores of the first two quarters.
pub open spec fn two_sums_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    year: Value,
) -> spec_fn(int) -> Row {
    |county: int|
        seq![names[county], year, totals(county).store[0].total, totals(county).store[1].total]
}

/// Whether each county is in the second join: it is in the first, and has a sum on the web of
/// the first quarter.
pub open spec fn has_three_sums(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals) -> spec_fn(
    int,
) -> bool {
    |county: int| has_two_sums(names, totals)(county) && totals(county).web[0].has_sales
}

/// The same as for two sums, and the sum on the web of the first quarter.
pub open spec fn three_sums_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    year: Value,
) -> spec_fn(int) -> Row {
    |county: int|
        seq![
            names[county],
            year,
            totals(county).store[0].total,
            totals(county).store[1].total,
            totals(county).web[0].total,
        ]
}

/// Whether each county is in the third join: it is in the second, has a sum on the web of the
/// second quarter, and grows from the first quarter to the second.
pub open spec fn has_four_sums(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    constants: Row,
) -> spec_fn(int) -> bool {
    |county: int|
        has_three_sums(names, totals)(county) && totals(county).web[1].has_sales
            && is_growing_to_second_quarter(totals(county), constants)
}

/// The same as for three sums, and the sum on the web of the second quarter.
pub open spec fn four_sums_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    year: Value,
) -> spec_fn(int) -> Row {
    |county: int|
        seq![
            names[county],
            year,
            totals(county).store[0].total,
            totals(county).store[1].total,
            totals(county).web[0].total,
            totals(county).web[1].total,
        ]
}

/// Whether each county is in the fourth join: it is in the third, and has a sum in stores of the
/// third quarter.
pub open spec fn has_five_sums(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    constants: Row,
) -> spec_fn(int) -> bool {
    |county: int|
        has_four_sums(names, totals, constants)(county) && totals(county).store[2].has_sales
}

/// The same as for four sums, and the sum in stores of the third quarter.
pub open spec fn five_sums_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    year: Value,
) -> spec_fn(int) -> Row {
    |county: int|
        seq![
            names[county],
            year,
            totals(county).store[0].total,
            totals(county).store[1].total,
            totals(county).web[0].total,
            totals(county).web[1].total,
            totals(county).store[2].total,
        ]
}

/// Whether each county is in the fifth join: it is in the fourth, has a sum on the web of the
/// third quarter, and grows from the second quarter to the third.
pub open spec fn has_six_sums(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    constants: Row,
) -> spec_fn(int) -> bool {
    |county: int|
        has_five_sums(names, totals, constants)(county) && totals(county).web[2].has_sales
            && is_growing_to_third_quarter(totals(county), constants)
}

/// The same as for five sums, and the sum on the web of the third quarter.
pub open spec fn six_sums_of(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    year: Value,
) -> spec_fn(int) -> Row {
    |county: int|
        seq![
            names[county],
            year,
            totals(county).store[0].total,
            totals(county).store[1].total,
            totals(county).web[0].total,
            totals(county).web[1].total,
            totals(county).store[2].total,
            totals(county).web[2].total,
        ]
}

/// The row that the plan returns for each county.
pub open spec fn ratios_of_county(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    constants: Row,
) -> spec_fn(int) -> Row {
    |county: int| ratios_of(names[county], totals(county), constants)
}

/// The county and the sum that the plan reads of the sums of one quarter.
proof fn sums_of_quarter_are_read(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    kind: int,
    quarter: int,
    year: Value,
    quarter_value: Value,
)
    ensures
        project(
            sums_of_quarter(names, totals, kind, quarter, year, quarter_value),
            county_and_sum(),
        ) == optional_rows(
            names.len(),
            has_sales_in(totals, kind, quarter),
            name_and_sum_of(names, totals, kind, quarter),
        ),
{
    let count = names.len();
    let is_present = |county: int| quarter_total(totals(county), kind, quarter).has_sales;
    let row_of = |county: int|
        seq![
            names[county],
            quarter_value,
            year,
            quarter_total(totals(county), kind, quarter).total,
        ];
    let read_of = name_and_sum_of(names, totals, kind, quarter);
    assert(sums_of_quarter(names, totals, kind, quarter, year, quarter_value) == optional_rows(
        count,
        is_present,
        row_of,
    ));
    assert forall|county: int| 0 <= county < count && #[trigger] is_present(county) implies read_of(
        county,
    ) == evaluate_each(county_and_sum(), row_of(county)) by {
        let row = row_of(county);
        assert(row.len() == 4);
        assert(evaluate_each(county_and_sum(), row) =~= seq![row[0], row[3]]);
        assert(read_of(county) =~= seq![row[0], row[3]]);
    }
    project_optional_rows(count, is_present, row_of, county_and_sum(), read_of);
    same_optional_rows(count, is_present, read_of, has_sales_in(totals, kind, quarter), read_of);
}

/// The county, the year and the sum that the plan reads of the sums of one quarter.
proof fn sums_of_quarter_are_read_with_year(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    kind: int,
    quarter: int,
    year: Value,
    quarter_value: Value,
)
    ensures
        project(
            sums_of_quarter(names, totals, kind, quarter, year, quarter_value),
            county_year_and_sum(),
        ) == optional_rows(
            names.len(),
            has_sales_in(totals, kind, quarter),
            name_year_and_sum_of(names, totals, kind, quarter, year),
        ),
{
    let count = names.len();
    let is_present = |county: int| quarter_total(totals(county), kind, quarter).has_sales;
    let row_of = |county: int|
        seq![
            names[county],
            quarter_value,
            year,
            quarter_total(totals(county), kind, quarter).total,
        ];
    let read_of = name_year_and_sum_of(names, totals, kind, quarter, year);
    assert(sums_of_quarter(names, totals, kind, quarter, year, quarter_value) == optional_rows(
        count,
        is_present,
        row_of,
    ));
    assert forall|county: int| 0 <= county < count && #[trigger] is_present(county) implies read_of(
        county,
    ) == evaluate_each(county_year_and_sum(), row_of(county)) by {
        let row = row_of(county);
        assert(row.len() == 4);
        assert(evaluate_each(county_year_and_sum(), row) =~= seq![row[0], row[2], row[3]]);
        assert(read_of(county) =~= seq![row[0], row[2], row[3]]);
    }
    project_optional_rows(count, is_present, row_of, county_year_and_sum(), read_of);
    same_optional_rows(count, is_present, read_of, has_sales_in(totals, kind, quarter), read_of);
}

/// What the plan keeps of a row of the first join.
proof fn two_sums_are_read(left: Row, right: Row)
    requires
        left.len() == 3,
        right.len() == 2,
    ensures
        evaluate_each(two_sum_columns(), left + right) == seq![left[0], left[1], left[2], right[1]],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[4] == right[1]);
    assert(evaluate_each(two_sum_columns(), pair) =~= seq![left[0], left[1], left[2], right[1]]);
}

/// What the plan keeps of a row of the second join.
proof fn three_sums_are_read(left: Row, right: Row)
    requires
        left.len() == 4,
        right.len() == 2,
    ensures
        evaluate_each(three_sum_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            right[1],
        ],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[5] == right[1]);
    assert(evaluate_each(three_sum_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        right[1],
    ]);
}

/// What the plan keeps of a row of the third join.
proof fn four_sums_are_read(left: Row, right: Row)
    requires
        left.len() == 5,
        right.len() == 2,
    ensures
        evaluate_each(four_sum_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            right[1],
        ],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[4] == left[4] && pair[6] == right[1]);
    assert(evaluate_each(four_sum_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        right[1],
    ]);
}

/// What the plan keeps of a row of the fourth join.
proof fn five_sums_are_read(left: Row, right: Row)
    requires
        left.len() == 6,
        right.len() == 2,
    ensures
        evaluate_each(five_sum_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            left[5],
            right[1],
        ],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[4] == left[4] && pair[5] == left[5] && pair[7] == right[1]);
    assert(evaluate_each(five_sum_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        left[5],
        right[1],
    ]);
}

/// What the plan keeps of a row of the fifth join.
proof fn six_sums_are_read(left: Row, right: Row)
    requires
        left.len() == 7,
        right.len() == 2,
    ensures
        evaluate_each(six_sum_columns(), left + right) == seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            left[5],
            left[6],
            right[1],
        ],
{
    let pair = left + right;
    assert(pair[0] == left[0] && pair[1] == left[1] && pair[2] == left[2] && pair[3] == left[3]
        && pair[4] == left[4] && pair[5] == left[5] && pair[6] == left[6] && pair[8] == right[1]);
    assert(evaluate_each(six_sum_columns(), pair) =~= seq![
        left[0],
        left[1],
        left[2],
        left[3],
        left[4],
        left[5],
        left[6],
        right[1],
    ]);
}

/// The four ratios that the plan calculates of a row with all six sums.
proof fn ratios_are_read(row: Row, constants: Row)
    requires
        row.len() == 8,
    ensures
        evaluate_each(ratio_columns(constants), row) == seq![
            row[0],
            row[1],
            quotient_of(row[5], constants[21], row[4]),
            quotient_of(row[3], constants[22], row[2]),
            quotient_of(row[7], constants[23], row[5]),
            quotient_of(row[6], constants[24], row[3]),
        ],
{
    let columns = ratio_columns(constants);
    quotient_is(row, 5, constants[21], 4);
    quotient_is(row, 3, constants[22], 2);
    quotient_is(row, 7, constants[23], 5);
    quotient_is(row, 6, constants[24], 3);
    assert(columns[2] == quotient(5, constants[21], 4));
    assert(columns[3] == quotient(3, constants[22], 2));
    assert(columns[4] == quotient(7, constants[23], 5));
    assert(columns[5] == quotient(6, constants[24], 3));
    assert(evaluate_each(columns, row) =~= seq![
        row[0],
        row[1],
        quotient_of(row[5], constants[21], row[4]),
        quotient_of(row[3], constants[22], row[2]),
        quotient_of(row[7], constants[23], row[5]),
        quotient_of(row[6], constants[24], row[3]),
    ]);
}

/// The other condition of the third join, on the two rows of a county, is whether the county
/// grows from the first quarter to the second.
proof fn second_quarter_growth_is_checked(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    constants: Row,
    county: int,
)
    ensures
        passes_all(
            seq![grows_more_to_second_quarter(constants)],
            three_sums_of(names, totals, constants[0])(county) + name_and_sum_of(names, totals, 1, 1)(
                county,
            ),
        ) == is_growing_to_second_quarter(totals(county), constants),
{
    let left = three_sums_of(names, totals, constants[0])(county);
    let right = name_and_sum_of(names, totals, 1, 1)(county);
    let row = left + right;
    grows_more_is(row, 4, 6, constants[11], constants[12], 2, 3, constants[13], constants[14]);
    passes_one_condition(grows_more_to_second_quarter(constants), row);
    assert(left.len() == 5 && right.len() == 2);
    assert(row[2] == left[2] && row[3] == left[3] && row[4] == left[4] && row[6] == right[1]);
}

/// The other condition of the fifth join, on the two rows of a county, is whether the county
/// grows from the second quarter to the third.
proof fn third_quarter_growth_is_checked(
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    constants: Row,
    county: int,
)
    ensures
        passes_all(
            seq![grows_more_to_third_quarter(constants)],
            five_sums_of(names, totals, constants[0])(county) + name_and_sum_of(names, totals, 1, 2)(
                county,
            ),
        ) == is_growing_to_third_quarter(totals(county), constants),
{
    let left = five_sums_of(names, totals, constants[0])(county);
    let right = name_and_sum_of(names, totals, 1, 2)(county);
    let row = left + right;
    grows_more_is(row, 5, 8, constants[17], constants[18], 3, 6, constants[19], constants[20]);
    passes_one_condition(grows_more_to_third_quarter(constants), row);
    assert(left.len() == 7 && right.len() == 2);
    assert(row[3] == left[3] && row[5] == left[5] && row[6] == left[6] && row[8] == right[1]);
}

/// The first join: the counties with a sum in stores of each of the first two quarters.
proof fn two_sums_by_key(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals, year: Value)
    requires
        are_county_names(names),
    ensures
        project(
            filter(
                product(
                    optional_rows(
                        names.len(),
                        has_sales_in(totals, 0, 0),
                        name_year_and_sum_of(names, totals, 0, 0, year),
                    ),
                    optional_rows(
                        names.len(),
                        has_sales_in(totals, 0, 1),
                        name_and_sum_of(names, totals, 0, 1),
                    ),
                ),
                seq![has_same_county(3)],
            ),
            two_sum_columns(),
        ) == optional_rows(
            names.len(),
            has_two_sums(names, totals),
            two_sums_of(names, totals, year),
        ),
{
    let count = names.len();
    let (left_has, left_of) = (
        has_sales_in(totals, 0, 0),
        name_year_and_sum_of(names, totals, 0, 0, year),
    );
    let (right_has, right_of) = (
        has_sales_in(totals, 0, 1),
        name_and_sum_of(names, totals, 0, 1),
    );
    let joined_has = has_two_sums(names, totals);
    let read_of = two_sums_of(names, totals, year);
    let others = Seq::<Expression>::empty();
    assert forall|county: int| 0 <= county < count && #[trigger] left_has(county) implies left_of(
        county,
    ).len() == 3 && starts_with_county(left_of(county), names, county) by {}
    assert forall|county: int|
        0 <= county < count && #[trigger] right_has(county) implies starts_with_county(
        right_of(county),
        names,
        county,
    ) by {}
    assert forall|county: int| 0 <= county < count implies #[trigger] joined_has(county) == (left_has(
        county,
    ) && right_has(county) && names[county] is Text && passes_all(
        others,
        left_of(county) + right_of(county),
    )) by {}
    assert forall|county: int| 0 <= county < count && #[trigger] joined_has(county) implies read_of(
        county,
    ) == evaluate_each(two_sum_columns(), left_of(county) + right_of(county)) by {
        let (left, right) = (left_of(county), right_of(county));
        two_sums_are_read(left, right);
        assert(read_of(county) =~= seq![left[0], left[1], left[2], right[1]]);
    }
    join_on_county_and_read(
        names,
        left_has,
        left_of,
        right_has,
        right_of,
        3,
        others,
        joined_has,
        two_sum_columns(),
        read_of,
    );
    assert(seq![has_same_county(3)] + others =~= seq![has_same_county(3)]);
}

/// The second join: the counties that also have a sum on the web of the first quarter.
proof fn three_sums_by_key(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals, year: Value)
    requires
        are_county_names(names),
    ensures
        project(
            filter(
                product(
                    optional_rows(
                        names.len(),
                        has_two_sums(names, totals),
                        two_sums_of(names, totals, year),
                    ),
                    optional_rows(
                        names.len(),
                        has_sales_in(totals, 1, 0),
                        name_and_sum_of(names, totals, 1, 0),
                    ),
                ),
                seq![has_same_county(4)],
            ),
            three_sum_columns(),
        ) == optional_rows(
            names.len(),
            has_three_sums(names, totals),
            three_sums_of(names, totals, year),
        ),
{
    let count = names.len();
    let (left_has, left_of) = (has_two_sums(names, totals), two_sums_of(names, totals, year));
    let (right_has, right_of) = (
        has_sales_in(totals, 1, 0),
        name_and_sum_of(names, totals, 1, 0),
    );
    let joined_has = has_three_sums(names, totals);
    let read_of = three_sums_of(names, totals, year);
    let others = Seq::<Expression>::empty();
    assert forall|county: int| 0 <= county < count && #[trigger] left_has(county) implies left_of(
        county,
    ).len() == 4 && starts_with_county(left_of(county), names, county) by {}
    assert forall|county: int|
        0 <= county < count && #[trigger] right_has(county) implies starts_with_county(
        right_of(county),
        names,
        county,
    ) by {}
    assert forall|county: int| 0 <= county < count implies #[trigger] joined_has(county) == (left_has(
        county,
    ) && right_has(county) && names[county] is Text && passes_all(
        others,
        left_of(county) + right_of(county),
    )) by {}
    assert forall|county: int| 0 <= county < count && #[trigger] joined_has(county) implies read_of(
        county,
    ) == evaluate_each(three_sum_columns(), left_of(county) + right_of(county)) by {
        let (left, right) = (left_of(county), right_of(county));
        three_sums_are_read(left, right);
        assert(read_of(county) =~= seq![left[0], left[1], left[2], left[3], right[1]]);
    }
    join_on_county_and_read(
        names,
        left_has,
        left_of,
        right_has,
        right_of,
        4,
        others,
        joined_has,
        three_sum_columns(),
        read_of,
    );
    assert(seq![has_same_county(4)] + others =~= seq![has_same_county(4)]);
}

/// The third join: the counties that also have a sum on the web of the second quarter, and grow
/// from the first quarter to the second.
proof fn four_sums_by_key(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals, constants: Row)
    requires
        are_county_names(names),
    ensures
        project(
            filter(
                product(
                    optional_rows(
                        names.len(),
                        has_three_sums(names, totals),
                        three_sums_of(names, totals, constants[0]),
                    ),
                    optional_rows(
                        names.len(),
                        has_sales_in(totals, 1, 1),
                        name_and_sum_of(names, totals, 1, 1),
                    ),
                ),
                seq![has_same_county(5), grows_more_to_second_quarter(constants)],
            ),
            four_sum_columns(),
        ) == optional_rows(
            names.len(),
            has_four_sums(names, totals, constants),
            four_sums_of(names, totals, constants[0]),
        ),
{
    let count = names.len();
    let year = constants[0];
    let (left_has, left_of) = (has_three_sums(names, totals), three_sums_of(names, totals, year));
    let (right_has, right_of) = (
        has_sales_in(totals, 1, 1),
        name_and_sum_of(names, totals, 1, 1),
    );
    let joined_has = has_four_sums(names, totals, constants);
    let read_of = four_sums_of(names, totals, year);
    let others = seq![grows_more_to_second_quarter(constants)];
    assert forall|county: int| 0 <= county < count && #[trigger] left_has(county) implies left_of(
        county,
    ).len() == 5 && starts_with_county(left_of(county), names, county) by {}
    assert forall|county: int|
        0 <= county < count && #[trigger] right_has(county) implies starts_with_county(
        right_of(county),
        names,
        county,
    ) by {}
    assert forall|county: int| 0 <= county < count implies #[trigger] joined_has(county) == (left_has(
        county,
    ) && right_has(county) && names[county] is Text && passes_all(
        others,
        left_of(county) + right_of(county),
    )) by {
        second_quarter_growth_is_checked(names, totals, constants, county);
    }
    assert forall|county: int| 0 <= county < count && #[trigger] joined_has(county) implies read_of(
        county,
    ) == evaluate_each(four_sum_columns(), left_of(county) + right_of(county)) by {
        let (left, right) = (left_of(county), right_of(county));
        four_sums_are_read(left, right);
        assert(read_of(county) =~= seq![left[0], left[1], left[2], left[3], left[4], right[1]]);
    }
    join_on_county_and_read(
        names,
        left_has,
        left_of,
        right_has,
        right_of,
        5,
        others,
        joined_has,
        four_sum_columns(),
        read_of,
    );
    assert(seq![has_same_county(5)] + others =~= seq![
        has_same_county(5),
        grows_more_to_second_quarter(constants),
    ]);
}

/// The fourth join: the counties that also have a sum in stores of the third quarter.
proof fn five_sums_by_key(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals, constants: Row)
    requires
        are_county_names(names),
    ensures
        project(
            filter(
                product(
                    optional_rows(
                        names.len(),
                        has_four_sums(names, totals, constants),
                        four_sums_of(names, totals, constants[0]),
                    ),
                    optional_rows(
                        names.len(),
                        has_sales_in(totals, 0, 2),
                        name_and_sum_of(names, totals, 0, 2),
                    ),
                ),
                seq![has_same_county(6)],
            ),
            five_sum_columns(),
        ) == optional_rows(
            names.len(),
            has_five_sums(names, totals, constants),
            five_sums_of(names, totals, constants[0]),
        ),
{
    let count = names.len();
    let year = constants[0];
    let (left_has, left_of) = (
        has_four_sums(names, totals, constants),
        four_sums_of(names, totals, year),
    );
    let (right_has, right_of) = (
        has_sales_in(totals, 0, 2),
        name_and_sum_of(names, totals, 0, 2),
    );
    let joined_has = has_five_sums(names, totals, constants);
    let read_of = five_sums_of(names, totals, year);
    let others = Seq::<Expression>::empty();
    assert forall|county: int| 0 <= county < count && #[trigger] left_has(county) implies left_of(
        county,
    ).len() == 6 && starts_with_county(left_of(county), names, county) by {}
    assert forall|county: int|
        0 <= county < count && #[trigger] right_has(county) implies starts_with_county(
        right_of(county),
        names,
        county,
    ) by {}
    assert forall|county: int| 0 <= county < count implies #[trigger] joined_has(county) == (left_has(
        county,
    ) && right_has(county) && names[county] is Text && passes_all(
        others,
        left_of(county) + right_of(county),
    )) by {}
    assert forall|county: int| 0 <= county < count && #[trigger] joined_has(county) implies read_of(
        county,
    ) == evaluate_each(five_sum_columns(), left_of(county) + right_of(county)) by {
        let (left, right) = (left_of(county), right_of(county));
        five_sums_are_read(left, right);
        assert(read_of(county) =~= seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            left[5],
            right[1],
        ]);
    }
    join_on_county_and_read(
        names,
        left_has,
        left_of,
        right_has,
        right_of,
        6,
        others,
        joined_has,
        five_sum_columns(),
        read_of,
    );
    assert(seq![has_same_county(6)] + others =~= seq![has_same_county(6)]);
}

/// The fifth join: the counties that also have a sum on the web of the third quarter, and grow
/// from the second quarter to the third.
proof fn six_sums_by_key(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals, constants: Row)
    requires
        are_county_names(names),
    ensures
        project(
            filter(
                product(
                    optional_rows(
                        names.len(),
                        has_five_sums(names, totals, constants),
                        five_sums_of(names, totals, constants[0]),
                    ),
                    optional_rows(
                        names.len(),
                        has_sales_in(totals, 1, 2),
                        name_and_sum_of(names, totals, 1, 2),
                    ),
                ),
                seq![has_same_county(7), grows_more_to_third_quarter(constants)],
            ),
            six_sum_columns(),
        ) == optional_rows(
            names.len(),
            has_six_sums(names, totals, constants),
            six_sums_of(names, totals, constants[0]),
        ),
{
    let count = names.len();
    let year = constants[0];
    let (left_has, left_of) = (
        has_five_sums(names, totals, constants),
        five_sums_of(names, totals, year),
    );
    let (right_has, right_of) = (
        has_sales_in(totals, 1, 2),
        name_and_sum_of(names, totals, 1, 2),
    );
    let joined_has = has_six_sums(names, totals, constants);
    let read_of = six_sums_of(names, totals, year);
    let others = seq![grows_more_to_third_quarter(constants)];
    assert forall|county: int| 0 <= county < count && #[trigger] left_has(county) implies left_of(
        county,
    ).len() == 7 && starts_with_county(left_of(county), names, county) by {}
    assert forall|county: int|
        0 <= county < count && #[trigger] right_has(county) implies starts_with_county(
        right_of(county),
        names,
        county,
    ) by {}
    assert forall|county: int| 0 <= county < count implies #[trigger] joined_has(county) == (left_has(
        county,
    ) && right_has(county) && names[county] is Text && passes_all(
        others,
        left_of(county) + right_of(county),
    )) by {
        third_quarter_growth_is_checked(names, totals, constants, county);
    }
    assert forall|county: int| 0 <= county < count && #[trigger] joined_has(county) implies read_of(
        county,
    ) == evaluate_each(six_sum_columns(), left_of(county) + right_of(county)) by {
        let (left, right) = (left_of(county), right_of(county));
        six_sums_are_read(left, right);
        assert(read_of(county) =~= seq![
            left[0],
            left[1],
            left[2],
            left[3],
            left[4],
            left[5],
            left[6],
            right[1],
        ]);
    }
    join_on_county_and_read(
        names,
        left_has,
        left_of,
        right_has,
        right_of,
        7,
        others,
        joined_has,
        six_sum_columns(),
        read_of,
    );
    assert(seq![has_same_county(7)] + others =~= seq![
        has_same_county(7),
        grows_more_to_third_quarter(constants),
    ]);
}

/// The last step: the four ratios of each county that is in the fifth join.
proof fn ratios_by_key(names: Seq<Value>, totals: spec_fn(int) -> CountyTotals, constants: Row)
    ensures
        project(
            optional_rows(
                names.len(),
                has_six_sums(names, totals, constants),
                six_sums_of(names, totals, constants[0]),
            ),
            ratio_columns(constants),
        ) == optional_rows(
            names.len(),
            has_six_sums(names, totals, constants),
            ratios_of_county(names, totals, constants),
        ),
{
    let count = names.len();
    let is_present = has_six_sums(names, totals, constants);
    let row_of = six_sums_of(names, totals, constants[0]);
    let read_of = ratios_of_county(names, totals, constants);
    assert forall|county: int| 0 <= county < count && #[trigger] is_present(county) implies read_of(
        county,
    ) == evaluate_each(ratio_columns(constants), row_of(county)) by {
        let row = row_of(county);
        ratios_are_read(row, constants);
        assert(read_of(county) =~= seq![
            row[0],
            row[1],
            quotient_of(row[5], constants[21], row[4]),
            quotient_of(row[3], constants[22], row[2]),
            quotient_of(row[7], constants[23], row[5]),
            quotient_of(row[6], constants[24], row[3]),
        ]);
    }
    project_optional_rows(count, is_present, row_of, ratio_columns(constants), read_of);
}

/// The rows that the plan sorts are the ratios of the counties that grow.
pub proof fn growing_counties_by_key(
    store_sums: Rows,
    web_sums: Rows,
    constants: Row,
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
)
    requires
        constants.len() == 25,
        are_county_names(names),
        are_sums_of_counties(store_sums, web_sums, constants, names, totals),
    ensures
        growing_counties(store_sums, web_sums, constants) == optional_rows(
            names.len(),
            |county: int| is_growing(names[county], totals(county), constants),
            |county: int| ratios_of(names[county], totals(county), constants),
        ),
{
    let count = names.len();
    let year = constants[0];
    let is_kept = |county: int| is_growing(names[county], totals(county), constants);
    let ratio_row_of = |county: int| ratios_of(names[county], totals(county), constants);
    let is_present = has_six_sums(names, totals, constants);
    let read_of = ratios_of_county(names, totals, constants);
    sums_of_quarter_are_read_with_year(names, totals, 0, 0, year, constants[7]);
    sums_of_quarter_are_read(names, totals, 0, 1, year, constants[8]);
    sums_of_quarter_are_read(names, totals, 1, 0, year, constants[9]);
    sums_of_quarter_are_read(names, totals, 1, 1, year, constants[10]);
    sums_of_quarter_are_read(names, totals, 0, 2, year, constants[15]);
    sums_of_quarter_are_read(names, totals, 1, 2, year, constants[16]);
    two_sums_by_key(names, totals, year);
    three_sums_by_key(names, totals, year);
    four_sums_by_key(names, totals, constants);
    five_sums_by_key(names, totals, constants);
    six_sums_by_key(names, totals, constants);
    ratios_by_key(names, totals, constants);
    assert forall|county: int| 0 <= county < count implies #[trigger] is_present(county) == is_kept(
        county,
    ) by {}
    same_optional_rows(count, is_present, read_of, is_kept, ratio_row_of);
}

} // verus!
