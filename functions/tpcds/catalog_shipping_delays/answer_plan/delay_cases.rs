//! The five sums of the query. Each adds one of two numbers for every row of a group, and which
//! one depends on the days in the last column of the row.

use super::keyed_rows::{count_passing, no_rows_are_counted, one_more_row_is_counted};
use arrow_array::RecordBatch;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
use sql_semantics::sql::aggregate::{AggregateFunction, evaluate_aggregate, has_values, sum};
use sql_semantics::sql::expression::{
    CompareType, Expression, and, choose_case, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the days of a row are at most `limit`.
pub open spec fn at_most(limit: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(3)),
        compare_type: CompareType::LessEqual,
        right: Box::new(Expression::Constant(limit)),
    }
}

/// Whether the days of a row are more than `limit`.
pub open spec fn above(limit: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(3)),
        compare_type: CompareType::Greater,
        right: Box::new(Expression::Constant(limit)),
    }
}

pub open spec fn between(low: Value, high: Value) -> Expression {
    Expression::And(seq![above(low), at_most(high)])
}

/// `CASE WHEN condition THEN result ELSE otherwise END`
pub open spec fn case_of(condition: Expression, result: Value, otherwise: Value) -> Expression {
    Expression::Case {
        conditions: seq![condition],
        results: seq![Expression::Constant(result)],
        otherwise: Box::new(Expression::Constant(otherwise)),
    }
}

/// The sums of the query, with its constants.
pub open spec fn sums_of_cases(constants: Row) -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::Sum(case_of(at_most(constants[2]), constants[3], constants[4])),
        AggregateFunction::Sum(
            case_of(between(constants[5], constants[6]), constants[7], constants[8]),
        ),
        AggregateFunction::Sum(
            case_of(between(constants[9], constants[10]), constants[11], constants[12]),
        ),
        AggregateFunction::Sum(
            case_of(between(constants[13], constants[14]), constants[15], constants[16]),
        ),
        AggregateFunction::Sum(case_of(above(constants[17]), constants[18], constants[19])),
    ]
}

/// Whether the condition is true for a row.
pub open spec fn is_true(condition: Expression) -> spec_fn(Row) -> bool {
    |row: Row| evaluate(condition, row) == Value::Boolean(true)
}

proof fn a_case_has_one_of_two_values(
    condition: Expression,
    result: Value,
    otherwise: Value,
    row: Row,
)
    ensures
        evaluate(case_of(condition, result, otherwise), row) == if is_true(condition)(row) {
            result
        } else {
            otherwise
        },
{
    reveal_with_fuel(evaluate, 3);
    reveal_with_fuel(evaluate_operands, 3);
    reveal_with_fuel(choose_case, 3);
    let conditions = evaluate_operands(seq![condition], row);
    let results = evaluate_operands(seq![Expression::Constant(result)], row);
    assert(conditions[0] == evaluate(condition, row));
    assert(results[0] == result);
    assert(conditions.drop_first().len() == 0);
}

/// The sum of a case adds its result for each row that passes the condition, and the other
/// number for each other row.
pub proof fn a_sum_of_cases_counts_them(
    group: Rows,
    condition: Expression,
    result: int,
    otherwise: int,
)
    ensures
        ({
            let passing = count_passing(group, is_true(condition));
            sum(case_of(condition, Value::Integer(result), Value::Integer(otherwise)), group)
                == passing * result + (group.len() - passing) * otherwise
        }),
    decreases group.len(),
{
    let case = case_of(condition, Value::Integer(result), Value::Integer(otherwise));
    if group.len() == 0 {
        assert(group =~= Multiset::empty());
        no_rows_are_counted(is_true(condition));
        assert(0 * result + (0 - 0) * otherwise == 0) by (nonlinear_arith);
    } else {
        let row = group.choose();
        let others = group.remove(row);
        assert(group.count(row) > 0);
        assert(others.insert(row) =~= group);
        a_sum_of_cases_counts_them(others, condition, result, otherwise);
        sum_adds_a_row(case, others, row);
        one_more_row_is_counted(others, row, is_true(condition));
        a_case_has_one_of_two_values(
            condition,
            Value::Integer(result),
            Value::Integer(otherwise),
            row,
        );
        let passing = count_passing(others, is_true(condition)) as int;
        let count = others.len() as int;
        assert(group.len() == count + 1);
        assert(sum(case, group) == sum(case, others) + if is_true(condition)(row) {
            result
        } else {
            otherwise
        });
        assert((passing + 1) * result == passing * result + result) by (nonlinear_arith);
        assert((count + 1 - passing) * otherwise == (count - passing) * otherwise + otherwise)
            by (nonlinear_arith);
        if is_true(condition)(row) {
            assert(count_passing(group, is_true(condition)) == passing + 1);
            assert(group.len() - (passing + 1) == count - passing);
            assert(sum(case, group) == (passing + 1) * result + (group.len() - (passing + 1))
                * otherwise);
        } else {
            assert(count_passing(group, is_true(condition)) == passing);
            assert(group.len() - passing == count + 1 - passing);
            assert(sum(case, group) == passing * result + (group.len() - passing) * otherwise);
        }
    }
}

/// The value of such a sum for a group with rows.
pub proof fn a_sum_of_cases_is_an_integer(
    group: Rows,
    condition: Expression,
    result: int,
    otherwise: int,
)
    requires
        group.len() > 0,
    ensures
        ({
            let passing = count_passing(group, is_true(condition));
            evaluate_aggregate(
                AggregateFunction::Sum(
                    case_of(condition, Value::Integer(result), Value::Integer(otherwise)),
                ),
                group,
            ) == Value::Integer(passing * result + (group.len() - passing) * otherwise)
        }),
{
    let case = case_of(condition, Value::Integer(result), Value::Integer(otherwise));
    a_sum_of_cases_counts_them(group, condition, result, otherwise);
    let row = group.choose();
    assert(group.count(row) > 0);
    a_case_has_one_of_two_values(condition, Value::Integer(result), Value::Integer(otherwise), row);
    assert(has_values(case, group));
}

/// The limits of the days and the numbers to add up, from the constants of the query.
#[derive(Clone, Copy)]
pub struct DelayCases {
    /// The limit of the first case, the two of each case in between, and the one of the last.
    pub limits: [i32; 8],
    /// What a sum adds for a row in its case.
    pub results: [i32; 5],
    /// What it adds for another row.
    pub otherwise: [i32; 5],
}

impl DelayCases {
    pub open spec fn limit(self, i: int) -> Value {
        Value::Integer(self.limits[i] as int)
    }

    /// The condition of a sum on the days of a row.
    pub open spec fn condition(self, case: int) -> Expression {
        if case == 0 {
            at_most(self.limit(0))
        } else if case == 1 {
            between(self.limit(1), self.limit(2))
        } else if case == 2 {
            between(self.limit(3), self.limit(4))
        } else if case == 3 {
            between(self.limit(5), self.limit(6))
        } else {
            above(self.limit(7))
        }
    }

    pub open spec fn sums(self) -> Seq<AggregateFunction> {
        Seq::new(
            5,
            |case: int|
                AggregateFunction::Sum(
                    case_of(
                        self.condition(case),
                        Value::Integer(self.results[case] as int),
                        Value::Integer(self.otherwise[case] as int),
                    ),
                ),
        )
    }

    /// Whether these are the numbers in the constants of the query.
    pub open spec fn is_from(self, constants: Row) -> bool {
        &&& constants[2] == self.limit(0)
        &&& constants[5] == self.limit(1)
        &&& constants[6] == self.limit(2)
        &&& constants[9] == self.limit(3)
        &&& constants[10] == self.limit(4)
        &&& constants[13] == self.limit(5)
        &&& constants[14] == self.limit(6)
        &&& constants[17] == self.limit(7)
        &&& constants[3] == Value::Integer(self.results[0] as int)
        &&& constants[7] == Value::Integer(self.results[1] as int)
        &&& constants[11] == Value::Integer(self.results[2] as int)
        &&& constants[15] == Value::Integer(self.results[3] as int)
        &&& constants[18] == Value::Integer(self.results[4] as int)
        &&& constants[4] == Value::Integer(self.otherwise[0] as int)
        &&& constants[8] == Value::Integer(self.otherwise[1] as int)
        &&& constants[12] == Value::Integer(self.otherwise[2] as int)
        &&& constants[16] == Value::Integer(self.otherwise[3] as int)
        &&& constants[19] == Value::Integer(self.otherwise[4] as int)
    }

    pub proof fn sums_are_those_of_the_query(self, constants: Row)
        requires
            self.is_from(constants),
        ensures
            self.sums() == sums_of_cases(constants),
    {
        assert(self.sums() =~= sums_of_cases(constants));
    }

    /// The constants of a query are read as the same numbers each time.
    pub proof fn constants_have_their_cases(self, other: Self, constants: Row)
        requires
            self.is_from(constants),
            other.is_from(constants),
        ensures
            self == other,
    {
        assert(self.limits =~= other.limits);
        assert(self.results =~= other.results);
        assert(self.otherwise =~= other.otherwise);
    }

    /// Whether days are in a case. NULL is in none.
    pub open spec fn passes(self, case: int, days: Value) -> bool {
        match days {
            Value::Integer(days) => {
                if case == 0 {
                    days <= self.limits[0]
                } else if case == 1 {
                    self.limits[1] < days <= self.limits[2]
                } else if case == 2 {
                    self.limits[3] < days <= self.limits[4]
                } else if case == 3 {
                    self.limits[5] < days <= self.limits[6]
                } else {
                    self.limits[7] < days
                }
            },
            _ => false,
        }
    }

    /// The condition of a sum compares the days with its limits.
    pub proof fn conditions_compare_the_days(self, case: int, row: Row)
        requires
            0 <= case < 5,
            row.len() == 4,
            row[3] is Integer || row[3] == Value::Null,
        ensures
            is_true(self.condition(case))(row) == self.passes(case, row[3]),
    {
        reveal_with_fuel(evaluate, 4);
        reveal_with_fuel(evaluate_operands, 4);
        if 1 <= case <= 3 {
            let (low, high) = (self.limit(2 * case - 1), self.limit(2 * case));
            assert(self.condition(case) == between(low, high));
            let values = evaluate_operands(seq![above(low), at_most(high)], row);
            assert(values[0] == compare(row[3], CompareType::Greater, low));
            assert(values[1] == compare(row[3], CompareType::LessEqual, high));
            assert(values.len() == 2);
            assert(evaluate(self.condition(case), row) == and(values));
        }
    }

    /// Reads the numbers from the constants of the query.
    pub fn read(constants: &RecordBatch) -> (cases: Self)
        requires
            constants.rows().len() == 1,
            constants.column_types().len() == 22,
            forall|column: int|
                2 <= column < 20 ==> (#[trigger] constants.column_types()[column]) == Type::Int32
                    && constants.rows()[0][column] != Value::Null,
        ensures
            cases.is_from(constants.rows()[0]),
    {
        let limits = [
            read_number(constants, 2),
            read_number(constants, 5),
            read_number(constants, 6),
            read_number(constants, 9),
            read_number(constants, 10),
            read_number(constants, 13),
            read_number(constants, 14),
            read_number(constants, 17),
        ];
        let results = [
            read_number(constants, 3),
            read_number(constants, 7),
            read_number(constants, 11),
            read_number(constants, 15),
            read_number(constants, 18),
        ];
        let otherwise = [
            read_number(constants, 4),
            read_number(constants, 8),
            read_number(constants, 12),
            read_number(constants, 16),
            read_number(constants, 19),
        ];
        DelayCases { limits, results, otherwise }
    }

    /// Whether the days are in each case.
    #[inline(always)]
    pub fn find_cases(&self, days: Option<i64>) -> (in_cases: [bool; 5])
        ensures
            forall|case: int|
                0 <= case < 5 ==> #[trigger] in_cases[case] == self.passes(
                    case,
                    value_or_null(days),
                ),
    {
        match days {
            Some(days) => [
                days <= self.limits[0] as i64,
                (self.limits[1] as i64) < days && days <= self.limits[2] as i64,
                (self.limits[3] as i64) < days && days <= self.limits[4] as i64,
                (self.limits[5] as i64) < days && days <= self.limits[6] as i64,
                (self.limits[7] as i64) < days,
            ],
            None => [false, false, false, false, false],
        }
    }
}

/// Reads a constant that is a number.
fn read_number(constants: &RecordBatch, column: usize) -> (number: i32)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int32,
        constants.rows()[0][column as int] != Value::Null,
    ensures
        constants.rows()[0][column as int] == Value::Integer(number as int),
{
    constants.read_column::<i32>(column).read(0).unwrap()
}

} // verus!
