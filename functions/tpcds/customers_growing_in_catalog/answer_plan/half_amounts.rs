//! What the plan adds up for a sale: its list price less the wholesale cost and the discount, plus
//! its sales price, and of that the half. The plan calculates the first with decimals, and the
//! half as a float.

use sql_semantics::calculations::find_power_of_ten;
use sql_semantics::pipeline::column_type::has_digits;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::float::{divide_floats, float_quotient, nearest_float, round_to_float};
use sql_semantics::sql::number::{
    ArithmeticOperator, NumberType, add_zeros, calculate, cast, create_decimal, decimal_as_float,
};
use sql_semantics::sql::value::{Row, Value};
use vstd::arithmetic::power::pow;
use vstd::prelude::*;

verus! {

/// `list_price - wholesale_cost - discount + sales_price`, of four columns in a row from `first`
/// on, as the plan calculates it.
pub open spec fn amount(first: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast {
                input: Box::new(
                    Expression::Arithmetic {
                        left: Box::new(
                            Expression::Arithmetic {
                                left: Box::new(Expression::Column(first)),
                                operator: ArithmeticOperator::Subtract,
                                right: Box::new(Expression::Column(first + 1)),
                                result: NumberType::Decimal { precision: 8, scale: 2 },
                            },
                        ),
                        operator: ArithmeticOperator::Subtract,
                        right: Box::new(Expression::Column(first + 2)),
                        result: NumberType::Decimal { precision: 9, scale: 2 },
                    },
                ),
                target: NumberType::Decimal { precision: 10, scale: 2 },
            },
        ),
        operator: ArithmeticOperator::Add,
        right: Box::new(
            Expression::Cast {
                input: Box::new(Expression::Column(first + 3)),
                target: NumberType::Decimal { precision: 10, scale: 2 },
            },
        ),
        result: NumberType::Decimal { precision: 10, scale: 2 },
    }
}

/// The amount as a float, divided by `divisor`, which the query has as 2.
pub open spec fn half_amount(first: int, divisor: Value) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast { input: Box::new(amount(first)), target: NumberType::Double },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(Expression::Constant(divisor)),
        result: NumberType::Double,
    }
}

/// Whether the value is NULL or an amount of money with up to seven digits, two of them after
/// the point.
pub open spec fn is_money(value: Value) -> bool {
    value == Value::Null || (value matches Value::Decimal { digits, scale } && scale == 2
        && has_digits(digits, 7))
}

/// The digits of the amount, or `None` if one of the four values is NULL.
pub open spec fn amount_digits(row: Row, first: int) -> Option<int> {
    match (row[first], row[first + 1], row[first + 2], row[first + 3]) {
        (
            Value::Decimal { digits: list_price, .. },
            Value::Decimal { digits: wholesale_cost, .. },
            Value::Decimal { digits: discount, .. },
            Value::Decimal { digits: sales_price, .. },
        ) => Some(list_price - wholesale_cost - discount + sales_price),
        _ => None,
    }
}

/// The half of an amount with these digits, as the plan calculates it.
pub open spec fn half_of_digits(digits: int, divisor: f64) -> f64 {
    float_quotient(decimal_as_float(digits, 2), divisor)
}

/// The half of the amount, which is NULL if one of the four values is.
pub open spec fn half_amount_of(row: Row, first: int, divisor: f64) -> Value {
    match amount_digits(row, first) {
        Some(digits) => Value::Float(half_of_digits(digits, divisor)),
        None => Value::Null,
    }
}

/// Powers of ten that the proofs need.
pub proof fn powers_of_ten_are_known()
    ensures
        pow(10, 0) == 1,
        pow(10, 2) == 100,
        pow(10, 7) == 10_000_000,
        pow(10, 10) == 10_000_000_000,
{
    reveal_with_fuel(pow, 11);
}

/// What the plan calculates for the amount of a sale.
pub proof fn amount_is(row: Row, first: int)
    requires
        is_money(row[first]),
        is_money(row[first + 1]),
        is_money(row[first + 2]),
        is_money(row[first + 3]),
    ensures
        evaluate(amount(first), row) == match amount_digits(row, first) {
            Some(digits) => Value::Decimal { digits, scale: 2 },
            None => Value::Null,
        },
        amount_digits(row, first) matches Some(digits) ==> -40_000_000 < digits < 40_000_000,
{
    powers_of_ten_are_known();
    reveal_with_fuel(evaluate, 5);
    let (list_price, wholesale_cost) = (row[first], row[first + 1]);
    let (discount, sales_price) = (row[first + 2], row[first + 3]);
    let margin = calculate(
        list_price,
        ArithmeticOperator::Subtract,
        wholesale_cost,
        NumberType::Decimal { precision: 8, scale: 2 },
    );
    let reduced = calculate(
        margin,
        ArithmeticOperator::Subtract,
        discount,
        NumberType::Decimal { precision: 9, scale: 2 },
    );
    let wide = cast(reduced, NumberType::Decimal { precision: 10, scale: 2 });
    let wide_price = cast(sales_price, NumberType::Decimal { precision: 10, scale: 2 });
    assert(evaluate(amount(first), row) == calculate(
        wide,
        ArithmeticOperator::Add,
        wide_price,
        NumberType::Decimal { precision: 10, scale: 2 },
    ));
    assert forall|digits: int| add_zeros(digits, 0) == digits by {
        assert(digits * 1 == digits);
    }
    if let Some(digits) = amount_digits(row, first) {
        let (a, b) = (list_price->Decimal_digits, wholesale_cost->Decimal_digits);
        let (c, d) = (discount->Decimal_digits, sales_price->Decimal_digits);
        assert(margin == Value::Decimal { digits: a - b, scale: 2 });
        assert(reduced == Value::Decimal { digits: a - b - c, scale: 2 });
        assert(wide == Value::Decimal { digits: a - b - c, scale: 2 });
        assert(wide_price == Value::Decimal { digits: d, scale: 2 });
    } else {
        if list_price == Value::Null || wholesale_cost == Value::Null {
            assert(margin == Value::Null);
            assert(reduced == Value::Null);
            assert(wide == Value::Null);
        } else if discount == Value::Null {
            assert(reduced == Value::Null);
            assert(wide == Value::Null);
        } else {
            assert(sales_price == Value::Null);
            assert(wide_price == Value::Null);
            let (a, b) = (list_price->Decimal_digits, wholesale_cost->Decimal_digits);
            let c = discount->Decimal_digits;
            assert(margin == Value::Decimal { digits: a - b, scale: 2 });
            assert(reduced == Value::Decimal { digits: a - b - c, scale: 2 });
            assert(wide == Value::Decimal { digits: a - b - c, scale: 2 });
        }
    }
}

/// What the plan calculates for the half of the amount of a sale.
pub proof fn half_amount_is(row: Row, first: int, divisor: f64)
    requires
        is_money(row[first]),
        is_money(row[first + 1]),
        is_money(row[first + 2]),
        is_money(row[first + 3]),
    ensures
        evaluate(half_amount(first, Value::Float(divisor)), row) == half_amount_of(
            row,
            first,
            divisor,
        ),
{
    amount_is(row, first);
    reveal_with_fuel(evaluate, 3);
    let whole = evaluate(amount(first), row);
    assert(evaluate(half_amount(first, Value::Float(divisor)), row) == calculate(
        cast(whole, NumberType::Double),
        ArithmeticOperator::Divide,
        Value::Float(divisor),
        NumberType::Double,
    ));
}

/// One hundred as a float, which a decimal with two digits after the point is divided by to
/// become a float.
pub fn find_hundred() -> (hundred: f64)
    ensures
        hundred == nearest_float(pow(10, 2)),
{
    round_to_float(find_power_of_ten(2))
}

/// The half of an amount with these digits.
#[inline(always)]
pub fn halve_digits(digits: i64, hundred: f64, divisor: f64) -> (half: f64)
    requires
        hundred == nearest_float(pow(10, 2)),
    ensures
        half == half_of_digits(digits as int, divisor),
{
    divide_floats(divide_floats(round_to_float(digits as i128), hundred), divisor)
}

} // verus!
