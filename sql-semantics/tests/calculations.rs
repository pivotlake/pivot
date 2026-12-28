//! Compares what the definitions say about calculating with numbers, casting and rounding them with
//! what pivot returns. The functions of `calculations` are proved to return what the definitions say.

mod common;
mod planning;

use arrow_array::builder::PrimitiveBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, Decimal64Array, PrimitiveArray, RecordBatch};
use arrow_schema::DataType;
use common::join_batches;
use dispatch::Dispatch;
use planner::types::Type;
use planning::plan;
use sql_semantics::calculations::{
    convert_decimal, convert_to_decimal, divide_and_round, find_power_of_ten, round_float_to_places,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::sql::float::*;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Runs `SELECT results FROM numbers`.
fn select(numbers: &RecordBatch, results: &str) -> RecordBatch {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let sql = format!("SELECT {results} FROM numbers");
    let (_directories, catalog, plan) = plan(&dispatch, &[("numbers", numbers)], &sql);
    let chain = plan.compile(dispatch.dispatcher(), catalog.as_ref());
    let batches = chain.unwrap().collect();
    dispatch.exit();
    join_batches(&batches.unwrap())
}

fn does_fail(numbers: &RecordBatch, results: &str) -> bool {
    catch_unwind(AssertUnwindSafe(|| select(numbers, results))).is_err()
}

fn create_table(columns: Vec<ArrayRef>) -> RecordBatch {
    let names = ["x", "y"];
    RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap()
}

/// The same bits for every float but NaN, which processors give different signs.
trait SameValue: Copy {
    fn is_same(self, other: Self) -> bool;
}

macro_rules! compare_integers {
    ($($integer:ty),+) => {
        $(impl SameValue for $integer {
            fn is_same(self, other: Self) -> bool {
                self == other
            }
        })+
    };
}

compare_integers!(i8, i16, i32, i64, i128, u8, u16, u32, u64);

impl SameValue for f32 {
    fn is_same(self, other: Self) -> bool {
        self.to_bits() == other.to_bits() || self.is_nan() && other.is_nan()
    }
}

impl SameValue for f64 {
    fn is_same(self, other: Self) -> bool {
        self.to_bits() == other.to_bits() || self.is_nan() && other.is_nan()
    }
}

/// Asserts that `results` has what `calculate` gives for each of `numbers`, where NULL stays NULL.
fn assert_results<I: ArrowPrimitiveType, O: ArrowPrimitiveType>(
    numbers: &ArrayRef,
    results: &ArrayRef,
    calculate: impl Fn(I::Native) -> O::Native,
) where
    O::Native: SameValue,
{
    let (numbers, results) = (numbers.as_primitive::<I>(), results.as_primitive::<O>());
    assert!(numbers.len() > 1);
    for (number, result) in numbers.iter().zip(results) {
        match (number, result) {
            (Some(number), Some(result)) => {
                let expected = calculate(number);
                assert!(
                    result.is_same(expected),
                    "{number:?}: {result:?}, not {expected:?}"
                );
            }
            (None, None) => {}
            _ => panic!("{number:?} gives {result:?}"),
        }
    }
}

const DOUBLES: [f64; 24] = [
    0.0,
    -0.0,
    0.5,
    -0.5,
    1.5,
    2.5,
    -2.5,
    0.49999999999999994,
    2.675,
    -1.005,
    0.285,
    1234.5678,
    -99.995,
    4503599627370497.5,
    9007199254740993.0,
    1e300,
    -1.7976931348623157e308,
    5e-324,
    3.4028235677973366e38,
    16777217.0,
    0.1,
    f64::INFINITY,
    f64::NEG_INFINITY,
    f64::NAN,
];

/// Numbers with up to `digit_count` digits, which are spread over all sizes.
fn create_digits(digit_count: u32) -> Vec<i128> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u128;
    let mut digits = vec![
        0, 1, -1, 5, -5, 49, 50, 51, -49, -50, -51, 149, 150, 9_999, 99_995,
    ];
    let largest = 10_i128.pow(digit_count) - 1;
    digits.extend([largest, -largest, largest / 2, largest / 2 + 1]);
    for i in 0..3_000 {
        state = state
            .wrapping_mul(0xda94_2042_e4dd_58b5_0f1c_a2b9_7d3d_4a6b)
            .wrapping_add(1);
        let limit = 10_i128.pow(1 + i % digit_count);
        digits.push((state >> 3) as i128 % limit);
        digits.push(-((state >> 5) as i128 % limit));
    }
    digits.retain(|digits| digits.abs() <= largest);
    digits
}

fn create_doubles() -> Vec<f64> {
    let digits = create_digits(18);
    let with_places = digits
        .iter()
        .zip([1.0, 10.0, 200.0, 1e3, 1e7, 1e15].into_iter().cycle());
    let numbers = with_places.map(|(&digits, divisor)| digits as f64 / divisor);
    DOUBLES.into_iter().chain(numbers).collect()
}

/// A column with `numbers`, and NULL at its end.
fn create_column<T: ArrowPrimitiveType>(
    numbers: impl IntoIterator<Item = T::Native>,
) -> PrimitiveArray<T> {
    let mut column = PrimitiveBuilder::<T>::new();
    numbers
        .into_iter()
        .for_each(|number| column.append_value(number));
    column.append_null();
    column.finish()
}

fn create_real_column() -> ArrayRef {
    Arc::new(create_column::<Float32Type>(
        create_doubles().into_iter().map(narrow_float),
    ))
}

fn create_double_column() -> ArrayRef {
    Arc::new(create_column::<Float64Type>(create_doubles()))
}

fn create_decimal_column(precision: u8, scale: i8) -> ArrayRef {
    let digits = create_digits(u32::from(precision));
    if precision <= 18 {
        let digits = digits.into_iter().map(|digits| digits as i64);
        let column = create_column::<Decimal64Type>(digits);
        return Arc::new(column.with_precision_and_scale(precision, scale).unwrap());
    }
    let column = create_column::<Decimal128Type>(digits);
    Arc::new(column.with_precision_and_scale(precision, scale).unwrap())
}

/// Each number of `column` next to one from somewhere else in it.
fn create_pairs<T: ArrowPrimitiveType>(column: &ArrayRef) -> RecordBatch {
    let numbers = column.as_primitive::<T>();
    let count = numbers.len();
    let others = (0..count).map(|i| {
        let other = (i * 7 + i / 24) % count;
        numbers.is_valid(other).then(|| numbers.value(other))
    });
    let others = PrimitiveArray::<T>::from_iter(others);
    create_table(vec![column.clone(), Arc::new(others)])
}

macro_rules! test_arithmetic {
    ($name:ident, $type:ty, $column:ident: $($operator:literal => $calculate:ident),+) => {
        #[test]
        fn $name() {
            let pairs = create_pairs::<$type>(&$column());

            $(
            let rows = select(&pairs, concat!("x, y, x ", $operator, " y"));

            let [x, y, results] = [0, 1, 2].map(|i| rows.column(i).as_primitive::<$type>());
            assert_eq!(rows.num_rows(), pairs.num_rows());
            for row in 0..rows.num_rows() {
                let is_null = x.is_null(row) || y.is_null(row);
                assert_eq!(results.is_null(row), is_null);
                if !is_null {
                    let expected = $calculate(x.value(row), y.value(row));
                    assert!(results.value(row).is_same(expected), "{} in row {row}", $operator);
                }
            }
            )+
        }
    };
}

test_arithmetic! {
    calculates_with_reals, Float32Type, create_real_column:
    "+" => add_singles, "-" => subtract_singles, "*" => multiply_singles, "/" => divide_singles,
    "%" => find_single_remainder
}

test_arithmetic! {
    calculates_with_doubles, Float64Type, create_double_column:
    "+" => add_floats, "-" => subtract_floats, "*" => multiply_floats, "/" => divide_floats,
    "%" => find_float_remainder
}

#[test]
fn rounds_doubles() {
    let numbers = create_table(vec![create_double_column()]);

    let floors = select(&numbers, "x, floor(x), round(x)");
    let rounded = [-22, -3, -1, 1, 2, 3, 15, 22].map(|places| {
        let results = select(&numbers, &format!("x, round(x, {places})"));
        (places, results)
    });

    let x = floors.column(0);
    assert_results::<Float64Type, Float64Type>(x, floors.column(1), round_float_down);
    assert_results::<Float64Type, Float64Type>(x, floors.column(2), round_float);
    for (places, results) in rounded {
        let round = |value| round_float_to_places(value, places);
        assert_results::<Float64Type, Float64Type>(results.column(0), results.column(1), round);
    }
}

#[test]
fn rounds_reals() {
    let numbers = create_table(vec![create_real_column()]);

    let floors = select(&numbers, "x, floor(x), round(x)");
    let rounded = [-22, -2, 1, 2, 5, 22].map(|places| {
        let results = select(&numbers, &format!("x, round(x, {places})"));
        (places, results)
    });

    let x = floors.column(0);
    assert_results::<Float32Type, Float32Type>(x, floors.column(1), round_single_down);
    assert_results::<Float32Type, Float32Type>(x, floors.column(2), round_single);
    for (places, results) in rounded {
        let round = |value| narrow_float(round_float_to_places(widen_float(value), places));
        assert_results::<Float32Type, Float32Type>(results.column(0), results.column(1), round);
    }
}

/// What `round_digits` says for numbers that have `scale` digits after the point.
fn round_digits(digits: i128, scale: i32, places: i32) -> i128 {
    if places >= scale {
        return digits;
    }
    let rounded = divide_and_round(digits, find_power_of_ten((scale - places) as u32));
    rounded * find_power_of_ten((-places).max(0) as u32)
}

#[test]
fn rounds_decimals() {
    let numbers = create_table(vec![create_decimal_column(15, 4)]);
    let wide_numbers = create_table(vec![create_decimal_column(30, 6)]);

    let floors = select(&numbers, "x, floor(x), round(x)");
    let wide_floors = select(&wide_numbers, "x, floor(x), round(x)");
    let rounded = [-12, -11, -3, 1, 3, 4, 9].map(|places| {
        let results = format!("x, round(x, {places})");
        let [results, wide_results] = [&numbers, &wide_numbers].map(|rows| select(rows, &results));
        (places, results, wide_results)
    });

    let types = [1, 2].map(|i| floors.column(i).data_type().clone());
    assert_eq!(
        types,
        [DataType::Decimal64(15, 0), DataType::Decimal64(15, 0)]
    );
    type Narrow = Decimal64Type;
    let x = floors.column(0);
    let find_floor = |digits: i64| digits.div_euclid(10_000);
    assert_results::<Narrow, Narrow>(x, floors.column(1), find_floor);
    let round = |digits: i64| round_digits(i128::from(digits), 4, 0) as i64;
    assert_results::<Narrow, Narrow>(x, floors.column(2), round);
    type Wide = Decimal128Type;
    let x = wide_floors.column(0);
    let find_floor = |digits: i128| digits.div_euclid(1_000_000);
    assert_results::<Wide, Wide>(x, wide_floors.column(1), find_floor);
    assert_results::<Wide, Wide>(x, wide_floors.column(2), |digits| {
        round_digits(digits, 6, 0)
    });
    for (places, results, wide_results) in rounded {
        let scale = places.clamp(0, 4) as i8;
        assert_eq!(
            *results.column(1).data_type(),
            DataType::Decimal64(15, scale)
        );
        let round = |digits: i64| round_digits(i128::from(digits), 4, places) as i64;
        assert_results::<Narrow, Narrow>(results.column(0), results.column(1), round);
        let (x, results) = (wide_results.column(0), wide_results.column(1));
        assert_results::<Wide, Wide>(x, results, |digits| round_digits(digits, 6, places));
    }
}

#[test]
fn rounds_integers_and_fails_if_the_type_does_not_have_the_result() {
    let integers = create_digits(18).into_iter().map(|digits| digits as i64);
    let integers = create_table(vec![Arc::new(create_column::<Int64Type>(integers))]);
    let huge_integers = create_table(vec![create_decimal_column(38, 0)]);
    let largest = create_table(vec![Arc::new(create_column::<Int64Type>([i64::MAX]))]);
    let largest_decimal = Decimal64Array::from(vec![999]).with_precision_and_scale(3, 0);
    let largest_decimal = create_table(vec![Arc::new(largest_decimal.unwrap())]);

    for places in [-30, -19, -18, -5, -1, 0, 3] {
        let rounded = format!("x, round(x, {places})");
        let results = select(&integers, &rounded);
        let huge_results = select(&huge_integers, &rounded);

        let round = |value: i64| round_digits(i128::from(value), 0, places) as i64;
        assert_results::<Int64Type, Int64Type>(results.column(0), results.column(1), round);
        let (x, results) = (huge_results.column(0), huge_results.column(1));
        let round = |value| round_digits(value, 0, places);
        assert_results::<Decimal128Type, Decimal128Type>(x, results, round);
    }
    assert!(does_fail(&largest, "round(x, -1)"));
    // The result has a type with one more digit.
    let rounded = select(&largest_decimal, "round(x, -1)");
    assert_eq!(*rounded.column(0).data_type(), DataType::Decimal64(4, 0));
    assert_eq!(
        rounded.column(0).as_primitive::<Decimal64Type>().value(0),
        1_000
    );
}

/// The rows of `numbers` that `convert` has a result for.
fn keep_converted<T: ArrowPrimitiveType, R>(
    numbers: &ArrayRef,
    convert: impl Fn(T::Native) -> Option<R>,
) -> RecordBatch {
    let kept = numbers.as_primitive::<T>().iter();
    let kept = kept.filter(|number| number.is_none_or(|number| convert(number).is_some()));
    let kept = PrimitiveArray::<T>::from_iter(kept);
    create_table(vec![Arc::new(
        kept.with_data_type(numbers.data_type().clone()),
    )])
}

/// Asserts that a query casts each number to what `convert` returns, and fails if that has no
/// result. The same goes for a cast of a column.
fn assert_casts<I: ArrowPrimitiveType, O: ArrowPrimitiveType>(
    numbers: &ArrayRef,
    sql_type: &str,
    result_type: Type,
    convert: impl Fn(I::Native) -> Option<O::Native>,
) where
    O::Native: SameValue,
{
    let kept = keep_converted::<I, _>(numbers, &convert);
    let expected = |number| convert(number).expect("only these are kept");
    let results = format!("x, CAST(x AS {sql_type})");

    let rows = select(&kept, &results);
    let cast = kept.cast_column(0, result_type.clone()).unwrap();

    assert_eq!(rows.num_rows(), kept.num_rows());
    assert_results::<I, O>(rows.column(0), rows.column(1), expected);
    assert_eq!(rows.column(1).data_type(), cast.column(0).data_type());
    assert_results::<I, O>(kept.column(0), cast.column(0), expected);
    let failing = numbers.as_primitive::<I>().iter().flatten();
    for number in failing.filter(|&number| convert(number).is_none()).take(6) {
        let column = PrimitiveArray::<I>::from_value(number, 1);
        let column = column.with_data_type(numbers.data_type().clone());
        let numbers = create_table(vec![Arc::new(column)]);
        assert!(
            does_fail(&numbers, &results),
            "{number:?} becomes a {sql_type}"
        );
        assert!(
            numbers.cast_column(0, result_type.clone()).is_err(),
            "{number:?}"
        );
    }
}

fn narrow_integer<N: TryFrom<i128>>(integer: Option<i128>) -> Option<N> {
    integer.and_then(|integer| N::try_from(integer).ok())
}

const NARROW_DECIMAL: Type = Type::Decimal {
    precision: 12,
    scale: 3,
};
const WIDE_DECIMAL: Type = Type::Decimal {
    precision: 30,
    scale: 8,
};

/// Asserts all casts of floats of one type, which `widen` makes floats of 64 bits.
fn assert_casts_of_floats<F: ArrowPrimitiveType>(
    floats: &ArrayRef,
    widen: impl Fn(F::Native) -> f64 + Copy,
) {
    let whole = |value| convert_to_i128(widen(value));
    macro_rules! assert_integers {
        ($($sql_type:literal, $arrow_type:ty, $type:ident;)+) => {
            $(assert_casts::<F, $arrow_type>(floats, $sql_type, Type::$type, |value| {
                narrow_integer(whole(value))
            });)+
        };
    }
    assert_integers! {
        "TINYINT", Int8Type, Int8;
        "SMALLINT", Int16Type, Int16;
        "INTEGER", Int32Type, Int32;
        "BIGINT", Int64Type, Int64;
        "UTINYINT", UInt8Type, UInt8;
        "USMALLINT", UInt16Type, UInt16;
        "UINTEGER", UInt32Type, UInt32;
        "UBIGINT", UInt64Type, UInt64;
    }
    assert_casts::<F, Decimal128Type>(floats, "HUGEINT", Type::Int128, |value| {
        convert_to_decimal(widen(value), 38, 0)
    });
    assert_casts::<F, Decimal64Type>(floats, "DECIMAL(12, 3)", NARROW_DECIMAL, |value| {
        narrow_integer(convert_to_decimal(widen(value), 12, 3))
    });
    assert_casts::<F, Decimal128Type>(floats, "DECIMAL(30, 8)", WIDE_DECIMAL, |value| {
        convert_to_decimal(widen(value), 30, 8)
    });
}

#[test]
fn casts_doubles() {
    let doubles = create_double_column();

    assert_casts_of_floats::<Float64Type>(&doubles, |value| value);
    assert_casts::<Float64Type, Float32Type>(&doubles, "REAL", Type::Float32, |value| {
        Some(narrow_float(value))
    });
}

#[test]
fn casts_reals() {
    let reals = create_real_column();

    assert_casts_of_floats::<Float32Type>(&reals, widen_float);
    assert_casts::<Float32Type, Float64Type>(&reals, "DOUBLE", Type::Float64, |value| {
        Some(widen_float(value))
    });
}

/// Asserts all casts of decimals that have `scale` digits after the point.
fn assert_casts_of_decimals<D: ArrowPrimitiveType>(decimals: &ArrayRef, scale: u32)
where
    D::Native: Into<i128>,
{
    let convert = |digits: D::Native| convert_decimal(digits.into(), scale);
    // Dividing integers leaves out the digits after the point.
    let whole = |digits: D::Native| digits.into() / find_power_of_ten(scale);
    let rescale = |digits: D::Native, precision: u32, new_scale: u32| {
        let digits: i128 = digits.into();
        let digits = if scale > new_scale {
            divide_and_round(digits, find_power_of_ten(scale - new_scale))
        } else {
            digits.checked_mul(find_power_of_ten(new_scale - scale))?
        };
        (digits.abs() < find_power_of_ten(precision)).then_some(digits)
    };
    assert_casts::<D, Float64Type>(decimals, "DOUBLE", Type::Float64, |digits| {
        Some(convert(digits))
    });
    assert_casts::<D, Float32Type>(decimals, "REAL", Type::Float32, |digits| {
        Some(narrow_float(convert(digits)))
    });
    assert_casts::<D, Int16Type>(decimals, "SMALLINT", Type::Int16, |digits| {
        whole(digits).try_into().ok()
    });
    assert_casts::<D, Int64Type>(decimals, "BIGINT", Type::Int64, |digits| {
        whole(digits).try_into().ok()
    });
    assert_casts::<D, UInt64Type>(decimals, "UBIGINT", Type::UInt64, |digits| {
        whole(digits).try_into().ok()
    });
    assert_casts::<D, Decimal128Type>(decimals, "HUGEINT", Type::Int128, |digits| {
        rescale(digits, 38, 0)
    });
    assert_casts::<D, Decimal64Type>(decimals, "DECIMAL(12, 3)", NARROW_DECIMAL, |digits| {
        narrow_integer(rescale(digits, 12, 3))
    });
    assert_casts::<D, Decimal128Type>(decimals, "DECIMAL(30, 8)", WIDE_DECIMAL, |digits| {
        rescale(digits, 30, 8)
    });
}

#[test]
fn casts_decimals() {
    assert_casts_of_decimals::<Decimal64Type>(&create_decimal_column(15, 4), 4);
    assert_casts_of_decimals::<Decimal128Type>(&create_decimal_column(32, 9), 9);
}

#[test]
fn casts_integers_to_floats() {
    let integers = create_digits(18).into_iter().map(|digits| digits as i64);
    let integers: ArrayRef = Arc::new(create_column::<Int64Type>(integers));
    let huge_integers = create_decimal_column(38, 0);

    assert_casts::<Int64Type, Float32Type>(&integers, "REAL", Type::Float32, |value| {
        Some(round_to_single(i128::from(value)))
    });
    assert_casts::<Int64Type, Float64Type>(&integers, "DOUBLE", Type::Float64, |value| {
        Some(round_to_float(i128::from(value)))
    });
    let huge_table = create_table(vec![huge_integers]);
    let rows = select(&huge_table, "x, CAST(x AS REAL), CAST(x AS DOUBLE)");
    let (x, reals, doubles) = (rows.column(0), rows.column(1), rows.column(2));
    let narrow = |value| narrow_float(round_to_float(value));
    assert_results::<Decimal128Type, Float32Type>(x, reals, narrow);
    assert_results::<Decimal128Type, Float64Type>(x, doubles, round_to_float);
}
