//! Conditions that only compare columns with constants, in a form that is checked on a row
//! without the steps of `ExecExpression::evaluate`.
//!
//! A [`ColumnCondition`] is a comparison of one column with a constant, or an `AND` or an `OR`
//! of such conditions. That covers `BETWEEN` and `IN` as a plan has them. The column may be
//! cast to decimals of its own scale that have room for its digits, as a plan does it to
//! compare with a constant of more digits: such a cast leaves every value as it is. It is made once for
//! the types of the columns that it reads, so a row is checked with the values in their own
//! types, and the result is one of three small values. Such a condition is true, false or NULL
//! on every row, which is why an `AND` can stop at the first operand that is false, and an `OR`
//! at the first that is true: the definition has no value for an `AND` with an operand that is
//! no condition, so `ExecExpression::evaluate` has to look at them all.
//!
//! An `OR` of `column = text` for one column of texts and several texts, which is how a plan has
//! `column IN (texts)`, becomes one check: the text of the row is read and hashed once, and
//! compared with the texts that have its hash.
//!
//! `compile_conditions` returns nothing for a list with any other expression. `keep_rows` then
//! evaluates the expressions as they are.

use super::kit_expression::{ExecExpression, expression_views, view_of, views_are_of_each};
use super::kit_scalar::{ExecNumberType, check_comparison, compare_bytes};
use super::kit_value::{ExecValue, ReadColumn, are_opened_as, hold_rows, is_opened_as};
use planner::types::Type;
use sql_semantics::pipeline::bytes::{are_same_bytes, hash_bytes, hash_of_bytes};
use sql_semantics::pipeline::column_type::{has_digits, is_null_or_value};
use sql_semantics::pipeline::column_value::{Days, Decimal, has_scale, is_null_or};
use sql_semantics::scan::parquet_table::has_types;
use sql_semantics::sql::expression::{
    CompareType, Expression, are_conditions, compare, evaluate, evaluate_operands,
    is_comparison_true,
};
use sql_semantics::sql::number::{NumberType, add_zeros, cast};
use sql_semantics::sql::value::{Row, Value};
use vstd::arithmetic::power::{lemma_pow0, lemma_pow_increases, pow};
use vstd::prelude::*;

verus! {

/// What a condition is on a row.
#[derive(Clone, Copy)]
pub enum Truth {
    True,
    False,
    /// NULL: the condition may be true or false.
    Unknown,
}

impl Truth {
    /// The value of SQL that this stands for.
    pub open spec fn value(self) -> Value {
        match self {
            Truth::True => Value::Boolean(true),
            Truth::False => Value::Boolean(false),
            Truth::Unknown => Value::Null,
        }
    }
}

/// A constant that a column is compared with.
pub enum ComparedConstant {
    /// A whole number, for a column of whole numbers of up to 64 bits.
    Integer(i64),
    /// A day, counted from the first of 1970.
    Date(i32),
    Decimal { digits: i128, scale: i8 },
    /// The bytes of a text.
    Text(Vec<u8>),
}

impl View for ComparedConstant {
    type V = Value;

    open spec fn view(&self) -> Value {
        match self {
            ComparedConstant::Integer(value) => Value::Integer(*value as int),
            ComparedConstant::Date(days) => Value::Date(*days as int),
            ComparedConstant::Decimal { digits, scale } => Value::Decimal {
                digits: *digits as int,
                scale: *scale as int,
            },
            ComparedConstant::Text(bytes) => Value::Text(bytes@),
        }
    }
}

/// Whether the values of a column of `column_type` can be compared with `constant`.
pub open spec fn is_compared_with_type(constant: ComparedConstant, column_type: Type) -> bool {
    match constant {
        ComparedConstant::Integer(_) => column_type is Int8 || column_type is Int16
            || column_type is Int32 || column_type is Int64,
        ComparedConstant::Date(_) => column_type is Date,
        ComparedConstant::Decimal { scale, .. } => column_type matches Type::Decimal {
            scale: column_scale,
            ..
        } && column_scale == scale,
        ComparedConstant::Text(_) => column_type is Utf8,
    }
}

/// Whether the decimals of a column of `column_type` have the scale `scale` and no more than
/// `precision` digits, and can be compared with `constant`.
pub open spec fn is_widened_type(
    constant: ComparedConstant,
    column_type: Type,
    precision: u8,
    scale: u8,
) -> bool {
    &&& is_compared_with_type(constant, column_type)
    &&& column_type matches Type::Decimal { precision: column_precision, scale: column_scale }
        && column_precision <= precision && column_scale == scale
}

/// A condition on the columns of a row: `column <compare_type> constant`, or an `AND` or `OR` of
/// such conditions.
pub enum ColumnCondition {
    Compare { column: usize, compare_type: CompareType, constant: ComparedConstant },
    /// `CAST(column AS DECIMAL(precision, scale)) <compare_type> constant`
    CompareWidened {
        column: usize,
        precision: u8,
        scale: u8,
        compare_type: CompareType,
        constant: ComparedConstant,
    },
    And(Vec<ColumnCondition>),
    Or(Vec<ColumnCondition>),
    /// `column = text` for one of `texts`: the `OR` of these comparisons. `hashes` has the hash
    /// of each text.
    TextIsOneOf { column: usize, texts: Vec<Vec<u8>>, hashes: Vec<u64> },
}

/// `column = text`
pub open spec fn text_comparison(column: usize, text: Seq<u8>) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column as int)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(Value::Text(text))),
    }
}

/// `column = text` for each of `texts`.
pub open spec fn text_comparisons(column: usize, texts: Seq<Vec<u8>>) -> Seq<Expression> {
    Seq::new(texts.len(), |i: int| text_comparison(column, texts[i]@))
}

/// `value = text` for each of `texts`.
pub open spec fn compared_with_texts(value: Value, texts: Seq<Vec<u8>>) -> Seq<Value> {
    Seq::new(texts.len(), |i: int| compare(value, CompareType::Equal, Value::Text(texts[i]@)))
}

/// The expression of a plan that `condition` stands for.
pub open spec fn condition_view_of(condition: ColumnCondition) -> Expression
    decreases condition, 0nat,
{
    match condition {
        ColumnCondition::Compare { column, compare_type, constant } => Expression::Compare {
            left: Box::new(Expression::Column(column as int)),
            compare_type,
            right: Box::new(Expression::Constant(constant@)),
        },
        ColumnCondition::CompareWidened { column, precision, scale, compare_type, constant } => {
            Expression::Compare {
                left: Box::new(
                    Expression::Cast {
                        input: Box::new(Expression::Column(column as int)),
                        target: NumberType::Decimal {
                            precision: precision as nat,
                            scale: scale as int,
                        },
                    },
                ),
                compare_type,
                right: Box::new(Expression::Constant(constant@)),
            }
        },
        ColumnCondition::And(operands) => Expression::And(condition_views_from(operands, 0)),
        ColumnCondition::Or(operands) => Expression::Or(condition_views_from(operands, 0)),
        ColumnCondition::TextIsOneOf { column, texts, .. } => Expression::Or(
            text_comparisons(column, texts@),
        ),
    }
}

/// The expressions of a plan that `operands` stand for, from the one at `start` on.
pub open spec fn condition_views_from(operands: Vec<ColumnCondition>, start: int) -> Seq<Expression>
    decreases operands, operands@.len() - start,
{
    if 0 <= start < operands@.len() {
        seq![condition_view_of(operands@[start])] + condition_views_from(operands, start + 1)
    } else {
        Seq::empty()
    }
}

impl View for ColumnCondition {
    type V = Expression;

    /// The expression of a plan that this one stands for.
    open spec fn view(&self) -> Expression {
        condition_view_of(*self)
    }
}

/// The expressions of a plan that `conditions` stand for.
pub open spec fn condition_views(conditions: Seq<ColumnCondition>) -> Seq<Expression> {
    conditions.map_values(|condition: ColumnCondition| condition@)
}

/// The views of a list of operands are the views of each.
proof fn condition_views_are_of_each(operands: Vec<ColumnCondition>, start: int)
    requires
        0 <= start <= operands@.len(),
    ensures
        condition_views_from(operands, start) == condition_views(operands@).skip(start),
        start == 0 ==> condition_views_from(operands, start) == condition_views(operands@),
    decreases operands@.len() - start,
{
    let all = condition_views(operands@);
    if start < operands@.len() {
        condition_views_are_of_each(operands, start + 1);
        assert(seq![operands@[start]@] + all.skip(start + 1) =~= all.skip(start));
    } else {
        assert(all.skip(start) =~= Seq::empty());
    }
    assert(all.skip(0) =~= all);
}

/// Whether every comparison of `condition` is of a column of `types` with a constant that its
/// values can be compared with.
pub open spec fn fits_types(condition: ColumnCondition, types: Seq<Type>) -> bool
    decreases condition, 0nat,
{
    match condition {
        ColumnCondition::Compare { column, constant, .. } => column < types.len()
            && is_compared_with_type(constant, types[column as int]),
        ColumnCondition::CompareWidened { column, precision, scale, constant, .. } => column
            < types.len() && is_widened_type(constant, types[column as int], precision, scale),
        ColumnCondition::And(operands) => fit_types_from(operands, types, 0),
        ColumnCondition::Or(operands) => fit_types_from(operands, types, 0),
        ColumnCondition::TextIsOneOf { column, texts, hashes } => {
            &&& column < types.len()
            &&& types[column as int] is Utf8
            &&& hashes@.len() == texts@.len()
            &&& forall|i: int|
                0 <= i < texts@.len() ==> #[trigger] hashes@[i] == hash_of_bytes(texts@[i]@)
        },
    }
}

/// Whether the operands from the one at `start` on fit `types`.
pub open spec fn fit_types_from(operands: Vec<ColumnCondition>, types: Seq<Type>, start: int) -> bool
    decreases operands, operands@.len() - start,
{
    if 0 <= start < operands@.len() {
        fits_types(operands@[start], types) && fit_types_from(operands, types, start + 1)
    } else {
        true
    }
}

/// Whether each of `conditions` fits `types`.
pub open spec fn all_fit_types(conditions: Seq<ColumnCondition>, types: Seq<Type>) -> bool {
    forall|i: int| 0 <= i < conditions.len() ==> fits_types(#[trigger] conditions[i], types)
}

/// Operands that fit from `start` on each fit.
proof fn operands_fit_each(operands: Vec<ColumnCondition>, types: Seq<Type>, start: int)
    requires
        0 <= start <= operands@.len(),
    ensures
        fit_types_from(operands, types, start) <==> forall|i: int|
            start <= i < operands@.len() ==> fits_types(#[trigger] operands@[i], types),
    decreases operands@.len() - start,
{
    if start < operands@.len() {
        operands_fit_each(operands, types, start + 1);
    }
}

/// What a comparison of a column with a constant is on a row.
proof fn comparison_is_of_the_column(
    row: Row,
    column: usize,
    compare_type: CompareType,
    constant: ComparedConstant,
)
    ensures
        evaluate(ColumnCondition::Compare { column, compare_type, constant }@, row) == compare(
            row[column as int],
            compare_type,
            constant@,
        ),
{
    reveal_with_fuel(evaluate, 2);
}

/// What a comparison of a column that is cast to decimals with room for its digits is on a
/// row: the cast leaves the value as it is.
proof fn widened_comparison_is_of_the_column(
    row: Row,
    column: usize,
    column_type: Type,
    target: (u8, u8),
    compare_type: CompareType,
    constant: ComparedConstant,
)
    requires
        is_null_or_value(row, column as int, column_type),
        is_widened_type(constant, column_type, target.0, target.1),
    ensures
        evaluate(
            ColumnCondition::CompareWidened {
                column,
                precision: target.0,
                scale: target.1,
                compare_type,
                constant,
            }@,
            row,
        ) == compare(row[column as int], compare_type, constant@),
{
    reveal_with_fuel(evaluate, 3);
    let value = row[column as int];
    let wide = NumberType::Decimal { precision: target.0 as nat, scale: target.1 as int };
    if let Value::Decimal { digits, scale } = value {
        if let Type::Decimal { precision: column_precision, .. } = column_type {
            assert(has_scale(row, column as int, target.1 as int));
            assert(has_digits(digits, column_precision as nat));
            lemma_pow0(10);
            lemma_pow_increases(10, column_precision as nat, target.0 as nat);
            assert(add_zeros(digits, 0) == digits);
            assert(cast(value, wide) == value);
        }
    } else {
        assert(is_null_or::<Decimal>(row, column as int));
        assert(value == Value::Null);
        assert(cast(value, wide) == value);
    }
}

/// What the comparisons of a column with texts are on a row.
proof fn text_comparisons_are_of_the_column(row: Row, column: usize, texts: Seq<Vec<u8>>)
    ensures
        evaluate_operands(text_comparisons(column, texts), row) == compared_with_texts(
            row[column as int],
            texts,
        ),
{
    let comparisons = text_comparisons(column, texts);
    let values = evaluate_operands(comparisons, row);
    let compared = compared_with_texts(row[column as int], texts);
    assert(values.len() == compared.len());
    assert forall|i: int| 0 <= i < values.len() implies values[i] == compared[i] by {
        let constant = ComparedConstant::Text(texts[i]);
        comparison_is_of_the_column(row, column, CompareType::Equal, constant);
        assert(ColumnCondition::Compare { column, compare_type: CompareType::Equal, constant }@
            == comparisons[i]);
    }
    assert(values =~= compared);
}

/// A comparison of a value of a column with a constant that fits its type is true, false or
/// NULL.
proof fn comparison_is_a_condition(
    row: Row,
    column: int,
    column_type: Type,
    compare_type: CompareType,
    constant: ComparedConstant,
)
    requires
        is_null_or_value(row, column, column_type),
        is_compared_with_type(constant, column_type),
    ensures
        ({
            let value = compare(row[column], compare_type, constant@);
            value is Boolean || value == Value::Null
        }),
{
    if row[column] != Value::Null {
        match constant {
            ComparedConstant::Integer(_) => {
                assert(is_null_or::<i8>(row, column) || is_null_or::<i16>(row, column)
                    || is_null_or::<i32>(row, column) || is_null_or::<i64>(row, column));
                assert(row[column] is Integer);
            },
            ComparedConstant::Date(_) => {
                assert(is_null_or::<Days>(row, column));
                assert(row[column] is Date);
            },
            ComparedConstant::Decimal { scale, .. } => {
                assert(is_null_or::<Decimal>(row, column));
                assert(has_scale(row, column, scale as int));
                assert(row[column] is Decimal);
            },
            ComparedConstant::Text(_) => {
                assert(is_null_or::<&[u8]>(row, column));
                assert(row[column] is Text);
            },
        }
    }
}

/// A condition that fits the types of a row is true, false or NULL on it.
proof fn value_is_a_condition(condition: ColumnCondition, types: Seq<Type>, row: Row)
    requires
        fits_types(condition, types),
        has_types(row, types),
    ensures
        ({
            let value = evaluate(condition@, row);
            value is Boolean || value == Value::Null
        }),
    decreases condition, 1nat,
{
    match condition {
        ColumnCondition::Compare { column, compare_type, constant } => {
            comparison_is_of_the_column(row, column, compare_type, constant);
            comparison_is_a_condition(row, column as int, types[column as int], compare_type, constant);
        },
        ColumnCondition::CompareWidened { column, precision, scale, compare_type, constant } => {
            widened_comparison_is_of_the_column(
                row,
                column,
                types[column as int],
                (precision, scale),
                compare_type,
                constant,
            );
            comparison_is_a_condition(row, column as int, types[column as int], compare_type, constant);
        },
        ColumnCondition::And(operands) => {
            condition_views_are_of_each(operands, 0);
            operands_fit_each(operands, types, 0);
            operands_are_conditions(operands, types, row);
        },
        ColumnCondition::Or(operands) => {
            condition_views_are_of_each(operands, 0);
            operands_fit_each(operands, types, 0);
            operands_are_conditions(operands, types, row);
        },
        ColumnCondition::TextIsOneOf { column, texts, hashes } => {
            text_comparisons_are_of_the_column(row, column, texts@);
            let values = compared_with_texts(row[column as int], texts@);
            assert forall|i: int| 0 <= i < values.len() implies (#[trigger] values[i]) is Boolean
                || values[i] == Value::Null by {
                comparison_is_a_condition(
                    row,
                    column as int,
                    types[column as int],
                    CompareType::Equal,
                    ComparedConstant::Text(texts@[i]),
                );
            }
        },
    }
}

/// Operands that fit the types of a row are each true, false or NULL on it.
proof fn operands_are_conditions(operands: Vec<ColumnCondition>, types: Seq<Type>, row: Row)
    requires
        all_fit_types(operands@, types),
        has_types(row, types),
    ensures
        are_conditions(evaluate_operands(condition_views(operands@), row)),
    decreases operands, 0nat,
{
    let values = evaluate_operands(condition_views(operands@), row);
    assert forall|i: int| 0 <= i < values.len() implies (#[trigger] values[i]) is Boolean
        || values[i] == Value::Null by {
        assert(fits_types(operands@[i], types));
        assert(condition_views(operands@)[i] == operands@[i]@);
        value_is_a_condition(operands@[i], types, row);
    }
}

/// Whether `columns` are the columns of `rows`, opened as `types`, and every row has values of
/// those types.
pub open spec fn are_columns_of(columns: Seq<ReadColumn>, types: Seq<Type>, rows: Seq<Row>) -> bool {
    &&& hold_rows(columns, rows)
    &&& are_opened_as(columns, types)
    &&& forall|row: int| 0 <= row < rows.len() ==> has_types(#[trigger] rows[row], types)
}

/// Whether a comparison of `compare_type` holds for two values of which the first is less than
/// the second, or equal to it, or neither.
fn decide_comparison(compare_type: CompareType, is_less: bool, is_equal: bool) -> (truth: Truth)
    ensures
        truth.value() == Value::Boolean(is_comparison_true(compare_type, is_less, is_equal)),
{
    if check_comparison(compare_type, is_less, is_equal) {
        Truth::True
    } else {
        Truth::False
    }
}

/// `text <compare_type> constant`
fn compare_texts(text: &[u8], compare_type: CompareType, constant: &[u8]) -> (truth: Truth)
    ensures
        truth.value() == compare(Value::Text(text@), compare_type, Value::Text(constant@)),
{
    match compare_type {
        CompareType::Equal => if are_same_bytes(text, constant) {
            Truth::True
        } else {
            Truth::False
        },
        CompareType::NotEqual => if are_same_bytes(text, constant) {
            Truth::False
        } else {
            Truth::True
        },
        _ => {
            let (is_before, is_same) = compare_bytes(text, constant);
            decide_comparison(compare_type, is_before, is_same)
        },
    }
}

/// Whether `column` is opened in a type whose values are compared with `constant`.
spec fn is_compared_with(column: ReadColumn, constant: ComparedConstant) -> bool {
    match constant {
        ComparedConstant::Integer(_) => column is Int8 || column is Int16 || column is Int32
            || column is Int64,
        ComparedConstant::Date(_) => column is Date,
        ComparedConstant::Decimal { .. } => column is Decimal,
        ComparedConstant::Text(_) => column is Text,
    }
}

/// `value <compare_type> constant` for the value that `column` has in row `row`.
fn compare_value_of_row<'a>(
    column: &'a ReadColumn<'a>,
    row: u32,
    compare_type: CompareType,
    constant: &ComparedConstant,
) -> (truth: Truth)
    requires
        is_compared_with(*column, *constant),
        row < column.len(),
        constant matches ComparedConstant::Decimal { scale, .. } ==> (column.value_at(row as int)
            matches Value::Decimal { scale: scale_of_value, .. } ==> scale_of_value == scale),
    ensures
        truth.value() == compare(column.value_at(row as int), compare_type, constant@),
{
    match (column, constant) {
        (ReadColumn::Int8(values), ComparedConstant::Integer(number)) => match values.read(row) {
            Some(value) => decide_comparison(
                compare_type,
                (value as i64) < *number,
                value as i64 == *number,
            ),
            None => Truth::Unknown,
        },
        (ReadColumn::Int16(values), ComparedConstant::Integer(number)) => match values.read(row) {
            Some(value) => decide_comparison(
                compare_type,
                (value as i64) < *number,
                value as i64 == *number,
            ),
            None => Truth::Unknown,
        },
        (ReadColumn::Int32(values), ComparedConstant::Integer(number)) => match values.read(row) {
            Some(value) => decide_comparison(
                compare_type,
                (value as i64) < *number,
                value as i64 == *number,
            ),
            None => Truth::Unknown,
        },
        (ReadColumn::Int64(values), ComparedConstant::Integer(number)) => match values.read(row) {
            Some(value) => decide_comparison(compare_type, value < *number, value == *number),
            None => Truth::Unknown,
        },
        (ReadColumn::Date(values), ComparedConstant::Date(days)) => match values.read(row) {
            Some(value) => decide_comparison(compare_type, value.0 < *days, value.0 == *days),
            None => Truth::Unknown,
        },
        (ReadColumn::Decimal(values), ComparedConstant::Decimal { digits, scale }) => match values.read(
            row,
        ) {
            Some(value) => {
                assert(value.scale == *scale);
                decide_comparison(compare_type, value.digits < *digits, value.digits == *digits)
            },
            None => Truth::Unknown,
        },
        (ReadColumn::Text(values), ComparedConstant::Text(bytes)) => match values.read(row) {
            Some(value) => compare_texts(value, compare_type, bytes.as_slice()),
            None => Truth::Unknown,
        },
        _ => {
            assert(false);
            Truth::Unknown
        },
    }
}

/// Whether the text that `column` has in row `row` is one of `texts`: the `OR` of `text = each`.
/// The text is read and hashed once, and compared with the texts that have its hash.
fn find_text_of_row<'a>(
    column: &'a ReadColumn<'a>,
    row: u32,
    texts: &Vec<Vec<u8>>,
    hashes: &Vec<u64>,
) -> (truth: Truth)
    requires
        *column is Text,
        row < column.len(),
        hashes@.len() == texts@.len(),
        forall|i: int| 0 <= i < texts@.len() ==> #[trigger] hashes@[i] == hash_of_bytes(texts@[i]@),
    ensures
        truth.value() == sql_semantics::sql::expression::or(
            compared_with_texts(column.value_at(row as int), texts@),
        ),
{
    let ghost values = compared_with_texts(column.value_at(row as int), texts@);
    match column {
        ReadColumn::Text(read) => match read.read(row) {
            Some(text) => {
                assert(column.value_at(row as int) == Value::Text(text@));
                assert forall|j: int| 0 <= j < values.len() implies #[trigger] values[j]
                    == Value::Boolean(text@ == texts@[j]@) by {}
                assert(are_conditions(values));
                let hash = hash_bytes(text);
                for i in 0..texts.len()
                    invariant
                        hashes@.len() == texts@.len(),
                        forall|j: int|
                            0 <= j < texts@.len() ==> #[trigger] hashes@[j] == hash_of_bytes(
                                texts@[j]@,
                            ),
                        hash == hash_of_bytes(text@),
                        values == compared_with_texts(column.value_at(row as int), texts@),
                        values.len() == texts@.len(),
                        are_conditions(values),
                        forall|j: int|
                            0 <= j < values.len() ==> #[trigger] values[j] == Value::Boolean(
                                text@ == texts@[j]@,
                            ),
                        forall|j: int| 0 <= j < i ==> text@ != #[trigger] texts@[j]@,
                {
                    if hashes[i] == hash && are_same_bytes(text, texts[i].as_slice()) {
                        assert(values[i as int] == Value::Boolean(true));
                        assert(values.contains(Value::Boolean(true)));
                        return Truth::True;
                    }
                }
                assert(!values.contains(Value::Boolean(true)));
                assert(!values.contains(Value::Null));
                Truth::False
            },
            None => {
                assert(column.value_at(row as int) == Value::Null);
                assert forall|j: int| 0 <= j < values.len() implies #[trigger] values[j]
                    == Value::Null by {}
                assert(are_conditions(values));
                assert(!values.contains(Value::Boolean(true)));
                if texts.len() == 0 {
                    assert(!values.contains(Value::Null));
                    Truth::False
                } else {
                    assert(values[0] == Value::Null);
                    assert(values.contains(Value::Null));
                    Truth::Unknown
                }
            },
        },
        _ => {
            assert(false);
            Truth::Unknown
        },
    }
}

impl ColumnCondition {
    /// What the condition is on row `row` of the batch whose columns are `columns`.
    pub fn check<'a>(
        &self,
        columns: &'a Vec<ReadColumn<'a>>,
        row: u32,
        Ghost(rows): Ghost<Seq<Row>>,
        Ghost(types): Ghost<Seq<Type>>,
    ) -> (truth: Truth)
        requires
            are_columns_of(columns@, types, rows),
            fits_types(*self, types),
            row < rows.len(),
        ensures
            truth.value() == evaluate(self@, rows[row as int]),
        decreases self, 1nat,
    {
        match self {
            ColumnCondition::Compare { column, compare_type, constant } => {
                proof {
                    let values = rows[row as int];
                    let opened = columns@[*column as int];
                    comparison_is_of_the_column(values, *column, *compare_type, *constant);
                    assert(has_types(values, types));
                    assert(is_null_or_value(values, *column as int, types[*column as int]));
                    assert(is_opened_as(opened, types[*column as int]));
                    assert(is_compared_with(opened, *constant));
                    assert(opened.holds(rows, *column as int));
                    assert(opened.value_at(row as int) == values[*column as int]);
                    if let ComparedConstant::Decimal { scale, .. } = constant {
                        assert(has_scale(values, *column as int, *scale as int));
                    }
                }
                compare_value_of_row(&columns[*column], row, *compare_type, constant)
            },
            ColumnCondition::CompareWidened { column, precision, scale, compare_type, constant } => {
                proof {
                    let values = rows[row as int];
                    let opened = columns@[*column as int];
                    assert(has_types(values, types));
                    assert(is_null_or_value(values, *column as int, types[*column as int]));
                    widened_comparison_is_of_the_column(
                        values,
                        *column,
                        types[*column as int],
                        (*precision, *scale),
                        *compare_type,
                        *constant,
                    );
                    assert(is_opened_as(opened, types[*column as int]));
                    assert(is_compared_with(opened, *constant));
                    assert(opened.holds(rows, *column as int));
                    assert(opened.value_at(row as int) == values[*column as int]);
                    assert(has_scale(values, *column as int, *scale as int));
                }
                compare_value_of_row(&columns[*column], row, *compare_type, constant)
            },
            ColumnCondition::And(operands) => {
                proof {
                    condition_views_are_of_each(*operands, 0);
                    operands_fit_each(*operands, types, 0);
                }
                check_all(operands, columns, row, Ghost(rows), Ghost(types))
            },
            ColumnCondition::Or(operands) => {
                proof {
                    condition_views_are_of_each(*operands, 0);
                    operands_fit_each(*operands, types, 0);
                }
                check_any(operands, columns, row, Ghost(rows), Ghost(types))
            },
            ColumnCondition::TextIsOneOf { column, texts, hashes } => {
                proof {
                    let values = rows[row as int];
                    let opened = columns@[*column as int];
                    text_comparisons_are_of_the_column(values, *column, texts@);
                    assert(has_types(values, types));
                    assert(is_null_or_value(values, *column as int, types[*column as int]));
                    assert(is_opened_as(opened, types[*column as int]));
                    assert(opened is Text);
                    assert(opened.holds(rows, *column as int));
                    assert(opened.value_at(row as int) == values[*column as int]);
                }
                find_text_of_row(&columns[*column], row, texts, hashes)
            },
        }
    }

    /// Whether the condition is true on row `row` of the batch whose columns are `columns`.
    pub fn is_true_on<'a>(
        &self,
        columns: &'a Vec<ReadColumn<'a>>,
        row: u32,
        Ghost(rows): Ghost<Seq<Row>>,
        Ghost(types): Ghost<Seq<Type>>,
    ) -> (is_true: bool)
        requires
            are_columns_of(columns@, types, rows),
            fits_types(*self, types),
            row < rows.len(),
        ensures
            is_true == (evaluate(self@, rows[row as int]) == Value::Boolean(true)),
    {
        match self.check(columns, row, Ghost(rows), Ghost(types)) {
            Truth::True => true,
            _ => false,
        }
    }
}

/// `AND` of the operands on a row. It stops at the first that is false.
fn check_all<'a>(
    operands: &Vec<ColumnCondition>,
    columns: &'a Vec<ReadColumn<'a>>,
    row: u32,
    Ghost(rows): Ghost<Seq<Row>>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (truth: Truth)
    requires
        are_columns_of(columns@, types, rows),
        all_fit_types(operands@, types),
        row < rows.len(),
    ensures
        truth.value() == sql_semantics::sql::expression::and(
            evaluate_operands(condition_views(operands@), rows[row as int]),
        ),
    decreases operands,
{
    let ghost values = evaluate_operands(condition_views(operands@), rows[row as int]);
    let ghost mut null_at: Option<int> = None;
    let mut is_unknown = false;
    proof {
        operands_are_conditions(*operands, types, rows[row as int]);
    }
    for i in 0..operands.len()
        invariant
            are_columns_of(columns@, types, rows),
            all_fit_types(operands@, types),
            row < rows.len(),
            values == evaluate_operands(condition_views(operands@), rows[row as int]),
            are_conditions(values),
            forall|j: int| 0 <= j < i ==> #[trigger] values[j] != Value::Boolean(false),
            is_unknown == (null_at is Some),
            null_at matches Some(j) ==> 0 <= j < i && values[j] == Value::Null,
            null_at is None ==> forall|j: int| 0 <= j < i ==> #[trigger] values[j] != Value::Null,
    {
        assert(fits_types(operands@[i as int], types));
        let truth = operands[i].check(columns, row, Ghost(rows), Ghost(types));
        assert(condition_views(operands@)[i as int] == operands@[i as int]@);
        assert(truth.value() == values[i as int]);
        match truth {
            Truth::False => {
                assert(values.contains(Value::Boolean(false)));
                return Truth::False;
            },
            Truth::Unknown => {
                is_unknown = true;
                proof {
                    null_at = Some(i as int);
                }
            },
            Truth::True => {},
        }
    }
    proof {
        assert(!values.contains(Value::Boolean(false)));
        if let Some(j) = null_at {
            assert(values.contains(Value::Null));
        } else {
            assert(!values.contains(Value::Null));
        }
    }
    if is_unknown {
        Truth::Unknown
    } else {
        Truth::True
    }
}

/// `OR` of the operands on a row. It stops at the first that is true.
fn check_any<'a>(
    operands: &Vec<ColumnCondition>,
    columns: &'a Vec<ReadColumn<'a>>,
    row: u32,
    Ghost(rows): Ghost<Seq<Row>>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (truth: Truth)
    requires
        are_columns_of(columns@, types, rows),
        all_fit_types(operands@, types),
        row < rows.len(),
    ensures
        truth.value() == sql_semantics::sql::expression::or(
            evaluate_operands(condition_views(operands@), rows[row as int]),
        ),
    decreases operands,
{
    let ghost values = evaluate_operands(condition_views(operands@), rows[row as int]);
    let ghost mut null_at: Option<int> = None;
    let mut is_unknown = false;
    proof {
        operands_are_conditions(*operands, types, rows[row as int]);
    }
    for i in 0..operands.len()
        invariant
            are_columns_of(columns@, types, rows),
            all_fit_types(operands@, types),
            row < rows.len(),
            values == evaluate_operands(condition_views(operands@), rows[row as int]),
            are_conditions(values),
            forall|j: int| 0 <= j < i ==> #[trigger] values[j] != Value::Boolean(true),
            is_unknown == (null_at is Some),
            null_at matches Some(j) ==> 0 <= j < i && values[j] == Value::Null,
            null_at is None ==> forall|j: int| 0 <= j < i ==> #[trigger] values[j] != Value::Null,
    {
        assert(fits_types(operands@[i as int], types));
        let truth = operands[i].check(columns, row, Ghost(rows), Ghost(types));
        assert(condition_views(operands@)[i as int] == operands@[i as int]@);
        assert(truth.value() == values[i as int]);
        match truth {
            Truth::True => {
                assert(values.contains(Value::Boolean(true)));
                return Truth::True;
            },
            Truth::Unknown => {
                is_unknown = true;
                proof {
                    null_at = Some(i as int);
                }
            },
            Truth::False => {},
        }
    }
    proof {
        assert(!values.contains(Value::Boolean(true)));
        if let Some(j) = null_at {
            assert(values.contains(Value::Null));
        } else {
            assert(!values.contains(Value::Null));
        }
    }
    if is_unknown {
        Truth::Unknown
    } else {
        Truth::False
    }
}

/// A copy of the bytes of a text, for a condition to keep.
fn copy_text(bytes: &Vec<u8>) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy: Vec<u8> = Vec::with_capacity(bytes.len());
    for i in 0..bytes.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == bytes[j],
    {
        copy.push(bytes[i]);
    }
    assert(copy@ =~= bytes@);
    copy
}

/// The constant that `expression` is, if a column can be compared with it here.
fn compile_constant(expression: &ExecExpression) -> (compiled: Option<ComparedConstant>)
    ensures
        compiled matches Some(constant) ==> expression@ == Expression::Constant(constant@),
{
    match expression {
        ExecExpression::Constant(ExecValue::Integer(value)) => {
            if i64::MIN as i128 <= *value && *value <= i64::MAX as i128 {
                Some(ComparedConstant::Integer(*value as i64))
            } else {
                None
            }
        },
        ExecExpression::Constant(ExecValue::Date(days)) => Some(ComparedConstant::Date(*days)),
        ExecExpression::Constant(ExecValue::Decimal { digits, scale }) => Some(
            ComparedConstant::Decimal { digits: *digits, scale: *scale },
        ),
        ExecExpression::Text(bytes) => Some(ComparedConstant::Text(copy_text(bytes))),
        _ => None,
    }
}

/// Whether the values of a column of `column_type` can be compared with `constant`.
fn check_compared_type(constant: &ComparedConstant, column_type: &Type) -> (fits: bool)
    ensures
        fits == is_compared_with_type(*constant, *column_type),
{
    match (constant, column_type) {
        (ComparedConstant::Integer(_), Type::Int8) => true,
        (ComparedConstant::Integer(_), Type::Int16) => true,
        (ComparedConstant::Integer(_), Type::Int32) => true,
        (ComparedConstant::Integer(_), Type::Int64) => true,
        (ComparedConstant::Date(_), Type::Date) => true,
        (ComparedConstant::Decimal { scale, .. }, Type::Decimal { scale: column_scale, .. }) => *scale
            == *column_scale,
        (ComparedConstant::Text(_), Type::Utf8) => true,
        _ => false,
    }
}

/// Whether the decimals of a column of `column_type` have the scale `scale` and no more than
/// `precision` digits, and can be compared with `constant`.
fn check_widened_type(
    constant: &ComparedConstant,
    column_type: &Type,
    precision: u8,
    scale: u8,
) -> (fits: bool)
    ensures
        fits == is_widened_type(*constant, *column_type, precision, scale),
{
    match column_type {
        Type::Decimal { precision: column_precision, scale: column_scale } => {
            *column_precision <= precision && *column_scale >= 0 && *column_scale as u8 == scale
                && check_compared_type(constant, column_type)
        },
        _ => false,
    }
}

/// The comparison of a column, cast to decimals of `precision` digits and `scale`, with the
/// constant that `right` is, if the cast leaves the values of the column as they are.
fn compile_widened_comparison(
    column: usize,
    (precision, scale): (u8, u8),
    compare_type: CompareType,
    right: &ExecExpression,
    types: &Vec<Type>,
) -> (compiled: Option<ColumnCondition>)
    ensures
        compiled matches Some(condition) ==> {
            &&& condition@ == Expression::Compare {
                left: Box::new(
                    Expression::Cast {
                        input: Box::new(Expression::Column(column as int)),
                        target: NumberType::Decimal {
                            precision: precision as nat,
                            scale: scale as int,
                        },
                    },
                ),
                compare_type,
                right: Box::new(right@),
            }
            &&& fits_types(condition, types@)
        },
{
    let constant = match compile_constant(right) {
        Some(constant) => constant,
        None => {
            return None;
        },
    };
    if column < types.len() && check_widened_type(&constant, &types[column], precision, scale) {
        Some(ColumnCondition::CompareWidened { column, precision, scale, compare_type, constant })
    } else {
        None
    }
}

/// The column of `expression`, if it is `column = text`.
fn find_column_of_text_comparison(expression: &ExecExpression) -> (found: Option<usize>) {
    match expression {
        ExecExpression::Compare { left, right, .. } => {
            match (&**left, &**right) {
                (ExecExpression::Column(column), ExecExpression::Text(_)) => Some(*column),
                _ => None,
            }
        },
        _ => None,
    }
}

/// The text of `expression`, if it is `column = text` for this column.
fn copy_text_of_comparison(expression: &ExecExpression, column: usize) -> (found: Option<Vec<u8>>)
    ensures
        found matches Some(text) ==> expression@ == text_comparison(column, text@),
{
    match expression {
        ExecExpression::Compare { left, compare_type, right } => {
            match compare_type {
                CompareType::Equal => {},
                _ => {
                    return None;
                },
            }
            match (&**left, &**right) {
                (ExecExpression::Column(other), ExecExpression::Text(bytes)) => {
                    if *other != column {
                        return None;
                    }
                    proof {
                        assert(view_of(**left) == Expression::Column(column as int));
                        assert(view_of(**right) == Expression::Constant(Value::Text(bytes@)));
                        assert(expression@ == text_comparison(column, bytes@));
                    }
                    Some(copy_text(bytes))
                },
                _ => None,
            }
        },
        _ => None,
    }
}

/// The `OR` of `operands` as one check of a column of texts, if there are several operands and
/// each is `column = text` for the same column, which has texts.
fn compile_text_list(operands: &Vec<ExecExpression>, types: &Vec<Type>) -> (compiled: Option<
    ColumnCondition,
>)
    ensures
        compiled matches Some(condition) ==> condition@ == Expression::Or(
            expression_views(operands@),
        ) && fits_types(condition, types@),
{
    if operands.len() < 2 {
        return None;
    }
    let column = match find_column_of_text_comparison(&operands[0]) {
        Some(column) => column,
        None => {
            return None;
        },
    };
    if column >= types.len() {
        return None;
    }
    match &types[column] {
        Type::Utf8 => {},
        _ => {
            return None;
        },
    }
    let mut texts: Vec<Vec<u8>> = Vec::with_capacity(operands.len());
    let mut hashes: Vec<u64> = Vec::with_capacity(operands.len());
    for i in 0..operands.len()
        invariant
            texts.len() == i,
            hashes.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] hashes@[j] == hash_of_bytes(texts@[j]@),
            forall|j: int|
                0 <= j < i ==> (#[trigger] operands@[j])@ == text_comparison(column, texts@[j]@),
    {
        let text = match copy_text_of_comparison(&operands[i], column) {
            Some(text) => text,
            None => {
                return None;
            },
        };
        hashes.push(hash_bytes(text.as_slice()));
        texts.push(text);
    }
    let condition = ColumnCondition::TextIsOneOf { column, texts, hashes };
    proof {
        assert(text_comparisons(column, texts@) =~= expression_views(operands@));
        assert(condition@ == Expression::Or(expression_views(operands@)));
    }
    Some(condition)
}

/// `expression` as a condition on columns of `types`, if it is a comparison of a column with a
/// constant of the column's type, or an `AND` or `OR` of such.
fn compile_condition(expression: &ExecExpression, types: &Vec<Type>) -> (compiled: Option<
    ColumnCondition,
>)
    ensures
        compiled matches Some(condition) ==> condition@ == expression@ && fits_types(
            condition,
            types@,
        ),
    decreases expression, 1nat,
{
    match expression {
        ExecExpression::Compare { left, compare_type, right } => {
            let column = match &**left {
                ExecExpression::Column(column) => *column,
                ExecExpression::Cast { input, target } => {
                    return match (&**input, target) {
                        (
                            ExecExpression::Column(column),
                            ExecNumberType::Decimal { precision, scale },
                        ) => {
                            proof {
                                assert(view_of(**left) == Expression::Cast {
                                    input: Box::new(view_of(**input)),
                                    target: target@,
                                });
                                assert(view_of(**input) == Expression::Column(*column as int));
                            }
                            compile_widened_comparison(
                                *column,
                                (*precision, *scale),
                                *compare_type,
                                &**right,
                                types,
                            )
                        },
                        _ => None,
                    };
                },
                _ => {
                    return None;
                },
            };
            let constant = match compile_constant(right) {
                Some(constant) => constant,
                None => {
                    return None;
                },
            };
            if column < types.len() && check_compared_type(&constant, &types[column]) {
                let condition = ColumnCondition::Compare {
                    column,
                    compare_type: *compare_type,
                    constant,
                };
                proof {
                    assert(view_of(**left) == Expression::Column(column as int));
                    assert(view_of(**right) == Expression::Constant(constant@));
                    assert(condition@ == expression@);
                }
                Some(condition)
            } else {
                None
            }
        },
        ExecExpression::And(operands) => {
            match compile_operands(operands, types) {
                Some(compiled) => {
                    let condition = ColumnCondition::And(compiled);
                    proof {
                        views_are_of_each(*operands, 0);
                        condition_views_are_of_each(condition->And_0, 0);
                        operands_fit_each(condition->And_0, types@, 0);
                        assert(condition@ == expression@);
                        assert(fits_types(condition, types@));
                    }
                    Some(condition)
                },
                None => None,
            }
        },
        ExecExpression::Or(operands) => {
            match compile_text_list(operands, types) {
                Some(condition) => {
                    proof {
                        views_are_of_each(*operands, 0);
                        assert(condition@ == expression@);
                    }
                    return Some(condition);
                },
                None => {},
            }
            match compile_operands(operands, types) {
                Some(compiled) => {
                    let condition = ColumnCondition::Or(compiled);
                    proof {
                        views_are_of_each(*operands, 0);
                        condition_views_are_of_each(condition->Or_0, 0);
                        operands_fit_each(condition->Or_0, types@, 0);
                        assert(condition@ == expression@);
                        assert(fits_types(condition, types@));
                    }
                    Some(condition)
                },
                None => None,
            }
        },
        _ => None,
    }
}

/// Each of `operands` as a condition on columns of `types`, if each is one.
fn compile_operands(operands: &Vec<ExecExpression>, types: &Vec<Type>) -> (compiled: Option<
    Vec<ColumnCondition>,
>)
    ensures
        compiled matches Some(conditions) ==> {
            &&& condition_views(conditions@) == expression_views(operands@)
            &&& all_fit_types(conditions@, types@)
        },
    decreases operands,
{
    let mut conditions: Vec<ColumnCondition> = Vec::with_capacity(operands.len());
    for i in 0..operands.len()
        invariant
            conditions.len() == i,
            forall|j: int| 0 <= j < i ==> (#[trigger] conditions@[j])@ == operands@[j]@,
            all_fit_types(conditions@, types@),
    {
        match compile_condition(&operands[i], types) {
            Some(condition) => {
                conditions.push(condition);
            },
            None => {
                return None;
            },
        }
    }
    assert(condition_views(conditions@) =~= expression_views(operands@));
    Some(conditions)
}

/// The conditions of a filter on rows whose columns have `types`, each as a condition on
/// columns, if each of them is a comparison of a column with a constant of the column's type,
/// or an `AND` or `OR` of such. Otherwise nothing.
pub fn compile_conditions(conditions: &Vec<ExecExpression>, types: &Vec<Type>) -> (compiled: Option<
    Vec<ColumnCondition>,
>)
    ensures
        compiled matches Some(compiled) ==> {
            &&& condition_views(compiled@) == expression_views(conditions@)
            &&& all_fit_types(compiled@, types@)
        },
{
    compile_operands(conditions, types)
}

} // verus!
