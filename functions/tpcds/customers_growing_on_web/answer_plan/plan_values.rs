//! The constants of the plan that the operators read, and the check that the others are as the
//! query writes them.

use super::conditions::{year_after, year_after_is_the_following};
use super::growing_customers::{are_plan_constants, is_floor, kinds_fit, steps_fit};
use super::year_lookup::are_years_of;
use crate::{accepts_constant_types, accepts_constants};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, has_scale, value_or_null};
use sql_semantics::sql::number::wrap_around;
use sql_semantics::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// An amount of money that a total is compared with, in hundredths.
pub open spec fn floor_value(digits: i128) -> Value {
    Value::Decimal { digits: digits as int, scale: 2 }
}

/// What a total is multiplied by, in ten-thousandths.
pub open spec fn factor_value(digits: i128) -> Value {
    Value::Decimal { digits: digits as int, scale: 4 }
}

#[derive(Clone, Copy)]
pub struct PlanValues {
    /// Whether the plan adds one to the first year wherever it adds to it.
    pub steps_fit: bool,
    /// Whether the kinds of sale are where the query has them.
    pub kinds_fit: bool,
    /// Whether each of the two conditions on the first year in stores is for sales in stores.
    pub store_first_kinds: (bool, bool),
    /// The same for the two conditions on the second year in stores.
    pub store_later_kinds: (bool, bool),
    /// Whether the condition on the first year on the web is for sales on the web.
    pub web_first_kind: bool,
    /// The same for the two conditions on the second year on the web.
    pub web_later_kinds: (bool, bool),
    /// The first of the two years, or `None` if it is NULL.
    pub first_year: Option<i32>,
    /// What the total of the first year in stores has to exceed for one of its rows to be read.
    pub store_floors: (i128, i128),
    /// The same for the first year on the web.
    pub web_floor: i128,
    /// What the totals of the first year have to exceed for the customer to be compared.
    pub first_store_floor: i128,
    pub first_web_floor: i128,
    /// What they have to exceed for the growth to be calculated.
    pub web_growth_floor: i128,
    pub store_growth_floor: i128,
    /// What the totals of the second year are multiplied by, in ten-thousandths.
    pub web_factor: i128,
    pub store_factor: i128,
    /// What the growth is if it is not calculated.
    pub web_growth_otherwise: f64,
    pub store_growth_otherwise: f64,
}

impl PlanValues {
    pub open spec fn is_right(&self, constants: Row) -> bool {
        &&& self.steps_fit ==> steps_fit(constants)
        &&& self.kinds_fit ==> kinds_fit(constants)
        &&& self.store_first_kinds.0 == (constants[4] == constants[1])
        &&& self.store_first_kinds.1 == (constants[8] == constants[1])
        &&& self.store_later_kinds.0 == (constants[6] == constants[1])
        &&& self.store_later_kinds.1 == (constants[10] == constants[1])
        &&& self.web_first_kind == (constants[16] == constants[11])
        &&& self.web_later_kinds.0 == (constants[14] == constants[11])
        &&& self.web_later_kinds.1 == (constants[18] == constants[11])
        &&& constants[0] == value_or_null(self.first_year)
        &&& constants[3] == floor_value(self.store_floors.0)
        &&& constants[7] == floor_value(self.store_floors.1)
        &&& constants[15] == floor_value(self.web_floor)
        &&& constants[21] == floor_value(self.first_store_floor)
        &&& constants[23] == floor_value(self.first_web_floor)
        &&& constants[27] == floor_value(self.web_growth_floor)
        &&& constants[30] == floor_value(self.store_growth_floor)
        &&& constants[28] == factor_value(self.web_factor)
        &&& constants[31] == factor_value(self.store_factor)
        &&& constants[29] == Value::Float(self.web_growth_otherwise)
        &&& constants[32] == Value::Float(self.store_growth_otherwise)
    }

    /// Reads the constants.
    pub fn read(constants: &RecordBatch) -> (values: Self)
        requires
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
        ensures
            values.is_right(constants.rows()[0]),
    {
        let steps_fit = is_one(constants, 5) && is_one(constants, 9) && is_one(constants, 13)
            && is_one(constants, 17) && is_one(constants, 19) && is_one(constants, 25);
        let is_store = has_same_text(constants, 2, 1) && has_same_text(constants, 20, 1)
            && has_same_text(constants, 22, 1);
        let is_web = has_same_text(constants, 12, 11) && has_same_text(constants, 24, 11)
            && has_same_text(constants, 26, 11);
        let kinds_differ = !has_same_text(constants, 1, 11);
        let first_year = constants.read_column::<i32>(0).read(0);
        let web_growth_otherwise = constants.read_column::<f64>(29).read(0);
        let store_growth_otherwise = constants.read_column::<f64>(32).read(0);
        assert(value_or_null(web_growth_otherwise) == constants.rows()[0][29]);
        assert(value_or_null(store_growth_otherwise) == constants.rows()[0][32]);
        PlanValues {
            steps_fit,
            kinds_fit: is_store && is_web && kinds_differ,
            store_first_kinds: (has_same_text(constants, 4, 1), has_same_text(constants, 8, 1)),
            store_later_kinds: (has_same_text(constants, 6, 1), has_same_text(constants, 10, 1)),
            web_first_kind: has_same_text(constants, 16, 11),
            web_later_kinds: (has_same_text(constants, 14, 11), has_same_text(constants, 18, 11)),
            first_year,
            store_floors: (read_floor(constants, 3), read_floor(constants, 7)),
            web_floor: read_floor(constants, 15),
            first_store_floor: read_floor(constants, 21),
            first_web_floor: read_floor(constants, 23),
            web_growth_floor: read_floor(constants, 27),
            store_growth_floor: read_floor(constants, 30),
            web_factor: read_factor(constants, 28),
            store_factor: read_factor(constants, 31),
            web_growth_otherwise: match web_growth_otherwise {
                Some(otherwise) => otherwise,
                None => 0.0,
            },
            store_growth_otherwise: match store_growth_otherwise {
                Some(otherwise) => otherwise,
                None => 0.0,
            },
        }
    }
}

/// Whether the constant is the integer 1.
fn is_one(constants: &RecordBatch, column: usize) -> (is_one: bool)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int32,
    ensures
        is_one == (constants.rows()[0][column as int] == Value::Integer(1)),
{
    match constants.read_column::<i32>(column).read(0) {
        Some(value) => value == 1,
        None => false,
    }
}

/// Whether two constants are the same text.
fn has_same_text(constants: &RecordBatch, column: usize, other: usize) -> (is_same: bool)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        other < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Utf8,
        constants.column_types()[other as int] == Type::Utf8,
    ensures
        is_same == (constants.rows()[0][column as int] == constants.rows()[0][other as int]),
{
    let texts = constants.read_column::<&[u8]>(column);
    let others = constants.read_column::<&[u8]>(other);
    match (texts.read(0), others.read(0)) {
        (Some(text), Some(other_text)) => are_same_bytes(text, other_text),
        (None, None) => true,
        _ => false,
    }
}

fn are_same_bytes(first: &[u8], second: &[u8]) -> (are_same: bool)
    ensures
        are_same == (first@ == second@),
{
    if first.len() != second.len() {
        return false;
    }
    for i in 0..first.len()
        invariant
            first.len() == second.len(),
            forall|j: int| 0 <= j < i ==> first[j] == second[j],
    {
        if first[i] != second[i] {
            return false;
        }
    }
    assert(first@ =~= second@);
    true
}

/// The digits of a constant that is an amount of money.
fn read_floor(constants: &RecordBatch, column: usize) -> (digits: i128)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == (Type::Decimal { precision: 38, scale: 2 }),
        constants.rows()[0][column as int] != Value::Null,
        has_scale(constants.rows()[0], column as int, 2),
    ensures
        constants.rows()[0][column as int] == floor_value(digits),
{
    let floor = constants.read_column::<Decimal>(column).read(0);
    assert(value_or_null(floor) == constants.rows()[0][column as int]);
    match floor {
        Some(floor) => floor.digits,
        None => 0,
    }
}

/// The digits of a constant that a total is multiplied by.
fn read_factor(constants: &RecordBatch, column: usize) -> (digits: i128)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == (Type::Decimal { precision: 38, scale: 4 }),
        constants.rows()[0][column as int] != Value::Null,
        has_scale(constants.rows()[0], column as int, 4),
    ensures
        constants.rows()[0][column as int] == factor_value(digits),
{
    let factor = constants.read_column::<Decimal>(column).read(0);
    assert(value_or_null(factor) == constants.rows()[0][column as int]);
    match factor {
        Some(factor) => factor.digits,
        None => 0,
    }
}

/// What pivot says about the constants is what the proofs about the plan need.
pub proof fn accepted_constants_are_plan_constants(constants: Row)
    requires
        accepts_constants(constants),
    ensures
        are_plan_constants(constants),
{
}

/// The two years, or `None` if the first one is NULL.
pub fn find_years(first_year: Option<i32>, step: i32) -> (years: Option<(i32, i32)>)
    ensures
        are_years_of(years, value_or_null(first_year), Value::Integer(step as int)),
{
    let Some(first) = first_year else {
        return None;
    };
    let exact = first as i64 + step as i64;
    let second = if exact > i32::MAX as i64 {
        exact - 0x1_0000_0000
    } else if exact < i32::MIN as i64 {
        exact + 0x1_0000_0000
    } else {
        exact
    };
    proof {
        let (smallest, largest) = (i32::MIN as int, i32::MAX as int);
        assert(largest - smallest + 1 == 0x1_0000_0000);
        let distance = exact as int - smallest;
        if exact > i32::MAX as i64 {
            assert(distance % 0x1_0000_0000 == distance - 0x1_0000_0000);
        } else if exact < i32::MIN as i64 {
            assert(distance % 0x1_0000_0000 == distance + 0x1_0000_0000);
        } else {
            assert(distance % 0x1_0000_0000 == distance);
        }
        assert(wrap_around(exact as int, smallest, largest) == second as int);
    }
    Some((first, second as i32))
}

} // verus!
