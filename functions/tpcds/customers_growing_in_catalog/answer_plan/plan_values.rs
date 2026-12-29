//! The constants of the plan that the operators read, and the check that the others are as the
//! query writes them.

use super::six_families::{are_plan_constants, kinds_fit, steps_fit};
use super::year_lookup::are_years_of;
use crate::{accepts_constant_types, accepts_constants};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::sql::number::wrap_around;
use sql_semantics::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
pub struct PlanValues {
    /// Whether the plan adds one to the first year wherever it adds to it.
    pub steps_fit: bool,
    /// Whether the kinds of sale are where the query has them.
    pub kinds_fit: bool,
    /// Whether each of the three conditions on the first year in stores is for sales in stores.
    pub store_first_kinds: (bool, bool, bool),
    /// The same for the three conditions on the second year in stores.
    pub store_later_kinds: (bool, bool, bool),
    /// Whether each of the two conditions on the first year by catalog is for sales by catalog.
    pub catalog_first_kinds: (bool, bool),
    /// The same for the three conditions on the second year by catalog.
    pub catalog_later_kinds: (bool, bool, bool),
    /// Whether each of the two conditions on the first year on the web is for sales on the web.
    pub web_first_kinds: (bool, bool),
    /// The same for the three conditions on the second year on the web.
    pub web_later_kinds: (bool, bool, bool),
    /// The first of the two years, or `None` if it is NULL.
    pub first_year: Option<i32>,
    /// What the total of the first year in stores has to exceed for one of its rows to be read.
    pub store_floors: (f64, f64, f64),
    /// The same for the first year by catalog.
    pub catalog_floors: (f64, f64),
    /// The same for the first year on the web.
    pub web_floors: (f64, f64),
    /// What the totals of the first year have to exceed for the customer to be compared.
    pub first_store_floor: f64,
    pub first_catalog_floor: f64,
    pub first_web_floor: f64,
    /// What the totals of the first year have to exceed for the growth to have a value: by
    /// catalog when it is compared with stores, in stores, by catalog when it is compared with
    /// the web, and on the web.
    pub catalog_floor_for_stores: f64,
    pub store_growth_floor: f64,
    pub catalog_floor_for_web: f64,
    pub web_growth_floor: f64,
    /// What the amounts of each kind of sale are divided by.
    pub divisors: (f64, f64, f64),
}

impl PlanValues {
    pub open spec fn is_right(&self, constants: Row) -> bool {
        &&& self.steps_fit ==> steps_fit(constants)
        &&& self.kinds_fit ==> kinds_fit(constants)
        &&& self.store_first_kinds.0 == (constants[5] == constants[2])
        &&& self.store_first_kinds.1 == (constants[9] == constants[2])
        &&& self.store_first_kinds.2 == (constants[13] == constants[2])
        &&& self.store_later_kinds.0 == (constants[7] == constants[2])
        &&& self.store_later_kinds.1 == (constants[11] == constants[2])
        &&& self.store_later_kinds.2 == (constants[15] == constants[2])
        &&& self.catalog_first_kinds.0 == (constants[22] == constants[17])
        &&& self.catalog_first_kinds.1 == (constants[26] == constants[17])
        &&& self.catalog_later_kinds.0 == (constants[20] == constants[17])
        &&& self.catalog_later_kinds.1 == (constants[24] == constants[17])
        &&& self.catalog_later_kinds.2 == (constants[28] == constants[17])
        &&& self.web_first_kinds.0 == (constants[35] == constants[30])
        &&& self.web_first_kinds.1 == (constants[39] == constants[30])
        &&& self.web_later_kinds.0 == (constants[33] == constants[30])
        &&& self.web_later_kinds.1 == (constants[37] == constants[30])
        &&& self.web_later_kinds.2 == (constants[41] == constants[30])
        &&& constants[0] == value_or_null(self.first_year)
        &&& constants[4] == Value::Float(self.store_floors.0)
        &&& constants[8] == Value::Float(self.store_floors.1)
        &&& constants[12] == Value::Float(self.store_floors.2)
        &&& constants[21] == Value::Float(self.catalog_floors.0)
        &&& constants[25] == Value::Float(self.catalog_floors.1)
        &&& constants[34] == Value::Float(self.web_floors.0)
        &&& constants[38] == Value::Float(self.web_floors.1)
        &&& constants[44] == Value::Float(self.first_store_floor)
        &&& constants[46] == Value::Float(self.first_catalog_floor)
        &&& constants[52] == Value::Float(self.first_web_floor)
        &&& constants[50] == Value::Float(self.catalog_floor_for_stores)
        &&& constants[51] == Value::Float(self.store_growth_floor)
        &&& constants[56] == Value::Float(self.catalog_floor_for_web)
        &&& constants[57] == Value::Float(self.web_growth_floor)
        &&& constants[1] == Value::Float(self.divisors.0)
        &&& constants[16] == Value::Float(self.divisors.1)
        &&& constants[29] == Value::Float(self.divisors.2)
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
        let steps_fit = is_one(constants, 6) && is_one(constants, 10) && is_one(constants, 14)
            && is_one(constants, 19) && is_one(constants, 23) && is_one(constants, 27) && is_one(
            constants,
            32,
        ) && is_one(constants, 36) && is_one(constants, 40) && is_one(constants, 42) && is_one(
            constants,
            48,
        ) && is_one(constants, 54);
        let is_store = has_same_text(constants, 3, 2) && has_same_text(constants, 43, 2)
            && has_same_text(constants, 45, 2);
        let is_catalog = has_same_text(constants, 18, 17) && has_same_text(constants, 47, 17)
            && has_same_text(constants, 49, 17);
        let is_web = has_same_text(constants, 31, 30) && has_same_text(constants, 53, 30)
            && has_same_text(constants, 55, 30);
        let kinds_differ = !has_same_text(constants, 2, 17) && !has_same_text(constants, 2, 30)
            && !has_same_text(constants, 17, 30);
        let first_year = constants.read_column::<i32>(0).read(0);
        PlanValues {
            steps_fit,
            kinds_fit: is_store && is_catalog && is_web && kinds_differ,
            store_first_kinds: (
                has_same_text(constants, 5, 2),
                has_same_text(constants, 9, 2),
                has_same_text(constants, 13, 2),
            ),
            store_later_kinds: (
                has_same_text(constants, 7, 2),
                has_same_text(constants, 11, 2),
                has_same_text(constants, 15, 2),
            ),
            catalog_first_kinds: (
                has_same_text(constants, 22, 17),
                has_same_text(constants, 26, 17),
            ),
            catalog_later_kinds: (
                has_same_text(constants, 20, 17),
                has_same_text(constants, 24, 17),
                has_same_text(constants, 28, 17),
            ),
            web_first_kinds: (has_same_text(constants, 35, 30), has_same_text(constants, 39, 30)),
            web_later_kinds: (
                has_same_text(constants, 33, 30),
                has_same_text(constants, 37, 30),
                has_same_text(constants, 41, 30),
            ),
            first_year,
            store_floors: (
                read_float(constants, 4),
                read_float(constants, 8),
                read_float(constants, 12),
            ),
            catalog_floors: (read_float(constants, 21), read_float(constants, 25)),
            web_floors: (read_float(constants, 34), read_float(constants, 38)),
            first_store_floor: read_float(constants, 44),
            first_catalog_floor: read_float(constants, 46),
            first_web_floor: read_float(constants, 52),
            catalog_floor_for_stores: read_float(constants, 50),
            store_growth_floor: read_float(constants, 51),
            catalog_floor_for_web: read_float(constants, 56),
            web_growth_floor: read_float(constants, 57),
            divisors: (
                read_float(constants, 1),
                read_float(constants, 16),
                read_float(constants, 29),
            ),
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

/// A constant that is a float.
fn read_float(constants: &RecordBatch, column: usize) -> (float: f64)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Float64,
        constants.rows()[0][column as int] != Value::Null,
    ensures
        constants.rows()[0][column as int] == Value::Float(float),
{
    let float = constants.read_column::<f64>(column).read(0);
    assert(value_or_null(float) == constants.rows()[0][column as int]);
    match float {
        Some(float) => float,
        None => 0.0,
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
