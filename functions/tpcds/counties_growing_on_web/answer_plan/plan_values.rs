//! The constants of the plan that the operators read.

use super::sale_rows::QuarterChoice;
use crate::{accepts_constant_types, accepts_constants};
use arrow_array::RecordBatch;
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, has_scale, value_or_null};
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// An amount of money that a sum is compared with, in hundredths.
pub open spec fn floor_value(digits: i128) -> Value {
    Value::Decimal { digits: digits as int, scale: 2 }
}

/// What a sum is multiplied by, in ten-thousandths.
pub open spec fn factor_value(digits: i128) -> Value {
    Value::Decimal { digits: digits as int, scale: 4 }
}

/// What the operators read of the constants of the plan.
#[derive(Clone, Copy)]
pub struct PlanValues {
    /// The year and the quarters of the sales in stores.
    pub store: QuarterChoice,
    /// The same for the sales on the web.
    pub web: QuarterChoice,
    /// What a sum has to exceed for its growth to be calculated: on the web and in stores in the
    /// first quarter, and then in the second.
    pub floors: (i128, i128, i128, i128),
    /// What the later sum is multiplied by for the growth, in the same order.
    pub growth_factors: (i128, i128, i128, i128),
    /// What the later sum is multiplied by for each of the four ratios that are returned.
    pub ratio_factors: (i128, i128, i128, i128),
}

impl PlanValues {
    pub open spec fn is_right(&self, constants: Row) -> bool {
        &&& constants[0] == value_or_null(self.store.year)
        &&& constants[0] == self.store.year_value()
        &&& self.web.year == self.store.year
        &&& seq![constants[1], constants[2], constants[3]] == self.store.allowed_values()
        &&& seq![constants[4], constants[5], constants[6]] == self.web.allowed_values()
        &&& seq![constants[7], constants[8], constants[15]] == self.store.read_values()
        &&& seq![constants[9], constants[10], constants[16]] == self.web.read_values()
        &&& constants[11] == floor_value(self.floors.0)
        &&& constants[13] == floor_value(self.floors.1)
        &&& constants[17] == floor_value(self.floors.2)
        &&& constants[19] == floor_value(self.floors.3)
        &&& constants[12] == factor_value(self.growth_factors.0)
        &&& constants[14] == factor_value(self.growth_factors.1)
        &&& constants[18] == factor_value(self.growth_factors.2)
        &&& constants[20] == factor_value(self.growth_factors.3)
        &&& constants[21] == factor_value(self.ratio_factors.0)
        &&& constants[22] == factor_value(self.ratio_factors.1)
        &&& constants[23] == factor_value(self.ratio_factors.2)
        &&& constants[24] == factor_value(self.ratio_factors.3)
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
        let year = constants.read_column::<i32>(0).read(0);
        assert(value_or_null(year) == constants.rows()[0][0]);
        let values = PlanValues {
            store: QuarterChoice {
                year,
                allowed: (
                    read_integer(constants, 1),
                    read_integer(constants, 2),
                    read_integer(constants, 3),
                ),
                read: (
                    read_integer(constants, 7),
                    read_integer(constants, 8),
                    read_integer(constants, 15),
                ),
            },
            web: QuarterChoice {
                year,
                allowed: (
                    read_integer(constants, 4),
                    read_integer(constants, 5),
                    read_integer(constants, 6),
                ),
                read: (
                    read_integer(constants, 9),
                    read_integer(constants, 10),
                    read_integer(constants, 16),
                ),
            },
            floors: (
                read_floor(constants, 11),
                read_floor(constants, 13),
                read_floor(constants, 17),
                read_floor(constants, 19),
            ),
            growth_factors: (
                read_factor(constants, 12),
                read_factor(constants, 14),
                read_factor(constants, 18),
                read_factor(constants, 20),
            ),
            ratio_factors: (
                read_factor(constants, 21),
                read_factor(constants, 22),
                read_factor(constants, 23),
                read_factor(constants, 24),
            ),
        };
        proof {
            let row = constants.rows()[0];
            assert(seq![row[1], row[2], row[3]] =~= values.store.allowed_values());
            assert(seq![row[4], row[5], row[6]] =~= values.web.allowed_values());
            assert(seq![row[7], row[8], row[15]] =~= values.store.read_values());
            assert(seq![row[9], row[10], row[16]] =~= values.web.read_values());
        }
        values
    }
}

/// A constant that is an integer.
fn read_integer(constants: &RecordBatch, column: usize) -> (value: i32)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int32,
        constants.rows()[0][column as int] != Value::Null,
    ensures
        constants.rows()[0][column as int] == Value::Integer(value as int),
{
    let value = constants.read_column::<i32>(column).read(0);
    assert(value_or_null(value) == constants.rows()[0][column as int]);
    value.unwrap()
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
    floor.unwrap().digits
}

/// The digits of a constant that a sum is multiplied by.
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
    factor.unwrap().digits
}

} // verus!
