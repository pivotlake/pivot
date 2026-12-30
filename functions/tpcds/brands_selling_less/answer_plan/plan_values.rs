//! The values that the query gives, read once and copied for each worker.

use super::answers::find_year_before;
use super::plan_parts::int32_numbers;
use super::read_rows::digits_are_the_amount;
use super::sources::Query;
use super::tables::category_value;
use super::wanted::Wanted;
use super::year_flags::are_years_of;
use crate::{accepts_constant_types, accepts_constants};
use arrow_array::RecordBatch;
use planner::types::Type;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{
    ColumnValue, Decimal, has_scale, is_null_or, value_or_null,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::number::{NumberType, wrap_around};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The later year and the one before it, as the plan has them.
pub open spec fn years_of(constants: Row) -> Seq<Value> {
    seq![constants[1], find_year_before(constants[1])]
}

/// Whether the plan takes one from the later year, in both places where it finds the earlier
/// one.
pub open spec fn steps_are_one(constants: Row) -> bool {
    constants[8] == Value::Integer(1) && constants[9] == Value::Integer(1)
}

/// What the query asks for, of these items and dates, when this many workers add up.
pub open spec fn query_of(constants: Row, items: Rows, dates: Rows, worker_count: int) -> Query {
    Query {
        wanted: Wanted {
            items,
            dates,
            category: constants[0],
            years: years_of(constants),
            worker_count,
        },
        no_quantities: seq![constants[2], constants[4], constants[6]],
        no_amounts: seq![constants[3], constants[5], constants[7]],
        bound: constants[10],
    }
}

pub struct PlanValues {
    /// The category, or `None` if it is NULL.
    pub category: Option<Vec<u8>>,
    /// The later year and the one before it, or `None` if the later one is NULL.
    pub years: Option<(i32, i32)>,
    /// What stands for the quantity of a return that has none, for each kind of sale.
    pub no_quantities: (i32, i32, i32),
    /// The same for the amount, in hundredths.
    pub no_amounts: (i64, i64, i64),
    /// The ratio that the quantity of the later year has to be below.
    pub bound: f64,
    /// Whether all values could be read, and the plan takes one from the later year.
    pub can_be_answered: bool,
}

/// An amount in hundredths.
pub open spec fn amount_value(digits: i64) -> Value {
    Value::Decimal { digits: digits as int, scale: 2 }
}

impl PlanValues {
    pub open spec fn is_right(&self, constants: Row) -> bool {
        &&& constants[0] == category_value(self.category)
        &&& are_years_of(self.years, years_of(constants))
        &&& self.years matches Some(pair) ==> pair.0 != pair.1
        &&& constants[10] == Value::Float(self.bound)
        &&& self.can_be_answered ==> {
            &&& steps_are_one(constants)
            &&& constants[2] == Value::Integer(self.no_quantities.0 as int)
            &&& constants[4] == Value::Integer(self.no_quantities.1 as int)
            &&& constants[6] == Value::Integer(self.no_quantities.2 as int)
            &&& constants[3] == amount_value(self.no_amounts.0)
            &&& constants[5] == amount_value(self.no_amounts.1)
            &&& constants[7] == amount_value(self.no_amounts.2)
        }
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
        let ghost row = constants.rows()[0];
        let category = match constants.read_column::<&[u8]>(0).read(0) {
            Some(text) => Some(copy_text(text)),
            None => None,
        };
        let years = match constants.read_column::<i32>(1).read(0) {
            Some(later) => Some((later, find_earlier_year(later))),
            None => None,
        };
        let no_quantities = (
            constants.read_column::<i32>(2).read(0).unwrap(),
            constants.read_column::<i32>(4).read(0).unwrap(),
            constants.read_column::<i32>(6).read(0).unwrap(),
        );
        let bound = constants.read_column::<f64>(10).read(0).unwrap();
        let steps_are_one = is_one(constants, 8) && is_one(constants, 9);
        let amounts = (read_amount(constants, 3), read_amount(constants, 5), read_amount(constants, 7));
        assert(years_of(row).len() == 2);
        match amounts {
            (Some(first), Some(second), Some(third)) => PlanValues {
                category,
                years,
                no_quantities,
                no_amounts: (first, second, third),
                bound,
                can_be_answered: steps_are_one,
            },
            _ => PlanValues {
                category,
                years,
                no_quantities,
                no_amounts: (0, 0, 0),
                bound,
                can_be_answered: false,
            },
        }
    }

    /// The same values, for another worker.
    pub fn copy(&self, Ghost(constants): Ghost<Row>) -> (copy: Self)
        requires
            self.is_right(constants),
        ensures
            copy.is_right(constants),
            copy.years == self.years,
            copy.can_be_answered == self.can_be_answered,
            copy.bound == self.bound,
            copy.no_quantities == self.no_quantities,
            copy.no_amounts == self.no_amounts,
    {
        let category = match &self.category {
            Some(text) => Some(copy_bytes(text)),
            None => None,
        };
        PlanValues {
            category,
            years: self.years,
            no_quantities: self.no_quantities,
            no_amounts: self.no_amounts,
            bound: self.bound,
            can_be_answered: self.can_be_answered,
        }
    }
}

/// The year before `later`, as the plan finds it: there is no overflow, but the year before
/// the smallest number is the largest one.
fn find_earlier_year(later: i32) -> (earlier: i32)
    ensures
        find_year_before(Value::Integer(later as int)) == Value::Integer(earlier as int),
        earlier != later,
{
    let earlier = if later == i32::MIN {
        i32::MAX
    } else {
        later - 1
    };
    proof {
        let exact = later as int - 1;
        let distance = exact - i32::MIN as int;
        assert(i32::MAX as int - i32::MIN as int + 1 == 0x1_0000_0000);
        assert(distance % 0x1_0000_0000 == earlier as int - i32::MIN as int) by {
            if later == i32::MIN {
                assert(distance == -1);
                assert((-1int) % 0x1_0000_0000 == 0xFFFF_FFFF) by (compute);
            } else {
                vstd::arithmetic::div_mod::lemma_small_mod(distance as nat, 0x1_0000_0000);
            }
        }
        assert(wrap_around(exact, i32::MIN as int, i32::MAX as int) == earlier as int);
        assert(int32_numbers() == NumberType::Integer {
            smallest: i32::MIN as int,
            largest: i32::MAX as int,
        });
    }
    earlier
}

fn copy_text(text: &[u8]) -> (copy: Vec<u8>)
    ensures
        copy@ == text@,
{
    let mut copy = Vec::with_capacity(text.len());
    for i in 0..text.len()
        invariant
            copy@ == text@.take(i as int),
    {
        copy.push(text[i]);
        assert(text@.take(i + 1) =~= text@.take(i as int).push(text@[i as int]));
    }
    assert(text@.take(text@.len() as int) =~= text@);
    copy
}

fn copy_bytes(text: &Vec<u8>) -> (copy: Vec<u8>)
    ensures
        copy@ == text@,
{
    let mut copy = Vec::with_capacity(text.len());
    for i in 0..text.len()
        invariant
            copy@ == text@.take(i as int),
    {
        copy.push(text[i]);
        assert(text@.take(i + 1) =~= text@.take(i as int).push(text@[i as int]));
    }
    assert(text@.take(text@.len() as int) =~= text@);
    copy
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

/// The hundredths of a constant that is an amount, or `None` if pivot cannot read them.
fn read_amount(constants: &RecordBatch, column: usize) -> (digits: Option<i64>)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == (Type::Decimal { precision: 7, scale: 2 }),
        is_null_or::<Decimal>(constants.rows()[0], column as int),
        has_scale(constants.rows()[0], column as int, 2),
        constants.rows()[0][column as int] != Value::Null,
    ensures
        digits matches Some(digits) ==> constants.rows()[0][column as int] == amount_value(digits),
{
    let ghost row = constants.rows()[0];
    match constants.reinterpret_column(column, Type::Int64) {
        Ok(with_digits) => {
            let digits = with_digits.read_column::<i64>(column).read(0);
            proof {
                let stored = reinterpret(
                    row[column as int],
                    Type::Decimal { precision: 7, scale: 2 },
                    Type::Int64,
                );
                assert(with_digits.rows().len() == 1);
                assert(with_digits.rows()[0] == row.update(column as int, stored));
                assert(with_digits.rows()[0][column as int] == stored);
                assert(with_digits.rows()[0][column as int] == value_or_null(digits));
                digits_are_the_amount(row, column as int, digits);
            }
            digits
        },
        Err(_) => None,
    }
}

} // verus!
