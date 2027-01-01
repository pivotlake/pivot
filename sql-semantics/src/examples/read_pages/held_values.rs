//! The types that the values of a column are written as, and how each is made of the bits in a
//! file.
//!
//! A date, a point in time and a decimal are read as the integers that Arrow holds for them.

use crate::calculations::find_power_of_ten;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::{HasColumnType, has_digits, is_narrow_decimal};
#[cfg(verus_only)]
use crate::pipeline::column_value::ColumnValue;
use crate::pipeline::new_column::{
    ArrowNumber, create_column, create_column_with_nulls, create_decimal_column, reinterpret_values,
};
#[cfg(verus_only)]
use crate::pipeline::new_column::{has_mark, most_digits, values_or_nulls};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::pipeline::stored_integer::{can_be_reinterpreted, reinterpret};
use crate::scan::decoding::signed_numbers::add_long_to_size;
#[cfg(verus_only)]
use crate::scan::decoding::signed_numbers::is_long_within;
use crate::scan::numbers_in_place::NumbersInPlace;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    plain_value, value_of_32_bits, value_of_64_bits, value_of_digits,
};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
#[cfg(verus_only)]
use crate::sql::float::{float_of_bits, single_of_bits};
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::ArrayRef;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The type of the values that a column of type `column_type` is read as.
pub open spec fn held_type(column_type: Type) -> Type {
    match column_type {
        Type::Date => Type::Int32,
        Type::Timestamp | Type::TimestampTz => Type::Int64,
        Type::Decimal { .. } => if is_narrow_decimal(column_type) {
            Type::Int64
        } else {
            Type::Int128
        },
        _ => column_type,
    }
}

/// What `held` becomes when the column gets its own type.
pub open spec fn read_held(held: Value, column_type: Type) -> Value {
    reinterpret(held, held_type(column_type), column_type)
}

/// Whether a column of type `column_type` can have what `held` stands for. Only a decimal can have
/// too many digits.
pub open spec fn fits(held: Value, column_type: Type) -> bool {
    match held {
        Value::Integer(digits) if column_type is Decimal || column_type is Int128 => has_digits(
            digits,
            most_digits(column_type),
        ),
        _ => true,
    }
}

/// Whether `held` stands for the value `stored`, which is only known if it fits.
pub open spec fn is_stored_as(stored: Option<Value>, held: Value, column_type: Type) -> bool {
    fits(held, column_type) ==> stored == Some(read_held(held, column_type))
}

/// What a column has for a row.
pub trait ValueInColumn: Copy + Sized {
    /// The value of the row in a column of type `column_type`, if it can have this one. A longer
    /// text is in one of `buffers`.
    spec fn value_in(self, column_type: Type, buffers: Seq<Seq<u8>>) -> Option<Value>;

    /// Whether a row without a value can have this.
    spec fn can_be_unmarked(self, buffers: Seq<Seq<u8>>) -> bool;

    /// Whether the values of a column of type `column_type` are read as this type.
    spec fn is_for(column_type: Type) -> bool;
}

/// The value with these bits, if a value of the physical type has 32 of them.
pub open spec fn value_of_short(
    bits: u32,
    physical_type: PhysicalType,
    column_type: Type,
) -> Option<Value> {
    match physical_type {
        PhysicalType::Int32 => value_of_32_bits(bits, column_type),
        PhysicalType::Float if column_type is Float32 => Some(Value::Real(single_of_bits(bits))),
        _ => None,
    }
}

/// The same for 64 bits.
pub open spec fn value_of_long(
    bits: u64,
    physical_type: PhysicalType,
    column_type: Type,
) -> Option<Value> {
    match physical_type {
        PhysicalType::Int64 => value_of_64_bits(bits, column_type),
        PhysicalType::Double if column_type is Float64 => Some(Value::Float(float_of_bits(bits))),
        _ => None,
    }
}

/// A page does not have numbers in the form of the shorter types.
fn find_none<T>(buffer: &Bytes, count: usize) -> (none: Option<NumbersInPlace<T>>)
    ensures
        none is None,
{
    None
}

/// A type that columns of numbers are read as.
pub trait HeldNumber: Copy + Sized {
    /// The SQL value this is.
    spec fn held(self) -> Value;

    /// Whether the values of a column of type `column_type` are read as this type.
    spec fn is_number_for(column_type: Type) -> bool;

    /// Whether a column of `column_type` is read as this type, and each of its values is stored as
    /// one of 32 bits.
    spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool;

    /// The same for values of 64 bits.
    spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool;

    fn is_short(physical_type: PhysicalType, column_type: &Type) -> (is_short: bool)
        ensures
            is_short == Self::is_short_in(physical_type, *column_type),
            is_short ==> physical_type is Int32 || physical_type is Float,
    ;

    fn is_long(physical_type: PhysicalType, column_type: &Type) -> (is_long: bool)
        ensures
            is_long == Self::is_long_in(physical_type, *column_type),
            is_long ==> physical_type is Int64 || physical_type is Double,
    ;

    fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> (value: Self)
        requires
            Self::is_short_in(stored@.0, stored@.1),
        ensures
            is_stored_as(value_of_short(bits, stored@.0, stored@.1), value.held(), stored@.1),
    ;

    fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> (value: Self)
        requires
            Self::is_long_in(stored@.0, stored@.1),
        ensures
            is_stored_as(value_of_long(bits, stored@.0, stored@.1), value.held(), stored@.1),
            forall|size: u64|
                is_long_within(bits as i64, size) ==> #[trigger] value.is_within(size),
    ;

    /// The first `count` numbers in `buffer` where they are, if a page has them in the form of this
    /// type, and there is none that does not fit in the column.
    fn find_numbers_in_place(
        buffer: &Bytes,
        count: usize,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> (found: Option<NumbersInPlace<Self>>)
        ensures
            found matches Some(numbers) ==> {
                &&& numbers.values().len() == count
                &&& forall|i: int|
                    0 <= i < count ==> {
                        let held = (#[trigger] numbers.values()[i]).held();
                        let bytes = buffer_bytes(*buffer);
                        &&& fits(held, *column_type)
                        &&& plain_value(bytes, physical_type, *column_type, i as nat) == Some(
                            read_held(held, *column_type),
                        )
                    }
            },
    ;

    /// Whether a column of `column_type` is read as this type, and its values can be stored as the
    /// bytes of their digits.
    spec fn are_digits_in(column_type: Type) -> bool;

    fn are_digits(column_type: &Type) -> (are_digits: bool)
        ensures
            are_digits == Self::are_digits_in(*column_type),
    ;

    /// The value of a decimal column with these digits, if there is one.
    fn of_digits(digits: i128, column_type: Ghost<Type>) -> (value: Option<Self>)
        requires
            Self::are_digits_in(column_type@),
        ensures
            value matches Some(value) ==> is_stored_as(
                value_of_digits(digits as int, column_type@),
                value.held(),
                column_type@,
            ),
    ;

    /// Whether the number is not much further away from zero than `size`. This is what the numbers
    /// of a decimal column are checked for while they are read.
    spec fn is_within(self, size: u64) -> bool;

    proof fn all_are_within_the_largest(self)
        ensures
            self.is_within(u64::MAX),
    ;

    proof fn is_within_a_larger_one(self, size: u64, larger: u64)
        requires
            self.is_within(size),
            size <= larger,
        ensures
            self.is_within(larger),
    ;

    /// Makes `size` large enough for this number too.
    fn add_to_size(self, size: u64) -> (larger: u64)
        ensures
            self.is_within(larger),
            forall|other: Self| #[trigger]
                other.is_within(size) ==> other.is_within(larger),
    ;

    /// Whether each number within `size` surely fits in the column. If not, `do_fit` can say more.
    fn do_sizes_fit(size: u64, column_type: &Type) -> (do_fit: bool)
        requires
            Self::is_number_for(*column_type),
        ensures
            do_fit ==> forall|number: Self| #[trigger]
                number.is_within(size) ==> fits(number.held(), *column_type),
    ;

    /// Whether each of `numbers` fits in the column. Only a decimal has less digits than its
    /// integer has room for.
    fn do_fit(numbers: &[Self], column_type: &Type) -> (do_fit: bool)
        requires
            Self::is_number_for(*column_type),
        ensures
            do_fit ==> forall|i: int|
                0 <= i < numbers.len() ==> fits((#[trigger] numbers[i]).held(), *column_type),
    ;

    /// What a row without a value has.
    fn create_number_zero() -> Self;

    fn create_number_column(
        numbers: SlabColumn<Self>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            Self::is_number_for(*column_type),
            0 < numbers.values().len() <= u32::MAX,
            marks matches Some(marks) ==> numbers.values().len() == marks.values().len(),
            forall|row: int|
                0 <= row < numbers.values().len() && has_mark(marks, row) ==> fits(
                    (#[trigger] numbers.values()[row]).held(),
                    *column_type,
                ),
        ensures
            result matches Ok(column) ==> {
                &&& column.values() == values_or_nulls(
                    numbers.values().map_values(
                        |number: Self| read_held(number.held(), *column_type),
                    ),
                    marks,
                )
                &&& column.column_type() == *column_type
            },
    ;
}

/// A column of numbers or times that Arrow holds as these `numbers`.
fn create_column_of<T: Copy + ArrowNumber<'static>>(
    numbers: SlabColumn<T>,
    marks: Option<BitmapBuilder>,
    column_type: &Type,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        T::column_type() == held_type(*column_type),
        can_be_reinterpreted(held_type(*column_type), *column_type),
        0 < numbers.values().len() <= u32::MAX,
        marks matches Some(marks) ==> numbers.values().len() == marks.values().len(),
    ensures
        result matches Ok(column) ==> {
            &&& column.values() == values_or_nulls(
                numbers.values().map_values(|number: T| read_held(number.sql_value(), *column_type)),
                marks,
            )
            &&& column.column_type() == *column_type
        },
{
    let ghost expected = values_or_nulls(
        numbers.values().map_values(|number: T| read_held(number.sql_value(), *column_type)),
        marks,
    );
    let ghost held_values = values_or_nulls(
        numbers.values().map_values(|number: T| number.sql_value()),
        marks,
    );
    let held = match marks {
        Some(marks) => create_column_with_nulls(numbers, marks),
        None => create_column(numbers, None),
    };
    proof {
        assert(held.values() =~= held_values);
    }
    let column = reinterpret_values(&held, column_type)?;
    proof {
        assert(column.values() =~= expected);
    }
    Ok(column)
}

} // verus!
/// Integers whose values are stored with 32 bits.
macro_rules! hold_short_integers {
    ($(($integer:ident: $($type:pat_param)|+, $find:expr),)+) => {
        $(verus! {

        impl HeldNumber for $integer {
            open spec fn held(self) -> Value {
                self.sql_value()
            }

            open spec fn is_number_for(column_type: Type) -> bool {
                match column_type {
                    $($type)|+ => true,
                    _ => false,
                }
            }

            open spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool {
                physical_type is Int32 && match column_type {
                    $($type)|+ => true,
                    _ => false,
                }
            }

            open spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool {
                false
            }

            fn is_short(physical_type: PhysicalType, column_type: &Type) -> bool {
                match (physical_type, column_type) {
                    (PhysicalType::Int32, $($type)|+) => true,
                    _ => false,
                }
            }

            fn is_long(physical_type: PhysicalType, column_type: &Type) -> bool {
                false
            }

            #[inline(always)]
            fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> $integer {
                bits as $integer
            }

            #[inline(always)]
            fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> $integer {
                0
            }

            fn find_numbers_in_place(
                buffer: &Bytes,
                count: usize,
                physical_type: PhysicalType,
                column_type: &Type,
            ) -> Option<NumbersInPlace<Self>> {
                if Self::is_short(physical_type, column_type) {
                    $find(buffer, count)
                } else {
                    None
                }
            }

            open spec fn are_digits_in(column_type: Type) -> bool {
                false
            }

            fn are_digits(column_type: &Type) -> bool {
                false
            }

            fn of_digits(digits: i128, column_type: Ghost<Type>) -> Option<$integer> {
                None
            }

            open spec fn is_within(self, size: u64) -> bool {
                true
            }

            proof fn all_are_within_the_largest(self) {
            }

            proof fn is_within_a_larger_one(self, size: u64, larger: u64) {
            }

            #[inline(always)]
            fn add_to_size(self, size: u64) -> u64 {
                size
            }

            fn do_sizes_fit(size: u64, column_type: &Type) -> bool {
                true
            }

            fn do_fit(numbers: &[$integer], column_type: &Type) -> bool {
                true
            }

            fn create_number_zero() -> $integer {
                0
            }

            fn create_number_column(
                numbers: SlabColumn<$integer>,
                marks: Option<BitmapBuilder>,
                column_type: &Type,
            ) -> Result<ArrayRef, UnaryError> {
                create_column_of(numbers, marks, column_type)
            }
        }

        } // verus!
        )+
    };
}

hold_short_integers! {
    (i8: Type::Int8, find_none),
    (i16: Type::Int16, find_none),
    (i32: Type::Int32 | Type::Date, NumbersInPlace::<i32>::find),
    (u8: Type::UInt8, find_none),
    (u16: Type::UInt16, find_none),
    (u32: Type::UInt32, NumbersInPlace::<u32>::find),
}

verus! {

impl HeldNumber for u64 {
    open spec fn held(self) -> Value {
        self.sql_value()
    }

    open spec fn is_number_for(column_type: Type) -> bool {
        column_type is UInt64
    }

    open spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool {
        false
    }

    open spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Int64 && column_type is UInt64
    }

    fn is_short(physical_type: PhysicalType, column_type: &Type) -> bool {
        false
    }

    fn is_long(physical_type: PhysicalType, column_type: &Type) -> bool {
        matches!((physical_type, column_type), (PhysicalType::Int64, Type::UInt64))
    }

    #[inline(always)]
    fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> u64 {
        0
    }

    #[inline(always)]
    fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> u64 {
        proof {
            assert forall|size: u64| #[trigger] bits.is_within(size) by {}
        }
        bits
    }

    fn find_numbers_in_place(
        buffer: &Bytes,
        count: usize,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> Option<NumbersInPlace<Self>> {
        if Self::is_long(physical_type, column_type) {
            NumbersInPlace::<u64>::find(buffer, count)
        } else {
            None
        }
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        false
    }

    fn are_digits(column_type: &Type) -> bool {
        false
    }

    fn of_digits(digits: i128, column_type: Ghost<Type>) -> Option<u64> {
        None
    }

    open spec fn is_within(self, size: u64) -> bool {
        true
    }

    proof fn all_are_within_the_largest(self) {
    }

    proof fn is_within_a_larger_one(self, size: u64, larger: u64) {
    }

    #[inline(always)]
    fn add_to_size(self, size: u64) -> u64 {
        size
    }

    fn do_sizes_fit(size: u64, column_type: &Type) -> bool {
        true
    }

    fn do_fit(numbers: &[u64], column_type: &Type) -> bool {
        true
    }

    fn create_number_zero() -> u64 {
        0
    }

    fn create_number_column(
        numbers: SlabColumn<u64>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> Result<ArrayRef, UnaryError> {
        create_column_of(numbers, marks, column_type)
    }
}

impl HeldNumber for i64 {
    open spec fn held(self) -> Value {
        self.sql_value()
    }

    open spec fn is_number_for(column_type: Type) -> bool {
        column_type is Int64 || column_type is Timestamp || column_type is TimestampTz
            || is_narrow_decimal(column_type)
    }

    open spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Int32 && is_narrow_decimal(column_type)
    }

    open spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Int64 && (column_type is Int64 || column_type is Timestamp || column_type
            is TimestampTz || is_narrow_decimal(column_type))
    }

    fn is_short(physical_type: PhysicalType, column_type: &Type) -> bool {
        match (physical_type, column_type) {
            (PhysicalType::Int32, Type::Decimal { precision, .. }) => *precision <= 18,
            _ => false,
        }
    }

    fn is_long(physical_type: PhysicalType, column_type: &Type) -> bool {
        match (physical_type, column_type) {
            (PhysicalType::Int64, Type::Int64 | Type::Timestamp | Type::TimestampTz) => true,
            (PhysicalType::Int64, Type::Decimal { precision, .. }) => *precision <= 18,
            _ => false,
        }
    }

    #[inline(always)]
    fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> i64 {
        bits as i32 as i64
    }

    #[inline(always)]
    fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> i64 {
        let number = bits as i64;
        proof {
            assert forall|size: u64| is_long_within(number, size) implies #[trigger]
                number.is_within(size) by {}
        }
        number
    }

    fn find_numbers_in_place(
        buffer: &Bytes,
        count: usize,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> Option<NumbersInPlace<Self>> {
        let has_limit = matches!(column_type, Type::Decimal { .. });
        if Self::is_long(physical_type, column_type) && !has_limit {
            NumbersInPlace::<i64>::find(buffer, count)
        } else {
            None
        }
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        is_narrow_decimal(column_type)
    }

    fn are_digits(column_type: &Type) -> bool {
        matches!(column_type, Type::Decimal { precision, .. } if *precision <= 18)
    }

    #[inline(always)]
    fn of_digits(digits: i128, column_type: Ghost<Type>) -> Option<i64> {
        if i64::MIN as i128 <= digits && digits <= i64::MAX as i128 {
            Some(digits as i64)
        } else {
            None
        }
    }

    open spec fn is_within(self, size: u64) -> bool {
        is_long_within(self, size)
    }

    proof fn all_are_within_the_largest(self) {
    }

    proof fn is_within_a_larger_one(self, size: u64, larger: u64) {
    }

    #[inline(always)]
    fn add_to_size(self, size: u64) -> u64 {
        add_long_to_size(self, size)
    }

    fn do_sizes_fit(size: u64, column_type: &Type) -> bool {
        match column_type {
            Type::Decimal { precision, .. } => size < find_power_of_ten(*precision as u32) as u64
                - 1,
            _ => true,
        }
    }

    fn do_fit(numbers: &[i64], column_type: &Type) -> bool {
        let Type::Decimal { precision, .. } = column_type else {
            return true;
        };
        let mut size = 0;
        for i in 0..numbers.len()
            invariant
                forall|j: int| 0 <= j < i ==> is_long_within(#[trigger] numbers[j], size),
        {
            size = add_long_to_size(numbers[i], size);
        }
        if Self::do_sizes_fit(size, column_type) {
            proof {
                assert forall|i: int| 0 <= i < numbers.len() implies fits(
                    (#[trigger] numbers[i]).held(),
                    *column_type,
                ) by {
                    assert(numbers[i].is_within(size));
                }
            }
            return true;
        }
        let limit = find_power_of_ten(*precision as u32) as i64;
        let (mut smallest, mut largest) = (0i64, 0i64);
        for i in 0..numbers.len()
            invariant
                forall|j: int| 0 <= j < i ==> smallest <= #[trigger] numbers[j] <= largest,
        {
            let number = numbers[i];
            smallest = if number < smallest {
                number
            } else {
                smallest
            };
            largest = if number > largest {
                number
            } else {
                largest
            };
        }
        -limit < smallest && largest < limit
    }

    fn create_number_zero() -> i64 {
        0
    }

    fn create_number_column(
        numbers: SlabColumn<i64>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> Result<ArrayRef, UnaryError> {
        if let Type::Decimal { .. } = column_type {
            create_decimal_column(numbers, marks, column_type)
        } else {
            create_column_of(numbers, marks, column_type)
        }
    }
}

/// All values of a wide decimal are closer to zero than this. `None` if it has more digits than any
/// can have.
fn find_wide_limit(column_type: &Type) -> (limit: Option<i128>)
    requires
        i128::is_number_for(*column_type),
    ensures
        limit matches Some(limit) ==> {
            &&& limit > 0
            &&& forall|number: i128|
                -limit < number < limit ==> fits(#[trigger] number.held(), *column_type)
        },
{
    let precision = match column_type {
        Type::Decimal { precision, .. } => *precision,
        _ => 38,
    };
    if precision > 38 {
        return None;
    }
    Some(find_power_of_ten(precision as u32))
}

proof fn high_half_is_a_part(number: i128)
    ensures
        ({
            let high = (number >> 64) as i64;
            high * 0x1_0000_0000_0000_0000 <= number < (high + 1) * 0x1_0000_0000_0000_0000
        }),
{
    let high = (number >> 64) as i64;
    let low = number as u64;
    assert(number == high * 0x1_0000_0000_0000_0000 + low) by (bit_vector)
        requires
            high == (number >> 64) as i64,
            low == number as u64,
    ;
}

impl HeldNumber for i128 {
    open spec fn held(self) -> Value {
        self.sql_value()
    }

    open spec fn is_number_for(column_type: Type) -> bool {
        held_type(column_type) is Int128
    }

    open spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Int32 && held_type(column_type) is Int128
    }

    open spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Int64 && held_type(column_type) is Int128
    }

    fn is_short(physical_type: PhysicalType, column_type: &Type) -> bool {
        match (physical_type, column_type) {
            (PhysicalType::Int32, Type::Decimal { precision, .. }) => *precision > 18,
            (PhysicalType::Int32, Type::Int128) => true,
            _ => false,
        }
    }

    fn is_long(physical_type: PhysicalType, column_type: &Type) -> bool {
        match (physical_type, column_type) {
            (PhysicalType::Int64, Type::Decimal { precision, .. }) => *precision > 18,
            (PhysicalType::Int64, Type::Int128) => true,
            _ => false,
        }
    }

    #[inline(always)]
    fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> i128 {
        bits as i32 as i128
    }

    #[inline(always)]
    fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> i128 {
        let bits = bits as i64;
        let number = bits as i128;
        proof {
            assert((bits as i128 >> 64) as i64 == if bits < 0 {
                -1i64
            } else {
                0
            }) by (bit_vector);
            assert forall|size: u64| #[trigger] number.is_within(size) by {}
        }
        number
    }

    fn find_numbers_in_place(
        buffer: &Bytes,
        count: usize,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> Option<NumbersInPlace<Self>> {
        None
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        column_type is Int128 || column_type is Decimal && !is_narrow_decimal(column_type)
    }

    fn are_digits(column_type: &Type) -> bool {
        match column_type {
            Type::Decimal { precision, .. } => *precision > 18,
            Type::Int128 => true,
            _ => false,
        }
    }

    #[inline(always)]
    fn of_digits(digits: i128, column_type: Ghost<Type>) -> Option<i128> {
        Some(digits)
    }

    /// Looks at the more significant half, which is enough to see that it is far from the limit.
    open spec fn is_within(self, size: u64) -> bool {
        is_long_within((self >> 64) as i64, size)
    }

    proof fn all_are_within_the_largest(self) {
    }

    proof fn is_within_a_larger_one(self, size: u64, larger: u64) {
    }

    #[inline(always)]
    fn add_to_size(self, size: u64) -> u64 {
        add_long_to_size((self >> 64) as i64, size)
    }

    fn do_sizes_fit(size: u64, column_type: &Type) -> bool {
        let Some(limit) = find_wide_limit(column_type) else {
            return false;
        };
        let high_limit = (limit >> 64) as i64;
        if high_limit < 1 || size >= high_limit as u64 - 1 {
            return false;
        }
        proof {
            high_half_is_a_part(limit);
            assert forall|number: i128| #[trigger] number.is_within(size) implies -limit < number
                < limit by {
                high_half_is_a_part(number);
            }
        }
        true
    }

    fn do_fit(numbers: &[i128], column_type: &Type) -> bool {
        let Some(limit) = find_wide_limit(column_type) else {
            return false;
        };
        let mut do_fit = true;
        for i in 0..numbers.len()
            invariant
                limit > 0,
                do_fit ==> forall|j: int| 0 <= j < i ==> -limit < #[trigger] numbers[j] < limit,
        {
            let number = numbers[i];
            if !(-limit < number && number < limit) {
                do_fit = false;
            }
        }
        do_fit
    }

    fn create_number_zero() -> i128 {
        0
    }

    fn create_number_column(
        numbers: SlabColumn<i128>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> Result<ArrayRef, UnaryError> {
        create_decimal_column(numbers, marks, column_type)
    }
}

impl HeldNumber for f32 {
    open spec fn held(self) -> Value {
        self.sql_value()
    }

    open spec fn is_number_for(column_type: Type) -> bool {
        column_type is Float32
    }

    open spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Float && column_type is Float32
    }

    open spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool {
        false
    }

    fn is_short(physical_type: PhysicalType, column_type: &Type) -> bool {
        matches!((physical_type, column_type), (PhysicalType::Float, Type::Float32))
    }

    fn is_long(physical_type: PhysicalType, column_type: &Type) -> bool {
        false
    }

    #[inline(always)]
    fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> f32 {
        f32::from_bits(bits)
    }

    #[inline(always)]
    fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> f32 {
        0.0
    }

    fn find_numbers_in_place(
        buffer: &Bytes,
        count: usize,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> Option<NumbersInPlace<Self>> {
        if Self::is_short(physical_type, column_type) {
            NumbersInPlace::<f32>::find(buffer, count)
        } else {
            None
        }
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        false
    }

    fn are_digits(column_type: &Type) -> bool {
        false
    }

    fn of_digits(digits: i128, column_type: Ghost<Type>) -> Option<f32> {
        None
    }

    open spec fn is_within(self, size: u64) -> bool {
        true
    }

    proof fn all_are_within_the_largest(self) {
    }

    proof fn is_within_a_larger_one(self, size: u64, larger: u64) {
    }

    #[inline(always)]
    fn add_to_size(self, size: u64) -> u64 {
        size
    }

    fn do_sizes_fit(size: u64, column_type: &Type) -> bool {
        true
    }

    fn do_fit(numbers: &[f32], column_type: &Type) -> bool {
        true
    }

    fn create_number_zero() -> f32 {
        0.0
    }

    fn create_number_column(
        numbers: SlabColumn<f32>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> Result<ArrayRef, UnaryError> {
        create_column_of(numbers, marks, column_type)
    }
}

impl HeldNumber for f64 {
    open spec fn held(self) -> Value {
        self.sql_value()
    }

    open spec fn is_number_for(column_type: Type) -> bool {
        column_type is Float64
    }

    open spec fn is_short_in(physical_type: PhysicalType, column_type: Type) -> bool {
        false
    }

    open spec fn is_long_in(physical_type: PhysicalType, column_type: Type) -> bool {
        physical_type is Double && column_type is Float64
    }

    fn is_short(physical_type: PhysicalType, column_type: &Type) -> bool {
        false
    }

    fn is_long(physical_type: PhysicalType, column_type: &Type) -> bool {
        matches!((physical_type, column_type), (PhysicalType::Double, Type::Float64))
    }

    #[inline(always)]
    fn of_short(bits: u32, stored: Ghost<(PhysicalType, Type)>) -> f64 {
        0.0
    }

    #[inline(always)]
    fn of_long(bits: u64, stored: Ghost<(PhysicalType, Type)>) -> f64 {
        let number = f64::from_bits(bits);
        proof {
            assert forall|size: u64| #[trigger] number.is_within(size) by {}
        }
        number
    }

    fn find_numbers_in_place(
        buffer: &Bytes,
        count: usize,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> Option<NumbersInPlace<Self>> {
        if Self::is_long(physical_type, column_type) {
            NumbersInPlace::<f64>::find(buffer, count)
        } else {
            None
        }
    }

    open spec fn are_digits_in(column_type: Type) -> bool {
        false
    }

    fn are_digits(column_type: &Type) -> bool {
        false
    }

    fn of_digits(digits: i128, column_type: Ghost<Type>) -> Option<f64> {
        None
    }

    open spec fn is_within(self, size: u64) -> bool {
        true
    }

    proof fn all_are_within_the_largest(self) {
    }

    proof fn is_within_a_larger_one(self, size: u64, larger: u64) {
    }

    #[inline(always)]
    fn add_to_size(self, size: u64) -> u64 {
        size
    }

    fn do_sizes_fit(size: u64, column_type: &Type) -> bool {
        true
    }

    fn do_fit(numbers: &[f64], column_type: &Type) -> bool {
        true
    }

    fn create_number_zero() -> f64 {
        0.0
    }

    fn create_number_column(
        numbers: SlabColumn<f64>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> Result<ArrayRef, UnaryError> {
        create_column_of(numbers, marks, column_type)
    }
}

} // verus!
