//! A column of a batch, with all its values at hand.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::{read_eight_bits, unwrap_integers, wrap_integers};
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::column_value::{ColumnValue, Days, Microseconds, Nanoseconds, TimeOfDay};
#[cfg(not(verus_only))]
use arrow_array::Array;
use arrow_array::ArrayRef;
#[cfg(verus_only)]
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// Whether the bit for the row `i` of eight rows is set. The least significant one is for the first.
pub open spec fn is_marked(marks: u8, i: int) -> bool {
    (marks >> (i as u8)) & 1 == 1
}

/// The values of a column, where `None` is NULL. Reading one does not have to find out how
/// Arrow holds the column again, or whether the row exists: the proof says that it does.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct Column<'a, T: ColumnValue<'a>> {
    #[cfg(verus_only)]
    phantom: PhantomData<&'a T>,
    #[cfg(not(verus_only))]
    pub(crate) values: T::Values,
}

impl<'a, T: ColumnValue<'a>> View for Column<'a, T> {
    type V = Seq<Option<T>>;

    uninterp spec fn view(&self) -> Seq<Option<T>>;
}

impl<'a, T: ColumnValue<'a>> Column<'a, T> {
    #[verifier::external_body]
    pub fn new(array: &ArrayRef) -> (column: Self)
        requires
            T::can_read(array.column_type()),
        ensures
            column@.len() == array.values().len(),
            forall|row: int|
                0 <= row < array.values().len() ==> #[trigger] array.values()[row]
                    == value_or_null(column@[row]),
    {
        trusted_body!({
            let values = array.as_any().downcast_ref::<T::Values>();
            let values = values.expect("a column is only read as its own type");
            Column { values: values.clone() }
        })
    }

    #[verifier::external_body]
    pub fn read(&'a self, row: u32) -> (value: Option<T>)
        requires
            row < self@.len(),
        ensures
            value == self@[row as int],
    {
        // SAFETY: the column has this row, as every caller proves.
        trusted_body!({
            let row = row as usize;
            let is_null = self.values.nulls().is_some_and(|nulls| {
                debug_assert!(row < nulls.len());
                !unsafe { nulls.inner().value_unchecked(row) }
            });
            (!is_null).then(|| unsafe { T::read_from(&self.values, row) })
        })
    }

    #[verifier::external_body]
    pub fn has_nulls(&self) -> (has_nulls: bool)
        ensures
            !has_nulls ==> forall|row: int| 0 <= row < self@.len() ==> #[trigger] self@[row] is Some,
    {
        trusted_body!(self.values.null_count() > 0)
    }

    /// Marks which of the eight rows from `start` on have a value.
    #[verifier::external_body]
    #[inline(always)]
    pub fn mark_values(&self, start: usize) -> (marks: u8)
        requires
            start + 8 <= self@.len(),
        ensures
            forall|i: int|
                0 <= i < 8 ==> #[trigger] is_marked(marks, i) == (self@[start + i] is Some),
    {
        trusted_body!(match self.values.nulls() {
            Some(nulls) => read_eight_bits(nulls.validity(), nulls.offset() + start),
            None => u8::MAX,
        })
    }
}

/// A type whose values Arrow keeps one after the other, as they are.
pub trait SliceValue<'a>: ColumnValue<'a> {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self];
}

impl<'a, T: SliceValue<'a>> Column<'a, T> {
    /// The value of each row. It can be anything where the column is NULL.
    #[verifier::external_body]
    pub fn as_slice(&self) -> (values: &[T])
        ensures
            values.len() == self@.len(),
            forall|row: int|
                0 <= row < values.len() && self@[row] is Some ==> #[trigger] values[row]
                    == self@[row]->Some_0,
    {
        trusted_body!(T::as_slice(&self.values))
    }
}

/// A type that only has an integer, and says what it counts.
pub trait CountedInteger: Copy {
    type Integer;

    spec fn integer(self) -> Self::Integer;

    /// The integers in `values`. They are in the same place, so this copies nothing.
    fn as_integers(values: &[Self]) -> (integers: &[Self::Integer])
        ensures
            integers.len() == values.len(),
            forall|i: int|
                0 <= i < values.len() ==> #[trigger] integers[i] == values[i].integer(),
    ;
}

impl<'a> SliceValue<'a> for Microseconds {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        wrap_integers(values.values())
    }
}

impl<'a> SliceValue<'a> for Nanoseconds {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        wrap_integers(values.values())
    }
}

impl<'a> SliceValue<'a> for TimeOfDay {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        wrap_integers(values.values())
    }
}

impl<'a> SliceValue<'a> for Days {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        wrap_integers(values.values())
    }
}

} // verus!
macro_rules! count_integers {
    ($($type:ident of $integer:ident),*) => {
        $(verus! {

        impl CountedInteger for $type {
            type Integer = $integer;

            open spec fn integer(self) -> $integer {
                self.0
            }

            #[verifier::external_body]
            #[inline(always)]
            fn as_integers(values: &[Self]) -> &[$integer] {
                trusted_body!(unwrap_integers(values))
            }
        }

        } // verus!
        )*
    };
}

count_integers!(Microseconds of i64, Nanoseconds of i64, TimeOfDay of i64, Days of i32);

macro_rules! read_slices {
    ($($number:ident),*) => {
        $(verus! {

        impl<'a> SliceValue<'a> for $number {
            #[cfg(not(verus_only))]
            fn as_slice(values: &Self::Values) -> &[Self] {
                values.values()
            }
        }

        } // verus!
        )*
    };
}

read_slices!(i8, i16, i32, i64, i128, u8, u16, u32, u64, f32, f64);
