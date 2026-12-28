//! A column of a batch, with all its values at hand.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::wrap_integers;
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

read_slices!(i8, i16, i32, i64, i128, u8, u16, u32, u64, f64);
