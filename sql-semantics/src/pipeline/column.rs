//! A column of a batch, with all its values at hand.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::wrap_integers;
use crate::pipeline::batch::{ColumnValue, Days, Microseconds, Nanoseconds};
#[cfg(not(verus_only))]
use arrow_array::Array;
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

impl<'a> SliceValue<'a> for i64 {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        values.values()
    }
}

impl<'a> SliceValue<'a> for i128 {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        values.values()
    }
}

impl<'a> SliceValue<'a> for f64 {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        values.values()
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

impl<'a> SliceValue<'a> for Days {
    #[cfg(not(verus_only))]
    fn as_slice(values: &Self::Values) -> &[Self] {
        wrap_integers(values.values())
    }
}

} // verus!
