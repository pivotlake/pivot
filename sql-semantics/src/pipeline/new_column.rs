//! New columns, whose values are written one by one into the memory of the ring.

#[cfg(verus_only)]
use crate::pipeline::batch::value_or_null;
use crate::pipeline::batch::{ColumnValue, Decimal};
#[cfg(verus_only)]
use crate::pipeline::column_type::ColumnType;
use crate::pipeline::column_type::HasColumnType;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::OperatorError;
#[cfg(not(verus_only))]
use crate::pipeline::write_arrow::{CreateWriter, WriteColumn, WriteDecimals};
use crate::sql::value::Value;
#[cfg(not(verus_only))]
use arrow_array::ArrayRef;
#[cfg(verus_only)]
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// How many rows a new column can have. One buffer of the ring has to have room for them, and a
/// value takes up to 16 bytes there. An operator with more rows to send creates several batches.
pub const MAX_NEW_ROWS: usize = 131072;

/// A column for `Batch::create`.
#[verifier::external_body]
pub struct NewColumn {
    #[cfg(not(verus_only))]
    pub(crate) array: ArrayRef,
}

impl NewColumn {
    pub uninterp spec fn values(&self) -> Seq<Value>;

    pub uninterp spec fn column_type(&self) -> ColumnType;
}

/// A column that is being written.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ColumnBuilder<'a, T: ColumnValue<'a>> {
    #[cfg(verus_only)]
    phantom: PhantomData<&'a T>,
    #[cfg(not(verus_only))]
    writer: T::Writer,
}

impl<'a, T: ColumnValue<'a>> View for ColumnBuilder<'a, T> {
    type V = Seq<Value>;

    /// The values written so far.
    uninterp spec fn view(&self) -> Seq<Value>;
}

impl<'a, T: ColumnValue<'a>> ColumnBuilder<'a, T> {
    /// How many values there is room for.
    pub uninterp spec fn capacity(&self) -> nat;

    pub uninterp spec fn column_type(&self) -> ColumnType;

    #[verifier::external_body]
    pub fn new(allocator: &mut SlabAllocator, capacity: usize) -> (builder: Self) where
        T: HasColumnType,

        requires
            capacity <= MAX_NEW_ROWS,
        ensures
            builder@ == Seq::<Value>::empty(),
            builder.capacity() == capacity,
            builder.column_type() == T::column_type(),
    {
        trusted_body!(ColumnBuilder { writer: T::Writer::new(allocator, capacity) })
    }

    /// Writes the value of the next row, where `None` is NULL. Fails if Arrow cannot hold the
    /// value, like a text that is not UTF-8.
    #[verifier::external_body]
    pub fn push(&mut self, allocator: &mut SlabAllocator, value: Option<T>) -> (result: Result<
        (),
        OperatorError,
    >)
        requires
            old(self)@.len() < old(self).capacity(),
        ensures
            result is Ok ==> {
                &&& final(self)@ == old(self)@.push(value_or_null(value))
                &&& final(self).capacity() == old(self).capacity()
                &&& final(self).column_type() == old(self).column_type()
            },
    {
        trusted_body!(self.writer.write(allocator, value))
    }

    #[verifier::external_body]
    pub fn finish(self) -> (column: NewColumn)
        ensures
            column.values() == self@,
            column.column_type() == self.column_type(),
    {
        trusted_body!(NewColumn { array: self.writer.finish() })
    }
}

impl ColumnBuilder<'static, Decimal> {
    /// Fails to write a decimal with another scale.
    #[verifier::external_body]
    pub fn with_scale(allocator: &mut SlabAllocator, capacity: usize, scale: i8) -> (builder: Self)
        requires
            capacity <= MAX_NEW_ROWS,
            0 <= scale <= 38,
        ensures
            builder@ == Seq::<Value>::empty(),
            builder.capacity() == capacity,
            builder.column_type() == (ColumnType::Decimal128 { precision: 38, scale }),
    {
        trusted_body!(ColumnBuilder {
            writer: WriteDecimals::with_scale(allocator, capacity, scale),
        })
    }
}

} // verus!
