//! Access to the present values of a leaf from any one of them on. A regular
//! write reads a single array. Compaction keeps the original arrays and walks
//! them in output order.

use std::ops::Range;

use arrow_array::{Array, ArrayAccessor, ArrayRef};
use arrow_schema::DataType;

use super::super::error::{WriteError, WriteResult};

pub(in crate::writing) trait ColumnValues {
    fn fragments(&self) -> &[ArrayRef];
    fn value_count(&self) -> usize;
    /// The values from `first_value` on, in order, as stretches that sit
    /// one after another in one fragment: the fragment number and the
    /// offsets within that fragment, excluding nulls.
    fn stretches_from(
        &self,
        first_value: usize,
    ) -> impl Iterator<Item = (usize, Range<usize>)> + Clone + '_;

    fn value_type(&self) -> &DataType {
        self.fragments()[0].data_type()
    }

    /// The values `values` of the leaf, in order. Downcasts once per
    /// fragment, outside the loop that writes page values.
    fn typed<'a, A>(
        &'a self,
        values: Range<usize>,
    ) -> WriteResult<impl Iterator<Item = <&'a A as ArrayAccessor>::Item> + Clone + 'a>
    where
        A: Array + 'static,
        &'a A: ArrayAccessor,
    {
        let arrays = self
            .fragments()
            .iter()
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<A>()
                    .ok_or(WriteError::Downcast {
                        expected: std::any::type_name::<A>(),
                    })
            })
            .collect::<WriteResult<Vec<_>>>()?;
        let count = values.len();
        Ok(self
            .stretches_from(values.start)
            .flat_map(move |(fragment, offsets)| {
                let array = arrays[fragment];
                offsets.map(move |offset| ArrayAccessor::value(&array, offset))
            })
            .take(count))
    }
}

impl ColumnValues for ArrayRef {
    fn fragments(&self) -> &[ArrayRef] {
        std::slice::from_ref(self)
    }

    fn value_count(&self) -> usize {
        self.len()
    }

    fn stretches_from(
        &self,
        first_value: usize,
    ) -> impl Iterator<Item = (usize, Range<usize>)> + Clone + '_ {
        std::iter::once((0, first_value..self.len()))
    }
}
