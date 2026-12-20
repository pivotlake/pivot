//! Read non-null leaf values starting at any output position. A regular
//! write reads a single array. Compaction keeps the original arrays and walks
//! them in output order.

use std::ops::Range;

use arrow_array::{Array, ArrayAccessor, ArrayRef};
use arrow_schema::DataType;

use super::super::error::{WriteError, WriteResult};

pub(in crate::writing) trait ColumnValues {
    fn fragments(&self) -> &[ArrayRef];
    fn value_count(&self) -> usize;
    /// Yield (fragment index, value range) pairs in output order, starting
    /// at the requested non-null value.
    fn stretches_from(
        &self,
        first_value: usize,
    ) -> impl Iterator<Item = (usize, Range<usize>)> + Clone + '_;

    fn value_type(&self) -> &DataType {
        self.fragments()[0].data_type()
    }

    /// Read a range in output order. Downcast once per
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
