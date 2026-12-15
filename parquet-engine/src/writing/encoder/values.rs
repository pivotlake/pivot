//! Random access to the present values of a leaf. A regular write reads a
//! single array. Compaction keeps the original arrays and indexes into them.

use arrow_array::{Array, ArrayAccessor, ArrayRef};
use arrow_schema::DataType;

use super::super::error::{WriteError, WriteResult};

pub(in crate::writing) trait ColumnValues {
    fn fragments(&self) -> &[ArrayRef];
    fn value_count(&self) -> usize;
    /// Fragment number and offset within that fragment, excluding nulls.
    fn position(&self, index: usize) -> (usize, usize);
    /// How many values from `index` on sit one after another in one
    /// fragment, the value at `index` included.
    fn count_consecutive_values(&self, index: usize) -> usize;

    fn value_type(&self) -> &DataType {
        self.fragments()[0].data_type()
    }

    /// Downcast once per fragment, outside the loop that writes page values.
    fn typed<'a, A>(&'a self) -> WriteResult<impl Fn(usize) -> <&'a A as ArrayAccessor>::Item + 'a>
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
        Ok(move |index| {
            let (fragment, offset) = self.position(index);
            ArrayAccessor::value(&arrays[fragment], offset)
        })
    }
}

impl ColumnValues for ArrayRef {
    fn fragments(&self) -> &[ArrayRef] {
        std::slice::from_ref(self)
    }

    fn value_count(&self) -> usize {
        self.len()
    }

    fn position(&self, index: usize) -> (usize, usize) {
        (0, index)
    }

    fn count_consecutive_values(&self, index: usize) -> usize {
        self.len() - index
    }
}
