//! A batch of pivot as an operator sees it.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::batch::Batch;
use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch, RecordBatchOptions, UInt32Array, downcast_integer_array};
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use std::sync::Arc;

impl Batch for RecordBatch {
    fn count_rows(&self) -> u32 {
        u32::try_from(self.num_rows()).expect("a batch has less than 2^32 rows")
    }

    fn read_integer(&self, column: usize, row: u32) -> Option<i64> {
        let values = self.column(column);
        let row = row as usize;
        if values.is_null(row) {
            return None;
        }
        downcast_integer_array!(
            values => Some(i64::try_from(values.value(row)).expect("the integer has at most 64 bits")),
            other => panic!("column {column} has no integers but {other}")
        )
    }

    fn select_rows(&self, positions: &[u32]) -> Self {
        take_record_batch(self, &UInt32Array::from(positions.to_vec()))
            .expect("the batch has every position")
    }

    fn select_columns(&self, columns: &[usize]) -> Self {
        self.project(columns).expect("the batch has every column")
    }

    fn join_columns(&self, other: &Self) -> Self {
        let (left, right) = (self.schema(), other.schema());
        let fields: Vec<_> = left
            .fields()
            .iter()
            .chain(right.fields())
            .cloned()
            .collect();
        let columns = [self.columns(), other.columns()].concat();
        // A batch without columns still has rows.
        let options = RecordBatchOptions::new().with_row_count(Some(self.num_rows()));
        RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
            .expect("both batches have as many rows")
    }

    fn concat(batches: Vec<Self>) -> Self {
        concat_batches(&batches[0].schema(), &batches).expect("the batches have the same columns")
    }
}
