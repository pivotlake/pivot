//! A batch of rows, as an operator sees it.

#[cfg(verus_only)]
use crate::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// A batch of rows held column by column.
///
/// Pivot implements this over an Arrow `RecordBatch`. What each function
/// `ensures` is a promise about that code, which is trusted and not proved.
pub trait Batch: Sized {
    /// The batch as rows. Only proofs use it.
    spec fn rows(&self) -> Seq<Row>;

    fn count_rows(&self) -> (count: u32)
        ensures
            count == self.rows().len(),
    ;

    /// The integer in `column` of row `row`, or `None` when it is NULL.
    fn read_integer(&self, column: usize, row: u32) -> (integer: Option<i64>)
        requires
            row < self.rows().len(),
            is_integer_or_null(self.rows()[row as int], column as int),
        ensures
            self.rows()[row as int][column as int] == match integer {
                Some(integer) => Value::Integer(integer as int),
                None => Value::Null,
            },
    ;

    /// The rows at `positions`, in that order.
    fn select_rows(&self, positions: &[u32]) -> (selected: Self)
        requires
            forall|i: int| 0 <= i < positions.len() ==> positions[i] < self.rows().len(),
        ensures
            selected.rows() == Seq::new(
                positions.len() as nat,
                |i: int| self.rows()[positions[i] as int],
            ),
    ;

    /// The columns at `columns`, in that order.
    fn select_columns(&self, columns: &[usize]) -> (selected: Self)
        requires
            forall|row: int|
                0 <= row < self.rows().len() ==> has_columns(#[trigger] self.rows()[row], columns@),
        ensures
            selected.rows() == self.rows().map_values(|row: Row| pick_columns(row, columns@)),
    ;

    /// This batch's columns, followed by those of `other`. Row `i` of one is put
    /// next to row `i` of the other, whether or not they belong together.
    fn join_columns(&self, other: &Self) -> (joined: Self)
        requires
            self.rows().len() == other.rows().len(),
        ensures
            joined.rows() == Seq::new(
                self.rows().len(),
                |i: int| self.rows()[i] + other.rows()[i],
            ),
    ;

    /// The rows of all `batches`, one batch after the other.
    fn concat(batches: Vec<Self>) -> (all: Self)
        requires
            batches.len() > 0,
            batches@.map_values(|batch: Self| batch.rows()).flatten_alt().len() <= u32::MAX,
        ensures
            all.rows() == batches@.map_values(|batch: Self| batch.rows()).flatten_alt(),
    ;
}

/// Whether `column` of `row` is NULL or an integer of at most 64 bits.
pub open spec fn is_integer_or_null(row: Row, column: int) -> bool {
    0 <= column < row.len() && match row[column] {
        Value::Null => true,
        Value::Integer(integer) => i64::MIN <= integer <= i64::MAX,
        _ => false,
    }
}

pub open spec fn has_columns(row: Row, columns: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < row.len()
}

/// The values of `row` in `columns`, in that order.
pub open spec fn pick_columns(row: Row, columns: Seq<usize>) -> Row {
    columns.map_values(|column: usize| row[column as int])
}

} // verus!
