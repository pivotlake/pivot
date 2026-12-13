//! Why the merge of a table by its sort keys cannot be set up.

use arrow_schema::ArrowError;

/// Why [`order_sort_keys_spec`](super::order_sort_keys_spec) failed.
#[derive(Debug, thiserror::Error)]
pub enum SortKeyOrderError {
    /// The table has deleted rows.
    ///
    /// For a row group with deleted rows, the scan holds back its last
    /// rows until it reads another row group. The merge waits for all of a
    /// row group's rows before it asks for another, so neither would move.
    #[error("a table with deleted rows cannot be merged by its sort keys")]
    DeletedRows,
    /// A column chunk of the table has no offset index, so it is not known
    /// which of its pages hold which rows.
    #[error(
        "a table with a column chunk that has no offset index cannot be merged by its sort keys"
    )]
    MissingOffsetIndex,
    /// Two footer bounds of the first sort column could not be compared.
    #[error("comparing footer bounds of the first sort column: {0}")]
    BoundComparison(#[from] ArrowError),
}
