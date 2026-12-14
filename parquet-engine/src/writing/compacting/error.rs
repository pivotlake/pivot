//! Errors while setting up a sort key merge.

use arrow_schema::ArrowError;

/// Errors from [`encode_compaction_spec`](super::encode_compaction_spec).
#[derive(Debug, thiserror::Error)]
pub enum SortKeyOrderError {
    #[error("resolving compaction sort column: {0}")]
    SortColumn(ArrowError),
    #[error("duplicate compaction sort column: {0}")]
    DuplicateSortColumn(String),
    #[error("output row group size must be between 1 and {maximum} rows, got {0}", maximum = super::super::ROW_GROUP_ROWS)]
    InvalidOutputRowGroupRows(usize),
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
    #[error("sampling variant columns for compaction: {0}")]
    SampleVariants(#[from] dispatch::DataFlowError),
    #[error("planning variant shredding: {0}")]
    PlanShredding(dispatch::UnaryError),
    #[error("incompatible input schemas for compaction: {0}")]
    IncompatibleSchemas(ArrowError),
    #[error(transparent)]
    StartMerge(dispatch::UnaryError),
}

impl From<dispatch::UnaryError> for SortKeyOrderError {
    fn from(error: dispatch::UnaryError) -> Self {
        match error {
            dispatch::UnaryError::Arrow(error) => Self::BoundComparison(error),
            error => Self::StartMerge(error),
        }
    }
}
