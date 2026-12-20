//! Planning, encoding and upload errors.

use arrow_schema::ArrowError;

use object_storage::StoreError;

#[derive(Debug, thiserror::Error)]
pub enum MultipartError {
    #[error(transparent)]
    Plan(#[from] SortKeyOrderError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Pipeline(#[from] dispatch::DataFlowError),
    #[error(transparent)]
    Footer(#[from] crate::ParquetTableError),
    #[error("missing multipart completion for an output file")]
    MissingCompletion,
}

/// Errors while planning a compaction.
#[derive(Debug, thiserror::Error)]
pub enum SortKeyOrderError {
    #[error("compaction does not yet support files with deleted rows")]
    DeletedRows,
    #[error("resolving compaction sort column: {0}")]
    SortColumn(ArrowError),
    #[error("duplicate compaction sort column: {0}")]
    DuplicateSortColumn(String),
    #[error("output row group size must be between 1 and {maximum} rows, got {0}", maximum = super::super::ROW_GROUP_ROWS)]
    InvalidOutputRowGroupRows(usize),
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
