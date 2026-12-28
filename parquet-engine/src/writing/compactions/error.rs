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

#[derive(Debug, thiserror::Error)]
#[error("rows in or before row group {row_group} of {file} violate the declared sort order")]
pub(super) struct UnsortedInput {
    pub file: String,
    /// Row group within the offending file, for diagnostics.
    pub row_group: usize,
    /// Index in the input table, used to identify the file to skip.
    pub table_row_group: usize,
}

impl MultipartError {
    /// An ordering error identifies the input to exclude when selecting the next merge.
    pub fn unsorted_input_row_group(&self) -> Option<usize> {
        let Self::Pipeline(dispatch::DataFlowError::Operation(dispatch::OperationError::Unary(
            dispatch::UnaryError::Operator(error),
        ))) = self
        else {
            return None;
        };
        error
            .downcast_ref::<UnsortedInput>()
            .map(|input| input.table_row_group)
    }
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
