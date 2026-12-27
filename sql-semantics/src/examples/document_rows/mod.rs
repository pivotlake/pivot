//! The rows whose document has a number at a path:
//!
//! ```sql
//! SELECT number, CAST(document->'row' AS BIGINT) AS document_row
//! FROM documents WHERE CAST(document->'row' AS BIGINT) = $1
//! ```

pub mod answer_plan;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
