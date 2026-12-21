//! The columns a table declares, and how each file's columns are matched to
//! them when its footer is read.

use planner::catalog::Column;
use std::collections::HashMap;
use std::sync::Arc;

/// The columns a table declares, paired with the rule that matches a file's
/// columns to them. Handed to every footer read of the table, so each row group
/// comes out reconciled with the declared schema the same way.
#[derive(Clone, Debug)]
pub struct TableColumns {
    columns: Arc<[Column]>,
    resolution: ColumnResolution,
    /// For a list field id, the id of its element, itself possibly a list.
    list_elements: Arc<HashMap<i32, i32>>,
}

/// How a file's columns are matched to the declared ones.
#[derive(Clone, Debug)]
pub enum ColumnResolution {
    /// By name, case-insensitively. A row group keeps its file's own column
    /// order and every column the file holds, declared or not; a declared
    /// column the file lacks is simply not there.
    ByName,
    /// By Parquet field id: `field_ids[i]` identifies declared column `i`, allowing
    /// columns to be tracked across renames. File columns are mapped to the declared
    /// schema by field id, renamed to their declared names, and reordered accordingly.
    /// Unknown file columns are dropped, while missing declared columns are read as
    /// NULL. If the file has no field ids, columns are matched by name instead.
    ByFieldId(Arc<[i32]>),
}

impl TableColumns {
    /// Declared columns matched by name (see [`ColumnResolution::ByName`]).
    pub fn by_name(columns: impl Into<Arc<[Column]>>) -> Self {
        Self {
            columns: columns.into(),
            resolution: ColumnResolution::ByName,
            list_elements: Default::default(),
        }
    }

    /// Declared columns matched by field id (see
    /// [`ColumnResolution::ByFieldId`]); `field_ids[i]` is column `i`'s id.
    pub fn by_field_id(
        columns: impl Into<Arc<[Column]>>,
        field_ids: impl Into<Arc<[i32]>>,
    ) -> Self {
        let columns = columns.into();
        let field_ids = field_ids.into();
        assert_eq!(
            columns.len(),
            field_ids.len(),
            "every declared column needs exactly one field id"
        );
        Self {
            columns,
            resolution: ColumnResolution::ByFieldId(field_ids),
            list_elements: Default::default(),
        }
    }

    /// Check the element ids of lists in files that carry field ids.
    pub fn with_list_elements(mut self, elements: HashMap<i32, i32>) -> Self {
        self.list_elements = Arc::new(elements);
        self
    }

    pub(crate) fn element_id(&self, list_id: i32) -> Option<i32> {
        self.list_elements.get(&list_id).copied()
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub fn resolution(&self) -> &ColumnResolution {
        &self.resolution
    }
}
