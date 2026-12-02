//! Which files a scan reads, selected through the parts of the table's data
//! manifests the cache holds ([`manifest_reader`](super::manifest_reader)),
//! of which a scan reads the columns its filters compare.
//!
//! A scan's files come in the order its version fixes and nothing sorts:
//! partition by partition in their order, a partition's manifests in
//! manifest-list order, and a manifest's files as it lists them.
//!
//! What a scan's filters require is resolved once (`FileSelector`): of a
//! manifest by its manifest-list entry, of a partition by its tuple, and of
//! a file by the bounds its manifest records for the columns the filters
//! compare. The filters are bound to the table's schema once, and
//! projected once onto each partition spec the table lists. A scan's
//! partitions are those the manifests the filters cannot rule out hold a
//! file of, whose tuple the filters keep.

use std::sync::Arc;

use arrow_buffer::BooleanBuffer;
use iceberg::expr::{BoundPredicate, PredicateOperator};
use iceberg::spec::{Datum, NestedField, Schema, TableMetadata};
use object_storage::ObjectPath;
use planner::expression::Expression;

use super::manifest_reader::{ManifestReader, PartitionSlice, WantedPartitions};
use super::{SelectedFiles, Table};
use crate::files::manifest_list::ListedManifest;
use crate::files::partition::Partition;
use crate::files::pruning::{self, ComparedColumn, FieldRange, PartitionPruner};
use crate::table_metadata_cache::CachedPartKey;
use crate::{Error, Result};

impl Table {
    /// What a scan over the filters of `selector` selects: the files it
    /// reads, each located for reading, in the order
    /// [`visit_selected_files`](Self::visit_selected_files) goes through
    /// them, and the parts of the table's manifests they were selected
    /// through.
    pub(crate) fn select_scan_files(&self, selector: &FileSelector) -> Result<SelectedFiles> {
        let mut files = Vec::new();
        let read_parts = self.visit_selected_files(selector, &[], |slice, is_selected| {
            for position in is_selected.set_indices() {
                files.push(self.location.locate_file_at_path(
                    &ObjectPath::new(slice.files.path(position)),
                    slice.files.size(position),
                )?);
            }
            Ok(())
        })?;
        Ok(SelectedFiles { files, read_parts })
    }

    /// Go through the files a scan over the filters of `selector` selects,
    /// those that the files' partition values and column bounds cannot rule
    /// out: `visit` is handed the files of each partition in each manifest,
    /// read with the bounds of the columns the filters compare and of the
    /// fields `bounded_field_ids`, with a bit for each file, set for one the
    /// scan reads. They come by partition in their order, a partition's
    /// manifests in manifest-list order and a manifest's files as it lists
    /// them. Hands back where the parts of the table's manifests the files
    /// were selected through are.
    ///
    /// Only the manifests whose manifest-list entries the filters cannot
    /// rule out are looked at, and of those only the partitions the
    /// filters keep are read. A manifest is read and parsed only for a
    /// part of it the cache does not hold, and one parsed to learn its
    /// partitions leaves the files of the kept ones with the reader.
    pub(crate) fn visit_selected_files(
        &self,
        selector: &FileSelector,
        bounded_field_ids: &[i32],
        mut visit: impl FnMut(&PartitionSlice, &BooleanBuffer) -> Result<()>,
    ) -> Result<Vec<CachedPartKey>> {
        let field_ids = selector.compared_field_ids();
        let field_ids = field_ids.chain(bounded_field_ids.iter().copied());
        let mut reader = ManifestReader::new(self, field_ids.collect());
        let invalid_partition_metadata = |source| Error::InvalidPartitionMetadata {
            table: self.name.to_string(),
            source: Box::new(source),
        };
        let manifests = selector.select_manifests(self.manifest_list.list_data_manifests());
        let mut tuple_values = Vec::new();
        let mut keeps = |partition: &Arc<Partition>| {
            selector
                .may_partition_match(partition, &mut tuple_values)
                .map_err(invalid_partition_metadata)
        };
        let partitions =
            reader.match_partitions(&manifests, WantedPartitions::Matching(&mut keeps))?;
        let partition_slices = reader.load_slices(&partitions)?;

        let mut file_count = 0;
        for slice in partition_slices.iter().flatten() {
            let is_selected = selector.select_files(slice);
            file_count += is_selected.count_set_bits();
            visit(slice, &is_selected)?;
        }
        tracing::debug!(
            table = %self.name,
            partitions = partitions.len(),
            files = file_count,
            "selected Iceberg files"
        );
        Ok(reader.read_parts)
    }
}

/// How the files of each schema a table lists record some columns of its
/// current schema, resolved once for all of them.
pub(crate) struct ColumnsPerSchema {
    /// The columns as the files of each listed schema record them, in the
    /// order they were given, by schema id in order.
    listed: Vec<(i32, Vec<ComparedColumn>)>,
    /// The columns as the files of a schema the table does not list record
    /// them.
    unlisted: Vec<ComparedColumn>,
}

impl ColumnsPerSchema {
    /// `columns`, fields of the current schema of the table `metadata`
    /// describes, as the files of each schema it lists record them.
    pub(crate) fn resolve(metadata: &TableMetadata, columns: &[&NestedField]) -> Self {
        let resolve_columns = |file_schema: Option<&Schema>| -> Vec<ComparedColumn> {
            columns
                .iter()
                .map(|column| ComparedColumn::resolve(column, file_schema))
                .collect()
        };
        let mut listed: Vec<(i32, Vec<ComparedColumn>)> = metadata
            .schemas_iter()
            .map(|file_schema| (file_schema.schema_id(), resolve_columns(Some(file_schema))))
            .collect();
        listed.sort_unstable_by_key(|(schema_id, _)| *schema_id);
        Self {
            listed,
            unlisted: resolve_columns(None),
        }
    }

    /// The columns as the files written under the schema `schema_id`
    /// record them, in the order they were given.
    pub(crate) fn find(&self, schema_id: i32) -> &[ComparedColumn] {
        match find_by_id(&self.listed, schema_id) {
            Some(columns) => columns,
            None => &self.unlisted,
        }
    }

    /// The ids of the columns' fields, in the order the columns were given.
    pub(crate) fn list_field_ids(&self) -> impl Iterator<Item = i32> {
        self.unlisted.iter().map(ComparedColumn::field_id)
    }
}

/// What a scan's filters require of a table's partitions and files,
/// resolved once for all of them: a file is described by the bounds its
/// manifest records for its columns, and by the partition values of the
/// spec it was written under when the table lists that spec.
pub(crate) struct FileSelector {
    row_filters: Vec<BoundPredicate>,
    /// What the filters require of a tuple of each partition spec the table
    /// lists, in spec id order.
    partition_pruners: Vec<(i32, PartitionPruner)>,
    /// How the files of each schema the table lists record the columns the
    /// filters compare.
    compared_columns: ColumnsPerSchema,
}

impl FileSelector {
    /// What `filters` require of the files of the table `metadata`
    /// describes.
    pub(crate) fn new(metadata: &TableMetadata, filters: &[Expression]) -> iceberg::Result<Self> {
        let schema = metadata.current_schema();
        let row_filters = pruning::bind_filters(schema, filters);
        let mut partition_pruners = Vec::new();
        for partition_spec in metadata.partition_specs_iter() {
            let pruner = PartitionPruner::new(schema, partition_spec, &row_filters)?;
            partition_pruners.push((partition_spec.spec_id(), pruner));
        }
        partition_pruners.sort_unstable_by_key(|(spec_id, _)| *spec_id);
        let compared_columns =
            ColumnsPerSchema::resolve(metadata, &pruning::list_compared_fields(&row_filters));
        Ok(Self {
            row_filters,
            partition_pruners,
            compared_columns,
        })
    }

    /// Those of `manifests` whose files may hold a row satisfying every
    /// filter, by the partition summaries of their manifest-list entries
    /// against what the filters require of a tuple of each one's spec. A
    /// manifest of a spec the table does not list is kept.
    pub(crate) fn select_manifests<'m>(
        &self,
        manifests: &'m [ListedManifest],
    ) -> Vec<&'m ListedManifest> {
        let may_match = |manifest: &&ListedManifest| {
            let pruner = find_by_id(&self.partition_pruners, manifest.file().partition_spec_id);
            pruner.is_none_or(|pruner| manifest.may_match_predicate(pruner.partition_filter()))
        };
        manifests.iter().filter(may_match).collect()
    }

    /// Whether a file of `partition` may hold a row satisfying every filter,
    /// by the partition's tuple alone. `values` is scratch space the caller
    /// keeps from one partition to the next.
    pub(crate) fn may_partition_match(
        &self,
        partition: &Partition,
        values: &mut Vec<FieldRange>,
    ) -> iceberg::Result<bool> {
        match find_by_id(&self.partition_pruners, partition.spec_id()) {
            Some(pruner) => pruner.may_partition_match(partition.tuple(), values),
            None => Ok(true),
        }
    }

    /// The ids of the fields the filters compare with constants, each once:
    /// the columns whose bounds [`select_files`](Self::select_files) reads.
    pub(crate) fn compared_field_ids(&self) -> impl Iterator<Item = i32> {
        self.compared_columns.list_field_ids()
    }

    /// The files of `slice`, those of one partition whose tuple the
    /// filters keep in one manifest, read with the bounds of the compared
    /// columns, whose column bounds may hold a row satisfying every filter:
    /// a bit for each file, set for one that is.
    pub(crate) fn select_files(&self, slice: &PartitionSlice) -> BooleanBuffer {
        let files = &slice.files;
        let selection = BoundsSelection {
            columns: self.compared_columns.find(files.schema_id()),
            file_count: files.count_files(),
            slice,
        };
        let mut selected = BooleanBuffer::new_set(files.count_files());
        for row_filter in &self.row_filters {
            selected &= &selection.may_match_predicate(row_filter);
        }
        selected
    }
}

/// What one manifest records of the columns a scan's filters compare, in
/// the files of one partition: which of those files may hold something a
/// predicate is true for.
struct BoundsSelection<'s> {
    /// How the files of the manifest record the compared columns.
    columns: &'s [ComparedColumn],
    file_count: usize,
    /// The files, with what the manifest records of the compared columns
    /// in them.
    slice: &'s PartitionSlice,
}

impl BoundsSelection<'_> {
    /// A bit for each file: whether it may hold something `predicate` is
    /// true for, what [`pruning::may_match_predicate`] answers of the file's
    /// manifest entry. The bits of a predicate's two sides are combined a
    /// word at a time.
    fn may_match_predicate(&self, predicate: &BoundPredicate) -> BooleanBuffer {
        match predicate {
            BoundPredicate::AlwaysFalse => BooleanBuffer::new_unset(self.file_count),
            BoundPredicate::And(children) => {
                let [left, right] = children.inputs();
                &self.may_match_predicate(left) & &self.may_match_predicate(right)
            }
            BoundPredicate::Or(children) => {
                let [left, right] = children.inputs();
                &self.may_match_predicate(left) | &self.may_match_predicate(right)
            }
            BoundPredicate::Binary(comparison) => self.may_match_comparison(
                comparison.term().field().id,
                comparison.op(),
                std::iter::once(comparison.literal()),
            ),
            // A field is in the set when it equals one of its values.
            BoundPredicate::Set(set) if set.op() == PredicateOperator::In => self
                .may_match_comparison(
                    set.term().field().id,
                    PredicateOperator::Eq,
                    set.literals().iter(),
                ),
            _ => BooleanBuffer::new_set(self.file_count),
        }
    }

    /// A bit for each file: whether it may hold a value of the field
    /// `field_id` that satisfies `<operator> constant` for one of
    /// `constants`. A field that is none of the compared columns is
    /// unknown, and may.
    fn may_match_comparison<'c>(
        &self,
        field_id: i32,
        operator: PredicateOperator,
        constants: impl ExactSizeIterator<Item = &'c Datum>,
    ) -> BooleanBuffer {
        let Some(column) = self
            .columns
            .iter()
            .find(|column| column.field_id() == field_id)
        else {
            return BooleanBuffer::new_set(self.file_count);
        };
        let Some(bounds) = self.slice.find_bounds(field_id) else {
            // The manifest records nothing of the column: its values are
            // unknown in a file that has the column, and all NULL in one
            // that does not.
            return if column.is_written() && constants.len() > 0 {
                BooleanBuffer::new_set(self.file_count)
            } else {
                BooleanBuffer::new_unset(self.file_count)
            };
        };
        constants.fold(
            BooleanBuffer::new_unset(self.file_count),
            |satisfied, constant| {
                &satisfied | &bounds.may_match_comparison(column, operator, constant)
            },
        )
    }
}

/// The entry under `id` of `entries`, which are in id order.
fn find_by_id<Entry>(entries: &[(i32, Entry)], id: i32) -> Option<&Entry> {
    let position = entries
        .binary_search_by_key(&id, |(entry_id, _)| *entry_id)
        .ok()?;
    Some(&entries[position].1)
}
