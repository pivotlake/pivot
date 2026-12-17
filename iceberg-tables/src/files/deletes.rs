//! The snapshot's deletion vectors: reading the bitmaps of the data files a
//! scan reads, and counting the rows they delete, from the delete manifests
//! the pruning kept. Only deletion vectors are applied: any other delete file
//! fails the table rather than being skipped.

use std::collections::HashMap;

use dispatch::DataFlowDispatcher;
use dispatch::io::FileRange;
use iceberg::delete_vector::DeleteVector;
use iceberg::spec::{DataContentType, DataFileFormat, Manifest};
use object_storage::{DataFile, FileSlice, ObjectPath, load_file_slices};
use roaring::RoaringTreemap;

use crate::metadata::layout::TableLocation;
use crate::{Error, Result};

/// What a delete manifest entry records of a deletion vector: where its blob
/// lies in its Puffin file, and how many rows it deletes.
#[derive(Debug)]
struct DeletionVectorMetadata {
    puffin_path: String,
    puffin_size: u64,
    offset: u64,
    length: u64,
    /// The spec's "cardinality", which the entry records as `record_count`.
    deleted_row_count: u64,
}

/// The deletion vector of each of `files`, decoded to the positions it
/// deletes, among the ones the delete manifests `manifests` declare: one per
/// file, in order, `None` for a file without one. The blobs of the files a
/// commit touched share one Puffin file; only the blobs of `files` are read
/// from it.
pub(crate) fn read_deletion_vectors(
    manifests: Vec<Manifest>,
    files: &[DataFile],
    location: &TableLocation,
    dispatcher: &DataFlowDispatcher,
) -> Result<Vec<Option<RoaringTreemap>>> {
    let by_data_file = locate_deletion_vectors(manifests, location)?;
    let metadata: Vec<Option<&DeletionVectorMetadata>> = files
        .iter()
        .map(|file| {
            let path = location.find_path_for_uri(file.file.path.as_str())?;
            Ok(by_data_file.get(&path))
        })
        .collect::<Result<_>>()?;
    let mut blobs = Vec::new();
    for (metadata, file) in metadata.iter().zip(files) {
        let Some(metadata) = metadata else {
            continue;
        };
        let end = metadata.offset.checked_add(metadata.length);
        if end.is_none_or(|end| end > metadata.puffin_size) {
            return Err(Error::DeletionVector {
                file: file.file.path.to_string(),
                message: format!(
                    "its blob at offset {} of {} bytes is past the end of `{}`",
                    metadata.offset, metadata.length, metadata.puffin_path
                ),
            });
        }
        blobs.push(FileSlice {
            file: location.locate_file_at_uri(&metadata.puffin_path, metadata.puffin_size)?,
            range: FileRange::new(metadata.offset as usize, metadata.length as usize),
        });
    }
    // One read per blob, in the order of `files`.
    let mut loaded = load_file_slices(dispatcher, &blobs)?.into_iter();
    metadata
        .iter()
        .zip(files)
        .map(|(metadata, file)| {
            if metadata.is_none() {
                return Ok(None);
            }
            let blob = loaded.next().expect("one read per deletion vector").bytes;
            let deleted =
                DeleteVector::deserialize(&blob).map_err(|source| Error::DeletionVector {
                    file: file.file.path.to_string(),
                    message: source.to_string(),
                })?;
            Ok(Some(deleted.into_treemap()))
        })
        .collect()
}

/// How many rows the deletion vectors the delete manifests `manifests` of
/// the table at `location` declare delete in all, each one's count as its
/// entry records it, with no bitmap read.
pub(crate) fn count_deleted_rows(
    manifests: Vec<Manifest>,
    location: &TableLocation,
) -> Result<u64> {
    sum_deleted_rows(&locate_deletion_vectors(manifests, location)?)
}

fn sum_deleted_rows(by_data_file: &HashMap<ObjectPath, DeletionVectorMetadata>) -> Result<u64> {
    by_data_file
        .iter()
        .try_fold(0u64, |total, (data_file, entry)| {
            total
                .checked_add(entry.deleted_row_count)
                .ok_or_else(|| Error::DeletionVector {
                    file: data_file.to_string(),
                    message: "its deleted row count overflows the total".to_string(),
                })
        })
}

/// Whether `file`, which a manifest entry names, is a deletion vector: the
/// deleted positions of one data file, kept as one blob of a Puffin file
/// that holds the vectors of every data file its commit touched.
pub(crate) fn is_deletion_vector(file: &iceberg::spec::DataFile) -> bool {
    file.content_type() == DataContentType::PositionDeletes
        && file.file_format() == DataFileFormat::Puffin
}

/// Where the deletion vector each live entry of `manifests` declares lies,
/// by the path the table at `location` names the data file it applies to
/// by, which is one for every spelling of the file's URI. A snapshot keeps
/// one per data file: a second one is corrupt, not a second set of deletes.
fn locate_deletion_vectors(
    manifests: Vec<Manifest>,
    location: &TableLocation,
) -> Result<HashMap<ObjectPath, DeletionVectorMetadata>> {
    let mut by_data_file = HashMap::new();
    for manifest in manifests {
        for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
            let file = entry.data_file();
            if !is_deletion_vector(file) {
                return Err(Error::DeleteFile {
                    file: file.file_path().to_string(),
                });
            }
            let invalid = |message: &str| Error::DeletionVector {
                file: file.file_path().to_string(),
                message: message.to_string(),
            };
            let data_file = file
                .referenced_data_file()
                .ok_or_else(|| invalid("it names no referenced data file"))?;
            let offset = file
                .content_offset()
                .ok_or_else(|| invalid("it has no content offset"))?;
            let length = file
                .content_size_in_bytes()
                .ok_or_else(|| invalid("it has no content size"))?;
            let (Ok(offset), Ok(length)) = (u64::try_from(offset), u64::try_from(length)) else {
                return Err(invalid("its content offset or size is negative"));
            };
            let metadata = DeletionVectorMetadata {
                puffin_path: file.file_path().to_string(),
                puffin_size: file.file_size_in_bytes(),
                offset,
                length,
                deleted_row_count: file.record_count(),
            };
            let data_file_path = location.find_path_for_uri(&data_file)?;
            if by_data_file.insert(data_file_path, metadata).is_some() {
                return Err(Error::DeletionVector {
                    file: data_file,
                    message: "two live deletion vectors reference it".to_string(),
                });
            }
        }
    }
    Ok(by_data_file)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use iceberg::spec::{
        DataFile, DataFileBuilder, FormatVersion, ManifestContentType, ManifestEntry,
        ManifestMetadata, ManifestStatus, NestedField, PartitionSpec, PrimitiveType, Schema, Type,
    };
    use object_storage::LocalStore;
    use planner::catalog::SchemaQualifiedTableName;

    /// Where a table in the directory `/t` of the local filesystem is.
    fn table_location() -> TableLocation {
        TableLocation::in_datastore_store(
            &SchemaQualifiedTableName::new("db", "t"),
            Arc::new(LocalStore::new("/").unwrap()),
            ObjectPath::new("t"),
        )
        .unwrap()
    }

    fn deletes_manifest(files: Vec<DataFile>) -> Manifest {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap(),
        );
        Manifest::new(
            ManifestMetadata {
                schema: schema.clone(),
                schema_id: schema.schema_id(),
                partition_spec: PartitionSpec::builder(schema).build().unwrap(),
                format_version: FormatVersion::V3,
                content: ManifestContentType::Deletes,
            },
            files
                .into_iter()
                .map(|file| {
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(file)
                        .build()
                })
                .collect(),
        )
    }

    /// A deletion vector of `deleted_rows` rows of `data_file`, in `puffin`.
    fn deletion_vector(puffin: &str, data_file: &str, deleted_rows: u64) -> DataFileBuilder {
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::PositionDeletes)
            .file_path(puffin.into())
            .file_format(DataFileFormat::Puffin)
            .file_size_in_bytes(100)
            .record_count(deleted_rows)
            .referenced_data_file(Some(data_file.into()))
            .content_offset(Some(4))
            .content_size_in_bytes(Some(40));
        builder
    }

    #[test]
    fn each_data_file_has_its_deletion_vector_and_the_counts_add_up() {
        let manifest = deletes_manifest(vec![
            deletion_vector("dv-1.puffin", "file:///t/a.parquet", 3)
                .build()
                .unwrap(),
            deletion_vector("dv-1.puffin", "file:///t/b.parquet", 4)
                .build()
                .unwrap(),
        ]);

        let metadata = locate_deletion_vectors(vec![manifest], &table_location()).unwrap();

        assert_eq!(sum_deleted_rows(&metadata).unwrap(), 7);
        assert_eq!(metadata[&ObjectPath::new("b.parquet")].deleted_row_count, 4);
        assert!(!metadata.contains_key(&ObjectPath::new("c.parquet")));
    }

    #[test]
    fn a_second_deletion_vector_for_a_data_file_is_refused_however_it_spells_the_file() {
        for second_spelling in ["file:///t/a.parquet", "file:/t/a.parquet"] {
            let manifest = deletes_manifest(vec![
                deletion_vector("dv-1.puffin", "file:///t/a.parquet", 3)
                    .build()
                    .unwrap(),
                deletion_vector("dv-2.puffin", second_spelling, 5)
                    .build()
                    .unwrap(),
            ]);

            let error = locate_deletion_vectors(vec![manifest], &table_location()).unwrap_err();

            assert!(
                error.to_string().contains("two live deletion vectors"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_delete_file_that_is_not_a_deletion_vector_is_refused() {
        let position_deletes = deletion_vector("deletes.parquet", "file:///t/a.parquet", 3)
            .file_format(DataFileFormat::Parquet)
            .build()
            .unwrap();
        let equality_deletes = deletion_vector("deletes.parquet", "file:///t/a.parquet", 3)
            .content(DataContentType::EqualityDeletes)
            .file_format(DataFileFormat::Parquet)
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap();

        for file in [position_deletes, equality_deletes] {
            let manifest = deletes_manifest(vec![file]);
            let error = locate_deletion_vectors(vec![manifest], &table_location()).unwrap_err();
            assert!(matches!(error, Error::DeleteFile { .. }), "{error}");
        }
    }

    #[test]
    fn a_deletion_vector_without_its_blob_location_is_refused() {
        let manifest = deletes_manifest(vec![
            deletion_vector("dv.puffin", "file:///t/a.parquet", 3)
                .content_offset(None)
                .build()
                .unwrap(),
        ]);

        let error = locate_deletion_vectors(vec![manifest], &table_location()).unwrap_err();

        assert!(error.to_string().contains("no content offset"), "{error}");
    }
}
