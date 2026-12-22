//! The snapshot's delete files: matching them to the data files a scan
//! reads, and counting the rows they delete, from the delete manifests the
//! pruning kept. Deletion vectors and Parquet position-delete files are
//! applied; any other delete file fails the table rather than being skipped.
//!
//! Which delete files apply to a data file is decided here, from the
//! manifests alone. The positions themselves are read by the scan, when it
//! reaches the data file: a deletion vector, and a position-delete file
//! whose entry says every row of it names that one data file. A
//! position-delete file that may name several data files is read here, once
//! for all of them, since no scan of one data file can tell which of its
//! rows are another's.
//!
//! A deletion vector's entry names its data file, and that name is given the
//! table's spelling of the root before it is matched, so it finds the file
//! whichever way its writer spelled the root. A position-delete file names
//! data files in its rows and in the bounds of its file-path column, which
//! are compared as they are stored: with the URI the data file's own
//! manifest entry records, as the format has a writer name it.
//!
//! A data file with a deletion vector has no other delete applied to it: a
//! writer adding the vector merges into it every position the file's
//! position-delete files delete, so those are passed over for that file.
//!
//! How many rows a data file has lost is taken from the entries where they
//! say (see [`count_rows_entries_delete`]), so a count of the table's rows
//! reads no deleted position of such a file. A scan that does read them
//! refuses positions that are not as many as the entry counted.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use dispatch::io::FileRange;
use dispatch::{DataFlowDispatcher, Projection};
use iceberg::spec::{
    DataContentType, DataFileFormat, Datum, FormatVersion, Manifest, ManifestFile, PrimitiveLiteral,
};
use object_storage::FileSlice;
use parquet_engine::{
    CollectDeletedPositions, DecodeDeletedPositions, DeleteError, DeletedPositionsBlob,
    DeletedPositionsFile, FileDeletes, OpenDeletedPositions, ParquetTable, TableColumns,
    UnreadDeletes, load_file_row_groups, table_input,
};
use planner::catalog::Column;
use planner::types::Type;
use roaring::RoaringTreemap;

use crate::files::deletion_vector::{open_deletion_vector, read_deletion_vector};
use crate::files::manifest_parts::read_sequence_number;
use crate::metadata::layout::TableLocation;
use crate::{Error, Result};

/// The field ids the spec reserves for a position-delete file's columns: the
/// path of the data file a row deletes from, and the row's position in it.
const FILE_PATH_FIELD_ID: i32 = 2147483546;
const POSITION_FIELD_ID: i32 = 2147483545;

/// A parsed delete manifest with the entry of the manifest list that names
/// it, which holds the sequence number its added files inherit.
pub(crate) struct DeleteManifest<'a> {
    pub(crate) listed: &'a ManifestFile,
    pub(crate) manifest: Manifest,
}

/// A data file a scan reads, as its deletes are found.
#[derive(Clone, Copy)]
pub(crate) struct ScannedFile<'a> {
    /// The URI the scan reads the file at, under the table's spelling of
    /// the root: what the deletion vectors are indexed by.
    pub(crate) scan_uri: &'a str,
    /// The URI the file's manifest entry records, which the rows and the
    /// path bounds of a position-delete file name it by.
    pub(crate) file_uri: &'a str,
    /// The data sequence number, which decides the position-delete files
    /// that apply to the file.
    pub(crate) sequence_number: u64,
}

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

/// What a delete manifest entry records of a Parquet position-delete file,
/// which lists (data file URI, position) rows for any number of data files.
#[derive(Debug)]
struct PositionDeleteFile {
    path: String,
    size: u64,
    /// The file applies to data files of this sequence number or older.
    sequence_number: u64,
    /// How many rows the file holds, each naming one position, which the
    /// entry records as `record_count`.
    position_count: u64,
    /// The one data file every row names, when the entry records it.
    referenced_data_file: Option<String>,
    /// The bounds of the file-path column, when the entry records them.
    path_bounds: Option<(String, String)>,
}

impl PositionDeleteFile {
    /// Whether a row of this file may delete from the data file at `uri`, of
    /// data sequence number `sequence_number`: the data file is not newer
    /// than the deletes, and its URI is one this file may name.
    fn may_delete_from(&self, uri: &str, sequence_number: u64) -> bool {
        self.sequence_number >= sequence_number
            && self
                .referenced_data_file
                .as_ref()
                .is_none_or(|referenced| referenced == uri)
            && self
                .path_bounds
                .as_ref()
                .is_none_or(|(lower, upper)| lower.as_str() <= uri && uri <= upper.as_str())
    }

    /// The one data file every row of this file names, when its entry says
    /// there is one: it records the file, or the same lower and upper bound
    /// for the file-path column.
    fn find_only_data_file(&self) -> Option<&str> {
        match (&self.referenced_data_file, &self.path_bounds) {
            (Some(referenced), _) => Some(referenced),
            (None, Some((lower, upper))) if lower == upper => Some(lower),
            (None, _) => None,
        }
    }
}

/// How many rows position-delete files delete from one data file, when their
/// manifest entries alone say. `files_naming_only_it` are those that apply
/// to the data file and whose every row names it, and
/// `is_named_by_other_files` tells whether a file that may name several data
/// files deletes from it too, or may.
///
/// No file deletes nothing, and one file naming only the data file deletes
/// as many rows as it holds positions. The entries do not say otherwise: two
/// files may each hold the same position, written by commits that did not
/// see one another's, and a file naming several data files does not count
/// its positions per data file.
fn count_rows_entries_delete(
    files_naming_only_it: &[&PositionDeleteFile],
    is_named_by_other_files: bool,
) -> Option<u64> {
    match (files_naming_only_it, is_named_by_other_files) {
        ([], false) => Some(0),
        ([only_file], false) => Some(only_file.position_count),
        _ => None,
    }
}

/// The delete files the delete manifests declare, by kind.
#[derive(Debug)]
pub(crate) struct DeleteFiles {
    /// A snapshot keeps one deletion vector per data file: each by the URI
    /// a scan reads its data file at.
    deletion_vectors: HashMap<String, DeletionVectorMetadata>,
    position_deletes: Vec<PositionDeleteFile>,
}

/// Position-delete files split by how many data files each may name.
struct PositionDeletesByReach<'d> {
    /// Those whose every row names one data file, by that file's URI.
    of_one_data_file: HashMap<&'d str, Vec<&'d PositionDeleteFile>>,
    of_several_data_files: Vec<&'d PositionDeleteFile>,
}

impl<'d> PositionDeletesByReach<'d> {
    fn split(position_deletes: &'d [PositionDeleteFile]) -> Self {
        let mut of_one_data_file: HashMap<&str, Vec<&PositionDeleteFile>> = HashMap::new();
        let mut of_several_data_files = Vec::new();
        for delete_file in position_deletes {
            match delete_file.find_only_data_file() {
                Some(data_file) => of_one_data_file
                    .entry(data_file)
                    .or_default()
                    .push(delete_file),
                None => of_several_data_files.push(delete_file),
            }
        }
        Self {
            of_one_data_file,
            of_several_data_files,
        }
    }

    /// The files that apply to `file` and whose every row names it.
    fn list_files_naming_only(&self, file: &ScannedFile) -> Vec<&'d PositionDeleteFile> {
        self.of_one_data_file
            .get(file.file_uri)
            .into_iter()
            .flatten()
            .filter(|delete_file| delete_file.sequence_number >= file.sequence_number)
            .copied()
            .collect()
    }
}

/// What the delete manifests `manifests`, of a table of `format_version`,
/// delete from each of `files`: one per file, in order, `None` for a file
/// nothing deletes from.
///
/// A file's deletion vector is left for the scan to read when it reaches the
/// file, and is all that deletes from it: it comes back as where its blob is
/// stored, with the count of the rows it deletes, which its entry records.
/// The blobs of the files a commit touched share one Puffin file, and only
/// the blob of the file is read from it.
///
/// A file with no deletion vector loses the rows its position-delete files
/// name. Each of those whose every row names the file is left for the scan
/// to read too, and comes back as where it is stored. A position-delete file
/// that may name several data files is read here, when its sequence number
/// and the URIs it may name admit one of `files` with no deletion vector,
/// and only its rows naming such a file count: their positions come back
/// read.
pub(crate) fn locate_file_deletes(
    manifests: &[DeleteManifest],
    format_version: FormatVersion,
    files: &[ScannedFile],
    location: &TableLocation,
    dispatcher: &DataFlowDispatcher,
) -> Result<Vec<Option<FileDeletes>>> {
    let delete_files = locate_delete_files(manifests, format_version, location)?;
    let position_deletes = PositionDeletesByReach::split(&delete_files.position_deletes);
    let mut read = read_position_deletes(
        &position_deletes.of_several_data_files,
        files,
        &delete_files.deletion_vectors,
        location,
        dispatcher,
    )?;
    files
        .iter()
        .zip(read.iter_mut())
        .map(|(file, read)| {
            if let Some(deletion_vector) = delete_files.deletion_vectors.get(file.scan_uri) {
                let blob = locate_deletion_vector(deletion_vector, file, location)?;
                return Ok(Some(FileDeletes::new(
                    None,
                    Some(UnreadDeletes::Blob(blob)),
                    Some(deletion_vector.deleted_row_count),
                )));
            }
            let files_naming_only_it = position_deletes.list_files_naming_only(file);
            let read = read.take();
            if read.is_none() && files_naming_only_it.is_empty() {
                return Ok(None);
            }
            // The files naming several data files are read: a row of one
            // names this file exactly when it has positions read.
            let deleted_row_count =
                count_rows_entries_delete(&files_naming_only_it, read.is_some());
            let position_files = files_naming_only_it
                .into_iter()
                .map(|delete_file| {
                    Ok(DeletedPositionsFile {
                        file: location.locate_file_at_uri(&delete_file.path, delete_file.size)?,
                        columns: build_position_delete_columns(),
                        collect: collect_positions_deleted_from(file.file_uri, &delete_file.path),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let unread =
                (!position_files.is_empty()).then(|| UnreadDeletes::ParquetFiles(position_files));
            Ok(Some(FileDeletes::new(read, unread, deleted_row_count)))
        })
        .collect()
}

/// Where the blob of `deletion_vector`, the deletion vector of `file`, is
/// stored, with how it decodes to the positions it deletes.
fn locate_deletion_vector(
    deletion_vector: &DeletionVectorMetadata,
    file: &ScannedFile,
    location: &TableLocation,
) -> Result<DeletedPositionsBlob> {
    let end = deletion_vector.offset.checked_add(deletion_vector.length);
    if end.is_none_or(|end| end > deletion_vector.puffin_size) {
        return Err(Error::DeletionVector {
            file: file.scan_uri.to_string(),
            message: format!(
                "its blob at offset {} of {} bytes is past the end of `{}`",
                deletion_vector.offset, deletion_vector.length, deletion_vector.puffin_path
            ),
        });
    }
    let data_file: Arc<str> = Arc::from(file.scan_uri);
    let invalid = move |message: String| Error::DeletionVector {
        file: data_file.to_string(),
        message,
    };
    let invalid_blob = invalid.clone();
    let decode: DecodeDeletedPositions = Arc::new(move |blob, deleted| {
        read_deletion_vector(blob, deleted).map_err(&invalid_blob)?;
        Ok(())
    });
    let open_in_place: OpenDeletedPositions = Arc::new(move |blob, row_count| {
        Ok(open_deletion_vector(blob, row_count).map_err(&invalid)?)
    });
    Ok(DeletedPositionsBlob {
        slice: FileSlice {
            file: location
                .locate_file_at_uri(&deletion_vector.puffin_path, deletion_vector.puffin_size)?,
            range: FileRange::new(
                deletion_vector.offset as usize,
                deletion_vector.length as usize,
            ),
        },
        decode,
        open_in_place: Some(open_in_place),
    })
}

/// What takes the positions deleted from the data file at `data_file` out of
/// each batch of the position-delete file at `delete_file`. A row naming
/// another data file is passed over.
///
/// A file lists its rows by data file, so the rows naming one data file come
/// in a run, and the rows decoded from one dictionary entry share their
/// string view: the path is compared once per run of equal views, and the
/// run's positions are added together.
fn collect_positions_deleted_from(data_file: &str, delete_file: &str) -> CollectDeletedPositions {
    let (data_file, delete_file) = (data_file.to_string(), delete_file.to_string());
    Arc::new(move |batch, deleted| {
        let invalid = |message: String| {
            Box::new(Error::PositionDeleteFile {
                file: delete_file.clone(),
                message,
            }) as DeleteError
        };
        let (uris, positions) = position_delete_columns(batch, &delete_file)?;
        let views = uris.views();
        let positions = positions.values();
        let mut run_start = 0;
        while run_start < views.len() {
            let view = views[run_start];
            let run_end = views[run_start..]
                .iter()
                .position(|&other| other != view)
                .map_or(views.len(), |run_len| run_start + run_len);
            if uris.value(run_start) == data_file {
                deleted
                    .add_positions(&positions[run_start..run_end])
                    .map_err(|error| invalid(error.to_string()))?;
            }
            run_start = run_end;
        }
        Ok(())
    })
}

/// The file-path and position columns of `batch`, a batch of the
/// position-delete file at `delete_file`, neither with a null.
fn position_delete_columns<'a>(
    batch: &'a RecordBatch,
    delete_file: &str,
) -> Result<(&'a StringViewArray, &'a Int64Array)> {
    let invalid = |message: &str| Error::PositionDeleteFile {
        file: delete_file.to_string(),
        message: message.to_string(),
    };
    let uris = batch
        .column(0)
        .as_string_view_opt()
        .ok_or_else(|| invalid("its file-path column is not a string column"))?;
    let positions = batch
        .column(1)
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| invalid("its position column is not a long column"))?;
    if uris.null_count() > 0 || positions.null_count() > 0 {
        return Err(invalid("a row has no file path or no position"));
    }
    Ok((uris, positions))
}

/// The position a row of the position-delete file at `delete_file` names, as
/// the file stores it.
struct StoredPosition<'a> {
    position: i64,
    delete_file: &'a str,
}

impl StoredPosition<'_> {
    /// The position in the data file.
    fn read(&self) -> Result<u64> {
        u64::try_from(self.position).map_err(|_| Error::PositionDeleteFile {
            file: self.delete_file.to_string(),
            message: "a row has a negative position".to_string(),
        })
    }
}

/// Hand `visit` each row of `batch`, a batch of the position-delete file at
/// `delete_file`: the URI of the data file the row names, and the position
/// in it.
fn visit_position_delete_rows(
    batch: &RecordBatch,
    delete_file: &str,
    mut visit: impl FnMut(&str, StoredPosition) -> Result<()>,
) -> Result<()> {
    let (uris, positions) = position_delete_columns(batch, delete_file)?;
    for (uri, &position) in uris.iter().flatten().zip(positions.values()) {
        visit(
            uri,
            StoredPosition {
                position,
                delete_file,
            },
        )?;
    }
    Ok(())
}

/// The positions `position_deletes` delete from each of `files`: one bitmap
/// per file, in order, `None` for a file none of them deletes from. They
/// delete from no file with one of `deletion_vectors`. Each delete file that
/// may name another of `files` is decoded whole; a row naming a file it may
/// not delete from is passed over.
fn read_position_deletes(
    position_deletes: &[&PositionDeleteFile],
    files: &[ScannedFile],
    deletion_vectors: &HashMap<String, DeletionVectorMetadata>,
    location: &TableLocation,
    dispatcher: &DataFlowDispatcher,
) -> Result<Vec<Option<RoaringTreemap>>> {
    let mut deleted: Vec<Option<RoaringTreemap>> = files.iter().map(|_| None).collect();
    let reads: Vec<(&PositionDeleteFile, HashMap<&str, usize>)> = position_deletes
        .iter()
        .map(|delete_file| {
            let targets: HashMap<&str, usize> = files
                .iter()
                .enumerate()
                .filter(|(_, file)| !deletion_vectors.contains_key(file.scan_uri))
                .filter(|(_, file)| {
                    delete_file.may_delete_from(file.file_uri, file.sequence_number)
                })
                .map(|(index, file)| (file.file_uri, index))
                .collect();
            (*delete_file, targets)
        })
        .filter(|(_, targets)| !targets.is_empty())
        .collect();
    let located = reads
        .iter()
        .map(|(delete_file, _)| location.locate_file_at_uri(&delete_file.path, delete_file.size))
        .collect::<Result<Vec<_>>>()?;
    let footers = load_file_row_groups(dispatcher, &located, build_position_delete_columns())?;
    for ((delete_file, targets), footer) in reads.into_iter().zip(footers) {
        if footer.row_groups.is_empty() {
            continue;
        }
        let table = Arc::new(ParquetTable::new(footer.row_groups));
        let batches = table_input(dispatcher, &table, Projection::all(2), false).collect()?;
        for batch in batches {
            visit_position_delete_rows(&batch, &delete_file.path, |uri, position| {
                if let Some(&index) = targets.get(uri) {
                    deleted[index]
                        .get_or_insert_with(RoaringTreemap::new)
                        .insert(position.read()?);
                }
                Ok(())
            })?;
        }
    }
    Ok(deleted)
}

/// The columns a position-delete file is read by, matched by the field ids
/// the spec reserves for them; the deleted row's values, when kept, are not
/// read.
fn build_position_delete_columns() -> TableColumns {
    TableColumns::by_field_id(
        vec![
            Column {
                name: "file_path".to_string(),
                col_type: Type::Utf8,
            },
            Column {
                name: "pos".to_string(),
                col_type: Type::Int64,
            },
        ],
        vec![FILE_PATH_FIELD_ID, POSITION_FIELD_ID],
    )
}

impl DeleteFiles {
    /// Whether a position-delete file is among them: how many rows they
    /// delete then depends on the data files of the snapshot (see
    /// [`count_rows_deleted_from`](Self::count_rows_deleted_from)).
    pub(crate) fn has_position_deletes(&self) -> bool {
        !self.position_deletes.is_empty()
    }

    /// How many rows the deletion vectors delete in all, from their entries
    /// alone: the sum of their counts, each exact.
    pub(crate) fn count_rows_deletion_vectors_delete(&self) -> Result<u64> {
        sum_deleted_rows(&self.deletion_vectors)
    }

    /// How many rows the delete files delete from `files`, every data file
    /// of the snapshot, from their entries alone. A file's deletion vector
    /// counts its rows, and so do the position-delete files that apply to a
    /// file with none, where their entries say (see
    /// [`count_rows_entries_delete`]). `None` when those of one file do not,
    /// or the total overflows.
    pub(crate) fn count_rows_deleted_from(&self, files: &[ScannedFile]) -> Result<Option<u64>> {
        let position_deletes = PositionDeletesByReach::split(&self.position_deletes);
        let mut total = 0u64;
        for file in files {
            let deleted_rows = match self.deletion_vectors.get(file.scan_uri) {
                Some(deletion_vector) => deletion_vector.deleted_row_count,
                None => {
                    let files_naming_only_it = position_deletes.list_files_naming_only(file);
                    let is_named_by_other_files = position_deletes
                        .of_several_data_files
                        .iter()
                        .any(|other| other.may_delete_from(file.file_uri, file.sequence_number));
                    let counted =
                        count_rows_entries_delete(&files_naming_only_it, is_named_by_other_files);
                    let Some(deleted_rows) = counted else {
                        return Ok(None);
                    };
                    deleted_rows
                }
            };
            let Some(counted) = total.checked_add(deleted_rows) else {
                return Ok(None);
            };
            total = counted;
        }
        Ok(Some(total))
    }
}

fn sum_deleted_rows(by_data_file: &HashMap<String, DeletionVectorMetadata>) -> Result<u64> {
    by_data_file
        .iter()
        .try_fold(0u64, |total, (data_file, entry)| {
            total
                .checked_add(entry.deleted_row_count)
                .ok_or_else(|| Error::DeletionVector {
                    file: data_file.clone(),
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

/// The delete files each live entry of `manifests` declares: the deletion
/// vectors and the position-delete files.
///
/// Index live vectors by the URI the scan uses for each data file.
/// A snapshot may have only one vector per file, even when different
/// writers spell the same bucket as `s3://` and `s3a://`.
pub(crate) fn locate_delete_files(
    manifests: &[DeleteManifest],
    format_version: FormatVersion,
    location: &TableLocation,
) -> Result<DeleteFiles> {
    let mut deletion_vectors = HashMap::new();
    let mut position_deletes = Vec::new();
    for DeleteManifest { listed, manifest } in manifests {
        for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
            let file = entry.data_file();
            match (file.content_type(), file.file_format()) {
                (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
                    let (data_file, metadata) = describe_deletion_vector(file)?;
                    let scan_uri = location.normalize_uri_root(&data_file)?;
                    if deletion_vectors.insert(scan_uri, metadata).is_some() {
                        return Err(Error::DeletionVector {
                            file: data_file,
                            message: "two live deletion vectors reference it".to_string(),
                        });
                    }
                }
                (DataContentType::PositionDeletes, DataFileFormat::Parquet) => {
                    let sequence_number = read_sequence_number(entry, listed, format_version)?;
                    position_deletes.push(describe_position_delete_file(file, sequence_number)?);
                }
                _ => {
                    return Err(Error::DeleteFile {
                        file: file.file_path().to_string(),
                    });
                }
            }
        }
    }
    Ok(DeleteFiles {
        deletion_vectors,
        position_deletes,
    })
}

/// The data file the deletion vector `file` applies to, and where its blob
/// lies.
fn describe_deletion_vector(
    file: &iceberg::spec::DataFile,
) -> Result<(String, DeletionVectorMetadata)> {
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
    Ok((data_file, metadata))
}

/// The position-delete file `file`, of data sequence number
/// `sequence_number`, with what its entry says about the files it names.
fn describe_position_delete_file(
    file: &iceberg::spec::DataFile,
    sequence_number: i64,
) -> Result<PositionDeleteFile> {
    let invalid = |message: &str| Error::PositionDeleteFile {
        file: file.file_path().to_string(),
        message: message.to_string(),
    };
    let read_path_bound = |bounds: &HashMap<i32, Datum>| {
        bounds
            .get(&FILE_PATH_FIELD_ID)
            .map(|bound| match bound.literal() {
                PrimitiveLiteral::String(path) => Ok(path.clone()),
                _ => Err(invalid("its file-path bound is not a string")),
            })
            .transpose()
    };
    let path_bounds = match (
        read_path_bound(file.lower_bounds())?,
        read_path_bound(file.upper_bounds())?,
    ) {
        (Some(lower), Some(upper)) => Some((lower, upper)),
        _ => None,
    };
    Ok(PositionDeleteFile {
        path: file.file_path().to_string(),
        size: file.file_size_in_bytes(),
        sequence_number: u64::try_from(sequence_number)
            .map_err(|_| invalid("its sequence number is negative"))?,
        position_count: file.record_count(),
        referenced_data_file: file.referenced_data_file(),
        path_bounds,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{
        DataFile, DataFileBuilder, ManifestContentType, ManifestEntry, ManifestMetadata,
        ManifestStatus, NestedField, PartitionSpec, PrimitiveType, Schema, Type,
    };
    use object_storage::{LocalStore, ObjectPath};
    use planner::catalog::SchemaQualifiedTableName;

    fn table_location() -> TableLocation {
        TableLocation::in_datastore_store(
            &SchemaQualifiedTableName::new("db", "t"),
            Arc::new(LocalStore::new("/").unwrap()),
            ObjectPath::new("t"),
        )
        .unwrap()
    }

    /// A delete manifest of `files`, each added by it.
    fn build_manifest(files: Vec<DataFile>) -> Manifest {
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

    /// The manifest-list entry of a delete manifest committed at
    /// `sequence_number`.
    fn list_manifest(sequence_number: i64) -> ManifestFile {
        ManifestFile {
            manifest_path: "deletes.avro".to_string(),
            manifest_length: 100,
            partition_spec_id: 0,
            content: ManifestContentType::Deletes,
            sequence_number,
            min_sequence_number: sequence_number,
            added_snapshot_id: 1,
            added_files_count: None,
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    /// The delete files of one delete manifest adding `files` at
    /// `sequence_number`.
    fn locate(files: Vec<DataFile>, sequence_number: i64) -> Result<DeleteFiles> {
        let listed = list_manifest(sequence_number);
        let manifest = DeleteManifest {
            listed: &listed,
            manifest: build_manifest(files),
        };
        locate_delete_files(&[manifest], FormatVersion::V3, &table_location())
    }

    /// How many rows one delete manifest adding `files` deletes from
    /// `data_files`, each a data file older than the manifest.
    fn count(files: Vec<DataFile>, data_files: &[&str]) -> Option<u64> {
        let scanned: Vec<ScannedFile> = data_files
            .iter()
            .map(|uri| ScannedFile {
                scan_uri: uri,
                file_uri: uri,
                sequence_number: 1,
            })
            .collect();
        let located = locate(files, 2).unwrap();
        located.count_rows_deleted_from(&scanned).unwrap()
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

    /// A Parquet position-delete file of `deleted_rows` rows.
    fn position_delete_file(path: &str, deleted_rows: u64) -> DataFileBuilder {
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::PositionDeletes)
            .file_path(path.into())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(deleted_rows);
        builder
    }

    #[test]
    fn each_data_file_has_its_deletion_vector_and_the_counts_add_up() {
        let files = vec![
            deletion_vector("dv-1.puffin", "file:///t/a.parquet", 3)
                .build()
                .unwrap(),
            deletion_vector("dv-1.puffin", "file:/t/b.parquet", 4)
                .build()
                .unwrap(),
        ];

        let located = locate(files, 2).unwrap();
        let vectors = &located.deletion_vectors;

        assert_eq!(sum_deleted_rows(vectors).unwrap(), 7);
        assert_eq!(vectors["file:///t/b.parquet"].deleted_row_count, 4);
        assert!(!vectors.contains_key("file:///t/c.parquet"));
    }

    #[test]
    fn a_second_vector_for_the_same_file_is_refused_even_under_an_alias() {
        for second in ["file:///t/a.parquet", "file:/t/a.parquet"] {
            let files = vec![
                deletion_vector("dv-1.puffin", "file:///t/a.parquet", 3)
                    .build()
                    .unwrap(),
                deletion_vector("dv-2.puffin", second, 5).build().unwrap(),
            ];

            let error = locate(files, 2).unwrap_err();

            assert!(
                error.to_string().contains("two live deletion vectors"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_delete_file_that_is_neither_a_deletion_vector_nor_parquet_position_deletes_is_refused() {
        let equality_deletes = position_delete_file("deletes.parquet", 3)
            .content(DataContentType::EqualityDeletes)
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap();
        let avro_position_deletes = position_delete_file("deletes.avro", 3)
            .file_format(DataFileFormat::Avro)
            .build()
            .unwrap();

        let errors = [equality_deletes, avro_position_deletes]
            .map(|file| locate(vec![file], 2).unwrap_err());

        for error in errors {
            assert!(matches!(error, Error::DeleteFile { .. }), "{error}");
        }
    }

    #[test]
    fn a_deletion_vector_without_its_blob_location_is_refused() {
        let files = vec![
            deletion_vector("dv.puffin", "file:///t/a.parquet", 3)
                .content_offset(None)
                .build()
                .unwrap(),
        ];

        let error = locate(files, 2).unwrap_err();

        assert!(error.to_string().contains("no content offset"), "{error}");
    }

    #[test]
    fn a_position_delete_file_inherits_its_commits_sequence_number_and_applies_to_older_files() {
        let files = vec![position_delete_file("deletes.parquet", 3).build().unwrap()];

        let located = locate(files, 5).unwrap();
        let delete_file = &located.position_deletes[0];

        assert_eq!(delete_file.sequence_number, 5);
        assert!(delete_file.may_delete_from("a.parquet", 5));
        assert!(delete_file.may_delete_from("a.parquet", 1));
        assert!(!delete_file.may_delete_from("a.parquet", 6));
    }

    #[test]
    fn a_position_delete_file_applies_only_to_the_files_its_entry_may_name() {
        let referencing = position_delete_file("deletes.parquet", 3)
            .referenced_data_file(Some("a.parquet".into()))
            .build()
            .unwrap();
        let bounded = position_delete_file("deletes.parquet", 3)
            .lower_bounds(HashMap::from([(
                FILE_PATH_FIELD_ID,
                Datum::string("s3://bucket/data/b"),
            )]))
            .upper_bounds(HashMap::from([(
                FILE_PATH_FIELD_ID,
                Datum::string("s3://bucket/data/d"),
            )]))
            .build()
            .unwrap();

        let located = locate(vec![referencing, bounded], 2).unwrap();
        let [referencing, bounded] = located.position_deletes.as_slice() else {
            panic!("two position-delete files");
        };

        assert!(referencing.may_delete_from("a.parquet", 1));
        assert!(!referencing.may_delete_from("b.parquet", 1));
        assert!(bounded.may_delete_from("s3://bucket/data/c.parquet", 1));
        assert!(!bounded.may_delete_from("s3://bucket/data/a.parquet", 1));
        assert!(!bounded.may_delete_from("s3://bucket/data/e.parquet", 1));
    }

    #[test]
    fn a_position_delete_file_names_one_data_file_when_its_entry_or_equal_bounds_say_so() {
        let bounded_by = |lower: &str, upper: &str| {
            position_delete_file("deletes.parquet", 3)
                .lower_bounds(HashMap::from([(FILE_PATH_FIELD_ID, Datum::string(lower))]))
                .upper_bounds(HashMap::from([(FILE_PATH_FIELD_ID, Datum::string(upper))]))
                .build()
                .unwrap()
        };
        let referencing = position_delete_file("deletes.parquet", 3)
            .referenced_data_file(Some("a.parquet".into()))
            .build()
            .unwrap();
        let unbounded = position_delete_file("deletes.parquet", 3).build().unwrap();
        let files = vec![
            referencing,
            bounded_by("b.parquet", "b.parquet"),
            bounded_by("b.parquet", "d.parquet"),
            unbounded,
        ];

        let located = locate(files, 2).unwrap();
        let only_data_files: Vec<Option<&str>> = located
            .position_deletes
            .iter()
            .map(|delete_file| delete_file.find_only_data_file())
            .collect();

        assert_eq!(
            only_data_files,
            vec![Some("a.parquet"), Some("b.parquet"), None, None]
        );
    }

    #[test]
    fn deleted_rows_are_counted_where_one_delete_file_names_only_the_data_file() {
        let vector_of_a = || {
            deletion_vector("dv.puffin", "file:///t/a.parquet", 3)
                .build()
                .unwrap()
        };
        let positions_of_b = |path: &str| {
            position_delete_file(path, 2)
                .referenced_data_file(Some("file:///t/b.parquet".into()))
                .build()
                .unwrap()
        };
        let positions_of_any_file = position_delete_file("any.parquet", 4).build().unwrap();
        let data_files = ["file:///t/a.parquet", "file:///t/b.parquet"];

        let one_delete_file_each = count(
            vec![vector_of_a(), positions_of_b("b-1.parquet")],
            &data_files,
        );
        let two_delete_files_of_b = count(
            vec![positions_of_b("b-1.parquet"), positions_of_b("b-2.parquet")],
            &data_files,
        );
        let a_delete_file_of_any_file = count(vec![positions_of_any_file], &data_files);

        assert_eq!(one_delete_file_each, Some(5));
        assert_eq!(two_delete_files_of_b, None);
        assert_eq!(a_delete_file_of_any_file, None);
    }
}
