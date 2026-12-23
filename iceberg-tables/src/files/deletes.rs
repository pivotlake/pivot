//! The snapshot's delete files: what a delete manifest lists of them, cut
//! into a part for each partition, matching them to the data files a scan
//! reads, and counting the rows they delete. Deletion vectors and Parquet
//! position-delete files are applied; any other delete file fails the scan
//! that reads its manifest rather than being skipped.
//!
//! A delete file deletes from data files of its own partition, the spec
//! and the tuple its manifest entry records, and of no other. So the live
//! delete files of one partition in one delete manifest are one part of
//! that manifest ([`CachedPartitionDeletes`]), which the
//! [`TableMetadataCache`](crate::table_metadata_cache::TableMetadataCache)
//! holds as it holds a data manifest's files of a partition: a scan reads
//! the parts of the partitions it reads a data file of, and a delete
//! manifest is read and parsed only for a part the cache does not hold.
//!
//! Which delete files apply to a data file is decided here, from those
//! parts alone. The positions themselves are read by the scan, when it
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

use std::collections::{BTreeMap, HashMap, HashSet};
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
    CollectDeletedPositions, DeleteError, DeletedPositionsBlob, DeletedPositionsFile, FileDeletes,
    OpenDeletedPositions, ParquetTable, TableColumns, UnreadDeletes, load_file_row_groups,
    measure_allocation, measure_shared_allocation, table_input,
};
use planner::catalog::Column;
use planner::types::Type;
use roaring::RoaringTreemap;

use crate::files::deletion_vector::open_deletion_vector;
use crate::files::manifest_parts::read_sequence_number;
use crate::files::partition::{Partition, holds_only_primitive_values};
use crate::metadata::layout::TableLocation;
use crate::{Error, Result};

/// The field ids the spec reserves for a position-delete file's columns: the
/// path of the data file a row deletes from, and the row's position in it.
/// The spec takes its reserved ids from the top of the range of an `i32`.
const FILE_PATH_FIELD_ID: i32 = i32::MAX - 101;
const POSITION_FIELD_ID: i32 = i32::MAX - 102;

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
pub(crate) struct DeletionVectorMetadata {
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
pub(crate) struct PositionDeleteFile {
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

    /// An estimate of the heap memory the entry holds outside itself.
    fn estimate_heap_bytes(&self) -> usize {
        let bounds = self.path_bounds.iter();
        measure_allocation(self.path.len())
            + self
                .referenced_data_file
                .as_ref()
                .map_or(0, |referenced| measure_allocation(referenced.len()))
            + bounds
                .map(|(lower, upper)| {
                    measure_allocation(lower.len()) + measure_allocation(upper.len())
                })
                .sum::<usize>()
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

/// The live delete files of one partition in one delete manifest, as the
/// scan of a data file of the partition finds its own among them.
#[derive(Debug)]
pub(crate) struct CachedPartitionDeletes {
    /// Each deletion vector with the URI a scan reads its data file at, in
    /// the order of those URIs: one vector to a data file.
    deletion_vectors: Vec<(String, DeletionVectorMetadata)>,
    /// The position-delete files whose every row names one data file, in
    /// the order of the URIs they name those data files by.
    of_one_data_file: Vec<PositionDeleteFile>,
    /// The position-delete files that may name several data files.
    of_several_data_files: Vec<PositionDeleteFile>,
    heap_bytes: u64,
}

impl CachedPartitionDeletes {
    /// The part of `deletion_vectors`, each with the URI a scan reads its
    /// data file at, and of `position_deletes`, in the manifest's order.
    /// Two deletion vectors of one data file are refused.
    pub(crate) fn new(
        mut deletion_vectors: Vec<(String, DeletionVectorMetadata)>,
        position_deletes: Vec<PositionDeleteFile>,
    ) -> Result<Self> {
        deletion_vectors.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        let mut neighbours = deletion_vectors.windows(2);
        if let Some(repeated) = neighbours.find(|pair| pair[0].0 == pair[1].0) {
            return Err(report_second_deletion_vector(&repeated[0].0));
        }
        let (mut of_one_data_file, of_several_data_files): (Vec<_>, Vec<_>) = position_deletes
            .into_iter()
            .partition(|delete_file| delete_file.find_only_data_file().is_some());
        of_one_data_file.sort_by(|left, right| {
            let (left, right) = (left.find_only_data_file(), right.find_only_data_file());
            left.cmp(&right)
        });
        let position_deletes = of_one_data_file.iter().chain(&of_several_data_files);
        let heap_bytes = measure_shared_allocation(size_of::<Self>())
            + measure_allocation(size_of_val(deletion_vectors.as_slice()))
            + measure_allocation(size_of_val(of_one_data_file.as_slice()))
            + measure_allocation(size_of_val(of_several_data_files.as_slice()))
            + deletion_vectors
                .iter()
                .map(|(data_file, deletion_vector)| {
                    measure_allocation(data_file.len())
                        + measure_allocation(deletion_vector.puffin_path.len())
                })
                .sum::<usize>()
            + position_deletes
                .map(PositionDeleteFile::estimate_heap_bytes)
                .sum::<usize>();
        Ok(Self {
            deletion_vectors,
            of_one_data_file,
            of_several_data_files,
            heap_bytes: heap_bytes as u64,
        })
    }

    /// The deletion vector of the data file a scan reads at `scan_uri`.
    fn find_deletion_vector(&self, scan_uri: &str) -> Option<&DeletionVectorMetadata> {
        let deletion_vectors = &self.deletion_vectors;
        let position = deletion_vectors
            .binary_search_by(|(data_file, _)| data_file.as_str().cmp(scan_uri))
            .ok()?;
        Some(&deletion_vectors[position].1)
    }

    /// The position-delete files that apply to `file` and whose every row
    /// names it.
    fn list_files_naming_only<'p>(
        &'p self,
        file: &ScannedFile<'p>,
    ) -> impl Iterator<Item = &'p PositionDeleteFile> {
        let (file_uri, sequence_number) = (file.file_uri, file.sequence_number);
        let first = self
            .of_one_data_file
            .partition_point(|delete_file| delete_file.find_only_data_file() < Some(file_uri));
        self.of_one_data_file[first..]
            .iter()
            .take_while(move |delete_file| delete_file.find_only_data_file() == Some(file_uri))
            .filter(move |delete_file| delete_file.sequence_number >= sequence_number)
    }

    /// Whether a position-delete file is among them: how many rows they
    /// delete then depends on the data files of the snapshot (see
    /// [`count_rows_deleted_from`]).
    pub(crate) fn has_position_deletes(&self) -> bool {
        !self.of_one_data_file.is_empty() || !self.of_several_data_files.is_empty()
    }

    /// An estimate of the memory the part holds, itself included.
    pub(crate) fn estimate_heap_bytes(&self) -> u64 {
        self.heap_bytes
    }
}

/// The error of a data file, read at `data_file`, that two live deletion
/// vectors reference.
fn report_second_deletion_vector(data_file: &str) -> Error {
    Error::DeletionVector {
        file: data_file.to_string(),
        message: "two live deletion vectors reference it".to_string(),
    }
}

/// The live delete files `manifest` lists, a parsed delete manifest that
/// `listed` names in the manifest list of the table `table`, of
/// `format_version` at `location`: a part for each partition it holds one
/// of, in the order of the partitions.
///
/// An entry that is neither a deletion vector nor a Parquet position-delete
/// file is refused, and so is one whose partition tuple holds a value that
/// is not a primitive, one that does not record what applying it reads,
/// and a second deletion vector of one data file in a partition: a
/// manifest with such an entry yields no part.
///
/// A deletion vector is kept by the URI the scan uses for its data file,
/// so a snapshot has one vector per file even when different writers spell
/// the same bucket as `s3://` and `s3a://`.
pub(crate) fn group_partition_deletes(
    table: &str,
    listed: &ManifestFile,
    manifest: &Manifest,
    format_version: FormatVersion,
    location: &TableLocation,
) -> Result<Vec<(Arc<Partition>, CachedPartitionDeletes)>> {
    type DeletesOfPartition = (
        Vec<(String, DeletionVectorMetadata)>,
        Vec<PositionDeleteFile>,
    );
    let spec_id = manifest.metadata().partition_spec().spec_id();
    let mut by_partition: BTreeMap<Arc<Partition>, DeletesOfPartition> = BTreeMap::new();
    // The partition of the entry before: a manifest's entries mostly come
    // in runs of one partition.
    let mut latest: Option<Arc<Partition>> = None;
    for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
        let file = entry.data_file();
        let partition = match latest {
            Some(latest) if latest.tuple() == file.partition() => latest,
            _ => {
                if !holds_only_primitive_values(file.partition()) {
                    return Err(Error::NonPrimitivePartitionValue {
                        table: table.to_string(),
                        file: file.file_path().to_string(),
                    });
                }
                Arc::new(Partition::new(spec_id, file.partition().clone()))
            }
        };
        let (deletion_vectors, position_deletes) =
            by_partition.entry(Arc::clone(&partition)).or_default();
        latest = Some(partition);
        match (file.content_type(), file.file_format()) {
            (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
                let (data_file, metadata) = describe_deletion_vector(file)?;
                deletion_vectors.push((location.normalize_uri_root(&data_file)?, metadata));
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
    by_partition
        .into_iter()
        .map(|(partition, (deletion_vectors, position_deletes))| {
            let deletes = CachedPartitionDeletes::new(deletion_vectors, position_deletes)?;
            Ok((partition, deletes))
        })
        .collect()
}

/// The data files a scan reads of one partition, with the partition's live
/// delete files: what each delete manifest that holds one lists of them.
pub(crate) struct ScannedPartition<'a> {
    pub(crate) deletes: &'a [Arc<CachedPartitionDeletes>],
    pub(crate) files: &'a [ScannedFile<'a>],
}

impl<'a> ScannedPartition<'a> {
    /// The deletion vector of `file`, a data file of the partition. Two
    /// delete manifests that each list one are refused.
    fn find_deletion_vector(
        &self,
        file: &ScannedFile,
    ) -> Result<Option<&'a DeletionVectorMetadata>> {
        let mut found = self
            .deletes
            .iter()
            .filter_map(|deletes| deletes.find_deletion_vector(file.scan_uri));
        let deletion_vector = found.next();
        if found.next().is_some() {
            return Err(report_second_deletion_vector(file.scan_uri));
        }
        Ok(deletion_vector)
    }

    /// The position-delete files that apply to `file`, a data file of the
    /// partition, and whose every row names it.
    fn list_files_naming_only(&self, file: &ScannedFile<'a>) -> Vec<&'a PositionDeleteFile> {
        let deletes = self.deletes.iter();
        deletes
            .flat_map(|deletes| deletes.list_files_naming_only(file))
            .collect()
    }

    /// The position-delete files that may name several data files.
    fn list_files_naming_several(&self) -> impl Iterator<Item = &'a PositionDeleteFile> {
        let deletes = self.deletes.iter();
        deletes.flat_map(|deletes| &deletes.of_several_data_files)
    }
}

/// What their partitions' delete files delete from the data files of
/// `partitions`: one per file, in the order of the partitions and of each
/// one's files, `None` for a file nothing deletes from.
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
/// and the URIs it may name admit a file of its partition with no deletion
/// vector, and only its rows naming such a file count: their positions come
/// back read.
pub(crate) fn locate_file_deletes(
    partitions: &[ScannedPartition],
    location: &TableLocation,
    dispatcher: &DataFlowDispatcher,
) -> Result<Vec<Option<FileDeletes>>> {
    let files = || {
        let partitions = partitions.iter();
        partitions.flat_map(|partition| partition.files.iter().map(move |file| (partition, file)))
    };
    let deletion_vectors = files()
        .map(|(partition, file)| partition.find_deletion_vector(file))
        .collect::<Result<Vec<_>>>()?;
    let mut read = read_position_deletes(partitions, &deletion_vectors, location, dispatcher)?;
    files()
        .zip(deletion_vectors)
        .zip(read.iter_mut())
        .map(|(((partition, file), deletion_vector), read)| {
            if let Some(deletion_vector) = deletion_vector {
                let blob = locate_deletion_vector(deletion_vector, file, location)?;
                return Ok(Some(FileDeletes::new(
                    None,
                    Some(UnreadDeletes::Blob(blob)),
                    Some(deletion_vector.deleted_row_count),
                )));
            }
            let files_naming_only_it = partition.list_files_naming_only(file);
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
/// stored, with how it is read as the positions it deletes.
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
    let data_file = file.scan_uri.to_string();
    let open: OpenDeletedPositions = Arc::new(move |blob, row_count, checksum| {
        let invalid = |message: String| Error::DeletionVector {
            file: data_file.clone(),
            message,
        };
        Ok(open_deletion_vector(blob, row_count, checksum).map_err(invalid)?)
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
        open,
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

/// The positions the position-delete files that may name several data
/// files delete from the data files of `partitions`: one bitmap per file,
/// in the order of the partitions and of each one's files, `None` for a
/// file none of them deletes from. They delete from no file with one of
/// `deletion_vectors`, which stand file for file beside those data files.
/// Each delete file that may name a data file of its partition is decoded
/// whole; a row naming a file it may not delete from is passed over.
fn read_position_deletes(
    partitions: &[ScannedPartition],
    deletion_vectors: &[Option<&DeletionVectorMetadata>],
    location: &TableLocation,
    dispatcher: &DataFlowDispatcher,
) -> Result<Vec<Option<RoaringTreemap>>> {
    let mut deleted: Vec<Option<RoaringTreemap>> = deletion_vectors.iter().map(|_| None).collect();
    let mut reads: Vec<(&PositionDeleteFile, HashMap<&str, usize>)> = Vec::new();
    // Where the files of the partition stand among those of every partition.
    let mut first_file = 0;
    for partition in partitions {
        let files = (first_file..).zip(partition.files);
        for delete_file in partition.list_files_naming_several() {
            let targets: HashMap<&str, usize> = files
                .clone()
                .filter(|(index, _)| deletion_vectors[*index].is_none())
                .filter(|(_, file)| {
                    delete_file.may_delete_from(file.file_uri, file.sequence_number)
                })
                .map(|(index, file)| (file.file_uri, index))
                .collect();
            if !targets.is_empty() {
                reads.push((delete_file, targets));
            }
        }
        first_file += partition.files.len();
    }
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

/// Refuse `deletes`, every part of the snapshot's delete manifests, when
/// two of them each hold a deletion vector of one data file.
pub(crate) fn refuse_repeated_deletion_vectors<'d>(
    deletes: impl Iterator<Item = &'d CachedPartitionDeletes>,
) -> Result<()> {
    let mut data_files: HashSet<&str> = HashSet::new();
    for (data_file, _) in deletes.flat_map(|deletes| &deletes.deletion_vectors) {
        if !data_files.insert(data_file) {
            return Err(report_second_deletion_vector(data_file));
        }
    }
    Ok(())
}

/// How many rows the deletion vectors of `deletes` delete in all, from
/// their entries alone: the sum of their counts, each exact.
pub(crate) fn count_rows_deletion_vectors_delete<'d>(
    deletes: impl Iterator<Item = &'d CachedPartitionDeletes>,
) -> Result<u64> {
    deletes
        .flat_map(|deletes| &deletes.deletion_vectors)
        .try_fold(0u64, |total, (data_file, entry)| {
            total
                .checked_add(entry.deleted_row_count)
                .ok_or_else(|| Error::DeletionVector {
                    file: data_file.clone(),
                    message: "its deleted row count overflows the total".to_string(),
                })
        })
}

/// How many rows their partitions' delete files delete from the data files
/// of `partitions`, every data file of the snapshot that shares its
/// partition with a delete file, from the entries alone. A file's deletion
/// vector counts its rows, and so do the position-delete files that apply
/// to a file with none, where their entries say (see
/// [`count_rows_entries_delete`]). `None` when those of one file do not, or
/// the total overflows.
pub(crate) fn count_rows_deleted_from(partitions: &[ScannedPartition]) -> Result<Option<u64>> {
    let mut total = 0u64;
    for partition in partitions {
        for file in partition.files {
            let deleted_rows = match partition.find_deletion_vector(file)? {
                Some(deletion_vector) => deletion_vector.deleted_row_count,
                None => {
                    let files_naming_only_it = partition.list_files_naming_only(file);
                    let is_named_by_other_files = partition
                        .list_files_naming_several()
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
    }
    Ok(Some(total))
}

/// Whether `file`, which a manifest entry names, is a deletion vector: the
/// deleted positions of one data file, kept as one blob of a Puffin file
/// that holds the vectors of every data file its commit touched.
pub(crate) fn is_deletion_vector(file: &iceberg::spec::DataFile) -> bool {
    file.content_type() == DataContentType::PositionDeletes
        && file.file_format() == DataFileFormat::Puffin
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
        DataFile, DataFileBuilder, Literal, ManifestContentType, ManifestEntry, ManifestMetadata,
        ManifestStatus, NestedField, PartitionSpec, PrimitiveType, Schema, Struct, Type,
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

    /// The delete files of the one partition of a delete manifest adding
    /// `files`, each to the partition of the empty tuple, at
    /// `sequence_number`.
    fn group(files: Vec<DataFile>, sequence_number: i64) -> Result<CachedPartitionDeletes> {
        let listed = list_manifest(sequence_number);
        let manifest = build_manifest(files);
        let location = table_location();
        let mut grouped =
            group_partition_deletes("db.t", &listed, &manifest, FormatVersion::V3, &location)?;
        let (_, deletes) = grouped.pop().expect("a manifest of one partition");
        Ok(deletes)
    }

    /// A data file older than a delete manifest committed at 2, read at the
    /// URI its manifest entry records.
    fn scanned(uri: &str) -> ScannedFile<'_> {
        ScannedFile {
            scan_uri: uri,
            file_uri: uri,
            sequence_number: 1,
        }
    }

    /// How many rows one delete manifest adding `files` deletes from
    /// `data_files`, each a data file older than the manifest.
    fn count(files: Vec<DataFile>, data_files: &[&str]) -> Option<u64> {
        let scanned_files: Vec<ScannedFile> = data_files.iter().map(|uri| scanned(uri)).collect();
        let deletes = [Arc::new(group(files, 2).unwrap())];
        let partition = ScannedPartition {
            deletes: &deletes,
            files: &scanned_files,
        };
        count_rows_deleted_from(&[partition]).unwrap()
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

        let deletes = group(files, 2).unwrap();
        let vector_of = |data_file: &str| deletes.find_deletion_vector(data_file);

        let total = count_rows_deletion_vectors_delete(std::iter::once(&deletes));
        assert_eq!(total.unwrap(), 7);
        assert_eq!(
            vector_of("file:///t/b.parquet").unwrap().deleted_row_count,
            4
        );
        assert!(vector_of("file:///t/c.parquet").is_none());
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

            let error = group(files, 2).unwrap_err();

            assert!(
                error.to_string().contains("two live deletion vectors"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_second_vector_for_the_same_file_in_another_delete_manifest_is_refused() {
        let vector_in = |puffin: &str| {
            let vector = deletion_vector(puffin, "file:///t/a.parquet", 3);
            Arc::new(group(vec![vector.build().unwrap()], 2).unwrap())
        };
        let deletes = [vector_in("dv-1.puffin"), vector_in("dv-2.puffin")];
        let files = [scanned("file:///t/a.parquet")];
        let partition = ScannedPartition {
            deletes: &deletes,
            files: &files,
        };

        let of_the_file = count_rows_deleted_from(&[partition]);
        let of_the_table = refuse_repeated_deletion_vectors(deletes.iter().map(|part| &**part));

        for error in [of_the_file.unwrap_err(), of_the_table.unwrap_err()] {
            assert!(
                error.to_string().contains("two live deletion vectors"),
                "{error}"
            );
        }
    }

    #[test]
    fn the_delete_files_of_each_partition_are_a_part_of_their_own() {
        let in_partition = |builder: &mut DataFileBuilder, value: i64| {
            let tuple = Struct::from_iter([Some(Literal::long(value))]);
            builder.partition(tuple).build().unwrap()
        };
        let files = vec![
            in_partition(
                &mut deletion_vector("dv.puffin", "file:///t/a.parquet", 3),
                1,
            ),
            in_partition(&mut position_delete_file("b.parquet", 2), 2),
            in_partition(
                &mut deletion_vector("dv.puffin", "file:///t/c.parquet", 4),
                1,
            ),
        ];
        let (listed, manifest) = (list_manifest(2), build_manifest(files));

        let grouped = group_partition_deletes(
            "db.t",
            &listed,
            &manifest,
            FormatVersion::V3,
            &table_location(),
        );

        let [(_, first), (_, second)] = grouped.unwrap().try_into().unwrap();
        assert_eq!(first.deletion_vectors.len(), 2);
        assert!(!first.has_position_deletes());
        assert!(second.deletion_vectors.is_empty());
        assert!(second.has_position_deletes());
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

        let errors =
            [equality_deletes, avro_position_deletes].map(|file| group(vec![file], 2).unwrap_err());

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

        let error = group(files, 2).unwrap_err();

        assert!(error.to_string().contains("no content offset"), "{error}");
    }

    #[test]
    fn a_position_delete_file_inherits_its_commits_sequence_number_and_applies_to_older_files() {
        let files = vec![position_delete_file("deletes.parquet", 3).build().unwrap()];

        let deletes = group(files, 5).unwrap();
        let delete_file = &deletes.of_several_data_files[0];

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

        let deletes = group(vec![referencing, bounded], 2).unwrap();
        let (referencing, bounded) = (
            &deletes.of_one_data_file[0],
            &deletes.of_several_data_files[0],
        );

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

        let deletes = group(files, 2).unwrap();
        let list_only_data_files = |delete_files: &[PositionDeleteFile]| -> Vec<Option<String>> {
            let only_data_files = delete_files.iter().map(|file| file.find_only_data_file());
            only_data_files
                .map(|data_file| data_file.map(str::to_string))
                .collect()
        };

        assert_eq!(
            list_only_data_files(&deletes.of_one_data_file),
            [Some("a.parquet".to_string()), Some("b.parquet".to_string())]
        );
        assert_eq!(
            list_only_data_files(&deletes.of_several_data_files),
            [None, None]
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
