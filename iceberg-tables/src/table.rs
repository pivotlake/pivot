//! One Iceberg table at one version: what every datastore reads a table
//! through and writes it through, given only the table's metadata
//! store.
//!
//! A table is loaded from its metadata document and its current snapshot's
//! manifest list, and that is all a version holds of its files: opening a
//! table decodes no manifest. What is read off the manifests of every table
//! lives in the cache the table was handed
//! ([`TableMetadataCache`](crate::table_metadata_cache::TableMetadataCache)),
//! which keeps it within a budget of memory, and is read again once the
//! cache let go of it:
//!
//! - A scan selects its files through the parts each data manifest is cut
//!   into, by partition and then by column
//!   (`files::manifest_parts`), of which it reads
//!   the columns its filters compare (`selection`).
//! - A scan finds the delete files of the partitions it reads a file of
//!   through the parts each delete manifest is cut into, by partition
//!   (`files::deletes`), and so does a count of the table's live rows.
//! - Maintenance takes a version's files a manifest at a time, through the
//!   same parts, each with its bounds on the sort key (`manifest_files`), and
//!   keeps them itself between its rounds. A description takes them a
//!   manifest at a time too, with every column's bounds, and keeps what it
//!   reports of them.
//! - A commit and a merge find the files of the partition they ask for
//!   through the same parts (`live_files`), and keep nothing.
//!
//! The same cache, within the same budget, keeps the footers a table's
//! files were found to have.
//!
//! # Which manifests hold a partition
//!
//! Nothing is kept of a manifest once it was decoded but what went into the
//! cache. Which manifests a partition's files are in is learned by every
//! plan anew, in one walk over the manifests it looks at: each manifest is
//! matched, by the partitions it holds, with the partitions the plan
//! wants, and only the pairs that match are asked of the cache.
//!
//! Which partitions a manifest holds is not kept either. An entry of the
//! manifest list that leaves its manifest one partition, of a spec without
//! fields or with every field bounded to a single value, names it. Those
//! any other manifest holds are read off the part of the manifest that
//! lists them, which the cache holds; an entry's bounds on each partition
//! field's values otherwise only rule a partition out. A scan looks only
//! at the manifests its filters cannot rule out by their entries.
//!
//! # Footers
//!
//! A version holds no file's footer either. Whatever needs row groups, a
//! scan's selection, a merge, a layout measurement, a description, asks for
//! those of the files it works on. A footer is read and parsed once, over
//! the worker pool, and the row groups that read produced are then kept in
//! the cache, each with the open of its file, where every version that
//! reads the file as this one does finds them and takes them as they are,
//! with nothing opened: one the cache let go of is read again. Row groups
//! are shared between the cache and everything that took them, so nothing
//! changes one: a selection records its version's deleted rows on copies.
//!
//! # Which entries a version finds
//!
//! A version carries nothing of the versions before it. It finds what the
//! cache holds of its table under the table's id: whoever owns the table
//! gave it the cache and the id when it loaded it ([`TableCacheSlot`]),
//! and every version derived from it keeps both. A datastore that keeps
//! tables of its own gives the id it knows
//! the table by, and one that serves a catalog's tables the table's UUID.
//! A table made anew where another was has an id of its own. The footers
//! of the table's files are found, under that id, by what a file is read
//! under, the version's schema and the Pivot types its fields are read as
//! ([`FooterSchema`]): every version that reads a file alike finds the
//! same footers, whether it was derived from another by a refresh or a
//! commit, or loaded on its own, and a version under another schema finds
//! none of them. The parts of a table's manifests are read off the
//! manifests alone, so they are found under the id and the format version
//! the manifests number their commits under, which every version of the
//! table has alike.
//! Nothing leaves the cache because a table object went away: an entry
//! stays until the budget lets go of it, or until whoever deletes its file
//! or its manifest says so ([`Table::forget_footers`],
//! [`Table::forget_manifests`],
//! [`TableMetadataCache::remove_table`](crate::table_metadata_cache::TableMetadataCache::remove_table)).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::table_metadata_cache::{CachedPartKey, FooterSchema, TableCacheSlot};
use arrow_schema::{Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use dispatch::DataFlowDispatcher;
use iceberg::spec::{FormatVersion, Manifest, ManifestFile, TableMetadataRef};
use object_storage::{DataFile, FileRef, ObjectPath, load_objects};
use parquet_engine::{
    FileRowGroups, ParquetTable, ScanSelection, TableColumns, load_file_row_groups,
};
use planner::catalog::{Column, SchemaQualifiedTableName, TableRevision};
use planner::expression::Expression;
use planner::types::physical_arrow_type;
use uuid::Uuid;

use crate::files::deletes::{
    CachedPartitionDeletes, ScannedFile, ScannedPartition, count_rows_deleted_from,
    count_rows_deletion_vectors_delete, locate_file_deletes, refuse_repeated_deletion_vectors,
};
use crate::files::manifest_list::{ListedManifest, ManifestList};
use crate::files::partition::Partition;
use crate::maintenance::compaction_input::SortColumns;
use crate::metadata::layout::TableLocation;
use crate::metadata::metadata_store::MetadataFile;
use crate::metadata::metadata_store::MetadataStore;
use crate::types::columns::{LOGICAL_TYPES_PROPERTY, identity_columns, read_table_columns};
use crate::types::partitioning::PartitionKeys;
use crate::types::schema::{UNSORTED_ORDER_ID, find_writer_sort_order_id};
use crate::{Error, Result};

mod live_files;
mod manifest_files;
pub(crate) mod manifest_reader;
mod selection;

pub(crate) use live_files::ListedFile;
pub use manifest_files::ManifestPartitionFiles;
pub(crate) use manifest_reader::ManifestReader;
use manifest_reader::WantedPartitions;
pub(crate) use selection::{FileSelector, WholeFileSelector};

/// How many manifests are read, and held parsed, at a time.
pub(crate) const MANIFESTS_PER_READ: usize = 16;

/// An Iceberg table at one committed version, with what reading and writing
/// it needs: its metadata store, where its files live and the
/// store they are read through, and the pool its reads run on. Immutable as
/// a version: a refresh or a commit hands back the next version as a new
/// value.
pub struct Table {
    /// The name the table is known by in its datastore.
    name: SchemaQualifiedTableName,
    metadata_store: Arc<dyn MetadataStore>,
    location: TableLocation,
    dispatcher: DataFlowDispatcher,
    metadata_file: Arc<MetadataFile>,
    /// The declared columns, keyed by the field ids the files carry.
    columns: TableColumns,
    sort_by: Vec<String>,
    /// The id of the default sort order when rows ordered by `sort_by`, each
    /// column ascending with NULLs first, are in that order; `None` for an
    /// unsorted table and for an order Pivot's writer does not produce.
    writer_sort_order_id: Option<i32>,
    manifest_list: ManifestList,
    /// The length of the current snapshot's manifest list, when the version
    /// was told it or read the list; `None` for a version with no snapshot.
    manifest_list_size: Option<u64>,
    /// The cache that holds the table's footers and the parts of its
    /// manifests, and the id it holds them under, given by whoever loaded
    /// the table and kept by every version derived from this one.
    pub(crate) cache_slot: TableCacheSlot,
}

/// What a scan over some filters selected of a table version.
pub(crate) struct SelectedFiles {
    /// The files, each located for reading, in the order they are scanned.
    pub(crate) files: Vec<DataFile>,
    /// The URI the manifest entry of each of `files` records, where that
    /// is not the URI the file is located under: an entry may spell the
    /// table's root another way than the table does.
    pub(crate) uris_spelled_otherwise: Vec<Option<String>>,
    /// The data sequence number of each of `files`, which decides the
    /// position-delete files applying to it.
    pub(crate) sequence_numbers: Vec<u64>,
    /// Each partition one of `files` is in, in the files' order, with how
    /// many of them are its: a partition's files stand together.
    pub(crate) partitions: Vec<(Arc<Partition>, usize)>,
    /// Where the parts of the table's manifests the files were selected
    /// through are.
    read_parts: Vec<CachedPartKey>,
    /// Whether each declared column may hold a NULL in one of the files
    /// (see [`ScanSelection::nullability`]).
    pub(crate) nullability: Vec<bool>,
    /// Whether the manifest of every one of the files counts no NaN of each
    /// declared column (see [`ParquetTable::with_nan_free_columns`]).
    pub(crate) nan_free: Vec<bool>,
}

/// Each of `files` as its deletes are found: located for reading, under the
/// URI its manifest entry records where that is spelled another way, and of
/// its data sequence number.
fn list_scanned_files<'f>(
    files: &'f [DataFile],
    uris_spelled_otherwise: &'f [Option<String>],
    sequence_numbers: &[u64],
) -> Vec<ScannedFile<'f>> {
    files
        .iter()
        .zip(uris_spelled_otherwise)
        .zip(sequence_numbers)
        .map(|((file, uri_spelled_otherwise), &sequence_number)| {
            let scan_uri = file.file.path.as_str();
            ScannedFile {
                scan_uri,
                file_uri: uri_spelled_otherwise.as_deref().unwrap_or(scan_uri),
                sequence_number,
            }
        })
        .collect()
}

/// The live delete files of a table's partitions: what each delete manifest
/// that holds one of a partition lists of them, by partition.
type DeletesByPartition = HashMap<Arc<Partition>, Vec<Arc<CachedPartitionDeletes>>>;

/// `files` partition by partition, in order, as `partitions` counts each
/// one's, with the delete files `deletes` holds of the partition.
fn list_scanned_partitions<'a>(
    partitions: &[(Arc<Partition>, usize)],
    mut files: &'a [ScannedFile<'a>],
    deletes: &'a DeletesByPartition,
) -> Vec<ScannedPartition<'a>> {
    partitions
        .iter()
        .map(|(partition, file_count)| {
            let (files_of_partition, files_after) = files.split_at(*file_count);
            files = files_after;
            ScannedPartition {
                deletes: deletes.get(partition).map_or(&[], Vec::as_slice),
                files: files_of_partition,
            }
        })
        .collect()
}

impl Table {
    /// The table at the version `metadata_file` holds, its entries kept
    /// at `cache_slot`. The manifest list
    /// is read over the pool when `manifest_list_size` is known, else
    /// fetched whole. No manifest is read.
    pub fn at(
        dispatcher: &DataFlowDispatcher,
        metadata_store: Arc<dyn MetadataStore>,
        location: TableLocation,
        name: &SchemaQualifiedTableName,
        cache_slot: TableCacheSlot,
        metadata_file: MetadataFile,
        manifest_list_size: Option<u64>,
    ) -> Result<Table> {
        let metadata = &metadata_file.metadata;
        let (manifest_list, manifest_list_size) = match metadata.current_snapshot() {
            None => (ManifestList::empty(metadata), None),
            Some(snapshot) => {
                let path = snapshot.manifest_list();
                let bytes = match manifest_list_size {
                    Some(size) => {
                        load_objects(dispatcher, &[location.locate_file_at_uri(path, size)?])?
                            .pop()
                            .expect("load_objects returns one object per file")
                            .bytes
                    }
                    None => location.read_object_at_uri(path)?,
                };
                (
                    ManifestList::parse(&name.to_string(), metadata, &bytes)?,
                    Some(bytes.len() as u64),
                )
            }
        };
        Self::from_manifest_list(
            dispatcher,
            metadata_store,
            location,
            name,
            cache_slot,
            Arc::new(metadata_file),
            manifest_list,
            manifest_list_size,
        )
    }

    /// The table at `metadata_file` with its manifest list already in hand:
    /// it finds the manifest parts and the footers the other versions of
    /// the table left at `cache_slot`.
    #[allow(clippy::too_many_arguments)] // everything a version holds, each from the one caller that has it
    pub(crate) fn from_manifest_list(
        dispatcher: &DataFlowDispatcher,
        metadata_store: Arc<dyn MetadataStore>,
        location: TableLocation,
        name: &SchemaQualifiedTableName,
        cache_slot: TableCacheSlot,
        metadata_file: Arc<MetadataFile>,
        manifest_list: ManifestList,
        manifest_list_size: Option<u64>,
    ) -> Result<Table> {
        let metadata = &metadata_file.metadata;
        if metadata.encryption_keys_iter().len() > 0 {
            return Err(Error::EncryptedTable {
                table: name.to_string(),
            });
        }
        let schema = metadata.current_schema();
        let columns = read_table_columns(&name.to_string(), metadata)?;
        let sort_by = identity_columns(
            schema,
            metadata
                .default_sort_order()
                .fields
                .iter()
                .map(|field| (field.source_id, &field.transform)),
        );
        let writer_sort_order_id = find_writer_sort_order_id(metadata, columns.columns());
        Ok(Table {
            name: name.clone(),
            metadata_store,
            location,
            dispatcher: dispatcher.clone(),
            metadata_file,
            columns,
            sort_by,
            writer_sort_order_id,
            manifest_list,
            manifest_list_size,
            cache_slot,
        })
    }

    /// Fetch the current version, returning `None` if unchanged. Check the
    /// table UUID before reading the manifest list so a drop and recreate
    /// returns [`Error::TableRecreated`].
    pub async fn refresh(self: &Arc<Self>) -> Result<Option<Table>> {
        let latest = self.metadata_store.load_latest(&self.name).await?;
        if latest.location == self.metadata_file.location {
            return Ok(None);
        }
        if latest.metadata.uuid() != self.uuid() {
            return Err(Error::TableRecreated {
                table: self.name.to_string(),
            });
        }
        // Loading the new version reads the manifest list synchronously.
        let table = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            Self::at(
                &table.dispatcher,
                Arc::clone(&table.metadata_store),
                table.location.clone(),
                &table.name,
                table.cache_slot.clone(),
                latest,
                None,
            )
        })
        .await
        .map_err(Error::RefreshTask)?
        .map(Some)
    }

    /// What a footer of one of this version's files is parsed under: the
    /// id of the version's schema, which a footer is parsed against, and
    /// the [`LOGICAL_TYPES_PROPERTY`], the Pivot types the schema's fields
    /// are read as. Two versions that differ in either find none of each
    /// other's footers in the cache.
    fn build_footer_schema(&self) -> FooterSchema {
        let metadata = self.metadata();
        let logical_types = metadata.properties().get(LOGICAL_TYPES_PROPERTY);
        FooterSchema {
            schema_id: metadata.current_schema_id(),
            logical_types: logical_types.map(|logical_types| Arc::from(logical_types.as_str())),
        }
    }

    /// The format version the table's manifests number their commits
    /// under, which the cache holds their parts by: a part is read off its
    /// manifest and nothing else of the table but what a file's path is
    /// taken against and that version, whatever schema, partition spec or
    /// sort order the table is read under.
    pub(crate) fn format_version(&self) -> FormatVersion {
        self.metadata().format_version()
    }

    /// What a scan over `filters` reads: the row groups of the files
    /// `select_scan_files` selects, in its order, with what their deletion
    /// vectors and position-delete files delete marked on them; whether
    /// each column may hold a NULL in those files; and whether the
    /// manifests of all those files count no NaN of it, which is what a row
    /// group whose footer has no NaN count is taken to hold. The order is
    /// fixed by the version, and with file-local row-group order makes the
    /// same filters yield the same row-group positions for scanning and
    /// materialization. The filters are bound once, and projected once onto
    /// each partition spec, for the data manifests, the partitions and the
    /// delete manifests alike.
    ///
    /// Of the delete manifests, those the partition summaries of their
    /// manifest-list entries cannot rule out are looked at, for the delete
    /// files of the partitions the scan reads a file of
    /// (`Table::load_partition_deletes`): a file loses rows to the delete
    /// files of its own partition and to no other. A scan that selects no
    /// file looks at no delete manifest.
    ///
    /// The delete files are matched to the files here, from the manifests
    /// alone, and the positions they delete are read by the scan when it
    /// reaches each file: a file's row groups come with where the positions
    /// are stored. Only a position-delete file that may name several data
    /// files is read here, and its positions come already read.
    ///
    /// The footers are taken from the cache, where those read are kept: a
    /// file whose footer is held and which nothing deletes from is read
    /// through the row groups the cache holds, as they are, and a file with
    /// deletes from copies of those that may hold a deleted row. While the
    /// footers read are stored, the cache lets go of none of the parts of
    /// the manifests the files and their deletes were selected through, and
    /// once the footers are taken those parts count as used again, so the
    /// cache lets go of the footers before them.
    pub fn select_scan(&self, filters: &[Expression]) -> Result<ScanSelection> {
        let invalid_partition_metadata = |source| Error::InvalidPartitionMetadata {
            table: self.name.to_string(),
            source: Box::new(source),
        };
        let selector = FileSelector::new(&self.metadata_file.metadata, filters)
            .map_err(invalid_partition_metadata)?;
        let SelectedFiles {
            files,
            uris_spelled_otherwise,
            sequence_numbers,
            partitions,
            mut read_parts,
            nullability,
            nan_free,
        } = self.select_scan_files(&selector)?;
        let delete_manifests =
            selector.select_manifests(self.manifest_list.list_delete_manifests());
        let file_deletes = if files.is_empty() || delete_manifests.is_empty() {
            Vec::new()
        } else {
            let scanned_partitions: HashSet<&Partition> =
                HashSet::from_iter(partitions.iter().map(|(partition, _)| &**partition));
            let wants = |partition: &Arc<Partition>| {
                Ok(scanned_partitions.contains(&**partition)
                    || !self.scopes_deletes_to_partition(partition.spec_id()))
            };
            let deletes = self.load_partition_deletes(&delete_manifests, wants, &mut read_parts)?;
            let scanned = list_scanned_files(&files, &uris_spelled_otherwise, &sequence_numbers);
            let scanned = list_scanned_partitions(&partitions, &scanned, &deletes);
            locate_file_deletes(&scanned, &self.location, &self.dispatcher)?
        };
        let mut footers = self.open_footers(&files, true, &read_parts)?;
        self.cache_slot.cache.mark_manifest_parts_used(
            self.cache_slot.table_id,
            self.format_version(),
            &read_parts,
        );
        for (footer, deletes) in footers.iter_mut().zip(file_deletes) {
            if let Some(deletes) = deletes {
                footer.mark_deletes(deletes);
            }
        }
        let row_groups: Vec<_> = footers
            .into_iter()
            .flat_map(|footer| footer.row_groups)
            .collect();
        let parquet = if row_groups.is_empty() {
            ParquetTable::empty(self.declared_schema())
        } else {
            ParquetTable::new(row_groups)
        };
        Ok(ScanSelection {
            row_groups: Arc::new(parquet.with_nan_free_columns(nan_free)),
            nullability,
            files_selected: files.len(),
            files_in_table: self.manifest_list.count_data_files(),
        })
    }

    /// The row groups of each of `files`, distinct files of the table each
    /// under the path the table names it by, in the order given, with no
    /// deletes marked on them. The footers are taken from the cache, where
    /// those read are kept.
    pub fn load_footers(&self, files: &[FileRef]) -> Result<Vec<FileRowGroups>> {
        self.open_footers(&self.locate_files(files)?, true, &[])
    }

    /// [`load_footers`](Self::load_footers) for a pass over more files than
    /// are worth keeping the footers of: the footers of the files, found
    /// in the cache where it holds them, with the cache left as it was.
    /// None of those read is stored and none found is counted as used.
    pub(crate) fn read_footers_without_caching(
        &self,
        files: &[FileRef],
    ) -> Result<Vec<FileRowGroups>> {
        self.open_footers(&self.locate_files(files)?, false, &[])
    }

    /// Each of `files`, under the path the table names it by, located for
    /// reading.
    fn locate_files(&self, files: &[FileRef]) -> Result<Vec<DataFile>> {
        files
            .iter()
            .map(|file| self.location.locate_file_at_path(&file.path, file.size))
            .collect()
    }

    /// The row groups of each of `files`, distinct files of the table, in
    /// the order given, with no deletes marked on them, shared with the
    /// cache and with whatever else took them. A file whose footer the
    /// cache holds is neither opened nor read; the others' footers are read
    /// and parsed in one pass over the pool, which is not run when the
    /// cache holds them all. With `updates_cache`, every footer the cache
    /// holds is counted as used now and those read are cached, which costs
    /// the cache none of `selected_through`: the parts of the table's
    /// manifests a scan selected the files through, none for files no scan
    /// selected. Without it the cache is left as it was: a footer it holds
    /// stays where it stood in the order of last use, and none read is
    /// stored.
    fn open_footers(
        &self,
        files: &[DataFile],
        updates_cache: bool,
        selected_through: &[CachedPartKey],
    ) -> Result<Vec<FileRowGroups>> {
        let TableCacheSlot { cache, table_id } = &self.cache_slot;
        let footer_schema = self.build_footer_schema();
        let paths = files.iter().map(|file| file.file.path.as_str());
        let held = if updates_cache {
            cache.find_footers(*table_id, &footer_schema, paths)
        } else {
            cache.peek_footers(*table_id, &footer_schema, paths)
        };
        let unheld: Vec<DataFile> = files
            .iter()
            .zip(&held)
            .filter(|(_, held)| held.is_none())
            .map(|(file, _)| file.clone())
            .collect();
        let read = load_file_row_groups(&self.dispatcher, &unheld, self.columns.clone())?;
        if updates_cache {
            let kept = read
                .iter()
                .map(|footer| {
                    let path = Arc::from(footer.file.path.as_str());
                    (path, footer.row_groups.clone())
                })
                .collect();
            cache.store_footers(
                *table_id,
                &footer_schema,
                kept,
                self.format_version(),
                selected_through,
            );
        }
        let mut read = read.into_iter();
        Ok(files
            .iter()
            .zip(held)
            .map(|(file, held)| match held {
                Some(row_groups) => FileRowGroups {
                    file: file.file.clone(),
                    row_groups,
                },
                None => read
                    .next()
                    .expect("every file whose footer is not held was read"),
            })
            .collect())
    }

    /// Let go of the footers the cache holds for `files`, each under the
    /// path the table names it by: what the deleter of a table's files
    /// calls for them, since a footer held holds its file open, and a
    /// deleted local file keeps its blocks for as long as it is open.
    pub fn forget_footers(&self, files: &[ObjectPath]) -> Result<()> {
        let uris = files
            .iter()
            .map(|path| self.location.build_uri_for_path(path))
            .collect::<Result<Vec<String>>>()?;
        self.cache_slot.cache.remove_footers(
            self.cache_slot.table_id,
            &self.build_footer_schema(),
            uris.iter().map(String::as_str),
        );
        Ok(())
    }

    /// Let go of every part the cache holds of each of the manifests among
    /// `objects`, each under the path the table names it by: what the
    /// deleter of a table's manifests calls for them, since no version
    /// reads a manifest that is gone. An object the cache holds no part
    /// of, a manifest or any other, is left at that.
    pub fn forget_manifests(&self, objects: &[ObjectPath]) -> Result<()> {
        let uris = objects
            .iter()
            .map(|path| self.location.build_uri_for_path(path))
            .collect::<Result<Vec<String>>>()?;
        self.cache_slot.cache.remove_manifests(
            self.cache_slot.table_id,
            self.format_version(),
            uris.iter().map(String::as_str),
        );
        Ok(())
    }

    /// The columns this version is sorted by, as the records of the files
    /// read with them share them.
    fn resolve_sort_columns(&self) -> Arc<SortColumns> {
        Arc::new(SortColumns::new(
            &self.metadata_file.metadata,
            self.columns(),
            &self.sort_by,
        ))
    }

    /// The sort order id a manifest entry records for a file a writer of
    /// this process reports as `sorted_by`: its rows in order of those
    /// columns, each ascending with NULLs first, or in no order when there
    /// are none. That is the table's default sort order's id when the order
    /// is exactly that one, and the unsorted order's otherwise: an order
    /// with a transformed, descending or nulls-last field is not the order
    /// the rows are in, whatever columns it names.
    pub fn find_sort_order_id_of_rows_sorted_by(&self, sorted_by: &[String]) -> i32 {
        match self.writer_sort_order_id {
            Some(sort_order_id) if sorted_by == self.sort_by => sort_order_id,
            _ => UNSORTED_ORDER_ID,
        }
    }

    /// The stored rows: those of every live data file, deleted ones
    /// included, as the manifest list counts them: no manifest is read.
    pub fn count_stored_rows(&self) -> Result<u64> {
        self.manifest_list
            .count_rows()
            .and_then(|rows| u64::try_from(rows).ok())
            .ok_or_else(|| Error::UncountedRows {
                table: self.name.to_string(),
            })
    }

    /// The live data files, as the manifest list counts them: no manifest
    /// is read. `None` when the manifest list does not count them.
    pub fn count_data_files(&self) -> Option<u64> {
        self.manifest_list.count_data_files()
    }

    /// Read and parse `manifests` of the table, in the order given, over the
    /// pool: each read whole, at the length its manifest list records, so one
    /// read again comes from the pool's caches.
    pub(crate) fn read_manifests<'a>(
        &self,
        manifests: impl IntoIterator<Item = &'a ManifestFile>,
    ) -> Result<Vec<Manifest>> {
        let objects = manifests
            .into_iter()
            .map(|manifest| {
                let length = manifest.manifest_length.max(0) as u64;
                self.location
                    .locate_file_at_uri(&manifest.manifest_path, length)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut parsed = Vec::with_capacity(objects.len());
        for object in load_objects(&self.dispatcher, &objects)? {
            parsed.push(self.parse_manifest(object.file.path.as_str(), &object.bytes)?);
        }
        Ok(parsed)
    }

    /// The live delete files of each partition `wants` accepts that one of
    /// `manifests`, delete manifests of this version, holds one of: what
    /// each of those manifests lists of them, in the order given. They are
    /// read through the parts the cache holds of the manifests, whose keys
    /// are added to `read_parts`: a manifest is read and parsed only for a
    /// part the cache does not hold, and one with an entry that is not
    /// applied fails the read.
    fn load_partition_deletes(
        &self,
        manifests: &[&ListedManifest],
        mut wants: impl FnMut(&Arc<Partition>) -> Result<bool>,
        read_parts: &mut Vec<CachedPartKey>,
    ) -> Result<DeletesByPartition> {
        let mut reader = ManifestReader::new(self, Vec::new());
        let matched = reader.match_partitions(manifests, WantedPartitions::Matching(&mut wants))?;
        let deletes = reader.load_deletes(&matched)?;
        read_parts.append(&mut reader.read_parts);
        let partitions = matched.into_iter().map(|held| held.partition);
        Ok(partitions.zip(deletes).collect())
    }

    /// Whether a delete file written under the partition spec `spec_id`
    /// deletes from the data files of its own partition alone. Under a spec
    /// that partitions by nothing an equality delete applies to every data
    /// file of the table, so every scan looks at the delete manifests of
    /// such a spec, which refuses one; and at those of a spec the table
    /// does not list.
    fn scopes_deletes_to_partition(&self, spec_id: i32) -> bool {
        let partition_spec = self.metadata().partition_spec_by_id(spec_id);
        partition_spec.is_some_and(|partition_spec| !partition_spec.is_unpartitioned())
    }

    /// Parse `bytes`, the manifest of the table at `path`.
    fn parse_manifest(&self, path: &str, bytes: &[u8]) -> Result<Manifest> {
        Manifest::parse_avro(bytes).map_err(|source| Error::MalformedMetadataObject {
            table: self.name.to_string(),
            path: path.to_string(),
            source: Box::new(source),
        })
    }

    /// The live rows, deleted ones excluded: the rows of the data files less
    /// the rows their delete files delete, read from the manifests alone,
    /// through the parts the cache holds of them. Deletion vectors are
    /// counted from the delete manifests; with a position-delete file among
    /// the delete files, the data files are listed too, since which of them
    /// each applies to decides the count.
    ///
    /// Older writers may omit counts, the position-delete files of a data
    /// file may not say how many of its rows they delete without being read,
    /// and a manifest may fail to read or hold a delete file that is not
    /// applied; planning then has no statistic and COUNT uses the ordinary
    /// scan, which applies the deletes or reports what is wrong.
    pub fn count_live_rows(&self) -> Option<i64> {
        let rows = self.manifest_list.count_rows()?;
        let delete_manifests = Vec::from_iter(self.manifest_list.list_delete_manifests());
        let mut read_parts = Vec::new();
        let deletes = self
            .load_partition_deletes(&delete_manifests, |_| Ok(true), &mut read_parts)
            .ok()?;
        let list_deletes = || deletes.values().flatten().map(|deletes| &**deletes);
        refuse_repeated_deletion_vectors(list_deletes()).ok()?;
        let deleted = if list_deletes().any(CachedPartitionDeletes::has_position_deletes) {
            let selector = FileSelector::new(&self.metadata_file.metadata, &[]).ok()?;
            let SelectedFiles {
                files,
                uris_spelled_otherwise,
                sequence_numbers,
                partitions,
                read_parts: mut data_parts,
                ..
            } = self.select_scan_files(&selector).ok()?;
            read_parts.append(&mut data_parts);
            let scanned = list_scanned_files(&files, &uris_spelled_otherwise, &sequence_numbers);
            let mut scanned = list_scanned_partitions(&partitions, &scanned, &deletes);
            scanned.retain(|partition| !partition.deletes.is_empty());
            count_rows_deleted_from(&scanned).ok()??
        } else {
            count_rows_deletion_vectors_delete(list_deletes()).ok()?
        };
        self.cache_slot.cache.mark_manifest_parts_used(
            self.cache_slot.table_id,
            self.format_version(),
            &read_parts,
        );
        rows.checked_sub(i64::try_from(deleted).ok()?)
    }

    /// The row count as the manifest list alone has it, with nothing read:
    /// exact when every delete file is a deletion vector, an estimate
    /// otherwise.
    pub fn estimated_row_count(&self) -> Option<i64> {
        self.manifest_list.estimate_row_count()
    }

    /// Whether each declared column may hold a NULL in a file of the table,
    /// read from the metadata alone: every column but one the table's
    /// current schema has as a required field, which Iceberg lets no file
    /// hold a NULL in.
    pub fn declared_nullability(&self) -> Vec<bool> {
        let schema = self.metadata_file.metadata.current_schema();
        self.columns()
            .iter()
            .map(|column| {
                schema
                    .field_by_name(&column.name)
                    .is_none_or(|field| !field.required)
            })
            .collect()
    }

    /// Whether each declared column may hold a NULL, as the table's schema
    /// declares it.
    pub fn schema_nullability(&self) -> Vec<bool> {
        self.metadata_file
            .metadata
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|field| !field.required)
            .collect()
    }

    /// The declared columns as an Arrow schema, in their declared nullability.
    pub(crate) fn declared_schema(&self) -> ArrowSchemaRef {
        Arc::new(ArrowSchema::new(
            self.columns()
                .iter()
                .zip(self.schema_nullability())
                .map(|(column, nullable)| {
                    Field::new(
                        &column.name,
                        physical_arrow_type(&column.col_type),
                        nullable,
                    )
                })
                .collect::<Vec<_>>(),
        ))
    }

    /// The name the table is known by in its datastore.
    pub fn name(&self) -> &SchemaQualifiedTableName {
        &self.name
    }

    pub fn metadata_store(&self) -> &Arc<dyn MetadataStore> {
        &self.metadata_store
    }

    pub fn location(&self) -> &TableLocation {
        &self.location
    }

    pub fn dispatcher(&self) -> &DataFlowDispatcher {
        &self.dispatcher
    }

    /// The metadata file this version was loaded from: where it is, and
    /// the metadata it holds.
    pub fn metadata_file(&self) -> &Arc<MetadataFile> {
        &self.metadata_file
    }

    pub fn metadata(&self) -> &TableMetadataRef {
        &self.metadata_file.metadata
    }

    /// The metadata file this version was loaded from. Every commit writes a
    /// new one, so it is the table's version.
    pub fn metadata_location(&self) -> &str {
        &self.metadata_file.location
    }

    /// The table's identity across every metadata version.
    pub fn uuid(&self) -> Uuid {
        self.metadata_file.metadata.uuid()
    }

    /// The revision a plan over this table is cached under: the table's
    /// identity across versions, and the metadata file this version was
    /// loaded from, which every commit replaces.
    pub fn revision(&self) -> TableRevision {
        TableRevision {
            identity: self.uuid().to_string(),
            version: self.metadata_location().to_string(),
        }
    }

    pub fn columns(&self) -> &[Column] {
        self.columns.columns()
    }

    /// The field id this version's schema gives each of its columns, in
    /// column order.
    pub fn field_ids(&self) -> Vec<i32> {
        // The columns are the schema's top-level fields, in order.
        let schema = self.metadata().current_schema();
        let fields = schema.as_struct().fields();
        fields.iter().map(|field| field.id).collect()
    }

    /// The key columns the default partition spec cuts an INSERT's files
    /// by, or why an INSERT cannot partition by it.
    pub fn plan_partition_keys(&self) -> Result<PartitionKeys> {
        PartitionKeys::plan(
            &self.name.to_string(),
            self.metadata().current_schema(),
            self.metadata().default_partition_spec(),
            self.columns(),
        )
    }

    /// The identity-sorted columns, in sort-order order.
    pub fn sort_by(&self) -> &[String] {
        &self.sort_by
    }

    pub fn manifest_list(&self) -> &ManifestList {
        &self.manifest_list
    }

    /// The length of the current snapshot's manifest list, when this
    /// version knows it.
    pub fn manifest_list_size(&self) -> Option<u64> {
        self.manifest_list_size
    }
}
