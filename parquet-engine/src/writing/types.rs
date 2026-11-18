//! Data passed between the Parquet write stages.
//!
//! Merge jobs carry file-ordering work between the node-local and global
//! stages. [`ColumnChunkJob`] then describes one top-level column of one row
//! group. The shredder splits it into one [`LeafChunkJob`] per primitive leaf,
//! the encoder turns each into an [`EncodedLeafChunk`], and the assembler
//! combines those results into a Parquet file.

use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, OnceLock};

use crate::thrift::footer::Statistics;
use crate::thrift::general::Encoding;
use arrow_array::ArrayRef;
use arrow_schema::SchemaRef;
use dispatch::memory::{FileBytes, Slab};
use dispatch::text_index::{LetterCase, TokenRun};
use dispatch::{
    Identifier, KWayMergeTask, LocatedBatch, MergeRun, MergedOutput, NodeIdOutput, OrderBy,
    WorkerIdOutput,
};
use object_storage::ObjectPath;

use crate::thrift::general::CompressionCodec;

/// Unique identity of a row group within one write pipeline.
pub(crate) type RowGroupId = u64;

/// Unique identity of an output file within one write pipeline.
pub(crate) type FileId = u64;

/// A text index of a table: the tokens of one column's text, each with the
/// rows it appears in. Every data file written to the table comes with an
/// index file for each of the table's text indexes.
///
/// A table keeps its indexes in one directory, each index in a directory of
/// its own there, named after the index:
///
/// ```text
///   <the table's indexes directory>/
///       idx_message/
///           pivot-1a2b.parquet.textindex     the index of data file pivot-1a2b.parquet
///           pivot-3c4d.parquet.textindex
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextIndexDefinition {
    /// The index's name, which its directory is named after.
    pub name: String,
    /// The column whose text is indexed.
    pub column: String,
    /// Whether tokens differing only in letter case are one token of the
    /// index.
    pub letter_case: LetterCase,
}

impl TextIndexDefinition {
    /// What the name of every index file ends with, which tells the index
    /// files in an index's directory from what else is kept there.
    pub const INDEX_FILE_SUFFIX: &'static str = ".textindex";

    /// The name of the directory of the index named `index_name`, in its
    /// table's indexes directory: the index's name, with every byte that
    /// could mean something in a path written as `%` and two hex digits.
    pub fn directory_name(index_name: &str) -> String {
        let mut directory_name = String::with_capacity(index_name.len());
        for byte in index_name.bytes() {
            if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
                directory_name.push(byte as char);
            } else {
                directory_name.push_str(&format!("%{byte:02x}"));
            }
        }
        directory_name
    }

    /// Where the index named `index_name` keeps its index file of
    /// `data_file`, relative to its table's indexes directory: in the
    /// index's directory, under the data file's name with `.textindex`
    /// after it.
    ///
    /// Only the name of the data file counts, not the directories it is
    /// under: a table names one file differently at different times (by its
    /// bare name when it has just written it, by its whole address once it
    /// has read it back from its metadata), and the name is all those have
    /// in common. The files a table writes are named so that no two share a
    /// name.
    pub fn path_of_index_file(index_name: &str, data_file: &ObjectPath) -> ObjectPath {
        ObjectPath::new(format!(
            "{}/{}{}",
            Self::directory_name(index_name),
            data_file.name(),
            Self::INDEX_FILE_SUFFIX
        ))
    }
}

/// The index file one text index has of one data file, ready to be written.
/// Like the data file's, its bytes are worker-owned ring slabs.
pub struct TextIndexFile {
    /// The name of the index the file belongs to.
    pub index_name: String,
    pub bytes: FileBytes,
}

/// The token run of one row group's text for one text index, on its way to
/// the file's assembly worker with the encoded leaf it was made from.
pub(crate) struct IndexTokenRun {
    /// Which of the file's text indexes the run is for, by position in
    /// [`FileAssemblyInfo::text_indexes`].
    pub(crate) index: usize,
    pub(crate) run: TokenRun,
}

/// File-level information shared by all row groups during assembly.
pub(crate) struct FileAssemblyInfo {
    pub(crate) file_id: FileId,
    pub(crate) row_group_count: usize,
    pub(crate) partition: Option<crate::PartitionValues>,
    /// What the file's rows are in order of; see [`AssembledFile::sorted_by`].
    pub(crate) sorted_by: Arc<[String]>,
    /// Compressed row-group body target for compaction output; Parquet headers
    /// and footers are excluded. `None` for INSERT. An individually oversized
    /// row group remains one file.
    pub(crate) max_file_size: Option<usize>,
    /// The text indexes an index file is written for, with each data file.
    pub(crate) text_indexes: Arc<[TextIndexDefinition]>,
}

/// A complete Parquet file and the metadata needed to add it to the table.
///
/// `bytes` references worker-owned ring slabs and must be released by the
/// worker that assembled the file.
pub struct AssembledFile {
    pub bytes: FileBytes,
    /// Retained to avoid parsing the footer immediately after writing it.
    pub metadata: crate::thrift::footer::FileMetaData,
    pub partition: Option<crate::PartitionValues>,
    /// The columns the file's rows are in order of, each ascending with NULLs
    /// first, as the stages that ordered them report it: an INSERT's sort
    /// columns, and a compaction's when every row it merged arrived in their
    /// order. Empty for a file whose rows are in no such order.
    pub sorted_by: Arc<[String]>,
    /// The file's index files, one for each text index of the write.
    pub text_indexes: Vec<TextIndexFile>,
}

/// Shared routing and schema information for every column chunk in one row
/// group.
pub(crate) struct RowGroupContext {
    pub(crate) row_group_id: RowGroupId,
    pub(crate) assembly_worker: usize,
    pub(crate) schema: SchemaRef,
    /// Primitive leaves across every column of `schema`: the number of encoded
    /// chunks that complete the row group.
    pub(crate) leaf_count: usize,
    /// How many rows the row group holds.
    pub(crate) row_count: usize,
    pub(crate) file_info: Arc<FileAssemblyInfo>,
}

/// Identities, routing, and row-group sizing assigned when a file candidate is
/// completed.
#[derive(Clone)]
pub(crate) struct FilePlan {
    pub(crate) file_id: FileId,
    pub(crate) base_row_group_id: RowGroupId,
    pub(crate) assembly_worker: usize,
    pub(crate) partition: Option<crate::PartitionValues>,
    /// What the file's rows are in order of; see [`AssembledFile::sorted_by`].
    pub(crate) sorted_by: Arc<[String]>,
    pub(crate) target_rows_per_group: usize,
    pub(crate) max_file_size: Option<usize>,
    /// See [`FileAssemblyInfo::text_indexes`].
    pub(crate) text_indexes: Arc<[TextIndexDefinition]>,
}

/// A file whose row order is final and ready for row-group planning.
pub(crate) struct ReadyFile {
    pub(crate) plan: FilePlan,
    pub(crate) batches: Vec<LocatedBatch>,
    pub(crate) row_count: usize,
    pub(crate) target_node: usize,
}

impl NodeIdOutput for ReadyFile {
    fn node_id(&self) -> usize {
        self.target_node
    }
}

/// Shared state linking the node-local merge results for one file.
pub(crate) struct FileMergeContext {
    pub(crate) plan: FilePlan,
    pub(crate) order_by: Arc<[OrderBy]>,
    pub(crate) row_count: usize,
    pub(crate) local_outputs: Box<[OnceLock<MergedOutput>]>,
    /// How many workers each NUMA node has, which decides how many merge
    /// tasks a merge of the file's runs is divided into.
    pub(crate) workers_per_node: usize,
    pub(crate) nodes_remaining: AtomicUsize,
}

pub(crate) struct NodeMergeRequest {
    pub(crate) context: Arc<FileMergeContext>,
    pub(crate) node_id: usize,
    pub(crate) runs: Vec<MergeRun>,
}

/// Either an unordered file that bypasses merging or one node's sorted runs.
pub(crate) enum FileOrderInput {
    Ready(ReadyFile),
    Merge(NodeMergeRequest),
}

impl NodeIdOutput for FileOrderInput {
    fn node_id(&self) -> usize {
        match self {
            Self::Ready(file) => file.node_id(),
            Self::Merge(request) => request.node_id,
        }
    }
}

/// Work emitted by a node-local merge planner.
pub(crate) enum LocalMergeJob {
    Ready(ReadyFile),
    Identity {
        context: Arc<FileMergeContext>,
        node_id: usize,
        output: MergedOutput,
    },
    Task {
        context: Arc<FileMergeContext>,
        node_id: usize,
        task: KWayMergeTask,
    },
}

impl NodeIdOutput for LocalMergeJob {
    fn node_id(&self) -> usize {
        match self {
            Self::Ready(file) => file.node_id(),
            Self::Identity { node_id, .. } | Self::Task { node_id, .. } => *node_id,
        }
    }
}

/// One completed node-local result, or an unordered file passing through.
pub(crate) enum LocalMergeResult {
    Ready(ReadyFile),
    Merged {
        context: Arc<FileMergeContext>,
        node_id: usize,
        output: MergedOutput,
    },
}

/// Work emitted after every participating node has completed its local merge.
pub(crate) enum GlobalMergeJob {
    Ready(ReadyFile),
    Identity {
        context: Arc<FileMergeContext>,
        output: MergedOutput,
        node_id: usize,
    },
    Task {
        context: Arc<FileMergeContext>,
        task: KWayMergeTask,
    },
}

impl NodeIdOutput for GlobalMergeJob {
    fn node_id(&self) -> usize {
        match self {
            Self::Ready(file) => file.node_id(),
            Self::Identity { node_id, .. } => *node_id,
            Self::Task { task, .. } => task.node_id(),
        }
    }
}

/// One top-level column of one row group, ready to be split into its primitive
/// leaves.
pub(crate) struct ColumnChunkJob {
    pub(crate) context: Arc<RowGroupContext>,
    pub(crate) column_index: usize,
    /// Where this column's leaves start in the row group's depth-first leaf
    /// numbering.
    pub(crate) first_leaf_index: usize,
    /// Array slices in row order. The shredder walks them a bounded number of
    /// rows per step.
    pub(crate) batches: Arc<[ArrayRef]>,
    pub(crate) shredding: Option<Arc<arrow_schema::DataType>>,
    pub(crate) target_node: usize,
}

impl NodeIdOutput for ColumnChunkJob {
    fn node_id(&self) -> usize {
        self.target_node
    }
}

/// One primitive leaf of one row group, split out by the shredder and ready for
/// materialization and Parquet encoding.
pub(crate) struct LeafChunkJob {
    pub(crate) context: Arc<RowGroupContext>,
    /// The leaf's position in the row group's depth-first leaf numbering, which
    /// is the order the assembler lays column chunks out in.
    pub(crate) leaf_index: usize,
    /// The leaf's `path_in_schema`, from the top-level column down.
    pub(crate) path: Vec<String>,
    /// The present rows' values in row order, one chunk per shredder step. The
    /// encoder concatenates them before encoding the leaf.
    pub(crate) value_chunks: Vec<ArrayRef>,
    /// One level per row of the row group; `None` when nothing on the path is
    /// nullable.
    pub(crate) def_levels: Option<Vec<i16>>,
    pub(crate) max_def_level: i16,
    pub(crate) target_node: usize,
}

impl NodeIdOutput for LeafChunkJob {
    fn node_id(&self) -> usize {
        self.target_node
    }
}

/// One encoded Parquet page, including its Thrift header and compressed body.
pub(crate) struct EncodedPage {
    pub(crate) num_rows: i64,
    pub(crate) uncompressed_size: usize,
    pub(crate) header_len: usize,
    pub(crate) bytes: Slab,
}

/// Encoded pages and footer data for one primitive Parquet leaf.
pub(crate) struct EncodedLeaf {
    pub(crate) path: Vec<String>,
    pub(crate) physical_type: i32,
    pub(crate) statistics: Statistics,
    pub(crate) dictionary_page: Option<EncodedPage>,
    pub(crate) data_page_encoding: Encoding,
    pub(crate) data_pages: Vec<EncodedPage>,
    /// The codec this leaf's pages were compressed with, which the footer
    /// records per column chunk.
    pub(crate) codec: CompressionCodec,
}

/// One fully encoded primitive leaf of one row group, on its way to the file's
/// assembly worker.
pub(crate) struct EncodedLeafChunk {
    pub(crate) context: Arc<RowGroupContext>,
    /// See [`LeafChunkJob::leaf_index`].
    pub(crate) leaf_index: usize,
    pub(crate) leaf: EncodedLeaf,
    /// The tokens of the row group's text, one run for each text index of
    /// the leaf's column.
    pub(crate) token_runs: Vec<IndexTokenRun>,
}

impl WorkerIdOutput for EncodedLeafChunk {
    fn worker_id(&self) -> Identifier {
        self.context.assembly_worker
    }
}
