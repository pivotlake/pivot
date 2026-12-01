//! The write half of a compaction: the rows the read sends on, encoded as the
//! output's column chunks, in the order of the output file.
//!
//! The write half takes each column of each merged batch as the read
//! sends it, so a column of an output row group is encoded, and its rows
//! are let go of, while the read is still on the row group's other
//! columns.
//!
//! ```text
//!                 ┌──────────────────────────┐
//!                 │    MergeSortCompacter    │  the compaction worker
//!                 └──────────────────────────┘
//!                              │ MergedBatchColumn
//!                              ▼
//!                 ┌──────────────────────────┐  any other worker; copies the
//!                 │       LeafGatherer       │  rows into output order, shreds
//!                 └──────────────────────────┘  variants, splits into leaves
//!                              │ GatheredLeaves
//!                              ▼
//!                 ┌──────────────────────────┐  the write worker; joins the
//!                 │      LeafCollector       │  merged batches of a column of
//!                 └──────────────────────────┘  an output row group
//!                              │ RowGroupLeaf
//!                              ▼
//!                 ┌──────────────────────────┐
//!                 │   RowGroupLeafEncoder    │  the workers that encode
//!                 └──────────────────────────┘
//!                              │ EncodedRowGroupLeaf
//!                              ▼
//!                 ┌──────────────────────────┐  the write worker; puts the
//!                 │    ColumnChunkBatcher    │  leaves in file order, a batch
//!                 └──────────────────────────┘  of bytes at a time
//!                              │ EncodedColumnChunks, in file order
//!                              ▼
//! ```
//!
//! - [`leaf_gatherer`]: one column of one merged batch becomes that
//!   column's leaves with the rows in output order. A variant column
//!   arrives the way each input file shredded it and leaves the way the
//!   output is shredded, which is decided before the compaction starts
//!   ([`plan_compaction_shredding`](super::plan_compaction_shredding)).
//! - [`leaf_collector`]: the leaves of a column of an output row group are
//!   sent to be encoded once every merged batch of the column is there.
//! - [`leaf_encoder`]: one leaf of one output row group is encoded with
//!   the encoder every write uses.
//! - [`column_chunk_batcher`]: the encoded leaves are put in the order of
//!   the output file and passed on a batch of bytes at a time, so a row
//!   group's first columns are written while its last are still being read.
//!
//! Gathering and encoding are the heavy steps. The two steps that only
//! wait for pieces and pass them on run on one worker, the write worker.
//! Which workers gather and which encode is in
//! [`worker_roles`](super::worker_roles).

pub(crate) mod column_chunk_batcher;
pub(crate) mod leaf_collector;
pub(crate) mod leaf_encoder;
pub(crate) mod leaf_gatherer;

use std::sync::Arc;

use dispatch::{OperatorFactory, OperatorSpec, shared_work_queue, to_single_worker_mpsc};

use super::memory_budget::MemoryBudget;
use super::read::output::MergedBatchColumn;
use super::settings::MergeSortSettings;
use super::worker_roles::WorkerRoles;
use crate::writing::shredding::FileShredding;
use column_chunk_batcher::{ColumnChunkBatcher, EncodedColumnChunks};
use leaf_collector::{LeafCollector, RowGroupLeaf};
use leaf_encoder::{EncodedRowGroupLeaf, RowGroupLeafEncoder};
use leaf_gatherer::{GatheredLeaves, LeafGatherer};

/// Builds the write half of the dataflow: it encodes the columns of merged
/// batches that `merged_batch_columns` produces as the output's column
/// chunks, shredded as `shredding` says and batched as `settings` says, and
/// counts what it holds in `memory_budget`. The column chunks are put in
/// file order on the write worker of `worker_roles`, which also say which
/// workers gather and which encode.
pub(super) fn encode_column_chunks_spec<OF>(
    merged_batch_columns: OperatorSpec<MergedBatchColumn, OF>,
    shredding: &Arc<FileShredding>,
    settings: MergeSortSettings,
    memory_budget: &Arc<MemoryBudget>,
    worker_roles: &WorkerRoles,
) -> OperatorSpec<EncodedColumnChunks, impl OperatorFactory<EncodedColumnChunks> + 'static + use<OF>>
where
    OF: OperatorFactory<MergedBatchColumn> + 'static,
{
    let worker_count = worker_roles.worker_count;
    let write_worker = worker_roles.write_worker;
    merged_batch_columns
        .chain(
            shared_work_queue::<MergedBatchColumn>(worker_count)
                .into_iter()
                .collect(),
            LeafGatherer::create_for_workers(
                shredding,
                memory_budget,
                &worker_roles.list_workers_that_gather(),
            ),
        )
        .chain(
            to_single_worker_mpsc::<GatheredLeaves>(worker_count, write_worker)
                .into_iter()
                .collect(),
            LeafCollector::create_for_workers(shredding, worker_count),
        )
        .chain(
            shared_work_queue::<RowGroupLeaf>(worker_count)
                .into_iter()
                .collect(),
            RowGroupLeafEncoder::create_for_workers(
                memory_budget,
                &worker_roles.list_workers_that_encode(),
            ),
        )
        .chain(
            to_single_worker_mpsc::<EncodedRowGroupLeaf>(worker_count, write_worker)
                .into_iter()
                .collect(),
            ColumnChunkBatcher::create_for_workers(
                shredding,
                settings.write_batch_bytes,
                memory_budget,
                worker_count,
            ),
        )
}
