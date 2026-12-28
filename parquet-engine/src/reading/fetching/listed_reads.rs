//! The queues of a scan whose reads are listed when it is created, for one that
//! does not read every row group of a table in the same way: its reads can be of
//! different columns, and of some rows only.

use super::table_source::affinity_node;
use crate::types::metadata::QueryRowGroupMetadata;
use crossbeam_deque::{Injector, Steal};
use dispatch::{OperatorBuildContext, Receiver, RootChannelFactory};
use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// Factory of each worker's receiver of listed reads. They wait in a queue for each
/// NUMA node.
#[derive(Clone)]
pub struct ListedReadsFactory {
    queues: Arc<[Injector<QueryRowGroupMetadata>]>,
}

/// Queues each read at the node its row group belongs to. The first factory gets the
/// reads that are expected to be in memory, because the decompressed cache holds pages
/// of the row group, and the second one those that are expected to need a read. Both
/// hand them out in the order of a plain scan (see
/// [`plain_scan_order`](super::plain_scan_order)).
pub fn split_reads_by_expected_need(
    reads: Vec<QueryRowGroupMetadata>,
    node_count: usize,
) -> (ListedReadsFactory, ListedReadsFactory) {
    let create_queues = || ListedReadsFactory {
        queues: (0..node_count).map(|_| Injector::new()).collect(),
    };
    let (in_memory, needs_read) = (create_queues(), create_queues());
    // Other queries change the number of cached pages meanwhile, so each one is read once.
    let mut reads: Vec<_> = reads
        .into_iter()
        .map(|read| {
            let cached_pages = &read.get_metadata().live_decompressed_pages;
            (cached_pages.load(Ordering::Relaxed), read)
        })
        .collect();
    reads.sort_by_cached_key(|(cached_pages, read)| {
        Reverse((*cached_pages, read.compute_projected_bytes()))
    });
    for (cached_pages, read) in reads {
        let node = affinity_node(read.get_metadata(), node_count);
        let expected = if cached_pages > 0 {
            &in_memory
        } else {
            &needs_read
        };
        expected.queues[node].push(read);
    }
    (in_memory, needs_read)
}

impl ListedReadsFactory {
    /// Whether every read was claimed.
    pub fn is_empty(&self) -> bool {
        self.queues.iter().all(Injector::is_empty)
    }
}

impl RootChannelFactory<QueryRowGroupMetadata> for ListedReadsFactory {
    type Receiver = ListedReads;

    /// Runs on the worker thread, whose node the receiver takes note of.
    fn build(self, _: &OperatorBuildContext) -> ListedReads {
        ListedReads {
            reads: self,
            node: dispatch::worker::current_node(),
        }
    }
}

/// Hands one worker the reads of its own node, and those of other nodes once it has
/// nothing else to do.
pub struct ListedReads {
    reads: ListedReadsFactory,
    node: usize,
}

impl Receiver<QueryRowGroupMetadata> for ListedReads {
    fn is_empty(&self) -> bool {
        self.reads.is_empty()
    }

    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        let queue = &self.reads.queues[self.node];
        // Asking an empty queue is cheaper than taking from it, and this is called until
        // the query ends.
        if queue.is_empty() {
            return None;
        }
        queue.steal().success()
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        let queues = &self.reads.queues;
        (0..queues.len()).find_map(|offset| {
            let queue = &queues[(self.node + offset) % queues.len()];
            loop {
                match queue.steal() {
                    Steal::Success(read) => return Some(read),
                    Steal::Empty => return None,
                    Steal::Retry => {}
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ParquetTable;
    use crate::test_utils::dummy_row_group;
    use crate::types::metadata::{ColumnChunkMeta, RowGroupMetadata, RowSelection};
    use arrow_schema::{DataType, Field, Schema};
    use dispatch::Projection;

    fn row_group_of_size(compressed_size: i64) -> Arc<RowGroupMetadata> {
        Arc::new(RowGroupMetadata {
            schema: Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)])),
            columns: vec![ColumnChunkMeta {
                codec: crate::thrift::general::CompressionCodec::SNAPPY,
                dictionary_page_offset: None,
                data_page_offset: 0,
                total_compressed_size: compressed_size,
                total_uncompressed_size: compressed_size,
                max_def_level: 0,
                physical_type: 0,
                fixed_len_byte_width: None,
                data_pages_all_dictionary: false,
                absent: false,
                pages: 0..0,
            }],
            live_decompressed_pages: Arc::default(),
            ..(*dummy_row_group()).clone()
        })
    }

    #[test]
    fn listed_reads_are_split_by_expected_need() {
        let table = ParquetTable::new([10, 30, 20].map(row_group_of_size).to_vec());
        table.row_groups[2]
            .live_decompressed_pages
            .store(1, Ordering::Relaxed);
        let projection = Arc::new(Projection::columns([0]));
        let reads = (0..3).map(|index| {
            QueryRowGroupMetadata::new(&table, index, RowSelection::All, projection.clone())
        });

        let (in_memory, needs_read) = split_reads_by_expected_need(reads.collect(), 1);

        let claim_all = |reads: ListedReadsFactory| {
            let receiver = ListedReads { reads, node: 0 };
            let claims = std::iter::from_fn(|| receiver.steal());
            claims.map(|read| read.index()).collect::<Vec<_>>()
        };
        assert_eq!(claim_all(in_memory), vec![2]);
        assert_eq!(claim_all(needs_read), vec![1, 0]);
    }
}
