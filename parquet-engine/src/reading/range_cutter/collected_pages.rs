//! The pages a worker has collected of the reads that are open on it.
//!
//! A read is open from its first page until whoever cuts its ranges closes
//! it. [`CollectedPages`] keeps the pages of each open read in a
//! [`RowGroupPages`], and builds each column's dictionary as its page
//! arrives, once for the read; every range carries it for its decoder to
//! read through. A dictionary that excludes a pushed-down equality constant
//! prunes the row group there and then: none of its data pages is decoded,
//! and the decompressor drops the ones still to come.
//!
//! What is cut of the pages, and when, is up to the holder: a scan cuts a
//! range of a fixed number of rows as soon as its pages have arrived (see
//! [`RangeCutter`](super::RangeCutter)), and a reader that decodes rows only
//! as something asks for them cuts by its own rule.

use super::row_group_pages::{PageContent, RowGroupPages};
use crate::reading::decoding::leaf_decoders::{BuiltDictionary, LeafDecoder};
use crate::reading::decoding::{DecodePlan, ScanEqualityPredicate, WorkerAllocator};
use crate::types::metadata::ReadKey;
use crate::types::page::{DecompressedPage, DecompressedPageType};
use crate::types::projection::Projection;
use ahash::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A read whose pages are still arriving or still have rows to cut.
struct OpenRead {
    pages: RowGroupPages,
    /// The leaf decoders that build the read's dictionaries and decide the
    /// pruning.
    leaf_decoders: Vec<Box<dyn LeafDecoder>>,
}

/// The pages of the reads that are open on one worker.
pub(crate) struct CollectedPages {
    /// Which columns are decoded, of a read that names no column of its
    /// own.
    projection: Projection,
    eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
    /// Slab allocator for the dictionaries built here, the worker's own.
    allocator: Arc<WorkerAllocator>,
    /// The reads that are open. A reader that reads a row group a column at
    /// a time has several reads of it open at once.
    open: HashMap<ReadKey, OpenRead>,
    /// Reads that were closed; a page arriving late for one is dropped.
    closed: HashSet<ReadKey>,
    /// The scan's count of row groups claimed and not yet decoded (see
    /// [`RangeCutterFactory`](super::RangeCutterFactory)).
    outstanding_row_groups: Arc<AtomicUsize>,
}

impl CollectedPages {
    /// The pages of a scan's reads, which take `projection` and are pruned
    /// by `eq_predicates`, and count in `outstanding_row_groups` until
    /// they are decoded. Dictionaries are built with `allocator`.
    pub(crate) fn for_scan(
        projection: Projection,
        eq_predicates: Arc<Vec<ScanEqualityPredicate>>,
        outstanding_row_groups: Arc<AtomicUsize>,
        allocator: Arc<WorkerAllocator>,
    ) -> Self {
        Self {
            projection,
            eq_predicates,
            allocator,
            open: HashMap::default(),
            closed: HashSet::default(),
            outstanding_row_groups,
        }
    }

    /// The pages of reads that each name the one column they take, and
    /// that nothing prunes or counts as a scan does. Dictionaries are
    /// built with `allocator`.
    pub(crate) fn for_column_reads(allocator: Arc<WorkerAllocator>) -> Self {
        Self::for_scan(
            Projection::columns([]),
            Arc::new(Vec::new()),
            Arc::new(AtomicUsize::new(0)),
            allocator,
        )
    }

    /// The pages collected of the read `read_key`, which must be open.
    pub(crate) fn pages_of(&mut self, read_key: ReadKey) -> &mut RowGroupPages {
        let open = self.open.get_mut(&read_key);
        &mut open.expect("pages are asked of an open read").pages
    }

    /// Forgets the read `read_key`: its pages from here on are dropped. A
    /// row group closed with no range to decode is released from the scan's
    /// outstanding count here, as no decoder will.
    pub(crate) fn close(&mut self, read_key: ReadKey) {
        let open = self
            .open
            .remove(&read_key)
            .expect("a row group is closed once");
        self.closed.insert(read_key);
        if open.pages.range_count() == 0 || open.pages.metadata().is_pruned() {
            self.outstanding_row_groups.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Keeps `page` with the pages of its read, opening the read with its
    /// first page, and builds the read's dictionary from a dictionary
    /// page. Returns the read, or `None` when the read is closed, now or
    /// before: the page is dropped, and nothing more is cut of the read.
    pub(crate) fn collect_page(
        &mut self,
        page: DecompressedPage,
    ) -> dispatch::UnaryResult<Option<ReadKey>> {
        let metadata = page.query_row_group_metadata.clone();
        let read_key = metadata.read_key();
        if self.closed.contains(&read_key) {
            return Ok(None);
        }
        if !self.open.contains_key(&read_key) {
            let plan = Arc::new(
                DecodePlan::new(
                    &metadata,
                    &metadata.resolve_projection(&self.projection),
                    &self.eq_predicates,
                )
                .map_err(crate::op_err)?,
            );
            let leaf_decoders = plan
                .create_leaf_decoders(&metadata)
                .map_err(crate::op_err)?;
            let pages =
                RowGroupPages::new(metadata.clone(), plan, self.outstanding_row_groups.clone());
            self.open.insert(
                read_key,
                OpenRead {
                    pages,
                    leaf_decoders,
                },
            );
        }
        let open = self.open.get_mut(&read_key).unwrap();
        let column = page.column_idx;
        match page.data {
            DecompressedPageType::Dict { header, data } => {
                // Built once here, for every decoder of the row group to
                // read through; a dictionary excluding the pushed-down
                // constant prunes the row group before any range is cut.
                let leaf = &open.leaf_decoders[column];
                let page_bytes = data.iter().map(|buffer| buffer.len()).sum();
                let built = self
                    .allocator
                    .with(|allocator| leaf.build_dictionary(header, data, allocator));
                match built {
                    BuiltDictionary::Pruned => {
                        // Seen by every page of this row group still in
                        // flight: the decompressor drops its remaining data
                        // pages.
                        metadata.mark_pruned();
                        self.close(read_key);
                        return Ok(None);
                    }
                    BuiltDictionary::Built(dictionary) => {
                        open.pages
                            .insert_dictionary(column, dictionary, page.cache_key, page_bytes)
                    }
                }
            }
            DecompressedPageType::Data(data) => {
                let rows = data.header.num_values as u32;
                open.pages.insert_page(
                    column,
                    page.idx,
                    page.first_row,
                    rows,
                    PageContent::Data(data),
                    page.cache_key,
                );
            }
            DecompressedPageType::SkippedData { header } => {
                let rows = header.num_values as u32;
                open.pages.insert_page(
                    column,
                    page.idx,
                    page.first_row,
                    rows,
                    PageContent::Skipped(header),
                    None,
                );
            }
        }
        Ok(Some(read_key))
    }

    /// Whether any read is open: pages of it are collected, and not every
    /// range of it is cut.
    pub(crate) fn has_open_reads(&self) -> bool {
        !self.open.is_empty()
    }
}
