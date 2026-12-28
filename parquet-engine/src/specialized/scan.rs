//! A scan that hands whole row groups, still encoded, to a consumer on each
//! worker.
//!
//! A row group whose pages the page cache all holds is read by the worker
//! that takes it, from the cache, and consumed there: nothing is handed from
//! one worker to another, which with many workers costs more than the lookup
//! itself. The row groups left over go through the fetch, index and
//! decompress stages of the regular scan, then a collector in place of the
//! range cutter and the consumer in place of the decoder.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use ahash::HashMap;
use arrow_array::{Array, ArrayRef, Decimal64Array, Decimal128Array, Int64Array, Scalar};
use bytes::Bytes;
use dispatch::{
    Built, BuiltUnary, DataFlowDispatcher, OperatorBuildContext, OperatorSpec, Projection,
    Receiver, RootChannelFactory, RootUnaryOperatorFactory, Sender, Unary, UnaryFactory,
    return_to_worker_mpsc, shared_work_queue, stealable, stealable_fifo,
};

use super::Error;
use crate::thrift::general::{Encoding, PageType};
use crate::types::metadata::{QueryRowGroupMetadata, RowGroupMetadata, RowSelection};
use crate::types::page::{DataPage, DecompressedPage, DecompressedPageType};
use crate::types::requests::{CachedColumnChunk, ColumnBuffer, RowGroupBuffer, RowGroupRequest};
use crate::{DecompressorFactory, IndexerFactory, ParquetTable, RowGroupFetcherFactory};

/// The pages of one column chunk.
pub struct ColumnChunkPages {
    /// The dictionary page: its entry count and its bytes.
    pub dictionary: Option<(usize, Bytes)>,
    /// The data pages, in row order.
    pub pages: Vec<DataPage>,
    /// Whether each data page starts with definition levels, as it does when
    /// the file's schema lets the column hold NULLs.
    has_definition_levels: bool,
}

impl ColumnChunkPages {
    /// One page's bytes as a single buffer.
    fn join_page_parts(parts: &[Bytes]) -> Bytes {
        match parts {
            [single] => single.clone(),
            parts => {
                let mut joined = Vec::with_capacity(parts.iter().map(Bytes::len).sum());
                for part in parts {
                    joined.extend_from_slice(part);
                }
                Bytes::from(joined)
            }
        }
    }

    /// The encoded values of `page`, one of this chunk's data pages, without
    /// the definition levels before them, in the parts memory holds them
    /// in: nothing is copied.
    pub fn list_page_value_parts(&self, page: &DataPage) -> Vec<Bytes> {
        if !self.has_definition_levels {
            return page.data.clone();
        }
        let mut parts = page.data.clone();
        if parts[0].len() < 4 {
            parts = vec![Self::join_page_parts(&parts)];
        }
        let mut levels_len = 4 + u32::from_le_bytes(parts[0][..4].try_into().unwrap()) as usize;
        let mut parts_of_levels = 0;
        while parts_of_levels + 1 < parts.len() && levels_len >= parts[parts_of_levels].len() {
            levels_len -= parts[parts_of_levels].len();
            parts_of_levels += 1;
        }
        parts.drain(..parts_of_levels);
        parts[0] = parts[0].slice(levels_len..);
        parts
    }

    /// The encoded values of `page`, one of this chunk's data pages, without
    /// the definition levels before them.
    pub fn slice_page_values(&self, page: &DataPage) -> Bytes {
        let body = Self::join_page_parts(&page.data);
        if !self.has_definition_levels {
            return body;
        }
        let levels_len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
        body.slice(4 + levels_len..)
    }
}

#[cfg(test)]
impl ColumnChunkPages {
    /// A chunk without a dictionary or definition levels, from each data
    /// page's encoding, value count and body.
    pub fn from_page_bodies(pages: Vec<(Encoding, usize, Vec<u8>)>) -> Self {
        Self::from_page_parts(
            pages
                .into_iter()
                .map(|(encoding, value_count, body)| (encoding, value_count, vec![body]))
                .collect(),
        )
    }

    /// [`Self::from_page_bodies`] for pages whose bodies memory holds in
    /// parts.
    pub fn from_page_parts(pages: Vec<(Encoding, usize, Vec<Vec<u8>>)>) -> Self {
        let pages = pages
            .into_iter()
            .map(|(encoding, value_count, parts)| DataPage {
                header: crate::thrift::headers::DataPageHeader {
                    num_values: value_count as i32,
                    encoding,
                    definition_level_encoding: Encoding::RLE,
                    repetition_level_encoding: Encoding::RLE,
                    statistics: None,
                },
                data: parts.into_iter().map(Bytes::from).collect(),
                filter_mask: None,
            })
            .collect();
        Self {
            dictionary: None,
            pages,
            has_definition_levels: false,
        }
    }
}

struct RowGroupContents {
    metadata: QueryRowGroupMetadata,
    /// The table column each entry of `chunks` holds.
    columns: Vec<usize>,
    chunks: Vec<ColumnChunkPages>,
}

/// Every projected column chunk of one row group, decompressed and still
/// encoded. One pointer wide, since it moves through a work-stealing channel.
pub struct RowGroupPages(Box<RowGroupContents>);

impl RowGroupPages {
    /// The row group `metadata` reads, from the page cache alone. `None`
    /// when the cache does not hold every page of it, or holds a page the
    /// staged scan has to look at.
    fn read_cached(metadata: QueryRowGroupMetadata) -> Option<Self> {
        let request = RowGroupRequest::from(metadata);
        if !request.reads_nothing() {
            return None;
        }
        let RowGroupBuffer {
            metadata,
            columns: buffers,
            ..
        } = request.into_row_group_buffer(None, None);
        let columns = metadata.projected_leaves();
        let row_count = metadata.num_rows();
        let mut chunks = Vec::with_capacity(columns.len());
        for (leaf, buffer) in columns.iter().zip(buffers) {
            let ColumnBuffer::Resolved { parts, .. } = buffer else {
                return None;
            };
            let mut chunk = ColumnChunkPages {
                dictionary: None,
                pages: Vec::with_capacity(parts.len()),
                has_definition_levels: metadata.columns()[*leaf].max_def_level > 0,
            };
            let mut value_count = 0;
            for part in parts {
                let CachedColumnChunk::Decompressed { header, data, .. } = part else {
                    return None;
                };
                match (
                    header.r#type,
                    header.dictionary_page_header,
                    header.data_page_header,
                ) {
                    (PageType::DICTIONARY_PAGE, Some(dictionary), _) => {
                        chunk.dictionary = Some((
                            dictionary.num_values as usize,
                            ColumnChunkPages::join_page_parts(&data),
                        ));
                    }
                    (PageType::DATA_PAGE, _, Some(header)) => {
                        value_count += i64::from(header.num_values);
                        chunk.pages.push(DataPage {
                            header,
                            data,
                            filter_mask: None,
                        });
                    }
                    _ => return None,
                }
            }
            if value_count != row_count {
                return None;
            }
            chunks.push(chunk);
        }
        Some(Self(Box::new(RowGroupContents {
            metadata,
            columns,
            chunks,
        })))
    }

    pub fn row_count(&self) -> usize {
        self.0.metadata.num_rows() as usize
    }

    /// The row group's position in the scanned table's row groups.
    pub fn row_group_index(&self) -> usize {
        self.0.metadata.index()
    }

    /// The bounds this row group's statistics give the integer or decimal
    /// column `column`, a decimal's as its unscaled values.
    pub fn read_integer_bounds(&self, column: usize) -> Result<(i64, i64), Error> {
        Self::read_bounds_of(self.0.metadata.get_metadata(), column)
    }

    /// The bounds the statistics of `row_group` give its integer or decimal
    /// column `column`, a decimal's as its unscaled values.
    pub fn read_bounds_of(
        row_group: &RowGroupMetadata,
        column: usize,
    ) -> Result<(i64, i64), Error> {
        let missing = || Error::Unsupported(format!("column {column} has no integer bounds"));
        let statistics = row_group.column_statistics(column).ok_or_else(missing)?;
        let read_bound = |bound: Option<Scalar<ArrayRef>>| -> Option<i64> {
            let array = bound?.into_inner();
            let values = array.as_any();
            if let Some(integers) = values.downcast_ref::<Int64Array>() {
                return Some(integers.value(0));
            }
            if let Some(decimals) = values.downcast_ref::<Decimal64Array>() {
                return Some(decimals.value(0));
            }
            let decimals = values.downcast_ref::<Decimal128Array>()?;
            i64::try_from(decimals.value(0)).ok()
        };
        let low = read_bound(statistics.min()).ok_or_else(missing)?;
        let high = read_bound(statistics.max()).ok_or_else(missing)?;
        Ok((low, high))
    }

    /// The chunk of table column `column`, which the scan must have projected.
    /// Fails for a column that can hold NULLs and for a row group with
    /// deleted rows: the specialized executions read every value as a row.
    pub fn column(&self, column: usize) -> Result<&ColumnChunkPages, Error> {
        let position = self
            .0
            .columns
            .iter()
            .position(|&projected| projected == column)
            .expect("the consumer reads the columns it projected");
        let metadata = self.0.metadata.get_metadata();
        if metadata.columns[column].max_def_level > 1 || metadata.column_may_hold_nulls(column) {
            return Err(Error::Unsupported(format!(
                "column {column} can hold NULLs"
            )));
        }
        if metadata.deleted_rows.is_some() {
            return Err(Error::Unsupported("the row group has deleted rows".into()));
        }
        Ok(&self.0.chunks[position])
    }
}

struct CollectingChunk {
    chunk: ColumnChunkPages,
    /// By page number; `None` until the page arrives.
    arrived: Vec<Option<(u32, DataPage)>>,
    needs_dictionary: bool,
    contiguous_pages: usize,
    contiguous_end_row: u32,
}

struct CollectingRowGroup {
    metadata: QueryRowGroupMetadata,
    chunks: Vec<CollectingChunk>,
}

impl CollectingRowGroup {
    fn is_complete(&self) -> bool {
        let rows = self.metadata.num_rows() as u32;
        self.chunks.iter().all(|chunk| {
            chunk.contiguous_end_row == rows
                && (!chunk.needs_dictionary || chunk.chunk.dictionary.is_some())
        })
    }
}

/// Collects the decompressed pages of this worker's row groups and emits each
/// row group once all of its pages have arrived.
pub struct RowGroupCollector {
    open: HashMap<usize, CollectingRowGroup>,
}

pub struct RowGroupCollectorFactory;

impl UnaryFactory<DecompressedPage, RowGroupPages> for RowGroupCollectorFactory {
    type Unary = RowGroupCollector;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(RowGroupCollector {
            open: HashMap::default(),
        })
    }
}

impl Unary<DecompressedPage, RowGroupPages> for RowGroupCollector {
    fn consume(
        &mut self,
        page: DecompressedPage,
        output: &mut dyn Sender<RowGroupPages>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let metadata = page.query_row_group_metadata;
        let request_id = metadata.request_id();
        let open = self.open.entry(request_id).or_insert_with(|| {
            let chunk_metadata = metadata.columns();
            CollectingRowGroup {
                chunks: metadata
                    .projected_leaves()
                    .into_iter()
                    .map(|leaf| CollectingChunk {
                        chunk: ColumnChunkPages {
                            dictionary: None,
                            pages: Vec::new(),
                            has_definition_levels: chunk_metadata[leaf].max_def_level > 0,
                        },
                        arrived: Vec::new(),
                        needs_dictionary: false,
                        contiguous_pages: 0,
                        contiguous_end_row: 0,
                    })
                    .collect(),
                metadata,
            }
        });
        let collecting = &mut open.chunks[page.column_idx];
        match page.data {
            DecompressedPageType::Dict { header, data } => {
                collecting.chunk.dictionary = Some((
                    header.num_values as usize,
                    ColumnChunkPages::join_page_parts(&data),
                ));
            }
            DecompressedPageType::Data(data) => {
                if matches!(
                    data.header.encoding,
                    Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                ) {
                    collecting.needs_dictionary = true;
                }
                if collecting.arrived.len() <= page.idx {
                    collecting.arrived.resize_with(page.idx + 1, || None);
                }
                collecting.arrived[page.idx] = Some((page.first_row, data));
                while let Some(Some((first_row, next))) =
                    collecting.arrived.get(collecting.contiguous_pages)
                {
                    collecting.contiguous_end_row = first_row + next.header.num_values as u32;
                    collecting.contiguous_pages += 1;
                }
            }
            DecompressedPageType::SkippedData { .. } => {
                return Err(crate::op_err(Error::Unsupported(
                    "a whole-row-group scan was handed a skipped page".into(),
                )));
            }
        }
        if !open.is_complete() {
            return Ok(());
        }
        let complete = self
            .open
            .remove(&request_id)
            .expect("the row group was just looked up");
        complete.metadata.mark_closed();
        let columns = complete.metadata.projected_leaves();
        let chunks = complete
            .chunks
            .into_iter()
            .map(|mut collecting| {
                collecting.chunk.pages = collecting
                    .arrived
                    .into_iter()
                    .map(|page| page.expect("a complete chunk has every page").1)
                    .collect();
                collecting.chunk
            })
            .collect();
        output.send(RowGroupPages(Box::new(RowGroupContents {
            metadata: complete.metadata,
            columns,
            chunks,
        })))?;
        Ok(())
    }

    fn finish(&mut self, _output: &mut dyn Sender<RowGroupPages>) -> dispatch::UnaryResult<bool> {
        Ok(self.open.is_empty())
    }
}

/// Why a scan's consumers cannot read the table, set by the first of them to
/// find out. Once set, no more row groups are handed out or consumed.
type Refusal = Arc<OnceLock<String>>;

/// Hands a table's row groups out, each to whichever worker asks next, so
/// that no thread walks the table before the workers start. The row groups
/// handed out one after the other lie far apart in the table: the workers
/// ask at the same time, and the page cache keeps one lock a file, which the
/// workers would all wait for if they were handed the row groups of the same
/// few files.
#[derive(Clone)]
struct RowGroupClaims {
    table: Arc<ParquetTable>,
    /// The row groups to hand out, by their position in the table; every
    /// row group when `None`.
    selected: Option<Arc<[usize]>>,
    projection: Arc<Projection>,
    /// How many row groups were handed out; more than there are once all
    /// are.
    next: Arc<AtomicUsize>,
    /// How far apart two row groups handed out one after the other lie: a
    /// number with no divisor in common with the count of row groups, so
    /// that steps of it reach every row group once.
    stride: usize,
    refusal: Refusal,
}

impl RowGroupClaims {
    /// Claims of the row groups at the positions `selected` of `table`, or
    /// of all of them when `None`.
    fn new(
        table: &Arc<ParquetTable>,
        selected: Option<Arc<[usize]>>,
        projection: Arc<Projection>,
        refusal: Refusal,
    ) -> Self {
        let row_group_count = match &selected {
            Some(selected) => selected.len(),
            None => table.row_groups().len(),
        };
        Self {
            table: Arc::clone(table),
            selected,
            projection,
            next: Arc::new(AtomicUsize::new(0)),
            stride: Self::choose_stride(row_group_count),
            refusal,
        }
    }

    /// A stride for `count` row groups: near the golden section of the
    /// count, which keeps any run of steps spread over all of them.
    fn choose_stride(count: usize) -> usize {
        let mut stride = (count as f64 * 0.618) as usize + 1;
        loop {
            let (mut larger, mut smaller) = (count.max(1), stride);
            while smaller != 0 {
                (larger, smaller) = (smaller, larger % smaller);
            }
            if larger == 1 {
                return stride;
            }
            stride += 1;
        }
    }

    fn count_row_groups(&self) -> usize {
        match &self.selected {
            Some(selected) => selected.len(),
            None => self.table.row_groups().len(),
        }
    }
}

impl RootChannelFactory<QueryRowGroupMetadata> for RowGroupClaims {
    type Receiver = Self;

    fn build(self, _context: &OperatorBuildContext) -> Self {
        self
    }
}

impl Receiver<QueryRowGroupMetadata> for RowGroupClaims {
    fn is_empty(&self) -> bool {
        self.next.load(Ordering::Relaxed) >= self.count_row_groups() || self.refusal.get().is_some()
    }

    fn try_recv(&self) -> Option<QueryRowGroupMetadata> {
        if self.is_empty() {
            return None;
        }
        let claimed = self.next.fetch_add(1, Ordering::Relaxed);
        let count = self.count_row_groups();
        (claimed < count).then(|| {
            let place = (claimed as u128 * self.stride as u128 % count as u128) as usize;
            let index = match &self.selected {
                Some(selected) => selected[place],
                None => place,
            };
            // Every page of the row group holds the projection for a while,
            // on whichever worker has the page. One projection for all the
            // row groups would have all the workers count their holds in
            // one place, each waiting for the others; a row group's own is
            // counted by the few workers that have its pages.
            QueryRowGroupMetadata::new(
                &self.table,
                index,
                RowSelection::All,
                Arc::new(Projection::clone(&self.projection)),
            )
        })
    }

    fn steal(&self) -> Option<QueryRowGroupMetadata> {
        self.try_recv()
    }
}

/// What one worker does with the row groups it takes. The scan returns every
/// worker's consumer once the table is read.
pub trait RowGroupConsumer: Send + 'static {
    /// Fails with [`Error::Unsupported`] for a row group that is not laid
    /// out the way the consumer reads it, which ends the scan with that
    /// error.
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error>;

    /// [`Self::consume`] for a consumer that keeps the row groups it takes,
    /// to read several of them together. It lets go of them by the end of
    /// [`Self::finish`].
    fn consume_owned(&mut self, row_group: RowGroupPages) -> Result<(), Error> {
        self.consume(&row_group)
    }

    /// Called on the worker once it has no more row groups to take, before
    /// the scan returns the consumer.
    fn finish(&mut self) {}
}

struct ConsumerFactory<C> {
    consumer: C,
    refusal: Refusal,
}

struct ConsumerUnary<C> {
    consumer: Option<C>,
    refusal: Refusal,
}

impl<C: RowGroupConsumer> UnaryFactory<RowGroupPages, C> for ConsumerFactory<C> {
    type Unary = ConsumerUnary<C>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(ConsumerUnary {
            consumer: Some(self.consumer),
            refusal: self.refusal,
        })
    }
}

impl<C: RowGroupConsumer> Unary<RowGroupPages, C> for ConsumerUnary<C> {
    fn consume(
        &mut self,
        row_group: RowGroupPages,
        _output: &mut dyn Sender<C>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        if self.refusal.get().is_some() {
            return Ok(());
        }
        let consumer = self
            .consumer
            .as_mut()
            .expect("a consumer is handed back only at the finish");
        match consumer.consume_owned(row_group) {
            Err(Error::Unsupported(reason)) => {
                // Another worker may have refused first; either reason does.
                let _ = self.refusal.set(reason);
                Ok(())
            }
            result => result.map_err(crate::op_err),
        }
    }

    fn finish(&mut self, output: &mut dyn Sender<C>) -> dispatch::UnaryResult<bool> {
        if let Some(mut consumer) = self.consumer.take() {
            consumer.finish();
            output.send(consumer)?;
        }
        Ok(true)
    }
}

/// The row groups a scan could not read from the page cache alone, by their
/// positions in the table.
type Uncached = Arc<Mutex<Vec<usize>>>;

struct CachedConsumerFactory<C> {
    consumer: C,
    refusal: Refusal,
    uncached: Uncached,
}

/// Takes row groups, reads each from the page cache and consumes it, all on
/// one worker.
struct CachedConsumerUnary<C> {
    consumer: Option<C>,
    refusal: Refusal,
    uncached: Uncached,
}

impl<C: RowGroupConsumer> UnaryFactory<QueryRowGroupMetadata, C> for CachedConsumerFactory<C> {
    type Unary = CachedConsumerUnary<C>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(CachedConsumerUnary {
            consumer: Some(self.consumer),
            refusal: self.refusal,
            uncached: self.uncached,
        })
    }
}

impl<C: RowGroupConsumer> Unary<QueryRowGroupMetadata, C> for CachedConsumerUnary<C> {
    fn consume(
        &mut self,
        metadata: QueryRowGroupMetadata,
        _output: &mut dyn Sender<C>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        if self.refusal.get().is_some() {
            return Ok(());
        }
        let index = metadata.index();
        let Some(row_group) = RowGroupPages::read_cached(metadata) else {
            self.uncached
                .lock()
                .expect("no holder of the lock panics")
                .push(index);
            return Ok(());
        };
        let consumer = self
            .consumer
            .as_mut()
            .expect("a consumer is handed back only at the finish");
        match consumer.consume_owned(row_group) {
            Err(Error::Unsupported(reason)) => {
                // Another worker may have refused first; either reason does.
                let _ = self.refusal.set(reason);
                Ok(())
            }
            result => result.map_err(crate::op_err),
        }
    }

    fn finish(&mut self, output: &mut dyn Sender<C>) -> dispatch::UnaryResult<bool> {
        if let Some(mut consumer) = self.consumer.take() {
            // Every worker is done with its last row group by now, so the
            // list of those left over is whole. With any left over, the
            // consumer has more to take and is finished after them.
            let is_all_read = self
                .uncached
                .lock()
                .expect("no holder of the lock panics")
                .is_empty();
            if is_all_read {
                consumer.finish();
            }
            output.send(consumer)?;
        }
        Ok(true)
    }
}

/// What one worker does with the numbers it takes of a count that is handed
/// out to all the workers.
pub trait IndexConsumer: Send + 'static {
    /// Fails with [`Error::Unsupported`] to end the work with that error.
    fn consume(&mut self, index: usize) -> Result<(), Error>;
}

/// Hands the numbers below `count` out, each to whichever worker asks next.
#[derive(Clone)]
struct IndexClaims {
    count: usize,
    /// How many numbers were handed out; more than `count` once all are.
    next: Arc<AtomicUsize>,
    refusal: Refusal,
}

impl RootChannelFactory<usize> for IndexClaims {
    type Receiver = Self;

    fn build(self, _context: &OperatorBuildContext) -> Self {
        self
    }
}

impl Receiver<usize> for IndexClaims {
    fn is_empty(&self) -> bool {
        self.next.load(Ordering::Relaxed) >= self.count || self.refusal.get().is_some()
    }

    fn try_recv(&self) -> Option<usize> {
        if self.is_empty() {
            return None;
        }
        let claimed = self.next.fetch_add(1, Ordering::Relaxed);
        (claimed < self.count).then_some(claimed)
    }

    fn steal(&self) -> Option<usize> {
        self.try_recv()
    }
}

struct IndexConsumerFactory<C> {
    consumer: C,
    refusal: Refusal,
}

struct IndexConsumerUnary<C> {
    consumer: Option<C>,
    refusal: Refusal,
}

impl<C: IndexConsumer> UnaryFactory<usize, C> for IndexConsumerFactory<C> {
    type Unary = IndexConsumerUnary<C>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(IndexConsumerUnary {
            consumer: Some(self.consumer),
            refusal: self.refusal,
        })
    }
}

impl<C: IndexConsumer> Unary<usize, C> for IndexConsumerUnary<C> {
    fn consume(
        &mut self,
        index: usize,
        _output: &mut dyn Sender<C>,
        _io: &mut dispatch::OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        if self.refusal.get().is_some() {
            return Ok(());
        }
        let consumer = self
            .consumer
            .as_mut()
            .expect("a consumer is handed back only at the finish");
        match consumer.consume(index) {
            Err(Error::Unsupported(reason)) => {
                // Another worker may have refused first; either reason does.
                let _ = self.refusal.set(reason);
                Ok(())
            }
            result => result.map_err(crate::op_err),
        }
    }

    fn finish(&mut self, output: &mut dyn Sender<C>) -> dispatch::UnaryResult<bool> {
        if let Some(consumer) = self.consumer.take() {
            output.send(consumer)?;
        }
        Ok(true)
    }
}

/// Hands every number below `count` to the consumer of whichever worker
/// takes it: work on memory, split in `count` parts, done by all the
/// workers. `create_consumer` is called once per worker; the consumers come
/// back in no particular order. Fails with the first [`Error::Unsupported`]
/// a consumer fails with.
pub fn consume_indices<C: IndexConsumer>(
    dispatcher: &DataFlowDispatcher,
    count: usize,
    create_consumer: impl Fn() -> C,
) -> Result<Vec<C>, Error> {
    let workers = dispatcher.worker_count();
    let claims = IndexClaims {
        count,
        next: Arc::new(AtomicUsize::new(0)),
        refusal: Refusal::default(),
    };
    let siblings = Arc::new(AtomicUsize::new(workers));
    let operators: Vec<_> = (0..workers)
        .map(|_| {
            RootUnaryOperatorFactory::new(
                IndexConsumerFactory {
                    consumer: create_consumer(),
                    refusal: Arc::clone(&claims.refusal),
                },
                claims.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            )
        })
        .collect();
    let consumers = OperatorSpec::new(dispatcher.clone(), operators).collect()?;
    match claims.refusal.get() {
        Some(reason) => Err(Error::Unsupported(reason.clone())),
        None => Ok(consumers),
    }
}

/// Reads `columns` of every row group of `table`, handing each row group to
/// the consumer of whichever worker takes it. `create_consumer` is called
/// once per worker; the consumers come back in no particular order. Fails
/// with the first [`Error::Unsupported`] a consumer fails with.
pub fn scan_row_groups<C: RowGroupConsumer>(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: &[usize],
    create_consumer: impl Fn() -> C,
) -> Result<Vec<C>, Error> {
    scan_some_row_groups(dispatcher, table, None, columns, create_consumer)
}

/// [`scan_row_groups`] over the row groups at the positions `selected` of
/// `table` only, or over all of them when `None`.
pub fn scan_some_row_groups<C: RowGroupConsumer>(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    selected: Option<Vec<usize>>,
    columns: &[usize],
    create_consumer: impl Fn() -> C,
) -> Result<Vec<C>, Error> {
    let workers = dispatcher.worker_count();
    let cached_claims = RowGroupClaims::new(
        table,
        selected.map(Arc::from),
        Arc::new(Projection::columns(columns.iter().copied())),
        Refusal::default(),
    );
    let uncached = Uncached::default();
    let siblings = Arc::new(AtomicUsize::new(workers));
    let readers: Vec<_> = (0..workers)
        .map(|_| {
            RootUnaryOperatorFactory::new(
                CachedConsumerFactory {
                    consumer: create_consumer(),
                    refusal: Arc::clone(&cached_claims.refusal),
                    uncached: Arc::clone(&uncached),
                },
                cached_claims.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            )
        })
        .collect();
    let consumers: Vec<C> = OperatorSpec::new(dispatcher.clone(), readers).collect()?;
    if let Some(reason) = cached_claims.refusal.get() {
        return Err(Error::Unsupported(reason.clone()));
    }
    let uncached = std::mem::take(&mut *uncached.lock().expect("no holder of the lock panics"));
    if uncached.is_empty() {
        return Ok(consumers);
    }

    let topology = dispatcher.topology();
    let claims = RowGroupClaims::new(
        table,
        Some(Arc::from(uncached)),
        Arc::clone(&cached_claims.projection),
        Arc::clone(&cached_claims.refusal),
    );
    let mut consumers = consumers.into_iter();
    let siblings = Arc::new(AtomicUsize::new(workers));
    let read_medium = table.get_read_medium();
    // Every row group is claimed as one whose pages are cached; a fetcher
    // that finds otherwise moves it to the queue of uncached row groups.
    let fetchers: Vec<_> = shared_work_queue::<QueryRowGroupMetadata>(workers)
        .into_iter()
        .map(|uncached_row_groups_channel| {
            RootUnaryOperatorFactory::new(
                RowGroupFetcherFactory::new(read_medium, true, (), uncached_row_groups_channel),
                claims.clone(),
                siblings.clone(),
                dispatcher.plan_node_id(),
            )
        })
        .collect();
    let consumers = OperatorSpec::new(dispatcher.clone(), fetchers)
        .chain(
            stealable(topology).into_iter().collect(),
            IndexerFactory::create_for_workers(workers),
        )
        .chain(
            stealable(topology).into_iter().collect(),
            (0..workers)
                .map(|_| DecompressorFactory {
                    use_page_cache: true,
                })
                .collect(),
        )
        .chain(
            return_to_worker_mpsc::<DecompressedPage>(workers)
                .into_iter()
                .collect(),
            (0..workers).map(|_| RowGroupCollectorFactory).collect(),
        )
        .chain(
            stealable_fifo::<RowGroupPages>(topology)
                .into_iter()
                .collect(),
            (0..workers)
                .map(|_| ConsumerFactory {
                    consumer: consumers
                        .next()
                        .expect("every worker handed its consumer back"),
                    refusal: Arc::clone(&claims.refusal),
                })
                .collect(),
        )
        .collect()?;
    match claims.refusal.get() {
        Some(reason) => Err(Error::Unsupported(reason.clone())),
        None => Ok(consumers),
    }
}
