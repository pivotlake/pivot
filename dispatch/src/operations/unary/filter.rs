//! Filter operator: keeps rows the filter closure selects.
//!
//! The filter closure receives the input batch and hands back the surviving
//! rows as a mask, writes their positions into a scratch vec, or reports that
//! every row survives ([`RowSelection`]). The closure may evaluate several conditions
//! progressively, shrinking a working copy of the batch after each one so
//! later (often costlier) conditions only see rows the earlier ones kept; the
//! operator's [`SlabAllocator`] is passed in for that, see
//! [`take`].
//! A selection is applied by appending the surviving rows to a
//! [`BatchAccumulator`], which coalesces survivors across input batches and
//! emits full-size batches, so a selective filter's downstream sees a few
//! large batches instead of a runt batch per input. Whether to coalesce at all
//! is the consumer's call, carried as a [`RowDelivery`]: an operator that acts
//! on early rows needs them as soon as they are selected, and for it each
//! input batch's survivors are gathered out of that batch and sent at once.
//!
//! A scan leaves the rows a table format deleted in its batches, each batch
//! ending in a column marking the rows left live (see [`with_live_rows`]),
//! for the filter right after it to drop: the query's own filter where its
//! conditions cannot fail on any row, a filter with no condition otherwise
//! (see [`MarkedRowsSpec`](crate::MarkedRowsSpec)). That filter is built to
//! expect the column (see [`MarkedRowsFilterFactory`]): it takes the column
//! off every batch, selects by its own conditions, and keeps of their
//! survivors those the column marks, so the deleted rows go with the
//! filter's one copy of its survivors. A filter not built so takes every
//! column of its input as the input's own, whatever its name.

use crate::RECORD_BATCH_SIZE;
use crate::api::OperatorBuildContext;
use crate::arrays::accumulator::BatchAccumulator;
use crate::arrays::{collect_set_positions, take};
use crate::memory::SlabAllocator;
use crate::operations::channels::Sender;
use crate::operations::unary;
use crate::operations::unary::{Unary, UnaryFactory};
use crate::operations::{Built, BuiltUnary};
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_buffer::{BooleanBuffer, Buffer};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use std::sync::{Arc, LazyLock};

/// The field of the column a scan appends to mark the rows of a batch left
/// live, when it leaves the rows a table format deleted for the filter above
/// it to drop. The column is known by its place, the last, to a filter built
/// to expect it; its name tells nothing.
static LIVE_ROWS_FIELD: LazyLock<FieldRef> =
    LazyLock::new(|| Arc::new(Field::new("__pivot_live_rows", DataType::Boolean, false)));

/// `schema` with the live-rows column after its own, for every batch a scan
/// marks with [`with_live_rows`] to share.
pub fn schema_with_live_rows(schema: &Schema) -> SchemaRef {
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .cloned()
        .chain([LIVE_ROWS_FIELD.clone()])
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// `batch` with `live`, one bit per row set for the rows left live, as its
/// last column, under `schema` (from [`schema_with_live_rows`]).
pub fn with_live_rows(batch: RecordBatch, live: BooleanBuffer, schema: SchemaRef) -> RecordBatch {
    let (_, mut columns, row_count) = batch.into_parts();
    debug_assert_eq!(live.len(), row_count);
    columns.push(Arc::new(BooleanArray::new(live, None)));
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
    .expect("the schema is the batch's with the live-rows column")
}

/// The row positions a filter mask keeps: true bits, with a null mask entry
/// dropping the row (Arrow's filter semantics).
fn kept_bits(mask: &BooleanArray) -> BooleanBuffer {
    match mask.nulls() {
        None => mask.values().clone(),
        Some(nulls) => mask.values() & nulls.inner(),
    }
}

/// Collect the ascending kept-row positions of `mask` into `out`.
pub fn collect_selected_indices(mask: &BooleanArray, out: &mut Vec<u32>) {
    collect_set_positions(&kept_bits(mask), out);
}

/// The scratch a filter closure writes its selection into. The operator owns
/// one and lends it for every batch, so no selection costs an allocation.
#[derive(Default)]
pub struct SelectionScratch {
    /// The ascending positions of the surviving rows, for
    /// [`RowSelection::Indices`].
    pub positions: Vec<u32>,
    /// The surviving rows as a bitmask, one bit per row of the batch in
    /// `rows.div_ceil(64)` little-endian words, for [`RowSelection::Mask`].
    pub mask_words: Vec<u64>,
}

/// How a filter closure describes the surviving rows of the input batch:
/// every row, the positions it wrote into the scratch, or the mask it wrote
/// there. A closure that evaluated its conditions to a mask hands the mask
/// over as it is: the operator copies the rows it names in runs where they
/// come in runs, which listing their positions would hide (see
/// [`BatchAccumulator::append_batch_by_mask`]). A closure holding a boolean
/// array with nulls, which the mask form has no room for, converts it with
/// [`collect_selected_indices`].
pub enum RowSelection {
    /// Every row survives; the batch is passed through untouched.
    All,
    /// The rows at the scratch's `positions` survive.
    Indices,
    /// The rows whose bit of the scratch's `mask_words` is set survive.
    Mask,
}

/// When a filter hands its surviving rows to the operator below it.
///
/// The choice belongs to that operator, not to the filter: it is about
/// whether anything downstream can act on rows before the input ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowDelivery {
    /// Coalesce survivors across input batches and emit full-size batches, so
    /// the consumer pays its per-batch costs once per full batch rather than
    /// once per runt. For an operator that must see the whole input anyway (a
    /// group-by, a join, a sort), holding rows back costs nothing.
    Coalesced,
    /// Emit each input batch's survivors as soon as they are selected. An
    /// operator that acts on early rows needs them early: a LIMIT cancels its
    /// input once it has enough, and a Top-N publishes the boundary that
    /// prunes row groups from the scan. Rows held back to fill a batch delay
    /// that decision, and under a selective filter the delay is long enough to
    /// read far more of the table than the query needs.
    Immediate,
}

/// Factory that wraps a filter closure. `F` is the per-worker closure created by the
/// builder passed to [`RecordBatchOperatorSpec::filter`](crate::api::RecordBatchOperatorSpec::filter).
pub struct FilterFactory<F>(pub F, pub RowDelivery);

impl<F> UnaryFactory<RecordBatch, RecordBatch> for FilterFactory<F>
where
    F: FnMut(
            &RecordBatch,
            &mut SlabAllocator,
            &mut SelectionScratch,
        ) -> unary::Result<RowSelection>
        + Send
        + 'static,
{
    type Unary = Filter<F>;

    fn build_unary(self, _context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        Built::new(Filter {
            func: self.0,
            delivery: self.1,
            allocator: SlabAllocator::new(false),
            accumulator: None,
            scratch: SelectionScratch::default(),
            live_rows_column: None,
        })
    }
}

/// A [`FilterFactory`] for a filter every input batch of which ends in the
/// column [`with_live_rows`] adds: the filter takes the column off before its
/// closure sees the batch, and keeps of the rows the closure selects those
/// the column marks live.
pub struct MarkedRowsFilterFactory<F>(pub F, pub RowDelivery);

impl<F> UnaryFactory<RecordBatch, RecordBatch> for MarkedRowsFilterFactory<F>
where
    F: FnMut(
            &RecordBatch,
            &mut SlabAllocator,
            &mut SelectionScratch,
        ) -> unary::Result<RowSelection>
        + Send
        + 'static,
{
    type Unary = Filter<F>;

    fn build_unary(self, context: &OperatorBuildContext) -> BuiltUnary<Self::Unary> {
        let mut built = FilterFactory(self.0, self.1).build_unary(context);
        built.inner.live_rows_column = Some(LiveRowsColumn::default());
        built
    }
}

/// The live-rows column of a filter's input batches, as the filter takes it
/// off: the schema of the last batch and that schema without the column, so
/// no schema is built per batch.
#[derive(Default)]
struct LiveRowsColumn {
    schemas: Option<(SchemaRef, SchemaRef)>,
}

impl LiveRowsColumn {
    /// `batch` without its last column, the live-rows column, and the rows
    /// that column marks live.
    fn take_from(&mut self, batch: RecordBatch) -> (RecordBatch, BooleanBuffer) {
        let schema = batch.schema();
        let without = match &self.schemas {
            Some((with, without)) if Arc::ptr_eq(with, &schema) => without.clone(),
            _ => {
                let own_fields = schema
                    .fields()
                    .len()
                    .checked_sub(1)
                    .expect("the batch ends in the live-rows column");
                let without = Arc::new(Schema::new_with_metadata(
                    schema.fields()[..own_fields].to_vec(),
                    schema.metadata().clone(),
                ));
                self.schemas = Some((schema.clone(), without.clone()));
                without
            }
        };
        let (_, mut columns, row_count) = batch.into_parts();
        let live = columns
            .pop()
            .expect("the batch ends in the live-rows column")
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("the live-rows column is boolean")
            .values()
            .clone();
        let batch = RecordBatch::try_new_with_options(
            without,
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(row_count)),
        )
        .expect("the batch's own columns match its schema");
        (batch, live)
    }
}

pub struct Filter<F>
where
    F: FnMut(
            &RecordBatch,
            &mut SlabAllocator,
            &mut SelectionScratch,
        ) -> unary::Result<RowSelection>
        + Send,
{
    func: F,
    /// Whether surviving rows wait for a full batch or go downstream at once.
    delivery: RowDelivery,
    allocator: SlabAllocator,
    /// Coalesces surviving rows across batches. Created on the first batch
    /// because that is when a schema first exists: dispatch pipelines are
    /// schema-agnostic by design (batches carry their schema; specs carry
    /// none), so the factory has nothing to construct this from.
    accumulator: Option<BatchAccumulator>,
    /// Lent to the closure for the selection of each batch.
    scratch: SelectionScratch,
    /// Set when every input batch ends in a live-rows column (see
    /// [`MarkedRowsFilterFactory`]), which the filter takes off with it.
    live_rows_column: Option<LiveRowsColumn>,
}

impl<F> Filter<F>
where
    F: FnMut(
            &RecordBatch,
            &mut SlabAllocator,
            &mut SelectionScratch,
        ) -> unary::Result<RowSelection>
        + Send,
{
    /// Apply the positions sitting in the scratch to `batch`: send whole
    /// surviving batches directly, gather partial ones out of the batch when
    /// delivery is immediate, and coalesce them through the accumulator
    /// otherwise.
    fn deliver_selected_rows(
        &mut self,
        batch: RecordBatch,
        output: &mut dyn Sender<RecordBatch>,
    ) -> unary::Result<()> {
        let kept = self.scratch.positions.len();
        if kept == 0 {
            return Ok(());
        }
        if kept == batch.num_rows() && batch.num_rows() >= RECORD_BATCH_SIZE / 2 {
            output.send(batch)?;
            return Ok(());
        }
        if batch.num_columns() == 0 {
            let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(kept));
            let selected = RecordBatch::try_new_with_options(batch.schema(), vec![], &options)
                .map_err(unary::Error::from)?;
            output.send(selected)?;
            return Ok(());
        }
        // An immediately delivered batch is consumed as soon as it is sent, so
        // its survivors are gathered straight out of the input: the gather is
        // sized to the selection and a view column keeps sharing the input's
        // data buffers, which are released moments later regardless. The
        // accumulator would decide per batch whether to copy the values, a
        // cost that only pays off for an accumulation that outlives its
        // inputs, and would hand out full-capacity slabs for a batch of a few
        // rows.
        if self.delivery == RowDelivery::Immediate {
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(&mut self.allocator, column, &self.scratch.positions))
                .collect::<Result<Vec<_>, _>>()
                .map_err(unary::Error::from)?;
            let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(kept));
            let selected = RecordBatch::try_new_with_options(batch.schema(), columns, &options)
                .map_err(unary::Error::from)?;
            output.send(selected)?;
            return Ok(());
        }
        self.flush_on_schema_change(&batch, output)?;
        let accumulator = self
            .accumulator
            .get_or_insert_with(|| BatchAccumulator::new(batch.schema(), &mut self.allocator));
        accumulator.append_batch_by_indices_flushing::<unary::Error>(
            &batch,
            &self.scratch.positions,
            &mut self.allocator,
            &mut |full| output.send(full).map_err(Into::into),
        )?;
        Ok(())
    }

    /// Apply the mask sitting in the scratch to `batch`. The words are lent
    /// to a buffer for the delivery and taken back after it, since nothing
    /// downstream keeps the mask.
    fn deliver_masked_rows(
        &mut self,
        batch: RecordBatch,
        output: &mut dyn Sender<RecordBatch>,
    ) -> unary::Result<()> {
        let words = std::mem::take(&mut self.scratch.mask_words);
        let mask = BooleanBuffer::new(Buffer::from_vec(words), 0, batch.num_rows());
        let result = self.apply_mask(batch, &mask, output);
        self.scratch.mask_words = mask
            .into_inner()
            .into_vec()
            .expect("the mask is only read during the delivery");
        result
    }

    /// Apply `mask` to `batch`, as [`deliver_selected_rows`](Self::deliver_selected_rows)
    /// applies a selection: a whole surviving batch goes out as it is, a
    /// gathered-at-once delivery goes by the mask's positions, and a coalesced
    /// one is appended by mask, so rows that come in runs are copied in runs.
    fn apply_mask(
        &mut self,
        batch: RecordBatch,
        mask: &BooleanBuffer,
        output: &mut dyn Sender<RecordBatch>,
    ) -> unary::Result<()> {
        let kept = mask.count_set_bits();
        if kept == 0 {
            return Ok(());
        }
        if kept == batch.num_rows() && batch.num_rows() >= RECORD_BATCH_SIZE / 2 {
            output.send(batch)?;
            return Ok(());
        }
        if batch.num_columns() == 0 || self.delivery == RowDelivery::Immediate {
            collect_set_positions(mask, &mut self.scratch.positions);
            return self.deliver_selected_rows(batch, output);
        }
        self.flush_on_schema_change(&batch, output)?;
        let accumulator = self
            .accumulator
            .get_or_insert_with(|| BatchAccumulator::new(batch.schema(), &mut self.allocator));
        accumulator.append_batch_by_mask_flushing::<unary::Error>(
            &batch,
            mask,
            &mut self.allocator,
            &mut |full| output.send(full).map_err(Into::into),
        )?;
        Ok(())
    }

    /// `selection`, of a batch of `rows` rows, less the rows `live` leaves
    /// out: `selection` as it is where `live` leaves none out.
    fn keep_live_rows(
        &mut self,
        selection: RowSelection,
        live: &BooleanBuffer,
        rows: usize,
    ) -> RowSelection {
        if live.count_set_bits() == rows {
            return selection;
        }
        match selection {
            RowSelection::All => {
                let chunks = live.bit_chunks();
                self.scratch.mask_words.clear();
                self.scratch.mask_words.extend(chunks.iter());
                if chunks.remainder_len() > 0 {
                    self.scratch.mask_words.push(chunks.remainder_bits());
                }
                RowSelection::Mask
            }
            RowSelection::Mask => {
                let chunks = live.bit_chunks();
                let live_words = chunks.iter().chain([chunks.remainder_bits()]);
                for (word, live_word) in self.scratch.mask_words.iter_mut().zip(live_words) {
                    *word &= live_word;
                }
                RowSelection::Mask
            }
            RowSelection::Indices => {
                self.scratch
                    .positions
                    .retain(|&position| live.value(position as usize));
                RowSelection::Indices
            }
        }
    }

    /// The accumulator coalesces into a fixed schema, but consecutive batches
    /// need not share one: a variant column shredded differently file to file
    /// arrives as a different struct type each time. When the schema changes,
    /// flush what is held and drop the accumulator, so unlike batches are
    /// emitted separately rather than concatenated into a type mismatch.
    fn flush_on_schema_change(
        &mut self,
        batch: &RecordBatch,
        output: &mut dyn Sender<RecordBatch>,
    ) -> unary::Result<()> {
        if let Some(accumulator) = &mut self.accumulator
            && accumulator.schema() != &batch.schema()
        {
            if !accumulator.is_empty() {
                output.send(accumulator.take_batch(&mut self.allocator)?)?;
            }
            self.accumulator = None;
        }
        Ok(())
    }
}

impl<F> Unary<RecordBatch, RecordBatch> for Filter<F>
where
    F: FnMut(
            &RecordBatch,
            &mut SlabAllocator,
            &mut SelectionScratch,
        ) -> unary::Result<RowSelection>
        + Send,
{
    fn consume(
        &mut self,
        batch: RecordBatch,
        output: &mut dyn Sender<RecordBatch>,
        _io: &mut crate::io::OperatorIO,
    ) -> unary::Result<()> {
        self.scratch.positions.clear();
        let (batch, live) = match &mut self.live_rows_column {
            Some(live_rows_column) => {
                let (batch, live) = live_rows_column.take_from(batch);
                (batch, Some(live))
            }
            None => (batch, None),
        };
        let selection = (self.func)(&batch, &mut self.allocator, &mut self.scratch)?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let selection = match &live {
            Some(live) => self.keep_live_rows(selection, live, batch.num_rows()),
            None => selection,
        };
        match selection {
            // Pass-through, so flows that depend on prompt delivery (e.g. a
            // downstream LIMIT cancelling upstream) see every batch as soon
            // as it exists.
            RowSelection::All => output.send(batch)?,
            RowSelection::Indices => self.deliver_selected_rows(batch, output)?,
            RowSelection::Mask => self.deliver_masked_rows(batch, output)?,
        }
        Ok(())
    }

    fn finish(&mut self, output: &mut dyn Sender<RecordBatch>) -> unary::Result<bool> {
        if let Some(accumulator) = &mut self.accumulator
            && !accumulator.is_empty()
        {
            output.send(accumulator.take_batch(&mut self.allocator)?)?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::init_test_free_pool;
    use crate::operations::unary::test_utils::run_unary_to_completion;
    use arrow_array::{ArrayRef, BooleanArray, Int32Array};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn filter_operator<F>(func: F) -> Filter<F>
    where
        F: FnMut(
                &RecordBatch,
                &mut SlabAllocator,
                &mut SelectionScratch,
            ) -> unary::Result<RowSelection>
            + Send
            + 'static,
    {
        FilterFactory(func, RowDelivery::Coalesced)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner
    }

    /// A filter built to take a live-rows column off every batch.
    fn marked_rows_filter_operator<F>(func: F) -> Filter<F>
    where
        F: FnMut(
                &RecordBatch,
                &mut SlabAllocator,
                &mut SelectionScratch,
            ) -> unary::Result<RowSelection>
            + Send
            + 'static,
    {
        MarkedRowsFilterFactory(func, RowDelivery::Coalesced)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner
    }

    fn keep_first_row(
        _: &RecordBatch,
        _: &mut SlabAllocator,
        scratch: &mut SelectionScratch,
    ) -> unary::Result<RowSelection> {
        scratch.positions.clear();
        scratch.positions.push(0);
        Ok(RowSelection::Indices)
    }

    /// Write the mask keeping the rows `keep` names of `rows` into the scratch.
    fn select_by_mask(
        scratch: &mut SelectionScratch,
        rows: usize,
        keep: impl Fn(usize) -> bool,
    ) -> unary::Result<RowSelection> {
        scratch.mask_words.clear();
        scratch.mask_words.resize(rows.div_ceil(64), 0);
        for row in (0..rows).filter(|&row| keep(row)) {
            scratch.mask_words[row / 64] |= 1 << (row % 64);
        }
        Ok(RowSelection::Mask)
    }

    fn batch(values: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let col: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
        RecordBatch::try_new(schema, vec![col]).unwrap()
    }

    fn i32_col(batch: &RecordBatch) -> Vec<i32> {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    /// `batch` with the rows `live` names marked live.
    fn with_live(batch: RecordBatch, live: impl Fn(usize) -> bool) -> RecordBatch {
        let marks = BooleanBuffer::collect_bool(batch.num_rows(), live);
        let schema = schema_with_live_rows(&batch.schema());
        with_live_rows(batch, marks, schema)
    }

    #[test]
    fn rows_left_unmarked_live_are_dropped_whichever_way_the_rows_are_selected() {
        init_test_free_pool(4);
        let values: Vec<i32> = (0..100).collect();
        let marked = || vec![with_live(batch(&values), |row| row % 3 != 0)];
        let every_row = marked_rows_filter_operator(
            |_: &RecordBatch, _: &mut SlabAllocator, _: &mut SelectionScratch| {
                Ok(RowSelection::All)
            },
        );
        let even_by_mask = marked_rows_filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                select_by_mask(scratch, b.num_rows(), |row| row % 2 == 0)
            },
        );
        let even_by_index = marked_rows_filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                scratch
                    .positions
                    .extend((0..b.num_rows() as u32).filter(|row| row % 2 == 0));
                Ok(RowSelection::Indices)
            },
        );

        let all = run_unary_to_completion(every_row, marked());
        let by_mask = run_unary_to_completion(even_by_mask, marked());
        let by_index = run_unary_to_completion(even_by_index, marked());

        let live: Vec<i32> = values.iter().copied().filter(|v| v % 3 != 0).collect();
        let even_live: Vec<i32> = live.iter().copied().filter(|v| v % 2 == 0).collect();
        assert_eq!(all.iter().flat_map(i32_col).collect::<Vec<_>>(), live);
        assert_eq!(
            by_mask.iter().flat_map(i32_col).collect::<Vec<_>>(),
            even_live
        );
        assert_eq!(
            by_index.iter().flat_map(i32_col).collect::<Vec<_>>(),
            even_live
        );
        assert!(
            all.iter()
                .chain(&by_mask)
                .chain(&by_index)
                .all(|b| b.num_columns() == 1)
        );
    }

    #[test]
    fn a_filter_not_built_for_a_live_rows_column_keeps_a_last_column_shaped_as_one() {
        init_test_free_pool(4);
        let shaped_as_marked = with_live(batch(&[1, 2, 3]), |row| row != 1);
        let every_row = filter_operator(
            |_: &RecordBatch, _: &mut SlabAllocator, _: &mut SelectionScratch| {
                Ok(RowSelection::All)
            },
        );

        let out = run_unary_to_completion(every_row, vec![shaped_as_marked]);

        assert_eq!(out.iter().flat_map(i32_col).collect::<Vec<_>>(), [1, 2, 3]);
        assert!(out.iter().all(|b| b.num_columns() == 2));
    }

    #[test]
    fn oversized_input_batch_survivors_all_emitted() {
        // An input batch far larger than the accumulator's capacity (join and
        // group-by outputs can exceed one output batch) must flow through in
        // full: the accumulator splits the append itself, flushing as it
        // fills, instead of writing past its slabs.
        init_test_free_pool(16);
        let n = 40_000i32;
        let values: Vec<i32> = (0..n).collect();
        let filter = filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                scratch.positions.clear();
                // Keep all but every 1000th row, so the survivors are a
                // gathered (indices) selection rather than a pass-through.
                scratch
                    .positions
                    .extend((0..b.num_rows() as u32).filter(|i| i % 1000 != 0));
                Ok(RowSelection::Indices)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&values)]);

        let got: Vec<i32> = out.iter().flat_map(i32_col).collect();
        let expected: Vec<i32> = (0..n).filter(|v| v % 1000 != 0).collect();
        assert_eq!(got, expected);
    }

    #[test]
    fn keeps_matching_rows() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let mask = BooleanArray::from_iter(col.values().iter().map(|v| Some(*v > 3)));
                collect_selected_indices(&mask, &mut scratch.positions);
                Ok(RowSelection::Indices)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3, 4, 5])]);

        assert_eq!(out.len(), 1);
        assert_eq!(i32_col(&out[0]), vec![4, 5]);
    }

    #[test]
    fn keeps_the_rows_a_mask_names() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                select_by_mask(scratch, b.num_rows(), |row| col.value(row) != 3)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3, 4, 5]), batch(&[3, 6])]);

        assert_eq!(out.len(), 1);
        assert_eq!(i32_col(&out[0]), vec![1, 2, 4, 5, 6]);
    }

    #[test]
    fn a_mask_naming_no_row_produces_no_output() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                select_by_mask(scratch, b.num_rows(), |_| false)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3])]);

        assert_eq!(out.len(), 0);
    }

    #[test]
    fn immediate_delivery_emits_a_masked_batch_at_once() {
        init_test_free_pool(4);
        let keep_but_the_first =
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                select_by_mask(scratch, b.num_rows(), |row| row != 0)
            };
        let filter = FilterFactory(keep_but_the_first, RowDelivery::Immediate)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner;

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3]), batch(&[4, 5, 6])]);

        assert_eq!(out.len(), 2);
        assert_eq!(i32_col(&out[0]), vec![2, 3]);
        assert_eq!(i32_col(&out[1]), vec![5, 6]);
    }

    #[test]
    fn no_matches_produces_no_output() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |_: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                scratch.positions.clear();
                Ok(RowSelection::Indices)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3])]);

        assert_eq!(out.len(), 0);
    }

    #[test]
    fn all_match() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |_: &RecordBatch, _: &mut SlabAllocator, _: &mut SelectionScratch| {
                Ok(RowSelection::All)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[10, 20, 30])]);

        assert_eq!(out.len(), 1);
        assert_eq!(i32_col(&out[0]), vec![10, 20, 30]);
    }

    /// A one-column batch whose column is a struct of `fields`, all rows zero.
    /// Stands in for a variant column, which is a struct whose shredded shape
    /// (and so arrow type) differs file to file.
    fn struct_batch(fields: Vec<Field>) -> RecordBatch {
        use arrow_array::StructArray;
        use arrow_schema::Fields;
        let arrays: Vec<ArrayRef> = fields
            .iter()
            .map(|_| Arc::new(Int32Array::from(vec![0, 0, 0])) as ArrayRef)
            .collect();
        let fields = Fields::from(fields);
        let column = Arc::new(StructArray::new(fields.clone(), arrays, None)) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Struct(fields),
            false,
        )]));
        RecordBatch::try_new(schema, vec![column]).unwrap()
    }

    #[test]
    fn survivors_of_unlike_schema_are_not_coalesced() {
        // Partially-selected batches of different struct shape must not be
        // coalesced into one accumulation: their columns are of different types
        // and would fail to concatenate. This is what a variant column shredded
        // differently across files produces.
        init_test_free_pool(4);
        let one = struct_batch(vec![Field::new("a", DataType::Int32, true)]);
        let two = struct_batch(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);

        // Keep one row from each, so both take the coalescing (accumulator) path
        // rather than passing through whole.
        let filter = filter_operator(
            |_: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                scratch.positions.clear();
                scratch.positions.push(0);
                Ok(RowSelection::Indices)
            },
        );

        let out = run_unary_to_completion(filter, vec![one, two]);

        assert_eq!(out.len(), 2, "unlike batches come out separately");
        assert_eq!(out[0].num_rows(), 1);
        assert_eq!(out[1].num_rows(), 1);
        assert_ne!(out[0].schema(), out[1].schema());
    }

    #[test]
    fn multiple_batches() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |b: &RecordBatch, _: &mut SlabAllocator, scratch: &mut SelectionScratch| {
                let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let mask = BooleanArray::from_iter(col.values().iter().map(|v| Some(*v % 2 == 0)));
                collect_selected_indices(&mask, &mut scratch.positions);
                Ok(RowSelection::Indices)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3]), batch(&[4, 5, 6])]);

        assert_eq!(out.len(), 1);
        assert_eq!(i32_col(&out[0]), vec![2, 4, 6]);
    }

    /// A downstream LIMIT or Top-N acts on the rows it has been handed, so a
    /// selective filter under one must not sit on them waiting for a full
    /// batch: it emits per input batch.
    #[test]
    fn immediate_delivery_emits_per_input_batch() {
        init_test_free_pool(4);
        let filter = FilterFactory(keep_first_row, RowDelivery::Immediate)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner;

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3]), batch(&[4, 5, 6])]);

        assert_eq!(out.len(), 2);
        assert_eq!(i32_col(&out[0]), vec![1]);
        assert_eq!(i32_col(&out[1]), vec![4]);
    }

    /// An immediately delivered batch is consumed at once, so its strings keep
    /// pointing at the input's data buffers instead of being copied.
    #[test]
    fn immediate_delivery_shares_the_input_buffers() {
        use arrow_array::StringViewArray;
        use arrow_array::cast::AsArray;
        init_test_free_pool(4);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Utf8View,
            false,
        )]));
        let col: ArrayRef = Arc::new(StringViewArray::from(vec![
            "a value longer than twelve bytes";
            20
        ]));
        let input = RecordBatch::try_new(schema, vec![col]).unwrap();
        let source_buffer = input.column(0).as_string_view().data_buffers()[0].as_ptr();
        let filter = FilterFactory(keep_first_row, RowDelivery::Immediate)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner;

        let out = run_unary_to_completion(filter, vec![input]);

        let emitted = out[0].column(0).as_string_view();
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted.data_buffers()[0].as_ptr(), source_buffer);
    }

    /// Immediate delivery never coalesces, so batches of unlike schema come
    /// out one by one without any flush between them.
    #[test]
    fn immediate_delivery_emits_unlike_schemas_separately() {
        init_test_free_pool(4);
        let one = struct_batch(vec![Field::new("a", DataType::Int32, true)]);
        let two = struct_batch(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let filter = FilterFactory(keep_first_row, RowDelivery::Immediate)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner;

        let out = run_unary_to_completion(filter, vec![one, two]);

        assert_eq!(out.len(), 2);
        assert_ne!(out[0].schema(), out[1].schema());
    }

    /// The same filter under a group-by or a join hands over one coalesced
    /// batch instead, since nothing downstream can act before the input ends.
    #[test]
    fn coalesced_delivery_emits_one_batch() {
        init_test_free_pool(4);
        let filter = FilterFactory(keep_first_row, RowDelivery::Coalesced)
            .build_unary(&crate::api::BuildContext::new(0).create_next_operator_context(None))
            .inner;

        let out = run_unary_to_completion(filter, vec![batch(&[1, 2, 3]), batch(&[4, 5, 6])]);

        assert_eq!(out.len(), 1);
        assert_eq!(i32_col(&out[0]), vec![1, 4]);
    }

    /// A filter keeping a row per input batch must not hand downstream a batch
    /// that references every input's data buffers: that would keep each
    /// source's decompressed page alive for as long as the coalesced batch is.
    #[test]
    fn a_selective_filter_emits_no_source_buffer() {
        use arrow_array::StringViewArray;
        use arrow_array::cast::AsArray;
        init_test_free_pool(4);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Utf8View,
            false,
        )]));
        let string_batch = |value: &str| {
            let col: ArrayRef = Arc::new(StringViewArray::from(vec![value; 20]));
            RecordBatch::try_new(schema.clone(), vec![col]).unwrap()
        };
        let inputs = vec![
            string_batch("a value longer than twelve bytes"),
            string_batch("another value longer than twelve"),
        ];
        let source_buffers: Vec<*const u8> = inputs
            .iter()
            .flat_map(|batch| batch.column(0).as_string_view().data_buffers().to_vec())
            .map(|buffer| buffer.as_ptr())
            .collect();
        let filter = filter_operator(keep_first_row);

        let out = run_unary_to_completion(filter, inputs);

        assert_eq!(out.len(), 1);
        let emitted = out[0].column(0).as_string_view();
        assert_eq!(emitted.len(), 2);
        assert!(
            emitted
                .data_buffers()
                .iter()
                .all(|buffer| !source_buffers.contains(&buffer.as_ptr()))
        );
    }

    #[test]
    fn empty_batch() {
        init_test_free_pool(4);
        let filter = filter_operator(
            |_: &RecordBatch, _: &mut SlabAllocator, _: &mut SelectionScratch| {
                Ok(RowSelection::All)
            },
        );

        let out = run_unary_to_completion(filter, vec![batch(&[])]);

        assert_eq!(out.len(), 0);
    }
}
