//! Decodes pages with an operator that reads their bytes itself. The proof of it is about what
//! `page_encoding` says that the bytes mean, so these compare the rows with those of pivot's scan.

mod common;

use arrow_array::{
    ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt32Array,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::take::take_record_batch;
use common::{sort_rows, write_table_with};
use dispatch::{
    DataFlowError, Dispatch, Projection, UnaryError, copy_out, return_to_worker_mpsc,
    stealable_fifo,
};
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::WriterPropertiesBuilder;
use parquet_engine::{
    DecodeRange, DecompressedPage, PageBytes, ParquetTable, QueryRowGroupMetadata,
    RangeCutterFactory, RowSelection, StoredPage, WorkerAllocator, table_input,
};
use planner::types::Type;
use sql_semantics::examples::read_pages::ReadPagesFactory;
use sql_semantics::examples::read_pages::ranges::read_range;
use sql_semantics::examples::read_pages::table::read_table;
use sql_semantics::pipeline::chain::BoxedChain;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::scan::request_injector::RequestInjector;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;
use vstd::prelude::Ghost;

const ROW_COUNT: usize = 50_000;

/// A column of each type that is stored one value at a time, with its type. They have up to
/// `value_count` different values. Without `has_nulls`, no value can be missing.
fn create_columns(value_count: usize, has_nulls: bool) -> (RecordBatch, Vec<Type>) {
    // Has rows where every third value is missing, and longer stretches with all or none.
    let is_missing = |row: usize| match row / 9_000 {
        1 => true,
        2 => false,
        _ => row.is_multiple_of(3),
    };
    let values = || {
        (0..ROW_COUNT).map(|row| {
            let value = (row * 7_919 % value_count) as i64;
            (!has_nulls || !is_missing(row)).then_some(value)
        })
    };
    let from_integers = |data_type: DataType, convert: fn(i64) -> i64| {
        let integers: ArrayRef = Arc::new(Int64Array::from_iter(
            values().map(|value| value.map(convert)),
        ));
        cast(&integers, &data_type).unwrap()
    };
    let days: fn(i64) -> i64 = |value| value - 20_000;
    let days = cast(&from_integers(DataType::Int32, days), &DataType::Date32).unwrap();
    let singles = values().map(|value| value.map(|value| value as f32 * -0.37));
    let doubles = values().map(|value| value.map(|value| (value as f64 - 1.0).ln()));
    let texts = values().map(|value| value.map(|value| "text ".repeat(value as usize % 7)));
    let decimal = |precision, scale| Type::Decimal { precision, scale };
    let microseconds = DataType::Timestamp(TimeUnit::Microsecond, None);
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

    let columns: Vec<(Type, ArrayRef)> = vec![
        (
            Type::Boolean,
            from_integers(DataType::Boolean, |value| value % 2),
        ),
        (
            Type::Int8,
            from_integers(DataType::Int8, |value| value % 256 - 128),
        ),
        (
            Type::Int16,
            from_integers(DataType::Int16, |value| value - 32_768),
        ),
        (
            Type::Int32,
            from_integers(DataType::Int32, |value| (value - 1) * 40_003),
        ),
        (
            Type::Int64,
            from_integers(DataType::Int64, |value| (value - 1) * 100_000_000_003),
        ),
        (
            Type::UInt8,
            from_integers(DataType::UInt8, |value| value % 256),
        ),
        (
            Type::UInt16,
            from_integers(DataType::UInt16, |value| value + 20_000),
        ),
        (
            Type::UInt32,
            from_integers(DataType::UInt32, |value| value * 100_003),
        ),
        (
            Type::UInt64,
            from_integers(DataType::UInt64, |value| value * 200_000_000_003),
        ),
        (Type::Float32, Arc::new(Float32Array::from_iter(singles))),
        (Type::Float64, Arc::new(Float64Array::from_iter(doubles))),
        (Type::Date, days),
        (
            Type::Timestamp,
            from_integers(microseconds, |value| (value - 1) * 1_000_000_007),
        ),
        (
            Type::TimestampTz,
            from_integers(utc, |value| (value - 1) * 1_000_000_007),
        ),
        (
            decimal(7, 2),
            from_integers(DataType::Decimal128(7, 2), |value| value - 1),
        ),
        (
            decimal(15, 4),
            from_integers(DataType::Decimal128(15, 4), |value| (value - 1) * 1_000_003),
        ),
        (
            decimal(30, 5),
            from_integers(DataType::Decimal128(30, 5), |value| {
                (value - 1) * 100_000_000_003
            }),
        ),
        (
            Type::Int128,
            from_integers(DataType::Decimal128(38, 0), |value| {
                (value - 1) * 100_000_000_003
            }),
        ),
        (Type::Utf8, Arc::new(StringViewArray::from_iter(texts))),
    ];
    create_batch(columns, has_nulls)
}

/// A batch with these columns, after one that numbers the rows.
fn create_batch(columns: Vec<(Type, ArrayRef)>, has_nulls: bool) -> (RecordBatch, Vec<Type>) {
    let numbers = Int64Array::from_iter_values(0..columns[0].1.len() as i64);
    let numbered = (Type::Int64, Arc::new(numbers) as ArrayRef);
    let (types, arrays): (Vec<_>, Vec<_>) = [vec![numbered], columns].concat().into_iter().unzip();
    let fields = arrays.iter().enumerate().map(|(i, array)| {
        let can_be_null = has_nulls && i > 0;
        Field::new(
            format!("column {i}"),
            array.data_type().clone(),
            can_be_null,
        )
    });
    let schema = Schema::new(Vec::from_iter(fields));
    (
        RecordBatch::try_new(Arc::new(schema), arrays).unwrap(),
        types,
    )
}

/// What a range is decoded with.
#[derive(Clone, Copy)]
enum DecodeWith {
    /// The function that reads the bytes. It fails if it cannot read them.
    ReadRange,
    /// The operator, which gives pivot's decoder the ranges that it cannot read.
    Operator,
}

/// Reads the pages with the rows that `selection` has of each row group.
fn cut_ranges(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    types: &[Type],
    selection: &RowSelection,
) -> BoxedChain<DecodeRange> {
    let dispatcher = dispatch.dispatcher();
    let columns = Arc::new(Projection::columns(0..types.len()));
    let requests = (0..table.row_groups().len()).map(|row_group| {
        QueryRowGroupMetadata::new(table, row_group, selection.clone(), columns.clone())
    });
    let (injector, mut senders) =
        RequestInjector::create(dispatcher, table, requests.collect(), Ghost::assume_new());
    for sender in &mut senders {
        sender.close();
    }
    let cutters = (0..4).map(|_| RangeCutterFactory {
        eq_predicates: Arc::new(Vec::new()),
        outstanding_row_groups: None,
        allocator: Arc::new(WorkerAllocator::new()),
        keep_dictionary_pages: true,
    });
    let ranges = injector.read_pages(dispatcher).chain(
        return_to_worker_mpsc::<DecompressedPage>(4),
        cutters.collect(),
    );
    ranges.boxed()
}

/// Reads the rows that `selection` has of each row group.
fn read_selected_rows(
    dispatch: &Dispatch,
    table: &Arc<ParquetTable>,
    types: &[Type],
    selection: &RowSelection,
    decode_with: DecodeWith,
) -> Result<Vec<RecordBatch>, DataFlowError> {
    let ranges = cut_ranges(dispatch, table, types, selection);
    let types = types.to_vec();
    let batches = match decode_with {
        DecodeWith::ReadRange => ranges
            .map_each(move |range: DecodeRange| {
                let batch = read_range(&mut SlabAllocator::new(false), &range, &types)?;
                range.decoded();
                batch.ok_or_else(|| UnaryError::Operator("a range was not read".into()))
            })
            .boxed(),
        DecodeWith::Operator => {
            let channels = stealable_fifo(ranges.dispatcher().topology());
            let operators = (0..4).map(|_| ReadPagesFactory {
                column_types: types.clone(),
            });
            ranges.chain(channels, operators.collect()).boxed()
        }
    };
    batches.map_each(|batch| copy_out(&batch)).collect()
}

/// Reads the rows with pivot's own scan.
fn scan_table(dispatch: &Dispatch, table: &Arc<ParquetTable>, types: &[Type]) -> RecordBatch {
    let columns = Projection::columns(0..types.len());
    let batches = table_input(dispatch.dispatcher(), table, columns, false).into_spec();
    let batches = batches.map_each(|batch| copy_out(&batch)).collect();
    sort_rows(&batches.unwrap())
}

/// Asserts that `read` has the rows of `expected`, whose columns can have other names.
fn assert_same_columns(read: &[RecordBatch], expected: &RecordBatch) {
    let read = sort_rows(read);
    assert_eq!(read.num_columns(), expected.num_columns());
    for (i, (column, expected)) in read.columns().iter().zip(expected.columns()).enumerate() {
        assert!(
            column == expected,
            "column {i} is {column:?} and not {expected:?}"
        );
    }
}

/// Writes columns of every type, and asserts that reading the bytes gives what pivot's scan does.
fn assert_reads_columns(
    value_count: usize,
    has_nulls: bool,
    change: fn(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
) {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_columns(value_count, has_nulls);
    let (_directory, table) = write_table_with(&dispatch, &rows, change);

    let read = read_selected_rows(
        &dispatch,
        &table,
        &types,
        &RowSelection::All,
        DecodeWith::ReadRange,
    );
    let scanned = scan_table(&dispatch, &table, &types);
    dispatch.exit();

    assert_eq!(scanned.num_rows(), ROW_COUNT);
    assert_same_columns(&read.unwrap(), &scanned);
}

#[test]
fn reads_plain_pages() {
    for has_nulls in [false, true] {
        assert_reads_columns(20_000, has_nulls, |properties| {
            properties.set_dictionary_enabled(false)
        });
    }
}

#[test]
fn reads_dictionary_pages() {
    for value_count in [1, 2, 300, 5_000] {
        for has_nulls in [false, true] {
            assert_reads_columns(value_count, has_nulls, |properties| properties);
        }
    }
}

/// A column goes on with plain pages when its dictionary got too long.
#[test]
fn reads_columns_that_have_both() {
    assert_reads_columns(20_000, true, |properties| {
        properties.set_dictionary_page_size_limit(10_000)
    });
}

/// Two columns, of which the second is not in an encoding that is read here.
fn write_numbers(dispatch: &Dispatch) -> (TempDir, Arc<ParquetTable>, Vec<Type>) {
    let numbers = Int64Array::from_iter_values((0..ROW_COUNT as i64).map(|row| row * row));
    let (rows, types) = create_batch(vec![(Type::Int64, Arc::new(numbers))], false);
    let (directory, table) = write_table_with(dispatch, &rows, |properties| {
        properties
            .set_dictionary_enabled(false)
            .set_column_encoding("column 1".into(), Encoding::DELTA_BINARY_PACKED)
    });
    (directory, table, types)
}

#[test]
fn leaves_other_encodings_to_the_decoder() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (_directory, table, types) = write_numbers(&dispatch);

    let [by_function, by_operator] =
        [DecodeWith::ReadRange, DecodeWith::Operator].map(|decode_with| {
            read_selected_rows(&dispatch, &table, &types, &RowSelection::All, decode_with)
        });
    let scanned = scan_table(&dispatch, &table, &types);
    dispatch.exit();

    assert!(by_function.is_err());
    assert_same_columns(&by_operator.unwrap(), &scanned);
}

#[test]
fn reads_the_selected_rows() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_columns(300, true);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
    let scanned = scan_table(&dispatch, &table, &types);
    let every_seventh = Vec::from_iter((3..ROW_COUNT as u32).step_by(7));

    let range = RowSelection::Range(6_500..30_001);
    let in_range = read_selected_rows(&dispatch, &table, &types, &range, DecodeWith::ReadRange);
    let indices = RowSelection::Indices(every_seventh.clone().into());
    let at_indices = read_selected_rows(&dispatch, &table, &types, &indices, DecodeWith::Operator);
    dispatch.exit();

    let expected = scanned.slice(6_500, 30_001 - 6_500);
    assert_same_columns(&in_range.unwrap(), &expected);
    let expected = take_record_batch(&scanned, &UInt32Array::from(every_seventh)).unwrap();
    assert_same_columns(&at_indices.unwrap(), &expected);
}

/// The columns are not in the order that they have in the table, and one is there twice.
#[test]
fn reads_all_rows_of_a_table() {
    let dispatch = Dispatch::spin_up(4, 512, None);
    let (rows, types) = create_columns(300, true);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| properties);
    let columns = vec![0, 19, 5, 13, 5];
    let read_types = columns.iter().map(|&column: &usize| types[column].clone());

    let batches = read_table(
        dispatch.dispatcher(),
        &table,
        columns.clone(),
        read_types.collect(),
    );
    let read = batches.map_each(|batch| copy_out(&batch)).collect();
    let scanned = scan_table(&dispatch, &table, &types);
    dispatch.exit();

    assert_same_columns(&read.unwrap(), &scanned.project(&columns).unwrap());
}

/// A page is split where a buffer of the ring ends that the file was read into.
#[test]
fn reads_pages_that_are_split_over_buffers() {
    static SPLIT_PAGES: AtomicUsize = AtomicUsize::new(0);
    let dispatch = Dispatch::spin_up(4, 512, None);
    let texts = (0..ROW_COUNT).map(|row| format!("{row} ").repeat(row % 50));
    let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values(texts));
    let (rows, types) = create_batch(vec![(Type::Utf8, texts)], false);
    let (_directory, table) = write_table_with(&dispatch, &rows, |properties| {
        properties
            .set_dictionary_enabled(false)
            .set_compression(Compression::UNCOMPRESSED)
    });

    let read = read_selected_rows(
        &dispatch,
        &table,
        &types,
        &RowSelection::All,
        DecodeWith::ReadRange,
    );
    let scanned = scan_table(&dispatch, &table, &types);
    let ranges = cut_ranges(&dispatch, &table, &types, &RowSelection::All);
    let counted = ranges.map_each(|range| {
        let pages = range.stored_column(1).unwrap().pages();
        let is_split = |page: &&Arc<StoredPage>| {
            matches!(page.bytes(), PageBytes::Plain(buffers) if buffers.len() > 1)
        };
        SPLIT_PAGES.fetch_add(pages.iter().filter(is_split).count(), Ordering::Relaxed);
        Ok(())
    });
    counted.collect().unwrap();
    dispatch.exit();

    assert_same_columns(&read.unwrap(), &scanned);
    assert!(SPLIT_PAGES.load(Ordering::Relaxed) > 0);
}
