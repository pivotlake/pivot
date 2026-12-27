//! Scans that read the columns of the query's conditions first, and the others
//! only for the rows that pass.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, Scalar, StringArray};
use bytes::Bytes;
use dispatch::io::FileRange;
use dispatch::{DataFlowDispatcher, Dispatch, Projection, RecordBatchOperatorSpec};
use object_storage::{DataFile, FileSlice};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::WriterProperties;
use parquet_engine::{
    CheckedRoaringBitmap, DataFileDeletes, DeletedPositionsBlob, ParquetTable, ScanCondition,
    table_input_with_conditions,
};
use planner::expression::{Compare, CompareType, Expression, MaybeError, Ref};
use planner::types::Type;
use roaring::RoaringTreemap;
use tempfile::TempDir;

const ROWS_PER_GROUP: i64 = 1000;
const ROWS_PER_PAGE: usize = 100;

/// The columns of the file, which [`scan`] emits in this order.
const ID: usize = 0;
const KIND: usize = 1;
const PAYLOAD: usize = 2;

fn test_dispatcher() -> &'static DataFlowDispatcher {
    static DISPATCH: OnceLock<Dispatch> = OnceLock::new();
    DISPATCH
        .get_or_init(|| Dispatch::spin_up(4, 32, None))
        .dispatcher()
}

/// Writes a file of `row_groups` row groups. Ids count up from zero, a kind is
/// the last digit of its id, and a payload is wide.
fn write_events(row_groups: i64) -> TempDir {
    let dir = TempDir::new().unwrap();
    let ids = 0..row_groups * ROWS_PER_GROUP;
    let columns: [(&str, ArrayRef); 3] = [
        ("id", Arc::new(Int64Array::from_iter_values(ids.clone()))),
        (
            "kind",
            Arc::new(Int64Array::from_iter_values(ids.clone().map(|id| id % 10))),
        ),
        (
            "payload",
            Arc::new(StringArray::from_iter_values(
                ids.map(|id| format!("{id:0100}")),
            )),
        ),
    ];
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP as usize))
        .set_data_page_row_count_limit(ROWS_PER_PAGE)
        .set_write_batch_size(ROWS_PER_PAGE)
        .build();
    let file = File::create(dir.path().join("events.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    dir
}

/// Overwrites every payload page that does not hold the row `kept_id`.
fn corrupt_payload_pages_without(dir: &TempDir, kept_id: i64) {
    let path = dir.path().join("events.parquet");
    let options = ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required);
    let metadata = ArrowReaderMetadata::load(&File::open(&path).unwrap(), options).unwrap();
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    let mut page_first_id = 0;
    for columns in metadata.metadata().offset_index().unwrap() {
        for page in columns[PAYLOAD].page_locations() {
            let page_ids = page_first_id..page_first_id + ROWS_PER_PAGE as i64;
            if !page_ids.contains(&kept_id) {
                let garbage = vec![0xFF; page.compressed_page_size as usize];
                file.write_all_at(&garbage, page.offset as u64).unwrap();
            }
            page_first_id = page_ids.end;
        }
    }
}

fn open_table(dir: &TempDir) -> ParquetTable {
    ParquetTable::from_files(test_dispatcher(), &[dir.path().join("events.parquet")], &[]).unwrap()
}

/// Stores `rows` as the rows deleted from the file of `table`, for a scan to
/// read.
fn delete_rows(dir: &TempDir, table: &mut ParquetTable, rows: impl IntoIterator<Item = u64>) {
    let positions: RoaringTreemap = rows.into_iter().collect();
    let mut bytes = Vec::new();
    positions.serialize_into(&mut bytes).unwrap();
    let path = dir.path().join("deleted.bin");
    std::fs::write(&path, &bytes).unwrap();
    let deletes = Arc::new(DataFileDeletes::Blob(DeletedPositionsBlob {
        slice: FileSlice {
            file: DataFile::local(path, bytes.len() as u64),
            range: FileRange::new(0, bytes.len()),
        },
        check: Arc::new(|bytes: &[Bytes], row_count| {
            let len = bytes.iter().map(Bytes::len).sum();
            Ok(CheckedRoaringBitmap::check(bytes, 0..len, row_count)?)
        }),
        deleted_row_count: positions.len(),
    }));
    for row_group in table.row_groups_mut() {
        Arc::get_mut(row_group).unwrap().deletes = Some(deletes.clone());
    }
}

fn compare(column_idx: usize, compare_type: CompareType, value: i64) -> Expression {
    Expression::Compare(Compare {
        left: Box::new(Expression::Ref(Ref {
            column_idx,
            return_type: Type::Int64,
            name: None,
        })),
        right: Box::new(Expression::Constant(Scalar::new(Arc::new(
            Int64Array::from(vec![value]),
        )))),
        compare_type,
        return_type: Type::Boolean,
    })
}

fn scan(table: ParquetTable, conditions: &[Expression]) -> RecordBatchOperatorSpec {
    table_input_with_conditions(
        test_dispatcher(),
        &Arc::new(table),
        Projection::columns([ID, KIND, PAYLOAD]),
        false,
        None,
        None,
        Arc::default(),
        ScanCondition::compile_all(conditions).unwrap(),
    )
}

/// The ids `batches` hold, sorted, once each row's payload is checked against
/// its id.
fn collect_ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut ids = Vec::new();
    for batch in batches {
        let payloads = batch.column(PAYLOAD).as_string_view();
        let batch_ids = batch.column(ID).as_primitive::<Int64Type>().values();
        for (payload, id) in payloads.iter().zip(batch_ids) {
            assert_eq!(payload.unwrap().parse::<i64>().unwrap(), *id);
        }
        ids.extend_from_slice(batch_ids);
    }
    ids.sort_unstable();
    ids
}

#[test]
fn pages_without_a_passing_row_are_never_read() {
    let dir = write_events(4);
    corrupt_payload_pages_without(&dir, 1250);

    let batches = scan(open_table(&dir), &[compare(ID, CompareType::Equal, 1250)])
        .collect()
        .unwrap();

    assert_eq!(collect_ids(&batches), [1250]);
}

#[test]
fn only_rows_passing_every_condition_are_emitted() {
    let dir = write_events(20);
    let conditions = [
        compare(KIND, CompareType::Equal, 3),
        compare(ID, CompareType::GreaterEqual, 11_970),
        compare(ID, CompareType::Less, 12_020),
    ];

    let batches = scan(open_table(&dir), &conditions).collect().unwrap();

    assert_eq!(
        collect_ids(&batches),
        [11_973, 11_983, 11_993, 12_003, 12_013]
    );
}

#[test]
fn a_scan_none_of_whose_rows_pass_finishes_empty() {
    let dir = write_events(20);

    let batches = scan(open_table(&dir), &[compare(ID, CompareType::Less, 0)])
        .collect()
        .unwrap();

    assert_eq!(collect_ids(&batches), [0i64; 0]);
}

/// The last row group has no row left.
#[test]
fn deleted_rows_do_not_pass() {
    let dir = write_events(3);
    let mut table = open_table(&dir);
    delete_rows(&dir, &mut table, [1997].into_iter().chain(2000..3000));

    let batches = scan(table, &[compare(ID, CompareType::Greater, 1994)])
        .collect()
        .unwrap();

    assert_eq!(collect_ids(&batches), [1995, 1996, 1998, 1999]);
}

#[test]
fn a_condition_every_row_passes_keeps_the_live_rows_of_a_file_with_deletes() {
    let dir = write_events(3);
    let mut table = open_table(&dir);
    delete_rows(&dir, &mut table, 0..5);

    let batches = scan(table, &[compare(ID, CompareType::GreaterEqual, 0)])
        .collect()
        .unwrap();

    assert_eq!(collect_ids(&batches), Vec::from_iter(5..3000));
}

#[test]
fn a_limit_abandons_the_row_groups_still_being_filtered() {
    let dir = write_events(20);

    let batches = scan(open_table(&dir), &[compare(KIND, CompareType::Equal, 3)])
        .limit(10, 0)
        .collect()
        .unwrap();

    assert_eq!(collect_ids(&batches).len(), 10);
}

#[test]
fn a_condition_sees_only_the_rows_that_passed_those_before_it() {
    let dir = write_events(4);
    let message: ArrayRef = Arc::new(StringArray::from(vec!["the kind is zero"]));
    let fails_on_kind_zero = Expression::MaybeError(MaybeError {
        check: Box::new(compare(KIND, CompareType::Equal, 0)),
        message: Box::new(Expression::Constant(Scalar::new(message))),
        value: Box::new(compare(KIND, CompareType::Less, 3)),
    });
    let conditions = [
        compare(ID, CompareType::Less, 20),
        compare(KIND, CompareType::NotEqual, 0),
        fails_on_kind_zero,
    ];

    let batches = scan(open_table(&dir), &conditions).collect().unwrap();

    assert_eq!(collect_ids(&batches), [1, 2, 11, 12]);
}

/// The scan may stop testing such conditions, and leave them to the query.
#[test]
fn conditions_most_rows_pass_lose_and_repeat_no_row() {
    let dir = write_events(40);
    let conditions = [
        compare(KIND, CompareType::NotEqual, 3),
        compare(ID, CompareType::GreaterEqual, 100),
    ];

    let batches = scan(open_table(&dir), &conditions).collect().unwrap();

    let passes = |id: &i64| id % 10 != 3 && *id >= 100;
    let mut ids = collect_ids(&batches);
    ids.retain(passes);
    assert_eq!(ids, (0..40_000).filter(passes).collect::<Vec<_>>());
}
