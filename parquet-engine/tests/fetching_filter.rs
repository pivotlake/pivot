//! End-to-end tests for the planner-side lock-free `FetchingFilter` fused with
//! staged Parquet scans (`BoundTable::compile_staged_scan`).

use std::fs::File;
use std::sync::{Arc, OnceLock};

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dispatch::{DataFlowDispatcher, Dispatch};
use object_storage::AmbientExternalStoreFactory;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use planner::catalog::{
    BoundTable, CatalogTransaction, Result as CatalogResult, TableReference, TableRevision,
};
use planner::{DEFAULT_DATASTORE_NAME, Planner};
use tempfile::TempDir;

#[derive(Debug)]
struct ExternalParquetTx;

impl CatalogTransaction for ExternalParquetTx {
    fn does_schema_exist(&self, _datastore: &str, _schema: &str) -> CatalogResult<bool> {
        Ok(false)
    }

    fn bind_table(&self, _reference: &TableReference) -> CatalogResult<Option<Box<dyn BoundTable>>> {
        Ok(None)
    }

    fn table_revision(&self, _reference: &TableReference) -> CatalogResult<Option<TableRevision>> {
        Ok(None)
    }

    fn bind_read_parquet(&self, location: &str) -> CatalogResult<Box<dyn BoundTable>> {
        parquet_engine::bind_read_parquet(test_dispatcher(), &AmbientExternalStoreFactory, location)
    }
}

fn test_dispatcher() -> &'static DataFlowDispatcher {
    static DISPATCH: OnceLock<Dispatch> = OnceLock::new();
    DISPATCH
        .get_or_init(|| Dispatch::spin_up(4, 64, None))
        .dispatcher()
}

fn write_parquet(batches: &[RecordBatch], page_rows: usize) -> (TempDir, String) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.parquet");
    let properties = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(page_rows)
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(&path).unwrap(),
        batches[0].schema(),
        Some(properties),
    )
    .unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    (dir, path.to_string_lossy().into_owned())
}

fn run_sql(sql: &str) -> Vec<RecordBatch> {
    let mut planner = Planner::from_datastore_names(
        vec![DEFAULT_DATASTORE_NAME.to_string()],
        DEFAULT_DATASTORE_NAME.to_string(),
    )
    .unwrap();
    let tx: Arc<dyn CatalogTransaction> = Arc::new(ExternalParquetTx);
    let plan = planner.plan(sql, tx.clone()).unwrap();
    plan.compile(test_dispatcher(), &*tx)
        .unwrap()
        .collect()
        .unwrap()
}

fn collect_i32_col(batches: &[RecordBatch], col: usize) -> Vec<i32> {
    let mut out = Vec::new();
    for batch in batches {
        let arr = batch
            .column(col)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        out.extend(arr.values().iter().copied());
    }
    out.sort_unstable();
    out
}

#[test]
fn selective_filter_reads_only_matching_rows_across_pages() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("tag", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let n = 1000i32;
    let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..n));
    let tags: ArrayRef = Arc::new(Int32Array::from_iter_values((0..n).map(|i| i % 200)));
    let payloads: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..n).map(|i| format!("payload-value-{i:06}")),
    ));
    let batch = RecordBatch::try_new(schema, vec![ids, tags, payloads]).unwrap();
    let (_dir, path) = write_parquet(&[batch], 50);

    let batches = run_sql(&format!(
        "SELECT id, tag, payload FROM read_parquet('{path}') WHERE tag = 42"
    ));

    let got = collect_i32_col(&batches, 0);
    assert_eq!(got, vec![42, 242, 442, 642, 842]);
}

#[test]
fn multi_condition_preserves_evaluation_order() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
        Field::new("payload", DataType::Int32, false),
    ]));
    let a: ArrayRef = Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60]));
    let b: ArrayRef = Arc::new(Int32Array::from(vec![0, 5, 0, 10, 25, 0]));
    let payload: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6]));
    let batch = RecordBatch::try_new(schema, vec![a, b, payload]).unwrap();
    let (_dir, path) = write_parquet(&[batch], 2);

    // `b <> 0` must run before `a / b > 3` so division by zero never triggers.
    let batches = run_sql(&format!(
        "SELECT a, b, payload FROM read_parquet('{path}') WHERE b <> 0 AND a / b > 3"
    ));

    let got = collect_i32_col(&batches, 2);
    assert_eq!(got, vec![2, 4]);
}

#[test]
fn adaptive_bailout_across_many_row_groups_keeps_exact_results() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("loose", DataType::Int32, false),
        Field::new("tight", DataType::Int32, false),
        Field::new("payload", DataType::Int32, false),
    ]));
    // 14 row groups (> 8 sampling window):
    // - `loose > 0` passes 90% of rows (bails out after 8 row groups)
    // - `tight = 7` passes 1% of rows (stays selective)
    let mut batches = Vec::new();
    let mut expected_both = Vec::new();
    let mut expected_loose_only = Vec::new();
    for rg in 0..14i32 {
        let mut ids = Vec::with_capacity(100);
        let mut loose = Vec::with_capacity(100);
        let mut tight = Vec::with_capacity(100);
        let mut payload = Vec::with_capacity(100);
        for row in 0..100i32 {
            let id = rg * 100 + row;
            let l = if row < 10 { 0 } else { 1 };
            let t = row;
            ids.push(id);
            loose.push(l);
            tight.push(t);
            payload.push(id * 10);
            if l > 0 {
                expected_loose_only.push(id);
                if t == 7 {
                    expected_both.push(id);
                }
            }
        }
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)) as ArrayRef,
                    Arc::new(Int32Array::from(loose)) as ArrayRef,
                    Arc::new(Int32Array::from(tight)) as ArrayRef,
                    Arc::new(Int32Array::from(payload)) as ArrayRef,
                ],
            )
            .unwrap(),
        );
    }
    let (_dir, path) = write_parquet(&batches, 25);

    // Case 1: c0 bails out (>20%), c1 stays selective (<20%).
    let res = run_sql(&format!(
        "SELECT id, loose, tight, payload FROM read_parquet('{path}') WHERE loose > 0 AND tight = 7"
    ));
    assert_eq!(collect_i32_col(&res, 0), expected_both);

    // Case 2: only condition bails out (>20%) -> final stage evaluates it once.
    let res = run_sql(&format!(
        "SELECT id, loose, payload FROM read_parquet('{path}') WHERE loose > 0"
    ));
    assert_eq!(collect_i32_col(&res, 0), expected_loose_only);
}

#[test]
fn zero_surviving_rows_finishes_cleanly() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("payload", DataType::Int32, false),
    ]));
    let batches: Vec<RecordBatch> = (0..4)
        .map(|_| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
                    Arc::new(Int32Array::from(vec![10, 20, 30, 40])) as ArrayRef,
                ],
            )
            .unwrap()
        })
        .collect();
    let (_dir, path) = write_parquet(&batches, 2);

    let res = run_sql(&format!(
        "SELECT a, payload FROM read_parquet('{path}') WHERE a = 999"
    ));
    assert!(collect_i32_col(&res, 0).is_empty());
}

#[test]
fn large_row_groups_across_multiple_workers_and_decode_ranges() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]));
    // 40,000 rows per row group (> 16,384 decode range size) across 3 row groups
    // exercises multi-worker concurrent batch arrival into the lock-free SegQueue.
    let mut batches = Vec::new();
    let mut expected = Vec::new();
    for rg in 0..3i32 {
        let base = rg * 40_000;
        let ks: Vec<i32> = (0..40_000).map(|i| base + i).collect();
        let vs: Vec<i32> = ks.iter().map(|&k| k * 2).collect();
        for &k in &ks {
            if k % 500 == 17 {
                expected.push(k * 2);
            }
        }
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ks)) as ArrayRef,
                    Arc::new(Int32Array::from(vs)) as ArrayRef,
                ],
            )
            .unwrap(),
        );
    }
    let (_dir, path) = write_parquet(&batches, 1000);

    let res = run_sql(&format!(
        "SELECT k, v FROM read_parquet('{path}') WHERE k % 500 = 17"
    ));
    assert_eq!(collect_i32_col(&res, 1), expected);
}
