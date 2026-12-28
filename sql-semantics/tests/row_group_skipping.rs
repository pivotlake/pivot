//! Leaves out row groups while the query runs.

mod common;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use common::{create_rows, write_table};
use dispatch::{
    BoundarySlot, Dispatch, JoinBuildFilter, JoinKind, JoinSpec, KeyBitsetSlot, Projection,
    RecordBatchOperatorSpec, copy_out, values_input,
};
use parquet_engine::{
    ParquetTable, QueryRowGroupMetadata, RowGroupFilter, RowSelection,
    table_input_with_filter_and_eq_predicates,
};
use planner::catalog::DynamicScanPredicate;
use planner::expression::CompareType;
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::column_type::create_field;
use std::sync::Arc;

/// The first column of `create_rows` counts up, so each row group has a range of its own.
fn create_filter(
    table: &ParquetTable,
    min_slot: &Arc<BoundarySlot>,
    max_slot: &Arc<BoundarySlot>,
) -> Option<RowGroupFilter> {
    let compare = |compare_type, slot: &Arc<BoundarySlot>| DynamicScanPredicate {
        column_idx: 0,
        compare_type,
        slot: slot.clone(),
    };
    table.build_row_group_filter(vec![
        compare(CompareType::GreaterEqual, min_slot),
        compare(CompareType::LessEqual, max_slot),
    ])
}

fn list_kept(table: &Arc<ParquetTable>, filter: &RowGroupFilter) -> Vec<bool> {
    let projection = Arc::new(Projection::columns([0]));
    let requests = (0..table.row_groups().len()).map(|row_group| {
        QueryRowGroupMetadata::new(table, row_group, RowSelection::All, projection.clone())
    });
    requests
        .map(|request| filter.keeps(request.get_metadata()))
        .collect()
}

#[test]
fn a_filter_counts_from_when_a_slot_has_a_value() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(500_000));
    dispatch.exit();
    let (min_slot, max_slot) = (Arc::default(), Arc::default());
    let filter = create_filter(&table, &min_slot, &max_slot).unwrap();

    let before = list_kept(&table, &filter);
    min_slot.publish_value(Arc::new(Int64Array::from(vec![200_000])));
    let above_min = list_kept(&table, &filter);
    max_slot.publish_value(Arc::new(Int64Array::from(vec![399_999])));
    let between = list_kept(&table, &filter);

    assert_eq!(before, [true, true, true]);
    assert_eq!(above_min, [false, true, true]);
    assert_eq!(between, [false, true, false]);
}

#[test]
fn a_join_leaves_out_what_is_outside_of_its_keys() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(500_000));
    let keys = [Some(399_990), None, Some(200_010), Some(250_000)];
    let keys: ArrayRef = Arc::new(Int64Array::from_iter(keys));
    let build = RecordBatch::try_from_iter_with_nullable([("key", keys, true)]).unwrap();
    let (min_slot, max_slot) = (Arc::default(), Arc::default());
    let key_bitset_slot: Arc<KeyBitsetSlot> = Arc::default();
    let filter = create_filter(&table, &min_slot, &max_slot);
    let spec = JoinSpec {
        kind: JoinKind::Inner,
        probe_key_indices: vec![0],
        build_key_indices: vec![0],
        probe_output_indices: vec![0],
        build_output_indices: Vec::new(),
        probe_fields: vec![create_field("row", &Type::Int64)],
        build_fields: Vec::new(),
        residual_filters: None,
        build_filters: vec![JoinBuildFilter {
            build_column: 0,
            min_slot: min_slot.clone(),
            max_slot: max_slot.clone(),
            key_bitset_slot: key_bitset_slot.clone(),
        }],
    };

    let probe = table_input_with_filter_and_eq_predicates(
        dispatch.dispatcher(),
        &table,
        Projection::columns([0]),
        false,
        filter.clone(),
        None,
        Arc::new(Vec::new()),
    );
    let build = values_input(dispatch.dispatcher(), vec![build]);
    let build = RecordBatchOperatorSpec::from_spec(build);
    let joined = probe.join(build, &[physical_arrow_type(&Type::Int64)], spec);
    let joined = joined.into_spec().map_each(|batch| copy_out(&batch));
    let batches = joined.collect().unwrap();
    dispatch.exit();

    let rows = batches
        .iter()
        .map(|batch| batch.column(0).as_primitive::<Int64Type>());
    let mut rows: Vec<i64> = rows.flat_map(|rows| rows.values().to_vec()).collect();
    rows.sort();
    assert_eq!(rows, [200_010, 250_000, 399_990]);
    assert_eq!(list_kept(&table, &filter.unwrap()), [false, true, false]);
    let bounds = [min_slot, max_slot].map(|slot| {
        let bound = slot.boundary().unwrap().into_inner();
        bound.as_primitive::<Int64Type>().value(0)
    });
    assert_eq!(bounds, [200_010, 399_990]);
    let candidates: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(200_009),
        Some(200_010),
        None,
        Some(250_000),
        Some(500_000),
    ]));
    let mut positions = vec![9];
    key_bitset_slot
        .get()
        .unwrap()
        .select(&candidates, &mut positions);
    assert_eq!(positions, [9, 1, 3]);
}
