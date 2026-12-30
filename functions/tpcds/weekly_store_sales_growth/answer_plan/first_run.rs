//! The first run of the plan: for the first four weeks of the stores without a name that have
//! the smallest id. See `first_weeks_of_store.rs` for why this can be enough.

use super::column_values::{all_are_wide, projected_are_wide};
use super::first_weeks_of_store::{
    first_four, first_id, first_keys, first_pairs, first_stores, four_weeks, has_no_name,
    have_values, key_and_id, one_column, three_columns, week_after, week_and_year_before,
    year_after_first_four,
};
use super::growth_of_some::week_a_year_before;
use super::kit_compute::compute_rows;
use super::kit_expression::{arithmetic, column, constant, expression_views, is_null};
use super::kit_filter::keep_rows;
use super::kit_group::{GroupFunction, aggregate_all_rows, group_functions};
use super::kit_join::equal_columns;
use super::kit_join_kinds::keep_rows_with_match;
use super::kit_pick::pick_columns_of;
use super::kit_rows::sends_exactly;
use super::kit_scalar::int32_numbers;
use super::kit_share::run_with_source;
use super::kit_union::unite_rows;
use super::kit_value::{ExecValue, read_int32_constant};
use super::pair_sums::{
    PairInputs, PairRows, find_pairs, named_store_types, pair_types, store_id_types,
};
use super::share_with_two::share_with_two;
use super::smallest_value::smallest_row;
use super::plan_parts::c;
use super::weekly_sales::read_of;
use crate::{
    accepts_constant_types, accepts_constants, accepts_row, accepts_table_types, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::query::rows_of_tables;
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::AggregateFunction;
use sql_semantics::sql::join::semi_join;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Sends the first of the weeks that `weeks` sends.
fn find_first_week(weeks: RecordBatchOperatorSpec, Ghost(week_rows): Ghost<Rows>) -> (first:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
    ensures
        first.worker_count() == weeks.worker_count(),
        sends_exactly(first, smallest_row(week_rows, 0), seq![Type::Int32]),
{
    let types = vec![Type::Int32];
    let functions = vec![GroupFunction::Min(0)];
    proof {
        assert(types@ =~= seq![Type::Int32]);
        assert(group_functions(functions@, types@) =~= seq![AggregateFunction::Min(c(0))]);
        assert(functions@.map_values(|function: GroupFunction| function.result_type(types@))
            =~= seq![Type::Int32]);
    }
    aggregate_all_rows(weeks, functions, &types)
}

/// Sends the smallest id of the stores that `stores` sends.
fn find_smallest_id(stores: RecordBatchOperatorSpec, Ghost(store_rows): Ghost<Rows>) -> (id:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(stores, store_rows, named_store_types()),
    ensures
        id.worker_count() == stores.worker_count(),
        sends_exactly(id, smallest_row(store_rows, 2), seq![Type::Utf8]),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let functions = vec![GroupFunction::Min(2)];
    proof {
        assert(types@ =~= named_store_types());
        assert(group_functions(functions@, types@) =~= seq![AggregateFunction::Min(c(2))]);
        assert(functions@.map_values(|function: GroupFunction| function.result_type(types@))
            =~= seq![Type::Utf8]);
    }
    aggregate_all_rows(stores, functions, &types)
}

/// Sends the week that is `count` weeks after the one that `week` sends.
fn add_weeks(week: RecordBatchOperatorSpec, count: i128, Ghost(week_rows): Ghost<Rows>) -> (after:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(week, week_rows, seq![Type::Int32]),
    ensures
        after.worker_count() == week.worker_count(),
        sends_exactly(after, project(week_rows, seq![week_after(count as int)]), seq![Type::Int32]),
{
    let (types, result_types) = (vec![Type::Int32], vec![Type::Int32]);
    let outputs = vec![
        arithmetic(
            column(0),
            ArithmeticOperator::Add,
            constant(ExecValue::Integer(count)),
            int32_numbers(),
        ),
    ];
    proof {
        assert(types@ =~= seq![Type::Int32]);
        assert(result_types@ =~= seq![Type::Int32]);
        assert(expression_views(outputs@) =~= seq![week_after(count as int)]);
    }
    compute_rows(week, outputs, &types, &result_types)
}

/// Sends the first of the weeks that `weeks` sends, and the three weeks after it.
fn find_four_weeks(weeks: RecordBatchOperatorSpec, Ghost(week_rows): Ghost<Rows>) -> (four:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
    ensures
        four.worker_count() == weeks.worker_count(),
        sends_exactly(four, four_weeks(week_rows), seq![Type::Int32]),
{
    let types = vec![Type::Int32];
    assert(types@ =~= seq![Type::Int32]);
    let ghost first_rows = smallest_row(week_rows, 0);
    let first = find_first_week(weeks, Ghost(week_rows));
    let (some, others, shared) = share_with_two(first);
    let (first_reader, second_reader, shared_some) = share_with_two(some);
    let (third_reader, fourth_reader, shared_others) = share_with_two(others);
    let first_two = unite_rows(
        add_weeks(first_reader, 0, Ghost(first_rows)),
        add_weeks(second_reader, 1, Ghost(first_rows)),
        &types,
    );
    let last_two = unite_rows(
        add_weeks(third_reader, 2, Ghost(first_rows)),
        add_weeks(fourth_reader, 3, Ghost(first_rows)),
        &types,
    );
    let four = unite_rows(first_two, last_two, &types);
    let with_others = run_with_source(shared_others, four);
    let with_some = run_with_source(shared_some, with_others);
    run_with_source(shared, with_some)
}

/// Sends the later weeks and the first weeks of the first run.
fn find_weeks_of_first_run(
    constants: &RecordBatch,
    (later, first): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(weeks): Ghost<(Rows, Rows)>,
) -> (kept: (
    RecordBatchOperatorSpec,
    RecordBatchOperatorSpec,
    sql_semantics::pipeline::shared_batches::SharedBatches,
    sql_semantics::pipeline::shared_batches::SharedBatches,
))
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        first.worker_count() == later.worker_count(),
        sends_exactly(later, weeks.0, seq![Type::Int32]),
        sends_exactly(first, weeks.1, seq![Type::Int32]),
    ensures
        kept.0.worker_count() == later.worker_count(),
        kept.1.worker_count() == later.worker_count(),
        kept.2.source().worker_count() == later.worker_count(),
        kept.3.source().worker_count() == later.worker_count(),
        sends_exactly(
            kept.0,
            year_after_first_four(weeks.0, weeks.1, constants.rows()[0]),
            seq![Type::Int32],
        ),
        sends_exactly(kept.1, first_four(weeks.1), seq![Type::Int32]),
{
    let ghost given = constants.rows()[0];
    let week_types = vec![Type::Int32];
    assert(week_types@ =~= seq![Type::Int32]);
    let (first_to_find, first_to_keep, shared_first) = share_with_two(first);
    let four = find_four_weeks(first_to_find, Ghost(weeks.1));
    let (four_for_first, four_for_later, shared_four) = share_with_two(four);
    let ghost four_rows = four_weeks(weeks.1);

    let (keys, keys_of_four, output) = (vec![0], vec![0], vec![0]);
    proof {
        assert(keys@ =~= seq![0usize] && keys_of_four@ =~= seq![0usize]);
        assert(read_columns(output@) =~= one_column());
        assert(pick_columns(week_types@, output@) =~= seq![Type::Int32]);
        assert(equal_columns(keys@, week_types.len() as int, keys_of_four@) == equal_columns(
            seq![0usize],
            1,
            seq![0usize],
        ));
        assert(sends_exactly(first_to_keep, weeks.1, week_types@));
        assert(sends_exactly(four_for_first, four_rows, week_types@));
    }
    let first_kept = keep_rows_with_match(
        first_to_keep,
        four_for_first,
        (&week_types, &week_types),
        (keys, keys_of_four),
        output,
    );
    assert(sends_exactly(first_kept, first_four(weeks.1), seq![Type::Int32]));

    let outputs = vec![
        column(0),
        arithmetic(
            column(0),
            ArithmeticOperator::Subtract,
            constant(read_int32_constant(constants, 10)),
            int32_numbers(),
        ),
    ];
    let both_types = vec![Type::Int32, Type::Int32];
    assert(expression_views(outputs@) =~= week_and_year_before(given));
    let with_before = compute_rows(later, outputs, &week_types, &both_types);
    let ghost before_rows = project(weeks.0, week_and_year_before(given));
    assert(sends_exactly(with_before, before_rows, both_types@));
    let (keys, keys_of_four, output) = (vec![1], vec![0], vec![0]);
    proof {
        assert(keys@ =~= seq![1usize] && keys_of_four@ =~= seq![0usize]);
        assert(read_columns(output@) =~= one_column());
        assert(pick_columns(both_types@, output@) =~= seq![Type::Int32]);
    }
    let later_kept = keep_rows_with_match(
        with_before,
        four_for_later,
        (&both_types, &week_types),
        (keys, keys_of_four),
        output,
    );
    (later_kept, first_kept, shared_first, shared_four)
}

/// Sends the stores without a name that have the smallest id of these, from the stores without
/// a name and that id.
fn keep_first_stores(
    nameless: RecordBatchOperatorSpec,
    id: RecordBatchOperatorSpec,
    Ghost(store_rows): Ghost<Rows>,
) -> (kept: RecordBatchOperatorSpec)
    requires
        id.worker_count() == nameless.worker_count(),
        sends_exactly(nameless, filter(store_rows, has_no_name()), named_store_types()),
        sends_exactly(id, first_id(store_rows), seq![Type::Utf8]),
    ensures
        kept.worker_count() == nameless.worker_count(),
        sends_exactly(kept, first_stores(store_rows), named_store_types()),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    let id_types = vec![Type::Utf8];
    let (keys, keys_of_id, output) = (vec![2], vec![0], vec![0, 1, 2]);
    proof {
        assert(types@ =~= named_store_types());
        assert(id_types@ =~= seq![Type::Utf8]);
        assert(keys@ =~= seq![2usize] && keys_of_id@ =~= seq![0usize]);
        assert(read_columns(output@) =~= three_columns());
        assert(pick_columns(types@, output@) =~= named_store_types());
    }
    keep_rows_with_match(nameless, id, (&types, &id_types), (keys, keys_of_id), output)
}

/// Sends the keys of the stores with the id that `id` sends.
fn keep_first_keys(
    store_ids: RecordBatchOperatorSpec,
    id: RecordBatchOperatorSpec,
    Ghost(id_rows): Ghost<Rows>,
    Ghost(store_rows): Ghost<Rows>,
) -> (keys: RecordBatchOperatorSpec)
    requires
        id.worker_count() == store_ids.worker_count(),
        sends_exactly(store_ids, id_rows, store_id_types()),
        sends_exactly(id, first_id(store_rows), seq![Type::Utf8]),
    ensures
        keys.worker_count() == store_ids.worker_count(),
        sends_exactly(keys, first_keys(id_rows, store_rows), seq![Type::Int32]),
{
    let types = vec![Type::Int32, Type::Utf8];
    let id_types = vec![Type::Utf8];
    let (keys, keys_of_id, output) = (vec![1], vec![0], vec![0]);
    proof {
        assert(types@ =~= store_id_types());
        assert(id_types@ =~= seq![Type::Utf8]);
        assert(keys@ =~= seq![1usize] && keys_of_id@ =~= seq![0usize]);
        assert(read_columns(output@) =~= one_column());
        assert(pick_columns(types@, output@) =~= seq![Type::Int32]);
        assert(equal_columns(keys@, types.len() as int, keys_of_id@) == equal_columns(
            seq![1usize],
            2,
            seq![0usize],
        ));
        assert(sends_exactly(store_ids, id_rows, types@));
        assert(sends_exactly(id, first_id(store_rows), id_types@));
    }
    let ghost matching = semi_join(
        id_rows,
        first_id(store_rows),
        equal_columns(seq![1usize], 2, seq![0usize]),
    );
    let ghost output_types = pick_columns(types@, output@);
    let ghost output_columns = read_columns(output@);
    let kept = keep_rows_with_match(
        store_ids,
        id,
        (&types, &id_types),
        (keys, keys_of_id),
        output,
    );
    assert(sends_exactly(kept, project(matching, output_columns), output_types));
    kept
}

/// Sends the pairs of the first run, from the later weeks, the first weeks and the stores.
pub fn find_first_pairs(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    (later, first, stores): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(weeks): Ghost<(Rows, Rows)>,
    Ghost(store_rows): Ghost<Rows>,
) -> (pairs: RecordBatchOperatorSpec)
    requires
        later.worker_count() == worker_count(*dispatcher),
        first.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(later, weeks.0, seq![Type::Int32]),
        sends_exactly(first, weeks.1, seq![Type::Int32]),
        sends_exactly(stores, store_rows, named_store_types()),
        have_values(
            read_of(rows_of_tables(tables@), constants.rows()[0]),
            weeks,
            store_rows,
        ),
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        pairs.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            pairs,
            first_pairs(
                read_of(rows_of_tables(tables@), constants.rows()[0]),
                weeks,
                store_rows,
            ),
            pair_types(),
        ),
{
    let ghost read = read_of(rows_of_tables(tables@), constants.rows()[0]);
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    assert(types@ =~= named_store_types());

    // The first stores, and the keys of all stores with their id.
    let (stores_to_filter, stores_to_pick, shared_stores) = share_with_two(stores);
    let conditions = vec![is_null(column(1))];
    assert(expression_views(conditions@) =~= has_no_name());
    let nameless = keep_rows(stores_to_filter, conditions, &types);
    let ghost nameless_rows = filter(store_rows, has_no_name());
    let (nameless_to_compare, nameless_to_keep, shared_nameless) = share_with_two(nameless);
    let id = find_smallest_id(nameless_to_compare, Ghost(nameless_rows));
    let (id_for_stores, id_for_keys, shared_id) = share_with_two(id);
    let kept_stores = keep_first_stores(nameless_to_keep, id_for_stores, Ghost(store_rows));
    let columns = vec![0, 2];
    proof {
        assert(read_columns(columns@) =~= key_and_id());
        assert(pick_columns(named_store_types(), columns@) =~= store_id_types());
    }
    let all_ids = pick_columns_of(stores_to_pick, columns, Ghost(named_store_types()));
    assert(sends_exactly(all_ids, read.store_ids, store_id_types()));
    let (ids_with_keys, ids_to_join, shared_ids) = share_with_two(all_ids);
    let keys = keep_first_keys(
        ids_with_keys,
        id_for_keys,
        Ghost(read.store_ids),
        Ghost(store_rows),
    );

    let (later_kept, first_kept, shared_first, shared_four) = find_weeks_of_first_run(
        constants,
        (later, first),
        Ghost(weeks),
    );
    let ghost rows = PairRows {
        weeks: (
            year_after_first_four(weeks.0, weeks.1, constants.rows()[0]),
            first_four(weeks.1),
        ),
        keys: first_keys(read.store_ids, store_rows),
        store_ids: read.store_ids,
        stores: first_stores(store_rows),
    };
    proof {
        projected_are_wide(
            semi_join(
                project(weeks.0, week_and_year_before(constants.rows()[0])),
                four_weeks(weeks.1),
                equal_columns(seq![1usize], 2, seq![0usize]),
            ),
            one_column(),
        );
        projected_are_wide(
            semi_join(
                weeks.1,
                four_weeks(weeks.1),
                equal_columns(seq![0usize], 1, seq![0usize]),
            ),
            one_column(),
        );
        projected_are_wide(
            semi_join(
                nameless_rows,
                first_id(store_rows),
                equal_columns(seq![2usize], 3, seq![0usize]),
            ),
            three_columns(),
        );
    }
    let inputs = PairInputs {
        later_weeks: later_kept,
        first_weeks: first_kept,
        keys,
        store_ids: ids_to_join,
        stores: kept_stores,
    };
    let pairs = find_pairs(dispatcher, constants, tables, inputs, Ghost(rows));
    let with_four = run_with_source(shared_four, pairs);
    let with_first = run_with_source(shared_first, with_four);
    let with_ids = run_with_source(shared_ids, with_first);
    let with_id = run_with_source(shared_id, with_ids);
    let with_nameless = run_with_source(shared_nameless, with_id);
    run_with_source(shared_stores, with_nameless)
}

} // verus!
