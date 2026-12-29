//! The chain that runs in place of the plan. The plan scans the sales four times, twice for
//! each of its two rankings, and all four are scans of one table that only keep the sales of
//! one store. So the sales of that store are scanned and summed once on every worker, and one
//! worker sends the items above the threshold, which both rankings read. pivot's own operators
//! then do what is left, which is small: the two windows that rank the items, the join of the
//! two rankings on the rank, the two joins that look up the names of the items, and the sort.

mod answer_rows;
mod inner_join;
mod key_sums;
mod kit_bound;
mod kit_compute;
mod kit_distinct_keys;
mod kit_expression;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_value;
mod named_pairs;
mod page_sparse_keys;
mod page_runs;
mod page_levels;
mod page_level_counts;
mod page_column_rows;
mod page_differences;
mod page_key_chains;
mod page_key_rows;
mod page_key_tables;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod pair_maps;
mod profit_rows;
mod ranked_items;
mod ranked_rows;
mod row_lists;
mod send_items;
mod shared_rows;
mod store_sales;
mod sum_profits;

use self::inner_join::{have_equal, join_on_one_column, sent_columns};
use self::named_pairs::{
    answer_order, id_and_name, item_rank_and_other_item, pairs_with_names, rank_and_names,
    rank_item_and_name, the_plan_returns_the_sorted_pairs,
};
use self::pair_maps::join_columns;
use self::profit_rows::{
    answers, item_sale_columns, item_types, scanned_types, store_sale_columns,
};
use self::ranked_items::{
    constants_of, item_sale_positions, kept_sales, rank_items, ranked_types, scanned_positions,
    send_items_above, store_sale_positions,
};
use self::shared_rows::share_with_two_readers;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, scan_table};
use sql_semantics::facts::arrivals::rows_of_workers_are_rows_of_batches;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, sends_types};
use sql_semantics::pipeline::column_type::{create_field, field_types};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::sort::{can_be_sorted, sort_all, sort_key};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::order::limit;
use sql_semantics::sql::value::{Row, Value};
use std::sync::Arc;
use vstd::float::FloatBitsProperties;
use vstd::prelude::*;

verus! {

/// The columns of an item that the query reads: its id and its name.
spec fn name_positions() -> Seq<usize> {
    seq![0usize, 21]
}

spec fn name_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of the item of one ranking, its rank, and the item of the other ranking.
spec fn pair_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int64, Type::Int32]
}

/// The types of a pair once the name of its first item is found.
spec fn half_named_types() -> Seq<Type> {
    seq![Type::Int64, Type::Int32, Type::Utf8]
}

spec fn answer_types() -> Seq<Type> {
    seq![Type::Int64, Type::Utf8, Type::Utf8]
}

/// Whether two floats are the same one.
fn have_same_bits(first: f64, second: f64) -> (same: bool)
    ensures
        same ==> first == second,
{
    first.to_bits() == second.to_bits()
}

/// Returns the rows that the plan returns.
pub fn answer_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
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
        tables[1] == tables[0],
        tables[2] == tables[0],
        tables[3] == tables[0],
        tables[5] == tables[4],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost arguments = constants.rows()[0];
    let ghost table_rows = rows_of_tables(tables@);
    let store = constants.read_column::<i32>(0).read(0);
    let limit_of_lowest = constants.read_column::<i64>(1).read(0).unwrap();
    let factor_of_lowest = constants.read_column::<f64>(2).read(0).unwrap();
    let last_lowest_rank = constants.read_column::<i64>(3).read(0).unwrap();
    let limit_of_highest = constants.read_column::<i64>(4).read(0).unwrap();
    let factor_of_highest = constants.read_column::<f64>(5).read(0).unwrap();
    let last_highest_rank = constants.read_column::<i64>(6).read(0).unwrap();
    let row_count = constants.read_column::<i64>(7).read(0).unwrap();
    let offset = constants.read_column::<i64>(8).read(0).unwrap();
    assert(arguments[7] == Value::Integer(row_count as int));
    assert(arguments[8] == Value::Integer(offset as int));
    let (row_count, offset) = (row_count as usize, offset as usize);
    let ghost store_value = value_or_null(store);
    let ghost all_sales = tables[0].rows_by_row_group();
    let ghost kept_items = kept_sales(all_sales, false, store_value);
    let ghost kept_of_store = kept_sales(all_sales, true, store_value);
    let ghost threshold_constants = constants_of(store, limit_of_lowest, factor_of_lowest);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        // The scans of the sales are of one table, so it has the columns that each of them
        // reads.
        assert(tables[1].column_types() == tables[0].column_types());
        assert(pick_columns(tables[0].column_types(), scanned_positions()) =~= scanned_types());
        assert(pick_columns(tables[4].column_types(), name_positions()) =~= name_types());
        assert(pick_columns(tables[4].column_types(), seq![0usize]) =~= seq![Type::Int32]);
    }
    // Both rankings read the same items, so the two thresholds have to be the same one. They
    // are, as the query says both in the same way. pivot's window cannot keep no rank at all.
    let refusal = if last_lowest_rank == 0 || last_highest_rank == 0 {
        Some("the query keeps the items up to rank zero, which this function cannot do")
    } else if limit_of_lowest != limit_of_highest || !have_same_bits(
        factor_of_lowest,
        factor_of_highest,
    ) {
        Some("the two rankings have different thresholds, which this function cannot do")
    } else {
        None
    };
    let ghost can_finish = refusal is None;
    let items = RecordBatchOperatorSpec::from_spec(
        send_items_above(
            dispatcher,
            &tables[0],
            &tables[4],
            store,
            limit_of_lowest,
            factor_of_lowest,
            refusal,
        ),
    );
    assert(sends_types(items, item_types()));
    let (lowest_items, highest_items, shared_items) = share_with_two_readers(items);
    proof {
        assert(sends_types(lowest_items, item_types()));
        assert(sends_types(highest_items, item_types()));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            lowest_items.can_send(sent, true) implies can_finish && answers(
            kept_items,
            kept_of_store,
            threshold_constants,
        )(rows_of_workers(sent)) by {
            let source_sent = choose|source_sent: Seq<Seq<RecordBatch>>|
                #[trigger] items.can_send(source_sent, true) && rows_of_workers(sent)
                    == rows_of_workers(source_sent);
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            highest_items.can_send(sent, true) implies can_finish && answers(
            kept_items,
            kept_of_store,
            threshold_constants,
        )(rows_of_workers(sent)) by {
            let source_sent = choose|source_sent: Seq<Seq<RecordBatch>>|
                #[trigger] items.can_send(source_sent, true) && rows_of_workers(sent)
                    == rows_of_workers(source_sent);
        }
    }
    let lowest = rank_items(
        lowest_items,
        false,
        last_lowest_rank,
        Ghost(can_finish),
        Ghost(kept_items),
        Ghost(kept_of_store),
        Ghost(threshold_constants),
    );
    let highest = rank_items(
        highest_items,
        true,
        last_highest_rank,
        Ghost(can_finish),
        Ghost(kept_items),
        Ghost(kept_of_store),
        Ghost(threshold_constants),
    );

    let lowest_columns = vec![0, 2];
    let highest_columns = vec![0];
    let lowest_fields = vec![
        create_field("lowest_item", &Type::Int32),
        create_field("rank", &Type::Int64),
    ];
    let highest_fields = vec![create_field("highest_item", &Type::Int32)];
    proof {
        assert(field_types(lowest_fields@) =~= pick_columns(ranked_types(), lowest_columns@));
        assert(field_types(highest_fields@) =~= pick_columns(ranked_types(), highest_columns@));
        assert(field_types(lowest_fields@) + field_types(highest_fields@) =~= pair_types());
        assert(sent_columns(lowest_columns@, 3, highest_columns@) =~= item_rank_and_other_item());
    }
    let pairs = join_on_one_column(
        lowest,
        highest,
        &Type::Int64,
        (2, 2),
        (lowest_columns, highest_columns),
        (lowest_fields, highest_fields),
        Ghost(ranked_types()),
        Ghost(ranked_types()),
    );

    // The two look-ups of names read one table, so it is scanned once for both.
    let columns = vec![0, 21];
    assert(columns@ =~= name_positions());
    let names = RecordBatchOperatorSpec::from_spec(scan_table(dispatcher, &tables[4], columns));
    assert(sends_types(names, name_types()));
    let (first_names, second_names, shared_names) = share_with_two_readers(names);
    assert(sends_types(first_names, name_types()));
    assert(sends_types(second_names, name_types()));
    let pair_columns = vec![1, 2];
    let name_columns = vec![1];
    let pair_fields = vec![
        create_field("rank", &Type::Int64),
        create_field("highest_item", &Type::Int32),
    ];
    let name_fields = vec![create_field("best_performing", &Type::Utf8)];
    proof {
        assert(field_types(pair_fields@) =~= pick_columns(pair_types(), pair_columns@));
        assert(field_types(name_fields@) =~= pick_columns(name_types(), name_columns@));
        assert(field_types(pair_fields@) + field_types(name_fields@) =~= half_named_types());
        assert(sent_columns(pair_columns@, 3, name_columns@) =~= rank_item_and_name());
    }
    let half_named = join_on_one_column(
        pairs,
        first_names,
        &Type::Int32,
        (0, 0),
        (pair_columns, name_columns),
        (pair_fields, name_fields),
        Ghost(pair_types()),
        Ghost(name_types()),
    );

    let pair_columns = vec![0, 2];
    let name_columns = vec![1];
    let pair_fields = vec![
        create_field("rank", &Type::Int64),
        create_field("best_performing", &Type::Utf8),
    ];
    let name_fields = vec![create_field("worst_performing", &Type::Utf8)];
    proof {
        assert(field_types(pair_fields@) =~= pick_columns(half_named_types(), pair_columns@));
        assert(field_types(name_fields@) =~= pick_columns(name_types(), name_columns@));
        assert(field_types(pair_fields@) + field_types(name_fields@) =~= answer_types());
        assert(sent_columns(pair_columns@, 3, name_columns@) =~= rank_and_names());
    }
    let named = join_on_one_column(
        half_named,
        second_names,
        &Type::Int32,
        (1, 0),
        (pair_columns, name_columns),
        (pair_fields, name_fields),
        Ghost(half_named_types()),
        Ghost(name_types()),
    );

    let order_by = vec![
        OrderBy::new(0, false, false),
        OrderBy::new(1, true, false),
        OrderBy::new(2, true, false),
    ];
    proof {
        assert(can_be_sorted(answer_types(), order_by@));
        assert(order_by@.map_values(|column: OrderBy| sort_key(column)) =~= answer_order());
    }
    let sorted = named.order_by_limit_offset(order_by, row_count, offset, None);
    let answer = shared_names.run_with(shared_items.run_with(sorted));
    proof {
        // The plan names the table of the sales once for each of its four scans, and the
        // table of the items once for each of its two look-ups.
        assert(table_rows[1] == table_rows[0]);
        assert(table_rows[2] == table_rows[0]);
        assert(table_rows[3] == table_rows[0]);
        assert(table_rows[5] == table_rows[4]);
        a_scan_is_a_projection(all_sales, item_sale_positions());
        a_scan_is_a_projection(all_sales, store_sale_positions());
        a_scan_is_a_projection(tables[4].rows_by_row_group(), name_positions());
        assert(read_columns(item_sale_positions()) =~= item_sale_columns());
        assert(read_columns(store_sale_positions()) =~= store_sale_columns());
        assert(read_columns(name_positions()) =~= id_and_name());
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(table_rows, arguments, functions@),
        ) by {
            assert(sorted.can_send(sent, true));
            let (taken, output) = choose|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                {
                    &&& #[trigger] named.can_send(taken, true)
                    &&& limit(
                        sort_all(taken, order_by@),
                        Value::Integer(row_count as int),
                        Value::Integer(offset as int),
                    )(output)
                    &&& #[trigger] arrive_in_order(sent, output)
                };
            let (half_named_sent, second_names_sent) = choose|
                probe_sent: Seq<Seq<RecordBatch>>,
                build_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] half_named.can_send(probe_sent, true)
                    &&& #[trigger] second_names.can_send(build_sent, true)
                    &&& rows_of_workers(taken) == join_columns(
                        rows_of_workers(probe_sent),
                        rows_of_workers(build_sent),
                        have_equal(1, 3),
                        rank_and_names(),
                    )
                };
            let (pairs_sent, first_names_sent) = choose|
                probe_sent: Seq<Seq<RecordBatch>>,
                build_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] pairs.can_send(probe_sent, true)
                    &&& #[trigger] first_names.can_send(build_sent, true)
                    &&& rows_of_workers(half_named_sent) == join_columns(
                        rows_of_workers(probe_sent),
                        rows_of_workers(build_sent),
                        have_equal(0, 3),
                        rank_item_and_name(),
                    )
                };
            let (lowest_sent, highest_sent) = choose|
                probe_sent: Seq<Seq<RecordBatch>>,
                build_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] lowest.can_send(probe_sent, true)
                    &&& #[trigger] highest.can_send(build_sent, true)
                    &&& rows_of_workers(pairs_sent) == join_columns(
                        rows_of_workers(probe_sent),
                        rows_of_workers(build_sent),
                        have_equal(2, 5),
                        item_rank_and_other_item(),
                    )
                };
            let first_scanned = choose|scanned: Seq<Seq<RecordBatch>>|
                #[trigger] names.can_send(scanned, true) && rows_of_workers(first_names_sent)
                    == rows_of_workers(scanned);
            let second_scanned = choose|scanned: Seq<Seq<RecordBatch>>|
                #[trigger] names.can_send(scanned, true) && rows_of_workers(second_names_sent)
                    == rows_of_workers(scanned);
            rows_of_workers_are_rows_of_batches(first_scanned);
            rows_of_workers_are_rows_of_batches(second_scanned);
            // Both rankings can only finish with the same thresholds.
            assert(can_finish);
            assert(threshold_constants =~= seq![arguments[0], arguments[1], arguments[2]]);
            assert(threshold_constants =~= seq![arguments[0], arguments[4], arguments[5]]);
            assert(rows_of_workers(taken) == pairs_with_names(
                rows_of_workers(lowest_sent),
                rows_of_workers(highest_sent),
                table_rows[4],
                table_rows[5],
            ));
            the_plan_returns_the_sorted_pairs(
                table_rows,
                arguments,
                functions@,
                rows_of_workers(lowest_sent),
                rows_of_workers(highest_sent),
                output,
            );
        }
    }
    answer.into_spec()
}

} // verus!
