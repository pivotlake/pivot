//! The chain that runs in place of the plan. For each of the two rankings of the query, the
//! sales are scanned and summed on every worker, and one worker sends the items above the
//! threshold. pivot's own operators then do what is left, which is small: the window that
//! ranks the items, the join of the two rankings on the rank, the two joins that look up the
//! names of the items, and the sort.

mod answer_rows;
mod inner_join;
mod key_sums;
mod named_pairs;
mod pair_maps;
mod profit_rows;
mod ranked_items;
mod ranked_rows;
mod row_lists;
mod send_items;
mod sum_profits;
mod united;

use self::inner_join::{have_equal, join_on_one_column, sent_columns};
use self::named_pairs::{
    answer_order, id_and_name, item_rank_and_other_item, pairs_with_names, rank_and_names,
    rank_item_and_name, the_plan_returns_the_sorted_pairs,
};
use self::pair_maps::join_columns;
use self::profit_rows::{item_sale_columns, sale_types, store_sale_columns};
use self::ranked_items::{
    constants_of, item_sale_positions, rank_items, ranked_types, store_sale_positions,
};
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
use sql_semantics::pipeline::chain::{BoxedChain, Chain};
use sql_semantics::pipeline::column_type::{create_field, field_types};
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::pipeline::sort::{can_be_sorted, sort_all, sort_key};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::order::limit;
use sql_semantics::sql::value::{Row, Value};
use std::sync::Arc;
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
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(pick_columns(tables[0].column_types(), item_sale_positions()) =~= sale_types());
        assert(pick_columns(tables[1].column_types(), store_sale_positions()) =~= sale_types());
        assert(pick_columns(tables[2].column_types(), item_sale_positions()) =~= sale_types());
        assert(pick_columns(tables[3].column_types(), store_sale_positions()) =~= sale_types());
        assert(pick_columns(tables[4].column_types(), name_positions()) =~= name_types());
        assert(pick_columns(tables[5].column_types(), name_positions()) =~= name_types());
    }
    let lowest = rank_items(
        dispatcher,
        &tables[0],
        &tables[1],
        store,
        (limit_of_lowest, factor_of_lowest),
        false,
        last_lowest_rank,
    );
    let highest = rank_items(
        dispatcher,
        &tables[2],
        &tables[3],
        store,
        (limit_of_highest, factor_of_highest),
        true,
        last_highest_rank,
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

    let columns = vec![0, 21];
    assert(columns@ =~= name_positions());
    let first_names = RecordBatchOperatorSpec::from_spec(scan_table(dispatcher, &tables[4], columns));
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

    let columns = vec![0, 21];
    assert(columns@ =~= name_positions());
    let second_names = RecordBatchOperatorSpec::from_spec(
        scan_table(dispatcher, &tables[5], columns),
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
    let answer = named.order_by_limit_offset(order_by, row_count, offset, None);
    proof {
        assert(constants_of(store, limit_of_lowest, factor_of_lowest) =~= seq![
            arguments[0],
            arguments[1],
            arguments[2],
        ]);
        assert(constants_of(store, limit_of_highest, factor_of_highest) =~= seq![
            arguments[0],
            arguments[4],
            arguments[5],
        ]);
        a_scan_is_a_projection(tables[0].rows_by_row_group(), item_sale_positions());
        a_scan_is_a_projection(tables[1].rows_by_row_group(), store_sale_positions());
        a_scan_is_a_projection(tables[2].rows_by_row_group(), item_sale_positions());
        a_scan_is_a_projection(tables[3].rows_by_row_group(), store_sale_positions());
        a_scan_is_a_projection(tables[4].rows_by_row_group(), name_positions());
        a_scan_is_a_projection(tables[5].rows_by_row_group(), name_positions());
        assert(read_columns(item_sale_positions()) =~= item_sale_columns());
        assert(read_columns(store_sale_positions()) =~= store_sale_columns());
        assert(read_columns(name_positions()) =~= id_and_name());
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(table_rows, arguments, functions@),
        ) by {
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
            rows_of_workers_are_rows_of_batches(first_names_sent);
            rows_of_workers_are_rows_of_batches(second_names_sent);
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
