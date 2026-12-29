//! The chain that runs in place of the plan.

mod date_bounds;
mod date_lookup;
mod day_sales;
mod group_lost_rows;
mod group_sums;
mod key_bounds;
mod kit_compute;
mod kit_expression;
mod kit_filter;
mod kit_join;
mod kit_join_kinds;
mod kit_join_order;
mod kit_join_sides;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_union;
mod kit_value;
mod lost_rows_of_join;
mod merge_sums;
mod plan_parts;
mod sale_rows;
mod scan_sales;
mod slots;
mod sort_before_projection;
mod sum_sales;
mod wanted_dates;
mod weekly_sales;

use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views,
};
use self::kit_filter::keep_rows;
use self::kit_join::{
    columns_are_kept, equal_columns, join_on_equal_columns, joined_columns, keys_are_compared,
    one_key_matches, two_keys_match, values_match,
};
use self::kit_join_order::{
    joins_can_be_regrouped, projected_rows_have_all_columns, rows_of_first_two_joined,
    rows_of_last_two_joined,
};
use self::kit_lost_rows::{has_all_but, join_misses_no_row, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::merge_sums::week_sum_types;
use self::plan_parts::{
    by_store_and_week, by_store_and_week_of_sums, first_column, first_sums, first_ten_columns, growth_of_sums,
    is_in_first_months, is_in_later_months, is_same_store, is_store_of_sums, is_week_before,
    is_week_of_date, later_sums, store_and_growth, store_key_and_id, store_key_name_and_id,
    sums_and_store_id, sums_and_store_name, sums_and_week_before, sums_of_both_weeks,
    sums_of_same_store, sums_of_weeks, week_and_month, week_store_id_and_sums, weekly_sums,
    weeks_of_dates,
};
use self::sort_before_projection::{
    order_as_their_sources, projection_can_follow_sort_and_limit, sends_one_of_more_answers,
};
use self::wanted_dates::{are_week_rows, is_of_no_week};
use self::weekly_sales::sum_weekly_sales;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{
    evaluate_each, filter, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::order::{limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is what it makes of the sums of the weeks.
proof fn plan_is_growth_of_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == growth_of_sums(
            weekly_sums(tables, constants),
            tables,
            constants,
        ),
{
}

/// The type of a sum.
fn create_sum_type() -> (sum_type: Type)
    ensures
        sum_type == (Type::Decimal { precision: 38, scale: 2 }),
{
    Type::Decimal { precision: 38, scale: 2 }
}

/// The types of a week, a store, and the seven sums.
fn create_sum_types() -> (types: Vec<Type>)
    ensures
        types@ == week_sum_types(),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
    ];
    assert(types@ =~= week_sum_types());
    types
}

/// Whether the month of a date is one from `first` to `last`.
spec fn is_month_from(first: Expression, last: Expression) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::GreaterEqual,
            right: Box::new(first),
        },
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::LessEqual,
            right: Box::new(last),
        },
    ]
}

/// Sends the week of each date of the table whose month is one from `first` to `last`.
fn find_weeks_of_months(
    dispatcher: &DataFlowDispatcher,
    dates: &Arc<ParquetTable>,
    first: ExecExpression,
    last: ExecExpression,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[3] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(table_rows(dates.rows_by_row_group()), is_month_from(first@, last@)),
            seq![Type::Int32],
        ),
{
    let ghost conditions_of_plan = is_month_from(first@, last@);
    let ghost rows = table_rows(dates.rows_by_row_group());
    let columns = vec![4, 3];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= week_and_month());
        assert(pick_columns(dates.column_types(), columns@) =~= types@);
    }
    let scanned = scan_rows(dispatcher, dates, columns);
    assert(sends_exactly(scanned, project(rows, week_and_month()), types@));
    let conditions = vec![
        compare(column(1), CompareType::GreaterEqual, first),
        compare(column(1), CompareType::LessEqual, last),
    ];
    assert(expression_views(conditions@) =~= conditions_of_plan);
    let kept = keep_rows(scanned, conditions, &types);
    assert(sends_exactly(kept, filter(project(rows, week_and_month()), conditions_of_plan), types@));
    let week = vec![0];
    proof {
        assert(read_columns(week@) =~= first_column());
        assert(pick_columns(types@, week@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept, week, Ghost(types@))
}

/// The types of a week, a store, the seven sums, and the week again.
spec fn types_of_sums_of_week() -> Seq<Type> {
    week_sum_types().push(Type::Int32)
}

/// Sends the week of each date whose month is one of the twelve after the first twelve.
fn find_later_weeks(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[3] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_in_later_months(constants.rows()[0]),
            ),
            seq![Type::Int32],
        ),
{
    let first_later_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 8)),
        int32_numbers(),
    );
    let last_later_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 9)),
        int32_numbers(),
    );
    assert(is_month_from(first_later_month@, last_later_month@) =~= is_in_later_months(
        constants.rows()[0],
    ));
    find_weeks_of_months(dispatcher, dates, first_later_month, last_later_month)
}

/// Sends the week of each date whose month is one of the twelve that begin with the month of
/// the query.
fn find_first_weeks(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (weeks: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        dates.column_types().len() == 28,
        dates.column_types()[4] == Type::Int32,
        dates.column_types()[3] == Type::Int32,
    ensures
        weeks.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            weeks,
            weeks_of_dates(
                table_rows(dates.rows_by_row_group()),
                is_in_first_months(constants.rows()[0]),
            ),
            seq![Type::Int32],
        ),
{
    let first_month = read_int32_constant(constants, 0);
    let last_first_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 11)),
        int32_numbers(),
    );
    assert(is_month_from(Expression::Constant(first_month@), last_first_month@)
        =~= is_in_first_months(constants.rows()[0]));
    find_weeks_of_months(dispatcher, dates, constant(first_month), last_first_month)
}

/// Sends the sums of each week once for each of `weeks` that is that week, with that week after
/// them. The chain of the sums can have left out the sums of weeks that are none of
/// `wanted_weeks`, which have all of `weeks`.
fn join_sums_with_weeks(
    sums: RecordBatchOperatorSpec,
    weeks: RecordBatchOperatorSpec,
    Ghost(kept_rows): Ghost<Rows>,
    Ghost(sum_rows): Ghost<Rows>,
    Ghost(week_rows): Ghost<Rows>,
    Ghost(wanted_weeks): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        weeks.worker_count() == sums.worker_count(),
        sends_exactly(sums, kept_rows, week_sum_types()),
        has_all_but(kept_rows, sum_rows, is_of_no_week(wanted_weeks)),
        forall|row: Row| #[trigger] sum_rows.count(row) > 0 ==> row.len() == 9,
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
        week_rows.subset_of(wanted_weeks),
        are_week_rows(wanted_weeks),
    ensures
        joined.worker_count() == sums.worker_count(),
        sends_exactly(joined, sums_of_weeks(sum_rows, week_rows), types_of_sums_of_week()),
{
    let sum_types = create_sum_types();
    let week_types = vec![Type::Int32];
    let (keys, keys_of_weeks) = (vec![0], vec![0]);
    let (kept, kept_of_weeks) = (vec![0, 1, 2, 3, 4, 5, 6, 7, 8], vec![0]);
    proof {
        assert(week_types@ =~= seq![Type::Int32]);
        assert(equal_columns(keys@, 9, keys_of_weeks@) =~= is_week_of_date());
        assert(joined_columns(kept@, 9, kept_of_weeks@) =~= first_ten_columns());
        assert(pick_columns(sum_types@, kept@) + pick_columns(week_types@, kept_of_weeks@)
            =~= types_of_sums_of_week());
    }
    let joined = join_on_equal_columns(
        sums,
        weeks,
        (&sum_types, &week_types),
        (keys, keys_of_weeks),
        (kept, kept_of_weeks),
    );
    proof {
        let is_lost = is_of_no_week(wanted_weeks);
        assert(sends_all_but(sums, sum_rows, is_lost, week_sum_types()));
        assert forall|row: Row, week: Row|
            #![trigger sum_rows.count(row), week_rows.count(week)]
            sum_rows.count(row) > 0 && is_lost(row) && week_rows.count(week) > 0 implies !passes_all(
            is_week_of_date(),
            row + week,
        ) by {
            assert(wanted_weeks.count(week) > 0);
            assert(equal_columns(seq![0usize], 9, seq![0usize]) =~= is_week_of_date());
            keys_are_compared(row, week, seq![0usize], seq![0usize]);
            one_key_matches(row, 0, week, 0);
        }
        join_misses_no_row(
            joined,
            (sums, sum_rows, is_lost, week_sum_types()),
            (weeks, week_rows, seq![Type::Int32]),
            is_week_of_date(),
            first_ten_columns(),
            types_of_sums_of_week(),
        );
    }
    joined
}

/// `CAST(column `sum` AS DOUBLE) / CAST(column `other` AS DOUBLE)`
fn divide_sums(sum: usize, other: usize) -> (growth: ExecExpression)
    ensures
        growth@ == (Expression::Arithmetic {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(sum as int)),
                    target: NumberType::Double,
                },
            ),
            operator: ArithmeticOperator::Divide,
            right: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(other as int)),
                    target: NumberType::Double,
                },
            ),
            result: NumberType::Double,
        }),
{
    arithmetic(
        cast(column(sum), ExecNumberType::Double),
        ArithmeticOperator::Divide,
        cast(column(other), ExecNumberType::Double),
        ExecNumberType::Double,
    )
}

/// Whether the store of the first sums is the store after them.
spec fn is_store_of_first_sums() -> Seq<Expression> {
    equal_columns(seq![1], 10, seq![0])
}

/// The week and the first sums, and then the name and the id of the store.
spec fn first_sums_of_store() -> Seq<Expression> {
    joined_columns(seq![0, 2, 3, 4, 5, 6, 7, 8], 10, seq![1, 2])
}

/// Whether the first sums after the later sums are those of the week a year earlier, for a
/// store with the same id.
spec fn is_week_before_in_same_store() -> Seq<Expression> {
    equal_columns(seq![9, 1], 10, seq![0, 9])
}

/// The id of the store and the later sums, the week and the first sums, and the name of the
/// store.
spec fn sums_of_both_weeks_and_store_name() -> Seq<Expression> {
    joined_columns(seq![1, 2, 3, 4, 5, 6, 7, 8], 10, seq![0, 1, 2, 3, 4, 5, 6, 7, 8])
}

/// The first sums with the name and the id of their store.
spec fn first_sums_with_stores(first: Rows, stores: Rows) -> Rows {
    project(filter(product(first, stores), is_store_of_first_sums()), first_sums_of_store())
}

/// The columns that the plan keeps of the later sums and the first sums a year earlier.
spec fn later_and_first(later_row: Row, first_row: Row) -> Row {
    pick_columns(later_row, seq![1usize, 2, 3, 4, 5, 6, 7, 8]) + pick_columns(
        first_row,
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8],
    )
}

/// The columns that are kept of the first sums and their store.
spec fn first_and_store(first_row: Row, store: Row) -> Row {
    pick_columns(first_row, seq![0usize, 2, 3, 4, 5, 6, 7, 8]) + pick_columns(
        store,
        seq![1usize, 2],
    )
}

/// What the plan's join of the later with the first sums does with a row of each.
proof fn later_and_first_are_joined(later_row: Row, first_row: Row)
    requires
        later_row.len() == 10,
        first_row.len() == 10,
    ensures
        passes_all(is_week_before(), later_row + first_row) == values_match(later_row[9], first_row[0]),
        evaluate_each(sums_of_both_weeks(), later_row + first_row) == later_and_first(
            later_row,
            first_row,
        ),
        later_and_first(later_row, first_row).len() == 17,
{
    let keys = (seq![9usize], seq![0usize]);
    let kept = (seq![1usize, 2, 3, 4, 5, 6, 7, 8], seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8]);
    assert(equal_columns(keys.0, 10, keys.1) =~= is_week_before());
    assert(joined_columns(kept.0, 10, kept.1) =~= sums_of_both_weeks());
    keys_are_compared(later_row, first_row, keys.0, keys.1);
    columns_are_kept(later_row, first_row, kept.0, kept.1);
    one_key_matches(later_row, 9, first_row, 0);
}

/// What the plan's join with the stores does with a row of both sums and a store.
proof fn store_is_joined_to_both(both: Row, store: Row)
    requires
        both.len() == 17,
        store.len() == 3,
    ensures
        passes_all(is_same_store(), both + store) == {
            &&& values_match(both[9], store[0])
            &&& values_match(both[0], store[2])
        },
        evaluate_each(sums_and_store_name(), both + store) == pick_columns(
            both,
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16],
        ) + pick_columns(store, seq![1usize]),
{
    let keys = (seq![9usize, 0], seq![0usize, 2]);
    let kept = (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16], seq![1usize]);
    assert(equal_columns(keys.0, 17, keys.1) =~= is_same_store());
    assert(joined_columns(kept.0, 17, kept.1) =~= sums_and_store_name());
    keys_are_compared(both, store, keys.0, keys.1);
    columns_are_kept(both, store, kept.0, kept.1);
    two_keys_match(both, (9, 0), store, (0, 2));
}

/// What the join of the first sums with the stores does with a row of each.
proof fn store_is_joined_to_first(first_row: Row, store: Row)
    requires
        first_row.len() == 10,
        store.len() == 3,
    ensures
        passes_all(is_store_of_first_sums(), first_row + store) == values_match(first_row[1], store[0]),
        evaluate_each(first_sums_of_store(), first_row + store) == first_and_store(
            first_row,
            store,
        ),
        first_and_store(first_row, store).len() == 10,
{
    let keys = (seq![1usize], seq![0usize]);
    let kept = (seq![0usize, 2, 3, 4, 5, 6, 7, 8], seq![1usize, 2]);
    keys_are_compared(first_row, store, keys.0, keys.1);
    columns_are_kept(first_row, store, kept.0, kept.1);
    one_key_matches(first_row, 1, store, 0);
}

/// What the join of the later sums with the first sums and their stores does with a row of
/// each.
proof fn later_is_joined_to_first_of_store(later_row: Row, with_store: Row)
    requires
        later_row.len() == 10,
        with_store.len() == 10,
    ensures
        passes_all(is_week_before_in_same_store(), later_row + with_store) == {
            &&& values_match(later_row[9], with_store[0])
            &&& values_match(later_row[1], with_store[9])
        },
        evaluate_each(sums_of_both_weeks_and_store_name(), later_row + with_store) == pick_columns(
            later_row,
            seq![1usize, 2, 3, 4, 5, 6, 7, 8],
        ) + pick_columns(with_store, seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8]),
{
    let keys = (seq![9usize, 1], seq![0usize, 9]);
    let kept = (seq![1usize, 2, 3, 4, 5, 6, 7, 8], seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8]);
    keys_are_compared(later_row, with_store, keys.0, keys.1);
    columns_are_kept(later_row, with_store, kept.0, kept.1);
    two_keys_match(later_row, (9, 1), with_store, (0, 9));
}

/// Both orders of the joins keep the same columns of the three rows.
proof fn both_orders_keep_the_same_columns(later_row: Row, first_row: Row, store: Row)
    requires
        later_row.len() == 10,
        first_row.len() == 10,
        store.len() == 3,
    ensures
        pick_columns(
            later_and_first(later_row, first_row),
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16],
        ) + pick_columns(store, seq![1usize]) == pick_columns(
            later_row,
            seq![1usize, 2, 3, 4, 5, 6, 7, 8],
        ) + pick_columns(
            first_and_store(first_row, store),
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8],
        ),
        later_and_first(later_row, first_row)[9] == first_row[1],
        later_and_first(later_row, first_row)[0] == later_row[1],
        first_and_store(first_row, store)[0] == first_row[0],
        first_and_store(first_row, store)[9] == store[2],
{
    let both = later_and_first(later_row, first_row);
    let with_store = first_and_store(first_row, store);
    assert(both =~= seq![
        later_row[1],
        later_row[2],
        later_row[3],
        later_row[4],
        later_row[5],
        later_row[6],
        later_row[7],
        later_row[8],
        first_row[0],
        first_row[1],
        first_row[2],
        first_row[3],
        first_row[4],
        first_row[5],
        first_row[6],
        first_row[7],
        first_row[8],
    ]);
    assert(with_store =~= seq![
        first_row[0],
        first_row[2],
        first_row[3],
        first_row[4],
        first_row[5],
        first_row[6],
        first_row[7],
        first_row[8],
        store[1],
        store[2],
    ]);
    let kept = seq![
        later_row[1],
        later_row[2],
        later_row[3],
        later_row[4],
        later_row[5],
        later_row[6],
        later_row[7],
        later_row[8],
        first_row[0],
        first_row[2],
        first_row[3],
        first_row[4],
        first_row[5],
        first_row[6],
        first_row[7],
        first_row[8],
        store[1],
    ];
    assert(pick_columns(both, seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16])
        + pick_columns(store, seq![1usize]) =~= kept);
    assert(pick_columns(later_row, seq![1usize, 2, 3, 4, 5, 6, 7, 8]) + pick_columns(
        with_store,
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8],
    ) =~= kept);
}

/// Both orders of the joins return the same for a row of each input.
proof fn both_orders_return_the_same(later_row: Row, first_row: Row, store: Row)
    requires
        later_row.len() == 10,
        first_row.len() == 10,
        store.len() == 3,
    ensures
        rows_of_first_two_joined(
            is_week_before(),
            sums_of_both_weeks(),
            is_same_store(),
            sums_and_store_name(),
            later_row,
            first_row,
            store,
        ) == rows_of_last_two_joined(
            is_store_of_first_sums(),
            first_sums_of_store(),
            is_week_before_in_same_store(),
            sums_of_both_weeks_and_store_name(),
            later_row,
            first_row,
            store,
        ),
{
    later_and_first_are_joined(later_row, first_row);
    store_is_joined_to_both(later_and_first(later_row, first_row), store);
    store_is_joined_to_first(first_row, store);
    later_is_joined_to_first_of_store(later_row, first_and_store(first_row, store));
    both_orders_keep_the_same_columns(later_row, first_row, store);
}

/// The plan pairs the later sums with the first sums of every store a year earlier, and then
/// keeps the pairs of the same store. The same rows come from finding the store of the first
/// sums before pairing them with the later sums of the same store.
proof fn stores_can_be_found_first(later: Rows, first: Rows, stores: Rows)
    requires
        forall|row: Row| #[trigger] later.count(row) > 0 ==> row.len() == 10,
        forall|row: Row| #[trigger] first.count(row) > 0 ==> row.len() == 10,
        forall|row: Row| #[trigger] stores.count(row) > 0 ==> row.len() == 3,
    ensures
        sums_of_same_store(later, first, stores) == project(
            filter(
                product(later, first_sums_with_stores(first, stores)),
                is_week_before_in_same_store(),
            ),
            sums_of_both_weeks_and_store_name(),
        ),
{
    assert forall|later_row: Row, first_row: Row, store: Row|
        later.count(later_row) > 0 && first.count(first_row) > 0 && stores.count(store) > 0
            implies #[trigger] rows_of_first_two_joined(
        is_week_before(),
        sums_of_both_weeks(),
        is_same_store(),
        sums_and_store_name(),
        later_row,
        first_row,
        store,
    ) == rows_of_last_two_joined(
        is_store_of_first_sums(),
        first_sums_of_store(),
        is_week_before_in_same_store(),
        sums_of_both_weeks_and_store_name(),
        later_row,
        first_row,
        store,
    ) by {
        both_orders_return_the_same(later_row, first_row, store);
    }
    joins_can_be_regrouped(
        later,
        first,
        stores,
        is_week_before(),
        sums_of_both_weeks(),
        is_same_store(),
        sums_and_store_name(),
        is_store_of_first_sums(),
        first_sums_of_store(),
        is_week_before_in_same_store(),
        sums_of_both_weeks_and_store_name(),
    );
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
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost sums = weekly_sums(all_tables, given);
    proof {
        plan_is_growth_of_sums(all_tables, given, functions@);
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(all_tables[3] == table_rows(tables[3].rows_by_row_group()));
        assert(all_tables[4] == table_rows(tables[4].rows_by_row_group()));
        assert(all_tables[5] == table_rows(tables[5].rows_by_row_group()));
    }
    let weeks_of_a_year = read_int32_constant(constants, 10);
    let row_count = read_count_constant(constants, 12);
    let offset = read_count_constant(constants, 13);

    // The weeks that the plan keeps sums of: those with a date in the twelve months after the
    // first twelve, and those with a date in the first twelve. Only their sales are summed up.
    let ghost later_week_rows = weeks_of_dates(all_tables[2], is_in_later_months(given));
    let ghost first_week_rows = weeks_of_dates(all_tables[4], is_in_first_months(given));
    let ghost wanted_week_rows = union_all(later_week_rows, first_week_rows);
    let week_types = vec![Type::Int32];
    assert(week_types@ =~= seq![Type::Int32]);
    let wanted_weeks = unite_rows(
        find_later_weeks(dispatcher, constants, &tables[2]),
        find_first_weeks(dispatcher, constants, &tables[4]),
        &week_types,
    );
    assert(sends_exactly(wanted_weeks, wanted_week_rows, week_types@));
    proof {
        projected_rows_have_all_columns(
            filter(project(all_tables[2], week_and_month()), is_in_later_months(given)),
            first_column(),
        );
        projected_rows_have_all_columns(
            filter(project(all_tables[4], week_and_month()), is_in_first_months(given)),
            first_column(),
        );
        assert(are_week_rows(wanted_week_rows));
    }

    // The sums of these weeks are read twice: for the later months and for the first ones.
    let (source, Ghost(kept_sums)) = sum_weekly_sales(
        dispatcher,
        constants,
        tables,
        wanted_weeks,
        Ghost(wanted_week_rows),
    );
    let (mut readers, shared) = share_rows(source, 2);
    let ghost both_readers = readers@;
    let sums_to_be_first = readers.pop().unwrap();
    let sums_to_be_later = readers.pop().unwrap();
    assert(sums_to_be_first == both_readers[1] && sums_to_be_later == both_readers[0]);
    assert(sends_exactly(sums_to_be_later, kept_sums, week_sum_types()));
    assert(sends_exactly(sums_to_be_first, kept_sums, week_sum_types()));

    // The later sums: those of the weeks with a date in the twelve months after the first
    // twelve, with the id of their store and the week a year earlier.
    let later_weeks = find_later_weeks(dispatcher, constants, &tables[2]);
    let sums_of_later_weeks = join_sums_with_weeks(
        sums_to_be_later,
        later_weeks,
        Ghost(kept_sums),
        Ghost(sums),
        Ghost(later_week_rows),
        Ghost(wanted_week_rows),
    );
    let ghost rows_of_later_weeks = sums_of_weeks(sums, later_week_rows);
    let sums_of_week_types = vec![
        Type::Int32,
        Type::Int32,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        Type::Int32,
    ];
    assert(sums_of_week_types@ =~= types_of_sums_of_week());
    let store_columns = vec![0, 1];
    let store_types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(store_columns@) =~= store_key_and_id());
        assert(pick_columns(tables[3].column_types(), store_columns@) =~= store_types@);
    }
    let stores = scan_rows(dispatcher, &tables[3], store_columns);
    let ghost store_rows = project(all_tables[3], store_key_and_id());
    assert(sends_exactly(stores, store_rows, store_types@));
    let sums_with_id_types = vec![
        Type::Int32,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        Type::Utf8,
    ];
    let (keys, keys_of_stores) = (vec![1], vec![0]);
    let (kept, kept_of_stores) = (vec![0, 2, 3, 4, 5, 6, 7, 8], vec![1]);
    proof {
        assert(equal_columns(keys@, 10, keys_of_stores@) =~= is_store_of_sums());
        assert(joined_columns(kept@, 10, kept_of_stores@) =~= sums_and_store_id());
        assert(pick_columns(sums_of_week_types@, kept@) + pick_columns(
            store_types@,
            kept_of_stores@,
        ) =~= sums_with_id_types@);
    }
    let sums_with_id = join_on_equal_columns(
        sums_of_later_weeks,
        stores,
        (&sums_of_week_types, &store_types),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    let ghost rows_with_id = project(
        filter(product(rows_of_later_weeks, store_rows), is_store_of_sums()),
        sums_and_store_id(),
    );
    assert(sends_exactly(sums_with_id, rows_with_id, sums_with_id_types@));
    let id_and_sums_types = vec![
        Type::Int32,
        Type::Utf8,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
    ];
    let picked = vec![0, 8, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(read_columns(picked@) =~= week_store_id_and_sums());
        assert(pick_columns(sums_with_id_types@, picked@) =~= id_and_sums_types@);
    }
    let id_and_sums = pick_columns_of(sums_with_id, picked, Ghost(sums_with_id_types@));
    assert(sends_exactly(
        id_and_sums,
        project(rows_with_id, week_store_id_and_sums()),
        id_and_sums_types@,
    ));
    let later_types = vec![
        Type::Int32,
        Type::Utf8,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        Type::Int32,
    ];
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        column(8),
        arithmetic(
            column(0),
            ArithmeticOperator::Subtract,
            constant(weeks_of_a_year),
            int32_numbers(),
        ),
    ];
    assert(expression_views(outputs@) =~= sums_and_week_before(given));
    let later = compute_rows(id_and_sums, outputs, &id_and_sums_types, &later_types);
    let ghost later_rows = later_sums(sums, all_tables, given);
    assert(sends_exactly(later, later_rows, later_types@));

    // The first sums: those of the weeks with a date in the first twelve months, with the
    // name and the id of their store.
    let first_weeks = find_first_weeks(dispatcher, constants, &tables[4]);
    let first = join_sums_with_weeks(
        sums_to_be_first,
        first_weeks,
        Ghost(kept_sums),
        Ghost(sums),
        Ghost(first_week_rows),
        Ghost(wanted_week_rows),
    );
    let ghost first_rows = first_sums(sums, all_tables, given);
    assert(sends_exactly(first, first_rows, sums_of_week_types@));
    let named_store_columns = vec![0, 5, 1];
    let named_store_types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(named_store_columns@) =~= store_key_name_and_id());
        assert(pick_columns(tables[5].column_types(), named_store_columns@)
            =~= named_store_types@);
    }
    let named_stores = scan_rows(dispatcher, &tables[5], named_store_columns);
    let ghost named_store_rows = project(all_tables[5], store_key_name_and_id());
    assert(sends_exactly(named_stores, named_store_rows, named_store_types@));
    let first_with_store_types = vec![
        Type::Int32,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        Type::Utf8,
        Type::Utf8,
    ];
    let (keys, keys_of_stores) = (vec![1], vec![0]);
    let (kept, kept_of_stores) = (vec![0, 2, 3, 4, 5, 6, 7, 8], vec![1, 2]);
    proof {
        assert(equal_columns(keys@, 10, keys_of_stores@) =~= is_store_of_first_sums());
        assert(joined_columns(kept@, 10, kept_of_stores@) =~= first_sums_of_store());
        assert(pick_columns(sums_of_week_types@, kept@) + pick_columns(
            named_store_types@,
            kept_of_stores@,
        ) =~= first_with_store_types@);
    }
    let first_with_store = join_on_equal_columns(
        first,
        named_stores,
        (&sums_of_week_types, &named_store_types),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    let ghost first_with_store_rows = first_sums_with_stores(first_rows, named_store_rows);
    assert(sends_exactly(first_with_store, first_with_store_rows, first_with_store_types@));

    // The later sums with the first sums of the same store a year earlier.
    let both_types = vec![
        Type::Utf8,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        Type::Int32,
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        create_sum_type(),
        Type::Utf8,
    ];
    let (keys, keys_of_first) = (vec![9, 1], vec![0, 9]);
    let (kept, kept_of_first) = (vec![1, 2, 3, 4, 5, 6, 7, 8], vec![0, 1, 2, 3, 4, 5, 6, 7, 8]);
    proof {
        assert(equal_columns(keys@, 10, keys_of_first@) =~= is_week_before_in_same_store());
        assert(joined_columns(kept@, 10, kept_of_first@)
            =~= sums_of_both_weeks_and_store_name());
        assert(pick_columns(later_types@, kept@) + pick_columns(
            first_with_store_types@,
            kept_of_first@,
        ) =~= both_types@);
    }
    let both = join_on_equal_columns(
        later,
        first_with_store,
        (&later_types, &first_with_store_types),
        (keys, keys_of_first),
        (kept, kept_of_first),
    );
    let ghost both_rows = sums_of_same_store(later_rows, first_rows, named_store_rows);
    proof {
        projected_rows_have_all_columns(
            project(
                project(
                    filter(product(rows_of_later_weeks, store_rows), is_store_of_sums()),
                    sums_and_store_id(),
                ),
                week_store_id_and_sums(),
            ),
            sums_and_week_before(given),
        );
        projected_rows_have_all_columns(
            filter(product(sums, first_week_rows), is_week_of_date()),
            first_ten_columns(),
        );
        projected_rows_have_all_columns(all_tables[5], store_key_name_and_id());
        stores_can_be_found_first(later_rows, first_rows, named_store_rows);
    }
    assert(sends_exactly(both, both_rows, both_types@));

    // The first rows in the order of the stores and weeks. The order reads the name, the id
    // and the week, which the ratios below pass on as they are, so the rows are sorted and cut
    // before the ratios are calculated: only the rows that are sent get their ratios.
    let order = vec![
        OrderBy::new(16, false, true),
        OrderBy::new(0, false, true),
        OrderBy::new(8, false, true),
    ];
    let ghost source_keys = sort_keys(order@);
    assert(source_keys =~= by_store_and_week_of_sums());
    let sorted = sort_and_limit_rows(both, order, row_count, offset, Ghost(both_types@));
    let ghost first_sums_in_order = limit(sort(both_rows, source_keys), given[12], given[13]);
    assert(sends_in_order(sorted, first_sums_in_order, both_types@));

    // How much each of the first sums is of the later sum, with the name of the store first.
    let growth_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    let outputs = vec![
        column(16),
        column(0),
        column(8),
        divide_sums(9, 1),
        divide_sums(10, 2),
        divide_sums(11, 3),
        divide_sums(12, 4),
        divide_sums(13, 5),
        divide_sums(14, 6),
        divide_sums(15, 7),
    ];
    assert(expression_views(outputs@) =~= store_and_growth());
    let growth = compute_rows(sorted, outputs, &both_types, &growth_types);
    let ghost growth_in_order = project_in_order(first_sums_in_order, store_and_growth());
    assert(sends_in_order(growth, growth_in_order, growth_types@));
    let picked = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    proof {
        assert(read_columns(picked@) =~= first_ten_columns());
    }
    let ghost answer_types = pick_columns(growth_types@, picked@);
    let ordered = pick_columns_of(growth, picked, Ghost(growth_types@));
    let ghost sent_answers = project_in_order(growth_in_order, first_ten_columns());
    assert(sends_in_order(ordered, sent_answers, answer_types));

    // What is sent like that is an answer of the plan, which calculates the ratios of all rows
    // before it sorts them.
    let ghost growth_rows = project(both_rows, store_and_growth());
    let ghost sorted_answers = limit(sort(growth_rows, by_store_and_week()), given[12], given[13]);
    let ghost answers = project_in_order(sorted_answers, first_ten_columns());
    proof {
        assert(order_as_their_sources(
            both_rows,
            store_and_growth(),
            by_store_and_week(),
            source_keys,
        )) by {
            assert forall|k: int, row: Row|
                0 <= k < 3 && both_rows.count(row) > 0 implies #[trigger] evaluate(
                by_store_and_week()[k].expression,
                evaluate_each(store_and_growth(), row),
            ) == evaluate(source_keys[k].expression, row) by {
                assert(evaluate_each(store_and_growth(), row)[k] == evaluate(
                    store_and_growth()[k],
                    row,
                ));
            }
        }
        assert forall|output: Seq<Row>| #[trigger] sent_answers(output) implies answers(output) by {
            let first = choose|first: Seq<Row>| #[trigger]
                growth_in_order(first) && output == first.map_values(
                    |row: Row| evaluate_each(first_ten_columns(), row),
                );
            projection_can_follow_sort_and_limit(
                both_rows,
                store_and_growth(),
                by_store_and_week(),
                source_keys,
                given[12],
                given[13],
                first,
            );
            assert(sorted_answers(first));
        }
        sends_one_of_more_answers(ordered, sent_answers, answers, answer_types);
    }
    let whole = run_with_source(shared, ordered);
    assert(answers == growth_of_sums(sums, all_tables, given));
    return_in_order(whole, Ghost(answers), Ghost(answer_types))
}

} // verus!
