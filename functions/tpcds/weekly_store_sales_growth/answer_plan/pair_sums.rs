//! The chain that pairs the sums of a week and store with those of the week a year later: the
//! plan from the sales to the rows that it sorts, for some of the stores and some of the weeks.

use super::growth_of_some::{
    has_values_of_tables, have_weeks, later_sums_of, pairs_in_stores, sums_in_stores,
    sums_with_ids,
};
use super::kit_compute::compute_rows;
use super::kit_expression::{arithmetic, column, constant, expression_views};
use super::kit_join::{
    columns_are_kept, equal_columns, join_on_equal_columns, joined_columns, keys_are_compared,
    one_key_matches, two_keys_match, values_match,
};
use super::kit_join_order::{
    joins_can_be_regrouped, projected_rows_have_all_columns, rows_of_first_two_joined,
    rows_of_last_two_joined,
};
use super::kit_pick::pick_columns_of;
use super::kit_rows::sends_exactly;
use super::kit_scalar::int32_numbers;
use super::kit_share::run_with_source;
use super::kit_union::unite_rows;
use super::kit_value::read_int32_constant;
use super::merge_sums::week_sum_types;
use super::plan_parts::{
    first_ten_columns, is_same_store, is_store_of_sums, is_week_before, is_week_of_date,
    sums_and_store_id, sums_and_store_name, sums_and_week_before, sums_of_both_weeks,
    sums_of_same_store, sums_of_weeks, week_store_id_and_sums,
};
use super::share_with_two::share_with_two;
use super::wanted_dates::are_week_rows;
use super::weekly_sales::{read_of, sum_sales_in_stores};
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
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns, union_all};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The types of a week, a store, the seven sums, and the week again.
spec fn types_of_sums_of_week() -> Seq<Type> {
    week_sum_types().push(Type::Int32)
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

/// The types of a pair of sums.
pub open spec fn pair_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ]
}

pub fn create_pair_types() -> (types: Vec<Type>)
    ensures
        types@ == pair_types(),
{
    let types = vec![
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
    assert(types@ =~= pair_types());
    types
}

/// The types of the key and the id of a store.
pub open spec fn store_id_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of the key, the name and the id of a store.
pub open spec fn named_store_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

/// The types of the later sums: the week, the id of the store, the seven sums and the week a
/// year earlier.
spec fn later_sum_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
    ]
}

/// Sends the sums of each week once for each of `weeks` that is that week, with that week after
/// them.
fn join_sums_with_weeks(
    sums: RecordBatchOperatorSpec,
    weeks: RecordBatchOperatorSpec,
    Ghost(sum_rows): Ghost<Rows>,
    Ghost(week_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        weeks.worker_count() == sums.worker_count(),
        sends_exactly(sums, sum_rows, week_sum_types()),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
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
    join_on_equal_columns(
        sums,
        weeks,
        (&sum_types, &week_types),
        (keys, keys_of_weeks),
        (kept, kept_of_weeks),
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

/// Sends the later sums: those of `weeks`, with the id of their store and the week a year
/// earlier.
fn find_later_sums(
    constants: &RecordBatch,
    (sums, weeks, stores): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(sum_rows): Ghost<Rows>,
    Ghost(week_rows): Ghost<Rows>,
    Ghost(store_rows): Ghost<Rows>,
) -> (later: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        weeks.worker_count() == sums.worker_count(),
        stores.worker_count() == sums.worker_count(),
        sends_exactly(sums, sum_rows, week_sum_types()),
        sends_exactly(weeks, week_rows, seq![Type::Int32]),
        sends_exactly(stores, store_rows, store_id_types()),
    ensures
        later.worker_count() == sums.worker_count(),
        sends_exactly(
            later,
            later_sums_of(sum_rows, week_rows, store_rows, constants.rows()[0]),
            later_sum_types(),
        ),
{
    let ghost given = constants.rows()[0];
    let weeks_of_a_year = read_int32_constant(constants, 10);
    let sums_of_later = join_sums_with_weeks(sums, weeks, Ghost(sum_rows), Ghost(week_rows));
    let ghost rows_of_weeks = sums_of_weeks(sum_rows, week_rows);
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
    let store_types = vec![Type::Int32, Type::Utf8];
    assert(store_types@ =~= store_id_types());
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
        sums_of_later,
        stores,
        (&sums_of_week_types, &store_types),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    let ghost rows_with_id = sums_with_ids(rows_of_weeks, store_rows);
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
    assert(later_types@ =~= later_sum_types());
    later
}

fn create_later_sum_types() -> (types: Vec<Type>)
    ensures
        types@ == later_sum_types(),
{
    let types = vec![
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
    assert(types@ =~= later_sum_types());
    types
}

/// Sends the later sums with the first sums of the same store a year earlier, and the name of
/// the store.
fn join_later_with_first(
    (later, first, stores): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(later_rows): Ghost<Rows>,
    Ghost(first_rows): Ghost<Rows>,
    Ghost(store_rows): Ghost<Rows>,
) -> (both: RecordBatchOperatorSpec)
    requires
        first.worker_count() == later.worker_count(),
        stores.worker_count() == later.worker_count(),
        sends_exactly(later, later_rows, later_sum_types()),
        sends_exactly(first, first_rows, types_of_sums_of_week()),
        sends_exactly(stores, store_rows, named_store_types()),
        forall|row: Row| #[trigger] later_rows.count(row) > 0 ==> row.len() == 10,
        forall|row: Row| #[trigger] first_rows.count(row) > 0 ==> row.len() == 10,
        forall|row: Row| #[trigger] store_rows.count(row) > 0 ==> row.len() == 3,
    ensures
        both.worker_count() == later.worker_count(),
        sends_exactly(both, sums_of_same_store(later_rows, first_rows, store_rows), pair_types()),
{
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
    let types_of_stores = vec![Type::Int32, Type::Utf8, Type::Utf8];
    assert(types_of_stores@ =~= named_store_types());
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
            types_of_stores@,
            kept_of_stores@,
        ) =~= first_with_store_types@);
    }
    let first_with_store = join_on_equal_columns(
        first,
        stores,
        (&sums_of_week_types, &types_of_stores),
        (keys, keys_of_stores),
        (kept, kept_of_stores),
    );
    let ghost first_with_store_rows = first_sums_with_stores(first_rows, store_rows);
    assert(sends_exactly(first_with_store, first_with_store_rows, first_with_store_types@));

    // The later sums with the first sums of the same store a year earlier.
    let both_types = create_pair_types();
    let later_types = create_later_sum_types();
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
    proof {
        stores_can_be_found_first(later_rows, first_rows, store_rows);
    }
    both
}

/// The rows of what is joined have all their columns.
proof fn joined_sums_have_all_columns(sums: Rows, weeks: (Rows, Rows), ids: Rows, constants: Row)
    ensures
        forall|row: Row| #[trigger]
            later_sums_of(sums, weeks.0, ids, constants).count(row) > 0 ==> row.len() == 10,
        forall|row: Row| #[trigger] sums_of_weeks(sums, weeks.1).count(row) > 0 ==> row.len() == 10,
{
    projected_rows_have_all_columns(
        project(sums_with_ids(sums_of_weeks(sums, weeks.0), ids), week_store_id_and_sums()),
        sums_and_week_before(constants),
    );
    projected_rows_have_all_columns(
        filter(product(sums, weeks.1), is_week_of_date()),
        first_ten_columns(),
    );
}

/// What the parts of the plan read that find the pairs of sums: the later weeks, the first
/// weeks, the keys of the stores whose sales are read, the key and the id of all stores, and
/// the key, the name and the id of the stores of the pairs.
pub struct PairInputs {
    pub later_weeks: RecordBatchOperatorSpec,
    pub first_weeks: RecordBatchOperatorSpec,
    pub keys: RecordBatchOperatorSpec,
    pub store_ids: RecordBatchOperatorSpec,
    pub stores: RecordBatchOperatorSpec,
}

/// The rows that each of these sends.
pub ghost struct PairRows {
    pub weeks: (Rows, Rows),
    pub keys: Rows,
    pub store_ids: Rows,
    pub stores: Rows,
}

impl PairInputs {
    pub open spec fn send(self, rows: PairRows, worker_count: nat) -> bool {
        &&& self.later_weeks.worker_count() == worker_count
        &&& self.first_weeks.worker_count() == worker_count
        &&& self.keys.worker_count() == worker_count
        &&& self.store_ids.worker_count() == worker_count
        &&& self.stores.worker_count() == worker_count
        &&& sends_exactly(self.later_weeks, rows.weeks.0, seq![Type::Int32])
        &&& sends_exactly(self.first_weeks, rows.weeks.1, seq![Type::Int32])
        &&& sends_exactly(self.keys, rows.keys, seq![Type::Int32])
        &&& sends_exactly(self.store_ids, rows.store_ids, store_id_types())
        &&& sends_exactly(self.stores, rows.stores, named_store_types())
    }
}

/// Sends the pairs of the later and the first sums of the same store that are a year apart, of
/// the weeks and the stores of `inputs`.
pub fn find_pairs(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    inputs: PairInputs,
    Ghost(rows): Ghost<PairRows>,
) -> (pairs: RecordBatchOperatorSpec)
    requires
        inputs.send(rows, worker_count(*dispatcher)),
        rows.store_ids == read_of(rows_of_tables(tables@), constants.rows()[0]).store_ids,
        are_week_rows(rows.weeks.0),
        are_week_rows(rows.weeks.1),
        forall|store: Row| #[trigger] rows.stores.count(store) > 0 ==> store.len() == 3,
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
            pairs_in_stores(
                read_of(rows_of_tables(tables@), constants.rows()[0]),
                rows.weeks,
                rows.keys,
                rows.stores,
            ),
            pair_types(),
        ),
{
    let ghost read = read_of(rows_of_tables(tables@), constants.rows()[0]);
    let ghost wanted_rows = union_all(rows.weeks.0, rows.weeks.1);
    let PairInputs { later_weeks, first_weeks, keys, store_ids, stores } = inputs;
    let (later_to_read, later_to_join, shared_later) = share_with_two(later_weeks);
    let (first_to_read, first_to_join, shared_first) = share_with_two(first_weeks);
    let week_types = vec![Type::Int32];
    assert(week_types@ =~= seq![Type::Int32]);
    let wanted_weeks = unite_rows(later_to_read, first_to_read, &week_types);
    assert(sends_exactly(wanted_weeks, wanted_rows, week_types@));
    let sums = sum_sales_in_stores(
        dispatcher,
        constants,
        tables,
        (wanted_weeks, keys),
        Ghost(wanted_rows),
        Ghost(rows.keys),
    );
    let ghost sum_rows = sums_in_stores(read, wanted_rows, rows.keys);
    let (sums_to_be_later, sums_to_be_first, shared_sums) = share_with_two(sums);
    let later = find_later_sums(
        constants,
        (sums_to_be_later, later_to_join, store_ids),
        Ghost(sum_rows),
        Ghost(rows.weeks.0),
        Ghost(rows.store_ids),
    );
    let first = join_sums_with_weeks(
        sums_to_be_first,
        first_to_join,
        Ghost(sum_rows),
        Ghost(rows.weeks.1),
    );
    let ghost later_rows = later_sums_of(
        sum_rows,
        rows.weeks.0,
        rows.store_ids,
        constants.rows()[0],
    );
    let ghost first_rows = sums_of_weeks(sum_rows, rows.weeks.1);
    proof {
        joined_sums_have_all_columns(
            sum_rows,
            rows.weeks,
            rows.store_ids,
            constants.rows()[0],
        );
    }
    let both = join_later_with_first(
        (later, first, stores),
        Ghost(later_rows),
        Ghost(first_rows),
        Ghost(rows.stores),
    );
    let with_sums = run_with_source(shared_sums, both);
    let with_first = run_with_source(shared_first, with_sums);
    run_with_source(shared_later, with_first)
}

} // verus!
