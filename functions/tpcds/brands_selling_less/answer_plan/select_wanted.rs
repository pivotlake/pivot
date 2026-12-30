//! The scans of the sales and the returns: they read the item of each row first, and for a sale its
//! date, and the other columns only of the rows whose item is of the category and, for a sale,
//! whose date is in one of the two years.

use super::chunk_chains::{date_positions, dates_of, item_positions, items_of};
use super::details::are_same;
use super::kit_expression::{self, column, compare, constant, expression_views, text};
use super::kit_filter::keep_rows;
use super::kit_rows::sends_exactly;
use super::kit_scan::scan_rows;
use super::kit_value::ExecValue;
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys, select_rows_with_keys};
use super::plan_values::PlanValues;
use super::read_rows::types_of;
use super::tables::{category_value, date_types, item_types};
use super::wanted::{
    Wanted, flag_of_year, ids_of_item, is_date_in, is_item_with, is_wanted, is_wanted_row,
    item_column,
};
use super::year_flags::are_years_of;
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, sends_types, worker_count};
use sql_semantics::query::{rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate, evaluate_operands, or};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns that are read of an item to find those of the category: its key and its category.
pub open spec fn key_and_category() -> Seq<usize> {
    seq![0, 12]
}

pub open spec fn is_second(value: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(1)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(value)),
    }
}

/// The items of the category, by their key and their category.
pub open spec fn category_keys(item_table: Seq<Seq<Row>>, category: Value) -> Rows {
    filter(
        project(table_rows(item_table), read_columns(key_and_category())),
        seq![is_second(category)],
    )
}

/// The dates in the two years, by their key and their year.
pub open spec fn date_keys(date_table: Seq<Seq<Row>>, years: Seq<Value>) -> Rows {
    filter(
        project(table_rows(date_table), read_columns(date_positions())),
        seq![Expression::Or(seq![is_second(years[0]), is_second(years[1])])],
    )
}

fn find_category_keys(
    dispatcher: &DataFlowDispatcher,
    item_table: &Arc<ParquetTable>,
    category: Option<Vec<u8>>,
) -> (keys: RecordBatchOperatorSpec)
    requires
        has_readable_columns(item_table.column_types(), item_positions()),
        pick_columns(item_table.column_types(), item_positions()) == item_types(),
    ensures
        keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            keys,
            category_keys(item_table.rows_by_row_group(), category_value(category)),
            seq![Type::Int32, Type::Utf8],
        ),
{
    let columns = vec![0, 12];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        let positions = item_positions();
        assert(positions[0] == 0 && positions[1] == 12);
        assert(pick_columns(item_table.column_types(), positions)[0] == item_types()[0]);
        assert(pick_columns(item_table.column_types(), positions)[1] == item_types()[1]);
        assert(columns@ =~= key_and_category());
        assert(pick_columns(item_table.column_types(), columns@) =~= types@);
        assert(types@ =~= seq![Type::Int32, Type::Utf8]);
    }
    let items = scan_rows(dispatcher, item_table, columns);
    let ghost value = category_value(category);
    let given = match category {
        Some(category) => text(category),
        None => constant(ExecValue::Null),
    };
    let conditions = vec![compare(column(1), CompareType::Equal, given)];
    assert(expression_views(conditions@) =~= seq![is_second(value)]);
    keep_rows(items, conditions, &types)
}

fn find_date_keys(
    dispatcher: &DataFlowDispatcher,
    date_table: &Arc<ParquetTable>,
    years: Option<(i32, i32)>,
    Ghost(values): Ghost<Seq<Value>>,
) -> (keys: RecordBatchOperatorSpec)
    requires
        has_readable_columns(date_table.column_types(), date_positions()),
        pick_columns(date_table.column_types(), date_positions()) == date_types(),
        are_years_of(years, values),
    ensures
        keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            keys,
            date_keys(date_table.rows_by_row_group(), values),
            seq![Type::Int32, Type::Int32],
        ),
{
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(columns@ =~= date_positions());
        assert(date_types() =~= types@);
        assert(types@ =~= seq![Type::Int32, Type::Int32]);
    }
    let dates = scan_rows(dispatcher, date_table, columns);
    let (later, earlier) = match years {
        Some((later, earlier)) => (
            constant(ExecValue::Integer(later as i128)),
            constant(ExecValue::Integer(earlier as i128)),
        ),
        None => (constant(ExecValue::Null), constant(ExecValue::Null)),
    };
    let either = vec![
        compare(column(1), CompareType::Equal, later),
        compare(column(1), CompareType::Equal, earlier),
    ];
    assert(expression_views(either@) =~= seq![is_second(values[0]), is_second(values[1])]);
    let conditions = vec![kit_expression::or(either)];
    assert(expression_views(conditions@) =~= seq![
        Expression::Or(seq![is_second(values[0]), is_second(values[1])]),
    ]);
    keep_rows(dates, conditions, &types)
}

/// What the expressions give for a row is there if the row is.
proof fn source_row_is_projected(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        rows.count(row) > 0,
    ensures
        project(rows, expressions).count(evaluate_each(expressions, row)) > 0,
{
    project_adds_a_row(rows.remove(row), expressions, row);
    assert(rows.remove(row).insert(row) =~= rows);
}

/// The types of the columns that are read of a row of this kind.
pub fn list_types_of(kind: usize) -> (types: Vec<Type>)
    ensures
        types@ == types_of(kind as int),
{
    let amount = Type::Decimal { precision: 7, scale: 2 };
    let types = if kind < 3 {
        vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, amount]
    } else {
        vec![Type::Int32, Type::Int32, Type::Int32, amount]
    };
    assert(types@ =~= types_of(kind as int));
    types
}

/// The key of a wanted item is one of the category's keys.
proof fn wanted_item_has_a_key(item_table: Seq<Seq<Row>>, category: Value, key: Value, ids: Seq<Value>)
    requires
        is_item_with(items_of(item_table), category, key, ids),
    ensures
        is_equal_to_a_key(key, category_keys(item_table, category), 0),
{
    reveal_with_fuel(evaluate, 2);
    let all = table_rows(item_table);
    let columns = read_columns(item_positions());
    a_scan_is_a_projection(item_table, item_positions());
    let item = choose|item: Row| #[trigger]
        items_of(item_table).count(item) > 0 && are_same(item[1], category) && item[0] == key
            && ids_of_item(item) == ids;
    projected_row_has_a_source(all, columns, item);
    let source = choose|source: Row| #[trigger]
        all.count(source) > 0 && evaluate_each(columns, source) == item;
    let key_columns = read_columns(key_and_category());
    let key_row = evaluate_each(key_columns, source);
    source_row_is_projected(all, key_columns, source);
    assert(item[0] == evaluate(columns[0], source) && item[1] == evaluate(columns[1], source));
    assert(key_row[0] == item[0] && key_row[1] == item[1]);
    let conditions = seq![is_second(category)];
    assert(evaluate(conditions[0], key_row) == Value::Boolean(true));
    assert(passes_all(conditions, key_row));
    assert(category_keys(item_table, category).count(key_row) > 0);
}

/// The second value of a row is equal to a number, or it is not.
proof fn numbers_are_compared(row: Row, value: Value)
    requires
        value is Integer,
        row[1] is Integer,
    ensures
        evaluate(is_second(value), row) == Value::Boolean(row[1] == value),
{
    reveal_with_fuel(evaluate, 2);
}

/// One of two conditions is enough.
proof fn either_is_enough(either: Seq<Expression>, which: int, row: Row)
    requires
        either.len() == 2,
        0 <= which < 2,
        evaluate(either[which], row) == Value::Boolean(true),
        evaluate(either[1 - which], row) is Boolean,
    ensures
        passes_all(seq![Expression::Or(either)], row),
{
    let values = evaluate_operands(either, row);
    assert(values[which] == Value::Boolean(true));
    assert(values[1 - which] is Boolean);
    assert(evaluate(Expression::Or(either), row) == or(values));
    assert(values.contains(Value::Boolean(true)));
    assert(or(values) == Value::Boolean(true));
}

/// The key of a date in one of the years is one of the dates' keys.
proof fn wanted_date_has_a_key(date_table: Seq<Seq<Row>>, years: Seq<Value>, key: Value, flag: int)
    requires
        years.len() == 2,
        years[0] is Integer == years[1] is Integer,
        is_date_in(dates_of(date_table), years, key, flag),
    ensures
        is_equal_to_a_key(key, date_keys(date_table, years), 0),
{
    a_scan_is_a_projection(date_table, date_positions());
    let date = choose|date: Row| #[trigger]
        dates_of(date_table).count(date) > 0 && date[0] == key && flag_of_year(date[1], years)
            == Some(flag);
    let either = seq![is_second(years[0]), is_second(years[1])];
    let which = if date[1] == years[0] {
        0int
    } else {
        1int
    };
    numbers_are_compared(date, years[0]);
    numbers_are_compared(date, years[1]);
    either_is_enough(either, which, date);
    assert(date_keys(date_table, years).count(date) > 0);
}

/// Reads `columns` of the rows of one kind. It leaves out only rows that are not wanted.
pub fn select_rows_of_kind(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    types: &Vec<Type>,
    item_table: &Arc<ParquetTable>,
    date_table: &Arc<ParquetTable>,
    values: PlanValues,
    kind: usize,
    Ghost(constants): Ghost<Row>,
    Ghost(wanted): Ghost<Wanted>,
) -> (batches: BoxedChain<RecordBatch>)
    requires
        kind < 6,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == types@,
        types@.len() >= 2,
        types@[item_column(kind as int)] == Type::Int32,
        kind < 3 ==> types@[1] == Type::Int32,
        has_readable_columns(item_table.column_types(), item_positions()),
        pick_columns(item_table.column_types(), item_positions()) == item_types(),
        has_readable_columns(date_table.column_types(), date_positions()),
        pick_columns(date_table.column_types(), date_positions()) == date_types(),
        values.is_right(constants),
        wanted.category == category_value(values.category),
        are_years_of(values.years, wanted.years),
        wanted.items == items_of(item_table.rows_by_row_group()),
        wanted.dates == dates_of(date_table.rows_by_row_group()),
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        sends_types(batches, types@),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) ==> {
                let arrived = rows_of_items(sent.flatten_alt(), rows_in());
                let rows = rows_with_columns(table.rows_by_row_group(), columns@);
                &&& arrived.subset_of(rows)
                &&& is_finished ==> arrived.filter(is_wanted(wanted, kind as int)) == rows.filter(
                    is_wanted(wanted, kind as int),
                )
            },
{
    let ghost positions = columns@;
    let ghost item_groups = item_table.rows_by_row_group();
    let ghost date_groups = date_table.rows_by_row_group();
    let ghost rows = rows_with_columns(table.rows_by_row_group(), positions);
    let ghost item_keys = category_keys(item_groups, wanted.category);
    let ghost year_keys = date_keys(date_groups, wanted.years);
    let ghost item_key_types = seq![Type::Int32, Type::Utf8];
    let ghost date_key_types = seq![Type::Int32, Type::Int32];
    let items = find_category_keys(dispatcher, item_table, values.category);
    let (chains, key_columns, filter_columns) = if kind < 3 {
        let dates = find_date_keys(dispatcher, date_table, values.years, Ghost(wanted.years));
        (vec![items, dates], vec![0, 0], vec![0, 1])
    } else {
        (vec![items], vec![0], vec![1])
    };
    let ghost key_rows = if kind < 3 {
        seq![item_keys, year_keys]
    } else {
        seq![item_keys]
    };
    let ghost key_types = if kind < 3 {
        seq![item_key_types, date_key_types]
    } else {
        seq![item_key_types]
    };
    let ghost (keys_at, filters_at) = (key_columns@, filter_columns@);
    let selected = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        types,
        chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let batches = selected.into_spec();
    proof {
        a_scan_is_a_projection(table.rows_by_row_group(), positions);
        let is_needed = is_wanted(wanted, kind as int);
        let kept = rows_with_keys(rows, key_rows, keys_at, filters_at);
        assert forall|row: Row| #[trigger] is_wanted_row(wanted, kind as int, row) implies
            !has_key_of_no_row(key_rows, keys_at, filters_at)(row) by {
            let key = row[item_column(kind as int)];
            let ids = choose|ids: Seq<Value>| #[trigger]
                is_item_with(wanted.items, wanted.category, key, ids);
            wanted_item_has_a_key(item_groups, wanted.category, key, ids);
            if kind < 3 {
                if is_date_in(wanted.dates, wanted.years, row[1], 0) {
                    wanted_date_has_a_key(date_groups, wanted.years, row[1], 0);
                } else {
                    wanted_date_has_a_key(date_groups, wanted.years, row[1], 1);
                }
            }
        }
        assert(kept.filter(is_needed) =~= rows.filter(is_needed));
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) implies {
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            &&& arrived.subset_of(rows)
            &&& is_finished ==> arrived.filter(is_needed) == rows.filter(is_needed)
        } by {
            assert(selected.can_send(sent, is_finished));
            if is_finished {
                rows_of_workers_are_rows_of_batches(sent);
                assert(rows_of_workers(sent) == kept);
            }
        }
    }
    batches
}

} // verus!
