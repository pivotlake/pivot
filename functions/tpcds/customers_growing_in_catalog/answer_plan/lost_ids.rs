//! The end of the plan with fewer year rows: if only rows of customers whose id is not kept
//! are missing, then what the plan returns lacks only rows of those customers too. Every step
//! keeps the id in the first column and joins by it.

use super::column_values::{
    all_are_wide, all_have, filtered_have, joined_have, projected_are_wide, projected_have,
    united_have,
};
use super::growing_customers::{
    catalog_pair_columns, code_and_total, growing_customers, grows_more, name_and_total,
    name_columns, one_more_total_columns, store_pair_columns, web_pair_columns,
};
use super::kit_lost_rows::has_all_but;
use super::later_ids::{is_text, is_text_or_null};
use super::lost_by_column::{filtered_lose, is_lost_at, joined_lose, projected_lose, united_lose};
use super::six_families::year_rows;
use super::year_rows::{all_seven_columns, has_same_code, in_first_year, in_second_year};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows that pass `conditions`, with `columns`.
pub open spec fn pick(rows: Rows, conditions: Seq<Expression>, columns: Seq<Expression>) -> Rows {
    project(filter(rows, conditions), columns)
}

/// The pairs of two inputs that pass `conditions`, with `columns`.
pub open spec fn pair_up(
    rows: Rows,
    others: Rows,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
) -> Rows {
    project(filter(product(rows, others), conditions), columns)
}

/// The totals of the second year in stores, with the names.
pub open spec fn later_store(rows: Rows, constants: Row) -> Rows {
    pick(rows, in_second_year(constants[0], constants[42], constants[43]), name_and_total())
}

pub open spec fn first_store(rows: Rows, constants: Row) -> Rows {
    pick(rows, in_first_year(constants[0], constants[44], constants[45]), code_and_total())
}

pub open spec fn first_catalog(rows: Rows, constants: Row) -> Rows {
    pick(rows, in_first_year(constants[0], constants[46], constants[47]), code_and_total())
}

pub open spec fn later_catalog(rows: Rows, constants: Row) -> Rows {
    pick(rows, in_second_year(constants[0], constants[48], constants[49]), code_and_total())
}

pub open spec fn first_web(rows: Rows, constants: Row) -> Rows {
    pick(rows, in_first_year(constants[0], constants[52], constants[53]), code_and_total())
}

pub open spec fn later_web(rows: Rows, constants: Row) -> Rows {
    pick(rows, in_second_year(constants[0], constants[54], constants[55]), code_and_total())
}

/// The names with both totals in stores.
pub open spec fn store_pairs(rows: Rows, constants: Row) -> Rows {
    pair_up(
        later_store(rows, constants),
        first_store(rows, constants),
        seq![has_same_code(5)],
        store_pair_columns(),
    )
}

/// With the total of the first year by catalog.
pub open spec fn store_and_catalog(rows: Rows, constants: Row) -> Rows {
    pair_up(
        store_pairs(rows, constants),
        first_catalog(rows, constants),
        seq![has_same_code(6)],
        one_more_total_columns(),
    )
}

/// Whether the ids of a pair are equal and the totals by catalog grew more than in stores.
pub open spec fn outgrows_stores(constants: Row) -> Seq<Expression> {
    seq![has_same_code(7), grows_more(6, 8, constants[50], 5, 4, constants[51])]
}

/// The names with both totals by catalog, of the customers whose totals by catalog grew more
/// than those in stores.
pub open spec fn catalog_pairs(rows: Rows, constants: Row) -> Rows {
    pair_up(
        store_and_catalog(rows, constants),
        later_catalog(rows, constants),
        outgrows_stores(constants),
        catalog_pair_columns(),
    )
}

/// With the total of the first year on the web.
pub open spec fn catalog_and_web(rows: Rows, constants: Row) -> Rows {
    pair_up(
        catalog_pairs(rows, constants),
        first_web(rows, constants),
        seq![has_same_code(6)],
        one_more_total_columns(),
    )
}

/// Whether the ids of a pair are equal and the totals by catalog grew more than on the web.
pub open spec fn outgrows_web(constants: Row) -> Seq<Expression> {
    seq![has_same_code(7), grows_more(4, 5, constants[56], 6, 8, constants[57])]
}

/// The names, and an id and a total of the web, of the customers that the plan returns.
pub open spec fn web_pairs(rows: Rows, constants: Row) -> Rows {
    pair_up(
        catalog_and_web(rows, constants),
        later_web(rows, constants),
        outgrows_web(constants),
        web_pair_columns(),
    )
}

/// The plan's customers are the names of the last pairs.
pub proof fn growing_customers_are_names_of_pairs(rows: Rows, constants: Row)
    ensures
        growing_customers(rows, constants) == project(web_pairs(rows, constants), name_columns()),
{
}

/// The plan's customers have four columns.
pub proof fn growing_customers_are_wide(rows: Rows, constants: Row)
    ensures
        all_are_wide(growing_customers(rows, constants), 4),
{
    projected_are_wide(web_pairs(rows, constants), name_columns());
}

/// Two texts that pass `=` are the same value.
proof fn equal_texts_are_the_same(value: Value, other: Value)
    requires
        compare(value, CompareType::Equal, other) == Value::Boolean(true),
        is_text_or_null()(value),
        is_text_or_null()(other),
    ensures
        value == other,
        value is Text,
{
}

/// Some of the year rows, with the id as the first of the columns that are picked: they lack
/// only rows of ids that are not kept too, and their ids are texts or NULL.
proof fn picked_rows_lose_ids(
    kept: Rows,
    all: Rows,
    is_kept: spec_fn(Value) -> bool,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_kept)),
        all_have(all, 0, is_text_or_null()),
        columns.len() > 0,
        columns[0] == Expression::Column(0),
    ensures
        has_all_but(
            pick(kept, conditions, columns),
            pick(all, conditions, columns),
            is_lost_at(0, is_kept),
        ),
        all_have(pick(all, conditions, columns), 0, is_text_or_null()),
        all_are_wide(pick(all, conditions, columns), columns.len() as int),
{
    filtered_lose(kept, all, conditions, is_lost_at(0, is_kept));
    projected_lose(filter(kept, conditions), filter(all, conditions), columns, 0, 0, is_kept);
    filtered_have(all, conditions, 0, is_text_or_null());
    projected_have(filter(all, conditions), columns, 0, 0, is_text_or_null());
    projected_are_wide(filter(all, conditions), columns);
}

/// A join of two inputs by their ids, which are the first column of each, with the id of the
/// left input as the first column of what it returns.
proof fn joined_by_id_lose_ids(
    (kept, all): (Rows, Rows),
    (other_kept, other_all): (Rows, Rows),
    is_kept: spec_fn(Value) -> bool,
    width: int,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_kept)),
        has_all_but(other_kept, other_all, is_lost_at(0, is_kept)),
        all_have(all, 0, is_text_or_null()),
        all_have(other_all, 0, is_text_or_null()),
        all_are_wide(all, width),
        conditions.len() > 0,
        conditions[0] == has_same_code(width),
        outputs.len() > 0,
        outputs[0] == Expression::Column(0),
    ensures
        has_all_but(
            pair_up(kept, other_kept, conditions, outputs),
            pair_up(all, other_all, conditions, outputs),
            is_lost_at(0, is_kept),
        ),
        all_have(pair_up(all, other_all, conditions, outputs), 0, is_text()),
        all_are_wide(pair_up(all, other_all, conditions, outputs), outputs.len() as int),
{
    let is_lost = is_lost_at(0, is_kept);
    assert forall|row: Row, other: Row|
        #![trigger all.count(row), other_all.count(other)]
        all.count(row) > 0 && other_all.count(other) > 0 && (is_lost(row) || is_lost(other))
            && passes_all(conditions, row + other) implies is_lost(
        evaluate_each(outputs, row + other),
    ) by {
        let pair = row + other;
        assert(row.len() == width && 0 < width && 0 < other.len());
        assert(pair[0] == row[0] && pair[width] == other[0]);
        assert(evaluate_each(outputs, pair)[0] == evaluate(outputs[0], pair));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(conditions[0], pair) == Value::Boolean(true));
        equal_texts_are_the_same(row[0], other[0]);
    }
    joined_lose((kept, all, is_lost), (other_kept, other_all, is_lost), conditions, outputs, is_lost);
    let pairs = filter(product(all, other_all), conditions);
    joined_have(all, other_all, conditions, 0, is_text_or_null());
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies 0 <= 0 < pair.len()
        && is_text()(pair[0]) by {
        assert(product(all, other_all).count(pair) > 0);
        let (row, other) = super::column_values::find_sides_of_pair(all, other_all, pair);
        assert(row.len() == width && 0 < width && 0 < other.len());
        assert(pair[0] == row[0] && pair[width] == other[0]);
        assert(passes_all(conditions, pair));
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(conditions[0], pair) == Value::Boolean(true));
        equal_texts_are_the_same(row[0], other[0]);
    }
    projected_have(pairs, outputs, 0, 0, is_text());
    projected_are_wide(pairs, outputs);
}

/// A text is a text or NULL.
proof fn texts_are_texts_or_null(rows: Rows)
    requires
        all_have(rows, 0, is_text()),
    ensures
        all_have(rows, 0, is_text_or_null()),
{
}

/// The pairs of the first three joins lack only rows of ids that are not kept.
proof fn first_joins_lose_ids(
    kept: Rows,
    all: Rows,
    constants: Row,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_kept)),
        all_have(all, 0, is_text_or_null()),
    ensures
        has_all_but(
            catalog_pairs(kept, constants),
            catalog_pairs(all, constants),
            is_lost_at(0, is_kept),
        ),
        all_have(catalog_pairs(all, constants), 0, is_text()),
        all_are_wide(catalog_pairs(all, constants), 6),
{
    picked_rows_lose_ids(
        kept,
        all,
        is_kept,
        in_second_year(constants[0], constants[42], constants[43]),
        name_and_total(),
    );
    picked_rows_lose_ids(
        kept,
        all,
        is_kept,
        in_first_year(constants[0], constants[44], constants[45]),
        code_and_total(),
    );
    picked_rows_lose_ids(
        kept,
        all,
        is_kept,
        in_first_year(constants[0], constants[46], constants[47]),
        code_and_total(),
    );
    picked_rows_lose_ids(
        kept,
        all,
        is_kept,
        in_second_year(constants[0], constants[48], constants[49]),
        code_and_total(),
    );
    joined_by_id_lose_ids(
        (later_store(kept, constants), later_store(all, constants)),
        (first_store(kept, constants), first_store(all, constants)),
        is_kept,
        5,
        seq![has_same_code(5)],
        store_pair_columns(),
    );
    texts_are_texts_or_null(store_pairs(all, constants));
    joined_by_id_lose_ids(
        (store_pairs(kept, constants), store_pairs(all, constants)),
        (first_catalog(kept, constants), first_catalog(all, constants)),
        is_kept,
        6,
        seq![has_same_code(6)],
        one_more_total_columns(),
    );
    texts_are_texts_or_null(store_and_catalog(all, constants));
    joined_by_id_lose_ids(
        (store_and_catalog(kept, constants), store_and_catalog(all, constants)),
        (later_catalog(kept, constants), later_catalog(all, constants)),
        is_kept,
        7,
        outgrows_stores(constants),
        catalog_pair_columns(),
    );
}

/// The growing customers by fewer year rows are those by all, but for some with ids that are
/// not kept. Their ids are texts.
pub proof fn growing_customers_lose_ids(
    kept: Rows,
    all: Rows,
    constants: Row,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        has_all_but(kept, all, is_lost_at(0, is_kept)),
        all_have(all, 0, is_text_or_null()),
    ensures
        has_all_but(
            growing_customers(kept, constants),
            growing_customers(all, constants),
            is_lost_at(0, is_kept),
        ),
        all_have(growing_customers(all, constants), 0, is_text()),
        all_are_wide(growing_customers(all, constants), 4),
        all_are_wide(growing_customers(kept, constants), 4),
{
    first_joins_lose_ids(kept, all, constants, is_kept);
    picked_rows_lose_ids(
        kept,
        all,
        is_kept,
        in_first_year(constants[0], constants[52], constants[53]),
        code_and_total(),
    );
    picked_rows_lose_ids(
        kept,
        all,
        is_kept,
        in_second_year(constants[0], constants[54], constants[55]),
        code_and_total(),
    );
    texts_are_texts_or_null(catalog_pairs(all, constants));
    joined_by_id_lose_ids(
        (catalog_pairs(kept, constants), catalog_pairs(all, constants)),
        (first_web(kept, constants), first_web(all, constants)),
        is_kept,
        6,
        seq![has_same_code(6)],
        one_more_total_columns(),
    );
    texts_are_texts_or_null(catalog_and_web(all, constants));
    joined_by_id_lose_ids(
        (catalog_and_web(kept, constants), catalog_and_web(all, constants)),
        (later_web(kept, constants), later_web(all, constants)),
        is_kept,
        7,
        outgrows_web(constants),
        web_pair_columns(),
    );
    projected_lose(
        web_pairs(kept, constants),
        web_pairs(all, constants),
        name_columns(),
        0,
        0,
        is_kept,
    );
    projected_have(web_pairs(all, constants), name_columns(), 0, 0, is_text());
    projected_are_wide(web_pairs(all, constants), name_columns());
    projected_are_wide(web_pairs(kept, constants), name_columns());
    growing_customers_are_names_of_pairs(kept, constants);
    growing_customers_are_names_of_pairs(all, constants);
}

/// The growing customers have the id, the names and the flag of year rows: texts or NULL if
/// those of the year rows are. `column` is one of the four.
pub proof fn growing_have_texts(all: Rows, constants: Row, column: int)
    requires
        0 <= column < 4,
        all_have(all, column, is_text_or_null()),
    ensures
        all_have(growing_customers(all, constants), column, is_text_or_null()),
{
    let is_good = is_text_or_null();
    let later_store_conditions = in_second_year(constants[0], constants[42], constants[43]);
    filtered_have(all, later_store_conditions, column, is_good);
    assert(name_and_total()[column] == Expression::Column(column));
    projected_have(filter(all, later_store_conditions), name_and_total(), column, column, is_good);
    let same_five = seq![has_same_code(5)];
    joined_have(
        later_store(all, constants),
        first_store(all, constants),
        same_five,
        column,
        is_good,
    );
    assert(store_pair_columns()[column] == Expression::Column(column));
    projected_have(
        filter(product(later_store(all, constants), first_store(all, constants)), same_five),
        store_pair_columns(),
        column,
        column,
        is_good,
    );
    let same_six = seq![has_same_code(6)];
    joined_have(
        store_pairs(all, constants),
        first_catalog(all, constants),
        same_six,
        column,
        is_good,
    );
    assert(one_more_total_columns()[column] == Expression::Column(column));
    projected_have(
        filter(product(store_pairs(all, constants), first_catalog(all, constants)), same_six),
        one_more_total_columns(),
        column,
        column,
        is_good,
    );
    joined_have(
        store_and_catalog(all, constants),
        later_catalog(all, constants),
        outgrows_stores(constants),
        column,
        is_good,
    );
    assert(catalog_pair_columns()[column] == Expression::Column(column));
    projected_have(
        filter(
            product(store_and_catalog(all, constants), later_catalog(all, constants)),
            outgrows_stores(constants),
        ),
        catalog_pair_columns(),
        column,
        column,
        is_good,
    );
    joined_have(
        catalog_pairs(all, constants),
        first_web(all, constants),
        same_six,
        column,
        is_good,
    );
    projected_have(
        filter(product(catalog_pairs(all, constants), first_web(all, constants)), same_six),
        one_more_total_columns(),
        column,
        column,
        is_good,
    );
    joined_have(
        catalog_and_web(all, constants),
        later_web(all, constants),
        outgrows_web(constants),
        column,
        is_good,
    );
    assert(web_pair_columns()[column] == Expression::Column(column));
    projected_have(
        filter(
            product(catalog_and_web(all, constants), later_web(all, constants)),
            outgrows_web(constants),
        ),
        web_pair_columns(),
        column,
        column,
        is_good,
    );
    assert(name_columns()[column] == Expression::Column(column));
    projected_have(web_pairs(all, constants), name_columns(), column, column, is_good);
    growing_customers_are_names_of_pairs(all, constants);
}

/// The three kinds of year rows together, as the plan has them.
pub open spec fn united_year_rows(store: Rows, catalog: Rows, web: Rows) -> Rows {
    project(
        project(union_all(union_all(store, catalog), web), all_seven_columns()),
        all_seven_columns(),
    )
}

/// The year rows of the three kinds together lack only rows of ids that are not kept, if
/// those of each kind do.
pub proof fn united_year_rows_lose_ids(
    kept: Seq<Rows>,
    all: Seq<Rows>,
    is_kept: spec_fn(Value) -> bool,
)
    requires
        kept.len() == 3,
        all.len() == 3,
        forall|kind: int|
            0 <= kind < 3 ==> has_all_but(#[trigger] kept[kind], all[kind], is_lost_at(0, is_kept)),
    ensures
        has_all_but(
            united_year_rows(kept[0], kept[1], kept[2]),
            united_year_rows(all[0], all[1], all[2]),
            is_lost_at(0, is_kept),
        ),
{
    let is_lost = is_lost_at(0, is_kept);
    assert(has_all_but(kept[0], all[0], is_lost));
    assert(has_all_but(kept[1], all[1], is_lost));
    assert(has_all_but(kept[2], all[2], is_lost));
    united_lose(kept[0], all[0], kept[1], all[1], is_lost);
    united_lose(union_all(kept[0], kept[1]), union_all(all[0], all[1]), kept[2], all[2], is_lost);
    let (some, more) = (
        union_all(union_all(kept[0], kept[1]), kept[2]),
        union_all(union_all(all[0], all[1]), all[2]),
    );
    assert(all_seven_columns()[0] == Expression::Column(0));
    projected_lose(some, more, all_seven_columns(), 0, 0, is_kept);
    projected_lose(
        project(some, all_seven_columns()),
        project(more, all_seven_columns()),
        all_seven_columns(),
        0,
        0,
        is_kept,
    );
}

/// The year rows of the three kinds together have texts or NULL in one of the first four
/// columns, if those of each kind have.
pub proof fn united_year_rows_have_texts(all: Seq<Rows>, column: int)
    requires
        all.len() == 3,
        0 <= column < 4,
        forall|kind: int| 0 <= kind < 3 ==> all_have(#[trigger] all[kind], column, is_text_or_null()),
    ensures
        all_have(united_year_rows(all[0], all[1], all[2]), column, is_text_or_null()),
{
    let is_good = is_text_or_null();
    assert(all_have(all[0], column, is_good));
    assert(all_have(all[1], column, is_good));
    assert(all_have(all[2], column, is_good));
    united_have(all[0], all[1], column, is_good);
    united_have(union_all(all[0], all[1]), all[2], column, is_good);
    let more = union_all(union_all(all[0], all[1]), all[2]);
    assert(all_seven_columns()[column] == Expression::Column(column));
    projected_have(more, all_seven_columns(), column, column, is_good);
    projected_have(project(more, all_seven_columns()), all_seven_columns(), column, column, is_good);
}

} // verus!
