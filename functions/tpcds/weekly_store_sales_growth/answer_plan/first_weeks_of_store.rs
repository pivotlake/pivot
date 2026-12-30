//! Why the answer can be taken from the first weeks of the first store.
//!
//! The answer is in the order of the name of the store, its id and the week, and a name that is
//! NULL comes before all others. So the plan is first run for the stores that have no name and
//! the smallest id of these, and for the first four weeks alone. If this gives as many rows as
//! the query returns, every other row of the plan comes after all of them: it is of a store
//! with a name, or with a larger id, or of a later week.

use super::column_values::{all_are_wide, all_have, projected_are_wide};
use super::fallback_gate::{
    closed_gate_lets_no_row_through, gate_for, one_gate_is_open, open_gate_lets_rows_through,
    rows_through_gate,
};
use super::growth_of_some::{
    Part, Read, found_pairs_are_of_part, has_keys_of, has_values_of_tables, have_weeks,
    is_number_or_null, is_other_pair, is_other_store, is_other_week, is_text_or_null,
    is_year_after, no_weeks_have_no_pairs, pairs_in_stores, pairs_lose_others, pairs_of_plan,
    pairs_of_plan_have_values, week_a_year_before,
};
use super::kit_join::{equal_columns, keys_are_compared, one_key_matches, values_match};
use super::kit_lost_rows::has_all_but;
use super::page_key_chains::is_equal_to_a_key;
use super::plan_parts::{by_store_and_week_of_sums, c};
use super::smallest_value::{
    is_at_most, other_text_is_after, smallest_is_before_all, smallest_of, smallest_row,
    smallest_row_has_the_smallest,
};
use sql_semantics::facts::projected_rows::{all_columns_are_the_row, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::sorted_rows::{
    can_be_compared, can_be_ordered, have_comparable_keys, rows_before, the_first_rows_are_enough,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::{has_match, semi_join};
use sql_semantics::sql::number::{
    ArithmeticOperator, NumberType, calculate, calculate_exactly, wrap_around,
};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::order::{comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a whole number of 32 bits and for NULL.
pub open spec fn is_int32_or_null() -> spec_fn(Value) -> bool {
    |value: Value|
        value == Value::Null || value is Integer && i32::MIN <= value->Integer_0 <= i32::MAX
}

/// Whether the name of a store is NULL.
pub open spec fn has_no_name() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(1)))]
}

pub open spec fn one_column() -> Seq<Expression> {
    seq![c(0)]
}

pub open spec fn three_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2)]
}

/// The key and the id of a store with its name.
pub open spec fn key_and_id() -> Seq<Expression> {
    seq![c(0), c(2)]
}

pub open spec fn seventeen_columns() -> Seq<Expression> {
    seq![
        c(0),
        c(1),
        c(2),
        c(3),
        c(4),
        c(5),
        c(6),
        c(7),
        c(8),
        c(9),
        c(10),
        c(11),
        c(12),
        c(13),
        c(14),
        c(15),
        c(16),
    ]
}

/// The smallest id of the stores without a name.
pub open spec fn first_id(stores: Rows) -> Rows {
    smallest_row(filter(stores, has_no_name()), 2)
}

/// The stores without a name that have the smallest id of these.
pub open spec fn first_stores(stores: Rows) -> Rows {
    project(
        semi_join(
            filter(stores, has_no_name()),
            first_id(stores),
            equal_columns(seq![2usize], 3, seq![0usize]),
        ),
        three_columns(),
    )
}

/// The keys of all stores with this id.
pub open spec fn first_keys(store_ids: Rows, stores: Rows) -> Rows {
    project(
        semi_join(
            store_ids,
            first_id(stores),
            equal_columns(seq![1usize], 2, seq![0usize]),
        ),
        one_column(),
    )
}

/// The week some weeks after the one in the first column.
pub open spec fn week_after(count: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(c(0)),
        operator: ArithmeticOperator::Add,
        right: Box::new(Expression::Constant(Value::Integer(count))),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// The first week and the three after it.
pub open spec fn four_weeks(weeks: Rows) -> Rows {
    union_all(
        union_all(
            project(smallest_row(weeks, 0), seq![week_after(0)]),
            project(smallest_row(weeks, 0), seq![week_after(1)]),
        ),
        union_all(
            project(smallest_row(weeks, 0), seq![week_after(2)]),
            project(smallest_row(weeks, 0), seq![week_after(3)]),
        ),
    )
}

/// The rows of `weeks` that are one of the first four weeks.
pub open spec fn first_four(weeks: Rows) -> Rows {
    project(
        semi_join(weeks, four_weeks(weeks), equal_columns(seq![0usize], 1, seq![0usize])),
        one_column(),
    )
}

/// A week with the one a year before it.
pub open spec fn week_and_year_before(constants: Row) -> Seq<Expression> {
    seq![c(0), week_a_year_before(constants)]
}

/// The rows of `later` that are a year after one of the first four of `weeks`.
pub open spec fn year_after_first_four(later: Rows, weeks: Rows, constants: Row) -> Rows {
    project(
        semi_join(
            project(later, week_and_year_before(constants)),
            four_weeks(weeks),
            equal_columns(seq![1usize], 2, seq![0usize]),
        ),
        one_column(),
    )
}

/// The stores and the weeks of the first run.
pub open spec fn first_part(stores: Rows, weeks: Rows) -> Part {
    let id = smallest_of(filter(stores, has_no_name()), 2);
    let week = smallest_of(weeks, 0);
    Part {
        has_store: |name: Value, other: Value| name == Value::Null && other is Text && other == id,
        has_week: |other: Value|
            other is Integer && week is Integer && 0 <= other->Integer_0 - week->Integer_0 < 4,
    }
}

/// All stores and weeks.
spec fn whole_part() -> Part {
    Part { has_store: |name: Value, id: Value| true, has_week: |week: Value| true }
}

/// The pairs of the first run. `weeks` are the later and the first weeks.
pub open spec fn first_pairs(read: Read, weeks: (Rows, Rows), stores: Rows) -> Rows {
    pairs_in_stores(
        read,
        (year_after_first_four(weeks.0, weeks.1, read.constants), first_four(weeks.1)),
        first_keys(read.store_ids, stores),
        first_stores(stores),
    )
}

/// The weeks that the plan is run for again: all of them if the first run has fewer than
/// `least` rows, and else none.
pub open spec fn weeks_to_run_again(some_weeks: Rows, found: Rows, least: int) -> Rows {
    rows_through_gate(some_weeks, one_column(), gate_for(found, least, false))
}

/// The rows that the chain sorts.
pub open spec fn rows_to_sort(read: Read, weeks: (Rows, Rows), stores: Rows, least: int) -> Rows {
    let found = first_pairs(read, weeks, stores);
    union_all(
        rows_through_gate(found, seventeen_columns(), gate_for(found, least, true)),
        pairs_in_stores(
            read,
            (
                weeks_to_run_again(weeks.0, found, least),
                weeks_to_run_again(weeks.1, found, least),
            ),
            project(stores, one_column()),
            stores,
        ),
    )
}

/// What is known about the rows that are read, besides `has_values_of_tables`.
pub open spec fn have_values(read: Read, weeks: (Rows, Rows), stores: Rows) -> bool {
    &&& has_values_of_tables(read, stores)
    &&& read.store_ids == project(stores, key_and_id())
    &&& have_weeks(weeks.0)
    &&& have_weeks(weeks.1)
    &&& all_have(weeks.1, 0, is_int32_or_null())
}

/// A row has a match on one column if a row of the others has the value in its first column.
proof fn match_is_an_equal_value(row: Row, others: Rows, key: usize)
    requires
        key < row.len(),
        all_are_wide(others, 1),
    ensures
        has_match(row, others, equal_columns(seq![key], row.len() as int, seq![0usize])) == exists|
            other: Row,
        | #[trigger]
            others.count(other) > 0 && values_match(row[key as int], other[0]),
{
    let conditions = equal_columns(seq![key], row.len() as int, seq![0usize]);
    assert forall|other: Row| #[trigger] others.count(other) > 0 implies passes_all(
        conditions,
        row + other,
    ) == values_match(row[key as int], other[0]) by {
        keys_are_compared(row, other, seq![key], seq![0usize]);
        one_key_matches(row, key, other, 0);
    }
    if has_match(row, others, conditions) {
        let other = choose|other: Row| #[trigger]
            others.count(other) > 0 && passes_all(conditions, row + other);
        assert(others.count(other) > 0 && values_match(row[key as int], other[0]));
    }
}

/// A projection has the values of each row.
proof fn row_is_projected(rows: Rows, expressions: Seq<Expression>, row: Row)
    requires
        rows.count(row) > 0,
    ensures
        project(rows, expressions).count(evaluate_each(expressions, row)) > 0,
{
    let others = rows.remove(row);
    assert(others.insert(row) =~= rows);
    project_adds_a_row(others, expressions, row);
}

proof fn one_row_is_projected(row: Row, expressions: Seq<Expression>)
    ensures
        project(Multiset::singleton(row), expressions) == Multiset::singleton(
            evaluate_each(expressions, row),
        ),
{
    let nothing = Multiset::<Row>::empty();
    project_adds_a_row(nothing, expressions, row);
    assert(nothing.insert(row) =~= Multiset::singleton(row));
    assert(project(nothing, expressions) == nothing);
    assert(nothing.insert(evaluate_each(expressions, row)) =~= Multiset::singleton(
        evaluate_each(expressions, row),
    ));
}

/// Whether the name of a store is NULL is what the condition says.
proof fn missing_name_passes(store: Row)
    ensures
        passes_all(has_no_name(), store) == (store[1] == Value::Null),
{
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(has_no_name()[0], store) == Value::Boolean(store[1] == Value::Null));
}

/// The smallest id of the stores without a name.
proof fn first_id_is_the_smallest(stores: Rows)
    requires
        all_have(stores, 2, is_text_or_null()),
    ensures
        ({
            let id = smallest_of(filter(stores, has_no_name()), 2);
            &&& first_id(stores) == Multiset::singleton(seq![id])
            &&& is_text_or_null()(id)
            &&& forall|store: Row| #[trigger]
                stores.count(store) > 0 && store[1] == Value::Null && store[2] is Text
                    ==> is_at_most(id, store[2]) && id is Text
        }),
{
    let nameless = filter(stores, has_no_name());
    let id = smallest_of(nameless, 2);
    assert forall|store: Row| #[trigger] nameless.count(store) > 0 implies 0 <= 2 < store.len()
        && is_text_or_null()(store[2]) by {
        assert(stores.count(store) > 0);
    }
    assert(all_have(nameless, 2, is_text_or_null()));
    smallest_row_has_the_smallest(nameless, 2);
    smallest_is_before_all(nameless, 2);
    if id != Value::Null {
        let store = choose|store: Row| #[trigger] nameless.count(store) > 0 && store[2] == id;
        assert(is_text_or_null()(store[2]));
    }
    assert forall|store: Row| #[trigger]
        stores.count(store) > 0 && store[1] == Value::Null && store[2] is Text implies is_at_most(
        id,
        store[2],
    ) && id is Text by {
        missing_name_passes(store);
        assert(nameless.count(store) > 0);
        assert(is_at_most(id, store[2]));
    }
}

/// The first stores are the stores of the first part.
proof fn first_stores_are_of_part(stores: Rows, weeks: Rows)
    requires
        all_are_wide(stores, 3),
        all_have(stores, 2, is_text_or_null()),
    ensures
        has_all_but(first_stores(stores), stores, is_other_store(first_part(stores, weeks))),
        forall|store: Row| #[trigger]
            first_stores(stores).count(store) > 0 ==> stores.count(store) > 0 && (first_part(
                stores,
                weeks,
            ).has_store)(store[1], store[2]),
{
    let nameless = filter(stores, has_no_name());
    let id = smallest_of(nameless, 2);
    let conditions = equal_columns(seq![2usize], 3, seq![0usize]);
    let matching = semi_join(nameless, first_id(stores), conditions);
    first_id_is_the_smallest(stores);
    assert forall|store: Row| #[trigger] matching.count(store) > 0 implies evaluate_each(
        three_columns(),
        store,
    ) == store by {
        assert(stores.count(store) > 0);
        assert(evaluate_each(three_columns(), store) =~= store);
    }
    all_columns_are_the_row(matching, three_columns());
    let id_row = seq![id];
    assert(first_id(stores).count(id_row) > 0 && id_row[0] == id);
    assert forall|store: Row| #[trigger] stores.count(store) > 0 implies matching.count(store) == (
    if (first_part(stores, weeks).has_store)(store[1], store[2]) {
        stores.count(store)
    } else {
        0
    }) by {
        missing_name_passes(store);
        match_is_an_equal_value(store, first_id(stores), 2);
        assert(is_text_or_null()(store[2]));
        if store[2] is Text && store[2] == id {
            assert(values_match(store[2], id_row[0]));
        }
        if has_match(store, first_id(stores), conditions) {
            let other = choose|other: Row| #[trigger]
                first_id(stores).count(other) > 0 && values_match(store[2], other[0]);
            assert(other == id_row);
        }
    }
    assert forall|store: Row| #[trigger] matching.count(store) <= stores.count(store) by {}
    assert(matching.subset_of(stores));
}

/// The first keys are those of the first stores, and of all stores with their id.
proof fn first_keys_are_of_part(read: Read, weeks: Rows, stores: Rows)
    requires
        has_values_of_tables(read, stores),
        read.store_ids == project(stores, key_and_id()),
    ensures
        has_keys_of(
            first_keys(read.store_ids, stores),
            read,
            stores,
            first_part(stores, weeks),
        ),
{
    let ids = read.store_ids;
    let keys = first_keys(ids, stores);
    let part = first_part(stores, weeks);
    let id = smallest_of(filter(stores, has_no_name()), 2);
    let conditions = equal_columns(seq![1usize], 2, seq![0usize]);
    let matching = semi_join(ids, first_id(stores), conditions);
    first_id_is_the_smallest(stores);
    let id_row = seq![id];
    assert(first_id(stores).count(id_row) > 0 && id_row[0] == id);
    assert forall|store: Row| #[trigger]
        ids.count(store) > 0 && store[0] is Integer && store[1] is Text && store[1]
            == id implies is_equal_to_a_key(store[0], keys, 0) by {
        match_is_an_equal_value(store, first_id(stores), 1);
        assert(values_match(store[1], id_row[0]));
        assert(matching.count(store) > 0);
        row_is_projected(matching, one_column(), store);
        let key = evaluate_each(one_column(), store);
        assert(key[0] == evaluate(one_column()[0], store));
        assert(keys.count(key) > 0 && key[0] == store[0]);
    }
    assert forall|store: Row| #[trigger]
        stores.count(store) > 0 && store[0] is Integer && (part.has_store)(
            store[1],
            store[2],
        ) implies is_equal_to_a_key(store[0], keys, 0) by {
        row_is_projected(stores, key_and_id(), store);
        let with_id = evaluate_each(key_and_id(), store);
        assert(with_id[0] == evaluate(key_and_id()[0], store));
        assert(with_id[1] == evaluate(key_and_id()[1], store));
        assert(ids.count(with_id) > 0);
    }
}

/// All keys are those of all stores.
proof fn all_keys_are_of_all_stores(read: Read, stores: Rows)
    requires
        has_values_of_tables(read, stores),
        read.store_ids == project(stores, key_and_id()),
    ensures
        has_keys_of(project(stores, one_column()), read, stores, whole_part()),
{
    let keys = project(stores, one_column());
    assert forall|store: Row| #[trigger]
        stores.count(store) > 0 && store[0] is Integer implies is_equal_to_a_key(
        store[0],
        keys,
        0,
    ) by {
        row_is_projected(stores, one_column(), store);
        let key = evaluate_each(one_column(), store);
        assert(key[0] == evaluate(one_column()[0], store));
        assert(keys.count(key) > 0 && key[0] == store[0]);
    }
    assert forall|with_id: Row| #[trigger]
        read.store_ids.count(with_id) > 0 && with_id[0] is Integer implies is_equal_to_a_key(
        with_id[0],
        keys,
        0,
    ) by {
        projected_row_has_a_source(stores, key_and_id(), with_id);
        let store = choose|store: Row| #[trigger]
            stores.count(store) > 0 && evaluate_each(key_and_id(), store) == with_id;
        assert(with_id[0] == evaluate(key_and_id()[0], store));
        assert(stores.count(store) > 0 && store[0] == with_id[0]);
    }
}

/// The value of a week some weeks after `week`.
spec fn add_weeks(week: Value, count: int) -> Value {
    evaluate(week_after(count), seq![week])
}

proof fn sum_of_weeks_is_wrapped(week: int, count: int)
    requires
        i32::MIN <= week <= i32::MAX,
        0 <= count < 4,
    ensures
        wrap_around(week + count, i32::MIN as int, i32::MAX as int) == if week + count
            <= i32::MAX {
            week + count
        } else {
            week + count - 0x1_0000_0000
        },
{
    let place = week + count + 0x8000_0000;
    assert(0 <= place < 0x1_0000_0000 ==> place % 0x1_0000_0000 == place);
    assert(0x1_0000_0000 <= place < 0x2_0000_0000 ==> place % 0x1_0000_0000 == place
        - 0x1_0000_0000);
}

proof fn weeks_are_added(week: Value, count: int)
    requires
        is_int32_or_null()(week),
        0 <= count < 4,
    ensures
        week == Value::Null ==> add_weeks(week, count) == Value::Null,
        week matches Value::Integer(week) ==> add_weeks(Value::Integer(week), count)
            == Value::Integer(
            if week + count <= i32::MAX {
                week + count
            } else {
                week + count - 0x1_0000_0000
            },
        ),
{
    let numbers = NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int };
    let row = seq![week];
    let added = Value::Integer(count);
    assert(evaluate(c(0), row) == week);
    assert(evaluate(Expression::Constant(added), row) == added);
    assert(add_weeks(week, count) == calculate(week, ArithmeticOperator::Add, added, numbers)) by {
        reveal_with_fuel(evaluate, 2);
    }
    if let Value::Integer(week) = week {
        sum_of_weeks_is_wrapped(week, count);
        assert(calculate_exactly(week, ArithmeticOperator::Add, count) == Some(week + count));
    }
}

/// The four weeks are the first week and the three after it, and nothing else.
proof fn four_weeks_are_added(weeks: Rows)
    ensures
        ({
            let week = smallest_of(weeks, 0);
            &&& all_are_wide(four_weeks(weeks), 1)
            &&& forall|count: int|
                0 <= count < 4 ==> four_weeks(weeks).count(
                    seq![#[trigger] add_weeks(week, count)],
                ) > 0
            &&& forall|row: Row| #[trigger]
                four_weeks(weeks).count(row) > 0 ==> exists|count: int|
                    0 <= count < 4 && row[0] == #[trigger] add_weeks(week, count)
        }),
{
    let week = smallest_of(weeks, 0);
    smallest_row_has_the_smallest(weeks, 0);
    assert forall|count: int| 0 <= count < 4 implies project(
        smallest_row(weeks, 0),
        seq![#[trigger] week_after(count)],
    ) == Multiset::singleton(seq![add_weeks(week, count)]) by {
        one_row_is_projected(seq![week], seq![week_after(count)]);
        assert(evaluate_each(seq![week_after(count)], seq![week]) =~= seq![add_weeks(week, count)]);
    }
    let _ = (week_after(0), week_after(1), week_after(2), week_after(3));
    assert(four_weeks(weeks) == union_all(
        union_all(
            Multiset::singleton(seq![add_weeks(week, 0)]),
            Multiset::singleton(seq![add_weeks(week, 1)]),
        ),
        union_all(
            Multiset::singleton(seq![add_weeks(week, 2)]),
            Multiset::singleton(seq![add_weeks(week, 3)]),
        ),
    ));
    assert forall|count: int| 0 <= count < 4 implies four_weeks(weeks).count(
        seq![#[trigger] add_weeks(week, count)],
    ) > 0 by {
        assert(count == 0 || count == 1 || count == 2 || count == 3);
    }
    assert forall|row: Row| #[trigger] four_weeks(weeks).count(row) > 0 implies row.len() == 1
        && exists|count: int| 0 <= count < 4 && row[0] == #[trigger] add_weeks(week, count) by {
        let is_after = |count: int| row == seq![add_weeks(week, count)];
        assert(is_after(0) || is_after(1) || is_after(2) || is_after(3));
        let count: int = if is_after(0) {
            0
        } else if is_after(1) {
            1
        } else if is_after(2) {
            2
        } else {
            3
        };
        assert(row[0] == add_weeks(week, count));
    }
}

/// The first week is a number of 32 bits or NULL, and no week is before it.
proof fn first_week_is_the_smallest(weeks: Rows)
    requires
        all_have(weeks, 0, is_int32_or_null()),
    ensures
        is_int32_or_null()(smallest_of(weeks, 0)),
        forall|week: Row| #[trigger]
            weeks.count(week) > 0 && week[0] is Integer ==> smallest_of(weeks, 0) is Integer
                && smallest_of(weeks, 0)->Integer_0 <= week[0]->Integer_0,
{
    let smallest = smallest_of(weeks, 0);
    assert forall|week: Row| #[trigger] weeks.count(week) > 0 implies 0 <= 0 < week.len()
        && is_number_or_null()(week[0]) by {
        assert(is_int32_or_null()(week[0]));
    }
    assert(all_have(weeks, 0, is_number_or_null()));
    smallest_is_before_all(weeks, 0);
    if smallest != Value::Null {
        let source = choose|source: Row| #[trigger]
            weeks.count(source) > 0 && source[0] == smallest;
        assert(is_int32_or_null()(source[0]));
    }
    assert forall|week: Row| #[trigger]
        weeks.count(week) > 0 && week[0] is Integer implies smallest is Integer
        && smallest->Integer_0 <= week[0]->Integer_0 by {
        assert(is_at_most(smallest, week[0]));
    }
}

/// A number is one of the four weeks if it is at most three after the first of them.
proof fn number_is_one_of_four_weeks(weeks: Rows, value: Value)
    requires
        all_have(weeks, 0, is_int32_or_null()),
        is_int32_or_null()(value),
    ensures
        ({
            let week = smallest_of(weeks, 0);
            let is_found = exists|other: Row| #[trigger]
                four_weeks(weeks).count(other) > 0 && values_match(value, other[0]);
            let is_near = value is Integer && week is Integer && 0 <= value->Integer_0
                - week->Integer_0 < 4;
            &&& is_near ==> is_found
            &&& is_found && week is Integer && value is Integer && week->Integer_0
                <= value->Integer_0 ==> is_near
            &&& is_found ==> value is Integer && week is Integer
        }),
{
    let week = smallest_of(weeks, 0);
    first_week_is_the_smallest(weeks);
    four_weeks_are_added(weeks);
    if value is Integer && week is Integer && 0 <= value->Integer_0 - week->Integer_0 < 4 {
        let count = value->Integer_0 - week->Integer_0;
        weeks_are_added(week, count);
        let other = seq![add_weeks(week, count)];
        assert(four_weeks(weeks).count(other) > 0 && values_match(value, other[0]));
    }
    if exists|other: Row| #[trigger]
        four_weeks(weeks).count(other) > 0 && values_match(value, other[0]) {
        let other = choose|other: Row| #[trigger]
            four_weeks(weeks).count(other) > 0 && values_match(value, other[0]);
        let count = choose|count: int|
            0 <= count < 4 && other[0] == #[trigger] add_weeks(week, count);
        weeks_are_added(week, count);
    }
}

/// The first four weeks are the weeks of the first part.
proof fn first_four_are_of_part(stores: Rows, weeks: Rows)
    requires
        have_weeks(weeks),
        all_have(weeks, 0, is_int32_or_null()),
    ensures
        has_all_but(first_four(weeks), weeks, is_other_week(first_part(stores, weeks).has_week)),
        forall|week: Row| #[trigger]
            first_four(weeks).count(week) > 0 ==> weeks.count(week) > 0 && (first_part(
                stores,
                weeks,
            ).has_week)(week[0]),
{
    let conditions = equal_columns(seq![0usize], 1, seq![0usize]);
    let matching = semi_join(weeks, four_weeks(weeks), conditions);
    let has_week = first_part(stores, weeks).has_week;
    first_week_is_the_smallest(weeks);
    four_weeks_are_added(weeks);
    assert forall|week: Row| #[trigger] matching.count(week) > 0 implies evaluate_each(
        one_column(),
        week,
    ) == week by {
        assert(weeks.count(week) > 0);
        assert(evaluate_each(one_column(), week) =~= week);
    }
    all_columns_are_the_row(matching, one_column());
    assert forall|week: Row| #[trigger] weeks.count(week) > 0 implies matching.count(week) == (
    if has_week(week[0]) {
        weeks.count(week)
    } else {
        0
    }) by {
        match_is_an_equal_value(week, four_weeks(weeks), 0);
        number_is_one_of_four_weeks(weeks, week[0]);
    }
    assert forall|week: Row| #[trigger] matching.count(week) <= weeks.count(week) by {}
    assert(matching.subset_of(weeks));
}

/// A year before a week is a number of 32 bits or NULL.
proof fn year_before_is_an_int32(constants: Row, week: Row)
    requires
        constants[10] is Integer,
        is_number_or_null()(week[0]),
    ensures
        is_int32_or_null()(evaluate(week_a_year_before(constants), week)),
        evaluate(week_a_year_before(constants), week) == evaluate(
            week_a_year_before(constants),
            seq![week[0]],
        ),
{
    reveal_with_fuel(evaluate, 2);
    assert(seq![week[0]][0] == week[0]);
}

/// Of the later weeks, all that are a year after a week of the first part are kept.
proof fn later_weeks_are_of_part(stores: Rows, later: Rows, weeks: Rows, constants: Row)
    requires
        have_weeks(later),
        all_have(weeks, 0, is_int32_or_null()),
        constants[10] is Integer,
    ensures
        has_all_but(
            year_after_first_four(later, weeks, constants),
            later,
            is_other_week(is_year_after(first_part(stores, weeks), constants)),
        ),
{
    let expressions = week_and_year_before(constants);
    let conditions = equal_columns(seq![1usize], 2, seq![0usize]);
    let is_kept = |week: Row|
        has_match(evaluate_each(expressions, week), four_weeks(weeks), conditions);
    weeks_are_kept_one_by_one(later, four_weeks(weeks), constants);
    four_weeks_are_added(weeks);
    let part = first_part(stores, weeks);
    assert forall|week: Row| #[trigger]
        later.count(week) > 0 && !is_kept(week) implies !is_year_after(part, constants)(
        week[0],
    ) by {
        let with_before = evaluate_each(expressions, week);
        let before = evaluate(week_a_year_before(constants), week);
        assert(with_before[1] == evaluate(expressions[1], week));
        year_before_is_an_int32(constants, week);
        match_is_an_equal_value(with_before, four_weeks(weeks), 1);
        number_is_one_of_four_weeks(weeks, before);
    }
    let kept = later.filter(is_kept);
    assert forall|week: Row|
        #![trigger later.count(week)]
        later.count(week) > kept.count(week) implies is_other_week(is_year_after(part, constants))(
        week,
    ) by {
        assert(!is_kept(week));
    }
}

/// Which weeks are kept does not change if each is kept or not on its own.
proof fn weeks_are_kept_one_by_one(later: Rows, others: Rows, constants: Row)
    requires
        all_are_wide(later, 1),
    ensures
        ({
            let expressions = week_and_year_before(constants);
            let conditions = equal_columns(seq![1usize], 2, seq![0usize]);
            project(
                semi_join(project(later, expressions), others, conditions),
                one_column(),
            ) == later.filter(
                |week: Row| has_match(evaluate_each(expressions, week), others, conditions),
            )
        }),
    decreases later.len(),
{
    let expressions = week_and_year_before(constants);
    let conditions = equal_columns(seq![1usize], 2, seq![0usize]);
    let is_kept = |week: Row| has_match(evaluate_each(expressions, week), others, conditions);
    let matches = |row: Row| has_match(row, others, conditions);
    let nothing = Multiset::<Row>::empty();
    if later.len() == 0 {
        assert(later =~= nothing);
        assert(project(nothing, expressions) == nothing);
        assert(nothing.filter(matches) =~= nothing);
        assert(project(nothing, one_column()) == nothing);
        assert(nothing.filter(is_kept) =~= nothing);
    } else {
        let week = later.choose();
        let rest = later.remove(week);
        assert(later.count(week) > 0);
        assert(rest.insert(week) =~= later);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies other.len() == 1 by {
            assert(later.count(other) > 0);
        }
        weeks_are_kept_one_by_one(rest, others, constants);
        let row = evaluate_each(expressions, week);
        let rows = project(rest, expressions);
        project_adds_a_row(rest, expressions, week);
        assert(row[0] == evaluate(expressions[0], week));
        assert(evaluate_each(one_column(), row) =~= week) by {
            assert(evaluate_each(one_column(), row)[0] == evaluate(one_column()[0], row));
        }
        if is_kept(week) {
            assert(rows.insert(row).filter(matches) =~= rows.filter(matches).insert(row));
            project_adds_a_row(rows.filter(matches), one_column(), row);
            assert(later.filter(is_kept) =~= rest.filter(is_kept).insert(week));
        } else {
            assert(rows.insert(row).filter(matches) =~= rows.filter(matches));
            assert(later.filter(is_kept) =~= rest.filter(is_kept));
        }
    }
}

/// The pairs of the first run are of the first part, and all others of the plan are not.
proof fn first_pairs_are_of_part(read: Read, weeks: (Rows, Rows), stores: Rows)
    requires
        have_values(read, weeks, stores),
    ensures
        has_all_but(
            first_pairs(read, weeks, stores),
            pairs_of_plan(read, weeks, stores),
            is_other_pair(first_part(stores, weeks.1)),
        ),
        forall|pair: Row| #[trigger]
            first_pairs(read, weeks, stores).count(pair) > 0 ==> !is_other_pair(
                first_part(stores, weeks.1),
            )(pair),
{
    let part = first_part(stores, weeks.1);
    let keys = first_keys(read.store_ids, stores);
    let some_weeks = (
        year_after_first_four(weeks.0, weeks.1, read.constants),
        first_four(weeks.1),
    );
    first_stores_are_of_part(stores, weeks.1);
    first_keys_are_of_part(read, weeks.1, stores);
    first_four_are_of_part(stores, weeks.1);
    later_weeks_are_of_part(stores, weeks.0, weeks.1, read.constants);
    pairs_lose_others(read, (some_weeks, weeks), keys, (first_stores(stores), stores), part);
    assert forall|week: Row| #[trigger] some_weeks.0.count(week) > 0 implies weeks.0.count(week)
        > 0 by {
        assert(some_weeks.0.count(week) <= weeks.0.count(week));
    }
    assert(have_weeks(some_weeks.0));
    assert(have_weeks(some_weeks.1));
    found_pairs_are_of_part(read, some_weeks, keys, first_stores(stores), stores, part);
}

/// What the order of the answer says about two pairs of which the first has no name.
proof fn smaller_values_come_before(pair: Row, other: Row)
    requires
        pair[16] == Value::Null,
        other[16] == Value::Null ==> {
            &&& pair[0] is Text
            &&& other[0] is Text
            &&& is_at_most(pair[0], other[0])
            &&& pair[0] == other[0] ==> pair[8] is Integer && other[8] is Integer
                && pair[8]->Integer_0 < other[8]->Integer_0
        },
    ensures
        comes_before(by_store_and_week_of_sums(), pair, other),
{
    let keys = by_store_and_week_of_sums();
    let second_keys = keys.drop_first();
    let third_keys = second_keys.drop_first();
    assert(second_keys[0] == keys[1] && third_keys[0] == keys[2]);
    assert(evaluate(keys[0].expression, pair) == pair[16]);
    assert(evaluate(keys[0].expression, other) == other[16]);
    assert(evaluate(second_keys[0].expression, pair) == pair[0]);
    assert(evaluate(second_keys[0].expression, other) == other[0]);
    assert(evaluate(third_keys[0].expression, pair) == pair[8]);
    assert(evaluate(third_keys[0].expression, other) == other[8]);
    if other[16] == Value::Null {
        if pair[0] == other[0] {
            assert(comes_before(third_keys, pair, other));
        } else {
            other_text_is_after(pair[0], other[0]);
        }
        assert(comes_before(second_keys, pair, other));
    }
}

/// A pair of the first part comes before a pair of the plan that is not.
proof fn first_pair_comes_before(
    read: Read,
    weeks: (Rows, Rows),
    stores: Rows,
    pair: Row,
    other: Row,
)
    requires
        have_values(read, weeks, stores),
        !is_other_pair(first_part(stores, weeks.1))(pair),
        pairs_of_plan(read, weeks, stores).count(other) > 0,
        is_other_pair(first_part(stores, weeks.1))(other),
    ensures
        comes_before(by_store_and_week_of_sums(), pair, other),
{
    pairs_of_plan_have_values(read, weeks, stores);
    first_id_is_the_smallest(stores);
    first_week_is_the_smallest(weeks.1);
    let store = choose|store: Row| #[trigger]
        stores.count(store) > 0 && store[1] == other[16] && store[2] == other[0]
            && store[2] is Text;
    let week = choose|week: Row| #[trigger]
        weeks.1.count(week) > 0 && week[0] == other[8] && week[0] is Integer;
    assert(stores.count(store) > 0);
    assert(weeks.1.count(week) > 0);
    if other[16] == Value::Null {
        assert(is_at_most(pair[0], other[0]));
    }
    smaller_values_come_before(pair, other);
}

/// The three columns that the pairs are sorted by are texts and a number.
proof fn pairs_have_values_to_sort(read: Read, weeks: (Rows, Rows), stores: Rows)
    requires
        have_values(read, weeks, stores),
    ensures
        all_have(pairs_of_plan(read, weeks, stores), 0, is_text_or_null()),
        all_have(pairs_of_plan(read, weeks, stores), 8, is_number_or_null()),
        all_have(pairs_of_plan(read, weeks, stores), 16, is_text_or_null()),
{
    pairs_of_plan_have_values(read, weeks, stores);
}

/// The pairs of the plan can be put in the order of the answer.
proof fn pairs_can_be_ordered(read: Read, weeks: (Rows, Rows), stores: Rows)
    requires
        have_values(read, weeks, stores),
    ensures
        can_be_ordered(pairs_of_plan(read, weeks, stores), by_store_and_week_of_sums()),
{
    let keys = by_store_and_week_of_sums();
    let pairs = pairs_of_plan(read, weeks, stores);
    pairs_have_values_to_sort(read, weeks, stores);
    assert forall|pair: Row, other: Row|
        #![trigger pairs.count(pair), pairs.count(other)]
        pairs.count(pair) > 0 && pairs.count(other) > 0 implies have_comparable_keys(
        keys,
        pair,
        other,
    ) by {
        assert(is_text_or_null()(pair[0]) && is_text_or_null()(other[0]));
        assert(is_text_or_null()(pair[16]) && is_text_or_null()(other[16]));
        assert(is_number_or_null()(pair[8]) && is_number_or_null()(other[8]));
        assert forall|i: int| 0 <= i < keys.len() implies can_be_compared(
            evaluate((#[trigger] keys[i]).expression, pair),
            evaluate(keys[i].expression, other),
        ) by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
}

/// The first rows of the first run are the first of the plan, if there are enough.
proof fn first_pairs_are_enough(
    read: Read,
    weeks: (Rows, Rows),
    stores: Rows,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        have_values(read, weeks, stores),
        0 <= row_count,
        0 <= skipped,
        first_pairs(read, weeks, stores).len() >= row_count + skipped,
        limit(
            sort(first_pairs(read, weeks, stores), by_store_and_week_of_sums()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(pairs_of_plan(read, weeks, stores), by_store_and_week_of_sums()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let keys = by_store_and_week_of_sums();
    let found = first_pairs(read, weeks, stores);
    let all = pairs_of_plan(read, weeks, stores);
    first_pairs_are_of_part(read, weeks, stores);
    pairs_can_be_ordered(read, weeks, stores);
    assert forall|pair: Row| #[trigger] found.count(pair) < all.count(pair) implies rows_before(
        all,
        keys,
        pair,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, pair);
        assert forall|other: Row| #[trigger] found.count(other) <= before.count(other) by {
            if found.count(other) > 0 {
                assert(found.count(other) <= all.count(other));
                first_pair_comes_before(read, weeks, stores, other, pair);
            }
        }
        assert(found.add(before.sub(found)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

/// Without a limit on stores or weeks, the plan finds all its pairs.
proof fn all_stores_have_all_pairs(read: Read, weeks: (Rows, Rows), stores: Rows)
    requires
        have_values(read, weeks, stores),
    ensures
        pairs_in_stores(read, weeks, project(stores, one_column()), stores) == pairs_of_plan(
            read,
            weeks,
            stores,
        ),
{
    let keys = project(stores, one_column());
    let part = whole_part();
    let found = pairs_in_stores(read, weeks, keys, stores);
    let all = pairs_of_plan(read, weeks, stores);
    all_keys_are_of_all_stores(read, stores);
    assert(has_all_but(weeks.0, weeks.0, is_other_week(is_year_after(part, read.constants))));
    assert(has_all_but(weeks.1, weeks.1, is_other_week(part.has_week)));
    assert(has_all_but(stores, stores, is_other_store(part)));
    pairs_lose_others(read, (weeks, weeks), keys, (stores, stores), part);
    assert forall|pair: Row| #[trigger] found.count(pair) == all.count(pair) by {
        assert(found.count(pair) <= all.count(pair));
        assert(!is_other_pair(part)(pair));
    }
    assert(found =~= all);
}

/// The first of the rows that the chain sorts are the first of the plan.
pub proof fn sorted_rows_give_the_answer(
    read: Read,
    weeks: (Rows, Rows),
    stores: Rows,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        have_values(read, weeks, stores),
        0 <= row_count,
        0 <= skipped,
        limit(
            sort(
                rows_to_sort(read, weeks, stores, row_count + skipped),
                by_store_and_week_of_sums(),
            ),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
    ensures
        limit(
            sort(pairs_of_plan(read, weeks, stores), by_store_and_week_of_sums()),
            Value::Integer(row_count),
            Value::Integer(skipped),
        )(output),
{
    let least = row_count + skipped;
    let found = first_pairs(read, weeks, stores);
    let all = pairs_of_plan(read, weeks, stores);
    let sorted = rows_to_sort(read, weeks, stores, least);
    let keys = project(stores, one_column());
    one_gate_is_open(found, least, true);
    one_gate_is_open(found, least, false);
    if found.len() >= least {
        first_pairs_are_of_part(read, weeks, stores);
        pairs_of_plan_have_values(read, weeks, stores);
        assert forall|pair: Row| #[trigger] found.count(pair) > 0 implies pair.len() == 17 by {
            assert(found.count(pair) <= all.count(pair));
        }
        open_gate_lets_rows_through(found, seventeen_columns());
        closed_gate_lets_no_row_through(weeks.0, one_column());
        closed_gate_lets_no_row_through(weeks.1, one_column());
        no_weeks_have_no_pairs(read, keys, stores);
        assert(sorted =~= found);
        first_pairs_are_enough(read, weeks, stores, (row_count, skipped), output);
    } else {
        closed_gate_lets_no_row_through(found, seventeen_columns());
        open_gate_lets_rows_through(weeks.0, one_column());
        open_gate_lets_rows_through(weeks.1, one_column());
        all_stores_have_all_pairs(read, weeks, stores);
        assert(sorted =~= all);
    }
}

} // verus!
