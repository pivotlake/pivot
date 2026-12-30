//! The plan for some of the stores and some of the weeks: the same steps, over the sales of
//! these stores in these weeks alone. A sum is of one store and one week, so it is the same as
//! when all sales are read, and the pairs of sums that are missing in the end are those of the
//! other stores and the other weeks.

use super::column_values::{
    aggregated_are_wide, aggregated_have, all_are_wide, all_have, joined_have,
    joined_have_of_second, projected_are_wide, projected_have,
};
use super::group_lost_rows::{
    aggregate_has_all_but, find_source_of_projected_row, selection_has_all_but,
};
use super::kit_join::values_match;
use super::kit_lost_rows::{has_all_but, is_never_lost};
use super::lost_by_column::joined_lose;
use super::lost_rows_of_join::find_pair_of_joined_row;
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    first_ten_columns, is_same_store, is_store_of_sums, is_week_before, is_week_of_date,
    sums_and_store_id, sums_and_store_name, sums_and_week_before, sums_of_both_weeks,
    sums_of_same_store, sums_of_weeks, week_store_id_and_sums,
};
use super::sale_rows::{
    are_date_rows, by_week_and_store, has_same_date, is_date_row, is_sale_row,
    key_is_week_and_store, sale_on_day, sale_on_day_columns, sales_on_days,
    same_date_is_the_same_key, sums_by_day,
};
use super::wanted_dates::{
    are_week_rows, dates_of_other_weeks_are_lost, dates_of_weeks, is_in_no_week, is_of_no_week,
    sale_on_date_of_weeks_is_of_a_week, week_of_date_is_compared,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::aggregate::{aggregate, evaluate_group_key};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a number and for NULL.
pub open spec fn is_number_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Integer
}

/// True for a text and for NULL.
pub open spec fn is_text_or_null() -> spec_fn(Value) -> bool {
    |value: Value| value == Value::Null || value is Text
}

/// What the plan reads whatever the stores and the weeks are: the dates with their week and day
/// name, the sales, the key and the id of each store, the names of the days, and the number of
/// weeks in a year.
pub ghost struct Read {
    pub dates: Rows,
    pub sales: Rows,
    pub store_ids: Rows,
    pub days: Seq<Value>,
    pub constants: Row,
}

/// The week a year before the week in the first column.
pub open spec fn week_a_year_before(constants: Row) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(0)),
        operator: ArithmeticOperator::Subtract,
        right: Box::new(Expression::Constant(constants[10])),
        result: NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
    }
}

/// The sums of some sales by week and store.
pub open spec fn sums_of_sales(dates: Rows, sales: Rows, days: Seq<Value>) -> Rows {
    aggregate(sales_on_days(dates, sales), by_week_and_store(), sums_by_day(days))
}

/// The sales in the stores with one of `keys` on the dates of `weeks`.
pub open spec fn sales_in_stores(read: Read, weeks: Rows, keys: Rows) -> Rows {
    rows_with_keys(
        read.sales,
        seq![keys, dates_of_weeks(read.dates, weeks)],
        seq![0usize, 0usize],
        seq![1usize, 0usize],
    )
}

/// The sums of these sales.
pub open spec fn sums_in_stores(read: Read, weeks: Rows, keys: Rows) -> Rows {
    sums_of_sales(
        dates_of_weeks(read.dates, weeks),
        sales_in_stores(read, weeks, keys),
        read.days,
    )
}

/// The sums with the id of their store.
pub open spec fn sums_with_ids(sums: Rows, store_ids: Rows) -> Rows {
    project(filter(product(sums, store_ids), is_store_of_sums()), sums_and_store_id())
}

/// The sums of `weeks` as the later ones: with the id of their store and the week a year
/// earlier.
pub open spec fn later_sums_of(sums: Rows, weeks: Rows, store_ids: Rows, constants: Row) -> Rows {
    project(
        project(sums_with_ids(sums_of_weeks(sums, weeks), store_ids), week_store_id_and_sums()),
        sums_and_week_before(constants),
    )
}

/// The pairs of the later and the first sums of the same store that are a year apart.
pub open spec fn pairs_of(read: Read, sums: Rows, weeks: (Rows, Rows), named_stores: Rows) -> Rows {
    sums_of_same_store(
        later_sums_of(sums, weeks.0, read.store_ids, read.constants),
        sums_of_weeks(sums, weeks.1),
        named_stores,
    )
}

/// The pairs that the plan finds: `weeks` are the later and the first weeks.
pub open spec fn pairs_of_plan(read: Read, weeks: (Rows, Rows), named_stores: Rows) -> Rows {
    pairs_of(read, sums_of_sales(read.dates, read.sales, read.days), weeks, named_stores)
}

/// The pairs that are found if only the sales in the stores with one of `keys` are read.
pub open spec fn pairs_in_stores(
    read: Read,
    weeks: (Rows, Rows),
    keys: Rows,
    named_stores: Rows,
) -> Rows {
    pairs_of(read, sums_in_stores(read, union_all(weeks.0, weeks.1), keys), weeks, named_stores)
}

/// What the tables say about the values that are read.
pub open spec fn has_values_of_tables(read: Read, named_stores: Rows) -> bool {
    &&& are_date_rows(read.dates)
    &&& forall|sale: Row| #[trigger] read.sales.count(sale) > 0 ==> is_sale_row(sale)
    &&& read.days.len() == 7
    &&& all_are_wide(read.store_ids, 2)
    &&& all_have(read.store_ids, 0, is_number_or_null())
    &&& all_have(read.store_ids, 1, is_text_or_null())
    &&& all_are_wide(named_stores, 3)
    &&& all_have(named_stores, 0, is_number_or_null())
    &&& all_have(named_stores, 1, is_text_or_null())
    &&& all_have(named_stores, 2, is_text_or_null())
    &&& read.constants[10] is Integer
}

/// Whether every row is one number, a week, or NULL.
pub open spec fn have_weeks(weeks: Rows) -> bool {
    all_are_wide(weeks, 1) && all_have(weeks, 0, is_number_or_null())
}

/// Which stores, by their name and id, and which first weeks are looked at.
pub ghost struct Part {
    pub has_store: spec_fn(Value, Value) -> bool,
    pub has_week: spec_fn(Value) -> bool,
}

/// Whether a week is a year after one that is looked at.
pub open spec fn is_year_after(part: Part, constants: Row) -> spec_fn(Value) -> bool {
    |week: Value| (part.has_week)(evaluate(week_a_year_before(constants), seq![week]))
}

/// Whether a named store is not looked at.
pub open spec fn is_other_store(part: Part) -> spec_fn(Row) -> bool {
    |store: Row| !(part.has_store)(store[1], store[2])
}

/// Whether a first week is not looked at.
pub open spec fn is_other_week(has_week: spec_fn(Value) -> bool) -> spec_fn(Row) -> bool {
    |week: Row| !has_week(week[0])
}

/// Whether a pair of sums is of a store or a week that is not looked at.
pub open spec fn is_other_pair(part: Part) -> spec_fn(Row) -> bool {
    |pair: Row| !((part.has_store)(pair[16], pair[0]) && (part.has_week)(pair[8]))
}

/// Whether `keys` has the key of every named store that is looked at, and of every store with
/// the id of one.
pub open spec fn has_keys_of(keys: Rows, read: Read, named_stores: Rows, part: Part) -> bool {
    &&& forall|store: Row| #[trigger]
        named_stores.count(store) > 0 && store[0] is Integer && (part.has_store)(
            store[1],
            store[2],
        ) ==> is_equal_to_a_key(store[0], keys, 0)
    &&& forall|store: Row, named: Row|
        #![trigger read.store_ids.count(store), named_stores.count(named)]
        read.store_ids.count(store) > 0 && named_stores.count(named) > 0 && store[0] is Integer
            && (part.has_store)(named[1], named[2]) && named[2] is Text && store[1] == named[2]
            ==> is_equal_to_a_key(store[0], keys, 0)
}

/// Whether an id is that of a store that is looked at.
spec fn is_id_of(named_stores: Rows, part: Part, id: Value) -> bool {
    exists|named: Row| #[trigger]
        named_stores.count(named) > 0 && (part.has_store)(named[1], named[2]) && named[2] is Text
            && id == named[2]
}

spec fn is_equal_pair(left: int, right: int) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(left)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Column(right)),
    }
}

/// A condition of a join that two columns are equal.
proof fn columns_match(conditions: Seq<Expression>, i: int, left: int, right: int, pair: Row)
    requires
        0 <= i < conditions.len(),
        conditions[i] == is_equal_pair(left, right),
        passes_all(conditions, pair),
    ensures
        values_match(pair[left], pair[right]),
{
    assert(evaluate(conditions[i], pair) == Value::Boolean(true));
    reveal_with_fuel(evaluate, 2);
}

proof fn matching_numbers_are_the_same(value: Value, other: Value)
    requires
        is_number_or_null()(value),
        is_number_or_null()(other),
        values_match(value, other),
    ensures
        value == other,
        value is Integer,
{
}

proof fn matching_texts_are_the_same(value: Value, other: Value)
    requires
        is_text_or_null()(value),
        is_text_or_null()(other),
        values_match(value, other),
    ensures
        value == other,
        value is Text,
{
}

/// A value in a row of expressions.
proof fn value_is_evaluated(expressions: Seq<Expression>, row: Row, i: int, column: int)
    requires
        0 <= i < expressions.len(),
        expressions[i] == Expression::Column(column),
    ensures
        evaluate_each(expressions, row)[i] == row[column],
        evaluate_each(expressions, row).len() == expressions.len(),
{
    assert(evaluate_each(expressions, row)[i] == evaluate(expressions[i], row));
}

/// The week a year before is a number, and only reads the week.
proof fn week_before_reads_the_week(constants: Row, row: Row)
    requires
        constants[10] is Integer,
    ensures
        evaluate(week_a_year_before(constants), row) == evaluate(
            week_a_year_before(constants),
            seq![row[0]],
        ),
        is_number_or_null()(row[0]) ==> is_number_or_null()(
            evaluate(week_a_year_before(constants), row),
        ),
{
    reveal_with_fuel(evaluate, 2);
    assert(seq![row[0]][0] == row[0]);
}

/// Whether a sale with its week and day is of another week or another store.
spec fn is_other_sale(weeks: Rows, keys: Rows) -> spec_fn(Row) -> bool {
    |row: Row| is_of_no_week(weeks)(row) || !is_equal_to_a_key(row[2], keys, 0)
}

/// Whether a sum is of another week or another store.
spec fn is_other_sum(weeks: Rows, keys: Rows) -> spec_fn(Row) -> bool {
    |row: Row| is_of_no_week(weeks)(row) || !is_equal_to_a_key(row[1], keys, 0)
}

/// The scan leaves out sales of other stores, and sales that are on no date of the weeks.
proof fn sales_lose_others(read: Read, named_stores: Rows, weeks: Rows, keys: Rows)
    requires
        has_values_of_tables(read, named_stores),
        are_week_rows(weeks),
    ensures
        has_all_but(
            sales_on_days(
                dates_of_weeks(read.dates, weeks),
                sales_in_stores(read, weeks, keys),
            ),
            sales_on_days(read.dates, read.sales),
            is_other_sale(weeks, keys),
        ),
{
    let dates = dates_of_weeks(read.dates, weeks);
    let key_rows = seq![keys, dates];
    let key_columns = seq![0usize, 0usize];
    let filter_columns = seq![1usize, 0usize];
    let is_lost = has_key_of_no_row(key_rows, key_columns, filter_columns);
    let kept = sales_in_stores(read, weeks, keys);
    assert(key_rows[0] == keys && key_rows[1] == dates);
    assert(has_all_but(kept, read.sales, is_lost)) by {
        assert forall|row: Row| #[trigger] kept.count(row) <= read.sales.count(row) by {}
        assert forall|row: Row| #[trigger]
            read.sales.count(row) > kept.count(row) implies is_lost(row) by {}
    }
    dates_of_other_weeks_are_lost(read.dates, weeks);
    assert forall|date: Row, sale: Row|
        #![trigger read.dates.count(date), read.sales.count(sale)]
        read.dates.count(date) > 0 && read.sales.count(sale) > 0 && (is_in_no_week(weeks)(date)
            || is_lost(sale)) && passes_all(has_same_date(), date + sale) implies is_other_sale(
        weeks,
        keys,
    )(evaluate_each(sale_on_day_columns(), date + sale)) by {
        same_date_is_the_same_key(date, sale);
        let row = sale_on_day(date, sale);
        assert(row[0] == date[1] && row[2] == sale[1]);
        if is_in_no_week(weeks)(date) {
            assert forall|week: Row| #[trigger] weeks.count(week) > 0 implies !values_match(
                row[0],
                week[0],
            ) by {
                week_of_date_is_compared(date, week);
            }
            assert(is_of_no_week(weeks)(row));
        } else {
            assert(dates.count(date) > 0);
            assert(is_null_or::<i32>(date, 0));
            assert(date[0] is Integer);
            equal_values_have_a_key(dates, 0, date, sale[0]);
            let filter = choose|filter: int|
                0 <= filter < key_rows.len() && !is_equal_to_a_key(
                    sale[filter_columns[filter] as int],
                    #[trigger] key_rows[filter],
                    key_columns[filter] as int,
                );
            assert(filter == 0 || filter == 1);
        }
    }
    joined_lose(
        (dates, read.dates, is_in_no_week(weeks)),
        (kept, read.sales, is_lost),
        has_same_date(),
        sale_on_day_columns(),
        is_other_sale(weeks, keys),
    );
}

/// The sums that are missing are of other weeks or other stores.
proof fn sums_lose_others(read: Read, named_stores: Rows, weeks: Rows, keys: Rows)
    requires
        has_values_of_tables(read, named_stores),
        are_week_rows(weeks),
    ensures
        has_all_but(
            sums_in_stores(read, weeks, keys),
            sums_of_sales(read.dates, read.sales, read.days),
            is_other_sum(weeks, keys),
        ),
{
    let dates = dates_of_weeks(read.dates, weeks);
    let sales = sales_in_stores(read, weeks, keys);
    let kept = sales_on_days(dates, sales);
    let all = sales_on_days(read.dates, read.sales);
    let groups = by_week_and_store();
    let is_lost = is_other_sale(weeks, keys);
    let is_lost_group = is_other_sum(weeks, keys);
    sales_lose_others(read, named_stores, weeks, keys);
    assert forall|row: Row, values: Row| all.count(row) > 0 && is_lost(row) implies
        #[trigger] is_lost_group(evaluate_group_key(groups, row) + values) by {
        key_is_week_and_store(row);
        let group = evaluate_group_key(groups, row) + values;
        assert(group[0] == row[0] && group[1] == row[2]);
    }
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies is_sale_row(sale) by {
        assert(read.sales.count(sale) > 0);
    }
    assert forall|row: Row, values: Row| kept.count(row) > 0 implies !#[trigger] is_lost_group(
        evaluate_group_key(groups, row) + values,
    ) by {
        key_is_week_and_store(row);
        let group = evaluate_group_key(groups, row) + values;
        assert(group[0] == row[0] && group[1] == row[2]);
        sale_on_date_of_weeks_is_of_a_week(read.dates, weeks, sales, row);
        let (date, sale) = find_pair_of_joined_row(
            dates,
            sales,
            has_same_date(),
            sale_on_day_columns(),
            row,
        );
        assert(read.dates.count(date) > 0);
        same_date_is_the_same_key(date, sale);
        assert(row[2] == sale[1]);
        let key_rows = seq![keys, dates];
        let key_columns = seq![0usize, 0usize];
        let filter_columns = seq![1usize, 0usize];
        assert(!has_key_of_no_row(key_rows, key_columns, filter_columns)(sale));
        assert(is_equal_to_a_key(
            sale[filter_columns[0] as int],
            key_rows[0],
            key_columns[0] as int,
        ));
    }
    aggregate_has_all_but(kept, all, groups, sums_by_day(read.days), is_lost, is_lost_group);
}

/// The weeks and the stores of the sums are numbers.
proof fn sums_have_numbers(read: Read, named_stores: Rows)
    requires
        has_values_of_tables(read, named_stores),
    ensures
        ({
            let sums = sums_of_sales(read.dates, read.sales, read.days);
            &&& all_are_wide(sums, 9)
            &&& all_have(sums, 0, is_number_or_null())
            &&& all_have(sums, 1, is_number_or_null())
        }),
{
    let is_good = is_number_or_null();
    let pairs = filter(product(read.dates, read.sales), has_same_date());
    let rows = sales_on_days(read.dates, read.sales);
    let functions = sums_by_day(read.days);
    assert forall|date: Row| #[trigger] read.dates.count(date) > 0 implies 0 <= 1 < date.len()
        && is_good(date[1]) by {
        assert(is_date_row(date));
        assert(is_null_or::<i32>(date, 1));
    }
    assert forall|sale: Row| #[trigger] read.sales.count(sale) > 0 implies 0 <= 1 < sale.len()
        && is_good(sale[1]) by {
        assert(is_sale_row(sale));
        assert(is_null_or::<i32>(sale, 1));
    }
    assert(all_are_wide(read.dates, 3));
    joined_have(read.dates, read.sales, has_same_date(), 1, is_good);
    joined_have_of_second(read.dates, read.sales, has_same_date(), 3, 1, is_good);
    projected_have(pairs, sale_on_day_columns(), 1, 0, is_good);
    projected_have(pairs, sale_on_day_columns(), 4, 2, is_good);
    aggregated_have(rows, by_week_and_store(), functions, 0, 0, is_good);
    aggregated_have(rows, by_week_and_store(), functions, 2, 1, is_good);
    aggregated_are_wide(rows, by_week_and_store(), functions);
}

/// Whether a sum with its week is of a week or a store that is not looked at.
spec fn is_other_sum_of_week(keys: Rows, has_week: spec_fn(Value) -> bool) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[1], keys, 0) || !has_week(row[0])
}

/// The sums of fewer weeks and fewer stores are missing sums of the others only.
proof fn sums_of_weeks_lose_others(
    (kept, all): (Rows, Rows),
    (weeks, all_weeks): (Rows, Rows),
    read_weeks: Rows,
    keys: Rows,
    has_week: spec_fn(Value) -> bool,
)
    requires
        all_are_wide(all, 9),
        all_have(all, 0, is_number_or_null()),
        has_all_but(kept, all, is_other_sum(read_weeks, keys)),
        have_weeks(all_weeks),
        has_all_but(weeks, all_weeks, is_other_week(has_week)),
        forall|week: Row| #[trigger] weeks.count(week) > 0 ==> read_weeks.count(week) > 0,
    ensures
        has_all_but(
            sums_of_weeks(kept, weeks),
            sums_of_weeks(all, all_weeks),
            is_other_sum_of_week(keys, has_week),
        ),
{
    let is_lost = is_other_sum(read_weeks, keys);
    let conditions = is_week_of_date();
    let outputs = first_ten_columns();
    let is_lost_after = is_other_sum_of_week(keys, has_week);
    assert forall|row: Row, week: Row|
        #![trigger all.count(row), all_weeks.count(week)]
        all.count(row) > 0 && all_weeks.count(week) > 0 && (is_lost(row) || is_other_week(
            has_week,
        )(week)) && passes_all(conditions, row + week) implies is_lost_after(
        evaluate_each(outputs, row + week),
    ) by {
        let pair = row + week;
        columns_match(conditions, 0, 0, 9, pair);
        assert(pair[0] == row[0] && pair[1] == row[1] && pair[9] == week[0]);
        matching_numbers_are_the_same(row[0], week[0]);
        value_is_evaluated(outputs, pair, 0, 0);
        value_is_evaluated(outputs, pair, 1, 1);
        if has_week(week[0]) {
            assert(!is_other_week(has_week)(week));
            assert(weeks.count(week) > 0);
            assert(read_weeks.count(week) > 0);
        }
    }
    joined_lose(
        (kept, all, is_lost),
        (weeks, all_weeks, is_other_week(has_week)),
        conditions,
        outputs,
        is_lost_after,
    );
}

/// The week and the store of the sums of some weeks are numbers.
proof fn sums_of_weeks_have_numbers(sums: Rows, weeks: Rows)
    requires
        all_have(sums, 0, is_number_or_null()),
        all_have(sums, 1, is_number_or_null()),
    ensures
        all_are_wide(sums_of_weeks(sums, weeks), 10),
        all_have(sums_of_weeks(sums, weeks), 0, is_number_or_null()),
        all_have(sums_of_weeks(sums, weeks), 1, is_number_or_null()),
{
    let is_good = is_number_or_null();
    let pairs = filter(product(sums, weeks), is_week_of_date());
    joined_have(sums, weeks, is_week_of_date(), 0, is_good);
    joined_have(sums, weeks, is_week_of_date(), 1, is_good);
    projected_have(pairs, first_ten_columns(), 0, 0, is_good);
    projected_have(pairs, first_ten_columns(), 1, 1, is_good);
    projected_are_wide(pairs, first_ten_columns());
}

/// Whether a later sum is of the id of a store, or of a week, that is not looked at. The id is
/// in column `id`.
spec fn is_other_later_sum(
    named_stores: Rows,
    part: Part,
    id: int,
    constants: Row,
) -> spec_fn(Row) -> bool {
    |row: Row| !is_id_of(named_stores, part, row[id]) || !is_year_after(part, constants)(row[0])
}

/// The later sums with the ids of their stores are missing those of other ids and weeks only.
proof fn sums_with_ids_lose_others(
    read: Read,
    named_stores: Rows,
    (kept, all): (Rows, Rows),
    keys: Rows,
    part: Part,
)
    requires
        has_values_of_tables(read, named_stores),
        has_keys_of(keys, read, named_stores, part),
        all_are_wide(all, 10),
        all_have(all, 1, is_number_or_null()),
        has_all_but(
            kept,
            all,
            is_other_sum_of_week(keys, is_year_after(part, read.constants)),
        ),
    ensures
        has_all_but(
            sums_with_ids(kept, read.store_ids),
            sums_with_ids(all, read.store_ids),
            is_other_later_sum(named_stores, part, 8, read.constants),
        ),
{
    let has_week = is_year_after(part, read.constants);
    let is_lost = is_other_sum_of_week(keys, has_week);
    let is_lost_after = is_other_later_sum(named_stores, part, 8, read.constants);
    let conditions = is_store_of_sums();
    let outputs = sums_and_store_id();
    let ids = read.store_ids;
    assert(has_all_but(ids, ids, is_never_lost()));
    assert forall|row: Row, store: Row|
        #![trigger all.count(row), ids.count(store)]
        all.count(row) > 0 && ids.count(store) > 0 && (is_lost(row) || is_never_lost()(store))
            && passes_all(conditions, row + store) implies is_lost_after(
        evaluate_each(outputs, row + store),
    ) by {
        let pair = row + store;
        columns_match(conditions, 0, 1, 10, pair);
        assert(pair[0] == row[0] && pair[1] == row[1]);
        assert(pair[10] == store[0] && pair[11] == store[1]);
        matching_numbers_are_the_same(row[1], store[0]);
        value_is_evaluated(outputs, pair, 0, 0);
        value_is_evaluated(outputs, pair, 8, 11);
        if is_id_of(named_stores, part, store[1]) {
            let named = choose|named: Row| #[trigger]
                named_stores.count(named) > 0 && (part.has_store)(named[1], named[2])
                    && named[2] is Text && store[1] == named[2];
            assert(is_equal_to_a_key(store[0], keys, 0));
        }
    }
    joined_lose(
        (kept, all, is_lost),
        (ids, ids, is_never_lost()),
        conditions,
        outputs,
        is_lost_after,
    );
}

/// A projection only loses rows made of lost ones.
proof fn projection_loses_others(
    kept: Rows,
    all: Rows,
    expressions: Seq<Expression>,
    is_lost: spec_fn(Row) -> bool,
    is_lost_after: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        forall|row: Row| #[trigger]
            is_lost(row) ==> is_lost_after(evaluate_each(expressions, row)),
    ensures
        has_all_but(project(kept, expressions), project(all, expressions), is_lost_after),
{
    let no_conditions = Seq::<Expression>::empty();
    assert(filter(kept, no_conditions) =~= kept);
    assert(filter(all, no_conditions) =~= all);
    selection_has_all_but(kept, all, no_conditions, expressions, is_lost, is_lost_after);
}

/// Whether a later sum with the week a year earlier is of another id or another week.
spec fn is_other_year_later(named_stores: Rows, part: Part) -> spec_fn(Row) -> bool {
    |row: Row| !is_id_of(named_stores, part, row[1]) || !(part.has_week)(row[9])
}

/// The later sums are missing those of other ids and weeks only.
proof fn later_sums_lose_others(
    read: Read,
    named_stores: Rows,
    (kept, all): (Rows, Rows),
    (weeks, all_weeks): (Rows, Rows),
    keys: Rows,
    part: Part,
)
    requires
        has_values_of_tables(read, named_stores),
        has_keys_of(keys, read, named_stores, part),
        all_have(all, 0, is_number_or_null()),
        all_have(all, 1, is_number_or_null()),
        has_all_but(
            sums_of_weeks(kept, weeks),
            sums_of_weeks(all, all_weeks),
            is_other_sum_of_week(keys, is_year_after(part, read.constants)),
        ),
    ensures
        has_all_but(
            later_sums_of(kept, weeks, read.store_ids, read.constants),
            later_sums_of(all, all_weeks, read.store_ids, read.constants),
            is_other_year_later(named_stores, part),
        ),
{
    let constants = read.constants;
    let ids = read.store_ids;
    let (kept_sums, all_sums) = (sums_of_weeks(kept, weeks), sums_of_weeks(all, all_weeks));
    sums_of_weeks_have_numbers(all, all_weeks);
    sums_with_ids_lose_others(read, named_stores, (kept_sums, all_sums), keys, part);
    let (kept_ids, all_ids) = (sums_with_ids(kept_sums, ids), sums_with_ids(all_sums, ids));
    let is_lost = is_other_later_sum(named_stores, part, 8, constants);
    let is_lost_between = is_other_later_sum(named_stores, part, 1, constants);
    let is_lost_after = is_other_year_later(named_stores, part);
    assert forall|row: Row| #[trigger] is_lost(row) implies is_lost_between(
        evaluate_each(week_store_id_and_sums(), row),
    ) by {
        value_is_evaluated(week_store_id_and_sums(), row, 0, 0);
        value_is_evaluated(week_store_id_and_sums(), row, 1, 8);
    }
    projection_loses_others(
        kept_ids,
        all_ids,
        week_store_id_and_sums(),
        is_lost,
        is_lost_between,
    );
    let outputs = sums_and_week_before(constants);
    assert forall|row: Row| #[trigger] is_lost_between(row) implies is_lost_after(
        evaluate_each(outputs, row),
    ) by {
        value_is_evaluated(outputs, row, 1, 1);
        assert(outputs[9] == week_a_year_before(constants));
        assert(evaluate_each(outputs, row)[9] == evaluate(outputs[9], row));
        week_before_reads_the_week(constants, row);
    }
    projection_loses_others(
        project(kept_ids, week_store_id_and_sums()),
        project(all_ids, week_store_id_and_sums()),
        outputs,
        is_lost_between,
        is_lost_after,
    );
}

/// The id of the store of a later sum is a text, and its week a year earlier a number.
proof fn later_sums_have_values(read: Read, named_stores: Rows, sums: Rows, weeks: Rows)
    requires
        has_values_of_tables(read, named_stores),
        all_have(sums, 0, is_number_or_null()),
        all_have(sums, 1, is_number_or_null()),
    ensures
        ({
            let later = later_sums_of(sums, weeks, read.store_ids, read.constants);
            &&& all_are_wide(later, 10)
            &&& all_have(later, 1, is_text_or_null())
            &&& all_have(later, 9, is_number_or_null())
        }),
{
    let ids = read.store_ids;
    let of_weeks = sums_of_weeks(sums, weeks);
    let pairs = filter(product(of_weeks, ids), is_store_of_sums());
    let with_ids = sums_with_ids(of_weeks, ids);
    let picked = project(with_ids, week_store_id_and_sums());
    let outputs = sums_and_week_before(read.constants);
    sums_of_weeks_have_numbers(sums, weeks);
    joined_have(of_weeks, ids, is_store_of_sums(), 0, is_number_or_null());
    projected_have(pairs, sums_and_store_id(), 0, 0, is_number_or_null());
    projected_have(with_ids, week_store_id_and_sums(), 0, 0, is_number_or_null());
    joined_have_of_second(of_weeks, ids, is_store_of_sums(), 10, 1, is_text_or_null());
    projected_have(pairs, sums_and_store_id(), 11, 8, is_text_or_null());
    projected_have(with_ids, week_store_id_and_sums(), 8, 1, is_text_or_null());
    projected_have(picked, outputs, 1, 1, is_text_or_null());
    projected_are_wide(picked, outputs);
    let later = project(picked, outputs);
    assert forall|row: Row| #[trigger] later.count(row) > 0 implies 0 <= 9 < row.len()
        && is_number_or_null()(row[9]) by {
        let source = find_source_of_projected_row(picked, outputs, row);
        assert(outputs[9] == week_a_year_before(read.constants));
        assert(evaluate_each(outputs, source)[9] == evaluate(outputs[9], source));
        week_before_reads_the_week(read.constants, source);
        assert(picked.count(source) > 0);
    }
}

/// Whether a pair of sums is of another id, store or week.
spec fn is_other_pair_of_weeks(named_stores: Rows, keys: Rows, part: Part) -> spec_fn(Row) -> bool {
    |row: Row|
        !is_id_of(named_stores, part, row[0]) || !is_equal_to_a_key(row[9], keys, 0)
            || !(part.has_week)(row[8])
}

/// The later sums with the first sums a year earlier.
spec fn sums_a_year_apart(later: Rows, first: Rows) -> Rows {
    project(filter(product(later, first), is_week_before()), sums_of_both_weeks())
}

/// The pairs of sums a year apart are missing those of other stores and weeks only.
proof fn sums_a_year_apart_lose_others(
    (later, all_later): (Rows, Rows),
    (first, all_first): (Rows, Rows),
    named_stores: Rows,
    keys: Rows,
    part: Part,
)
    requires
        all_are_wide(all_later, 10),
        all_have(all_later, 9, is_number_or_null()),
        all_are_wide(all_first, 10),
        all_have(all_first, 0, is_number_or_null()),
        has_all_but(later, all_later, is_other_year_later(named_stores, part)),
        has_all_but(first, all_first, is_other_sum_of_week(keys, part.has_week)),
    ensures
        has_all_but(
            sums_a_year_apart(later, first),
            sums_a_year_apart(all_later, all_first),
            is_other_pair_of_weeks(named_stores, keys, part),
        ),
{
    let is_lost = is_other_year_later(named_stores, part);
    let is_first_lost = is_other_sum_of_week(keys, part.has_week);
    let is_lost_after = is_other_pair_of_weeks(named_stores, keys, part);
    let conditions = is_week_before();
    let outputs = sums_of_both_weeks();
    assert forall|row: Row, other: Row|
        #![trigger all_later.count(row), all_first.count(other)]
        all_later.count(row) > 0 && all_first.count(other) > 0 && (is_lost(row) || is_first_lost(
            other,
        )) && passes_all(conditions, row + other) implies is_lost_after(
        evaluate_each(outputs, row + other),
    ) by {
        let pair = row + other;
        columns_match(conditions, 0, 9, 10, pair);
        assert(pair[1] == row[1] && pair[9] == row[9]);
        assert(other.len() == 10);
        assert(pair[10] == other[0] && pair[11] == other[1]);
        matching_numbers_are_the_same(row[9], other[0]);
        value_is_evaluated(outputs, pair, 0, 1);
        value_is_evaluated(outputs, pair, 8, 10);
        value_is_evaluated(outputs, pair, 9, 11);
    }
    joined_lose(
        (later, all_later, is_lost),
        (first, all_first, is_first_lost),
        conditions,
        outputs,
        is_lost_after,
    );
}

/// The id, the week and the store of the pairs of sums a year apart.
proof fn sums_a_year_apart_have_values(later: Rows, first: Rows)
    requires
        all_are_wide(later, 10),
        all_have(later, 1, is_text_or_null()),
        all_have(first, 0, is_number_or_null()),
        all_have(first, 1, is_number_or_null()),
    ensures
        all_are_wide(sums_a_year_apart(later, first), 17),
        all_have(sums_a_year_apart(later, first), 0, is_text_or_null()),
        all_have(sums_a_year_apart(later, first), 8, is_number_or_null()),
        all_have(sums_a_year_apart(later, first), 9, is_number_or_null()),
{
    let pairs = filter(product(later, first), is_week_before());
    let outputs = sums_of_both_weeks();
    joined_have(later, first, is_week_before(), 1, is_text_or_null());
    joined_have_of_second(later, first, is_week_before(), 10, 0, is_number_or_null());
    joined_have_of_second(later, first, is_week_before(), 10, 1, is_number_or_null());
    projected_have(pairs, outputs, 1, 0, is_text_or_null());
    projected_have(pairs, outputs, 10, 8, is_number_or_null());
    projected_have(pairs, outputs, 11, 9, is_number_or_null());
    projected_are_wide(pairs, outputs);
}

/// The pairs with the name of their store are missing those of other stores and weeks only.
proof fn pairs_with_names_lose_others(
    (kept, all): (Rows, Rows),
    (stores, all_stores): (Rows, Rows),
    read: Read,
    keys: Rows,
    part: Part,
)
    requires
        has_values_of_tables(read, all_stores),
        has_keys_of(keys, read, all_stores, part),
        all_are_wide(all, 17),
        all_have(all, 0, is_text_or_null()),
        all_have(all, 9, is_number_or_null()),
        has_all_but(kept, all, is_other_pair_of_weeks(all_stores, keys, part)),
        has_all_but(stores, all_stores, is_other_store(part)),
    ensures
        has_all_but(
            project(filter(product(kept, stores), is_same_store()), sums_and_store_name()),
            project(filter(product(all, all_stores), is_same_store()), sums_and_store_name()),
            is_other_pair(part),
        ),
{
    let is_lost = is_other_pair_of_weeks(all_stores, keys, part);
    let conditions = is_same_store();
    let outputs = sums_and_store_name();
    assert forall|row: Row, store: Row|
        #![trigger all.count(row), all_stores.count(store)]
        all.count(row) > 0 && all_stores.count(store) > 0 && (is_lost(row) || is_other_store(
            part,
        )(store)) && passes_all(conditions, row + store) implies is_other_pair(part)(
        evaluate_each(outputs, row + store),
    ) by {
        let pair = row + store;
        columns_match(conditions, 0, 9, 17, pair);
        columns_match(conditions, 1, 0, 19, pair);
        assert(pair[0] == row[0] && pair[8] == row[8] && pair[9] == row[9]);
        assert(pair[17] == store[0] && pair[18] == store[1] && pair[19] == store[2]);
        matching_numbers_are_the_same(row[9], store[0]);
        matching_texts_are_the_same(row[0], store[2]);
        value_is_evaluated(outputs, pair, 0, 0);
        value_is_evaluated(outputs, pair, 8, 8);
        value_is_evaluated(outputs, pair, 16, 18);
        if (part.has_store)(store[1], store[2]) {
            assert(is_id_of(all_stores, part, row[0]));
            assert(is_equal_to_a_key(store[0], keys, 0));
        }
    }
    joined_lose(
        (kept, all, is_lost),
        (stores, all_stores, is_other_store(part)),
        conditions,
        outputs,
        is_other_pair(part),
    );
}

/// If only the stores and the weeks of `part` are looked at, all pairs of the plan are found
/// but for some of other stores and weeks.
pub proof fn pairs_lose_others(
    read: Read,
    (weeks, all_weeks): ((Rows, Rows), (Rows, Rows)),
    keys: Rows,
    (stores, all_stores): (Rows, Rows),
    part: Part,
)
    requires
        has_values_of_tables(read, all_stores),
        has_keys_of(keys, read, all_stores, part),
        have_weeks(all_weeks.0),
        have_weeks(all_weeks.1),
        has_all_but(
            weeks.0,
            all_weeks.0,
            is_other_week(is_year_after(part, read.constants)),
        ),
        has_all_but(weeks.1, all_weeks.1, is_other_week(part.has_week)),
        has_all_but(stores, all_stores, is_other_store(part)),
    ensures
        has_all_but(
            pairs_in_stores(read, weeks, keys, stores),
            pairs_of_plan(read, all_weeks, all_stores),
            is_other_pair(part),
        ),
{
    let read_weeks = union_all(weeks.0, weeks.1);
    let kept = sums_in_stores(read, read_weeks, keys);
    let all = sums_of_sales(read.dates, read.sales, read.days);
    assert(are_week_rows(read_weeks)) by {
        assert forall|week: Row| #[trigger] read_weeks.count(week) > 0 implies week.len()
            == 1 by {
            assert(weeks.0.count(week) <= all_weeks.0.count(week));
            assert(weeks.1.count(week) <= all_weeks.1.count(week));
        }
    }
    sums_lose_others(read, all_stores, read_weeks, keys);
    sums_have_numbers(read, all_stores);
    let has_later_week = is_year_after(part, read.constants);
    sums_of_weeks_lose_others(
        (kept, all),
        (weeks.0, all_weeks.0),
        read_weeks,
        keys,
        has_later_week,
    );
    sums_of_weeks_lose_others(
        (kept, all),
        (weeks.1, all_weeks.1),
        read_weeks,
        keys,
        part.has_week,
    );
    later_sums_lose_others(read, all_stores, (kept, all), (weeks.0, all_weeks.0), keys, part);
    later_sums_have_values(read, all_stores, all, all_weeks.0);
    sums_of_weeks_have_numbers(all, all_weeks.1);
    let later = later_sums_of(kept, weeks.0, read.store_ids, read.constants);
    let all_later = later_sums_of(all, all_weeks.0, read.store_ids, read.constants);
    let (first, all_first) = (sums_of_weeks(kept, weeks.1), sums_of_weeks(all, all_weeks.1));
    sums_a_year_apart_lose_others(
        (later, all_later),
        (first, all_first),
        all_stores,
        keys,
        part,
    );
    sums_a_year_apart_have_values(all_later, all_first);
    pairs_with_names_lose_others(
        (sums_a_year_apart(later, first), sums_a_year_apart(all_later, all_first)),
        (stores, all_stores),
        read,
        keys,
        part,
    );
}

/// The week of a pair is one of the first weeks.
proof fn week_of_pair_is_a_first_week(
    (later, sums): (Rows, Rows),
    weeks: Rows,
    stores: Rows,
    pair: Row,
) -> (week: Row)
    requires
        all_are_wide(later, 10),
        all_are_wide(sums, 9),
        all_have(sums, 0, is_number_or_null()),
        have_weeks(weeks),
        sums_of_same_store(later, sums_of_weeks(sums, weeks), stores).count(pair) > 0,
    ensures
        weeks.count(week) > 0,
        week[0] == pair[8],
        week[0] is Integer,
{
    let first = sums_of_weeks(sums, weeks);
    let (row, store) = find_pair_of_joined_row(
        sums_a_year_apart(later, first),
        stores,
        is_same_store(),
        sums_and_store_name(),
        pair,
    );
    let (later_row, first_row) = find_pair_of_joined_row(
        later,
        first,
        is_week_before(),
        sums_of_both_weeks(),
        row,
    );
    projected_are_wide(filter(product(sums, weeks), is_week_of_date()), first_ten_columns());
    projected_are_wide(filter(product(later, first), is_week_before()), sums_of_both_weeks());
    assert(first_row.len() == 10 && later_row.len() == 10 && row.len() == 17);
    value_is_evaluated(sums_of_both_weeks(), later_row + first_row, 8, 10);
    assert((later_row + first_row)[10] == first_row[0]);
    assert((row + store)[8] == row[8]);
    value_is_evaluated(sums_and_store_name(), row + store, 8, 8);
    let (sum, week) = find_pair_of_joined_row(
        sums,
        weeks,
        is_week_of_date(),
        first_ten_columns(),
        first_row,
    );
    columns_match(is_week_of_date(), 0, 0, 9, sum + week);
    assert((sum + week)[0] == sum[0] && (sum + week)[9] == week[0]);
    matching_numbers_are_the_same(sum[0], week[0]);
    value_is_evaluated(first_ten_columns(), sum + week, 0, 0);
    week
}

/// The name and the id of a pair are those of a store, and the three columns that the pairs are
/// sorted by are texts and a number.
pub proof fn pairs_of_plan_have_values(read: Read, weeks: (Rows, Rows), stores: Rows)
    requires
        has_values_of_tables(read, stores),
        have_weeks(weeks.1),
    ensures
        ({
            let pairs = pairs_of_plan(read, weeks, stores);
            &&& all_are_wide(pairs, 17)
            &&& all_have(pairs, 0, is_text_or_null())
            &&& all_have(pairs, 8, is_number_or_null())
            &&& all_have(pairs, 16, is_text_or_null())
            &&& forall|pair: Row| #[trigger]
                pairs.count(pair) > 0 ==> exists|store: Row| #[trigger]
                    stores.count(store) > 0 && store[1] == pair[16] && store[2] == pair[0]
                        && store[2] is Text
            &&& forall|pair: Row| #[trigger]
                pairs.count(pair) > 0 ==> exists|week: Row| #[trigger]
                    weeks.1.count(week) > 0 && week[0] == pair[8] && week[0] is Integer
        }),
{
    let sums = sums_of_sales(read.dates, read.sales, read.days);
    let later = later_sums_of(sums, weeks.0, read.store_ids, read.constants);
    let first = sums_of_weeks(sums, weeks.1);
    let both = sums_a_year_apart(later, first);
    let conditions = is_same_store();
    let outputs = sums_and_store_name();
    let joined = filter(product(both, stores), conditions);
    sums_have_numbers(read, stores);
    later_sums_have_values(read, stores, sums, weeks.0);
    sums_of_weeks_have_numbers(sums, weeks.1);
    sums_a_year_apart_have_values(later, first);
    joined_have(both, stores, conditions, 0, is_text_or_null());
    joined_have(both, stores, conditions, 8, is_number_or_null());
    joined_have_of_second(both, stores, conditions, 17, 1, is_text_or_null());
    projected_have(joined, outputs, 0, 0, is_text_or_null());
    projected_have(joined, outputs, 8, 8, is_number_or_null());
    projected_have(joined, outputs, 18, 16, is_text_or_null());
    projected_are_wide(joined, outputs);
    let pairs = pairs_of_plan(read, weeks, stores);
    assert(pairs == project(joined, outputs));
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies exists|store: Row|
        #[trigger] stores.count(store) > 0 && store[1] == pair[16] && store[2] == pair[0]
            && store[2] is Text by {
        let (row, store) = find_pair_of_joined_row(both, stores, conditions, outputs, pair);
        let whole = row + store;
        columns_match(conditions, 1, 0, 19, whole);
        assert(whole[0] == row[0] && whole[18] == store[1] && whole[19] == store[2]);
        matching_texts_are_the_same(row[0], store[2]);
        value_is_evaluated(outputs, whole, 0, 0);
        value_is_evaluated(outputs, whole, 16, 18);
        assert(stores.count(store) > 0);
    }
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies exists|week: Row|
        #[trigger] weeks.1.count(week) > 0 && week[0] == pair[8] && week[0] is Integer by {
        let week = week_of_pair_is_a_first_week((later, sums), weeks.1, stores, pair);
        assert(weeks.1.count(week) > 0);
    }
}

/// If the first weeks and the named stores that are given are all of `part`, so are the pairs
/// that are found.
pub proof fn found_pairs_are_of_part(
    read: Read,
    weeks: (Rows, Rows),
    keys: Rows,
    stores: Rows,
    all_stores: Rows,
    part: Part,
)
    requires
        has_values_of_tables(read, all_stores),
        have_weeks(weeks.0),
        have_weeks(weeks.1),
        forall|store: Row| #[trigger]
            stores.count(store) > 0 ==> all_stores.count(store) > 0 && (part.has_store)(
                store[1],
                store[2],
            ),
        forall|week: Row| #[trigger] weeks.1.count(week) > 0 ==> (part.has_week)(week[0]),
    ensures
        forall|pair: Row| #[trigger]
            pairs_in_stores(read, weeks, keys, stores).count(pair) > 0 ==> !is_other_pair(part)(
                pair,
            ),
{
    let read_weeks = union_all(weeks.0, weeks.1);
    let sums = sums_in_stores(read, read_weeks, keys);
    let all_sums = sums_of_sales(read.dates, read.sales, read.days);
    let later = later_sums_of(sums, weeks.0, read.store_ids, read.constants);
    let first = sums_of_weeks(sums, weeks.1);
    let both = sums_a_year_apart(later, first);
    sums_have_numbers(read, all_stores);
    assert forall|week: Row| #[trigger] read_weeks.count(week) > 0 implies week.len() == 1 by {
        assert(weeks.0.count(week) > 0 || weeks.1.count(week) > 0);
    }
    sums_lose_others(read, all_stores, read_weeks, keys);
    assert forall|row: Row| #[trigger] sums.count(row) > 0 implies all_sums.count(row) > 0 by {
        assert(sums.count(row) <= all_sums.count(row));
        assert(row.len() == 9);
    }
    later_sums_have_values(read, all_stores, sums, weeks.0);
    sums_of_weeks_have_numbers(sums, weeks.1);
    sums_a_year_apart_have_values(later, first);
    let pairs = pairs_in_stores(read, weeks, keys, stores);
    assert(pairs == project(
        filter(product(both, stores), is_same_store()),
        sums_and_store_name(),
    ));
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies !is_other_pair(part)(
        pair,
    ) by {
        let (row, store) = find_pair_of_joined_row(
            both,
            stores,
            is_same_store(),
            sums_and_store_name(),
            pair,
        );
        let whole = row + store;
        columns_match(is_same_store(), 1, 0, 19, whole);
        assert(whole[0] == row[0] && whole[8] == row[8]);
        assert(whole[18] == store[1] && whole[19] == store[2]);
        assert(all_stores.count(store) > 0);
        matching_texts_are_the_same(row[0], store[2]);
        value_is_evaluated(sums_and_store_name(), whole, 0, 0);
        value_is_evaluated(sums_and_store_name(), whole, 8, 8);
        value_is_evaluated(sums_and_store_name(), whole, 16, 18);
        let week = week_of_pair_is_a_first_week((later, sums), weeks.1, stores, pair);
        assert(weeks.1.count(week) > 0);
    }
}

/// Without weeks there are no pairs.
pub proof fn no_weeks_have_no_pairs(read: Read, keys: Rows, stores: Rows)
    ensures
        pairs_in_stores(read, (Multiset::empty(), Multiset::empty()), keys, stores)
            == Multiset::<Row>::empty(),
{
    let none = Multiset::<Row>::empty();
    let sums = sums_in_stores(read, union_all(none, none), keys);
    sql_semantics::facts::joined_rows::product_with_nothing(sums);
    assert(filter(none, is_week_of_date()) =~= none);
    assert(project(none, first_ten_columns()) == none);
    assert(product(none, read.store_ids) == none);
    assert(filter(none, is_store_of_sums()) =~= none);
    assert(project(none, sums_and_store_id()) == none);
    assert(project(none, week_store_id_and_sums()) == none);
    assert(project(none, sums_and_week_before(read.constants)) == none);
    assert(product(none, none) == none);
    assert(filter(none, is_week_before()) =~= none);
    assert(project(none, sums_of_both_weeks()) == none);
    assert(product(none, stores) == none);
    assert(filter(none, is_same_store()) =~= none);
    assert(project(none, sums_and_store_name()) == none);
}

} // verus!
