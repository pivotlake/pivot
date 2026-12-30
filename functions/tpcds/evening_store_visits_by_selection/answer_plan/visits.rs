//! What the plan counts: the sales that are joined with a household, a time and a store, each as
//! often as there are such rows with its keys.

use super::totals::{
    Weight, count_key, key_condition, projected_keys_have_the_same_counts, total,
    total_of_keys_with_rows, total_of_ones_is_the_row_count, total_of_projected_rows,
    total_of_rows_with_keys,
};
use crate::plan_answers;
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, evaluate_aggregates};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, project};
use sql_semantics::sql::order::{Answers, SortKey, limit, sort, take_rows};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows of the three tables that a sale is joined with. The key is the first column of each.
pub ghost struct JoinedRows {
    pub households: Rows,
    pub times: Rows,
    pub stores: Rows,
}

/// `column compare_type constant`
pub open spec fn compare_with(column: int, compare_type: CompareType, constant: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(column)),
        compare_type,
        right: Box::new(Expression::Constant(constant)),
    }
}

/// What a store has to pass: `name = constant`
pub open spec fn store_conditions(name: Value) -> Seq<Expression> {
    seq![compare_with(1, CompareType::Equal, name)]
}

/// What a household has to pass: `dependent_count = constant`
pub open spec fn household_conditions(dependent_count: Value) -> Seq<Expression> {
    seq![compare_with(1, CompareType::Equal, dependent_count)]
}

/// What a time has to pass: `hour = constant AND minute >= constant`
pub open spec fn time_conditions(hour: Value, first_minute: Value) -> Seq<Expression> {
    seq![
        compare_with(1, CompareType::Equal, hour),
        compare_with(2, CompareType::GreaterEqual, first_minute),
    ]
}

/// The key of a row, and nothing else.
pub open spec fn only_key() -> Seq<Expression> {
    seq![Expression::Column(0)]
}

/// How often a sale is counted. Its columns are the keys of its time, its household and its
/// store.
pub open spec fn weight_of_sale(joined: JoinedRows) -> Weight {
    |sale: Row|
        count_key(joined.stores, sale[2]) * count_key(joined.times, sale[0]) * count_key(
            joined.households,
            sale[1],
        )
}

/// The rows that the plan counts.
pub open spec fn visits(sales: Rows, joined: JoinedRows) -> Rows {
    project(
        filter(
            product(
                project(joined.stores, only_key()),
                project(
                    filter(
                        product(
                            project(
                                filter(
                                    product(sales, project(joined.households, only_key())),
                                    key_condition(1, 3),
                                ),
                                seq![
                                    Expression::Column(0),
                                    Expression::Column(2),
                                    Expression::Column(3),
                                ],
                            ),
                            project(joined.times, only_key()),
                        ),
                        key_condition(0, 3),
                    ),
                    seq![Expression::Column(1), Expression::Column(3)],
                ),
            ),
            key_condition(0, 1),
        ),
        seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)],
    )
}

/// Every row of a projection has one value for each expression.
pub proof fn projected_rows_have_the_columns(rows: Rows, expressions: Seq<Expression>)
    ensures
        forall|row: Row| #[trigger]
            project(rows, expressions).count(row) > 0 ==> row.len() == expressions.len(),
{
    assert forall|row: Row| #[trigger] project(rows, expressions).count(row) > 0 implies row.len()
        == expressions.len() by {
        projected_row_has_a_source(rows, expressions, row);
    }
}

/// There are as many visits as the sales count for together.
pub proof fn visits_are_counted(sales: Rows, joined: JoinedRows)
    requires
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 3,
    ensures
        visits(sales, joined).len() == total(sales, weight_of_sale(joined)),
{
    let households = project(joined.households, only_key());
    let times = project(joined.times, only_key());
    let stores = project(joined.stores, only_key());
    projected_rows_have_the_columns(joined.households, only_key());
    projected_rows_have_the_columns(joined.times, only_key());
    projected_rows_have_the_columns(joined.stores, only_key());

    let household_columns = seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
    ];
    let time_columns = seq![Expression::Column(1), Expression::Column(3)];
    let all_columns = seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)];
    let with_households = filter(product(sales, households), key_condition(1, 3));
    let first = project(with_households, household_columns);
    let with_times = filter(product(first, times), key_condition(0, 3));
    let second = project(with_times, time_columns);
    let with_stores = filter(product(stores, second), key_condition(0, 1));
    let third = project(with_stores, all_columns);
    assert(third == visits(sales, joined));
    projected_rows_have_the_columns(with_households, household_columns);
    projected_rows_have_the_columns(with_times, time_columns);

    let one = |row: Row| 1nat;
    total_of_ones_is_the_row_count(third, one);
    total_of_projected_rows(with_stores, all_columns, one, one);

    let by_store = |row: Row| count_key(stores, row[0]);
    assert forall|row: Row| #[trigger] second.count(row) > 0 implies by_store(row) == one(row)
        * count_key(stores, row[0]) by {}
    total_of_keys_with_rows(stores, second, 0, one, one, by_store);

    let by_store_of_pair = |row: Row| count_key(stores, row[1]);
    assert forall|row: Row| #[trigger] with_times.count(row) > 0 implies by_store_of_pair(row)
        == by_store(evaluate_each(time_columns, row)) by {
        assert(evaluate_each(time_columns, row)[0] == row[1]);
    }
    total_of_projected_rows(with_times, time_columns, by_store, by_store_of_pair);

    let by_store_and_time = |row: Row| count_key(stores, row[1]) * count_key(times, row[0]);
    assert forall|row: Row, key: Row|
        #![trigger first.count(row), times.count(key)]
        first.count(row) > 0 && times.count(key) > 0 implies by_store_of_pair(row + key)
        == by_store_of_pair(row) by {
        assert((row + key)[1] == row[1]);
    }
    total_of_rows_with_keys(
        first,
        times,
        0,
        3,
        by_store_of_pair,
        by_store_of_pair,
        by_store_and_time,
    );

    let of_sale_and_key = |row: Row| count_key(stores, row[2]) * count_key(times, row[0]);
    assert forall|row: Row| #[trigger] with_households.count(row) > 0 implies of_sale_and_key(row)
        == by_store_and_time(evaluate_each(household_columns, row)) by {
        let picked = evaluate_each(household_columns, row);
        assert(picked[1] == row[2]);
        assert(picked[0] == row[0]);
    }
    total_of_projected_rows(with_households, household_columns, by_store_and_time, of_sale_and_key);

    let weight = weight_of_sale(joined);
    assert forall|row: Row, key: Row|
        #![trigger sales.count(row), households.count(key)]
        sales.count(row) > 0 && households.count(key) > 0 implies of_sale_and_key(row + key)
        == of_sale_and_key(row) by {
        assert((row + key)[2] == row[2]);
        assert((row + key)[0] == row[0]);
    }
    assert forall|row: Row| #[trigger] sales.count(row) > 0 implies weight(row) == of_sale_and_key(
        row,
    ) * count_key(households, row[1]) by {
        projected_keys_have_the_same_counts(joined.stores, row[2]);
        projected_keys_have_the_same_counts(joined.times, row[0]);
        projected_keys_have_the_same_counts(joined.households, row[1]);
    }
    total_of_rows_with_keys(sales, households, 1, 3, of_sale_and_key, of_sale_and_key, weight);
}

/// `ORDER BY count(*)`
pub open spec fn count_first() -> Seq<SortKey> {
    seq![
        SortKey {
            expression: Expression::Column(0),
            is_descending: false,
            has_nulls_first: false,
        },
    ]
}

/// The row with a count.
pub open spec fn row_of_count(count: nat) -> Row {
    seq![Value::Integer(count as int)]
}

/// `LIMIT row_count OFFSET skipped` of the one row with a count.
pub open spec fn page_of_count(count: nat, row_count: Value, skipped: Value) -> Answers {
    limit(sort(Multiset::singleton(row_of_count(count)), count_first()), row_count, skipped)
}

/// The plan returns the number of visits, if the page has room for a row.
pub proof fn plan_counts_the_visits(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    sales: Rows,
    joined: JoinedRows,
)
    requires
        sales == project(
            tables[1],
            seq![Expression::Column(1), Expression::Column(5), Expression::Column(7)],
        ),
        joined.stores == filter(
            project(tables[0], seq![Expression::Column(0), Expression::Column(5)]),
            store_conditions(constants[3]),
        ),
        joined.households == filter(
            project(tables[2], seq![Expression::Column(0), Expression::Column(3)]),
            household_conditions(constants[2]),
        ),
        joined.times == filter(
            project(
                tables[3],
                seq![Expression::Column(0), Expression::Column(3), Expression::Column(4)],
            ),
            time_conditions(constants[0], constants[1]),
        ),
    ensures
        plan_answers(tables, constants, functions) == page_of_count(
            total(sales, weight_of_sale(joined)),
            constants[4],
            constants[5],
        ),
{
    projected_rows_have_the_columns(
        tables[1],
        seq![Expression::Column(1), Expression::Column(5), Expression::Column(7)],
    );
    visits_are_counted(sales, joined);
    let counted = visits(sales, joined);
    let count = row_of_count(counted.len());
    let count_star = seq![AggregateFunction::CountStar];
    assert(evaluate_aggregates(count_star, counted) =~= count);
    let aggregated = aggregate(counted, seq![], count_star);
    assert(aggregated == Multiset::singleton(count));
    let nothing = Multiset::<Row>::empty();
    project_adds_a_row(nothing, only_key(), count);
    assert(nothing.insert(count) =~= Multiset::singleton(count));
    assert(evaluate_each(only_key(), count) =~= count);
    assert(project(nothing, only_key()) =~= nothing);
    assert(project(aggregated, only_key()) == Multiset::singleton(count));
}

/// The one row with the count, or no row if the page leaves it out, is a right answer.
pub proof fn the_count_is_on_its_page(count: nat, row_count: int, skipped: int)
    ensures
        page_of_count(count, Value::Integer(row_count), Value::Integer(skipped))(
            take_rows(seq![row_of_count(count)], row_count, skipped),
        ),
{
    let row = row_of_count(count);
    let rows = seq![row];
    assert(rows =~= Seq::<Row>::empty().push(row));
    assert(rows.to_multiset() =~= Multiset::singleton(row));
    assert(sort(Multiset::singleton(row), count_first())(rows));
}

} // verus!
