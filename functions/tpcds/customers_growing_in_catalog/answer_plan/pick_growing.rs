//! From the year rows to the customers whose totals by catalog grew more than those in stores
//! and on the web: the end of the plan, one step after the other.

use super::growing_customers::{
    catalog_pair_columns, code_and_total, growing_customers, growth, grows_more, name_and_total,
    name_columns, one_more_total_columns, quotient, store_pair_columns, web_pair_columns,
};
use super::kit_expression::{
    ExecExpression, arithmetic, case, column, compare, constant, expression_views, read_constant,
};
use super::kit_filter::keep_rows;
use super::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use super::kit_join_conditions::other_conditions_can_come_after;
use super::kit_pick::pick_columns_of;
use super::kit_rows::{projection_of_projection, sends_exactly};
use super::kit_scalar::ExecNumberType;
use super::kit_share::{run_with_source, share_rows};
use super::kit_value::ExecValue;
use super::lost_ids::{
    catalog_and_web, catalog_pairs, first_catalog, first_store, first_web,
    growing_customers_are_names_of_pairs, later_catalog, later_store, later_web, outgrows_stores,
    outgrows_web, pair_up, pick, store_and_catalog, store_pairs, web_pairs,
};
use super::year_row_chains::{check_first_year, check_second_year, year_row_types};
use super::year_rows::{has_same_code, in_first_year, in_second_year};
use crate::accepts_constant_types;
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryError};
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, has_columns, pick_columns};
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate, evaluate_operands};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The types of the id, the names and the flag.
pub open spec fn name_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8]
}

/// The types of an id with a total.
pub open spec fn pair_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Float64]
}

/// The types of the id, the names and the flag with three totals.
pub open spec fn three_total_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ]
}

/// The types of the id, the names and the flag with two totals.
pub open spec fn two_total_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8, Type::Float64, Type::Float64]
}

/// The types of a row with three totals, and an id with a total after it.
pub open spec fn nine_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Utf8,
        Type::Float64,
    ]
}

/// All nine columns of a row with three totals and an id with a total.
pub open spec fn nine_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
    ]
}

/// The year rows of the second year and one kind.
fn pick_second_year(
    constants: &RecordBatch,
    rows: RecordBatchOperatorSpec,
    step: usize,
    name: usize,
    columns: Vec<usize>,
    Ghost(year_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        step < 60 && name < 60,
        constants.column_types()[step as int] == Type::Int32,
        constants.column_types()[name as int] == Type::Utf8,
        sends_exactly(rows, year_rows, year_row_types()),
        has_columns(year_row_types(), columns@),
    ensures
        result matches Ok(picked) ==> {
            &&& picked.worker_count() == rows.worker_count()
            &&& sends_exactly(
                picked,
                pick(
                    year_rows,
                    in_second_year(
                        constants.rows()[0][0],
                        constants.rows()[0][step as int],
                        constants.rows()[0][name as int],
                    ),
                    read_columns(columns@),
                ),
                pick_columns(year_row_types(), columns@),
            )
        },
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Utf8,
    ];
    assert(types@ =~= year_row_types());
    let kept = keep_rows(rows, check_second_year(constants, step, name)?, &types);
    Ok(pick_columns_of(kept, columns, Ghost(types@)))
}

/// The id and the total of the year rows of the first year and one kind whose total is above
/// the constant `floor`.
fn pick_first_year(
    constants: &RecordBatch,
    rows: RecordBatchOperatorSpec,
    floor: usize,
    name: usize,
    Ghost(year_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        floor < 60 && name < 60,
        constants.column_types()[floor as int] == Type::Float64,
        constants.column_types()[name as int] == Type::Utf8,
        sends_exactly(rows, year_rows, year_row_types()),
    ensures
        result matches Ok(picked) ==> {
            &&& picked.worker_count() == rows.worker_count()
            &&& sends_exactly(
                picked,
                pick(
                    year_rows,
                    in_first_year(
                        constants.rows()[0][0],
                        constants.rows()[0][floor as int],
                        constants.rows()[0][name as int],
                    ),
                    code_and_total(),
                ),
                pair_types(),
            )
        },
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Utf8,
    ];
    assert(types@ =~= year_row_types());
    let kept = keep_rows(rows, check_first_year(constants, floor, name)?, &types);
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= code_and_total());
        assert(pick_columns(types@, columns@) =~= pair_types());
    }
    Ok(pick_columns_of(kept, columns, Ghost(types@)))
}

/// How much a total grew from the first year, as the plan calculates it.
fn divide_totals(constants: &RecordBatch, first: usize, later: usize, floor: usize) -> (result:
    Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        floor < 60,
        constants.column_types()[floor as int] == Type::Float64,
    ensures
        result matches Ok(quotient) ==> quotient@ == growth(
            first as int,
            later as int,
            constants.rows()[0][floor as int],
        ),
{
    let conditions = vec![
        compare(column(first), CompareType::Greater, read_constant(constants, floor, &Type::Float64)?),
    ];
    let results = vec![
        arithmetic(column(later), ArithmeticOperator::Divide, column(first), ExecNumberType::Double),
    ];
    proof {
        let plan = growth(first as int, later as int, constants.rows()[0][floor as int]);
        assert(expression_views(conditions@) =~= plan->Case_conditions);
        assert(expression_views(results@) =~= plan->Case_results);
    }
    Ok(case(conditions, results, constant(ExecValue::Null)))
}

/// The growth has the same value on two rows that have the same two totals.
proof fn growth_reads_two_totals(first: int, later: int, floor: Value, row: Row, other: Row)
    requires
        row[first] == other[first],
        row[later] == other[later],
    ensures
        evaluate(growth(first, later, floor), row) == evaluate(growth(first, later, floor), other),
{
    let plan = growth(first, later, floor);
    let conditions = plan->Case_conditions;
    let results = plan->Case_results;
    reveal_with_fuel(evaluate, 4);
    assert(evaluate(conditions[0], row) == evaluate(conditions[0], other));
    assert(evaluate(results[0], row) == evaluate(results[0], other));
    assert(evaluate(*plan->Case_otherwise, row) == evaluate(*plan->Case_otherwise, other));
    assert(evaluate_operands(conditions, row) =~= evaluate_operands(conditions, other));
    assert(evaluate_operands(results, row) =~= evaluate_operands(results, other));
}

/// The nine columns of a row are its first nine values.
proof fn nine_columns_are_read(row: Row)
    ensures
        forall|i: int| 0 <= i < 9 ==> #[trigger] evaluate_each(nine_columns(), row)[i] == row[i],
{
    let nine = evaluate_each(nine_columns(), row);
    assert forall|i: int| 0 <= i < 9 implies #[trigger] nine[i] == row[i] by {
        reveal_with_fuel(evaluate, 1);
        assert(nine[i] == evaluate(nine_columns()[i], row));
    }
}

/// The comparison of two growths has the same value on two rows that have the same four
/// totals.
proof fn comparison_reads_four_totals(
    first: int,
    later: int,
    floor: Value,
    other_first: int,
    other_later: int,
    other_floor: Value,
    row: Row,
    other: Row,
)
    requires
        row[first] == other[first],
        row[later] == other[later],
        row[other_first] == other[other_first],
        row[other_later] == other[other_later],
    ensures
        evaluate(grows_more(first, later, floor, other_first, other_later, other_floor), row)
            == evaluate(
            grows_more(first, later, floor, other_first, other_later, other_floor),
            other,
        ),
{
    growth_reads_two_totals(first, later, floor, row, other);
    growth_reads_two_totals(other_first, other_later, other_floor, row, other);
    reveal_with_fuel(evaluate, 1);
}

/// Two conditions hold on a row exactly if the first holds on it and the second holds on
/// another row that it has the same value on.
proof fn second_condition_can_be_on_another_row(
    first: Expression,
    second: Expression,
    row: Row,
    other: Row,
)
    requires
        evaluate(second, other) == evaluate(second, row),
    ensures
        passes_all(seq![first, second], row) == (passes_all(seq![first], row) && passes_all(
            seq![second],
            other,
        )),
{
    let both = seq![first, second];
    let (one, after) = (seq![first], seq![second]);
    assert(both[0] == one[0] && both[1] == after[0]);
    if passes_all(both, row) {
        assert(evaluate(both[0], row) == Value::Boolean(true));
        assert(evaluate(both[1], row) == Value::Boolean(true));
        assert(passes_all(one, row));
        assert(passes_all(after, other));
    }
    if passes_all(one, row) && passes_all(after, other) {
        assert(evaluate(one[0], row) == Value::Boolean(true));
        assert(evaluate(after[0], other) == Value::Boolean(true));
        assert(passes_all(both, row));
    }
}

/// A pair of a row with three totals and an id with a total passes the conditions of the join
/// exactly if its ids are equal and its nine columns pass the comparison of the growth.
proof fn growth_is_compared_after(
    first: int,
    later: int,
    floor: Value,
    other_first: int,
    other_later: int,
    other_floor: Value,
    pair: Row,
)
    requires
        0 <= first < 9 && 0 <= later < 9 && 0 <= other_first < 9 && 0 <= other_later < 9,
    ensures
        passes_all(
            seq![
                has_same_code(7),
                grows_more(first, later, floor, other_first, other_later, other_floor),
            ],
            pair,
        ) == (passes_all(seq![has_same_code(7)], pair) && passes_all(
            seq![grows_more(first, later, floor, other_first, other_later, other_floor)],
            evaluate_each(nine_columns(), pair),
        )),
{
    let nine = evaluate_each(nine_columns(), pair);
    nine_columns_are_read(pair);
    assert(nine[first] == pair[first] && nine[later] == pair[later]);
    assert(nine[other_first] == pair[other_first] && nine[other_later] == pair[other_later]);
    comparison_reads_four_totals(
        first,
        later,
        floor,
        other_first,
        other_later,
        other_floor,
        nine,
        pair,
    );
    second_condition_can_be_on_another_row(
        has_same_code(7),
        grows_more(first, later, floor, other_first, other_later, other_floor),
        pair,
        nine,
    );
}

/// Some of the nine columns of a row are the same columns of the row.
proof fn columns_of_nine_are_read(columns: Seq<usize>, row: Row)
    requires
        forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < 9,
    ensures
        evaluate_each(read_columns(columns), evaluate_each(nine_columns(), row)) == evaluate_each(
            read_columns(columns),
            row,
        ),
{
    reveal_with_fuel(evaluate, 1);
    let nine = evaluate_each(nine_columns(), row);
    assert forall|i: int| 0 <= i < columns.len() implies evaluate_each(read_columns(columns), nine)[i]
        == evaluate_each(read_columns(columns), row)[i] by {
        let column = columns[i] as int;
        assert(read_columns(columns)[i] == Expression::Column(column));
        assert(nine[column] == evaluate(nine_columns()[column], row));
    }
    assert(evaluate_each(read_columns(columns), nine) =~= evaluate_each(
        read_columns(columns),
        row,
    ));
}

/// The rows of `with_totals` with the id and the total of `later`, where the ids are equal and
/// one growth is more than the other: `kept` of their nine columns. Each growth is given as
/// the columns of the first and the later total, and the constant that the first has to be
/// above.
fn join_where_growth_is_more(
    constants: &RecordBatch,
    with_totals: RecordBatchOperatorSpec,
    later: RecordBatchOperatorSpec,
    growth_columns: (usize, usize, usize),
    other_growth_columns: (usize, usize, usize),
    kept: Vec<usize>,
    Ghost(rows): Ghost<Rows>,
    Ghost(later_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        later.worker_count() == with_totals.worker_count(),
        sends_exactly(with_totals, rows, three_total_types()),
        sends_exactly(later, later_rows, pair_types()),
        growth_columns.0 < 9 && growth_columns.1 < 9 && growth_columns.2 < 60,
        other_growth_columns.0 < 9 && other_growth_columns.1 < 9 && other_growth_columns.2 < 60,
        constants.column_types()[growth_columns.2 as int] == Type::Float64,
        constants.column_types()[other_growth_columns.2 as int] == Type::Float64,
        has_columns(nine_types(), kept@),
    ensures
        result matches Ok(joined) ==> {
            &&& joined.worker_count() == with_totals.worker_count()
            &&& sends_exactly(
                joined,
                pair_up(
                    rows,
                    later_rows,
                    seq![
                        has_same_code(7),
                        grows_more(
                            growth_columns.0 as int,
                            growth_columns.1 as int,
                            constants.rows()[0][growth_columns.2 as int],
                            other_growth_columns.0 as int,
                            other_growth_columns.1 as int,
                            constants.rows()[0][other_growth_columns.2 as int],
                        ),
                    ],
                    read_columns(kept@),
                ),
                pick_columns(nine_types(), kept@),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost compared = grows_more(
        growth_columns.0 as int,
        growth_columns.1 as int,
        given[growth_columns.2 as int],
        other_growth_columns.0 as int,
        other_growth_columns.1 as int,
        given[other_growth_columns.2 as int],
    );
    let three_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    let types_of_pairs = vec![Type::Utf8, Type::Float64];
    let all_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Utf8,
        Type::Float64,
    ];
    let (keys, other_keys) = (vec![0], vec![0]);
    let (all_columns, other_columns) = (vec![0, 1, 2, 3, 4, 5, 6], vec![0, 1]);
    proof {
        assert(three_types@ =~= three_total_types());
        assert(types_of_pairs@ =~= pair_types());
        assert(all_types@ =~= nine_types());
        assert(equal_columns(keys@, 7, other_keys@) =~= seq![has_same_code(7)]);
        assert(joined_columns(all_columns@, 7, other_columns@) =~= nine_columns());
        assert(pick_columns(three_types@, all_columns@) + pick_columns(
            types_of_pairs@,
            other_columns@,
        ) =~= all_types@);
    }
    let with_all = join_on_equal_columns(
        with_totals,
        later,
        (&three_types, &types_of_pairs),
        (keys, other_keys),
        (all_columns, other_columns),
    );
    let ghost pairs = product(rows, later_rows);
    let ghost same_id = seq![has_same_code(7)];
    let ghost both = seq![has_same_code(7), compared];
    assert(sends_exactly(with_all, project(filter(pairs, same_id), nine_columns()), all_types@));
    let conditions = vec![
        compare(
            divide_totals(constants, growth_columns.0, growth_columns.1, growth_columns.2)?,
            CompareType::Greater,
            divide_totals(
                constants,
                other_growth_columns.0,
                other_growth_columns.1,
                other_growth_columns.2,
            )?,
        ),
    ];
    assert(expression_views(conditions@) =~= seq![compared]);
    let grown = keep_rows(with_all, conditions, &all_types);
    proof {
        assert forall|pair: Row| #[trigger]
            passes_all(both, pair) == (passes_all(same_id, pair) && passes_all(
                seq![compared],
                evaluate_each(nine_columns(), pair),
            )) by {
            growth_is_compared_after(
                growth_columns.0 as int,
                growth_columns.1 as int,
                given[growth_columns.2 as int],
                other_growth_columns.0 as int,
                other_growth_columns.1 as int,
                given[other_growth_columns.2 as int],
                pair,
            );
        }
        other_conditions_can_come_after(pairs, same_id, nine_columns(), seq![compared], both);
        assert forall|row: Row| #[trigger]
            evaluate_each(read_columns(kept@), evaluate_each(nine_columns(), row))
                == evaluate_each(read_columns(kept@), row) by {
            columns_of_nine_are_read(kept@, row);
        }
        projection_of_projection(
            filter(pairs, both),
            nine_columns(),
            read_columns(kept@),
            read_columns(kept@),
        );
    }
    assert(sends_exactly(grown, project(filter(pairs, both), nine_columns()), all_types@));
    Ok(pick_columns_of(grown, kept, Ghost(all_types@)))
}

/// The rows of `left`, which start with the id, with the total of the rows of `right` that
/// have the same id.
fn add_total(
    left: RecordBatchOperatorSpec,
    right: RecordBatchOperatorSpec,
    left_types: &Vec<Type>,
    Ghost(left_rows): Ghost<Rows>,
    Ghost(right_rows): Ghost<Rows>,
    Ghost(outputs): Ghost<Seq<Expression>>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        right.worker_count() == left.worker_count(),
        sends_exactly(left, left_rows, left_types@),
        sends_exactly(right, right_rows, pair_types()),
        left_types@ == two_total_types().take(left_types.len() as int),
        5 <= left_types.len() <= 6,
        outputs == Seq::new(
            left_types.len() as nat,
            |i: int| Expression::Column(i),
        ).push(Expression::Column(left_types.len() + 1)),
    ensures
        joined.worker_count() == left.worker_count(),
        sends_exactly(
            joined,
            pair_up(left_rows, right_rows, seq![has_same_code(left_types.len() as int)], outputs),
            left_types@.push(Type::Float64),
        ),
{
    let width = left_types.len();
    let types_of_pairs = vec![Type::Utf8, Type::Float64];
    assert(types_of_pairs@ =~= pair_types());
    let (keys, other_keys) = (vec![0], vec![0]);
    let mut kept: Vec<usize> = Vec::new();
    for i in 0..width
        invariant
            kept.len() == i,
            forall|j: int| 0 <= j < i ==> kept[j] == j,
    {
        kept.push(i);
    }
    let other_kept = vec![1];
    proof {
        assert(left_types[0] == two_total_types()[0]);
        assert(equal_columns(keys@, width as int, other_keys@) =~= seq![
            has_same_code(width as int),
        ]);
        assert(joined_columns(kept@, width as int, other_kept@) =~= outputs);
        assert(pick_columns(left_types@, kept@) =~= left_types@);
        assert(pick_columns(types_of_pairs@, other_kept@) =~= seq![Type::Float64]);
        assert(pick_columns(left_types@, kept@) + pick_columns(types_of_pairs@, other_kept@)
            =~= left_types@.push(Type::Float64));
    }
    join_on_equal_columns(
        left,
        right,
        (left_types, &types_of_pairs),
        (keys, other_keys),
        (kept, other_kept),
    )
}

/// The names with both totals by catalog, of the customers whose totals by catalog grew more
/// than those in stores. Each of the four chains sends the year rows.
fn compare_with_stores(
    constants: &RecordBatch,
    readers: (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(year_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        readers.1.worker_count() == readers.0.worker_count(),
        readers.2.worker_count() == readers.0.worker_count(),
        readers.3.worker_count() == readers.0.worker_count(),
        sends_exactly(readers.0, year_rows, year_row_types()),
        sends_exactly(readers.1, year_rows, year_row_types()),
        sends_exactly(readers.2, year_rows, year_row_types()),
        sends_exactly(readers.3, year_rows, year_row_types()),
    ensures
        result matches Ok(pairs) ==> {
            &&& pairs.worker_count() == readers.0.worker_count()
            &&& sends_exactly(
                pairs,
                catalog_pairs(year_rows, constants.rows()[0]),
                two_total_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let columns = vec![0, 1, 2, 3, 5];
    let named_types = vec![Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8, Type::Float64];
    proof {
        assert(read_columns(columns@) =~= name_and_total());
        assert(pick_columns(year_row_types(), columns@) =~= named_types@);
        assert(named_types@ =~= two_total_types().take(5));
    }
    let later_in_stores = pick_second_year(constants, readers.0, 42, 43, columns, Ghost(year_rows))?;
    let first_in_stores = pick_first_year(constants, readers.1, 44, 45, Ghost(year_rows))?;
    assert(store_pair_columns() =~= Seq::new(5, |i: int| Expression::Column(i)).push(
        Expression::Column(6),
    ));
    let of_stores = add_total(
        later_in_stores,
        first_in_stores,
        &named_types,
        Ghost(later_store(year_rows, given)),
        Ghost(first_store(year_rows, given)),
        Ghost(store_pair_columns()),
    );
    let two_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
    ];
    proof {
        assert(two_types@ =~= two_total_types());
        assert(named_types@.push(Type::Float64) =~= two_types@);
        assert(two_types@ =~= two_total_types().take(6));
        assert(two_types@.push(Type::Float64) =~= three_total_types());
        assert(one_more_total_columns() =~= Seq::new(6, |i: int| Expression::Column(i)).push(
            Expression::Column(7),
        ));
    }
    assert(sends_exactly(of_stores, store_pairs(year_rows, given), two_types@));
    let first_by_catalog = pick_first_year(constants, readers.2, 46, 47, Ghost(year_rows))?;
    let with_catalog = add_total(
        of_stores,
        first_by_catalog,
        &two_types,
        Ghost(store_pairs(year_rows, given)),
        Ghost(first_catalog(year_rows, given)),
        Ghost(one_more_total_columns()),
    );
    assert(sends_exactly(with_catalog, store_and_catalog(year_rows, given), three_total_types()));
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= code_and_total());
        assert(pick_columns(year_row_types(), columns@) =~= pair_types());
    }
    let later_by_catalog = pick_second_year(constants, readers.3, 48, 49, columns, Ghost(year_rows))?;
    let kept = vec![0, 1, 2, 3, 6, 8];
    proof {
        assert(read_columns(kept@) =~= catalog_pair_columns());
        assert(pick_columns(nine_types(), kept@) =~= two_total_types());
    }
    join_where_growth_is_more(
        constants,
        with_catalog,
        later_by_catalog,
        (6, 8, 50),
        (5, 4, 51),
        kept,
        Ghost(store_and_catalog(year_rows, given)),
        Ghost(later_catalog(year_rows, given)),
    )
}

/// The customers whose totals by catalog grew more than those on the web too: `pairs` sends
/// the names with both totals by catalog, and each of the other two chains the year rows.
fn compare_with_web(
    constants: &RecordBatch,
    pairs: RecordBatchOperatorSpec,
    readers: (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(year_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        readers.0.worker_count() == pairs.worker_count(),
        readers.1.worker_count() == pairs.worker_count(),
        sends_exactly(pairs, catalog_pairs(year_rows, constants.rows()[0]), two_total_types()),
        sends_exactly(readers.0, year_rows, year_row_types()),
        sends_exactly(readers.1, year_rows, year_row_types()),
    ensures
        result matches Ok(growing) ==> {
            &&& growing.worker_count() == pairs.worker_count()
            &&& sends_exactly(
                growing,
                growing_customers(year_rows, constants.rows()[0]),
                name_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let two_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
    ];
    proof {
        assert(two_types@ =~= two_total_types());
        assert(two_types@ =~= two_total_types().take(6));
        assert(two_types@.push(Type::Float64) =~= three_total_types());
        assert(one_more_total_columns() =~= Seq::new(6, |i: int| Expression::Column(i)).push(
            Expression::Column(7),
        ));
    }
    let first_on_web = pick_first_year(constants, readers.0, 52, 53, Ghost(year_rows))?;
    let with_web = add_total(
        pairs,
        first_on_web,
        &two_types,
        Ghost(catalog_pairs(year_rows, given)),
        Ghost(first_web(year_rows, given)),
        Ghost(one_more_total_columns()),
    );
    assert(sends_exactly(with_web, catalog_and_web(year_rows, given), three_total_types()));
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= code_and_total());
        assert(pick_columns(year_row_types(), columns@) =~= pair_types());
    }
    let later_on_web = pick_second_year(constants, readers.1, 54, 55, columns, Ghost(year_rows))?;
    let kept = vec![0, 1, 2, 3, 7, 8];
    let ghost six_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
    ];
    proof {
        assert(read_columns(kept@) =~= web_pair_columns());
        assert(pick_columns(nine_types(), kept@) =~= six_types);
    }
    let with_six = join_where_growth_is_more(
        constants,
        with_web,
        later_on_web,
        (4, 5, 56),
        (6, 8, 57),
        kept,
        Ghost(catalog_and_web(year_rows, given)),
        Ghost(later_web(year_rows, given)),
    )?;
    assert(sends_exactly(with_six, web_pairs(year_rows, given), six_types));
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= name_columns());
        assert(pick_columns(six_types, columns@) =~= name_types());
        growing_customers_are_names_of_pairs(year_rows, given);
    }
    Ok(pick_columns_of(with_six, columns, Ghost(six_types)))
}

/// The customers that the plan returns, from the year rows.
pub fn pick_growing_customers(
    constants: &RecordBatch,
    rows: RecordBatchOperatorSpec,
    Ghost(year_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(rows, year_rows, year_row_types()),
    ensures
        result matches Ok(growing) ==> {
            &&& growing.worker_count() == rows.worker_count()
            &&& sends_exactly(
                growing,
                growing_customers(year_rows, constants.rows()[0]),
                name_types(),
            )
        },
{
    let (mut readers, shared) = share_rows(rows, 6);
    let ghost all_readers = readers@;
    let for_later_web = readers.pop().unwrap();
    let for_first_web = readers.pop().unwrap();
    let for_later_catalog = readers.pop().unwrap();
    let for_first_catalog = readers.pop().unwrap();
    let for_first_store = readers.pop().unwrap();
    let for_later_store = readers.pop().unwrap();
    assert(for_later_web == all_readers[5] && for_first_web == all_readers[4]
        && for_later_catalog == all_readers[3] && for_first_catalog == all_readers[2]
        && for_first_store == all_readers[1] && for_later_store == all_readers[0]);
    let pairs = compare_with_stores(
        constants,
        (for_later_store, for_first_store, for_first_catalog, for_later_catalog),
        Ghost(year_rows),
    )?;
    let names = compare_with_web(constants, pairs, (for_first_web, for_later_web), Ghost(year_rows))?;
    Ok(run_with_source(shared, names))
}

} // verus!
