//! From the year totals to the customers whose web total grew more than their store total:
//! the end of the plan, one step after the other.

use super::kit_expression::{
    ExecExpression, arithmetic, case, cast, column, compare, constant, expression_views,
    read_constant,
};
use super::kit_filter::keep_rows;
use super::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use super::kit_join_conditions::other_conditions_can_come_after;
use super::kit_pick::pick_columns_of;
use super::kit_rows::{projection_of_projection, sends_exactly};
use super::kit_scalar::ExecNumberType;
use super::kit_share::{run_with_source, share_rows};
use super::kit_value::read_int32_constant;
use super::plan_parts::{
    c, four_columns, grew_more_on_web, growing_customers, growth, id_and_total, is_equal,
    is_growing, is_of_first_year, is_of_second_year, names_and_total, six_of_nine_columns,
    store_totals, with_first_web_total,
};
use super::sale_totals::{add_to_first_year, total_types};
use crate::accepts_constant_types;
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryError};
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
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

/// All nine columns of a row with the four totals.
pub open spec fn nine_columns() -> Seq<Expression> {
    seq![c(0), c(1), c(2), c(3), c(4), c(5), c(6), c(7), c(8)]
}

/// The year totals of the second year and one kind.
fn pick_second_year(
    constants: &RecordBatch,
    totals: RecordBatchOperatorSpec,
    step: usize,
    name: usize,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        step < 33 && name < 33,
        constants.column_types()[step as int] == Type::Int32,
        constants.column_types()[name as int] == Type::Utf8,
        sends_exactly(totals, total_rows, total_types()),
    ensures
        result matches Ok(picked) ==> {
            &&& picked.worker_count() == totals.worker_count()
            &&& sends_exactly(
                picked,
                filter(total_rows, is_of_second_year(constants.rows()[0], step as int, name as int)),
                total_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    assert(types@ =~= total_types());
    let conditions = vec![
        compare(column(4), CompareType::Equal, add_to_first_year(constants, step)),
        compare(column(6), CompareType::Equal, read_constant(constants, name, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= is_of_second_year(given, step as int, name as int));
    Ok(keep_rows(totals, conditions, &types))
}

/// The id and the total of the year totals of the first year and one kind that are more than
/// the constant `least`.
fn pick_first_year(
    constants: &RecordBatch,
    totals: RecordBatchOperatorSpec,
    least: usize,
    name: usize,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        least < 33 && name < 33,
        constants.column_types()[least as int] == (Type::Decimal { precision: 38, scale: 2 }),
        constants.column_types()[name as int] == Type::Utf8,
        sends_exactly(totals, total_rows, total_types()),
    ensures
        result matches Ok(picked) ==> {
            &&& picked.worker_count() == totals.worker_count()
            &&& sends_exactly(
                picked,
                project(
                    filter(
                        total_rows,
                        is_of_first_year(constants.rows()[0], least as int, name as int),
                    ),
                    id_and_total(),
                ),
                seq![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }],
            )
        },
{
    let ghost given = constants.rows()[0];
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    assert(types@ =~= total_types());
    let conditions = vec![
        compare(column(4), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(
            column(5),
            CompareType::Greater,
            read_constant(constants, least, &Type::Decimal { precision: 38, scale: 2 })?,
        ),
        compare(column(6), CompareType::Equal, read_constant(constants, name, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= is_of_first_year(given, least as int, name as int));
    let kept = keep_rows(totals, conditions, &types);
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= id_and_total());
        assert(pick_columns(types@, columns@) =~= seq![
            Type::Utf8,
            Type::Decimal { precision: 38, scale: 2 },
        ]);
    }
    Ok(pick_columns_of(kept, columns, Ghost(types@)))
}

/// The second total for each of the first, as the plan calculates it.
fn divide_totals(
    constants: &RecordBatch,
    (first, second): (usize, usize),
    (least, factor, otherwise): (usize, usize, usize),
) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        least < 33 && factor < 33 && otherwise < 33,
        constants.column_types()[least as int] == (Type::Decimal { precision: 38, scale: 2 }),
        constants.column_types()[factor as int] == (Type::Decimal { precision: 38, scale: 4 }),
        constants.column_types()[otherwise as int] == Type::Float64,
    ensures
        result matches Ok(quotient) ==> quotient@ == growth(
            constants.rows()[0],
            (first as int, second as int),
            (least as int, factor as int, otherwise as int),
        ),
{
    let conditions = vec![
        compare(
            column(first),
            CompareType::Greater,
            read_constant(constants, least, &Type::Decimal { precision: 38, scale: 2 })?,
        ),
    ];
    let results = vec![
        arithmetic(
            cast(
                arithmetic(
                    column(second),
                    ArithmeticOperator::Multiply,
                    read_constant(constants, factor, &Type::Decimal { precision: 38, scale: 4 })?,
                    ExecNumberType::Decimal { precision: 38, scale: 6 },
                ),
                ExecNumberType::Double,
            ),
            ArithmeticOperator::Divide,
            cast(column(first), ExecNumberType::Double),
            ExecNumberType::Double,
        ),
    ];
    let other = read_constant(constants, otherwise, &Type::Float64)?;
    proof {
        let given = constants.rows()[0];
        let plan = growth(
            given,
            (first as int, second as int),
            (least as int, factor as int, otherwise as int),
        );
        assert(expression_views(conditions@) =~= plan->Case_conditions);
        assert(expression_views(results@) =~= plan->Case_results);
    }
    Ok(case(conditions, results, other))
}

/// The growth has the same value on two rows that have the same two totals.
proof fn growth_reads_two_totals(
    constants: Row,
    columns: (int, int),
    numbers: (int, int, int),
    row: Row,
    other: Row,
)
    requires
        row[columns.0] == other[columns.0],
        row[columns.1] == other[columns.1],
    ensures
        evaluate(growth(constants, columns, numbers), row) == evaluate(
            growth(constants, columns, numbers),
            other,
        ),
{
    let plan = growth(constants, columns, numbers);
    let conditions = plan->Case_conditions;
    let results = plan->Case_results;
    reveal_with_fuel(evaluate, 5);
    assert(evaluate(conditions[0], row) == evaluate(conditions[0], other));
    assert(evaluate(results[0], row) == evaluate(results[0], other));
    assert(evaluate(*plan->Case_otherwise, row) == evaluate(*plan->Case_otherwise, other));
    assert(evaluate_operands(conditions, row) =~= evaluate_operands(conditions, other));
    assert(evaluate_operands(results, row) =~= evaluate_operands(results, other));
}

/// A pair of a row with three totals and a second web total passes the conditions of the last
/// join exactly if its ids are equal and its nine columns pass the comparison of the growth.
proof fn growth_is_compared_after(constants: Row, pair: Row)
    ensures
        passes_all(is_growing(constants), pair) == (passes_all(seq![is_equal(0, c(7))], pair)
            && passes_all(
            seq![grew_more_on_web(constants)],
            evaluate_each(nine_columns(), pair),
        )),
{
    let nine = evaluate_each(nine_columns(), pair);
    assert(nine[4] == pair[4] && nine[5] == pair[5] && nine[6] == pair[6] && nine[8]
        == pair[8]) by {
        reveal_with_fuel(evaluate, 1);
    }
    growth_reads_two_totals(constants, (6, 8), (27, 28, 29), nine, pair);
    growth_reads_two_totals(constants, (5, 4), (30, 31, 32), nine, pair);
    let both = is_growing(constants);
    let (first, second) = (seq![is_equal(0, c(7))], seq![grew_more_on_web(constants)]);
    assert(evaluate(second[0], nine) == evaluate(both[1], pair)) by {
        reveal_with_fuel(evaluate, 1);
    }
    assert(both[0] == first[0] && both[1] == second[0]);
    if passes_all(both, pair) {
        assert(evaluate(both[0], pair) == Value::Boolean(true));
        assert(evaluate(both[1], pair) == Value::Boolean(true));
        assert(passes_all(first, pair));
        assert(passes_all(second, nine));
    }
    if passes_all(first, pair) && passes_all(second, nine) {
        assert(evaluate(first[0], pair) == Value::Boolean(true));
        assert(evaluate(second[0], nine) == Value::Boolean(true));
        assert(passes_all(both, pair));
    }
}

/// The types of a total of the second year in stores with the two totals of the first year.
pub open spec fn three_total_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

/// The store totals of the second year with those of the first, and with the web totals of the
/// first year. Each of the three chains sends the year totals.
fn join_first_totals(
    constants: &RecordBatch,
    for_second_store: RecordBatchOperatorSpec,
    for_first_store: RecordBatchOperatorSpec,
    for_first_web: RecordBatchOperatorSpec,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        for_first_store.worker_count() == for_second_store.worker_count(),
        for_first_web.worker_count() == for_second_store.worker_count(),
        sends_exactly(for_second_store, total_rows, total_types()),
        sends_exactly(for_first_store, total_rows, total_types()),
        sends_exactly(for_first_web, total_rows, total_types()),
    ensures
        result matches Ok(joined) ==> {
            &&& joined.worker_count() == for_second_store.worker_count()
            &&& sends_exactly(
                joined,
                with_first_web_total(total_rows, constants.rows()[0]),
                three_total_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let types_of_totals = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    assert(types_of_totals@ =~= total_types());
    let pair_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];

    // The store totals of the second year, with those of the first.
    let second_store = pick_second_year(constants, for_second_store, 19, 20, Ghost(total_rows))?;
    let columns = vec![0, 1, 2, 3, 5];
    let second_store_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= names_and_total());
        assert(pick_columns(types_of_totals@, columns@) =~= second_store_types@);
    }
    let second_store = pick_columns_of(second_store, columns, Ghost(types_of_totals@));
    let first_store = pick_first_year(constants, for_first_store, 21, 22, Ghost(total_rows))?;
    let (keys, other_keys) = (vec![0], vec![0]);
    let (kept, other_kept) = (vec![0, 1, 2, 3, 4], vec![1]);
    let store_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 5, other_keys@) =~= seq![is_equal(0, c(5))]);
        assert(joined_columns(kept@, 5, other_kept@) =~= seq![
            c(0),
            c(1),
            c(2),
            c(3),
            c(4),
            c(6),
        ]);
        assert(pick_columns(second_store_types@, kept@) + pick_columns(pair_types@, other_kept@)
            =~= store_types@);
    }
    let of_stores = join_on_equal_columns(
        second_store,
        first_store,
        (&second_store_types, &pair_types),
        (keys, other_keys),
        (kept, other_kept),
    );
    assert(sends_exactly(of_stores, store_totals(total_rows, given), store_types@));

    // With the web total of the first year.
    let first_web = pick_first_year(constants, for_first_web, 23, 24, Ghost(total_rows))?;
    let (keys, other_keys) = (vec![0], vec![0]);
    let (kept, other_kept) = (vec![0, 1, 2, 3, 4, 5], vec![1]);
    proof {
        assert(equal_columns(keys@, 6, other_keys@) =~= seq![is_equal(0, c(6))]);
        assert(joined_columns(kept@, 6, other_kept@) =~= seq![
            c(0),
            c(1),
            c(2),
            c(3),
            c(4),
            c(5),
            c(7),
        ]);
        assert(pick_columns(store_types@, kept@) + pick_columns(pair_types@, other_kept@)
            =~= three_total_types());
    }
    let with_first_web = join_on_equal_columns(
        of_stores,
        first_web,
        (&store_types, &pair_types),
        (keys, other_keys),
        (kept, other_kept),
    );
    assert(sends_exactly(
        with_first_web,
        with_first_web_total(total_rows, given),
        three_total_types(),
    ));
    Ok(with_first_web)
}

/// Six of the nine columns of a row are the same six columns of the row.
proof fn six_of_nine_are_read(row: Row)
    ensures
        evaluate_each(six_of_nine_columns(), evaluate_each(nine_columns(), row)) == evaluate_each(
            six_of_nine_columns(),
            row,
        ),
{
    reveal_with_fuel(evaluate, 1);
    assert(evaluate_each(six_of_nine_columns(), evaluate_each(nine_columns(), row))
        =~= evaluate_each(six_of_nine_columns(), row));
}

/// The customers whose web total grew more: the rows with three totals, with the web total of
/// the second year, which `for_second_web` takes from the year totals. First all pairs with the
/// same id, and then those whose web total grew more.
fn keep_growing(
    constants: &RecordBatch,
    with_first_web: RecordBatchOperatorSpec,
    for_second_web: RecordBatchOperatorSpec,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        for_second_web.worker_count() == with_first_web.worker_count(),
        sends_exactly(
            with_first_web,
            with_first_web_total(total_rows, constants.rows()[0]),
            three_total_types(),
        ),
        sends_exactly(for_second_web, total_rows, total_types()),
    ensures
        result matches Ok(growing) ==> {
            &&& growing.worker_count() == with_first_web.worker_count()
            &&& sends_exactly(
                growing,
                growing_customers(total_rows, constants.rows()[0]),
                name_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost three_rows = with_first_web_total(total_rows, given);
    let types_of_totals = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
    ];
    assert(types_of_totals@ =~= total_types());
    let pair_types = vec![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    let three_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(three_types@ =~= three_total_types());
    let second_web = pick_second_year(constants, for_second_web, 25, 26, Ghost(total_rows))?;
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= id_and_total());
        assert(pick_columns(types_of_totals@, columns@) =~= pair_types@);
    }
    let second_web = pick_columns_of(second_web, columns, Ghost(types_of_totals@));
    let ghost second_web_rows = project(
        filter(total_rows, is_of_second_year(given, 25, 26)),
        id_and_total(),
    );
    assert(sends_exactly(second_web, second_web_rows, pair_types@));
    let (keys, other_keys) = (vec![0], vec![0]);
    let (kept, other_kept) = (vec![0, 1, 2, 3, 4, 5, 6], vec![0, 1]);
    let four_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 7, other_keys@) =~= seq![is_equal(0, c(7))]);
        assert(joined_columns(kept@, 7, other_kept@) =~= nine_columns());
        assert(pick_columns(three_types@, kept@) + pick_columns(pair_types@, other_kept@)
            =~= four_types@);
    }
    let with_all = join_on_equal_columns(
        with_first_web,
        second_web,
        (&three_types, &pair_types),
        (keys, other_keys),
        (kept, other_kept),
    );
    let ghost pairs = product(three_rows, second_web_rows);
    let ghost same_id = seq![is_equal(0, c(7))];
    assert(sends_exactly(
        with_all,
        project(filter(pairs, same_id), nine_columns()),
        four_types@,
    ));
    let conditions = vec![
        compare(
            divide_totals(constants, (6, 8), (27, 28, 29))?,
            CompareType::Greater,
            divide_totals(constants, (5, 4), (30, 31, 32))?,
        ),
    ];
    assert(expression_views(conditions@) =~= seq![grew_more_on_web(given)]);
    let grown = keep_rows(with_all, conditions, &four_types);
    let ghost growing_pairs = filter(pairs, is_growing(given));
    proof {
        assert forall|pair: Row| #[trigger]
            passes_all(is_growing(given), pair) == (passes_all(same_id, pair) && passes_all(
                seq![grew_more_on_web(given)],
                evaluate_each(nine_columns(), pair),
            )) by {
            growth_is_compared_after(given, pair);
        }
        other_conditions_can_come_after(
            pairs,
            same_id,
            nine_columns(),
            seq![grew_more_on_web(given)],
            is_growing(given),
        );
    }
    assert(sends_exactly(grown, project(growing_pairs, nine_columns()), four_types@));
    let columns = vec![0, 1, 2, 3, 7, 8];
    let ghost six_types = seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= six_of_nine_columns());
        assert(pick_columns(four_types@, columns@) =~= six_types);
        assert forall|row: Row| #[trigger]
            evaluate_each(six_of_nine_columns(), evaluate_each(nine_columns(), row))
                == evaluate_each(six_of_nine_columns(), row) by {
            six_of_nine_are_read(row);
        }
        projection_of_projection(
            growing_pairs,
            nine_columns(),
            six_of_nine_columns(),
            six_of_nine_columns(),
        );
    }
    let with_six = pick_columns_of(grown, columns, Ghost(four_types@));
    assert(sends_exactly(with_six, project(growing_pairs, six_of_nine_columns()), six_types));
    let columns = vec![0, 1, 2, 3];
    proof {
        assert(read_columns(columns@) =~= four_columns());
        assert(pick_columns(six_types, columns@) =~= name_types());
    }
    let names = pick_columns_of(with_six, columns, Ghost(six_types));
    assert(sends_exactly(names, growing_customers(total_rows, given), name_types()));
    Ok(names)
}

/// The customers whose web total grew more than their store total, from the year totals.
pub fn pick_growing_customers(
    constants: &RecordBatch,
    totals: RecordBatchOperatorSpec,
    Ghost(total_rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(totals, total_rows, total_types()),
    ensures
        result matches Ok(growing) ==> {
            &&& growing.worker_count() == totals.worker_count()
            &&& sends_exactly(
                growing,
                growing_customers(total_rows, constants.rows()[0]),
                name_types(),
            )
        },
{
    let (mut readers, shared) = share_rows(totals, 4);
    let ghost all_readers = readers@;
    let for_second_web = readers.pop().unwrap();
    let for_first_web = readers.pop().unwrap();
    let for_first_store = readers.pop().unwrap();
    let for_second_store = readers.pop().unwrap();
    assert(for_second_web == all_readers[3] && for_first_web == all_readers[2] && for_first_store
        == all_readers[1] && for_second_store == all_readers[0]);
    let with_first_web = join_first_totals(
        constants,
        for_second_store,
        for_first_store,
        for_first_web,
        Ghost(total_rows),
    )?;
    let names = keep_growing(constants, with_first_web, for_second_web, Ghost(total_rows))?;
    Ok(run_with_source(shared, names))
}

} // verus!
