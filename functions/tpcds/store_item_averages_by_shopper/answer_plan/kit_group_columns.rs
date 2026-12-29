//! An aggregate whose keys and arguments are expressions returns the rows of the aggregate over
//! columns that a projection in front of it has calculated: pivot's `GROUP BY` reads columns.

use super::kit_group::{GroupFunction, group_functions};
use planner::types::Type;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregate, evaluate_aggregates, evaluate_group_key,
    has_values, select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{distinct, evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
};

/// Whether `projected` has on the values of `expressions` of every row the value that
/// `argument` has on the row.
pub open spec fn reads_projection(
    argument: Expression,
    projected: Expression,
    expressions: Seq<Expression>,
) -> bool {
    forall|row: Row| #[trigger]
        evaluate(projected, evaluate_each(expressions, row)) == evaluate(argument, row)
}

/// Whether `projected` is the same function as `function`, of an argument that reads the
/// projection. Only for counts and sums of whole numbers and decimals.
pub open spec fn computes_the_same(
    function: AggregateFunction,
    projected: AggregateFunction,
    expressions: Seq<Expression>,
) -> bool {
    match (function, projected) {
        (AggregateFunction::CountStar, AggregateFunction::CountStar) => true,
        (AggregateFunction::Count(argument), AggregateFunction::Count(other)) => reads_projection(
            argument,
            other,
            expressions,
        ),
        (AggregateFunction::Sum(argument), AggregateFunction::Sum(other)) => reads_projection(
            argument,
            other,
            expressions,
        ),
        (
            AggregateFunction::SumOfDecimals { argument, scale },
            AggregateFunction::SumOfDecimals { argument: other, scale: other_scale },
        ) => scale == other_scale && reads_projection(argument, other, expressions),
        _ => false,
    }
}

/// A projection has as many rows as its input.
proof fn projection_has_as_many_rows(rows: Rows, expressions: Seq<Expression>)
    ensures
        project(rows, expressions).len() == rows.len(),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        projection_has_as_many_rows(others, expressions);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
    }
}

/// A projection has as many rows that are counted as its input, if a row is counted when its
/// source is.
proof fn projection_has_as_many_counted(
    rows: Rows,
    expressions: Seq<Expression>,
    is_counted: spec_fn(Row) -> bool,
    is_projected_counted: spec_fn(Row) -> bool,
)
    requires
        forall|row: Row| #[trigger]
            is_projected_counted(evaluate_each(expressions, row)) == is_counted(row),
    ensures
        project(rows, expressions).filter(is_projected_counted).len() == rows.filter(
            is_counted,
        ).len(),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows.filter(is_counted) =~= Multiset::empty());
        assert(project(rows, expressions).filter(is_projected_counted) =~= Multiset::empty());
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        let projected_row = evaluate_each(expressions, row);
        projection_has_as_many_counted(others, expressions, is_counted, is_projected_counted);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
        assert(is_projected_counted(projected_row) == is_counted(row));
        let projected_others = project(others, expressions);
        if is_counted(row) {
            assert(rows.filter(is_counted) =~= others.filter(is_counted).insert(row));
            assert(projected_others.insert(projected_row).filter(is_projected_counted)
                =~= projected_others.filter(is_projected_counted).insert(projected_row));
        } else {
            assert(rows.filter(is_counted) =~= others.filter(is_counted));
            assert(projected_others.insert(projected_row).filter(is_projected_counted)
                =~= projected_others.filter(is_projected_counted));
        }
    }
}

/// The sum of an argument over rows is the sum over their projection of an expression that
/// reads it, and one has a value to add if the other has.
proof fn projection_has_the_same_sum(
    rows: Rows,
    expressions: Seq<Expression>,
    argument: Expression,
    projected: Expression,
)
    requires
        reads_projection(argument, projected, expressions),
    ensures
        sum(projected, project(rows, expressions)) == sum(argument, rows),
        has_values(projected, project(rows, expressions)) == has_values(argument, rows),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(project(rows, expressions).len() == 0);
        assert(!has_values(argument, rows));
        assert(!has_values(projected, project(rows, expressions)));
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        let projected_row = evaluate_each(expressions, row);
        let projected_others = project(others, expressions);
        projection_has_the_same_sum(others, expressions, argument, projected);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
        sum_adds_a_row(argument, others, row);
        sum_adds_a_row(projected, projected_others, projected_row);
        assert(evaluate(projected, projected_row) == evaluate(argument, row));
        if has_values(argument, rows) {
            let source = choose|source: Row| #[trigger]
                rows.count(source) > 0 && evaluate(argument, source) != Value::Null;
            if source == row {
                assert(projected_others.insert(projected_row).count(projected_row) > 0);
            } else {
                assert(others.count(source) > 0);
                let other = choose|other: Row| #[trigger]
                    projected_others.count(other) > 0 && evaluate(projected, other) != Value::Null;
                assert(projected_others.insert(projected_row).count(other) > 0);
            }
        }
        if has_values(projected, project(rows, expressions)) {
            let other = choose|other: Row| #[trigger]
                project(rows, expressions).count(other) > 0 && evaluate(projected, other)
                    != Value::Null;
            if other == projected_row {
                assert(rows.count(row) > 0);
            } else {
                assert(projected_others.count(other) > 0);
                let source = choose|source: Row| #[trigger]
                    others.count(source) > 0 && evaluate(argument, source) != Value::Null;
                assert(rows.count(source) > 0);
            }
        }
    }
}

/// A function over rows has the value of the same function over their projection.
proof fn projection_has_the_same_value(
    rows: Rows,
    expressions: Seq<Expression>,
    function: AggregateFunction,
    projected: AggregateFunction,
)
    requires
        computes_the_same(function, projected, expressions),
    ensures
        evaluate_aggregate(projected, project(rows, expressions)) == evaluate_aggregate(
            function,
            rows,
        ),
{
    match (function, projected) {
        (AggregateFunction::CountStar, AggregateFunction::CountStar) => {
            projection_has_as_many_rows(rows, expressions);
        },
        (AggregateFunction::Count(argument), AggregateFunction::Count(other)) => {
            projection_has_as_many_counted(
                rows,
                expressions,
                |row: Row| evaluate(argument, row) != Value::Null,
                |row: Row| evaluate(other, row) != Value::Null,
            );
        },
        (AggregateFunction::Sum(argument), AggregateFunction::Sum(other)) => {
            projection_has_the_same_sum(rows, expressions, argument, other);
        },
        (
            AggregateFunction::SumOfDecimals { argument, scale },
            AggregateFunction::SumOfDecimals { argument: other, scale: other_scale },
        ) => {
            projection_has_the_same_sum(rows, expressions, argument, other);
        },
        _ => {},
    }
}

/// The group of a key in a projection is the projection of the group of the key.
proof fn group_of_projection_is_projected(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<Expression>,
    projected_keys: Seq<Expression>,
    key: Row,
)
    requires
        forall|row: Row| #[trigger]
            evaluate_group_key(projected_keys, evaluate_each(expressions, row))
                == evaluate_group_key(keys, row),
    ensures
        select_group(project(rows, expressions), projected_keys, key) == project(
            select_group(rows, keys, key),
            expressions,
        ),
    decreases rows.len(),
{
    let group = select_group(rows, keys, key);
    let projected_group = select_group(project(rows, expressions), projected_keys, key);
    if rows.len() == 0 {
        assert(group =~= Multiset::empty());
        assert(projected_group =~= Multiset::empty());
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        let projected_row = evaluate_each(expressions, row);
        group_of_projection_is_projected(others, expressions, keys, projected_keys, key);
        let other_group = select_group(others, keys, key);
        let other_projected = select_group(project(others, expressions), projected_keys, key);
        project_adds_a_row(others, expressions, row);
        assert(rows =~= others.insert(row));
        assert(evaluate_group_key(projected_keys, projected_row) == evaluate_group_key(keys, row));
        if evaluate_group_key(keys, row) == key {
            assert(group =~= other_group.insert(row));
            assert(projected_group =~= other_projected.insert(projected_row));
            project_adds_a_row(other_group, expressions, row);
        } else {
            assert(group =~= other_group);
            assert(projected_group =~= other_projected);
        }
    }
}

/// Rows have a group for a key if the group has rows.
proof fn key_is_of_a_group_with_rows(rows: Rows, keys: Seq<Expression>, key: Row)
    ensures
        rows.dom().map(|row: Row| evaluate_group_key(keys, row)).contains(key) == (select_group(
            rows,
            keys,
            key,
        ).len() > 0),
{
    let key_of = |row: Row| evaluate_group_key(keys, row);
    let group = select_group(rows, keys, key);
    if rows.dom().map(key_of).contains(key) {
        let row = choose|row: Row| rows.dom().contains(row) && key_of(row) == key;
        assert(group.count(row) > 0);
    }
    if group.len() > 0 {
        let row = group.choose();
        assert(group.count(row) > 0);
        assert(rows.dom().contains(row));
        assert(key_of(row) == key);
    }
}

/// `aggregate(rows, keys, functions)` is the aggregate over the projection of `rows` to
/// `expressions`, of keys that have the same values there and of the same functions of
/// arguments that read the projection.
pub proof fn aggregate_reads_projection(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    projected_keys: Seq<Expression>,
    projected_functions: Seq<AggregateFunction>,
)
    requires
        (keys.len() == 0) == (projected_keys.len() == 0),
        forall|row: Row| #[trigger]
            evaluate_group_key(projected_keys, evaluate_each(expressions, row))
                == evaluate_group_key(keys, row),
        functions.len() == projected_functions.len(),
        forall|i: int|
            0 <= i < functions.len() ==> computes_the_same(
                #[trigger] functions[i],
                projected_functions[i],
                expressions,
            ),
    ensures
        aggregate(rows, keys, functions) == aggregate(
            project(rows, expressions),
            projected_keys,
            projected_functions,
        ),
{
    let projected = project(rows, expressions);
    assert forall|group: Rows| #[trigger]
        evaluate_aggregates(projected_functions, project(group, expressions))
            == evaluate_aggregates(functions, group) by {
        assert forall|i: int| 0 <= i < functions.len() implies evaluate_aggregate(
            projected_functions[i],
            project(group, expressions),
        ) == evaluate_aggregate(#[trigger] functions[i], group) by {
            projection_has_the_same_value(group, expressions, functions[i], projected_functions[i]);
        }
        assert(evaluate_aggregates(projected_functions, project(group, expressions))
            =~= evaluate_aggregates(functions, group));
    }
    if keys.len() == 0 {
        assert(evaluate_aggregates(projected_functions, project(rows, expressions))
            == evaluate_aggregates(functions, rows));
    } else {
        let all_keys = rows.dom().map(|row: Row| evaluate_group_key(keys, row));
        let all_projected_keys = projected.dom().map(
            |row: Row| evaluate_group_key(projected_keys, row),
        );
        let group_row = |key: Row|
            key + evaluate_aggregates(functions, select_group(rows, keys, key));
        let projected_group_row = |key: Row|
            key + evaluate_aggregates(
                projected_functions,
                select_group(projected, projected_keys, key),
            );
        assert forall|key: Row| #[trigger] group_row(key) == projected_group_row(key) by {
            group_of_projection_is_projected(rows, expressions, keys, projected_keys, key);
            let group = select_group(rows, keys, key);
            assert(evaluate_aggregates(projected_functions, project(group, expressions))
                == evaluate_aggregates(functions, group));
        }
        assert forall|key: Row| all_keys.contains(key) == #[trigger] all_projected_keys.contains(
            key,
        ) by {
            group_of_projection_is_projected(rows, expressions, keys, projected_keys, key);
            projection_has_as_many_rows(select_group(rows, keys, key), expressions);
            key_is_of_a_group_with_rows(rows, keys, key);
            key_is_of_a_group_with_rows(projected, projected_keys, key);
        }
        assert(all_keys =~= all_projected_keys);
        assert(group_row =~= projected_group_row);
    }
}

/// The function of a plan that `function` computes when the columns that it reads were
/// calculated from `expressions`, and have `types`.
pub open spec fn function_of_expressions(
    function: GroupFunction,
    expressions: Seq<Expression>,
    types: Seq<Type>,
) -> AggregateFunction {
    match function {
        GroupFunction::CountStar => AggregateFunction::CountStar,
        GroupFunction::Count(column) => AggregateFunction::Count(expressions[column as int]),
        GroupFunction::Sum(column) => match types[column as int] {
            Type::Decimal { scale, .. } => AggregateFunction::SumOfDecimals {
                argument: expressions[column as int],
                scale: scale as int,
            },
            _ => AggregateFunction::Sum(expressions[column as int]),
        },
        GroupFunction::Min(column) => AggregateFunction::Min(expressions[column as int]),
        GroupFunction::Max(column) => AggregateFunction::Max(expressions[column as int]),
    }
}

/// The same for each of `functions`.
pub open spec fn functions_of_expressions(
    functions: Seq<GroupFunction>,
    expressions: Seq<Expression>,
    types: Seq<Type>,
) -> Seq<AggregateFunction> {
    functions.map_values(
        |function: GroupFunction| function_of_expressions(function, expressions, types),
    )
}

/// The expressions that the columns `keys` were calculated from.
pub open spec fn keys_of_expressions(keys: Seq<usize>, expressions: Seq<Expression>) -> Seq<
    Expression,
> {
    keys.map_values(|key: usize| expressions[key as int])
}

/// What `group_rows` returns after a `compute_rows` of `expressions` is the aggregate of the
/// plan whose keys and arguments are these expressions. Only for counts and sums.
pub proof fn aggregate_reads_computed_columns(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<usize>,
    functions: Seq<GroupFunction>,
    types: Seq<Type>,
)
    requires
        types.len() == expressions.len(),
        forall|i: int| 0 <= i < keys.len() ==> #[trigger] keys[i] < expressions.len(),
        forall|i: int|
            0 <= i < functions.len() ==> {
                &&& (#[trigger] functions[i]).can_be_computed(types)
                &&& !(functions[i] is Min || functions[i] is Max)
            },
    ensures
        aggregate(
            project(rows, expressions),
            read_columns(keys),
            group_functions(functions, types),
        ) == aggregate(
            rows,
            keys_of_expressions(keys, expressions),
            functions_of_expressions(functions, expressions, types),
        ),
{
    reveal_with_fuel(evaluate, 2);
    let plan_keys = keys_of_expressions(keys, expressions);
    let plan_functions = functions_of_expressions(functions, expressions, types);
    assert forall|row: Row| #[trigger]
        evaluate_group_key(read_columns(keys), evaluate_each(expressions, row))
            == evaluate_group_key(plan_keys, row) by {
        assert(evaluate_group_key(read_columns(keys), evaluate_each(expressions, row))
            =~= evaluate_group_key(plan_keys, row));
    }
    assert forall|i: int| 0 <= i < functions.len() implies computes_the_same(
        #[trigger] plan_functions[i],
        group_functions(functions, types)[i],
        expressions,
    ) by {
        assert(functions[i].can_be_computed(types));
    }
    aggregate_reads_projection(
        rows,
        expressions,
        plan_keys,
        plan_functions,
        read_columns(keys),
        group_functions(functions, types),
    );
}

/// `distinct(rows)` is the aggregate without functions that has all `column_count` columns of
/// the rows as its keys, which `distinct_rows` returns.
pub proof fn distinct_is_an_aggregate(rows: Rows, columns: Seq<usize>)
    requires
        columns.len() > 0,
        forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] == i,
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == columns.len(),
    ensures
        aggregate(rows, read_columns(columns), Seq::<AggregateFunction>::empty()) == distinct(rows),
{
    reveal_with_fuel(evaluate, 2);
    let keys = read_columns(columns);
    let no_functions = Seq::<AggregateFunction>::empty();
    let key_of = |row: Row| evaluate_group_key(keys, row);
    let all_keys = rows.dom().map(key_of);
    let group_row = |key: Row|
        key + evaluate_aggregates(no_functions, select_group(rows, keys, key));
    assert forall|row: Row| rows.dom().contains(row) implies #[trigger] key_of(row) == row by {
        assert(rows.count(row) > 0);
        assert(key_of(row) =~= row);
    }
    assert(all_keys =~= rows.dom());
    assert forall|key: Row| #[trigger] group_row(key) == key by {
        assert(group_row(key) =~= key);
    }
    assert(all_keys.map(group_row) =~= rows.dom());
}

} // verus!
