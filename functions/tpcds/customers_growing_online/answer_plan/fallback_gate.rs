//! A gate for rows: one row with a mark, which says whether enough rows were found. Rows that
//! are given the same mark go through it, and rows with another mark do not. The plan with all
//! customers is behind such a gate, so it reads nothing unless too few rows were found.

use super::column_values::all_are_wide;
use super::kit_compute::compute_rows;
use super::kit_expression::{ExecExpression, column, compare, constant, expression_views, text};
use super::kit_filter::keep_rows;
use super::kit_group::{GroupFunction, aggregate_all_rows, group_functions};
use super::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use super::kit_rows::sends_exactly;
use super::kit_value::ExecValue;
use super::later_ids::is_within;
use super::plan_parts::{c, is_equal};
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::joined_rows::{product_with_nothing, product_with_one_more_left};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::join::{pair_with_each, product};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The type of a mark.
pub open spec fn mark_types() -> Seq<Type> {
    seq![Type::Int32]
}

/// Whether the count in the first column is at least `least`, or whether it is less.
pub open spec fn is_count_enough(least: int, is_enough: bool) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(c(0)),
            compare_type: if is_enough {
                CompareType::GreaterEqual
            } else {
                CompareType::Less
            },
            right: Box::new(Expression::Constant(Value::Integer(least))),
        },
    ]
}

/// How many rows there are, as one row.
pub open spec fn count_of(rows: Rows) -> Rows {
    aggregate(rows, Seq::<Expression>::empty(), seq![AggregateFunction::CountStar])
}

/// The mark that all rows and gates have.
pub open spec fn the_mark() -> Seq<Expression> {
    seq![Expression::Constant(Value::Integer(0))]
}

/// A gate for `found`: one row with the mark, or no row. The gate with `is_enough` has the row
/// if at least `least` rows have an id up to `bound`, and the other gate if fewer have.
pub open spec fn gate_for(found: Rows, bound: Seq<u8>, least: int, is_enough: bool) -> Rows {
    project(
        filter(count_of(filter(found, is_within(0, bound))), is_count_enough(least, is_enough)),
        the_mark(),
    )
}

/// A gate that is open: one row with the mark.
pub open spec fn open_gate() -> Rows {
    Multiset::singleton(seq![Value::Integer(0)])
}

/// `columns`, and then the mark.
pub open spec fn with_mark(columns: Seq<Expression>) -> Seq<Expression> {
    columns.push(Expression::Constant(Value::Integer(0)))
}

/// Whether the mark of a row, which comes after its `width` columns, is the mark of the gate
/// after it.
pub open spec fn has_mark_of_gate(width: int) -> Seq<Expression> {
    seq![is_equal(width, c(width + 1))]
}

/// `rows`, which have `columns`, if `gate` is open, and no rows if it has no row.
pub open spec fn rows_through_gate(rows: Rows, columns: Seq<Expression>, gate: Rows) -> Rows {
    project(
        filter(
            product(project(rows, with_mark(columns)), gate),
            has_mark_of_gate(columns.len() as int),
        ),
        columns,
    )
}

/// A count of rows is one row with their number.
proof fn count_is_one_row(rows: Rows)
    ensures
        count_of(rows) == Multiset::singleton(seq![Value::Integer(rows.len() as int)]),
{
    let functions = seq![AggregateFunction::CountStar];
    assert(functions.map_values(
        |function: AggregateFunction|
            sql_semantics::sql::aggregate::evaluate_aggregate(function, rows),
    ) =~= seq![Value::Integer(rows.len() as int)]);
}

/// A projection of one row is one row.
proof fn one_row_is_projected(row: Row, expressions: Seq<Expression>)
    ensures
        project(Multiset::singleton(row), expressions) == Multiset::singleton(
            evaluate_each(expressions, row),
        ),
{
    let none = Multiset::<Row>::empty();
    assert(project(none, expressions) == none);
    project_adds_a_row(none, expressions, row);
    assert(none.insert(row) =~= Multiset::singleton(row));
    assert(none.insert(evaluate_each(expressions, row)) =~= Multiset::singleton(
        evaluate_each(expressions, row),
    ));
}

/// Whether a count is at least `least`, or less, as a gate compares it.
proof fn count_is_compared(count: int, least: int, is_enough: bool)
    ensures
        passes_all(is_count_enough(least, is_enough), seq![Value::Integer(count)]) == (is_enough
            == (count >= least)),
{
    let conditions = is_count_enough(least, is_enough);
    let row = seq![Value::Integer(count)];
    assert(evaluate(conditions[0], row) == Value::Boolean(is_enough == (count >= least))) by {
        reveal_with_fuel(evaluate, 2);
    }
}

/// Of the two gates, the one for enough rows is open if at least `least` rows have an id up
/// to the bound, and the other one if fewer have. The gate that is not open has no row.
pub proof fn one_gate_is_open(found: Rows, bound: Seq<u8>, least: int, is_enough: bool)
    ensures
        gate_for(found, bound, least, is_enough) == if is_enough == (filter(
            found,
            is_within(0, bound),
        ).len() >= least) {
            open_gate()
        } else {
            Multiset::empty()
        },
{
    let counted = filter(found, is_within(0, bound));
    let count_row = seq![Value::Integer(counted.len() as int)];
    let conditions = is_count_enough(least, is_enough);
    let none = Multiset::<Row>::empty();
    count_is_one_row(counted);
    count_is_compared(counted.len() as int, least, is_enough);
    if is_enough == (counted.len() >= least) {
        assert(filter(Multiset::singleton(count_row), conditions) =~= Multiset::singleton(
            count_row,
        ));
        one_row_is_projected(count_row, the_mark());
        assert(evaluate_each(the_mark(), count_row) =~= seq![Value::Integer(0)]) by {
            reveal_with_fuel(evaluate, 1);
        }
    } else {
        assert(filter(Multiset::singleton(count_row), conditions) =~= none);
        assert(project(none, the_mark()) == none);
    }
}

/// The pairs of a row with the one row of a gate.
proof fn row_is_paired_with_gate(row: Row, gate_row: Row)
    ensures
        pair_with_each(row, Multiset::singleton(gate_row)) == Multiset::singleton(row + gate_row),
{
    let gate = Multiset::singleton(gate_row);
    let none = Multiset::<Row>::empty();
    reveal_with_fuel(pair_with_each, 2);
    assert(gate.len() == 1);
    assert(gate.count(gate.choose()) > 0);
    assert(gate.choose() == gate_row);
    assert(gate.remove(gate_row) =~= none);
    assert(none.insert(row + gate_row) =~= Multiset::singleton(row + gate_row));
}

/// A row with the mark, and then the row of an open gate: it passes the comparison of the
/// marks, and its first columns are the row.
proof fn marked_row_meets_gate(row: Row, columns: Seq<Expression>)
    requires
        row.len() == columns.len(),
        forall|i: int| 0 <= i < columns.len() ==> columns[i] == c(i),
    ensures
        ({
            let pair = evaluate_each(with_mark(columns), row) + seq![Value::Integer(0)];
            &&& passes_all(has_mark_of_gate(columns.len() as int), pair)
            &&& evaluate_each(columns, pair) == row
        }),
{
    let width = columns.len() as int;
    let marks = with_mark(columns);
    let marked = evaluate_each(marks, row);
    let gate_row = seq![Value::Integer(0)];
    let pair = marked + gate_row;
    let conditions = has_mark_of_gate(width);
    assert(marked.len() == width + 1);
    assert(pair[width] == marked[width] && pair[width + 1] == gate_row[0]);
    assert(marked[width] == evaluate(marks[width], row));
    assert(evaluate(marks[width], row) == Value::Integer(0));
    assert(evaluate(conditions[0], pair) == Value::Boolean(true)) by {
        reveal_with_fuel(evaluate, 2);
    }
    assert forall|i: int| 0 <= i < width implies evaluate_each(columns, pair)[i] == row[i] by {
        assert(pair[i] == marked[i]);
        assert(marked[i] == evaluate(marks[i], row));
        assert(marks[i] == columns[i]);
        assert(evaluate(c(i), row) == row[i]);
        assert(evaluate(c(i), pair) == pair[i]);
    }
    assert(evaluate_each(columns, pair) =~= row);
}

/// All rows go through an open gate.
pub proof fn open_gate_lets_rows_through(rows: Rows, columns: Seq<Expression>)
    requires
        all_are_wide(rows, columns.len() as int),
        forall|i: int| 0 <= i < columns.len() ==> columns[i] == c(i),
    ensures
        rows_through_gate(rows, columns, open_gate()) == rows,
    decreases rows.len(),
{
    let width = columns.len() as int;
    let gate_row = seq![Value::Integer(0)];
    let gate = open_gate();
    let conditions = has_mark_of_gate(width);
    let marks = with_mark(columns);
    let none = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= none);
        assert(project(none, marks) == none);
        assert(product(none, gate) == none);
        assert(filter(none, conditions) =~= none);
        assert(project(none, columns) == none);
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rows =~= others.insert(row));
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies other.len()
            == width by {
            assert(rows.count(other) > 0);
        }
        open_gate_lets_rows_through(others, columns);
        let marked = evaluate_each(marks, row);
        let pair = marked + gate_row;
        let other_pairs = product(project(others, marks), gate);
        project_adds_a_row(others, marks, row);
        product_with_one_more_left(project(others, marks), gate, marked);
        row_is_paired_with_gate(marked, gate_row);
        marked_row_meets_gate(row, columns);
        assert(filter(other_pairs.add(Multiset::singleton(pair)), conditions) =~= filter(
            other_pairs,
            conditions,
        ).insert(pair));
        project_adds_a_row(filter(other_pairs, conditions), columns, pair);
    }
}

/// No row goes through a gate that has no row.
pub proof fn closed_gate_lets_no_row_through(rows: Rows, columns: Seq<Expression>)
    ensures
        rows_through_gate(rows, columns, Multiset::empty()) == Multiset::<Row>::empty(),
{
    let none = Multiset::<Row>::empty();
    product_with_nothing(project(rows, with_mark(columns)));
    assert(filter(none, has_mark_of_gate(columns.len() as int)) =~= none);
    assert(project(none, columns) == none);
}

/// How many of the rows that `found` sends have an id up to `bound`, as one row.
pub fn count_first_rows(found: RecordBatchOperatorSpec, bound: Vec<u8>, Ghost(rows): Ghost<Rows>) -> (counted:
    RecordBatchOperatorSpec)
    requires
        sends_exactly(found, rows, seq![Type::Utf8, Type::Utf8, Type::Utf8]),
    ensures
        counted.worker_count() == found.worker_count(),
        sends_exactly(counted, count_of(filter(rows, is_within(0, bound@))), seq![Type::Int64]),
{
    let types = vec![Type::Utf8, Type::Utf8, Type::Utf8];
    assert(types@ =~= seq![Type::Utf8, Type::Utf8, Type::Utf8]);
    let conditions = vec![compare(column(0), CompareType::LessEqual, text(bound))];
    assert(expression_views(conditions@) =~= is_within(0, bound@));
    let with_first_ids = keep_rows(found, conditions, &types);
    let functions = vec![GroupFunction::CountStar];
    proof {
        assert(group_functions(functions@, types@) =~= seq![AggregateFunction::CountStar]);
        assert(functions@.map_values(|function: GroupFunction| function.result_type(types@))
            =~= seq![Type::Int64]);
    }
    aggregate_all_rows(with_first_ids, functions, &types)
}

/// One of the two gates, from the count that `counted` sends: see `gate_for`.
pub fn create_gate(
    counted: RecordBatchOperatorSpec,
    least: usize,
    is_enough: bool,
    Ghost(count_rows): Ghost<Rows>,
) -> (gate: RecordBatchOperatorSpec)
    requires
        sends_exactly(counted, count_rows, seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        gate.worker_count() == counted.worker_count(),
        sends_exactly(
            gate,
            project(filter(count_rows, is_count_enough(least as int, is_enough)), the_mark()),
            mark_types(),
        ),
{
    let count_types = vec![Type::Int64];
    assert(count_types@ =~= seq![Type::Int64]);
    let compare_type = if is_enough {
        CompareType::GreaterEqual
    } else {
        CompareType::Less
    };
    let conditions = vec![
        compare(column(0), compare_type, constant(ExecValue::Integer(least as i128))),
    ];
    assert(expression_views(conditions@) =~= is_count_enough(least as int, is_enough));
    let passing = keep_rows(counted, conditions, &count_types);
    let outputs = vec![constant(ExecValue::Integer(0))];
    assert(expression_views(outputs@) =~= the_mark());
    let types_of_mark = vec![Type::Int32];
    assert(types_of_mark@ =~= mark_types());
    compute_rows(passing, outputs, &count_types, &types_of_mark)
}

/// The rows that `chain` sends, if the gate is open, and else no rows. The outputs are the
/// columns of the rows and then the mark, and `kept` are those columns.
pub fn let_through_gate(
    chain: RecordBatchOperatorSpec,
    gate: RecordBatchOperatorSpec,
    types: &Vec<Type>,
    outputs: Vec<ExecExpression>,
    kept: Vec<usize>,
    Ghost(rows): Ghost<Rows>,
    Ghost(gate_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        gate.worker_count() == chain.worker_count(),
        sends_exactly(chain, rows, types@),
        sends_exactly(gate, gate_rows, mark_types()),
        0 < types.len() == kept.len(),
        forall|i: int| 0 <= i < kept.len() ==> kept[i] == i,
        expression_views(outputs@) == with_mark(read_columns(kept@)),
        !types@.contains(Type::Variant),
    ensures
        passed.worker_count() == chain.worker_count(),
        sends_exactly(passed, rows_through_gate(rows, read_columns(kept@), gate_rows), types@),
{
    let ghost columns = read_columns(kept@);
    let width = types.len();
    let mut marked_types: Vec<Type> = Vec::new();
    for i in 0..width
        invariant
            width == types.len(),
            marked_types@ == types@.take(i as int),
    {
        marked_types.push(types[i].clone());
        assert(types@.take(i + 1) =~= types@.take(i as int).push(types@[i as int]));
    }
    assert(types@.take(width as int) =~= types@);
    marked_types.push(Type::Int32);
    let gate_types = vec![Type::Int32];
    assert(gate_types@ =~= mark_types());
    assert(outputs@.len() == expression_views(outputs@).len());
    let marked = compute_rows(chain, outputs, types, &marked_types);
    let (keys, gate_keys) = (vec![width], vec![0]);
    let nothing: Vec<usize> = Vec::new();
    proof {
        assert(equal_columns(keys@, width + 1, gate_keys@) =~= has_mark_of_gate(width as int));
        assert(joined_columns(kept@, width + 1, nothing@) =~= columns);
        assert(pick_columns(marked_types@, kept@) + pick_columns(gate_types@, nothing@) =~= types@);
        assert(pick_columns(gate_types@, nothing@) =~= Seq::<Type>::empty());
    }
    join_on_equal_columns(
        marked,
        gate,
        (&marked_types, &gate_types),
        (keys, gate_keys),
        (kept, nothing),
    )
}

} // verus!
