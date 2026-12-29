//! A projection that keeps the sort columns can follow the sort and the limit.
//!
//! A plan that calculates values for every row, sorts the rows by columns that the calculation
//! only passes on, and then keeps the first rows, calculates the values of all the rows it drops.
//! The chain can sort and cut the rows first and calculate the values of the rows that are left:
//! every list of rows that it can send like that is one that the plan can return
//! (`projection_can_follow_sort_and_limit`).
//!
//! The sort keys of the plan read the calculated rows, and the keys of the chain read the rows
//! before the calculation. What ties them together is `order_as_their_sources`: each key of the
//! plan has, on a calculated row, the value that the chain's key has on the row it was
//! calculated from.

use super::kit_rows::sends_in_order;
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::projected_rows::project_each;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::query::{arrive_in_order, is_an_answer};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::order::{
    Answers, SortKey, comes_before, limit, project_in_order, sort, take_rows,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `keys` put the values of `expressions` on the rows of `rows` in the order in which
/// `source_keys` put the rows themselves: each key has the direction of its source key, and on
/// the calculated row it has the value that the source key has on the row.
pub open spec fn order_as_their_sources(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<SortKey>,
    source_keys: Seq<SortKey>,
) -> bool {
    &&& keys.len() == source_keys.len()
    &&& forall|k: int|
        0 <= k < keys.len() ==> {
            &&& (#[trigger] keys[k]).is_descending == source_keys[k].is_descending
            &&& keys[k].has_nulls_first == source_keys[k].has_nulls_first
        }
    &&& forall|k: int, row: Row|
        0 <= k < keys.len() && rows.count(row) > 0 ==> #[trigger] evaluate(
            keys[k].expression,
            evaluate_each(expressions, row),
        ) == evaluate(source_keys[k].expression, row)
}

/// Two calculated rows have to come in the order of the rows they were calculated from.
pub proof fn calculated_rows_keep_their_order(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<SortKey>,
    source_keys: Seq<SortKey>,
    row: Row,
    other: Row,
)
    requires
        order_as_their_sources(rows, expressions, keys, source_keys),
        rows.count(row) > 0,
        rows.count(other) > 0,
    ensures
        comes_before(keys, evaluate_each(expressions, row), evaluate_each(expressions, other))
            == comes_before(source_keys, row, other),
    decreases keys.len(),
{
    if keys.len() > 0 {
        let (rest, source_rest) = (keys.drop_first(), source_keys.drop_first());
        assert(order_as_their_sources(rows, expressions, rest, source_rest)) by {
            assert forall|k: int| 0 <= k < rest.len() implies {
                &&& (#[trigger] rest[k]).is_descending == source_rest[k].is_descending
                &&& rest[k].has_nulls_first == source_rest[k].has_nulls_first
            } by {
                assert(rest[k] == keys[k + 1]);
                assert(source_rest[k] == source_keys[k + 1]);
            }
            assert forall|k: int, any: Row|
                0 <= k < rest.len() && rows.count(any) > 0 implies #[trigger] evaluate(
                rest[k].expression,
                evaluate_each(expressions, any),
            ) == evaluate(source_rest[k].expression, any) by {
                assert(rest[k] == keys[k + 1]);
                assert(source_rest[k] == source_keys[k + 1]);
                assert(evaluate(keys[k + 1].expression, evaluate_each(expressions, any))
                    == evaluate(source_keys[k + 1].expression, any));
            }
        }
        calculated_rows_keep_their_order(rows, expressions, rest, source_rest, row, other);
        assert(keys[0].is_descending == source_keys[0].is_descending);
        assert(evaluate(keys[0].expression, evaluate_each(expressions, row)) == evaluate(
            source_keys[0].expression,
            row,
        ));
        assert(evaluate(keys[0].expression, evaluate_each(expressions, other)) == evaluate(
            source_keys[0].expression,
            other,
        ));
    }
}

/// What a chain sends that sorts `rows` by `source_keys`, keeps the rows of the limit, and
/// then calculates `expressions`, is an answer of the plan that calculates `expressions` for
/// all rows, sorts them by `keys` and then keeps the rows of the limit.
pub proof fn projection_can_follow_sort_and_limit(
    rows: Rows,
    expressions: Seq<Expression>,
    keys: Seq<SortKey>,
    source_keys: Seq<SortKey>,
    row_count: Value,
    skipped: Value,
    output: Seq<Row>,
)
    requires
        order_as_their_sources(rows, expressions, keys, source_keys),
        row_count->Integer_0 >= 0,
        skipped->Integer_0 >= 0,
        project_in_order(limit(sort(rows, source_keys), row_count, skipped), expressions)(output),
    ensures
        limit(sort(project(rows, expressions), keys), row_count, skipped)(output),
{
    let source_answers = limit(sort(rows, source_keys), row_count, skipped);
    let first = choose|first: Seq<Row>| #[trigger]
        source_answers(first) && output == first.map_values(
            |row: Row| evaluate_each(expressions, row),
        );
    let sorted_sources = sort(rows, source_keys);
    let sorted = choose|sorted: Seq<Row>| #[trigger]
        sorted_sources(sorted) && first == take_rows(
            sorted,
            row_count->Integer_0,
            skipped->Integer_0,
        );
    let calculated = sorted.map_values(|row: Row| evaluate_each(expressions, row));
    project_each(sorted, expressions);
    assert(calculated.to_multiset() == project(rows, expressions));
    assert forall|i: int, j: int| 0 <= i < j < calculated.len() implies !comes_before(
        keys,
        #[trigger] calculated[j],
        #[trigger] calculated[i],
    ) by {
        assert(sorted.to_multiset().count(sorted[i]) > 0);
        assert(sorted.to_multiset().count(sorted[j]) > 0);
        calculated_rows_keep_their_order(
            rows,
            expressions,
            keys,
            source_keys,
            sorted[j],
            sorted[i],
        );
        assert(!comes_before(source_keys, sorted[j], sorted[i]));
    }
    let sorted_answers = sort(project(rows, expressions), keys);
    assert(sorted_answers(calculated));
    assert(output =~= take_rows(calculated, row_count->Integer_0, skipped->Integer_0));
}

/// A chain that sends one of some answers sends one of any answers that they are among.
pub proof fn sends_one_of_more_answers(
    chain: RecordBatchOperatorSpec,
    answers: Answers,
    more: Answers,
    types: Seq<Type>,
)
    requires
        sends_in_order(chain, answers, types),
        forall|output: Seq<Row>| #[trigger] answers(output) ==> more(output),
    ensures
        sends_in_order(chain, more, types),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) implies is_an_answer(sent, more) by {
        assert(is_an_answer(sent, answers));
        let output = choose|output: Seq<Row>| #[trigger]
            arrive_in_order(sent, output) && answers(output);
        assert(more(output));
    }
}

} // verus!
