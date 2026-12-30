//! The plan joins the sums of the channels on the id and on how near they are in one step. The
//! same rows come out of a join on the id alone and a filter after it.

use super::early_sums::{amount, first_column, is_key_after, sum_of};
use super::joined_sources::find_rows_of_pair;
use super::kit_joined_keys::projected_row_has_all_columns;
use super::plan_parts::{
    alike, are_equal, first_two, id_and_price, read, sums_of_ids, sums_of_two, two_are_alike,
};
use sql_semantics::facts::projected_rows::all_columns_are_the_row;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether all rows have this many columns.
pub open spec fn have_width(rows: Rows, width: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == width
}

pub open spec fn all_columns(width: int) -> Seq<Expression> {
    Seq::new(width as nat, |i: int| read(i))
}

pub proof fn sums_have_two_columns(items: Rows, sales: Rows)
    ensures
        have_width(sums_of_ids(items, sales), 2),
{
    let summed = aggregate(
        project(filter(product(items, sales), is_key_after(0, 2)), id_and_price()),
        first_column(),
        sum_of(amount()),
    );
    let sums = sums_of_ids(items, sales);
    assert forall|row: Row| #[trigger] sums.count(row) > 0 implies row.len() == 2 by {
        projected_row_has_all_columns(project(summed, first_two()), first_two(), row);
    }
}

pub proof fn two_have_three_columns(first: Rows, second: Rows, constants: Row)
    ensures
        have_width(sums_of_two(first, second, constants), 3),
{
    let outputs = seq![read(0), read(1), read(3)];
    let pairs = alike(first, second, are_equal(0, 2), two_are_alike(constants));
    let two = sums_of_two(first, second, constants);
    assert forall|row: Row| #[trigger] two.count(row) > 0 implies row.len() == 3 by {
        projected_row_has_all_columns(pairs, outputs, row);
    }
}

pub proof fn ids_can_be_joined_first(
    rows: Rows,
    others: Rows,
    (width, other_width): (int, int),
    on_id: Seq<Expression>,
    condition: Expression,
)
    requires
        0 < width,
        0 < other_width,
        have_width(rows, width),
        have_width(others, other_width),
        on_id.len() == 1,
    ensures
        filter(
            project(filter(product(rows, others), on_id), all_columns(width + other_width)),
            seq![condition],
        ) == alike(rows, others, on_id, condition),
{
    let pairs = filter(product(rows, others), on_id);
    let columns = all_columns(width + other_width);
    assert forall|pair: Row| #[trigger] pairs.count(pair) > 0 implies evaluate_each(columns, pair)
        == pair by {
        assert(product(rows, others).count(pair) > 0);
        let sources = find_rows_of_pair(rows, others, pair);
        assert(evaluate_each(columns, pair) =~= pair);
    }
    all_columns_are_the_row(pairs, columns);
    let both = seq![on_id[0], condition];
    assert forall|pair: Row| passes_all(both, pair) == (#[trigger] passes_all(on_id, pair)
        && passes_all(seq![condition], pair)) by {
        assert(both[0] == on_id[0] && both[1] == condition);
        assert(seq![condition][0] == condition);
        if passes_all(both, pair) {
            assert(evaluate(both[0], pair) == Value::Boolean(true));
            assert(evaluate(both[1], pair) == Value::Boolean(true));
        }
        if passes_all(on_id, pair) && passes_all(seq![condition], pair) {
            assert(evaluate(on_id[0], pair) == Value::Boolean(true));
            assert(evaluate(seq![condition][0], pair) == Value::Boolean(true));
        }
    }
    assert(filter(pairs, seq![condition]) =~= filter(product(rows, others), both));
}

} // verus!
