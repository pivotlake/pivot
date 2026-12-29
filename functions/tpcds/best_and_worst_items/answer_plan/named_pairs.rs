//! What the query does with its two rankings: it pairs the items that have the same rank in
//! both, looks up the names of the two items, and returns the first of the pairs in its order.

use super::inner_join::have_equal;
use super::pair_maps::{
    a_join_maps_each_pair, a_join_of_columns_maps_each_pair, join_columns, join_of_two_rows,
    maps_of_pairs_agree,
};
use super::profit_rows::{
    conditions, first_and_count, item_averages, item_sale_columns, items_above, store_averages,
    store_sale_columns, three_columns, thresholds,
};
use super::ranked_items::{are_ranked_items, by_average};
use super::ranked_rows::{is_at_most, rank_only};
use super::row_lists::project_one_row;
use crate::plan_answers;
use sql_semantics::facts::projected_rows::{all_columns_are_the_row, projected_row_has_a_source};
use sql_semantics::sql::aggregate::aggregate_to_any;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::order::{SortKey, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use sql_semantics::sql::window::window;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The item and the rank of a row of a ranking, which has the average between them.
pub open spec fn item_and_rank() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2)]
}

/// The same two columns, and the item of the row that is paired with it.
pub open spec fn item_rank_and_other_item() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// The id of an item and its name, in a row of the table of items.
pub open spec fn id_and_name() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(21)]
}

/// What a pair keeps once the name of its first item is found: the rank, the other item and
/// the name.
pub open spec fn rank_item_and_name() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(4)]
}

/// What it keeps once the other name is found: the rank and both names.
pub open spec fn rank_and_names() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(4)]
}

/// The rows that the query sorts: for each pair of a row of `lowest` and one of `highest` with
/// the same rank, that rank and the names of the two items. `first_items` and `second_items`
/// are the table of items, for each of the two lookups.
pub open spec fn pairs_with_names(
    lowest: Rows,
    highest: Rows,
    first_items: Rows,
    second_items: Rows,
) -> Rows {
    join_columns(
        join_columns(
            join_columns(lowest, highest, have_equal(2, 5), item_rank_and_other_item()),
            project(first_items, id_and_name()),
            have_equal(0, 3),
            rank_item_and_name(),
        ),
        project(second_items, id_and_name()),
        have_equal(1, 3),
        rank_and_names(),
    )
}

/// The order of the answer: by rank, then by the first name and by the second, both from the
/// last one down.
pub open spec fn answer_order() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(1), is_descending: true, has_nulls_first: false },
        SortKey { expression: Expression::Column(2), is_descending: true, has_nulls_first: false },
    ]
}

/// Pairing one row of each ranking gives the same as pairing their items and ranks.
proof fn one_pair_of_ranked_rows(first: Row, second: Row)
    requires
        first.len() == 3,
        second.len() == 3,
    ensures
        join_columns(
            Multiset::singleton(first),
            Multiset::singleton(second),
            have_equal(2, 5),
            item_rank_and_other_item(),
        ) == join_columns(
            project(Multiset::singleton(first), item_and_rank()),
            project(Multiset::singleton(second), item_and_rank()),
            have_equal(1, 3),
            three_columns(),
        ),
{
    reveal_with_fuel(evaluate, 2);
    let picked = evaluate_each(item_and_rank(), first);
    let other_picked = evaluate_each(item_and_rank(), second);
    project_one_row(first, item_and_rank());
    project_one_row(second, item_and_rank());
    join_of_two_rows(first, second, have_equal(2, 5), item_rank_and_other_item());
    join_of_two_rows(picked, other_picked, have_equal(1, 3), three_columns());
    let same_rank = compare(first[2], CompareType::Equal, second[2]);
    assert(evaluate(have_equal(2, 5)[0], first + second) == same_rank);
    assert(evaluate(have_equal(1, 3)[0], picked + other_picked) == same_rank);
    assert(passes_all(have_equal(2, 5), first + second) == (same_rank == Value::Boolean(true)));
    assert(passes_all(have_equal(1, 3), picked + other_picked) == (same_rank == Value::Boolean(
        true,
    )));
    assert(evaluate_each(item_rank_and_other_item(), first + second) =~= evaluate_each(
        three_columns(),
        picked + other_picked,
    ));
}

/// Pairing the rows of two rankings by their rank gives the same as pairing the items and
/// ranks that the query keeps of them.
proof fn ranked_rows_pair_as_their_columns(lowest: Rows, highest: Rows)
    requires
        forall|row: Row| #[trigger] lowest.count(row) > 0 ==> row.len() == 3,
        forall|row: Row| #[trigger] highest.count(row) > 0 ==> row.len() == 3,
    ensures
        join_columns(lowest, highest, have_equal(2, 5), item_rank_and_other_item())
            == join_columns(
            project(lowest, item_and_rank()),
            project(highest, item_and_rank()),
            have_equal(1, 3),
            three_columns(),
        ),
{
    let whole = |left: Rows, right: Rows|
        join_columns(left, right, have_equal(2, 5), item_rank_and_other_item());
    let picked = |left: Rows, right: Rows|
        join_columns(
            project(left, item_and_rank()),
            project(right, item_and_rank()),
            have_equal(1, 3),
            three_columns(),
        );
    a_join_maps_each_pair(have_equal(2, 5), item_rank_and_other_item());
    a_join_of_columns_maps_each_pair(
        item_and_rank(),
        item_and_rank(),
        have_equal(1, 3),
        three_columns(),
    );
    assert forall|first: Row, second: Row|
        #![trigger lowest.count(first), highest.count(second)]
        lowest.count(first) > 0 && highest.count(second) > 0 implies whole(
        Multiset::singleton(first),
        Multiset::singleton(second),
    ) == picked(Multiset::singleton(first), Multiset::singleton(second)) by {
        one_pair_of_ranked_rows(first, second);
    }
    maps_of_pairs_agree(whole, picked, lowest, highest);
}

/// Each of the rows that the query sorts has three columns, so selecting them changes nothing.
proof fn named_pairs_have_three_columns(pairs: Rows, names: Rows)
    ensures
        project(
            join_columns(pairs, names, have_equal(1, 3), rank_and_names()),
            three_columns(),
        ) == join_columns(pairs, names, have_equal(1, 3), rank_and_names()),
{
    let matching = filter(product(pairs, names), have_equal(1, 3));
    let named = project(matching, rank_and_names());
    assert forall|row: Row| #[trigger] named.count(row) > 0 implies evaluate_each(
        three_columns(),
        row,
    ) == row by {
        projected_row_has_a_source(matching, rank_and_names(), row);
        assert(row.len() == 3);
        assert(evaluate_each(three_columns(), row) =~= row);
    }
    all_columns_are_the_row(named, three_columns());
}

/// The sales that one of the scans keeps, out of all rows of the table.
pub open spec fn kept_of_table(
    table: Rows,
    columns: Seq<Expression>,
    only_null_keys: bool,
    store: Value,
) -> Rows {
    filter(project(table, columns), conditions(only_null_keys, store))
}

/// The rankings and their pairs, in the order of the query and cut to its limit, are an answer
/// of the plan.
pub proof fn the_plan_returns_the_sorted_pairs(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    lowest: Rows,
    highest: Rows,
    output: Seq<Row>,
)
    requires
        are_ranked_items(
            lowest,
            kept_of_table(tables[0], item_sale_columns(), false, constants[0]),
            kept_of_table(tables[1], store_sale_columns(), true, constants[0]),
            seq![constants[0], constants[1], constants[2]],
            false,
            constants[3],
        ),
        are_ranked_items(
            highest,
            kept_of_table(tables[2], item_sale_columns(), false, constants[0]),
            kept_of_table(tables[3], store_sale_columns(), true, constants[0]),
            seq![constants[0], constants[4], constants[5]],
            true,
            constants[6],
        ),
        limit(
            sort(pairs_with_names(lowest, highest, tables[4], tables[5]), answer_order()),
            constants[7],
            constants[8],
        )(output),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    let first_constants = seq![constants[0], constants[1], constants[2]];
    let second_constants = seq![constants[0], constants[4], constants[5]];
    let first_items = kept_of_table(tables[0], item_sale_columns(), false, constants[0]);
    let first_of_store = kept_of_table(tables[1], store_sale_columns(), true, constants[0]);
    let second_items = kept_of_table(tables[2], item_sale_columns(), false, constants[0]);
    let second_of_store = kept_of_table(tables[3], store_sale_columns(), true, constants[0]);

    let first_reads = aggregate_to_any(store_averages(first_of_store), seq![], first_and_count());
    let first_read = choose|read: Rows|
        #[trigger] first_reads(read) && exists|ranked: Rows|
            #[trigger] window(
                items_above(item_averages(first_items), thresholds(read, first_constants)),
                seq![],
                by_average(false),
                rank_only(),
            )(ranked) && lowest == filter(ranked, is_at_most(2, constants[3]));
    let first_rankings = window(
        items_above(item_averages(first_items), thresholds(first_read, first_constants)),
        seq![],
        by_average(false),
        rank_only(),
    );
    let first_ranked = choose|ranked: Rows| #[trigger]
        first_rankings(ranked) && lowest == filter(ranked, is_at_most(2, constants[3]));

    let second_reads = aggregate_to_any(
        store_averages(second_of_store),
        seq![],
        first_and_count(),
    );
    let second_read = choose|read: Rows|
        #[trigger] second_reads(read) && exists|ranked: Rows|
            #[trigger] window(
                items_above(item_averages(second_items), thresholds(read, second_constants)),
                seq![],
                by_average(true),
                rank_only(),
            )(ranked) && highest == filter(ranked, is_at_most(2, constants[6]));
    let second_rankings = window(
        items_above(item_averages(second_items), thresholds(second_read, second_constants)),
        seq![],
        by_average(true),
        rank_only(),
    );
    let second_ranked = choose|ranked: Rows| #[trigger]
        second_rankings(ranked) && highest == filter(ranked, is_at_most(2, constants[6]));

    ranked_rows_pair_as_their_columns(lowest, highest);
    let pairs = join_columns(
        join_columns(
            project(filter(first_ranked, is_at_most(2, constants[3])), item_and_rank()),
            project(filter(second_ranked, is_at_most(2, constants[6])), item_and_rank()),
            have_equal(1, 3),
            three_columns(),
        ),
        project(tables[4], id_and_name()),
        have_equal(0, 3),
        rank_item_and_name(),
    );
    let names = project(tables[5], id_and_name());
    named_pairs_have_three_columns(pairs, names);
    let sorted = project(
        join_columns(pairs, names, have_equal(1, 3), rank_and_names()),
        three_columns(),
    );
    assert(sorted == pairs_with_names(lowest, highest, tables[4], tables[5]));
    assert(limit(sort(sorted, answer_order()), constants[7], constants[8])(output));
    assert(second_rankings(second_ranked));
    assert(second_reads(second_read));
    assert(first_rankings(first_ranked));
    assert(first_reads(first_read));
}

} // verus!
