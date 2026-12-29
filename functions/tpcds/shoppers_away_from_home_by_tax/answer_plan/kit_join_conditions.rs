//! A join that has more conditions than that columns are equal: the plan's
//! `project(filter(product(first, second), conditions), outputs)`, where `conditions` are the
//! equal columns and then others. A chain makes it of two steps: `join_on_equal_columns` (or
//! `join_keeping_first`) with the outputs of the plan, and then `keep_rows` with the other
//! conditions, written for the columns that the join keeps. `other_conditions_can_come_after`
//! says that the rows are the same, if the other conditions only read columns that are kept.

use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The pairs that pass `equal`, then their `outputs`, then of those the rows that pass
/// `others_on_outputs`: these are the outputs of the pairs that pass `conditions`, if a pair
/// passes `conditions` exactly when it passes `equal` and its outputs pass `others_on_outputs`.
pub proof fn other_conditions_can_come_after(
    pairs: Rows,
    equal: Seq<Expression>,
    outputs: Seq<Expression>,
    others_on_outputs: Seq<Expression>,
    conditions: Seq<Expression>,
)
    requires
        forall|pair: Row| #[trigger]
            passes_all(conditions, pair) == (passes_all(equal, pair) && passes_all(
                others_on_outputs,
                evaluate_each(outputs, pair),
            )),
    ensures
        filter(project(filter(pairs, equal), outputs), others_on_outputs) == project(
            filter(pairs, conditions),
            outputs,
        ),
    decreases pairs.len(),
{
    if pairs.len() == 0 {
        assert(pairs =~= Multiset::empty());
        assert(filter(pairs, equal) =~= Multiset::empty());
        assert(filter(pairs, conditions) =~= Multiset::empty());
        assert(filter(project(filter(pairs, equal), outputs), others_on_outputs)
            =~= Multiset::empty());
    } else {
        let pair = pairs.choose();
        let earlier = pairs.remove(pair);
        other_conditions_can_come_after(earlier, equal, outputs, others_on_outputs, conditions);
        assert(earlier.insert(pair) =~= pairs);
        let joined_earlier = filter(earlier, equal);
        let joined = filter(pairs, equal);
        let kept_earlier = filter(project(joined_earlier, outputs), others_on_outputs);
        let kept = filter(project(joined, outputs), others_on_outputs);
        let passing_earlier = filter(earlier, conditions);
        let passing = filter(pairs, conditions);
        let after = evaluate_each(outputs, pair);
        assert(passes_all(conditions, pair) == (passes_all(equal, pair) && passes_all(
            others_on_outputs,
            after,
        )));
        if passes_all(equal, pair) {
            assert(joined =~= joined_earlier.insert(pair));
            project_adds_a_row(joined_earlier, outputs, pair);
            if passes_all(others_on_outputs, after) {
                assert(kept =~= kept_earlier.insert(after));
                assert(passing =~= passing_earlier.insert(pair));
                project_adds_a_row(passing_earlier, outputs, pair);
            } else {
                assert(kept =~= kept_earlier);
                assert(passing =~= passing_earlier);
            }
        } else {
            assert(joined =~= joined_earlier);
            assert(passing =~= passing_earlier);
        }
    }
}

} // verus!
