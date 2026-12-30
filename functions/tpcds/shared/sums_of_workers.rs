//! What all workers send together: the sums of the wanted customers are those of the plan, and
//! the totals of the states stand for all sums of the plan.

use super::plan_parts::{
    customer_and_state, first_three, only_first, sum_and_count, sum_of_amounts,
};
use super::return_sums::{customer_number, is_of_worker, rows_of_first};
use super::state_totals::{a_part_stands_for_its_sums, parts_of_both_stand_for_both, stand_for};
use super::sum_batches::{without_count, without_customer};
use super::sum_returns::{is_sum_of_key, rows_of_worker, totals_of};
use super::worker_sums::{state_and_sum, sums_of};
use sql_semantics::facts::group_bags::{no_rows_have_no_groups, separate_groups_add_up};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::pipeline::operator::all_rows;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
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

/// Whether a row that was sent has no count: it is the sum of a customer.
pub open spec fn has_no_count() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(Expression::Column(3)))]
}

/// Whether a row that was sent has a count: it is the total of a state.
pub open spec fn has_a_count() -> Seq<Expression> {
    seq![Expression::Not(Box::new(Expression::IsNull(Box::new(Expression::Column(3)))))]
}

/// The state, the total and the count of a total.
pub open spec fn last_three() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2), Expression::Column(3)]
}

/// The sums of customers among the rows that were sent.
pub open spec fn kept_of(sent: Rows) -> Rows {
    project(filter(sent, has_no_count()), first_three())
}

/// The totals of states among the rows that were sent.
pub open spec fn parts_of(sent: Rows) -> Rows {
    project(filter(sent, has_a_count()), last_three())
}

/// A row of a GROUP BY has the key of some row, and then the values of its group.
pub proof fn group_has_a_source(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    row: Row,
) -> (source: Row)
    requires
        groups.len() > 0,
        aggregate(input, groups, functions).count(row) > 0,
    ensures
        input.count(source) > 0,
        row == evaluate_group_key(groups, source) + evaluate_aggregates(
            functions,
            select_group(input, groups, evaluate_group_key(groups, source)),
        ),
{
    let keys = input.dom().map(|row: Row| evaluate_group_key(groups, row));
    let row_of = |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key));
    assert(aggregate(input, groups, functions) == Multiset::from_set(keys.map(row_of)));
    assert(keys.map(row_of).contains(row));
    let key = choose|key: Row| keys.contains(key) && row_of(key) == row;
    choose|source: Row| input.dom().contains(source) && evaluate_group_key(groups, source) == key
}

/// Columns that are written and read back are the same.
proof fn columns_are_read_back(rows: Rows, written: Seq<Expression>, read: Seq<Expression>)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> evaluate_each(read, evaluate_each(written, row)) == row,
    ensures
        project(project(rows, written), read) == rows,
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(project(nothing, written) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies evaluate_each(
            read,
            evaluate_each(written, other),
        ) == other by {
            assert(rows.count(other) > 0);
        }
        columns_are_read_back(rest, written, read);
        project_adds_a_row(rest, written, row);
        project_adds_a_row(project(rest, written), read, evaluate_each(written, row));
        assert(rest.insert(row) =~= rows);
    }
}

proof fn sent_rows_can_be_told_apart(row: Row)
    ensures
        passes_all(has_no_count(), row) == (row[3] == Value::Null),
        passes_all(has_a_count(), row) == (row[3] != Value::Null),
{
    reveal_with_fuel(evaluate, 3);
    let (no_count, a_count) = (has_no_count(), has_a_count());
    assert(evaluate(no_count[0], row) == Value::Boolean(row[3] == Value::Null));
    assert(evaluate(a_count[0], row) == Value::Boolean(row[3] != Value::Null));
}

/// What a worker sends has its sums and its totals.
proof fn worker_sends_both(keys: Rows, returned: Rows)
    ensures
        kept_of(rows_of_worker(keys, returned)) == sums_of(returned).filter(is_sum_of_key(keys)),
        parts_of(rows_of_worker(keys, returned)) == totals_of(sums_of(returned)),
{
    let kept = sums_of(returned).filter(is_sum_of_key(keys));
    let totals = totals_of(sums_of(returned));
    let (first, second) = (project(kept, without_count()), project(totals, without_customer()));
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies evaluate_each(
        first_three(),
        evaluate_each(without_count(), row),
    ) == row by {
        let source = group_has_a_source(returned, customer_and_state(), sum_of_amounts(), row);
        assert(row.len() == 3);
        assert(evaluate_each(first_three(), evaluate_each(without_count(), row)) =~= row);
    }
    columns_are_read_back(kept, without_count(), first_three());
    let to_total = project(sums_of(returned), state_and_sum());
    assert forall|row: Row| #[trigger] totals.count(row) > 0 implies row.len() == 3
        && row[2] is Integer && evaluate_each(
        last_three(),
        evaluate_each(without_customer(), row),
    ) == row by {
        let source = group_has_a_source(to_total, only_first(), sum_and_count(), row);
        assert(row.len() == 3);
        assert(evaluate_each(last_three(), evaluate_each(without_customer(), row)) =~= row);
    }
    columns_are_read_back(totals, without_customer(), last_three());
    assert forall|row: Row| #[trigger] first.count(row) > 0 implies row[3] == Value::Null by {
        projected_row_has_a_source(kept, without_count(), row);
    }
    assert forall|row: Row| #[trigger] second.count(row) > 0 implies row[3] != Value::Null by {
        projected_row_has_a_source(totals, without_customer(), row);
        let source = choose|source: Row| #[trigger]
            totals.count(source) > 0 && evaluate_each(without_customer(), source) == row;
        assert(row[3] == source[2]);
    }
    let sent = first.add(second);
    assert forall|row: Row| #[trigger]
        filter(sent, has_no_count()).count(row) == first.count(row) by {
        sent_rows_can_be_told_apart(row);
    }
    assert forall|row: Row| #[trigger]
        filter(sent, has_a_count()).count(row) == second.count(row) by {
        sent_rows_can_be_told_apart(row);
    }
    assert(filter(sent, has_no_count()) =~= first);
    assert(filter(sent, has_a_count()) =~= second);
}

/// The returns of the customers of the first `end` workers.
spec fn is_of_first(worker_count: int, end: int) -> spec_fn(Row) -> bool {
    |row: Row| customer_number(row[1]) % worker_count < end
}

proof fn first_workers_send_both(keys: Rows, returned: Rows, worker_count: int, end: int)
    requires
        0 <= end <= worker_count,
        worker_count > 0,
    ensures
        ({
            let sent = rows_of_first(keys, returned, worker_count, end);
            let sums = sums_of(returned.filter(is_of_first(worker_count, end)));
            &&& kept_of(sent) == sums.filter(is_sum_of_key(keys))
            &&& stand_for(parts_of(sent), project(sums, state_and_sum()))
        }),
    decreases end,
{
    let nothing = Multiset::<Row>::empty();
    let all = returned.filter(is_of_first(worker_count, end));
    let sent = rows_of_first(keys, returned, worker_count, end);
    if end == 0 {
        assert(all =~= nothing) by {
            assert forall|row: Row| all.count(row) == 0 by {
                let number = customer_number(row[1]);
                vstd::arithmetic::div_mod::lemma_mod_bound(number, worker_count);
            }
        }
        let no_rows = all_rows(Seq::<arrow_array::RecordBatch>::empty());
        assert(no_rows =~= Seq::<Row>::empty());
        vstd::seq_lib::to_multiset_len(no_rows);
        assert(no_rows.to_multiset() =~= nothing);
        no_rows_have_no_groups(customer_and_state(), sum_of_amounts());
        no_rows_have_no_groups(only_first(), sum_and_count());
        a_part_stands_for_its_sums(nothing);
        assert(nothing.filter(is_sum_of_key(keys)) =~= nothing);
        assert(filter(nothing, has_no_count()) =~= nothing);
        assert(filter(nothing, has_a_count()) =~= nothing);
        assert(project(nothing, first_three()) =~= nothing);
        assert(project(nothing, last_three()) =~= nothing);
        assert(project(nothing, state_and_sum()) =~= nothing);
    } else {
        first_workers_send_both(keys, returned, worker_count, end - 1);
        let earlier = returned.filter(is_of_first(worker_count, end - 1));
        let own = returned.filter(is_of_worker(end - 1, worker_count));
        assert(all =~= earlier.add(own));
        let groups = customer_and_state();
        assert forall|a: Row, b: Row| #[trigger]
            earlier.count(a) > 0 && #[trigger] own.count(b) > 0 implies evaluate_group_key(
            groups,
            a,
        ) != evaluate_group_key(groups, b) by {
            assert(evaluate_group_key(groups, a)[0] == a[1]);
            assert(evaluate_group_key(groups, b)[0] == b[1]);
        }
        separate_groups_add_up(earlier, own, groups, sum_of_amounts());
        let (earlier_sums, own_sums) = (sums_of(earlier), sums_of(own));
        let earlier_sent = rows_of_first(keys, returned, worker_count, end - 1);
        let own_sent = rows_of_worker(keys, own);
        worker_sends_both(keys, own);
        assert(filter(sent, has_no_count()) =~= filter(earlier_sent, has_no_count()).add(
            filter(own_sent, has_no_count()),
        ));
        assert(filter(sent, has_a_count()) =~= filter(earlier_sent, has_a_count()).add(
            filter(own_sent, has_a_count()),
        ));
        project_both(
            filter(earlier_sent, has_no_count()),
            filter(own_sent, has_no_count()),
            first_three(),
        );
        project_both(
            filter(earlier_sent, has_a_count()),
            filter(own_sent, has_a_count()),
            last_three(),
        );
        let is_wanted = is_sum_of_key(keys);
        assert(earlier_sums.add(own_sums).filter(is_wanted) =~= earlier_sums.filter(is_wanted).add(
            own_sums.filter(is_wanted),
        ));
        project_both(earlier_sums, own_sums, state_and_sum());
        a_part_stands_for_its_sums(project(own_sums, state_and_sum()));
        parts_of_both_stand_for_both(
            parts_of(earlier_sent),
            project(earlier_sums, state_and_sum()),
            parts_of(own_sent),
            project(own_sums, state_and_sum()),
        );
    }
}

/// All workers together send the sums of the wanted customers, and totals that stand for all
/// sums.
pub proof fn workers_send_both(keys: Rows, returned: Rows, worker_count: int)
    requires
        worker_count > 0,
    ensures
        ({
            let sent = rows_of_first(keys, returned, worker_count, worker_count);
            &&& kept_of(sent) == sums_of(returned).filter(is_sum_of_key(keys))
            &&& stand_for(parts_of(sent), project(sums_of(returned), state_and_sum()))
        }),
{
    first_workers_send_both(keys, returned, worker_count, worker_count);
    let all = returned.filter(is_of_first(worker_count, worker_count));
    assert(all =~= returned) by {
        assert forall|row: Row| all.count(row) == returned.count(row) by {
            vstd::arithmetic::div_mod::lemma_mod_bound(customer_number(row[1]), worker_count);
        }
    }
}

} // verus!
