//! The sums of all customers of a worker. Its customers are in ranges that are small enough for
//! the cache, and each range is added up on its own. What comes out are the total and the count
//! of the sums of each state, and the sums of the wanted customers.

use super::customer_lists::{MOST_RETURNS, Returned, StateSum};
use super::plan_parts::{customer_and_state, only_first, sum_and_count, sum_of_amounts};
use super::range_sums::{
    CustomerSum, PlacedSum, STATE_COUNT, StateTotal, Workspace, all_sums_are_the_groups,
    are_sums_before, are_totals_of, create_totals, is_marked, is_total_of, kept_of,
    one_if_value, one_of_each_sum, placed_rows, sum_range, sum_value, sums_only, tally,
};
use super::returned_rows::{
    Places, amount_value, customer_value, have_zeros, key_of, rows_before, state_value,
    states_differ, sum_row,
};
use dispatch::UnaryError;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys, separate_groups_add_up,
    share_no_group,
};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{
    aggregate, evaluate_aggregates, evaluate_group_key, has_values, select_group, sum,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The state and the sum of a sum, which has its customer first.
pub open spec fn state_and_sum() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(2)]
}

/// The state and the sum of each of these sums.
pub open spec fn state_rows(all: Seq<StateSum>) -> Rows
    decreases all.len(),
{
    if all.len() == 0 {
        Multiset::empty()
    } else {
        state_rows(all.drop_last()).insert(state_row(all.last()))
    }
}

pub open spec fn state_row(found: StateSum) -> Row {
    seq![state_value(found.state), amount_value(found.has_sum, found.sum as int)]
}

/// The key of the group of a state.
pub open spec fn state_key(state: u16) -> Row {
    seq![state_value(state)]
}

/// The row of the plan for the sums of a state: the state, their total and their count.
pub open spec fn total_row(state: u16, total: StateTotal) -> Row {
    seq![
        state_value(state),
        amount_value(total.value_count > 0, total.sum as int),
        Value::Integer(total.value_count as int),
    ]
}

/// The rows of the states before `end` that have a sum.
pub open spec fn total_rows(totals: Seq<StateTotal>, end: int) -> Seq<Row>
    decreases end,
{
    if end <= 0 {
        Seq::empty()
    } else {
        let earlier = total_rows(totals, end - 1);
        if totals[end - 1].sum_count > 0 {
            earlier.push(total_row((end - 1) as u16, totals[end - 1]))
        } else {
            earlier
        }
    }
}

/// The keys of the groups of the same states.
spec fn total_keys(totals: Seq<StateTotal>, end: int) -> Seq<Row>
    decreases end,
{
    if end <= 0 {
        Seq::empty()
    } else {
        let earlier = total_keys(totals, end - 1);
        if totals[end - 1].sum_count > 0 {
            earlier.push(state_key((end - 1) as u16))
        } else {
            earlier
        }
    }
}

/// The group of a state has the values that its sums have.
proof fn state_group_has_the_sums(all: Seq<StateSum>, state: u16)
    ensures
        ({
            let group = select_group(state_rows(all), only_first(), state_key(state));
            let amount = Expression::Column(1);
            &&& group.len() == tally(all, state as int, one_of_each_sum())
            &&& sum(amount, group) == tally(all, state as int, sum_value())
            &&& has_values(amount, group) == (tally(all, state as int, one_if_value()) > 0)
            &&& group.filter(|row: Row| evaluate(amount, row) != Value::Null).len() == tally(
                all,
                state as int,
                one_if_value(),
            )
        }),
    decreases all.len(),
{
    let groups = only_first();
    let key = state_key(state);
    let amount = Expression::Column(1);
    let has_amount = |row: Row| evaluate(amount, row) != Value::Null;
    let group = select_group(state_rows(all), groups, key);
    if all.len() == 0 {
        assert(group =~= Multiset::empty());
        assert(group.filter(has_amount) =~= Multiset::empty());
    } else {
        let found = all.last();
        let row = state_row(found);
        let earlier = select_group(state_rows(all.drop_last()), groups, key);
        state_group_has_the_sums(all.drop_last(), state);
        states_differ(found.state, state);
        assert(evaluate_group_key(groups, row) =~= state_key(found.state));
        assert(state_key(found.state)[0] == state_value(found.state));
        assert(key[0] == state_value(state));
        if found.state == state {
            assert(group =~= earlier.insert(row));
            sum_adds_a_row(amount, earlier, row);
            assert(evaluate(amount, row) == row[1]);
            if found.has_sum {
                assert(group.filter(has_amount) =~= earlier.filter(has_amount).insert(row));
            } else {
                assert(group.filter(has_amount) =~= earlier.filter(has_amount));
            }
            has_values_if_counted(group);
        } else {
            assert(group =~= earlier);
        }
    }
}

/// A group has a value if one of its rows does.
proof fn has_values_if_counted(group: Rows)
    ensures
        has_values(Expression::Column(1), group) == (group.filter(
            |row: Row| evaluate(Expression::Column(1), row) != Value::Null,
        ).len() > 0),
{
    let amount = Expression::Column(1);
    let valued = group.filter(|row: Row| evaluate(amount, row) != Value::Null);
    if has_values(amount, group) {
        let row = choose|row: Row| #[trigger]
            group.count(row) > 0 && evaluate(amount, row) != Value::Null;
        assert(valued.count(row) > 0);
    }
    if valued.len() > 0 {
        let row = valued.choose();
        assert(valued.count(row) > 0);
        assert(group.count(row) > 0);
    }
}

/// A row of the list is that of one of the sums.
proof fn state_row_is_of_a_sum(all: Seq<StateSum>, row: Row) -> (k: int)
    requires
        state_rows(all).count(row) > 0,
    ensures
        0 <= k < all.len(),
        row == state_row(all[k]),
    decreases all.len(),
{
    if row == state_row(all.last()) {
        all.len() - 1
    } else {
        state_row_is_of_a_sum(all.drop_last(), row)
    }
}

proof fn a_sum_is_counted(all: Seq<StateSum>, k: int)
    requires
        0 <= k < all.len(),
    ensures
        tally(all, all[k].state as int, one_of_each_sum()) > 0,
    decreases all.len(),
{
    let state = all[k].state;
    state_group_has_the_sums(all.drop_last(), state);
    if k < all.len() - 1 {
        assert(all.drop_last()[k] == all[k]);
        a_sum_is_counted(all.drop_last(), k);
    }
}

proof fn total_rows_have_their_keys(totals: Seq<StateTotal>, all: Seq<StateSum>, end: int)
    requires
        0 <= end <= STATE_COUNT,
        are_totals_of(totals, all),
    ensures
        ({
            let keys = total_keys(totals, end);
            let made = total_rows(totals, end);
            let rows = state_rows(all);
            &&& keys.len() == made.len()
            &&& forall|i: int, j: int| 0 <= i < j < keys.len() ==> keys[i] != keys[j]
            &&& forall|i: int|
                0 <= i < keys.len() ==> {
                    let group = select_group(rows, only_first(), #[trigger] keys[i]);
                    &&& exists|state: u16| state < end && keys[i] == #[trigger] state_key(state)
                    &&& group.len() > 0
                    &&& made[i] == keys[i] + evaluate_aggregates(sum_and_count(), group)
                }
            &&& forall|state: u16|
                state < end && totals[state as int].sum_count > 0 ==> keys.contains(
                    #[trigger] state_key(state),
                )
        }),
    decreases end,
{
    if end > 0 {
        total_rows_have_their_keys(totals, all, end - 1);
        let state = (end - 1) as u16;
        let earlier = total_keys(totals, end - 1);
        let keys = total_keys(totals, end);
        assert(is_total_of(totals[end - 1], all, end - 1));
        if totals[end - 1].sum_count > 0 {
            let group = select_group(state_rows(all), only_first(), state_key(state));
            state_group_has_the_sums(all, state);
            assert(total_row(state, totals[end - 1]) =~= state_key(state) + evaluate_aggregates(
                sum_and_count(),
                group,
            ));
            assert forall|i: int| 0 <= i < earlier.len() implies earlier[i] != state_key(state) by {
                let other = choose|other: u16|
                    other < end - 1 && earlier[i] == #[trigger] state_key(other);
                states_differ(other, state);
                assert(state_key(other)[0] == state_value(other));
                assert(state_key(state)[0] == state_value(state));
            }
            assert(keys[earlier.len() as int] == state_key(state));
            assert forall|other: u16|
                other < end && totals[other as int].sum_count > 0 implies keys.contains(
                #[trigger] state_key(other),
            ) by {
                if other < end - 1 {
                    assert(earlier.contains(state_key(other)));
                    let i = earlier.index_of(state_key(other));
                    assert(keys[i] == state_key(other));
                } else {
                    assert(other == state);
                }
            }
        }
    }
}

/// The totals of all states are what the plan's `GROUP BY` returns for the sums.
pub proof fn totals_are_the_groups(totals: Seq<StateTotal>, all: Seq<StateSum>)
    requires
        are_totals_of(totals, all),
    ensures
        total_rows(totals, STATE_COUNT as int).to_multiset() == aggregate(
            state_rows(all),
            only_first(),
            sum_and_count(),
        ),
{
    let end = STATE_COUNT as int;
    let keys = total_keys(totals, end);
    let rows = state_rows(all);
    let groups = only_first();
    total_rows_have_their_keys(totals, all, end);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies keys.contains(
        evaluate_group_key(groups, row),
    ) by {
        let k = state_row_is_of_a_sum(all, row);
        let state = all[k].state;
        a_sum_is_counted(all, k);
        assert(is_total_of(totals[state as int], all, state as int));
        assert(evaluate_group_key(groups, row) =~= state_key(state));
    }
    assert(are_group_keys(keys, rows, groups));
    assert(aggregate_each(keys, rows, groups, sum_and_count()) =~= total_rows(totals, end));
    a_row_for_each_key_is_the_aggregate(keys, rows, groups, sum_and_count());
}

/// Whether a customer is wanted, by the row of one of its sums.
pub open spec fn is_wanted_sum(marks: Seq<bool>) -> spec_fn(Row) -> bool {
    |row: Row|
        match row[0] {
            Value::Integer(key) => key >= 0 && is_marked(marks, key + 1),
            _ => false,
        }
}

/// The row of a kept sum: customer, state and sum.
pub open spec fn kept_row(kept: CustomerSum) -> Row {
    seq![
        customer_value(kept.customer as int),
        state_value(kept.found.state),
        amount_value(kept.found.has_sum, kept.found.sum as int),
    ]
}

pub open spec fn kept_rows(kept: Seq<CustomerSum>) -> Rows {
    kept.map_values(|one: CustomerSum| kept_row(one)).to_multiset()
}

/// Two lists of kept sums have the rows of both.
pub proof fn kept_rows_of_both(first: Seq<CustomerSum>, second: Seq<CustomerSum>)
    ensures
        kept_rows(first + second) == kept_rows(first).add(kept_rows(second)),
{
    let row_of = |one: CustomerSum| kept_row(one);
    assert((first + second).map_values(row_of) =~= first.map_values(row_of) + second.map_values(
        row_of,
    ));
    vstd::seq_lib::lemma_multiset_commutative(first.map_values(row_of), second.map_values(row_of));
}

/// The kept sums of a range are the sums of its wanted customers.
proof fn kept_sums_are_wanted(places: Places, all: Seq<PlacedSum>, marks: Seq<bool>)
    requires
        places.first >= 0,
        places.step > 0,
        marks.len() <= u64::MAX,
        marks.len() > 0 ==> !marks[0],
        forall|k: int| 0 <= k < all.len() ==> (#[trigger] all[k]).place >= 0,
    ensures
        kept_rows(kept_of(places, all, marks)) == placed_rows(places, all).to_multiset().filter(
            is_wanted_sum(marks),
        ),
    decreases all.len(),
{
    let row_of = |one: CustomerSum| kept_row(one);
    let is_wanted = is_wanted_sum(marks);
    if all.len() == 0 {
        assert(kept_of(places, all, marks).map_values(row_of) =~= Seq::<Row>::empty());
        assert(placed_rows(places, all) =~= Seq::<Row>::empty());
        assert(placed_rows(places, all).to_multiset().filter(is_wanted) =~= Multiset::empty());
    } else {
        let earlier = all.drop_last();
        let last = all.last();
        assert(last == all[all.len() - 1]);
        assert forall|k: int| 0 <= k < earlier.len() implies (#[trigger] earlier[k]).place >= 0 by {
            assert(earlier[k] == all[k]);
        }
        kept_sums_are_wanted(places, earlier, marks);
        let number = places.number_at(last.place);
        assert(last.place * places.step >= 0) by (nonlinear_arith)
            requires
                last.place >= 0,
                places.step > 0,
        ;
        let row = sum_row(places, last.place, last.found);
        assert(placed_rows(places, all) =~= placed_rows(places, earlier).push(row));
        let before = placed_rows(places, earlier).to_multiset();
        assert(row[0] == customer_value(number));
        if is_marked(marks, number) {
            let kept = CustomerSum { customer: number as u64, found: last.found };
            let kept_earlier = kept_of(places, earlier, marks);
            assert(kept_earlier.push(kept).map_values(row_of) =~= kept_earlier.map_values(
                row_of,
            ).push(kept_row(kept)));
            assert(kept_row(kept) =~= row);
            assert(before.insert(row).filter(is_wanted) =~= before.filter(is_wanted).insert(row));
        } else {
            assert(before.insert(row).filter(is_wanted) =~= before.filter(is_wanted));
        }
    }
}

/// The states and the sums of a range, as the total has them.
proof fn placed_sums_have_state_rows(places: Places, all: Seq<PlacedSum>)
    ensures
        project(placed_rows(places, all).to_multiset(), state_and_sum()) == state_rows(
            sums_only(all),
        ),
    decreases all.len(),
{
    if all.len() == 0 {
        assert(placed_rows(places, all).to_multiset() =~= Multiset::<Row>::empty());
        assert(sums_only(all) =~= Seq::empty());
    } else {
        let earlier = all.drop_last();
        let last = all.last();
        let row = sum_row(places, last.place, last.found);
        placed_sums_have_state_rows(places, earlier);
        assert(placed_rows(places, all) =~= placed_rows(places, earlier).push(row));
        project_adds_a_row(placed_rows(places, earlier).to_multiset(), state_and_sum(), row);
        assert(evaluate_each(state_and_sum(), row) =~= state_row(last.found));
        assert(sums_only(all).drop_last() =~= sums_only(earlier));
        assert(sums_only(all).last() == last.found);
    }
}

proof fn state_rows_of_both(first: Seq<StateSum>, second: Seq<StateSum>)
    ensures
        state_rows(first + second) == state_rows(first).add(state_rows(second)),
    decreases second.len(),
{
    if second.len() == 0 {
        assert(first + second =~= first);
        assert(state_rows(first).add(state_rows(second)) =~= state_rows(first));
    } else {
        state_rows_of_both(first, second.drop_last());
        assert((first + second).drop_last() =~= first + second.drop_last());
        assert((first + second).last() == second.last());
        assert(state_rows(first + second) =~= state_rows(first).add(state_rows(second)));
    }
}

/// How many ranges the customers of a worker are in.
pub const RANGE_COUNT: usize = 32;

/// How many workers there can be.
pub const MOST_WORKERS: usize = 1024;

/// The customers of range `range` of worker `worker`.
pub open spec fn places_of(worker: int, worker_count: int, range: int) -> Places {
    Places { first: worker + range * worker_count, step: worker_count * RANGE_COUNT }
}

/// The returns of one range.
pub struct Range {
    pub entries: Vec<Returned>,
    /// One more than the largest place of a customer.
    pub width: usize,
}

impl Range {
    pub open spec fn is_right(&self) -> bool {
        &&& self.entries.len() <= MOST_RETURNS
        &&& self.width <= 0x1_0000_0000
        &&& have_zeros(self.entries@)
        &&& forall|i: int|
            0 <= i < self.entries.len() ==> (#[trigger] self.entries[i]).customer < self.width
    }

    pub open spec fn rows(&self, places: Places) -> Rows {
        rows_before(places, self.entries@, self.entries.len() as int)
    }
}

/// Whether there are all ranges.
pub open spec fn are_ranges(ranges: Seq<Range>) -> bool {
    &&& ranges.len() == RANGE_COUNT
    &&& forall|r: int| 0 <= r < ranges.len() ==> (#[trigger] ranges[r]).is_right()
}

/// The rows of the first `end` ranges.
pub open spec fn rows_of_ranges(
    ranges: Seq<Range>,
    worker: int,
    worker_count: int,
    end: int,
) -> Rows
    decreases end,
{
    if end <= 0 {
        Multiset::empty()
    } else {
        rows_of_ranges(ranges, worker, worker_count, end - 1).add(
            ranges[end - 1].rows(places_of(worker, worker_count, end - 1)),
        )
    }
}

/// The number of a customer of a range says which range it is.
proof fn number_has_its_range(worker: int, worker_count: int, range: int, place: int)
    requires
        0 <= worker < worker_count,
        0 <= range < RANGE_COUNT,
        0 <= place,
    ensures
        places_of(worker, worker_count, range).number_at(place) >= 0,
        places_of(worker, worker_count, range).number_at(place) == worker + worker_count * (range
            + place * RANGE_COUNT),
        places_of(worker, worker_count, range).number_at(place) / worker_count % (
        RANGE_COUNT as int) == range,
{
    let number = places_of(worker, worker_count, range).number_at(place);
    let whole = range + place * RANGE_COUNT;
    assert(number == worker + worker_count * whole) by (nonlinear_arith)
        requires
            number == worker + range * worker_count + place * (worker_count * 32),
            whole == range + place * 32,
    ;
    assert(worker_count * whole >= 0) by (nonlinear_arith)
        requires
            worker_count > 0,
            whole >= 0,
    ;
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(
        number,
        worker_count,
        whole,
        worker,
    );
    assert(whole % 32 == range);
}

/// The range that the key of a group is in.
spec fn range_of_key(worker_count: int, key: Row) -> int {
    let number = match key[0] {
        Value::Integer(customer) => customer + 1,
        _ => 0,
    };
    number / worker_count % (RANGE_COUNT as int)
}

/// Every row of a range has a key of the range.
proof fn rows_have_keys_of_their_range(
    entries: Seq<Returned>,
    end: int,
    worker: int,
    worker_count: int,
    range: int,
    row: Row,
)
    requires
        0 <= worker < worker_count,
        0 <= range < RANGE_COUNT,
        0 <= end <= entries.len(),
        rows_before(places_of(worker, worker_count, range), entries, end).count(row) > 0,
    ensures
        range_of_key(worker_count, evaluate_group_key(customer_and_state(), row)) == range,
    decreases end,
{
    let places = places_of(worker, worker_count, range);
    let last = entries[end - 1];
    if row == super::returned_rows::row_of(places, last) {
        super::returned_rows::return_has_its_key(places, last);
        number_has_its_range(worker, worker_count, range, last.customer as int);
        assert(key_of(places, last.customer as int, last.state)[0] == customer_value(
            places.number_at(last.customer as int),
        ));
    } else {
        rows_have_keys_of_their_range(entries, end - 1, worker, worker_count, range, row);
    }
}

proof fn earlier_ranges_have_other_keys(
    ranges: Seq<Range>,
    worker: int,
    worker_count: int,
    end: int,
    row: Row,
)
    requires
        0 <= worker < worker_count,
        0 <= end <= RANGE_COUNT,
        ranges.len() == RANGE_COUNT,
        rows_of_ranges(ranges, worker, worker_count, end).count(row) > 0,
    ensures
        0 <= range_of_key(worker_count, evaluate_group_key(customer_and_state(), row)) < end,
    decreases end,
{
    let places = places_of(worker, worker_count, end - 1);
    let entries = ranges[end - 1].entries@;
    if ranges[end - 1].rows(places).count(row) > 0 {
        rows_have_keys_of_their_range(
            entries,
            entries.len() as int,
            worker,
            worker_count,
            end - 1,
            row,
        );
    } else {
        earlier_ranges_have_other_keys(ranges, worker, worker_count, end - 1, row);
    }
}

/// The sums of the returns as the plan has them.
pub open spec fn sums_of(rows: Rows) -> Rows {
    aggregate(rows, customer_and_state(), sum_of_amounts())
}

/// The sums of a range come to those of the ranges before.
proof fn one_more_range_is_summed(ranges: Seq<Range>, worker: int, worker_count: int, range: int)
    requires
        0 <= worker < worker_count,
        0 <= range < RANGE_COUNT,
        ranges.len() == RANGE_COUNT,
    ensures
        sums_of(rows_of_ranges(ranges, worker, worker_count, range + 1)) == sums_of(
            rows_of_ranges(ranges, worker, worker_count, range),
        ).add(sums_of(ranges[range].rows(places_of(worker, worker_count, range)))),
{
    let earlier = rows_of_ranges(ranges, worker, worker_count, range);
    let own = ranges[range].rows(places_of(worker, worker_count, range));
    let entries = ranges[range].entries@;
    assert(share_no_group(earlier, own, customer_and_state())) by {
        assert forall|a: Row, b: Row| #[trigger]
            earlier.count(a) > 0 && #[trigger] own.count(b) > 0 implies evaluate_group_key(
            customer_and_state(),
            a,
        ) != evaluate_group_key(customer_and_state(), b) by {
            earlier_ranges_have_other_keys(ranges, worker, worker_count, range, a);
            rows_have_keys_of_their_range(
                entries,
                entries.len() as int,
                worker,
                worker_count,
                range,
                b,
            );
        }
    }
    separate_groups_add_up(earlier, own, customer_and_state(), sum_of_amounts());
}

/// What a worker has of its returns.
pub struct WorkerSums {
    pub totals: Vec<StateTotal>,
    pub kept: Vec<CustomerSum>,
}

/// Whether these are the sums of the returns with these rows.
pub open spec fn are_sums_of(sums: WorkerSums, rows: Rows, marks: Seq<bool>) -> bool {
    &&& sums.totals.len() == STATE_COUNT
    &&& forall|s: int| 0 <= s < STATE_COUNT ==> (#[trigger] sums.totals[s]).value_count <= i64::MAX
    &&& total_rows(sums.totals@, STATE_COUNT as int).to_multiset() == aggregate(
        project(sums_of(rows), state_and_sum()),
        only_first(),
        sum_and_count(),
    )
    &&& kept_rows(sums.kept@) == sums_of(rows).filter(is_wanted_sum(marks))
}

/// Adds up the returns of all ranges.
pub fn sum_ranges(ranges: &Vec<Range>, worker: usize, worker_count: usize, marks: &Vec<bool>) -> (result:
    Result<WorkerSums, UnaryError>)
    requires
        are_ranges(ranges@),
        worker < worker_count <= MOST_WORKERS,
        marks.len() > 0 ==> !marks[0],
    ensures
        result matches Ok(sums) ==> are_sums_of(
            sums,
            rows_of_ranges(
                ranges@,
                worker as int,
                worker_count as int,
                RANGE_COUNT as int,
            ),
            marks@,
        ),
{
    let mut totals = create_totals();
    let mut kept: Vec<CustomerSum> = Vec::new();
    let mut workspace = Workspace { last: Vec::new(), links: Vec::new(), sums: Vec::new() };
    let ghost mut all = Seq::<StateSum>::empty();
    let ghost is_wanted = is_wanted_sum(marks@);
    proof {
        let nothing = Multiset::<Row>::empty();
        assert(sums_of(nothing) =~= nothing) by {
            sql_semantics::facts::group_bags::no_rows_have_no_groups(
                customer_and_state(),
                sum_of_amounts(),
            );
            assert(sql_semantics::pipeline::operator::all_rows(
                Seq::<arrow_array::RecordBatch>::empty(),
            ) =~= Seq::<Row>::empty());
        }
        assert(kept@.map_values(|one: CustomerSum| kept_row(one)) =~= Seq::<Row>::empty());
        assert(nothing.filter(is_wanted) =~= nothing);
        assert(kept_rows(kept@) =~= nothing);
    }
    for range in 0..RANGE_COUNT
        invariant
            are_ranges(ranges@),
            worker < worker_count <= MOST_WORKERS,
            marks.len() > 0 ==> !marks[0],
            is_wanted == is_wanted_sum(marks@),
            are_totals_of(totals@, all),
            project(
                sums_of(rows_of_ranges(ranges@, worker as int, worker_count as int, range as int)),
                state_and_sum(),
            ) == state_rows(all),
            kept_rows(kept@) == sums_of(
                rows_of_ranges(ranges@, worker as int, worker_count as int, range as int),
            ).filter(is_wanted),
    {
        let ghost kept_before = kept@;
        let ghost all_before = all;
        assert(ranges@[range as int].is_right());
        assert(range * worker_count <= 31 * 1024) by (nonlinear_arith)
            requires
                range <= 31,
                worker_count <= 1024,
        ;
        assert(worker + range * worker_count < worker_count * 32) by (nonlinear_arith)
            requires
                worker < worker_count,
                range <= 31,
        ;
        let first = worker + range * worker_count;
        let step = worker_count * RANGE_COUNT;
        let ghost places = places_of(worker as int, worker_count as int, range as int);
        let found = sum_range(
            &ranges[range].entries,
            ranges[range].width,
            first,
            step,
            marks,
            &mut totals,
            &mut kept,
            &mut workspace,
            Ghost(all),
        )?;
        proof {
            let own = ranges@[range as int];
            let own_sums = sums_of(own.rows(places));
            let earlier = sums_of(
                rows_of_ranges(ranges@, worker as int, worker_count as int, range as int),
            );
            assert(places == (Places { first: first as int, step: step as int }));
            all_sums_are_the_groups(places, own.entries@, own.width as int, found@);
            one_more_range_is_summed(ranges@, worker as int, worker_count as int, range as int);
            placed_sums_have_state_rows(places, found@);
            state_rows_of_both(all_before, sums_only(found@));
            project_both(earlier, own_sums, state_and_sum());
            kept_sums_are_wanted(places, found@, marks@);
            kept_rows_of_both(kept_before, kept_of(places, found@, marks@));
            assert(earlier.add(own_sums).filter(is_wanted) =~= earlier.filter(is_wanted).add(
                own_sums.filter(is_wanted),
            ));
            all = all_before + sums_only(found@);
        }
    }
    proof {
        totals_are_the_groups(totals@, all);
        assert forall|s: int| 0 <= s < STATE_COUNT implies (#[trigger] totals[s]).value_count
            <= i64::MAX by {
            assert(is_total_of(totals@[s], all, s));
        }
    }
    Ok(WorkerSums { totals, kept })
}

} // verus!
