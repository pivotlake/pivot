//! How many sales each group has, and how many of them are in each case. A group has the sales
//! with the same three names.

use super::delay_cases::{DelayCases, a_sum_of_cases_is_an_integer, is_true};
use super::delay_rows::{
    Query, a_delay_is_one_row, are_sale_rows, delay_of, delay_row, make_delay_row,
};
use super::keyed_rows::{
    a_made_row_has_a_source, a_passing_row_is_counted, count_passing, made_rows_pass_as_often,
    no_rows_are_counted, one_more_row_is_counted, rows_of_both_are_counted, same_rows_pass,
};
use sql_semantics::facts::group_bags::{
    a_row_for_each_key_is_the_aggregate, aggregate_each, are_group_keys,
};
use sql_semantics::sql::aggregate::{
    aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::operator::for_each_row;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::arithmetic::div_mod::{
    lemma_div_pos_is_pos, lemma_fundamental_div_mod, lemma_fundamental_div_mod_converse,
    lemma_mod_pos_bound,
};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many counts a group has: one of its sales, and one of those in each case.
pub const PARTS: usize = 6;

/// The names that the groups have in each of their three columns. A group has one of each.
pub ghost struct GroupNames {
    pub warehouses: Seq<Value>,
    pub ship_modes: Seq<Value>,
    pub call_centers: Seq<Value>,
}

/// One name of each column, by their numbers.
pub ghost struct Group {
    pub warehouse: int,
    pub ship_mode: int,
    pub call_center: int,
}

pub open spec fn are_distinct(names: Seq<Value>) -> bool {
    forall|i: int, j: int| 0 <= i < j < names.len() ==> names[i] != names[j]
}

impl GroupNames {
    pub open spec fn are_distinct(self) -> bool {
        &&& are_distinct(self.warehouses)
        &&& are_distinct(self.ship_modes)
        &&& are_distinct(self.call_centers)
    }

    pub open spec fn has(self, group: Group) -> bool {
        &&& 0 <= group.warehouse < self.warehouses.len()
        &&& 0 <= group.ship_mode < self.ship_modes.len()
        &&& 0 <= group.call_center < self.call_centers.len()
    }

    pub open spec fn group_count(self) -> int {
        (self.warehouses.len() * self.ship_modes.len() * self.call_centers.len()) as int
    }

    /// The place of a group among all groups.
    pub open spec fn slot_of(self, group: Group) -> int {
        (group.warehouse * self.ship_modes.len() + group.ship_mode) * self.call_centers.len()
            + group.call_center
    }

    /// Where the counts have a part of a group.
    pub open spec fn place_of(self, group: Group, part: int) -> int {
        self.slot_of(group) * PARTS + part
    }

    pub open spec fn key_of(self, group: Group) -> Row {
        seq![
            self.warehouses[group.warehouse],
            self.ship_modes[group.ship_mode],
            self.call_centers[group.call_center],
        ]
    }

    /// Whether every sale that the query joins is in one of the groups.
    pub open spec fn cover(self, query: Query) -> bool {
        forall|sale: Row|
            (#[trigger] delay_row(query, sale)) matches Some(row) ==> exists|group: Group|
                #![trigger self.has(group)]
                self.has(group) && self.is_key(group, row)
    }

    pub open spec fn is_key(self, group: Group, row: Row) -> bool {
        &&& row[0] == self.warehouses[group.warehouse]
        &&& row[1] == self.ship_modes[group.ship_mode]
        &&& row[2] == self.call_centers[group.call_center]
    }

    pub proof fn slots_are_in_range(self, group: Group)
        requires
            self.has(group),
        ensures
            0 <= self.slot_of(group) < self.group_count(),
    {
        let (w, s, c) = (group.warehouse, group.ship_mode, group.call_center);
        let (warehouses, ship_modes, call_centers) = (
            self.warehouses.len() as int,
            self.ship_modes.len() as int,
            self.call_centers.len() as int,
        );
        assert(0 <= w * ship_modes + s <= warehouses * ship_modes - 1) by (nonlinear_arith)
            requires
                0 <= w < warehouses,
                0 <= s < ship_modes,
        ;
        let pair = w * ship_modes + s;
        let pairs = warehouses * ship_modes;
        assert(0 <= pair * call_centers + c <= pairs * call_centers - 1) by (nonlinear_arith)
            requires
                0 <= pair <= pairs - 1,
                0 <= c < call_centers,
        ;
    }

    pub proof fn groups_have_their_own_slots(self, first: Group, second: Group)
        requires
            self.has(first),
            self.has(second),
            self.slot_of(first) == self.slot_of(second),
        ensures
            first == second,
    {
        let (ship_modes, call_centers) = (self.ship_modes.len() as int, self.call_centers.len() as int);
        let first_pair = first.warehouse * ship_modes + first.ship_mode;
        let second_pair = second.warehouse * ship_modes + second.ship_mode;
        let slot = self.slot_of(first);
        lemma_fundamental_div_mod_converse(slot, call_centers, first_pair, first.call_center);
        lemma_fundamental_div_mod_converse(slot, call_centers, second_pair, second.call_center);
        lemma_fundamental_div_mod_converse(
            first_pair,
            ship_modes,
            first.warehouse,
            first.ship_mode,
        );
        lemma_fundamental_div_mod_converse(
            first_pair,
            ship_modes,
            second.warehouse,
            second.ship_mode,
        );
    }

    /// The group that has a place among all groups.
    pub open spec fn group_at(self, slot: int) -> Group {
        let pair = slot / (self.call_centers.len() as int);
        Group {
            warehouse: pair / (self.ship_modes.len() as int),
            ship_mode: pair % (self.ship_modes.len() as int),
            call_center: slot % (self.call_centers.len() as int),
        }
    }

    pub proof fn every_slot_has_a_group(self, slot: int)
        requires
            0 <= slot < self.group_count(),
        ensures
            self.has(self.group_at(slot)),
            self.slot_of(self.group_at(slot)) == slot,
            self.ship_modes.len() > 0,
            self.call_centers.len() > 0,
    {
        let (warehouses, ship_modes, call_centers) = (
            self.warehouses.len() as int,
            self.ship_modes.len() as int,
            self.call_centers.len() as int,
        );
        assert(ship_modes > 0 && call_centers > 0) by (nonlinear_arith)
            requires
                0 < warehouses * ship_modes * call_centers,
                0 <= warehouses,
                0 <= ship_modes,
                0 <= call_centers,
        ;
        let pair = slot / call_centers;
        lemma_fundamental_div_mod(slot, call_centers);
        lemma_mod_pos_bound(slot, call_centers);
        lemma_div_pos_is_pos(slot, call_centers);
        assert(pair < warehouses * ship_modes) by (nonlinear_arith)
            requires
                call_centers * pair <= slot,
                slot < warehouses * ship_modes * call_centers,
                0 < call_centers,
        ;
        lemma_fundamental_div_mod(pair, ship_modes);
        lemma_mod_pos_bound(pair, ship_modes);
        lemma_div_pos_is_pos(pair, ship_modes);
        let warehouse = pair / ship_modes;
        assert(warehouse < warehouses) by (nonlinear_arith)
            requires
                ship_modes * warehouse <= pair,
                pair < warehouses * ship_modes,
                0 < ship_modes,
        ;
        assert(ship_modes * warehouse == warehouse * ship_modes) by (nonlinear_arith);
        assert(call_centers * pair == pair * call_centers) by (nonlinear_arith);
    }

    /// Groups with the same names are the same group.
    pub proof fn groups_have_their_own_keys(self, first: Group, second: Group)
        requires
            self.are_distinct(),
            self.has(first),
            self.has(second),
            self.key_of(first) == self.key_of(second),
        ensures
            first == second,
    {
        let (first_key, second_key) = (self.key_of(first), self.key_of(second));
        assert(first_key[0] == second_key[0] && first_key[1] == second_key[1] && first_key[2]
            == second_key[2]);
        if first.warehouse != second.warehouse {
            if first.warehouse < second.warehouse {
                assert(self.warehouses[first.warehouse] != self.warehouses[second.warehouse]);
            } else {
                assert(self.warehouses[second.warehouse] != self.warehouses[first.warehouse]);
            }
        }
        if first.ship_mode != second.ship_mode {
            if first.ship_mode < second.ship_mode {
                assert(self.ship_modes[first.ship_mode] != self.ship_modes[second.ship_mode]);
            } else {
                assert(self.ship_modes[second.ship_mode] != self.ship_modes[first.ship_mode]);
            }
        }
        if first.call_center != second.call_center {
            if first.call_center < second.call_center {
                assert(self.call_centers[first.call_center]
                    != self.call_centers[second.call_center]);
            } else {
                assert(self.call_centers[second.call_center]
                    != self.call_centers[first.call_center]);
            }
        }
    }
}

/// Whether a row that the query groups has the names of `key`, and is in a case if `part` is the
/// number of one, counted from 1.
pub open spec fn is_part(cases: DelayCases, key: Row, part: int) -> spec_fn(Row) -> bool {
    |row: Row|
        row[0] == key[0] && row[1] == key[1] && row[2] == key[2] && (part == 0 || cases.passes(
            part - 1,
            row[3],
        ))
}

/// Whether a sale is joined, and its row is such a part.
pub open spec fn is_counted(query: Query, cases: DelayCases, key: Row, part: int) -> spec_fn(
    Row,
) -> bool {
    |sale: Row|
        match delay_row(query, sale) {
            Some(row) => is_part(cases, key, part)(row),
            None => false,
        }
}

/// Whether `counts` has each part of each group of `sales`.
pub open spec fn are_counts_of(
    counts: Seq<u64>,
    names: GroupNames,
    query: Query,
    cases: DelayCases,
    sales: Rows,
) -> bool {
    &&& counts.len() == names.group_count() * PARTS
    &&& forall|group: Group, part: int|
        names.has(group) && 0 <= part < PARTS ==> counts[#[trigger] names.place_of(group, part)]
            == count_passing(sales, is_counted(query, cases, names.key_of(group), part))
}

pub proof fn no_sales_have_no_counts(
    counts: Seq<u64>,
    names: GroupNames,
    query: Query,
    cases: DelayCases,
)
    requires
        counts.len() == names.group_count() * PARTS,
        forall|i: int| 0 <= i < counts.len() ==> counts[i] == 0,
    ensures
        are_counts_of(counts, names, query, cases, Multiset::empty()),
{
    assert forall|group: Group, part: int| names.has(group) && 0 <= part < PARTS implies counts[
    #[trigger] names.place_of(group, part)] == count_passing(
        Multiset::empty(),
        is_counted(query, cases, names.key_of(group), part),
    ) by {
        names.slots_are_in_range(group);
        no_rows_are_counted(is_counted(query, cases, names.key_of(group), part));
    }
}

/// Whether `after` has one more than `before` in the parts of `group` that a sale is in, which is
/// in the cases that `in_cases` says.
pub open spec fn has_one_more(
    before: Seq<u64>,
    after: Seq<u64>,
    names: GroupNames,
    group: Group,
    in_cases: Seq<bool>,
) -> bool {
    let first = names.place_of(group, 0);
    &&& after.len() == before.len()
    &&& forall|i: int|
        0 <= i < before.len() ==> #[trigger] after[i] == before[i] + if i == first || (first < i
            < first + PARTS && in_cases[i - first - 1]) {
            1int
        } else {
            0int
        }
}

/// The counts with one more sale, which is in `group` if the query joins it.
pub proof fn one_more_sale_is_counted(
    before: Seq<u64>,
    after: Seq<u64>,
    names: GroupNames,
    query: Query,
    cases: DelayCases,
    sales: Rows,
    sale: Row,
    group: Option<Group>,
    in_cases: Seq<bool>,
)
    requires
        are_counts_of(before, names, query, cases, sales),
        names.are_distinct(),
        match group {
            Some(group) => {
                &&& names.has(group)
                &&& delay_row(query, sale) matches Some(row) && names.is_key(group, row) && forall|
                    case: int,
                |
                    0 <= case < 5 ==> #[trigger] in_cases[case] == cases.passes(case, row[3])
                &&& in_cases.len() == 5
                &&& has_one_more(before, after, names, group, in_cases)
            },
            None => delay_row(query, sale) is None && after == before,
        },
    ensures
        are_counts_of(after, names, query, cases, sales.insert(sale)),
{
    assert forall|other: Group, part: int| names.has(other) && 0 <= part < PARTS implies after[
    #[trigger] names.place_of(other, part)] == count_passing(
        sales.insert(sale),
        is_counted(query, cases, names.key_of(other), part),
    ) by {
        let key = names.key_of(other);
        names.slots_are_in_range(other);
        one_more_row_is_counted(sales, sale, is_counted(query, cases, key, part));
        if let Some(group) = group {
            let row = delay_row(query, sale)->Some_0;
            names.slots_are_in_range(group);
            if other == group {
                assert(is_counted(query, cases, key, part)(sale) == (part == 0 || in_cases[part
                    - 1]));
            } else {
                if names.slot_of(other) == names.slot_of(group) {
                    names.groups_have_their_own_slots(other, group);
                }
                if is_counted(query, cases, key, part)(sale) {
                    assert(names.key_of(group) =~= key);
                    names.groups_have_their_own_keys(other, group);
                }
            }
        }
    }
}

/// The counts of the sales of two lists add up.
pub proof fn counts_of_both(
    first: Seq<u64>,
    second: Seq<u64>,
    both: Seq<u64>,
    names: GroupNames,
    query: Query,
    cases: DelayCases,
    first_sales: Rows,
    second_sales: Rows,
)
    requires
        are_counts_of(first, names, query, cases, first_sales),
        are_counts_of(second, names, query, cases, second_sales),
        both.len() == first.len(),
        forall|i: int| 0 <= i < both.len() ==> #[trigger] both[i] == first[i] + second[i],
    ensures
        are_counts_of(both, names, query, cases, first_sales.add(second_sales)),
{
    assert forall|group: Group, part: int| names.has(group) && 0 <= part < PARTS implies both[
    #[trigger] names.place_of(group, part)] == count_passing(
        first_sales.add(second_sales),
        is_counted(query, cases, names.key_of(group), part),
    ) by {
        names.slots_are_in_range(group);
        rows_of_both_are_counted(
            first_sales,
            second_sales,
            is_counted(query, cases, names.key_of(group), part),
        );
    }
}

/// The columns that the query groups by.
pub open spec fn group_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

/// What a sum of the query is for a group with `group_size` rows, of which `passing` are in its case.
pub open spec fn sum_of(cases: DelayCases, case: int, group_size: int, passing: int) -> int {
    passing * cases.results[case] + (group_size - passing) * cases.otherwise[case]
}

/// The row that the query returns for a group.
pub open spec fn group_row(names: GroupNames, cases: DelayCases, counts: Seq<u64>, group: Group) -> Row {
    names.key_of(group) + Seq::new(
        5,
        |case: int|
            Value::Integer(
                sum_of(
                    cases,
                    case,
                    counts[names.place_of(group, 0)] as int,
                    counts[names.place_of(group, case + 1)] as int,
                ),
            ),
    )
}

/// The groups among the first `slots` that have sales, in the order of their places.
pub open spec fn groups_with_sales(names: GroupNames, counts: Seq<u64>, slots: int) -> Seq<Group>
    decreases slots,
{
    if slots <= 0 {
        Seq::empty()
    } else {
        let earlier = groups_with_sales(names, counts, slots - 1);
        if counts[(slots - 1) * PARTS] > 0 {
            earlier.push(names.group_at(slots - 1))
        } else {
            earlier
        }
    }
}

/// These are the groups with sales that have one of the first places, each once.
pub proof fn groups_with_sales_are_all(names: GroupNames, counts: Seq<u64>, slots: int)
    requires
        0 <= slots <= names.group_count(),
    ensures
        ({
            let groups = groups_with_sales(names, counts, slots);
            &&& groups.len() <= slots
            &&& groups.no_duplicates()
            &&& forall|i: int|
                0 <= i < groups.len() ==> {
                    let group = #[trigger] groups[i];
                    &&& names.has(group)
                    &&& names.slot_of(group) < slots
                    &&& counts[names.place_of(group, 0)] > 0
                }
            &&& forall|group: Group|
                names.has(group) && names.slot_of(group) < slots && counts[#[trigger] names.place_of(
                    group,
                    0,
                )] > 0 ==> groups.contains(group)
        }),
    decreases slots,
{
    if slots > 0 {
        let earlier = groups_with_sales(names, counts, slots - 1);
        let groups = groups_with_sales(names, counts, slots);
        let last = names.group_at(slots - 1);
        groups_with_sales_are_all(names, counts, slots - 1);
        names.every_slot_has_a_group(slots - 1);
        assert forall|group: Group|
            names.has(group) && names.slot_of(group) < slots && counts[#[trigger] names.place_of(
                group,
                0,
            )] > 0 implies groups.contains(group) by {
            if names.slot_of(group) < slots - 1 {
                let i = earlier.index_of(group);
                assert(groups[i] == group);
            } else {
                names.slots_are_in_range(group);
                names.groups_have_their_own_slots(group, last);
                assert(groups[earlier.len() as int] == group);
            }
        }
    }
}

/// The rows that the query groups have three names and the days.
proof fn grouped_rows_have_days(query: Query, sales: Rows, row: Row)
    requires
        are_sale_rows(sales),
        for_each_row(sales, delay_of(query)).count(row) > 0,
    ensures
        row.len() == 4,
        row[3] is Integer || row[3] == Value::Null,
        evaluate_group_key(group_columns(), row) == seq![row[0], row[1], row[2]],
        exists|sale: Row| #[trigger] sales.count(sale) > 0 && delay_row(query, sale) == Some(row),
{
    a_delay_is_one_row(query);
    a_made_row_has_a_source(sales, delay_of(query), make_delay_row(query), row);
    let sale = choose|sale: Row| #[trigger]
        sales.count(sale) > 0 && make_delay_row(query)(sale) == Some(row);
    assert(sales.count(sale) > 0 && delay_row(query, sale) == Some(row));
    reveal_with_fuel(evaluate, 2);
    assert(evaluate_group_key(group_columns(), row) =~= seq![row[0], row[1], row[2]]);
}

/// The sizes of a group of the query and of its cases are the counts of its sales.
proof fn group_sizes_are_counts(
    query: Query,
    cases: DelayCases,
    sales: Rows,
    key: Row,
    part: int,
)
    requires
        are_sale_rows(sales),
        key.len() == 3,
        0 <= part < PARTS,
    ensures
        ({
            let group = select_group(for_each_row(sales, delay_of(query)), group_columns(), key);
            count_passing(sales, is_counted(query, cases, key, part)) == if part == 0 {
                group.len()
            } else {
                count_passing(group, is_true(cases.condition(part - 1)))
            }
        }),
{
    let input = for_each_row(sales, delay_of(query));
    let has_key = |row: Row| evaluate_group_key(group_columns(), row) == key;
    let group = select_group(input, group_columns(), key);
    a_delay_is_one_row(query);
    made_rows_pass_as_often(
        sales,
        delay_of(query),
        make_delay_row(query),
        is_counted(query, cases, key, part),
        is_part(cases, key, part),
    );
    assert forall|row: Row| #[trigger] input.count(row) > 0 implies has_key(row) == is_part(
        cases,
        key,
        0,
    )(row) by {
        grouped_rows_have_days(query, sales, row);
        if is_part(cases, key, 0)(row) {
            assert(seq![row[0], row[1], row[2]] =~= key);
        }
    }
    same_rows_pass(input, has_key, is_part(cases, key, 0));
    if part > 0 {
        let in_case = is_true(cases.condition(part - 1));
        assert forall|row: Row| #[trigger] input.count(row) > 0 implies is_part(cases, key, part)(
            row,
        ) == (is_part(cases, key, 0)(row) && in_case(row)) by {
            grouped_rows_have_days(query, sales, row);
            cases.conditions_compare_the_days(part - 1, row);
        }
        same_rows_pass(
            input,
            is_part(cases, key, part),
            |row: Row| is_part(cases, key, 0)(row) && in_case(row),
        );
        assert(group.filter(in_case) =~= input.filter(
            |row: Row| is_part(cases, key, 0)(row) && in_case(row),
        ));
    }
}

/// One row for each group that has sales is what the query returns before it sorts.
pub proof fn rows_of_groups_are_the_aggregate(
    names: GroupNames,
    query: Query,
    cases: DelayCases,
    counts: Seq<u64>,
    sales: Rows,
    groups: Seq<Group>,
)
    requires
        names.are_distinct(),
        names.cover(query),
        are_counts_of(counts, names, query, cases, sales),
        are_sale_rows(sales),
        groups.no_duplicates(),
        forall|i: int|
            0 <= i < groups.len() ==> names.has(#[trigger] groups[i]) && counts[names.place_of(
                groups[i],
                0,
            )] > 0,
        forall|group: Group|
            names.has(group) && counts[#[trigger] names.place_of(group, 0)] > 0 ==> groups.contains(
                group,
            ),
    ensures
        groups.map_values(|group: Group| group_row(names, cases, counts, group)).to_multiset()
            == aggregate(for_each_row(sales, delay_of(query)), group_columns(), cases.sums()),
{
    let input = for_each_row(sales, delay_of(query));
    let keys = groups.map_values(|group: Group| names.key_of(group));
    let rows = groups.map_values(|group: Group| group_row(names, cases, counts, group));
    assert forall|i: int, j: int| 0 <= i < keys.len() && 0 <= j < keys.len() && i != j implies keys[i]
        != keys[j] by {
        if keys[i] == keys[j] {
            names.groups_have_their_own_keys(groups[i], groups[j]);
        }
    }
    assert forall|row: Row| #[trigger] input.count(row) > 0 implies keys.contains(
        evaluate_group_key(group_columns(), row),
    ) by {
        grouped_rows_have_days(query, sales, row);
        let sale = choose|sale: Row| #[trigger]
            sales.count(sale) > 0 && delay_row(query, sale) == Some(row);
        let group = choose|group: Group| #![trigger names.has(group)]
            names.has(group) && names.is_key(group, row);
        let key = names.key_of(group);
        assert(key =~= seq![row[0], row[1], row[2]]);
        a_passing_row_is_counted(sales, is_counted(query, cases, key, 0), sale);
        assert(counts[names.place_of(group, 0)] > 0);
        let i = groups.index_of(group);
        assert(keys[i] == key);
    }
    assert forall|i: int| 0 <= i < keys.len() implies select_group(
        input,
        group_columns(),
        #[trigger] keys[i],
    ).len() > 0 && rows[i] == keys[i] + evaluate_aggregates(
        cases.sums(),
        select_group(input, group_columns(), keys[i]),
    ) by {
        let group = select_group(input, group_columns(), keys[i]);
        group_sizes_are_counts(query, cases, sales, keys[i], 0);
        assert(group.len() == counts[names.place_of(groups[i], 0)]);
        let sums = evaluate_aggregates(cases.sums(), group);
        assert forall|case: int| 0 <= case < 5 implies #[trigger] sums[case] == Value::Integer(
            sum_of(
                cases,
                case,
                counts[names.place_of(groups[i], 0)] as int,
                counts[names.place_of(groups[i], case + 1)] as int,
            ),
        ) by {
            group_sizes_are_counts(query, cases, sales, keys[i], case + 1);
            a_sum_of_cases_is_an_integer(
                group,
                cases.condition(case),
                cases.results[case] as int,
                cases.otherwise[case] as int,
            );
        }
        assert(rows[i] =~= keys[i] + sums);
    }
    assert(are_group_keys(keys, input, group_columns()));
    a_row_for_each_key_is_the_aggregate(keys, input, group_columns(), cases.sums());
    assert(rows =~= aggregate_each(keys, input, group_columns(), cases.sums()));
}

} // verus!
