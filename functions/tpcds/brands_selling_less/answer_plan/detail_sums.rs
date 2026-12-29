//! The details that differ, and for each year and four ids the sum of their quantities and the
//! sum of their amounts. A detail that is added again changes nothing. The details of a slot,
//! which are those of the groups of its two years, have to be added together: the search for a
//! detail only looks at those of the slot that is being added.

use super::entries::{amount_or_null, number_or_null};
use super::hashes::{mix, mix_spec};
use dispatch::UnaryError;
use sql_semantics::examples::hash_index::{HashIndex, is_last_with_hash};
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::{has_values, sum};
use sql_semantics::sql::expression::{Expression, evaluate};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// A detail of a sale: what is left of its quantity and of its amount after a return.
#[derive(Clone, Copy)]
pub struct Detail {
    /// The amount in hundredths, or 0 if it is NULL.
    pub amount: i64,
    /// Which year and ids the detail has: a number that stands for them.
    pub group: u32,
    /// The quantity, or 0 if it is NULL.
    pub count: i32,
    pub has_count: bool,
    pub has_amount: bool,
}

impl Detail {
    /// Whether a quantity or an amount that is NULL is held as 0, so that two details with the
    /// same values are the same.
    pub open spec fn is_canonical(self) -> bool {
        &&& !self.has_count ==> self.count == 0
        &&& !self.has_amount ==> self.amount == 0
    }

    pub open spec fn count_value(self) -> Value {
        number_or_null(self.has_count, self.count as int)
    }

    pub open spec fn amount_value(self) -> Value {
        amount_or_null(self.has_amount, self.amount as int)
    }

    #[inline(always)]
    fn is_same(&self, other: &Detail) -> (same: bool)
        ensures
            same == (*self == *other),
    {
        self.amount == other.amount && self.group == other.group && self.count == other.count
            && self.has_count == other.has_count && self.has_amount == other.has_amount
    }
}

/// The marks of a detail as one number.
spec fn marks_of(detail: Detail) -> u64 {
    if detail.has_count {
        if detail.has_amount {
            3
        } else {
            1
        }
    } else {
        if detail.has_amount {
            2
        } else {
            0
        }
    }
}

spec fn hash_of_detail(detail: Detail) -> u64 {
    mix_spec(
        mix_spec(mix_spec(detail.group as u64, detail.count as u64), detail.amount as u64),
        marks_of(detail),
    )
}

#[inline(always)]
fn hash_detail(detail: &Detail) -> (hash: u64)
    ensures
        hash == hash_of_detail(*detail),
{
    let marks: u64 = if detail.has_count {
        if detail.has_amount {
            3
        } else {
            1
        }
    } else {
        if detail.has_amount {
            2
        } else {
            0
        }
    };
    mix(mix(mix(detail.group as u64, detail.count as u64), detail.amount as u64), marks)
}

/// The sums of the details of a year and four ids.
#[derive(Clone, Copy)]
pub struct GroupSum {
    pub count: i64,
    /// In hundredths.
    pub amount: i64,
    /// Whether a detail has a quantity.
    pub has_count: bool,
    /// Whether a detail has an amount.
    pub has_amount: bool,
    pub has_details: bool,
}

/// Whether these are the sums over `rows`, which have the quantity in column 5 and the amount
/// in column 6.
pub open spec fn is_sum_of(group_sum: GroupSum, rows: Rows) -> bool {
    &&& group_sum.has_details == (rows.len() > 0)
    &&& group_sum.count == sum(Expression::Column(5), rows)
    &&& group_sum.has_count == has_values(Expression::Column(5), rows)
    &&& group_sum.amount == sum(Expression::Column(6), rows)
    &&& group_sum.has_amount == has_values(Expression::Column(6), rows)
}

/// The sums with one more detail.
pub open spec fn sum_with(group_sum: GroupSum, detail: Detail) -> (int, int, GroupSum) {
    let count = group_sum.count + detail.count;
    let amount = group_sum.amount + detail.amount;
    (
        count,
        amount,
        GroupSum {
            count: count as i64,
            amount: amount as i64,
            has_count: group_sum.has_count || detail.has_count,
            has_amount: group_sum.has_amount || detail.has_amount,
            has_details: true,
        },
    )
}

/// Whether a column has a value on one more row.
proof fn one_more_row_can_have_a_value(argument: Expression, rows: Rows, row: Row)
    ensures
        has_values(argument, rows.insert(row)) == (has_values(argument, rows) || evaluate(
            argument,
            row,
        ) != Value::Null),
{
    let more = rows.insert(row);
    if has_values(argument, rows) {
        let other = choose|other: Row| #[trigger]
            rows.count(other) > 0 && evaluate(argument, other) != Value::Null;
        assert(more.count(other) > 0);
    }
    if evaluate(argument, row) != Value::Null {
        assert(more.count(row) > 0);
    }
    if has_values(argument, more) {
        let other = choose|other: Row| #[trigger]
            more.count(other) > 0 && evaluate(argument, other) != Value::Null;
        if other != row {
            assert(rows.count(other) > 0);
        }
    }
}

/// The sums of a group with the row of one more detail.
proof fn sum_gets_a_row(group_sum: GroupSum, rows: Rows, detail: Detail, row: Row)
    requires
        is_sum_of(group_sum, rows),
        detail.is_canonical(),
        row.len() == 7,
        row[5] == detail.count_value(),
        row[6] == detail.amount_value(),
        i64::MIN <= sum_with(group_sum, detail).0 <= i64::MAX,
        i64::MIN <= sum_with(group_sum, detail).1 <= i64::MAX,
    ensures
        is_sum_of(sum_with(group_sum, detail).2, rows.insert(row)),
{
    sum_adds_a_row(Expression::Column(5), rows, row);
    sum_adds_a_row(Expression::Column(6), rows, row);
    one_more_row_can_have_a_value(Expression::Column(5), rows, row);
    one_more_row_can_have_a_value(Expression::Column(6), rows, row);
    assert(rows.insert(row).len() > 0);
}

/// Whether the row of a detail of `group` that is held is `row`.
pub open spec fn is_row_of_held(
    details: Seq<Detail>,
    row_of: spec_fn(Detail) -> Row,
    group: int,
    row: Row,
) -> bool {
    exists|i: int|
        0 <= i < details.len() && (#[trigger] details[i]).group == group && row_of(details[i]) == row
}

/// Whether each group has the rows of its details, each once.
spec fn have_rows_of_details(
    rows: Seq<Rows>,
    details: Seq<Detail>,
    row_of: spec_fn(Detail) -> Row,
) -> bool {
    forall|group: int, row: Row|
        0 <= group < rows.len() ==> #[trigger] rows[group].count(row) == if is_row_of_held(
            details,
            row_of,
            group,
            row,
        ) {
            1nat
        } else {
            0
        }
}

/// Whether the rows of the details have their quantity and their amount, and the rows of two
/// details that differ are not the same.
pub open spec fn is_row_function(row_of: spec_fn(Detail) -> Row, group_count: int) -> bool {
    &&& forall|detail: Detail|
        detail.is_canonical() ==> {
            &&& (#[trigger] row_of(detail)).len() == 7
            &&& row_of(detail)[5] == detail.count_value()
            &&& row_of(detail)[6] == detail.amount_value()
        }
    &&& forall|detail: Detail, other: Detail|
        detail.group < group_count && other.group < group_count && #[trigger] row_of(detail)
            == #[trigger] row_of(other) ==> detail.group == other.group
}

/// Two details with the same row are the same.
proof fn details_with_one_row_are_the_same(
    row_of: spec_fn(Detail) -> Row,
    group_count: int,
    detail: Detail,
    other: Detail,
)
    requires
        is_row_function(row_of, group_count),
        detail.is_canonical(),
        other.is_canonical(),
        detail.group < group_count,
        other.group < group_count,
        row_of(detail) == row_of(other),
    ensures
        detail == other,
{
    assert(row_of(detail)[5] == detail.count_value());
    assert(row_of(other)[5] == other.count_value());
    assert(row_of(detail)[6] == detail.amount_value());
    assert(row_of(other)[6] == other.amount_value());
}

/// Whether each detail is held as it has to be, and is of one of the groups.
spec fn are_held_details(details: Seq<Detail>, group_count: int) -> bool {
    forall|i: int|
        0 <= i < details.len() ==> (#[trigger] details[i]).is_canonical() && details[i].group
            < group_count
}

/// Whether the index has the hash of each detail.
spec fn are_hashes_of_details(hashes: Seq<u64>, details: Seq<Detail>) -> bool {
    &&& hashes.len() == details.len()
    &&& forall|i: int| 0 <= i < details.len() ==> #[trigger] hashes[i] == hash_of_detail(details[i])
}

/// Whether no detail from `start` on is this one.
spec fn holds_none_from(details: Seq<Detail>, start: int, detail: Detail) -> bool {
    forall|i: int| start <= i < details.len() ==> #[trigger] details[i] != detail
}

/// Whether a detail is held.
fn find_detail(index: &HashIndex, details: &Vec<Detail>, detail: &Detail) -> (is_held: bool)
    requires
        index.is_consistent(),
        are_hashes_of_details(index.hashes(), details@),
    ensures
        is_held == details@.contains(*detail),
{
    let hash = hash_detail(detail);
    let mut candidate = index.find_last(hash);
    let ghost mut end = details.len() as int;
    loop
        invariant
            index.is_consistent(),
            are_hashes_of_details(index.hashes(), details@),
            hash == hash_of_detail(*detail),
            0 <= end <= details.len(),
            is_last_with_hash(candidate, index.hashes(), hash, end),
            holds_none_from(details@, end, *detail),
        decreases end,
    {
        match candidate {
            None => {
                assert forall|i: int| 0 <= i < details.len() implies #[trigger] details[i]
                    != *detail by {
                    if i < end {
                        assert(index.hashes()[i] != hash);
                    }
                }
                return false;
            },
            Some(place) => {
                if details[place].is_same(detail) {
                    return true;
                }
                proof {
                    assert forall|i: int| place <= i < details.len() implies #[trigger] details[i]
                        != *detail by {
                        if place < i < end {
                            assert(index.hashes()[i] != hash);
                        }
                    }
                    end = place as int;
                }
                candidate = index.find_before(place, hash);
            },
        }
    }
}

/// One more detail, which is not held, adds its row to its group.
proof fn one_more_detail_has_its_row(
    rows: Seq<Rows>,
    details: Seq<Detail>,
    row_of: spec_fn(Detail) -> Row,
    detail: Detail,
)
    requires
        have_rows_of_details(rows, details, row_of),
        is_row_function(row_of, rows.len() as int),
        are_held_details(details, rows.len() as int),
        detail.is_canonical(),
        detail.group < rows.len(),
        !details.contains(detail),
    ensures
        have_rows_of_details(
            rows.update(detail.group as int, rows[detail.group as int].insert(row_of(detail))),
            details.push(detail),
            row_of,
        ),
{
    let own = detail.group as int;
    let more_rows = rows.update(own, rows[own].insert(row_of(detail)));
    let more = details.push(detail);
    assert forall|group: int, row: Row| 0 <= group < more_rows.len() implies #[trigger] more_rows[group].count(
        row,
    ) == if is_row_of_held(more, row_of, group, row) {
        1nat
    } else {
        0
    } by {
        if is_row_of_held(details, row_of, group, row) {
            let i = choose|i: int|
                0 <= i < details.len() && (#[trigger] details[i]).group == group && row_of(
                    details[i],
                ) == row;
            assert(more[i] == details[i]);
            assert(is_row_of_held(more, row_of, group, row));
            if group == own && row == row_of(detail) {
                details_with_one_row_are_the_same(row_of, rows.len() as int, details[i], detail);
                assert(details.contains(detail));
            }
        } else if group == own && row == row_of(detail) {
            assert(more[details.len() as int] == detail);
            assert(is_row_of_held(more, row_of, group, row));
        } else if is_row_of_held(more, row_of, group, row) {
            let i = choose|i: int|
                0 <= i < more.len() && (#[trigger] more[i]).group == group && row_of(more[i]) == row;
            if i < details.len() {
                assert(details[i] == more[i]);
            }
        }
    }
}

/// The details that differ, and the sums of each group. Once a detail of a slot is added, no
/// detail of an earlier slot can be.
pub struct DetailSums {
    /// The details of the slot that is being added, which the index finds.
    recent: Vec<Detail>,
    index: HashIndex,
    /// The first group of the slot that is being added, and the first one after it.
    first_group: u64,
    end_group: u64,
    sums: Vec<GroupSum>,
    /// The row that the plan has for a detail.
    row_of: Ghost<spec_fn(Detail) -> Row>,
    /// The rows of the details of each group.
    rows: Ghost<Seq<Rows>>,
    /// Every detail that was added.
    details: Ghost<Seq<Detail>>,
}

impl DetailSums {
    /// Whether a detail is held.
    pub closed spec fn has(&self, detail: Detail) -> bool {
        self.details@.contains(detail)
    }

    pub closed spec fn row_function(&self) -> spec_fn(Detail) -> Row {
        self.row_of@
    }

    pub closed spec fn group_count(&self) -> int {
        self.sums@.len() as int
    }

    /// The rows of the details of a group.
    pub closed spec fn group_rows(&self, group: int) -> Rows {
        self.rows@[group]
    }

    pub closed spec fn group_sum(&self, group: int) -> GroupSum {
        self.sums@[group]
    }

    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.index.is_consistent()
        &&& are_hashes_of_details(self.index.hashes(), self.recent@)
        &&& self.first_group <= self.end_group
        &&& self.first_group % 2 == 0
        &&& self.end_group % 2 == 0
        &&& forall|i: int|
            0 <= i < self.recent@.len() ==> self.details@.contains(#[trigger] self.recent@[i])
        &&& forall|i: int|
            0 <= i < self.details@.len() ==> {
                &&& (#[trigger] self.details@[i]).group < self.end_group
                &&& self.details@[i].group >= self.first_group ==> self.recent@.contains(
                    self.details@[i],
                )
            }
        &&& self.rows@.len() == self.sums@.len()
        &&& forall|group: int|
            0 <= group < self.sums@.len() ==> is_sum_of(#[trigger] self.sums@[group], self.rows@[group])
        &&& have_rows_of_details(self.rows@, self.details@, self.row_of@)
        &&& are_held_details(self.details@, self.sums@.len() as int)
        &&& is_row_function(self.row_of@, self.sums@.len() as int)
    }

    /// Whether a row is the row of a detail that is held.
    pub open spec fn has_row(&self, row: Row) -> bool {
        exists|detail: Detail| #[trigger] self.has(detail) && (self.row_function())(detail) == row
    }

    /// Whether a row is the row of a detail of `group` that is held.
    pub open spec fn has_row_in(&self, group: int, row: Row) -> bool {
        exists|detail: Detail| #[trigger]
            self.has(detail) && detail.group == group && (self.row_function())(detail) == row
    }

    /// A group has the rows of its details once, and its sums are over these rows.
    pub proof fn group_has_its_rows(&self, group: int, row: Row)
        requires
            self.is_consistent(),
            0 <= group < self.group_count(),
        ensures
            self.group_rows(group).count(row) == if self.has_row_in(group, row) {
                1nat
            } else {
                0
            },
            is_sum_of(self.group_sum(group), self.group_rows(group)),
    {
        if self.has_row_in(group, row) {
            let detail = choose|detail: Detail| #[trigger]
                self.has(detail) && detail.group == group && (self.row_function())(detail) == row;
            let i = self.details@.index_of(detail);
            assert(self.details@[i] == detail);
            assert(is_row_of_held(self.details@, self.row_of@, group, row));
        }
        if is_row_of_held(self.details@, self.row_of@, group, row) {
            let i = choose|i: int|
                0 <= i < self.details@.len() && (#[trigger] self.details@[i]).group == group && (
                self.row_of@)(self.details@[i]) == row;
            assert(self.has(self.details@[i]));
        }
    }

    /// A detail that is held is of one of the groups.
    pub proof fn held_detail_has_a_group(&self, detail: Detail)
        requires
            self.is_consistent(),
            self.has(detail),
        ensures
            detail.is_canonical(),
            0 <= detail.group < self.group_count(),
    {
        let i = self.details@.index_of(detail);
        assert(self.details@[i] == detail);
    }

    /// No details, for `group_count` groups.
    pub fn new(allocator: &mut SlabAllocator, group_count: usize, row_of: Ghost<spec_fn(Detail) -> Row>) -> (sums:
        Self)
        requires
            is_row_function(row_of@, group_count as int),
        ensures
            sums.is_consistent(),
            sums.group_count() == group_count,
            sums.row_function() == row_of@,
            forall|detail: Detail| !#[trigger] sums.has(detail),
    {
        let nothing = GroupSum {
            count: 0,
            amount: 0,
            has_count: false,
            has_amount: false,
            has_details: false,
        };
        let mut group_sums: Vec<GroupSum> = Vec::with_capacity(group_count);
        let ghost mut rows = Seq::<Rows>::empty();
        for group in 0..group_count
            invariant
                group_sums.len() == group,
                rows.len() == group,
                forall|g: int| 0 <= g < group ==> #[trigger] group_sums[g] == nothing,
                forall|g: int| 0 <= g < group ==> #[trigger] rows[g] == Multiset::<Row>::empty(),
        {
            group_sums.push(nothing);
            proof {
                rows = rows.push(Multiset::empty());
            }
        }
        let sums = DetailSums {
            recent: Vec::new(),
            index: HashIndex::new(allocator),
            first_group: 0,
            end_group: 0,
            sums: group_sums,
            row_of,
            rows: Ghost(rows),
            details: Ghost(Seq::empty()),
        };
        proof {
            let no_rows = Multiset::<Row>::empty();
            assert(!has_values(Expression::Column(5), no_rows));
            assert(!has_values(Expression::Column(6), no_rows));
            assert(sum(Expression::Column(5), no_rows) == 0);
            assert(sum(Expression::Column(6), no_rows) == 0);
            assert forall|g: int| 0 <= g < sums.sums@.len() implies is_sum_of(
                #[trigger] sums.sums@[g],
                sums.rows@[g],
            ) by {
                assert(sums.rows@[g] == no_rows);
            }
            assert forall|g: int, row: Row| 0 <= g < rows.len() implies #[trigger] rows[g].count(row)
                == 0nat && !is_row_of_held(sums.details@, row_of@, g, row) by {}
        }
        sums
    }

    /// Adds a detail, if it is not held. Fails if a sum is too large for 64 bits, or if pivot has
    /// no memory left.
    pub fn add(&mut self, allocator: &mut SlabAllocator, detail: Detail) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_consistent(),
            detail.is_canonical(),
            detail.group < old(self).group_count(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).group_count() == old(self).group_count()
                &&& final(self).row_function() == old(self).row_function()
                &&& forall|other: Detail| #[trigger]
                    final(self).has(other) == (old(self).has(other) || other == detail)
            },
    {
        let group_number = detail.group as u64;
        if group_number < self.first_group {
            return Err(create_error("a detail of a slot came after one of a later slot"));
        }
        if group_number >= self.end_group {
            self.recent.clear();
            self.index = HashIndex::new(allocator);
            self.first_group = group_number - group_number % 2;
            self.end_group = self.first_group + 2;
            proof {
                assert(self.details@ == old(self).details@);
                assert(self.rows@ == old(self).rows@);
                assert(self.sums@ == old(self).sums@);
            }
        }
        if find_detail(&self.index, &self.recent, &detail) {
            proof {
                let i = self.recent@.index_of(detail);
                assert(self.recent@[i] == detail);
            }
            return Ok(());
        }
        proof {
            if self.details@.contains(detail) {
                let i = self.details@.index_of(detail);
                assert(self.details@[i] == detail);
            }
        }
        let ghost before = *self;
        let group = detail.group as usize;
        let group_sum = self.sums[group];
        let (Some(count), Some(amount)) = (
            group_sum.count.checked_add(detail.count as i64),
            group_sum.amount.checked_add(detail.amount),
        ) else {
            return Err(create_error("a sum of quantities or amounts is too large"));
        };
        let hash = hash_detail(&detail);
        self.index.add(allocator, hash)?;
        self.recent.push(detail);
        self.details = Ghost(before.details@.push(detail));
        self.sums[group] = GroupSum {
            count,
            amount,
            has_count: group_sum.has_count || detail.has_count,
            has_amount: group_sum.has_amount || detail.has_amount,
            has_details: true,
        };
        proof {
            let row = (before.row_of@)(detail);
            let own = group as int;
            self.rows@ = before.rows@.update(own, before.rows@[own].insert(row));
            one_more_detail_has_its_row(before.rows@, before.details@, before.row_of@, detail);
            sum_gets_a_row(group_sum, before.rows@[own], detail, row);
            assert forall|g: int| 0 <= g < self.sums@.len() implies is_sum_of(
                #[trigger] self.sums@[g],
                self.rows@[g],
            ) by {
                if g != own {
                    assert(self.sums@[g] == before.sums@[g]);
                }
            }
            assert forall|i: int| 0 <= i < self.details@.len() implies (
            #[trigger] self.details@[i]).is_canonical() && self.details@[i].group
                < self.sums@.len() by {
                if i < before.details@.len() {
                    assert(self.details@[i] == before.details@[i]);
                }
            }
            assert forall|i: int| 0 <= i < self.recent@.len() implies self.details@.contains(
                #[trigger] self.recent@[i],
            ) by {
                if i < before.recent@.len() {
                    assert(self.recent@[i] == before.recent@[i]);
                    let at = before.details@.index_of(before.recent@[i]);
                    assert(self.details@[at] == before.recent@[i]);
                } else {
                    assert(self.details@[before.details@.len() as int] == detail);
                }
            }
            assert forall|i: int| 0 <= i < self.details@.len() implies {
                &&& (#[trigger] self.details@[i]).group < self.end_group
                &&& self.details@[i].group >= self.first_group ==> self.recent@.contains(
                    self.details@[i],
                )
            } by {
                if i < before.details@.len() {
                    assert(self.details@[i] == before.details@[i]);
                    if before.details@[i].group >= before.first_group {
                        let at = before.recent@.index_of(before.details@[i]);
                        assert(self.recent@[at] == before.details@[i]);
                    }
                } else {
                    assert(self.recent@[before.recent@.len() as int] == detail);
                }
            }
            assert forall|other: Detail| #[trigger]
                self.has(other) == (before.has(other) || other == detail) by {
                if before.details@.contains(other) {
                    let i = before.details@.index_of(other);
                    assert(self.details@[i] == other);
                }
                if other == detail {
                    assert(self.details@[before.details@.len() as int] == detail);
                }
                if self.details@.contains(other) {
                    let i = self.details@.index_of(other);
                    if i < before.details@.len() {
                        assert(before.details@[i] == other);
                    }
                }
            }
        }
        Ok(())
    }

    /// The sums of a group.
    pub fn read_sum(&self, group: usize) -> (group_sum: GroupSum)
        requires
            group < self.group_count(),
        ensures
            group_sum == self.group_sum(group as int),
    {
        self.sums[group]
    }
}

} // verus!
