//! The details that differ, and for each year and four ids the sum of their quantities and the
//! sum of their amounts. A detail that is added again changes nothing. The details of a slot,
//! which are those of the groups of its two years, have to be added together.
//!
//! The amount of most details is their small quantity times a price. There is a mark for each
//! group, quantity and price, which says whether the detail was added: it is all that has to be
//! looked at. Where a return left another amount, the detail waits in a bucket by group,
//! quantity and the last bits of the amount, as an amount only. When the slot is done, the
//! amounts of each bucket are sorted, and each one that differs from the one before it is added
//! to the sums. The few other details are looked up in an index as they come.

use super::entries::{amount_or_null, number_or_null};
use super::hashes::{mix, mix_spec};
use super::sort_numbers::{are_sorted, same_numbers_are_contained, sort_numbers};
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

/// How many buckets there are: 512 for each of the two groups of a slot. A group has buckets
/// for the 128 quantities from 0 on, and each of these quantities has 4, for the amounts with
/// each remainder of a division by 4.
const BUCKET_COUNT: usize = 1024;

/// Whether a detail waits in a bucket until its slot is done: it has an amount, and a quantity
/// that has buckets.
spec fn is_bucketed(detail: Detail) -> bool {
    detail.has_count && detail.has_amount && 0 <= detail.count < 128
}

/// The bucket of a detail of a slot whose first group is `first_group`.
spec fn bucket_of(detail: Detail, first_group: int) -> int {
    ((detail.group - first_group) * 128 + detail.count) * 4 + (detail.amount as u64 % 4) as int
}

/// The group of the details of a bucket.
spec fn group_of_bucket(bucket: int, first_group: int) -> int {
    first_group + bucket / 512
}

/// The detail that an amount in a bucket stands for.
spec fn detail_of_bucket(bucket: int, amount: i64, first_group: int) -> Detail {
    Detail {
        amount,
        group: group_of_bucket(bucket, first_group) as u32,
        count: (bucket / 4 % 128) as i32,
        has_count: true,
        has_amount: true,
    }
}

/// Whether the last bits of an amount are those of the amounts of a bucket.
spec fn is_amount_of_bucket(bucket: int, amount: i64) -> bool {
    amount as u64 % 4 == bucket % 4
}

/// Whether a detail waits in a bucket.
spec fn is_waiting(amounts: Seq<Vec<i64>>, first_group: int, detail: Detail) -> bool {
    exists|bucket: int, place: int|
        0 <= bucket < amounts.len() && 0 <= place < amounts[bucket]@.len() && detail
            == detail_of_bucket(bucket, #[trigger] amounts[bucket]@[place], first_group)
}

/// Whether each amount is in a bucket that its last bits say, and each bucket that has an
/// amount is of a group before `end_group` that has sums.
spec fn are_buckets_of_groups(
    amounts: Seq<Vec<i64>>,
    first_group: int,
    end_group: int,
    group_count: int,
) -> bool {
    &&& amounts.len() == BUCKET_COUNT
    &&& forall|bucket: int, place: int|
        0 <= bucket < BUCKET_COUNT && 0 <= place < amounts[bucket]@.len() ==> is_amount_of_bucket(
            bucket,
            #[trigger] amounts[bucket]@[place],
        )
    &&& forall|bucket: int|
        0 <= bucket < BUCKET_COUNT && (#[trigger] amounts[bucket])@.len() > 0 ==> {
            &&& group_of_bucket(bucket, first_group) < end_group
            &&& group_of_bucket(bucket, first_group) < group_count
            &&& group_of_bucket(bucket, first_group) <= u32::MAX
        }
}

/// How many prices have marks: those from 0 on, in hundredths.
const PRICE_COUNT: usize = 32768;

/// How many words of marks there are: a mark for each of the two groups of a slot, each of 128
/// quantities and each price.
const MARK_WORD_COUNT: usize = 131072;

/// Whether the amount of a detail is its quantity times a price that has a mark.
spec fn is_priced(detail: Detail) -> bool {
    &&& detail.has_count
    &&& detail.has_amount
    &&& 1 <= detail.count < 128
    &&& 0 <= detail.amount
    &&& detail.amount as int % detail.count as int == 0
    &&& (detail.amount as int / detail.count as int) < PRICE_COUNT
}

/// The mark of a detail with a price, of a slot whose first group is `first_group`.
spec fn mark_of(detail: Detail, first_group: int) -> int {
    ((detail.group - first_group) * 128 + detail.count) * 32768 + detail.amount as int
        / detail.count as int
}

spec fn is_marked(marks: Seq<u64>, mark: int) -> bool {
    (marks[mark / 64] >> ((mark % 64) as u64)) & 1 == 1
}

/// Whether the marks say of each detail with a price of the slot whether it is one of `details`.
spec fn are_marks_of(marks: Seq<u64>, details: Seq<Detail>, first_group: int) -> bool {
    &&& marks.len() == MARK_WORD_COUNT
    &&& forall|detail: Detail|
        is_priced(detail) && first_group <= detail.group < first_group + 2 ==> #[trigger] is_marked(
            marks,
            mark_of(detail, first_group),
        ) == details.contains(detail)
}

/// Whether no detail with a price waits in a bucket.
spec fn wait_without_price(amounts: Seq<Vec<i64>>, first_group: int) -> bool {
    forall|bucket: int, place: int|
        0 <= bucket < amounts.len() && 0 <= place < amounts[bucket]@.len() ==> !is_priced(
            detail_of_bucket(bucket, #[trigger] amounts[bucket]@[place], first_group),
        )
}

/// A detail with a price has a mark of its own.
proof fn mark_is_of_one_detail(detail: Detail, other: Detail, first_group: int)
    requires
        is_priced(detail),
        is_priced(other),
        first_group <= detail.group < first_group + 2,
        first_group <= other.group < first_group + 2,
    ensures
        0 <= mark_of(detail, first_group) < 64 * MARK_WORD_COUNT,
        mark_of(detail, first_group) == mark_of(other, first_group) ==> detail == other,
{
    let (count, amount) = (detail.count as int, detail.amount as int);
    let (other_count, other_amount) = (other.count as int, other.amount as int);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(amount, count);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(other_amount, other_count);
    vstd::arithmetic::div_mod::lemma_div_pos_is_pos(amount, count);
    vstd::arithmetic::div_mod::lemma_div_pos_is_pos(other_amount, other_count);
    if mark_of(detail, first_group) == mark_of(other, first_group) {
        assert(amount / count == other_amount / other_count);
        assert(detail.group == other.group);
        assert(count == other_count);
        assert(amount == other_amount);
    }
}

/// Dividing by the quantity says whether a detail has a price.
proof fn price_is_found(count: u32, amount: u32)
    requires
        1 <= count < 128,
    ensures
        (amount / count) * count <= amount,
        ((amount / count) * count == amount) == (amount as int % count as int == 0),
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(amount as int, count as int);
    assert((amount / count) * count == count * (amount / count)) by (nonlinear_arith);
    vstd::arithmetic::div_mod::lemma_mod_bound(amount as int, count as int);
}

/// An amount that has a price is not more than the largest quantity times the largest price.
proof fn priced_amount_is_small(detail: Detail)
    requires
        is_priced(detail),
    ensures
        detail.amount < 4194304,
{
    let (count, amount) = (detail.count as int, detail.amount as int);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(amount, count);
    assert(count * (amount / count) <= 127 * 32767) by (nonlinear_arith)
        requires
            1 <= count <= 127,
            amount / count <= 32767,
    ;
}

/// A word with one more bit has that bit, and of the others those that it had.
proof fn word_gets_a_bit(word: u64, bit: u64)
    requires
        bit < 64,
    ensures
        forall|other: u64|
            other < 64 ==> ((#[trigger] ((word | (1u64 << bit)) >> other)) & 1 == 1) == (other == bit
                || (word >> other) & 1 == 1),
{
    assert forall|other: u64| other < 64 implies ((#[trigger] ((word | (1u64 << bit)) >> other)) & 1
        == 1) == (other == bit || (word >> other) & 1 == 1) by {
        assert(((word | (1u64 << bit)) >> other) & 1 == 1 <==> (other == bit || (word >> other) & 1
            == 1)) by (bit_vector)
            requires
                bit < 64,
                other < 64,
        ;
    }
}

/// Marks that are all clear say that no detail of the slot is held.
proof fn clear_marks_are_of_no_detail(marks: Seq<u64>, details: Seq<Detail>, first_group: int)
    requires
        marks.len() == MARK_WORD_COUNT,
        forall|word: int| 0 <= word < marks.len() ==> #[trigger] marks[word] == 0,
        forall|i: int| 0 <= i < details.len() ==> (#[trigger] details[i]).group < first_group,
    ensures
        are_marks_of(marks, details, first_group),
{
    assert forall|detail: Detail|
        is_priced(detail) && first_group <= detail.group < first_group + 2 implies #[trigger] is_marked(
        marks,
        mark_of(detail, first_group),
    ) == details.contains(detail) by {
        mark_is_of_one_detail(detail, detail, first_group);
        let mark = mark_of(detail, first_group);
        let bit = (mark % 64) as u64;
        assert(marks[mark / 64] == 0);
        assert((0u64 >> bit) & 1 == 0) by (bit_vector);
        if details.contains(detail) {
            let i = details.index_of(detail);
            assert(details[i].group < first_group);
        }
    }
}

/// A detail that waits in a bucket is the detail that its amount stands for there.
proof fn detail_has_its_bucket(detail: Detail, first_group: int)
    requires
        is_bucketed(detail),
        first_group <= detail.group < first_group + 2,
    ensures
        0 <= bucket_of(detail, first_group) < BUCKET_COUNT,
        detail_of_bucket(bucket_of(detail, first_group), detail.amount, first_group) == detail,
        is_amount_of_bucket(bucket_of(detail, first_group), detail.amount),
        group_of_bucket(bucket_of(detail, first_group), first_group) == detail.group,
{
}

/// The detail that an amount in a bucket stands for waits in that bucket and in no other.
proof fn bucket_has_its_details(bucket: int, amount: i64, first_group: int)
    requires
        0 <= bucket < BUCKET_COUNT,
        is_amount_of_bucket(bucket, amount),
        0 <= first_group,
        group_of_bucket(bucket, first_group) <= u32::MAX,
    ensures
        is_bucketed(detail_of_bucket(bucket, amount, first_group)),
        detail_of_bucket(bucket, amount, first_group).is_canonical(),
        bucket_of(detail_of_bucket(bucket, amount, first_group), first_group) == bucket,
        detail_of_bucket(bucket, amount, first_group).group == group_of_bucket(bucket, first_group),
{
}

/// Whether each detail from `start` on waited in a bucket before `bucket`, or in `bucket` with
/// an amount that is not above `largest`.
spec fn are_of_summed_buckets(
    details: Seq<Detail>,
    start: int,
    first_group: int,
    bucket: int,
    largest: Option<i64>,
) -> bool {
    forall|i: int|
        start <= i < details.len() ==> {
            &&& is_bucketed(#[trigger] details[i])
            &&& bucket_of(details[i], first_group) <= bucket
            &&& bucket_of(details[i], first_group) == bucket ==> match largest {
                Some(largest) => details[i].amount <= largest,
                None => false,
            }
        }
}

/// A list with one more detail has that one and each one that it had.
proof fn longer_list_has_the_details(details: Seq<Detail>, more: Detail)
    ensures
        details.push(more).contains(more),
        forall|detail: Detail|
            details.contains(detail) ==> #[trigger] details.push(more).contains(detail),
{
    assert(details.push(more)[details.len() as int] == more);
    assert forall|detail: Detail| details.contains(detail) implies #[trigger] details.push(
        more,
    ).contains(detail) by {
        let i = details.index_of(detail);
        assert(details.push(more)[i] == detail);
    }
}

/// With one more amount in a bucket, the detail that it stands for waits, and no other new one.
proof fn one_more_detail_waits(
    amounts: Seq<Vec<i64>>,
    more: Seq<Vec<i64>>,
    bucket: int,
    first_group: int,
    detail: Detail,
)
    requires
        0 <= bucket < amounts.len(),
        more.len() == amounts.len(),
        forall|other: int|
            0 <= other < amounts.len() && other != bucket ==> (#[trigger] more[other])@
                == amounts[other]@,
        more[bucket]@ == amounts[bucket]@.push(detail.amount),
        detail == detail_of_bucket(bucket, detail.amount, first_group),
    ensures
        forall|other: Detail| #[trigger]
            is_waiting(more, first_group, other) == (is_waiting(amounts, first_group, other)
                || other == detail),
{
    let waiting = amounts[bucket]@;
    assert forall|other: Detail| #[trigger]
        is_waiting(more, first_group, other) == (is_waiting(amounts, first_group, other) || other
            == detail) by {
        if is_waiting(amounts, first_group, other) {
            let (b, place) = choose|b: int, place: int|
                0 <= b < amounts.len() && 0 <= place < amounts[b]@.len() && other
                    == detail_of_bucket(b, #[trigger] amounts[b]@[place], first_group);
            assert(more[b]@[place] == amounts[b]@[place]);
            assert(is_waiting(more, first_group, other));
        }
        if other == detail {
            assert(more[bucket]@[waiting.len() as int] == detail.amount);
            assert(is_waiting(more, first_group, other));
        }
        if is_waiting(more, first_group, other) {
            let (b, place) = choose|b: int, place: int|
                0 <= b < more.len() && 0 <= place < more[b]@.len() && other == detail_of_bucket(
                    b,
                    #[trigger] more[b]@[place],
                    first_group,
                );
            if b != bucket || place < waiting.len() {
                assert(more[b]@[place] == amounts[b]@[place]);
                assert(is_waiting(amounts, first_group, other));
            }
        }
    }
}

/// The details that differ, and the sums of each group. Once a detail of a slot is added, no
/// detail of an earlier slot can be. The sums are those of all details only once they are
/// settled.
pub struct DetailSums {
    /// The amounts of the details of the slot that is being added which wait in buckets: the
    /// group, the quantity and the last bits of the amount of a detail say which is its bucket.
    amounts: Vec<Vec<i64>>,
    /// The marks of the details of the slot that is being added which have a price.
    marks: Vec<u64>,
    /// The other details of the slot that is being added, which the index finds.
    recent: Vec<Detail>,
    index: HashIndex,
    /// The first group of the slot that is being added, and the first one after it. They are
    /// the same once the slot is settled.
    first_group: u64,
    end_group: u64,
    sums: Vec<GroupSum>,
    /// The row that the plan has for a detail.
    row_of: Ghost<spec_fn(Detail) -> Row>,
    /// The rows of the details of each group that are in its sums.
    rows: Ghost<Seq<Rows>>,
    /// Every detail that is in the sums.
    details: Ghost<Seq<Detail>>,
}

impl DetailSums {
    /// Whether a detail is held: it is in the sums, or it waits in a bucket.
    pub closed spec fn has(&self, detail: Detail) -> bool {
        self.details@.contains(detail) || is_waiting(
            self.amounts@,
            self.first_group as int,
            detail,
        )
    }

    pub closed spec fn row_function(&self) -> spec_fn(Detail) -> Row {
        self.row_of@
    }

    pub closed spec fn group_count(&self) -> int {
        self.sums@.len() as int
    }

    /// The rows of the details of a group that are in its sums.
    pub closed spec fn group_rows(&self, group: int) -> Rows {
        self.rows@[group]
    }

    pub closed spec fn group_sum(&self, group: int) -> GroupSum {
        self.sums@[group]
    }

    /// Whether no detail waits in a bucket: the sums are those of all details that are held.
    pub closed spec fn is_settled(&self) -> bool {
        forall|bucket: int|
            0 <= bucket < self.amounts@.len() ==> (#[trigger] self.amounts@[bucket])@.len() == 0
    }

    /// Whether the sums of each group are those of the rows of its details that are in the
    /// sums.
    spec fn are_sums_of_details(&self) -> bool {
        &&& self.rows@.len() == self.sums@.len()
        &&& forall|group: int|
            0 <= group < self.sums@.len() ==> is_sum_of(#[trigger] self.sums@[group], self.rows@[group])
        &&& have_rows_of_details(self.rows@, self.details@, self.row_of@)
        &&& are_held_details(self.details@, self.sums@.len() as int)
        &&& is_row_function(self.row_of@, self.sums@.len() as int)
    }

    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.index.is_consistent()
        &&& are_hashes_of_details(self.index.hashes(), self.recent@)
        &&& self.first_group % 2 == 0
        &&& self.end_group == self.first_group || self.end_group == self.first_group + 2
        &&& self.end_group <= u32::MAX as u64 + 2
        &&& are_buckets_of_groups(
            self.amounts@,
            self.first_group as int,
            self.end_group as int,
            self.sums@.len() as int,
        )
        &&& forall|i: int|
            0 <= i < self.recent@.len() ==> self.details@.contains(#[trigger] self.recent@[i])
                && !is_bucketed(self.recent@[i])
        &&& forall|i: int|
            0 <= i < self.details@.len() ==> {
                &&& (#[trigger] self.details@[i]).group < self.end_group
                &&& self.details@[i].group >= self.first_group ==> self.recent@.contains(
                    self.details@[i],
                ) || is_priced(self.details@[i])
            }
        &&& are_marks_of(self.marks@, self.details@, self.first_group as int)
        &&& wait_without_price(self.amounts@, self.first_group as int)
        &&& self.are_sums_of_details()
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

    /// Once the details are settled, a group has the rows of its details once, and its sums are
    /// over these rows.
    pub proof fn group_has_its_rows(&self, group: int, row: Row)
        requires
            self.is_consistent(),
            self.is_settled(),
            0 <= group < self.group_count(),
        ensures
            self.group_rows(group).count(row) == if self.has_row_in(group, row) {
                1nat
            } else {
                0
            },
            is_sum_of(self.group_sum(group), self.group_rows(group)),
    {
        assert forall|detail: Detail| !is_waiting(self.amounts@, self.first_group as int, detail) by {
            assert forall|bucket: int| 0 <= bucket < self.amounts@.len() implies (
            #[trigger] self.amounts@[bucket])@.len() == 0 by {}
        }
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
        if self.details@.contains(detail) {
            let i = self.details@.index_of(detail);
            assert(self.details@[i] == detail);
        } else {
            let (bucket, place) = choose|bucket: int, place: int|
                0 <= bucket < self.amounts@.len() && 0 <= place < self.amounts@[bucket]@.len()
                    && detail == detail_of_bucket(
                    bucket,
                    #[trigger] self.amounts@[bucket]@[place],
                    self.first_group as int,
                );
            assert(self.amounts@[bucket]@.len() > 0);
            bucket_has_its_details(bucket, self.amounts@[bucket]@[place], self.first_group as int);
        }
    }

    /// No details, for `group_count` groups.
    pub fn new(allocator: &mut SlabAllocator, group_count: usize, row_of: Ghost<spec_fn(Detail) -> Row>) -> (sums:
        Self)
        requires
            is_row_function(row_of@, group_count as int),
        ensures
            sums.is_consistent(),
            sums.is_settled(),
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
        let mut amounts: Vec<Vec<i64>> = Vec::with_capacity(BUCKET_COUNT);
        for bucket in 0..BUCKET_COUNT
            invariant
                amounts@.len() == bucket,
                forall|b: int| 0 <= b < bucket ==> (#[trigger] amounts@[b])@.len() == 0,
        {
            amounts.push(Vec::new());
        }
        let mut marks: Vec<u64> = Vec::with_capacity(MARK_WORD_COUNT);
        for word in 0..MARK_WORD_COUNT
            invariant
                marks@.len() == word,
                forall|w: int| 0 <= w < word ==> #[trigger] marks@[w] == 0,
        {
            marks.push(0);
        }
        let sums = DetailSums {
            amounts,
            marks,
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
            clear_marks_are_of_no_detail(sums.marks@, sums.details@, 0);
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
            assert forall|detail: Detail| !#[trigger] sums.has(detail) by {
                assert forall|bucket: int| 0 <= bucket < sums.amounts@.len() implies (
                #[trigger] sums.amounts@[bucket])@.len() == 0 by {}
            }
        }
        sums
    }

    /// Adds a detail that is not in the sums to the sums of its group. Fails if a sum is too
    /// large for 64 bits.
    fn sum_detail(&mut self, detail: Detail) -> (result: Result<(), UnaryError>)
        requires
            old(self).are_sums_of_details(),
            detail.is_canonical(),
            detail.group < old(self).sums@.len(),
            !old(self).details@.contains(detail),
        ensures
            result is Ok ==> {
                &&& final(self).are_sums_of_details()
                &&& final(self).details@ == old(self).details@.push(detail)
                &&& final(self).sums@.len() == old(self).sums@.len()
                &&& final(self).row_of@ == old(self).row_of@
                &&& final(self).amounts == old(self).amounts
                &&& final(self).marks == old(self).marks
                &&& final(self).recent == old(self).recent
                &&& final(self).index == old(self).index
                &&& final(self).first_group == old(self).first_group
                &&& final(self).end_group == old(self).end_group
            },
    {
        let ghost before = *self;
        let group = detail.group as usize;
        let group_sum = self.sums[group];
        let (Some(count), Some(amount)) = (
            group_sum.count.checked_add(detail.count as i64),
            group_sum.amount.checked_add(detail.amount),
        ) else {
            return Err(create_error("a sum of quantities or amounts is too large"));
        };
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
        }
        Ok(())
    }

    /// Adds the details that wait in buckets to the sums, each one that differs once, and ends
    /// the slot that is being added: no detail of it can be added after this. Fails if a sum
    /// is too large for 64 bits.
    ///
    /// The amounts of a bucket are sorted, so that those that are the same are side by side.
    /// The sort takes long for a bucket with thousands of amounts: see `sort_numbers`.
    pub fn settle(&mut self, allocator: &mut SlabAllocator) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_consistent(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).is_settled()
                &&& final(self).group_count() == old(self).group_count()
                &&& final(self).row_function() == old(self).row_function()
                &&& forall|detail: Detail| #[trigger] final(self).has(detail) == old(self).has(detail)
            },
    {
        self.settle_slot(allocator)
    }

    /// Takes every mark back.
    fn clear_marks(&mut self)
        requires
            old(self).marks.len() == MARK_WORD_COUNT,
        ensures
            *final(self) == (DetailSums { marks: final(self).marks, ..*old(self) }),
            final(self).marks@.len() == MARK_WORD_COUNT,
            forall|word: int| 0 <= word < MARK_WORD_COUNT ==> #[trigger] final(self).marks@[word] == 0,
    {
        let mut marks: Vec<u64> = Vec::new();
        core::mem::swap(&mut self.marks, &mut marks);
        for word in 0..MARK_WORD_COUNT
            invariant
                marks@.len() == MARK_WORD_COUNT,
                forall|w: int| 0 <= w < word ==> #[trigger] marks@[w] == 0,
        {
            marks[word] = 0;
        }
        self.marks = marks;
    }

    /// Settles the details, as `settle` does. No group before the end of the slot that was
    /// being added can have a detail after this.
    fn settle_slot(&mut self, allocator: &mut SlabAllocator) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_consistent(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).is_settled()
                &&& final(self).group_count() == old(self).group_count()
                &&& final(self).row_function() == old(self).row_function()
                &&& forall|detail: Detail| #[trigger] final(self).has(detail) == old(self).has(detail)
                &&& final(self).first_group == old(self).end_group
                &&& final(self).end_group == old(self).end_group
                &&& forall|word: int|
                    0 <= word < MARK_WORD_COUNT ==> #[trigger] final(self).marks@[word] == 0
            },
    {
        let ghost before = *self;
        let ghost first = self.first_group as int;
        let ghost start = self.details@.len() as int;
        for bucket in 0..BUCKET_COUNT
            invariant
                before.is_consistent(),
                first == before.first_group,
                start == before.details@.len(),
                self.recent == before.recent,
                self.marks == before.marks,
                self.index == before.index,
                self.first_group == before.first_group,
                self.end_group == before.end_group,
                self.row_of@ == before.row_of@,
                self.sums@.len() == before.sums@.len(),
                self.are_sums_of_details(),
                self.amounts@.len() == BUCKET_COUNT,
                forall|later: int|
                    bucket <= later < BUCKET_COUNT ==> (#[trigger] self.amounts@[later])@
                        == before.amounts@[later]@,
                forall|earlier: int|
                    0 <= earlier < bucket ==> (#[trigger] self.amounts@[earlier])@.len() == 0,
                start <= self.details@.len(),
                forall|i: int| 0 <= i < start ==> #[trigger] self.details@[i] == before.details@[i],
                forall|i: int|
                    start <= i < self.details@.len() ==> is_waiting(
                        before.amounts@,
                        first,
                        #[trigger] self.details@[i],
                    ),
                are_of_summed_buckets(self.details@, start, first, bucket as int, None),
                forall|earlier: int, place: int|
                    0 <= earlier < bucket && 0 <= place < before.amounts@[earlier]@.len()
                        ==> self.details@.contains(
                        detail_of_bucket(earlier, #[trigger] before.amounts@[earlier]@[place], first),
                    ),
        {
            let ghost waiting = before.amounts@[bucket as int]@;
            let amounts = &mut self.amounts[bucket];
            let count = amounts.len();
            if count > 0 {
                sort_numbers(amounts);
            }
            let ghost sorted = self.amounts@[bucket as int]@;
            let ghost sorting = *self;
            proof {
                assert(sorted.to_multiset() == waiting.to_multiset());
                assert(sorted.len() == count);
            }
            let group_number = self.first_group + (bucket / 512) as u64;
            let quantity = (bucket / 4 % 128) as i32;
            for place in 0..count
                invariant
                    before.is_consistent(),
                    first == before.first_group,
                    start == before.details@.len(),
                    self.recent == before.recent,
                    self.marks == before.marks,
                    self.index == before.index,
                    self.first_group == before.first_group,
                    self.end_group == before.end_group,
                    self.row_of@ == before.row_of@,
                    self.sums@.len() == before.sums@.len(),
                    self.are_sums_of_details(),
                    self.amounts == sorting.amounts,
                    sorting.amounts@.len() == BUCKET_COUNT,
                    bucket < BUCKET_COUNT,
                    sorted == sorting.amounts@[bucket as int]@,
                    sorted.len() == count,
                    waiting == before.amounts@[bucket as int]@,
                    sorted.to_multiset() == waiting.to_multiset(),
                    are_sorted(sorted),
                    group_number == group_of_bucket(bucket as int, first),
                    quantity == bucket as int / 4 % 128,
                    start <= self.details@.len(),
                    forall|i: int|
                        0 <= i < start ==> #[trigger] self.details@[i] == before.details@[i],
                    forall|i: int|
                        start <= i < self.details@.len() ==> is_waiting(
                            before.amounts@,
                            first,
                            #[trigger] self.details@[i],
                        ),
                    are_of_summed_buckets(
                        self.details@,
                        start,
                        first,
                        bucket as int,
                        if place > 0 {
                            Some(sorted[place - 1])
                        } else {
                            None
                        },
                    ),
                    forall|earlier: int, at: int|
                        0 <= earlier < bucket && 0 <= at < before.amounts@[earlier]@.len()
                            ==> self.details@.contains(
                            detail_of_bucket(earlier, #[trigger] before.amounts@[earlier]@[at], first),
                        ),
                    forall|at: int|
                        0 <= at < place ==> self.details@.contains(
                            detail_of_bucket(bucket as int, #[trigger] sorted[at], first),
                        ),
            {
                let amount = self.amounts[bucket][place];
                let ghost detail = detail_of_bucket(bucket as int, amount, first);
                proof {
                    same_numbers_are_contained(sorted, waiting, amount);
                    assert(sorted[place as int] == amount);
                    assert(waiting.contains(amount));
                    let at = waiting.index_of(amount);
                    assert(before.amounts@[bucket as int]@[at] == amount);
                    assert(before.amounts@[bucket as int]@.len() > 0);
                    bucket_has_its_details(bucket as int, amount, first);
                    assert(is_waiting(before.amounts@, first, detail));
                }
                if place == 0 || self.amounts[bucket][place - 1] != amount {
                    let ghost held = self.details@;
                    proof {
                        if held.contains(detail) {
                            let i = held.index_of(detail);
                            assert(held[i] == detail);
                            if i < start {
                                assert(before.details@[i] == detail);
                                assert(!is_priced(detail));
                                let j = before.recent@.index_of(detail);
                                assert(!is_bucketed(before.recent@[j]));
                            } else {
                                assert(place > 0);
                                assert(sorted[place - 1] <= sorted[place as int]);
                            }
                            assert(false);
                        }
                    }
                    self.sum_detail(
                        Detail {
                            amount,
                            group: group_number as u32,
                            count: quantity,
                            has_count: true,
                            has_amount: true,
                        },
                    )?;
                    proof {
                        longer_list_has_the_details(held, detail);
                        assert forall|i: int| 0 <= i < start implies #[trigger] self.details@[i]
                            == before.details@[i] by {
                            assert(held[i] == before.details@[i]);
                        }
                        assert forall|i: int| start <= i < self.details@.len() implies is_waiting(
                            before.amounts@,
                            first,
                            #[trigger] self.details@[i],
                        ) by {
                            if i < held.len() {
                                assert(self.details@[i] == held[i]);
                            }
                        }
                        assert forall|i: int| start <= i < self.details@.len() implies {
                            &&& is_bucketed(#[trigger] self.details@[i])
                            &&& bucket_of(self.details@[i], first) <= bucket
                            &&& bucket_of(self.details@[i], first) == bucket ==> self.details@[i].amount
                                <= sorted[place as int]
                        } by {
                            if i < held.len() {
                                assert(self.details@[i] == held[i]);
                                if place > 0 {
                                    assert(sorted[place - 1] <= sorted[place as int]);
                                }
                            }
                        }
                    }
                } else {
                    proof {
                        assert(detail == detail_of_bucket(bucket as int, sorted[place - 1], first));
                        assert(sorted[place - 1] == sorted[place as int]);
                    }
                }
            }
            let amounts = &mut self.amounts[bucket];
            amounts.clear();
            proof {
                assert forall|at: int| 0 <= at < waiting.len() implies self.details@.contains(
                    detail_of_bucket(bucket as int, #[trigger] waiting[at], first),
                ) by {
                    same_numbers_are_contained(sorted, waiting, waiting[at]);
                    let to = sorted.index_of(waiting[at]);
                    assert(sorted[to] == waiting[at]);
                }
            }
        }
        if self.recent.len() > 0 {
            self.recent.clear();
            self.index = HashIndex::new(allocator);
        }
        self.clear_marks();
        self.first_group = self.end_group;
        proof {
            assert forall|detail: Detail| !is_waiting(self.amounts@, self.first_group as int, detail) by {
                assert forall|bucket: int| 0 <= bucket < self.amounts@.len() implies (
                #[trigger] self.amounts@[bucket])@.len() == 0 by {}
            }
            assert forall|i: int| 0 <= i < self.details@.len() implies (
            #[trigger] self.details@[i]).group < self.end_group by {
                let detail = self.details@[i];
                if i < start {
                    assert(detail == before.details@[i]);
                } else {
                    assert(is_waiting(before.amounts@, first, detail));
                    let (bucket, place) = choose|bucket: int, place: int|
                        0 <= bucket < before.amounts@.len() && 0 <= place < before.amounts@[bucket]@.len()
                            && detail == detail_of_bucket(
                            bucket,
                            #[trigger] before.amounts@[bucket]@[place],
                            first,
                        );
                    assert(before.amounts@[bucket]@.len() > 0);
                    bucket_has_its_details(bucket, before.amounts@[bucket]@[place], first);
                }
            }
            clear_marks_are_of_no_detail(self.marks@, self.details@, self.first_group as int);
            assert forall|detail: Detail| #[trigger] self.has(detail) == before.has(detail) by {
                if before.details@.contains(detail) {
                    let i = before.details@.index_of(detail);
                    assert(self.details@[i] == detail);
                }
                if is_waiting(before.amounts@, first, detail) {
                    let (bucket, place) = choose|bucket: int, place: int|
                        0 <= bucket < before.amounts@.len() && 0 <= place < before.amounts@[bucket]@.len()
                            && detail == detail_of_bucket(
                            bucket,
                            #[trigger] before.amounts@[bucket]@[place],
                            first,
                        );
                    assert(self.details@.contains(detail));
                }
                if self.details@.contains(detail) {
                    let i = self.details@.index_of(detail);
                    if i < start {
                        assert(before.details@[i] == detail);
                    } else {
                        assert(is_waiting(before.amounts@, first, self.details@[i]));
                    }
                }
            }
        }
        Ok(())
    }

    /// Settles the details of the slot that is being added, and starts the slot of a later
    /// group. Fails as `settle` does.
    fn start_slot_of_group(&mut self, allocator: &mut SlabAllocator, group: u32) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_consistent(),
            group >= old(self).end_group,
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).first_group <= group < final(self).end_group
                &&& final(self).group_count() == old(self).group_count()
                &&& final(self).row_function() == old(self).row_function()
                &&& forall|other: Detail| #[trigger] final(self).has(other) == old(self).has(other)
            },
    {
        self.settle_slot(allocator)?;
        let ghost settled = *self;
        let group_number = group as u64;
        self.first_group = group_number - group_number % 2;
        self.end_group = self.first_group + 2;
        proof {
            assert forall|bucket: int| 0 <= bucket < self.amounts@.len() implies (
            #[trigger] self.amounts@[bucket])@.len() == 0 by {}
            assert forall|other: Detail|
                !is_waiting(self.amounts@, self.first_group as int, other) && !is_waiting(
                    settled.amounts@,
                    settled.first_group as int,
                    other,
                ) by {}
            assert forall|other: Detail| #[trigger] self.has(other) == old(self).has(other) by {
                assert(self.has(other) == settled.has(other));
            }
            assert forall|i: int| 0 <= i < self.details@.len() implies {
                &&& (#[trigger] self.details@[i]).group < self.end_group
                &&& self.details@[i].group >= self.first_group ==> self.recent@.contains(
                    self.details@[i],
                )
            } by {
                assert(settled.details@[i].group < settled.end_group);
            }
            clear_marks_are_of_no_detail(self.marks@, self.details@, self.first_group as int);
        }
        Ok(())
    }

    /// Puts a detail of the slot that is being added in its bucket.
    fn add_to_bucket(&mut self, detail: Detail)
        requires
            old(self).is_consistent(),
            is_bucketed(detail),
            !is_priced(detail),
            old(self).first_group <= detail.group < old(self).end_group,
            detail.group < old(self).sums@.len(),
        ensures
            final(self).is_consistent(),
            final(self).group_count() == old(self).group_count(),
            final(self).row_function() == old(self).row_function(),
            forall|other: Detail| #[trigger]
                final(self).has(other) == (old(self).has(other) || other == detail),
    {
        let ghost first = self.first_group as int;
        let offset = (detail.group as u64 - self.first_group) as usize;
        let bucket = (offset * 128 + detail.count as usize) * 4 + (detail.amount as u64 % 4) as usize;
        proof {
            detail_has_its_bucket(detail, first);
            assert(bucket == bucket_of(detail, first));
        }
        let amounts = &mut self.amounts[bucket];
        amounts.push(detail.amount);
        proof {
            let waiting = old(self).amounts@[bucket as int]@;
            assert(self.amounts@[bucket as int]@ == waiting.push(detail.amount));
            assert forall|other: int| 0 <= other < BUCKET_COUNT && other != bucket implies (
            #[trigger] self.amounts@[other])@ == old(self).amounts@[other]@ by {}
            assert forall|other: int, place: int|
                0 <= other < BUCKET_COUNT && 0 <= place < self.amounts@[other]@.len() implies is_amount_of_bucket(
                other,
                #[trigger] self.amounts@[other]@[place],
            ) by {
                if other != bucket || place < waiting.len() {
                    assert(self.amounts@[other]@[place] == old(self).amounts@[other]@[place]);
                }
            }
            assert forall|other: int|
                0 <= other < BUCKET_COUNT && (#[trigger] self.amounts@[other])@.len() > 0 implies {
                &&& group_of_bucket(other, first) < self.end_group
                &&& group_of_bucket(other, first) < self.sums@.len()
                &&& group_of_bucket(other, first) <= u32::MAX
            } by {
                if other != bucket {
                    assert(old(self).amounts@[other]@.len() > 0);
                }
            }
            one_more_detail_waits(old(self).amounts@, self.amounts@, bucket as int, first, detail);
            assert forall|other: int, place: int|
                0 <= other < self.amounts@.len() && 0 <= place < self.amounts@[other]@.len() implies !is_priced(
                detail_of_bucket(other, #[trigger] self.amounts@[other]@[place], first),
            ) by {
                if other != bucket || place < waiting.len() {
                    assert(self.amounts@[other]@[place] == old(self).amounts@[other]@[place]);
                }
            }
        }
    }

    /// Adds a detail with a price of the slot that is being added, if its mark says that it is
    /// not held. Fails if a sum is too large for 64 bits.
    #[inline(always)]
    fn add_to_marks(&mut self, detail: Detail, price: u32) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_consistent(),
            is_priced(detail),
            price == detail.amount as int / detail.count as int,
            old(self).first_group <= detail.group < old(self).end_group,
            detail.group < old(self).sums@.len(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).group_count() == old(self).group_count()
                &&& final(self).row_function() == old(self).row_function()
                &&& forall|other: Detail| #[trigger]
                    final(self).has(other) == (old(self).has(other) || other == detail)
            },
    {
        let ghost opened = *self;
        let ghost first = self.first_group as int;
        let offset = (detail.group as u64 - self.first_group) as usize;
        let mark = (offset * 128 + detail.count as usize) * 32768 + price as usize;
        proof {
            mark_is_of_one_detail(detail, detail, first);
            assert(mark == mark_of(detail, first));
        }
        let word = self.marks[mark / 64];
        let bit = (mark % 64) as u64;
        if (word >> bit) & 1 == 1 {
            assert(is_marked(self.marks@, mark_of(detail, first)));
            return Ok(());
        }
        assert(!is_marked(self.marks@, mark_of(detail, first)));
        self.sum_detail(detail)?;
        self.marks[mark / 64] = word | (1u64 << bit);
        proof {
            longer_list_has_the_details(opened.details@, detail);
            word_gets_a_bit(word, bit);
            assert forall|other: Detail|
                is_priced(other) && first <= other.group < first + 2 implies #[trigger] is_marked(
                self.marks@,
                mark_of(other, first),
            ) == self.details@.contains(other) by {
                mark_is_of_one_detail(other, detail, first);
                let at = mark_of(other, first);
                assert(is_marked(opened.marks@, at) == opened.details@.contains(other));
                let other_bit = (at % 64) as u64;
                if at / 64 == mark as int / 64 {
                    assert(((word | (1u64 << bit)) >> other_bit) & 1 == 1 <==> (other_bit == bit || (
                    word >> other_bit) & 1 == 1));
                }
                if self.details@.contains(other) && other != detail {
                    let i = self.details@.index_of(other);
                    assert(opened.details@[i] == other);
                }
            }
            assert forall|i: int| 0 <= i < self.recent@.len() implies self.details@.contains(
                #[trigger] self.recent@[i],
            ) && !is_bucketed(self.recent@[i]) by {
                assert(opened.details@.contains(opened.recent@[i]));
            }
            assert forall|i: int| 0 <= i < self.details@.len() implies {
                &&& (#[trigger] self.details@[i]).group < self.end_group
                &&& self.details@[i].group >= self.first_group ==> self.recent@.contains(
                    self.details@[i],
                ) || is_priced(self.details@[i])
            } by {
                if i < opened.details@.len() {
                    assert(self.details@[i] == opened.details@[i]);
                }
            }
            assert forall|other: Detail| #[trigger]
                self.has(other) == (opened.has(other) || other == detail) by {
                if self.details@.contains(other) && other != detail {
                    let i = self.details@.index_of(other);
                    assert(opened.details@[i] == other);
                }
            }
        }
        Ok(())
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
            self.start_slot_of_group(allocator, detail.group)?;
        }
        if detail.has_count && detail.has_amount && detail.count >= 0 && detail.count < 128 {
            if detail.count > 0 && detail.amount >= 0 && detail.amount < 4194304 {
                let (count, amount) = (detail.count as u32, detail.amount as u32);
                let price = amount / count;
                proof {
                    price_is_found(count, amount);
                }
                if price < 32768 && price * count == amount {
                    return self.add_to_marks(detail, price);
                }
            }
            proof {
                if is_priced(detail) {
                    priced_amount_is_small(detail);
                }
            }
            self.add_to_bucket(detail);
            Ok(())
        } else {
            self.add_to_index(allocator, detail)
        }
    }

    /// Adds a detail of the slot that is being added which has no bucket, if the index does not
    /// find it. Fails if a sum is too large for 64 bits, or if pivot has no memory left.
    fn add_to_index(&mut self, allocator: &mut SlabAllocator, detail: Detail) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_consistent(),
            detail.is_canonical(),
            !is_bucketed(detail),
            old(self).first_group <= detail.group < old(self).end_group,
            detail.group < old(self).sums@.len(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self).group_count() == old(self).group_count()
                &&& final(self).row_function() == old(self).row_function()
                &&& forall|other: Detail| #[trigger]
                    final(self).has(other) == (old(self).has(other) || other == detail)
            },
    {
        let ghost opened = *self;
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
        let hash = hash_detail(&detail);
        self.index.add(allocator, hash)?;
        self.recent.push(detail);
        self.sum_detail(detail)?;
        proof {
            longer_list_has_the_details(opened.details@, detail);
            assert forall|i: int| 0 <= i < self.recent@.len() implies self.details@.contains(
                #[trigger] self.recent@[i],
            ) && !is_bucketed(self.recent@[i]) by {
                if i < opened.recent@.len() {
                    assert(self.recent@[i] == opened.recent@[i]);
                }
            }
            assert forall|i: int| 0 <= i < self.details@.len() implies {
                &&& (#[trigger] self.details@[i]).group < self.end_group
                &&& self.details@[i].group >= self.first_group ==> self.recent@.contains(
                    self.details@[i],
                ) || is_priced(self.details@[i])
            } by {
                if i < opened.details@.len() {
                    assert(self.details@[i] == opened.details@[i]);
                    if opened.details@[i].group >= opened.first_group && !is_priced(
                        opened.details@[i],
                    ) {
                        let at = opened.recent@.index_of(opened.details@[i]);
                        assert(self.recent@[at] == opened.details@[i]);
                    }
                } else {
                    assert(self.recent@[opened.recent@.len() as int] == detail);
                }
            }
            let first = self.first_group as int;
            assert forall|other: Detail|
                is_priced(other) && first <= other.group < first + 2 implies #[trigger] is_marked(
                self.marks@,
                mark_of(other, first),
            ) == self.details@.contains(other) by {
                assert(is_marked(opened.marks@, mark_of(other, first)) == opened.details@.contains(
                    other,
                ));
                if self.details@.contains(other) {
                    let i = self.details@.index_of(other);
                    assert(opened.details@[i] == other);
                }
            }
            assert forall|other: Detail| #[trigger]
                self.has(other) == (opened.has(other) || other == detail) by {
                if self.details@.contains(other) && other != detail {
                    let i = self.details@.index_of(other);
                    assert(opened.details@[i] == other);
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
