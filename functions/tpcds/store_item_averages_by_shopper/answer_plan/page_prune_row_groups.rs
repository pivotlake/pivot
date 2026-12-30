//! Row groups that a selective scan does not have to decode: those in which no row can hold an
//! allowed key of one of its filters, as far as the smallest and the largest value of the
//! filter's column in the row group tell.
//!
//! The plan creates a `KeyRange` for a filter, two slots for the smallest and the largest
//! allowed key, and the filter of row groups that reads them: `leave_out_row_groups_without_keys`
//! for one filter, `leave_out_row_groups_without_a_key` for all filters of a selection. The keys
//! are only known while the query runs: whoever makes the `AllowedKeys` publishes their range
//! with `KeyRange::publish` before it creates the operator that scans.
//!
//! Keys can also have gaps: stretches of numbers between two neighbouring keys. A row group
//! whose values of a filter's column all lie inside one gap of that filter is not read either.
//! Pivot only compares the smallest and the largest value of a row group with the value of a
//! slot, so each gap needs two slots and two filters of row groups, which only make sense once
//! the keys are there: `publish_gaps` finds the wide gaps of some `AllowedKeys` and publishes
//! their ends, and `leave_out_row_groups_in_gaps` adds them to a filter of row groups. A row
//! group is looked up among the gaps of a filter by halving, because their ends rise. A filter
//! without a wide gap costs nothing here.

use super::page_select_rows::{
    AllowedKeys, KeySet, MOST_WORDS_WITH_KEYS, Selection, is_allowed_key,
    leaves_out_only_without_keys,
};
use dispatch::{BoundarySlot, UnaryError};
use parquet_engine::{ParquetTable, RowGroupFilter, RowGroupMetadata};
use planner::catalog::DynamicScanPredicate;
use planner::types::Type;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::{ValueSlot, can_be_published, create_boundary_slot};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::row_group_filter::{
    LeavesOutRowGroups, RowGroup, can_rule_out, condition_with, name_comparison,
};
use sql_semantics::sql::expression::{CompareType, compare, evaluate};
use sql_semantics::sql::value::{Row, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Whether `value` is a number that none of `keys` is below.
pub open spec fn is_at_most_keys(keys: KeySet) -> spec_fn(Value) -> bool {
    |value: Value|
        value matches Value::Integer(bound) && forall|key: i32| #[trigger]
            keys(key as int) ==> bound <= key
}

/// Whether `value` is a number that none of `keys` is above.
pub open spec fn is_at_least_keys(keys: KeySet) -> spec_fn(Value) -> bool {
    |value: Value|
        value matches Value::Integer(bound) && forall|key: i32| #[trigger]
            keys(key as int) ==> bound >= key
}

/// Where the smallest and the largest of some keys are published.
pub struct KeyRange {
    pub lowest: Arc<BoundarySlot>,
    pub highest: Arc<BoundarySlot>,
}

impl KeyRange {
    /// Whether the slots are for a number that none of `keys` is below, and one that none is
    /// above.
    pub open spec fn is_of(&self, keys: KeySet) -> bool {
        &&& self.lowest.value_type() == Type::Int32
        &&& self.highest.value_type() == Type::Int32
        &&& forall|value: Value| #[trigger]
            self.lowest.allows(value) == is_at_most_keys(keys)(value)
        &&& forall|value: Value| #[trigger]
            self.highest.allows(value) == is_at_least_keys(keys)(value)
    }

    pub fn create(keys: Ghost<KeySet>) -> (range: Self)
        ensures
            range.is_of(keys@),
    {
        KeyRange {
            lowest: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_keys(keys@))),
            highest: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_keys(keys@))),
        }
    }

    /// Publishes the smallest and the largest key of `allowed`. If there is no key, it
    /// publishes a range that no number is in.
    pub fn publish(&self, allowed: &AllowedKeys, keys: Ghost<KeySet>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            self.is_of(keys@),
            allowed.are_keys(keys@),
    {
        let mut lowest: i32 = i32::MAX;
        let mut highest: i32 = i32::MIN;
        let first_key = allowed.first_key as i64;
        let first_place = allowed.flags.find_first(MOST_WORDS_WITH_KEYS);
        if let Some(place) = first_place {
            let key = first_key + place as i64;
            if key <= i32::MAX as i64 {
                lowest = key as i32;
                highest = i32::MAX;
                if let Some(last_place) = allowed.flags.find_last(MOST_WORDS_WITH_KEYS) {
                    let last_key = first_key + last_place as i64;
                    if last_key <= i32::MAX as i64 {
                        highest = last_key as i32;
                    }
                }
            }
        }
        let mut allocator = SlabAllocator::new(false);
        let mut lowest_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        lowest_key.push(&mut allocator, Some(lowest))?;
        let lowest_key = lowest_key.finish();
        let mut highest_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        highest_key.push(&mut allocator, Some(highest))?;
        let highest_key = highest_key.finish();
        proof {
            assert(lowest_key.values() =~= seq![Value::Integer(lowest as int)]);
            assert(highest_key.values() =~= seq![Value::Integer(highest as int)]);
            assert forall|key: i32| #[trigger] keys@(key as int) implies lowest <= key
                <= highest by {
                assert(allowed.has(key as int));
                assert(allowed.flags@[key - allowed.first_key]);
            }
            assert(is_at_most_keys(keys@)(Value::Integer(lowest as int)));
            assert(is_at_least_keys(keys@)(Value::Integer(highest as int)));
        }
        self.lowest.publish_value(lowest_key);
        self.highest.publish_value(highest_key);
        Ok(())
    }
}

/// A filter that leaves out row groups of `table` whose values in `column` are all below the
/// smallest or all above the largest key that is published in `range`. None if pivot makes no
/// filter.
pub fn leave_out_row_groups_without_keys(
    table: &ParquetTable,
    column: usize,
    range: &KeyRange,
    keys: Ghost<KeySet>,
) -> (filter: Option<RowGroupFilter>)
    requires
        column < table.column_types().len(),
        table.column_types()[column as int] == Type::Int32,
        range.is_of(keys@),
    ensures
        filter matches Some(filter) ==> leaves_out_only_without_keys(
            filter,
            *table,
            column as int,
            keys@,
        ),
{
    let predicates = vec![
        DynamicScanPredicate {
            column_idx: column,
            compare_type: planner::expression::CompareType::GreaterEqual,
            slot: range.lowest.clone(),
        },
        DynamicScanPredicate {
            column_idx: column,
            compare_type: planner::expression::CompareType::LessEqual,
            slot: range.highest.clone(),
        },
    ];
    let ghost given = predicates@;
    let filter = table.build_row_group_filter(predicates);
    proof {
        if filter is Some {
            let filter = filter->Some_0;
            let row_groups = table.rows_by_row_group();
            assert forall|row_group: int, i: int|
                0 <= row_group < row_groups.len() && filter.can_leave_out(
                    table.row_group(row_group),
                ) && 0 <= i < row_groups[row_group].len() implies !is_allowed_key(
                keys@,
                (#[trigger] row_groups[row_group][i])[column as int],
            ) by {
                let row = row_groups[row_group][i];
                let p = choose|p: int|
                    0 <= p < given.len() && can_rule_out(#[trigger] given[p], row_groups[row_group]);
                let predicate = given[p];
                let value = choose|value: Value|
                    {
                        &&& value != Value::Null
                        &&& #[trigger] predicate.slot.allows(value)
                        &&& forall|i: int|
                            0 <= i < row_groups[row_group].len() ==> evaluate(
                                condition_with(predicate, value),
                                #[trigger] row_groups[row_group][i],
                            ) != Value::Boolean(true)
                    };
                reveal_with_fuel(evaluate, 2);
                assert(evaluate(condition_with(predicate, value), row) == compare(
                    row[column as int],
                    name_comparison(predicate.compare_type),
                    value,
                ));
                if is_allowed_key(keys@, row[column as int]) {
                    let key = row[column as int]->Integer_0;
                    assert(keys@(key as i32 as int));
                    if p == 0 {
                        assert(is_at_most_keys(keys@)(value));
                    } else {
                        assert(is_at_least_keys(keys@)(value));
                    }
                    assert(false);
                }
            }
        }
    }
    filter
}

/// Whether `predicates` compare the column of each of the first `low_count` filters with the
/// slot of its smallest key, and after those that of each of the first `high_count` filters
/// with the slot of its largest key.
spec fn compare_with_ranges(
    predicates: Seq<DynamicScanPredicate>,
    columns: Seq<usize>,
    ranges: Seq<KeyRange>,
    low_count: int,
    high_count: int,
) -> bool {
    &&& predicates.len() == low_count + high_count
    &&& forall|p: int|
        0 <= p < low_count ==> {
            &&& (#[trigger] predicates[p]).column_idx == columns[p]
            &&& predicates[p].compare_type == planner::expression::CompareType::GreaterEqual
            &&& predicates[p].slot == ranges[p].lowest
        }
    &&& forall|p: int|
        low_count <= p < low_count + high_count ==> {
            &&& (#[trigger] predicates[p]).column_idx == columns[p - low_count]
            &&& predicates[p].compare_type == planner::expression::CompareType::LessEqual
            &&& predicates[p].slot == ranges[p - low_count].highest
        }
}

/// A row group that such a predicate rules out holds no allowed key of the predicate's filter.
proof fn ruled_out_row_group_holds_no_key(
    selection: Selection,
    predicate: DynamicScanPredicate,
    range: KeyRange,
    row_group: int,
    f: int,
    is_low: bool,
)
    requires
        0 <= f < selection.key_sets.len(),
        0 <= row_group < selection.table.rows_by_row_group().len(),
        range.is_of(selection.key_sets[f]),
        predicate.column_idx == selection.columns[selection.filter_columns[f] as int],
        is_low ==> predicate.compare_type == planner::expression::CompareType::GreaterEqual
            && predicate.slot == range.lowest,
        !is_low ==> predicate.compare_type == planner::expression::CompareType::LessEqual
            && predicate.slot == range.highest,
        can_rule_out(predicate, selection.table.rows_by_row_group()[row_group]),
    ensures
        selection.holds_no_key_of(row_group, f),
{
    let rows = selection.table.rows_by_row_group()[row_group];
    let keys = selection.key_sets[f];
    let column = predicate.column_idx as int;
    let value = choose|value: Value|
        {
            &&& value != Value::Null
            &&& #[trigger] predicate.slot.allows(value)
            &&& forall|i: int|
                0 <= i < rows.len() ==> evaluate(condition_with(predicate, value), #[trigger] rows[i])
                    != Value::Boolean(true)
        };
    assert forall|i: int| 0 <= i < rows.len() implies !is_allowed_key(
        keys,
        (#[trigger] rows[i])[column],
    ) by {
        let row = rows[i];
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(condition_with(predicate, value), row) == compare(
            row[column],
            name_comparison(predicate.compare_type),
            value,
        ));
        if is_allowed_key(keys, row[column]) {
            let key = row[column]->Integer_0;
            assert(keys(key as i32 as int));
            if is_low {
                assert(is_at_most_keys(keys)(value));
            } else {
                assert(is_at_least_keys(keys)(value));
            }
            assert(false);
        }
    }
}

/// A filter that leaves out a row group of `table` if, for one of the filters of `selection`,
/// its values in the column of that filter are all below the smallest or all above the largest
/// key that is published in the range of the filter. Filter `f` has the column `columns[f]` of
/// the table and the range `ranges[f]`. None if pivot makes no filter.
pub fn leave_out_row_groups_without_a_key(
    table: &ParquetTable,
    columns: &Vec<usize>,
    ranges: &Vec<KeyRange>,
    selection: Ghost<Selection>,
) -> (filter: Option<RowGroupFilter>)
    requires
        selection@.table == *table,
        columns.len() == ranges.len() == selection@.key_sets.len(),
        forall|f: int|
            0 <= f < columns.len() ==> {
                &&& (#[trigger] columns[f]) == selection@.columns[selection@.filter_columns[f] as int]
                &&& columns[f] < table.column_types().len()
                &&& table.column_types()[columns[f] as int] == Type::Int32
                &&& (#[trigger] ranges[f]).is_of(selection@.key_sets[f])
            },
    ensures
        selection@.can_prune_with(filter),
{
    let ghost selection = selection@;
    let count = columns.len();
    let mut predicates: Vec<DynamicScanPredicate> = Vec::new();
    for f in 0..count
        invariant
            count == columns.len() == ranges.len(),
            compare_with_ranges(predicates@, columns@, ranges@, f as int, 0),
    {
        predicates.push(
            DynamicScanPredicate {
                column_idx: columns[f],
                compare_type: planner::expression::CompareType::GreaterEqual,
                slot: ranges[f].lowest.clone(),
            },
        );
    }
    for f in 0..count
        invariant
            count == columns.len() == ranges.len(),
            compare_with_ranges(predicates@, columns@, ranges@, count as int, f as int),
    {
        predicates.push(
            DynamicScanPredicate {
                column_idx: columns[f],
                compare_type: planner::expression::CompareType::LessEqual,
                slot: ranges[f].highest.clone(),
            },
        );
    }
    let ghost given = predicates@;
    proof {
        assert forall|p: int| 0 <= p < given.len() implies {
            let DynamicScanPredicate { column_idx, slot, .. } = #[trigger] given[p];
            &&& column_idx < table.column_types().len()
            &&& slot.value_type() == table.column_types()[column_idx as int]
            &&& slot.value_type() == Type::Int32
        } by {
            let f = if p < count { p } else { p - count };
            assert(ranges[f].is_of(selection.key_sets[f]));
            assert(given[p].column_idx == columns[f]);
        }
    }
    let filter = table.build_row_group_filter(predicates);
    proof {
        if filter is Some {
            let filter = filter->Some_0;
            let row_groups = table.rows_by_row_group();
            assert forall|row_group: int|
                0 <= row_group < row_groups.len() && #[trigger] filter.can_leave_out(
                    table.row_group(row_group),
                ) implies selection.holds_no_key_of_a_filter(row_group) by {
                let p = choose|p: int|
                    0 <= p < given.len() && can_rule_out(#[trigger] given[p], row_groups[row_group]);
                let f = if p < count { p } else { p - count };
                assert(ranges[f].is_of(selection.key_sets[f]));
                assert(given[p].column_idx == columns[f]);
                ruled_out_row_group_holds_no_key(
                    selection,
                    given[p],
                    ranges[f],
                    row_group,
                    f,
                    p < count,
                );
                assert(selection.holds_no_key_of(row_group, f));
            }
        }
    }
    filter
}

/// At most so many gaps of one filter are published.
pub const MOST_GAPS: usize = 512;

/// Whether none of the numbers from `first` to `last` is one of `keys`.
pub open spec fn has_no_key_from(keys: KeySet, first: int, last: int) -> bool {
    forall|key: i32| first <= key <= last ==> !#[trigger] keys(key as int)
}

/// Gaps of `allowed`: each is a number below and a number above, with no key between the two.
/// These are the gaps between two neighbouring keys that are at least one part in `MOST_GAPS`
/// of the distance from the smallest to the largest key, in rising order, and at most
/// `MOST_GAPS` of them. Where that width is 128 or more, such a gap has whole words of flags
/// without a key, one after the other: at least one word less than the width has words. So one
/// of them is at a multiple of that number, and only those words are looked at; otherwise the
/// flags are few, and every key is looked at.
pub fn find_gaps(allowed: &AllowedKeys, keys: Ghost<KeySet>) -> (gaps: Vec<(i32, i32)>)
    requires
        allowed.are_keys(keys@),
    ensures
        gaps.len() <= MOST_GAPS,
        forall|g: int|
            0 <= g < gaps.len() ==> has_no_key_from(
                keys@,
                (#[trigger] gaps[g]).0 + 1,
                gaps[g].1 - 1,
            ),
{
    let mut gaps: Vec<(i32, i32)> = Vec::new();
    let flags = &allowed.flags;
    let Some(first) = flags.find_first(MOST_WORDS_WITH_KEYS) else {
        return gaps;
    };
    let Some(last) = flags.find_last(MOST_WORDS_WITH_KEYS) else {
        return gaps;
    };
    let first_key = allowed.first_key as i64;
    if first > last || first_key + last as i64 > i32::MAX as i64 {
        return gaps;
    }
    let distance = last - first;
    let least_width = if distance / MOST_GAPS < 2 {
        2
    } else {
        distance / MOST_GAPS
    };
    let looks_for_words = least_width >= 128;
    let stride = if looks_for_words {
        least_width / 64 - 1
    } else {
        1
    };
    let word_count = flags.words.len();
    let mut place = first;
    while place < last && gaps.len() < MOST_GAPS
        invariant
            allowed.are_keys(keys@),
            flags == &allowed.flags,
            first_key == allowed.first_key,
            word_count == flags.words.len(),
            0 < stride <= MOST_WORDS_WITH_KEYS,
            first <= place <= last < flags@.len(),
            last < MOST_WORDS_WITH_KEYS * 64,
            first_key + last <= i32::MAX,
            forall|other: int|
                last < other < flags@.len() && other < MOST_WORDS_WITH_KEYS * 64 ==> !#[trigger] flags@[other],
            gaps.len() <= MOST_GAPS,
            forall|g: int|
                0 <= g < gaps.len() ==> has_no_key_from(
                    keys@,
                    (#[trigger] gaps[g]).0 + 1,
                    gaps[g].1 - 1,
                ),
        decreases last - place,
    {
        // Where a gap can be: after the key at `place`, or at the next word without a key.
        let start = if looks_for_words {
            let words_before = place / 64;
            let strides_before = words_before / stride;
            proof {
                assert(strides_before * stride <= words_before < strides_before * stride + stride)
                    by (nonlinear_arith)
                    requires
                        strides_before == words_before / stride,
                        stride > 0,
                ;
                assert((strides_before + 1) * stride == strides_before * stride + stride)
                    by (nonlinear_arith);
            }
            let mut word = (strides_before + 1) * stride;
            while word < word_count && word <= last / 64 && flags.words[word] != 0
                invariant
                    word_count == flags.words.len(),
                    0 < stride <= MOST_WORDS_WITH_KEYS,
                    last < MOST_WORDS_WITH_KEYS * 64,
                    place / 64 < word,
                decreases word_count + stride - word,
            {
                word += stride;
            }
            if word >= word_count || word > last / 64 {
                return gaps;
            }
            word * 64
        } else {
            place + 1
        };
        if start > last {
            return gaps;
        }
        let Some(above) = flags.find_next(start, MOST_WORDS_WITH_KEYS) else {
            return gaps;
        };
        let below = if looks_for_words {
            match flags.find_previous(start) {
                Some(below) => below,
                None => {
                    return gaps;
                },
            }
        } else {
            place
        };
        assert(above <= last);
        if below < above && above - below >= least_width {
            let below_key = (first_key + below as i64) as i32;
            let above_key = (first_key + above as i64) as i32;
            proof {
                assert forall|key: i32| below_key + 1 <= key <= above_key - 1 implies !#[trigger] keys@(
                    key as int,
                ) by {
                    if keys@(key as int) {
                        assert(allowed.has(key as int));
                        assert(flags@[key - first_key]);
                    }
                }
            }
            let ghost earlier = gaps@;
            gaps.push((below_key, above_key));
            assert forall|g: int| 0 <= g < gaps.len() implies has_no_key_from(
                keys@,
                (#[trigger] gaps[g]).0 + 1,
                gaps[g].1 - 1,
            ) by {
                if g < earlier.len() {
                    assert(gaps[g] == earlier[g]);
                }
            }
        }
        place = above;
    }
    gaps
}

/// Where the two ends of a gap are published: a number below it and a number above it, with no
/// key between the two.
pub struct KeyGap {
    pub below: Arc<BoundarySlot>,
    pub above: Arc<BoundarySlot>,
    pub ends: Ghost<(int, int)>,
}

impl KeyGap {
    /// Whether each slot is for its end and for nothing else, and none of `keys` is between
    /// the ends.
    pub open spec fn is_of(&self, keys: KeySet) -> bool {
        &&& self.below.value_type() == Type::Int32
        &&& self.above.value_type() == Type::Int32
        &&& forall|value: Value| #[trigger]
            self.below.allows(value) == (value == Value::Integer(self.ends@.0))
        &&& forall|value: Value| #[trigger]
            self.above.allows(value) == (value == Value::Integer(self.ends@.1))
        &&& has_no_key_from(keys, self.ends@.0 + 1, self.ends@.1 - 1)
    }
}

/// Publishes `number` in `slot`. The value is in memory of `allocator`, and for as long as the
/// slot has it, the whole piece of the ring that the allocator took it from stays taken: all
/// numbers of one filter come from one allocator.
fn publish_number(slot: &BoundarySlot, number: i32, allocator: &mut SlabAllocator) -> (result:
    Result<(), UnaryError>)
    requires
        slot.value_type() == Type::Int32,
        slot.allows(Value::Integer(number as int)),
{
    let mut builder = ColumnBuilder::<i32>::new(allocator, 1);
    builder.push(allocator, Some(number))?;
    let column = builder.finish();
    assert(column.values() =~= seq![Value::Integer(number as int)]);
    slot.publish_value(column);
    Ok(())
}

/// The gaps of `allowed` that `find_gaps` finds, each with its two ends published. If there is
/// a gap, only a worker can call it, because the numbers are in memory of its ring: one piece
/// of it for all gaps.
pub fn publish_gaps(allowed: &AllowedKeys, keys: Ghost<KeySet>) -> (result: Result<
    Vec<KeyGap>,
    UnaryError,
>)
    requires
        allowed.are_keys(keys@),
    ensures
        result matches Ok(gaps) ==> forall|g: int|
            0 <= g < gaps.len() ==> (#[trigger] gaps[g]).is_of(keys@),
{
    let found = find_gaps(allowed, keys);
    let mut gaps: Vec<KeyGap> = Vec::with_capacity(found.len());
    if found.len() == 0 {
        return Ok(gaps);
    }
    let mut allocator = SlabAllocator::new(false);
    for g in 0..found.len()
        invariant
            forall|g: int|
                0 <= g < found.len() ==> has_no_key_from(
                    keys@,
                    (#[trigger] found[g]).0 + 1,
                    found[g].1 - 1,
                ),
            forall|other: int| 0 <= other < gaps.len() ==> (#[trigger] gaps[other]).is_of(keys@),
    {
        let (below_key, above_key) = found[g];
        let ghost ends = (below_key as int, above_key as int);
        let below = create_boundary_slot(
            Ghost(Type::Int32),
            Ghost(|value: Value| value == Value::Integer(ends.0)),
        );
        let above = create_boundary_slot(
            Ghost(Type::Int32),
            Ghost(|value: Value| value == Value::Integer(ends.1)),
        );
        publish_number(&below, below_key, &mut allocator)?;
        publish_number(&above, above_key, &mut allocator)?;
        let key_gap = KeyGap { below, above, ends: Ghost(ends) };
        assert(key_gap.is_of(keys@));
        let ghost earlier = gaps@;
        gaps.push(key_gap);
        assert forall|other: int| 0 <= other < gaps.len() implies (#[trigger] gaps[other]).is_of(
            keys@,
        ) by {
            if other < earlier.len() {
                assert(gaps[other] == earlier[other]);
            }
        }
    }
    Ok(gaps)
}

/// The predicate that rules out a row group whose values of `column` are all above the lower
/// end of `key_gap`.
spec fn compare_with_lower_end(column: usize, key_gap: KeyGap) -> DynamicScanPredicate {
    DynamicScanPredicate {
        column_idx: column,
        compare_type: planner::expression::CompareType::LessEqual,
        slot: key_gap.below,
    }
}

/// The predicate that rules out a row group whose values of `column` are all below the upper
/// end of `key_gap`.
spec fn compare_with_upper_end(column: usize, key_gap: KeyGap) -> DynamicScanPredicate {
    DynamicScanPredicate {
        column_idx: column,
        compare_type: planner::expression::CompareType::GreaterEqual,
        slot: key_gap.above,
    }
}

/// A row group that both predicates of a gap of a filter rule out holds no allowed key of that
/// filter: its values of the filter's column lie between the two ends of the gap.
proof fn row_group_in_gap_holds_no_key(
    selection: Selection,
    column: usize,
    key_gap: KeyGap,
    row_group: int,
    f: int,
)
    requires
        0 <= f < selection.key_sets.len(),
        0 <= row_group < selection.table.rows_by_row_group().len(),
        key_gap.is_of(selection.key_sets[f]),
        column == selection.columns[selection.filter_columns[f] as int],
        can_rule_out(
            compare_with_lower_end(column, key_gap),
            selection.table.rows_by_row_group()[row_group],
        ),
        can_rule_out(
            compare_with_upper_end(column, key_gap),
            selection.table.rows_by_row_group()[row_group],
        ),
    ensures
        selection.holds_no_key_of(row_group, f),
{
    let rows = selection.table.rows_by_row_group()[row_group];
    let keys = selection.key_sets[f];
    let below = compare_with_lower_end(column, key_gap);
    let above = compare_with_upper_end(column, key_gap);
    let low = choose|value: Value|
        {
            &&& value != Value::Null
            &&& #[trigger] below.slot.allows(value)
            &&& forall|i: int|
                0 <= i < rows.len() ==> evaluate(condition_with(below, value), #[trigger] rows[i])
                    != Value::Boolean(true)
        };
    let high = choose|value: Value|
        {
            &&& value != Value::Null
            &&& #[trigger] above.slot.allows(value)
            &&& forall|i: int|
                0 <= i < rows.len() ==> evaluate(condition_with(above, value), #[trigger] rows[i])
                    != Value::Boolean(true)
        };
    assert(low == Value::Integer(key_gap.ends@.0));
    assert(high == Value::Integer(key_gap.ends@.1));
    assert forall|i: int| 0 <= i < rows.len() implies !is_allowed_key(
        keys,
        (#[trigger] rows[i])[column as int],
    ) by {
        let row = rows[i];
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(condition_with(below, low), row) == compare(
            row[column as int],
            name_comparison(below.compare_type),
            low,
        ));
        assert(evaluate(condition_with(above, high), row) == compare(
            row[column as int],
            name_comparison(above.compare_type),
            high,
        ));
        if is_allowed_key(keys, row[column as int]) {
            let key = row[column as int]->Integer_0;
            assert(keys(key as i32 as int));
            assert(key_gap.ends@.0 < key < key_gap.ends@.1);
            assert(false);
        }
    }
}

/// Whether `filter` only leaves out row groups of `table` that `predicate` rules out.
spec fn rules_out_with(
    filter: RowGroupFilter,
    table: ParquetTable,
    predicate: DynamicScanPredicate,
) -> bool {
    forall|row_group: int|
        0 <= row_group < table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
            table.row_group(row_group),
        ) ==> can_rule_out(predicate, table.rows_by_row_group()[row_group])
}

/// The two filters of one gap: a row group that both leave out lies inside the gap.
struct GapFilter {
    below: RowGroupFilter,
    above: RowGroupFilter,
    /// Which gap of its filter it is.
    gap: Ghost<int>,
}

impl GapFilter {
    /// Whether the two filters compare `column` of the table with the ends of one of `gaps`.
    spec fn is_of(self, table: ParquetTable, column: usize, gaps: Seq<KeyGap>) -> bool {
        let gap = self.gap@;
        &&& 0 <= gap < gaps.len()
        &&& rules_out_with(self.below, table, compare_with_lower_end(column, gaps[gap]))
        &&& rules_out_with(self.above, table, compare_with_upper_end(column, gaps[gap]))
    }
}

/// Whether both filters of one gap of one filter say that `row_group` does not have to be
/// read.
spec fn is_in_a_gap(gap_filters: Seq<Vec<GapFilter>>, row_group: RowGroupMetadata) -> bool {
    exists|f: int, g: int|
        0 <= f < gap_filters.len() && 0 <= g < gap_filters[f].len() && (
        #[trigger] gap_filters[f][g]).below.can_leave_out(row_group)
            && gap_filters[f][g].above.can_leave_out(row_group)
}

/// Whether one of the filters says that `row_group` does not have to be read: the one of the
/// ranges, or both of one gap.
spec fn is_left_out(
    range_filter: Option<RowGroupFilter>,
    gap_filters: Seq<Vec<GapFilter>>,
    row_group: RowGroupMetadata,
) -> bool {
    ||| range_filter matches Some(filter) && filter.can_leave_out(row_group)
    ||| is_in_a_gap(gap_filters, row_group)
}

/// The gap of `gaps` that `row_group` lies in, if the filters tell. The lower ends of the gaps
/// rise, so the last gap whose lower end is below the row group is the only one it can be in,
/// and that one is found by halving.
fn find_gap_of_row_group(gaps: &Vec<GapFilter>, row_group: &RowGroupMetadata) -> (found: Option<
    usize,
>)
    ensures
        found matches Some(g) ==> g < gaps.len() && gaps[g as int].below.can_leave_out(*row_group)
            && gaps[g as int].above.can_leave_out(*row_group),
{
    if gaps.len() == 0 || gaps[0].below.keeps(row_group) {
        return None;
    }
    let mut low: usize = 0;
    let mut high: usize = gaps.len();
    while high - low > 1
        invariant
            low < high <= gaps.len(),
            gaps[low as int].below.can_leave_out(*row_group),
        decreases high - low,
    {
        let middle = low + (high - low) / 2;
        if gaps[middle].below.keeps(row_group) {
            high = middle;
        } else {
            low = middle;
        }
    }
    if gaps[low].above.keeps(row_group) {
        None
    } else {
        Some(low)
    }
}

/// Whether `row_group` has to be read, as far as the filters tell.
fn keeps_row_group(
    range_filter: &Option<RowGroupFilter>,
    gap_filters: &Vec<Vec<GapFilter>>,
    row_group: &RowGroupMetadata,
) -> (is_kept: bool)
    ensures
        !is_kept ==> is_left_out(*range_filter, gap_filters@, *row_group),
{
    if let Some(filter) = range_filter {
        if !filter.keeps(row_group) {
            return false;
        }
    }
    for f in 0..gap_filters.len() {
        if let Some(g) = find_gap_of_row_group(&gap_filters[f], row_group) {
            assert(gap_filters@[f as int][g as int].below.can_leave_out(*row_group));
            return false;
        }
    }
    true
}

/// The filters of the gaps of one filter, in the order of the gaps.
fn create_gap_filters(
    table: &ParquetTable,
    column: usize,
    gaps: &Vec<KeyGap>,
    keys: Ghost<KeySet>,
) -> (gap_filters: Vec<GapFilter>)
    requires
        column < table.column_types().len(),
        table.column_types()[column as int] == Type::Int32,
        forall|g: int| 0 <= g < gaps.len() ==> (#[trigger] gaps[g]).is_of(keys@),
    ensures
        forall|g: int|
            0 <= g < gap_filters.len() ==> (#[trigger] gap_filters[g]).is_of(*table, column, gaps@),
{
    let mut gap_filters: Vec<GapFilter> = Vec::with_capacity(gaps.len());
    for gap in 0..gaps.len()
        invariant
            column < table.column_types().len(),
            table.column_types()[column as int] == Type::Int32,
            forall|g: int| 0 <= g < gaps.len() ==> (#[trigger] gaps[g]).is_of(keys@),
            forall|g: int|
                0 <= g < gap_filters.len() ==> (#[trigger] gap_filters[g]).is_of(
                    *table,
                    column,
                    gaps@,
                ),
    {
        let key_gap = &gaps[gap];
        assert(key_gap.is_of(keys@));
        let lower_end = vec![
            DynamicScanPredicate {
                column_idx: column,
                compare_type: planner::expression::CompareType::LessEqual,
                slot: key_gap.below.clone(),
            },
        ];
        let upper_end = vec![
            DynamicScanPredicate {
                column_idx: column,
                compare_type: planner::expression::CompareType::GreaterEqual,
                slot: key_gap.above.clone(),
            },
        ];
        assert(lower_end@[0] == compare_with_lower_end(column, *key_gap));
        assert(upper_end@[0] == compare_with_upper_end(column, *key_gap));
        let below = table.build_row_group_filter(lower_end);
        let above = table.build_row_group_filter(upper_end);
        if let (Some(below), Some(above)) = (below, above) {
            let ghost earlier = gap_filters@;
            let gap_filter = GapFilter { below, above, gap: Ghost(gap as int) };
            assert(gap_filter.is_of(*table, column, gaps@));
            gap_filters.push(gap_filter);
            assert forall|g: int| 0 <= g < gap_filters.len() implies (#[trigger] gap_filters[g]).is_of(
                *table,
                column,
                gaps@,
            ) by {
                if g < earlier.len() {
                    assert(gap_filters[g] == earlier[g]);
                }
            }
        }
    }
    gap_filters
}

/// A filter that leaves out the row groups of `table` that `range_filter` leaves out, and also
/// a row group whose values in the column of one of the filters of `selection` are all inside
/// one of the gaps of that filter. Filter `f` has the column `columns[f]` of the table and the
/// gaps `gaps[f]`, in rising order. Without a gap it is `range_filter` itself.
pub fn leave_out_row_groups_in_gaps(
    table: &ParquetTable,
    columns: &Vec<usize>,
    gaps: &Vec<Vec<KeyGap>>,
    range_filter: Option<RowGroupFilter>,
    selection: Ghost<Selection>,
) -> (filter: Option<RowGroupFilter>)
    requires
        selection@.table == *table,
        columns.len() == gaps.len() == selection@.key_sets.len(),
        forall|f: int|
            0 <= f < columns.len() ==> {
                &&& (#[trigger] columns[f]) == selection@.columns[selection@.filter_columns[f] as int]
                &&& columns[f] < table.column_types().len()
                &&& table.column_types()[columns[f] as int] == Type::Int32
            },
        forall|f: int, g: int|
            0 <= f < gaps.len() && 0 <= g < gaps[f].len() ==> (#[trigger] gaps[f][g]).is_of(
                selection@.key_sets[f],
            ),
        selection@.can_prune_with(range_filter),
    ensures
        selection@.can_prune_with(filter),
{
    let ghost selection = selection@;
    let mut has_gaps = false;
    let mut gap_filters: Vec<Vec<GapFilter>> = Vec::with_capacity(columns.len());
    for f in 0..columns.len()
        invariant
            columns.len() == gaps.len() == selection.key_sets.len(),
            forall|f: int|
                0 <= f < columns.len() ==> {
                    &&& (#[trigger] columns[f]) < table.column_types().len()
                    &&& table.column_types()[columns[f] as int] == Type::Int32
                },
            forall|f: int, g: int|
                0 <= f < gaps.len() && 0 <= g < gaps[f].len() ==> (#[trigger] gaps[f][g]).is_of(
                    selection.key_sets[f],
                ),
            gap_filters.len() == f,
            forall|other: int, g: int|
                0 <= other < f && 0 <= g < gap_filters[other].len() ==> (
                #[trigger] gap_filters[other][g]).is_of(*table, columns[other], gaps[other]@),
    {
        assert forall|g: int| 0 <= g < gaps[f as int].len() implies (#[trigger] gaps[f as int][g]).is_of(
            selection.key_sets[f as int],
        ) by {}
        let of_filter = create_gap_filters(
            table,
            columns[f],
            &gaps[f],
            Ghost(selection.key_sets[f as int]),
        );
        if of_filter.len() > 0 {
            has_gaps = true;
        }
        gap_filters.push(of_filter);
    }
    if !has_gaps {
        return range_filter;
    }
    let ghost ranges_only = range_filter;
    let ghost all_gap_filters = gap_filters@;
    let keeps = move |row_group: &RowGroupMetadata| -> (is_kept: bool)
        ensures
            !is_kept ==> is_left_out(range_filter, gap_filters@, *row_group),
        { keeps_row_group(&range_filter, &gap_filters, row_group) };
    let filter = RowGroupFilter::new(keeps);
    proof {
        let row_groups = table.rows_by_row_group();
        assert forall|row_group: int|
            0 <= row_group < row_groups.len() && #[trigger] filter.can_leave_out(
                table.row_group(row_group),
            ) implies selection.holds_no_key_of_a_filter(row_group) by {
            let metadata = table.row_group(row_group);
            assert(keeps.ensures((&metadata,), false));
            assert(is_left_out(ranges_only, all_gap_filters, metadata));
            if ranges_only matches Some(outside) && outside.can_leave_out(metadata) {
                assert(selection.can_prune_with(ranges_only));
            } else {
                let (f, g) = choose|f: int, g: int|
                    0 <= f < all_gap_filters.len() && 0 <= g < all_gap_filters[f].len() && (
                    #[trigger] all_gap_filters[f][g]).below.can_leave_out(metadata)
                        && all_gap_filters[f][g].above.can_leave_out(metadata);
                assert(all_gap_filters[f][g].is_of(*table, columns[f], gaps[f]@));
                let gap = all_gap_filters[f][g].gap@;
                assert(gaps[f][gap].is_of(selection.key_sets[f]));
                assert(columns[f] == selection.columns[selection.filter_columns[f] as int]);
                row_group_in_gap_holds_no_key(selection, columns[f], gaps[f][gap], row_group, f);
                assert(selection.holds_no_key_of(row_group, f));
            }
        }
    }
    Some(filter)
}

} // verus!
