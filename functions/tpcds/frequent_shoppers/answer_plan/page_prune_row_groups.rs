//! Row groups that a selective scan does not have to decode: those in which no row can hold an
//! allowed key of one of its filters, as far as the smallest and the largest value of the
//! filter's column in the row group tell.
//!
//! The plan creates a `KeyRange` for a filter, two slots for the smallest and the largest
//! allowed key, and the filter of row groups that reads them: `leave_out_row_groups_without_keys`
//! for one filter, `leave_out_row_groups_without_a_key` for all filters of a selection. The keys
//! are only known while the query runs: whoever makes the `AllowedKeys` publishes their range
//! with `KeyRange::publish` before it creates the operator that scans.

use super::page_select_rows::{
    AllowedKeys, KeySet, MOST_WORDS_WITH_KEYS, Selection, is_allowed_key,
    leaves_out_only_without_keys,
};
use dispatch::{BoundarySlot, UnaryError};
use parquet_engine::{ParquetTable, RowGroupFilter};
use planner::catalog::DynamicScanPredicate;
use planner::types::Type;
use sql_semantics::pipeline::batch::ColumnValues;
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::{ValueSlot, can_be_published, create_boundary_slot};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::row_group_filter::{
    LeavesOutRowGroups, can_rule_out, condition_with, name_comparison,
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

} // verus!
