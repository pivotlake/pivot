//! Row groups that a selective scan does not have to decode: those in which no row can hold an
//! allowed key of its first filter, as far as the smallest and the largest value of the column
//! in the row group tell.
//!
//! The plan creates a `KeyRange`, two slots for the smallest and the largest allowed key, and
//! the filter of row groups that reads them (`leave_out_row_groups_without_keys`). The keys are
//! only known while the query runs: whoever makes the `AllowedKeys` publishes their range with
//! `KeyRange::publish` before it creates the operator that scans.

use super::page_select_rows::{
    AllowedKeys, KeySet, MOST_WORDS_WITH_KEYS, is_allowed_key, leaves_out_only_without_keys,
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

    /// Publishes the smallest key of `allowed`, and the key of its last flag, which no key is
    /// above. If there is no key, it publishes a range that no number is in.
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
                let word_count = allowed.flags.words.len();
                let last_key = if word_count > MOST_WORDS_WITH_KEYS {
                    i32::MAX as i64
                } else {
                    first_key + word_count as i64 * 64 - 1
                };
                highest = if last_key > i32::MAX as i64 {
                    i32::MAX
                } else {
                    last_key as i32
                };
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

} // verus!
