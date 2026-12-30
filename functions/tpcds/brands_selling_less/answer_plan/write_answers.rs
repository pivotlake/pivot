//! Writes the rows of a worker from the sums of its groups: one for the ids of each slot that
//! has details in both years and sold less in the later one. These are the rows that the plan
//! makes of the details of the worker.

use super::answer_columns::{AnswerColumns, amount_of, answer_row, count_of};
use super::answers::{
    answer_of, are_ids, details_of_group, find_ratio, has_answer, is_answer, is_below,
    sums_of_group,
};
use super::chunk_rows::sources_of;
use super::detail_sums::{DetailSums, GroupSum, is_sum_of};
use super::entries::EntryChunk;
use super::kit_scalar::{ExecNumberType, calculate_values, cast_value, compare_values};
use super::kit_value::ExecValue;
use super::plan_parts::sums_of_details;
use super::row_sets::row_of_one_item_is_there_once;
use super::slot_table::{MAX_SLOT_COUNT, SlotTable, have_different_ids};
use super::sources::{Query, details_of};
use super::sum_sales::{
    ids_of_group, is_summed, other_ids_have_no_details, slot_group_is_summed, year_of_group,
};
use super::tables::Ids;
use dispatch::UnaryError;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::evaluate_aggregates;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sums of a group are what the plan calculates for its rows.
proof fn sums_are_the_values(group_sum: GroupSum, rows: Rows)
    requires
        is_sum_of(group_sum, rows),
    ensures
        evaluate_aggregates(sums_of_details(), rows) == seq![
            count_of(group_sum),
            amount_of(group_sum),
        ],
{
    assert(evaluate_aggregates(sums_of_details(), rows) =~= seq![
        count_of(group_sum),
        amount_of(group_sum),
    ]);
}

/// Whether the plan returns a row for four ids, and which, going by the sums of both years.
proof fn slot_answer_is_of_sums(
    details: Rows,
    later: Value,
    earlier: Value,
    bound: Value,
    ids: Seq<Value>,
    now: GroupSum,
    before: GroupSum,
)
    requires
        are_ids(ids),
        later is Integer,
        is_sum_of(now, details_of_group(details, later, ids)),
        is_sum_of(before, details_of_group(details, earlier, ids)),
    ensures
        has_answer(details, later, earlier, bound, ids) == (now.has_details && before.has_details
            && is_below(find_ratio(count_of(now), count_of(before)), bound)),
        answer_of(details, later, earlier, ids) == answer_row(later, earlier, ids, now, before),
{
    sums_are_the_values(now, details_of_group(details, later, ids));
    sums_are_the_values(before, details_of_group(details, earlier, ids));
    assert(sums_of_group(details, later, ids)[0] == count_of(now));
    assert(sums_of_group(details, earlier, ids)[0] == count_of(before));
    assert(answer_of(details, later, earlier, ids) =~= answer_row(later, earlier, ids, now, before));
}

/// The row that the plan returns for four ids has them.
proof fn answer_has_its_ids(details: Rows, later: Value, earlier: Value, ids: Seq<Value>)
    requires
        ids.len() == 4,
    ensures
        answer_of(details, later, earlier, ids).subrange(2, 6) == ids,
{
    assert(answer_of(details, later, earlier, ids).subrange(2, 6) =~= ids);
}

/// The row that the plan returns for some ids, if it returns one.
pub open spec fn answer_of_ids(details: Rows, later: Value, earlier: Value, bound: Value) -> spec_fn(
    Ids,
) -> Rows {
    |ids: Ids|
        if has_answer(details, later, earlier, bound, ids.values()) {
            Multiset::<Row>::empty().insert(answer_of(details, later, earlier, ids.values()))
        } else {
            Multiset::<Row>::empty()
        }
}

/// The rows of all slots.
pub open spec fn slot_answers(query: Query, chunks: Seq<EntryChunk>, slot_ids: Seq<Ids>) -> Rows {
    rows_of_items(
        slot_ids,
        answer_of_ids(
            details_of(query, sources_of(chunks)),
            query.wanted.years[0],
            query.wanted.years[1],
            query.bound,
        ),
    )
}

/// Two slots do not have the same row.
proof fn slots_have_different_answers(
    details: Rows,
    later: Value,
    earlier: Value,
    bound: Value,
    slot_ids: Seq<Ids>,
    row: Row,
    slot: int,
    other: int,
)
    requires
        have_different_ids(slot_ids),
        0 <= slot < other < slot_ids.len(),
    ensures
        !(answer_of_ids(details, later, earlier, bound)(slot_ids[slot]).count(row) > 0
            && answer_of_ids(details, later, earlier, bound)(slot_ids[other]).count(row) > 0),
{
    let (ids, other_ids) = (slot_ids[slot], slot_ids[other]);
    answer_has_its_ids(details, later, earlier, ids.values());
    answer_has_its_ids(details, later, earlier, other_ids.values());
    ids.differs_from_other_ids(other_ids);
}

/// The rows of all slots are the rows that the plan makes of the details in the chunks.
pub proof fn slot_answers_are_the_answers(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
    row: Row,
)
    requires
        is_summed(sums, query, chunks, slot_ids),
    ensures
        slot_answers(query, chunks, slot_ids).count(row) == if is_answer(
            details_of(query, sources_of(chunks)),
            query.wanted.years[0],
            query.wanted.years[1],
            query.bound,
            row,
        ) {
            1nat
        } else {
            0
        },
{
    let details = details_of(query, sources_of(chunks));
    let (later, earlier, bound) = (query.wanted.years[0], query.wanted.years[1], query.bound);
    let answer_of_slot = answer_of_ids(details, later, earlier, bound);
    assert forall|i: int, j: int| 0 <= i < j < slot_ids.len() implies !(answer_of_slot(
        #[trigger] slot_ids[i],
    ).count(row) > 0 && answer_of_slot(#[trigger] slot_ids[j]).count(row) > 0) by {
        slots_have_different_answers(details, later, earlier, bound, slot_ids, row, i, j);
    }
    row_of_one_item_is_there_once(slot_ids, answer_of_slot, row);
    let ids = row.subrange(2, 6);
    if is_answer(details, later, earlier, bound, row) {
        if forall|slot: int| 0 <= slot < slot_ids.len() ==> (#[trigger] slot_ids[slot]).values() != ids {
            other_ids_have_no_details(sums, query, chunks, slot_ids, 0, ids);
        }
        let slot = choose|slot: int|
            0 <= slot < slot_ids.len() && (#[trigger] slot_ids[slot]).values() == ids;
        assert(answer_of_slot(slot_ids[slot]).count(row) > 0);
    }
    if exists|i: int| 0 <= i < slot_ids.len() && answer_of_slot(#[trigger] slot_ids[i]).count(row) > 0 {
        let i = choose|i: int|
            0 <= i < slot_ids.len() && answer_of_slot(#[trigger] slot_ids[i]).count(row) > 0;
        answer_has_its_ids(details, later, earlier, slot_ids[i].values());
    }
}

/// Whether the quantity of the later year, divided by that of the earlier one as the plan
/// divides them, is below the bound. Fails if a quantity has more digits than the decimal that
/// the plan casts it to.
fn sells_less(now: &GroupSum, before: &GroupSum, bound: f64) -> (result: Result<bool, UnaryError>)
    ensures
        result matches Ok(is_less) ==> is_less == is_below(
            find_ratio(count_of(*now), count_of(*before)),
            Value::Float(bound),
        ),
{
    let count_now = if now.has_count {
        ExecValue::Integer(now.count as i128)
    } else {
        ExecValue::Null
    };
    let count_before = if before.has_count {
        ExecValue::Integer(before.count as i128)
    } else {
        ExecValue::Null
    };
    let decimals = ExecNumberType::Decimal { precision: 17, scale: 2 };
    let float_now = cast_value(cast_value(count_now, decimals)?, ExecNumberType::Double)?;
    let float_before = cast_value(cast_value(count_before, decimals)?, ExecNumberType::Double)?;
    let ratio = calculate_values(
        float_now,
        &ArithmeticOperator::Divide,
        float_before,
        ExecNumberType::Double,
    )?;
    let is_less = compare_values(ratio, CompareType::Less, ExecValue::Float(bound))?;
    Ok(is_less.is_true())
}

/// Writes the row of each slot that has one. Fails as `sells_less` does, or if pivot has no
/// memory left.
pub fn write_answers(
    sums: &DetailSums,
    slots: &SlotTable,
    later: i32,
    earlier: i32,
    bound: f64,
    allocator: &mut SlabAllocator,
    Ghost(query): Ghost<Query>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<AnswerColumns, UnaryError>)
    requires
        is_summed(*sums, query, chunks, slots.ids()),
        slots.ids().len() <= MAX_SLOT_COUNT,
        query.wanted.years[0] == Value::Integer(later as int),
        query.wanted.years[1] == Value::Integer(earlier as int),
        query.bound == Value::Float(bound),
    ensures
        result matches Ok(columns) ==> columns.is_right() && columns.rows().to_multiset()
            == slot_answers(query, chunks, slots.ids()),
{
    let ghost slot_ids = slots.ids();
    let ghost details = details_of(query, sources_of(chunks));
    let ghost (later_value, earlier_value) = (query.wanted.years[0], query.wanted.years[1]);
    let ghost answer_of_slot = answer_of_ids(details, later_value, earlier_value, query.bound);
    let slot_count = slots.count_slots();
    let mut columns = AnswerColumns::new(allocator, slot_count);
    assert(slot_ids.take(0) =~= Seq::<Ids>::empty());
    for slot in 0..slot_count
        invariant
            is_summed(*sums, query, chunks, slot_ids),
            slot_ids == slots.ids(),
            slot_count == slot_ids.len(),
            slot_count <= MAX_SLOT_COUNT,
            details == details_of(query, sources_of(chunks)),
            later_value == Value::Integer(later as int),
            earlier_value == Value::Integer(earlier as int),
            later_value == query.wanted.years[0],
            earlier_value == query.wanted.years[1],
            query.bound == Value::Float(bound),
            answer_of_slot == answer_of_ids(details, later_value, earlier_value, query.bound),
            columns.is_right(),
            columns.room() == slot_count,
            columns.rows().len() <= slot,
            columns.rows().to_multiset() == rows_of_items(slot_ids.take(slot as int), answer_of_slot),
    {
        let ids = slots.read_ids(slot);
        let now = sums.read_sum(2 * slot);
        let before = sums.read_sum(2 * slot + 1);
        proof {
            slot_group_is_summed(*sums, query, chunks, slot_ids, 2 * slot);
            slot_group_is_summed(*sums, query, chunks, slot_ids, 2 * slot + 1);
            sums.group_has_its_rows(2 * slot, Seq::empty());
            sums.group_has_its_rows(2 * slot + 1, Seq::empty());
            assert(year_of_group(query, 2 * slot) == later_value);
            assert(year_of_group(query, 2 * slot + 1) == earlier_value);
            assert(ids_of_group(slot_ids, 2 * slot) == ids.values());
            assert(ids_of_group(slot_ids, 2 * slot + 1) == ids.values());
            ids.differs_from_other_ids(ids);
            slot_answer_is_of_sums(
                details,
                later_value,
                earlier_value,
                query.bound,
                ids.values(),
                now,
                before,
            );
            assert(slot_ids.take(slot + 1).drop_last() =~= slot_ids.take(slot as int));
            assert(slot_ids.take(slot + 1).last() == ids);
        }
        let ghost rows_before = columns.rows();
        if now.has_details && before.has_details && sells_less(&now, &before, bound)? {
            columns.add(allocator, later, earlier, ids, &now, &before)?;
            proof {
                assert(columns.rows().to_multiset() =~= rows_before.to_multiset().add(
                    answer_of_slot(ids),
                ));
            }
        } else {
            proof {
                assert(rows_before.to_multiset().add(answer_of_slot(ids))
                    =~= rows_before.to_multiset());
            }
        }
    }
    assert(slot_ids.take(slot_count as int) =~= slot_ids);
    Ok(columns)
}

} // verus!
