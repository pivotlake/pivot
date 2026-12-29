//! The details of one sale: one for each return of its order and its item, or one without a
//! return if there is none.

use super::detail_sums::{Detail, DetailSums, is_row_function};
use super::details::{
    amount_numbers, are_same, detail_of, has_return, is_detail_of, is_return_of,
};
use super::entries::{Entry, amount_or_null, is_entry_of, number_or_null};
use super::kind_details::dated_of;
use super::plan_parts::int32_numbers;
use super::returned::{
    ReturnList, Returned, hash_of_order, hash_order, is_returned_of, is_row_of_returned,
    returns_are_joined_by_order_and_item,
};
use super::slot_table::have_different_ids;
use super::sources::{Query, Sources, are_typed, details_of, sale_detail_is_among_all};
use super::tables::Ids;
use super::wanted::is_item_with;
use dispatch::UnaryError;
use sql_semantics::examples::hash_index::is_last_with_hash;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::number::{ArithmeticOperator, calculate, wrap_around};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse;
use vstd::arithmetic::power::lemma_pow0;
use vstd::prelude::*;

verus! {

/// The row that the plan has for a detail, whose group is twice the slot of its ids, plus one
/// if it is of the earlier year.
pub open spec fn detail_row(slot_ids: Seq<Ids>, years: Seq<Value>) -> spec_fn(Detail) -> Row {
    |detail: Detail|
        {
            let ids = slot_ids[detail.group as int / 2].values();
            seq![
                years[detail.group as int % 2],
                ids[0],
                ids[1],
                ids[2],
                ids[3],
                detail.count_value(),
                detail.amount_value(),
            ]
        }
}

/// Details of other groups have other rows.
pub proof fn detail_rows_differ(slot_ids: Seq<Ids>, years: Seq<Value>)
    requires
        have_different_ids(slot_ids),
        years.len() == 2,
        years[0] != years[1],
    ensures
        is_row_function(detail_row(slot_ids, years), 2 * slot_ids.len() as int),
{
    let row_of = detail_row(slot_ids, years);
    assert forall|detail: Detail, other: Detail|
        detail.group < 2 * slot_ids.len() && other.group < 2 * slot_ids.len() && #[trigger] row_of(
            detail,
        ) == #[trigger] row_of(other) implies detail.group == other.group by {
        let (slot, other_slot) = (detail.group as int / 2, other.group as int / 2);
        let (ids, other_ids) = (slot_ids[slot], slot_ids[other_slot]);
        let (row, other_row) = (row_of(detail), row_of(other));
        assert(row[0] == years[detail.group as int % 2]);
        assert(other_row[0] == years[other.group as int % 2]);
        assert(row[1] == ids.values()[0] && row[2] == ids.values()[1] && row[3] == ids.values()[2]
            && row[4] == ids.values()[3]);
        assert(other_row[1] == other_ids.values()[0] && other_row[2] == other_ids.values()[1]
            && other_row[3] == other_ids.values()[2] && other_row[4] == other_ids.values()[3]);
        assert(ids.values() =~= other_ids.values());
        ids.differs_from_other_ids(other_ids);
        if slot != other_slot {
            if slot < other_slot {
                assert(slot_ids[slot] != slot_ids[other_slot]);
            } else {
                assert(slot_ids[other_slot] != slot_ids[slot]);
            }
        }
    }
}

/// `left - right` as pivot calculates it for whole numbers of 32 bits: past the largest, it
/// starts over at the smallest.
#[inline(always)]
fn subtract_wrapping(left: i32, right: i32) -> (difference: i32)
    ensures
        difference == wrap_around(left - right, i32::MIN as int, i32::MAX as int),
{
    let exact = left as i64 - right as i64;
    let wrapped = if exact > i32::MAX as i64 {
        exact - 0x1_0000_0000
    } else if exact < i32::MIN as i64 {
        exact + 0x1_0000_0000
    } else {
        exact
    };
    proof {
        let offset = exact - i32::MIN as int;
        let turns: int = if exact > i32::MAX as i64 {
            1
        } else if exact < i32::MIN as i64 {
            -1
        } else {
            0
        };
        lemma_fundamental_div_mod_converse(offset, 0x1_0000_0000, turns, wrapped - i32::MIN as int);
    }
    wrapped as i32
}

/// The detail of a sale of which this quantity and this amount count as returned. Fails if the
/// amount that is left is too large for 64 bits.
#[inline(always)]
fn make_detail(sale: &Entry, group: u32, returned_quantity: i32, returned_amount: i64) -> (result:
    Result<Detail, UnaryError>)
    ensures
        result matches Ok(detail) ==> {
            &&& detail.is_canonical()
            &&& detail.group == group
            &&& detail.count_value() == calculate(
                number_or_null(sale.has_quantity, sale.quantity as int),
                ArithmeticOperator::Subtract,
                Value::Integer(returned_quantity as int),
                int32_numbers(),
            )
            &&& detail.amount_value() == calculate(
                amount_or_null(sale.has_amount, sale.amount as int),
                ArithmeticOperator::Subtract,
                Value::Decimal { digits: returned_amount as int, scale: 2 },
                amount_numbers(),
            )
        },
{
    let (has_count, count) = if sale.has_quantity {
        (true, subtract_wrapping(sale.quantity, returned_quantity))
    } else {
        (false, 0)
    };
    let (has_amount, amount) = if sale.has_amount {
        let Some(amount) = sale.amount.checked_sub(returned_amount) else {
            return Err(create_error("an amount is too large"));
        };
        (true, amount)
    } else {
        (false, 0)
    };
    proof {
        lemma_pow0(10);
    }
    Ok(Detail { amount, group, count, has_count, has_amount })
}

/// A sale that details are made of, as the plan has it.
pub ghost struct SaleSource {
    pub query: Query,
    pub sources: Sources,
    /// The ids of each slot.
    pub slot_ids: Seq<Ids>,
    pub kind: int,
    /// What is read of the sale.
    pub row: Row,
    /// The group of its details.
    pub group: int,
}

impl SaleSource {
    pub open spec fn ids(self) -> Seq<Value> {
        self.slot_ids[self.group / 2].values()
    }

    pub open spec fn year(self) -> Value {
        self.query.wanted.years[self.group % 2]
    }

    /// The sale with its ids and its year.
    pub open spec fn dated(self) -> Row {
        dated_of(self.row, self.ids(), self.year())
    }

    /// The returns of sales of its kind.
    pub open spec fn returns(self) -> Rows {
        self.sources.returns[self.kind]
    }

    pub open spec fn no_quantity(self) -> Value {
        self.query.no_quantities[self.kind]
    }

    pub open spec fn no_amount(self) -> Value {
        self.query.no_amounts[self.kind]
    }

    /// The detail of the sale with a return that has these values.
    pub open spec fn detail_with(self, returned_quantity: Value, returned_amount: Value) -> Row {
        detail_of(
            self.dated(),
            returned_quantity,
            returned_amount,
            self.no_quantity(),
            self.no_amount(),
        )
    }

    /// Whether `row` is a detail of the sale.
    pub open spec fn has_detail(self, row: Row) -> bool {
        is_detail_of(row, self.dated(), self.returns(), self.no_quantity(), self.no_amount())
    }

    /// Whether this is the sale of an entry, and the sums are for groups of its slots.
    pub open spec fn is_of(self, sale: Entry, sums: DetailSums) -> bool {
        &&& 0 <= self.kind < 3
        &&& 0 <= self.group < sums.group_count()
        &&& sums.group_count() == 2 * self.slot_ids.len()
        &&& sums.row_function() == detail_row(self.slot_ids, self.query.wanted.years)
        &&& is_entry_of(sale, self.kind, self.row, self.query.wanted)
        &&& sale.year == self.group % 2
        &&& are_typed(self.query, self.sources)
        &&& self.sources.sales[self.kind].count(self.row) > 0
        &&& is_item_with(
            self.query.wanted.items,
            self.query.wanted.category,
            self.row[0],
            self.ids(),
        )
    }
}

/// Whether every detail that is held is a detail of the plan.
pub open spec fn are_known_details(sums: DetailSums, query: Query, sources: Sources) -> bool {
    forall|detail: Detail| #[trigger]
        sums.has(detail) ==> details_of(query, sources).count((sums.row_function())(detail)) > 0
}

/// Whether the sums hold every detail that `before` holds, for the same groups.
pub open spec fn holds_all_of(sums: DetailSums, before: DetailSums) -> bool {
    &&& sums.is_consistent()
    &&& sums.group_count() == before.group_count()
    &&& sums.row_function() == before.row_function()
    &&& forall|detail: Detail| #[trigger] before.has(detail) ==> sums.has(detail)
}

/// A row that is held stays held.
pub proof fn held_rows_stay(sums: DetailSums, before: DetailSums, row: Row)
    requires
        holds_all_of(sums, before),
        before.has_row(row),
    ensures
        sums.has_row(row),
{
    let detail = choose|detail: Detail| #[trigger]
        before.has(detail) && (before.row_function())(detail) == row;
    assert(sums.has(detail));
}

/// Adds the detail of a sale of which this quantity and this amount count as returned.
fn add_detail(
    sums: &mut DetailSums,
    allocator: &mut SlabAllocator,
    sale: &Entry,
    group: u32,
    returned_quantity: i32,
    returned_amount: i64,
    Ghost(source): Ghost<SaleSource>,
    Ghost(returned_values): Ghost<(Value, Value)>,
) -> (result: Result<(), UnaryError>)
    requires
        old(sums).is_consistent(),
        source.is_of(*sale, *old(sums)),
        group == source.group,
        are_known_details(*old(sums), source.query, source.sources),
        Value::Integer(returned_quantity as int) == if returned_values.0 != Value::Null {
            returned_values.0
        } else {
            source.no_quantity()
        },
        (Value::Decimal { digits: returned_amount as int, scale: 2 }) == if returned_values.1
            != Value::Null {
            returned_values.1
        } else {
            source.no_amount()
        },
        source.has_detail(source.detail_with(returned_values.0, returned_values.1)),
    ensures
        result is Ok ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), source.query, source.sources)
            &&& final(sums).has_row(source.detail_with(returned_values.0, returned_values.1))
        },
{
    let detail = make_detail(sale, group, returned_quantity, returned_amount)?;
    let ghost before = *sums;
    sums.add(allocator, detail)?;
    proof {
        let row = source.detail_with(returned_values.0, returned_values.1);
        let own_row = (sums.row_function())(detail);
        assert(own_row =~= row);
        assert(sums.has(detail));
        sale_detail_is_among_all(
            source.query,
            source.sources,
            source.kind,
            source.row,
            source.ids(),
            source.group % 2,
            row,
        );
        assert forall|other: Detail| #[trigger] sums.has(other) implies details_of(
            source.query,
            source.sources,
        ).count((sums.row_function())(other)) > 0 by {
            if other != detail {
                assert(before.has(other));
            }
        }
    }
    Ok(())
}

/// Whether a return from `start` on is of the order and the item of a sale.
pub open spec fn has_match_from(entries: Seq<Returned>, start: int, kind: int, sale: Entry) -> bool {
    exists|i: int| start <= i < entries.len() && is_returned_of(#[trigger] entries[i], kind, sale)
}

/// Whether the sums hold the detail of a sale with each return from `start` on that is of its
/// order and its item.
pub open spec fn has_details_of_matches_from(
    sums: DetailSums,
    return_list: ReturnList,
    start: int,
    source: SaleSource,
    sale: Entry,
) -> bool {
    forall|i: int|
        start <= i < return_list.entries@.len() && is_returned_of(
            #[trigger] return_list.entries@[i],
            source.kind,
            sale,
        ) ==> sums.has_row(source.detail_with(return_list.rows@[i][2], return_list.rows@[i][3]))
}

/// A return of the list that is of the order and the item of a sale is a return that the plan
/// joins with it.
proof fn match_is_a_return(return_list: ReturnList, i: int, source: SaleSource, sale: Entry)
    requires
        return_list.lists_returns_of_item(source.sources.returns, sale.item as int),
        0 <= source.kind < 3,
        is_entry_of(sale, source.kind, source.row, source.query.wanted),
        0 <= i < return_list.entries@.len(),
        is_returned_of(return_list.entries@[i], source.kind, sale),
    ensures
        source.returns().count(return_list.rows@[i]) > 0,
        is_return_of(source.dated(), return_list.rows@[i]),
        has_return(source.dated(), source.returns()),
        source.has_detail(source.detail_with(return_list.rows@[i][2], return_list.rows@[i][3])),
{
    returns_are_joined_by_order_and_item(
        return_list.entries@[i],
        return_list.rows@[i],
        sale,
        source.kind,
        source.row,
        source.query.wanted,
        source.ids(),
        source.year(),
    );
    assert(source.sources.returns[return_list.entries@[i].kind as int].count(return_list.rows@[i]) > 0);
}

/// A return that the plan joins with a sale is in the list, and is of its order and its item.
proof fn find_match_of_return(
    return_list: ReturnList,
    source: SaleSource,
    sale: Entry,
    returned_row: Row,
) -> (i: int)
    requires
        return_list.lists_returns_of_item(source.sources.returns, sale.item as int),
        0 <= source.kind < 3,
        is_entry_of(sale, source.kind, source.row, source.query.wanted),
        source.returns().count(returned_row) > 0,
        is_return_of(source.dated(), returned_row),
    ensures
        0 <= i < return_list.entries@.len(),
        is_returned_of(return_list.entries@[i], source.kind, sale),
        return_list.rows@[i] == returned_row,
{
    assert(source.dated()[0] == Value::Integer(sale.item as int));
    assert(are_same(Value::Integer(sale.item as int), returned_row[1]));
    assert(source.sources.returns[source.kind].count(returned_row) > 0);
    assert(return_list.is_listed(source.kind, returned_row));
    let i = choose|i: int|
        0 <= i < return_list.entries@.len() && (#[trigger] return_list.entries@[i]).kind == source.kind
            && return_list.rows@[i] == returned_row;
    returns_are_joined_by_order_and_item(
        return_list.entries@[i],
        return_list.rows@[i],
        sale,
        source.kind,
        source.row,
        source.query.wanted,
        source.ids(),
        source.year(),
    );
    i
}

/// Whether the return at `place` is the last one before `end` with a hash.
spec fn is_last_before(return_list: ReturnList, hash: u64, place: int, end: int) -> bool {
    &&& 0 <= place < end <= return_list.entries@.len()
    &&& return_list.index.hashes()[place] == hash
    &&& forall|other: int| place < other < end ==> #[trigger] return_list.index.hashes()[other] != hash
}

/// A return of the order and the item of a sale has the hash of these.
proof fn match_has_the_hash(return_list: ReturnList, i: int, kind: int, sale: Entry)
    requires
        return_list.is_well_formed(),
        0 <= kind < 3,
        0 <= i < return_list.entries@.len(),
        is_returned_of(return_list.entries@[i], kind, sale),
    ensures
        return_list.index.hashes()[i] == hash_of_order(kind as u8, sale.order, sale.item),
{
}

/// Once the return at `place` is looked at, all returns from there on are.
proof fn one_more_return_is_looked_at(
    sums: DetailSums,
    before: DetailSums,
    return_list: ReturnList,
    place: int,
    end: int,
    source: SaleSource,
    sale: Entry,
)
    requires
        return_list.is_well_formed(),
        0 <= source.kind < 3,
        is_last_before(
            return_list,
            hash_of_order(source.kind as u8, sale.order, sale.item),
            place,
            end,
        ),
        holds_all_of(sums, before),
        has_details_of_matches_from(before, return_list, end, source, sale),
        is_returned_of(return_list.entries@[place], source.kind, sale) ==> sums.has_row(
            source.detail_with(return_list.rows@[place][2], return_list.rows@[place][3]),
        ),
    ensures
        has_details_of_matches_from(sums, return_list, place, source, sale),
        has_match_from(return_list.entries@, place, source.kind, sale) == (has_match_from(
            return_list.entries@,
            end,
            source.kind,
            sale,
        ) || is_returned_of(return_list.entries@[place], source.kind, sale)),
{
    let entries = return_list.entries@;
    assert forall|i: int|
        place <= i < entries.len() && is_returned_of(
            #[trigger] entries[i],
            source.kind,
            sale,
        ) implies sums.has_row(source.detail_with(return_list.rows@[i][2], return_list.rows@[i][3])) by {
        match_has_the_hash(return_list, i, source.kind, sale);
        if i >= end {
            held_rows_stay(
                sums,
                before,
                source.detail_with(return_list.rows@[i][2], return_list.rows@[i][3]),
            );
        }
    }
    if has_match_from(entries, place, source.kind, sale) {
        let i = choose|i: int|
            place <= i < entries.len() && is_returned_of(#[trigger] entries[i], source.kind, sale);
        match_has_the_hash(return_list, i, source.kind, sale);
        if i >= end {
            assert(has_match_from(entries, end, source.kind, sale));
        }
    }
    if has_match_from(entries, end, source.kind, sale) {
        let i = choose|i: int|
            end <= i < entries.len() && is_returned_of(#[trigger] entries[i], source.kind, sale);
        assert(has_match_from(entries, place, source.kind, sale));
    }
    if is_returned_of(entries[place], source.kind, sale) {
        assert(has_match_from(entries, place, source.kind, sale));
    }
}

/// If no return before `end` has the hash of a sale, the returns from `end` on are all that
/// matter.
proof fn no_return_is_left(
    sums: DetailSums,
    return_list: ReturnList,
    end: int,
    source: SaleSource,
    sale: Entry,
)
    requires
        return_list.is_well_formed(),
        0 <= source.kind < 3,
        0 <= end <= return_list.entries@.len(),
        forall|other: int|
            0 <= other < end ==> #[trigger] return_list.index.hashes()[other] != hash_of_order(
                source.kind as u8,
                sale.order,
                sale.item,
            ),
        has_details_of_matches_from(sums, return_list, end, source, sale),
    ensures
        has_details_of_matches_from(sums, return_list, 0, source, sale),
        has_match_from(return_list.entries@, 0, source.kind, sale) == has_match_from(
            return_list.entries@,
            end,
            source.kind,
            sale,
        ),
{
    let entries = return_list.entries@;
    assert forall|i: int|
        0 <= i < entries.len() && is_returned_of(
            #[trigger] entries[i],
            source.kind,
            sale,
        ) implies sums.has_row(source.detail_with(return_list.rows@[i][2], return_list.rows@[i][3])) by {
        match_has_the_hash(return_list, i, source.kind, sale);
    }
    if has_match_from(entries, 0, source.kind, sale) {
        let i = choose|i: int|
            0 <= i < entries.len() && is_returned_of(#[trigger] entries[i], source.kind, sale);
        match_has_the_hash(return_list, i, source.kind, sale);
        assert(has_match_from(entries, end, source.kind, sale));
    }
    if has_match_from(entries, end, source.kind, sale) {
        let i = choose|i: int|
            end <= i < entries.len() && is_returned_of(#[trigger] entries[i], source.kind, sale);
        assert(has_match_from(entries, 0, source.kind, sale));
    }
}

/// Adds the detail of a sale with the return at `place`, if that is of its order and its item,
/// and says whether it is.
fn add_detail_if_returned(
    sums: &mut DetailSums,
    return_list: &ReturnList,
    place: usize,
    allocator: &mut SlabAllocator,
    sale: &Entry,
    kind: usize,
    group: u32,
    no_quantity: i32,
    no_amount: i64,
    Ghost(source): Ghost<SaleSource>,
) -> (result: Result<bool, UnaryError>)
    requires
        old(sums).is_consistent(),
        source.is_of(*sale, *old(sums)),
        group == source.group,
        kind == source.kind,
        return_list.lists_returns_of_item(source.sources.returns, sale.item as int),
        place < return_list.entries@.len(),
        are_known_details(*old(sums), source.query, source.sources),
        source.no_quantity() == Value::Integer(no_quantity as int),
        source.no_amount() == (Value::Decimal { digits: no_amount as int, scale: 2 }),
    ensures
        result matches Ok(is_returned) ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), source.query, source.sources)
            &&& is_returned == is_returned_of(return_list.entries@[place as int], source.kind, *sale)
            &&& is_returned ==> final(sums).has_row(
                source.detail_with(
                    return_list.rows@[place as int][2],
                    return_list.rows@[place as int][3],
                ),
            )
        },
{
    let returned = return_list.entries[place];
    if !(sale.has_order && returned.kind as usize == kind && returned.order == sale.order
        && returned.item == sale.item) {
        return Ok(false);
    }
    let ghost row = return_list.rows@[place as int];
    let returned_quantity = if returned.has_quantity {
        returned.quantity
    } else {
        no_quantity
    };
    let returned_amount = if returned.has_amount {
        returned.amount
    } else {
        no_amount
    };
    proof {
        match_is_a_return(*return_list, place as int, source, *sale);
        assert(is_row_of_returned(returned, row));
    }
    add_detail(
        sums,
        allocator,
        sale,
        group,
        returned_quantity,
        returned_amount,
        Ghost(source),
        Ghost((row[2], row[3])),
    )?;
    Ok(true)
}

/// Adds the detail of a sale with each return of its order and its item, and says whether
/// there was one.
fn add_details_with_returns(
    sums: &mut DetailSums,
    return_list: &ReturnList,
    allocator: &mut SlabAllocator,
    sale: &Entry,
    kind: usize,
    group: u32,
    no_quantity: i32,
    no_amount: i64,
    Ghost(source): Ghost<SaleSource>,
) -> (result: Result<bool, UnaryError>)
    requires
        old(sums).is_consistent(),
        source.is_of(*sale, *old(sums)),
        group == source.group,
        kind == source.kind,
        return_list.lists_returns_of_item(source.sources.returns, sale.item as int),
        are_known_details(*old(sums), source.query, source.sources),
        source.no_quantity() == Value::Integer(no_quantity as int),
        source.no_amount() == (Value::Decimal { digits: no_amount as int, scale: 2 }),
    ensures
        result matches Ok(has_match) ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), source.query, source.sources)
            &&& has_match == has_match_from(return_list.entries@, 0, source.kind, *sale)
            &&& has_details_of_matches_from(*final(sums), *return_list, 0, source, *sale)
        },
{
    if !return_list.can_have_order(kind as u8, sale.order) {
        proof {
            assert forall|i: int| 0 <= i < return_list.entries@.len() implies !is_returned_of(
                #[trigger] return_list.entries@[i],
                source.kind,
                *sale,
            ) by {}
        }
        return Ok(false);
    }
    let hash = hash_order(kind as u8, sale.order, sale.item);
    let mut candidate = return_list.index.find_last(hash);
    let ghost mut end = return_list.entries@.len() as int;
    let mut has_match = false;
    while candidate.is_some()
        invariant
            source.is_of(*sale, *sums),
            group == source.group,
            kind == source.kind,
            return_list.lists_returns_of_item(source.sources.returns, sale.item as int),
            source.no_quantity() == Value::Integer(no_quantity as int),
            source.no_amount() == (Value::Decimal { digits: no_amount as int, scale: 2 }),
            holds_all_of(*sums, *old(sums)),
            are_known_details(*sums, source.query, source.sources),
            hash == hash_of_order(kind as u8, sale.order, sale.item),
            0 <= end <= return_list.entries@.len(),
            is_last_with_hash(candidate, return_list.index.hashes(), hash, end),
            has_match == has_match_from(return_list.entries@, end, source.kind, *sale),
            has_details_of_matches_from(*sums, *return_list, end, source, *sale),
        decreases end,
    {
        let place = candidate.unwrap();
        let ghost before = *sums;
        let is_returned = add_detail_if_returned(
            sums,
            return_list,
            place,
            allocator,
            sale,
            kind,
            group,
            no_quantity,
            no_amount,
            Ghost(source),
        )?;
        proof {
            assert(is_last_before(*return_list, hash, place as int, end));
            one_more_return_is_looked_at(*sums, before, *return_list, place as int, end, source, *sale);
            end = place as int;
        }
        has_match = has_match || is_returned;
        candidate = return_list.index.find_before(place, hash);
    }
    proof {
        no_return_is_left(*sums, *return_list, end, source, *sale);
    }
    Ok(has_match)
}

/// Whether the sums hold every detail of a sale.
pub open spec fn has_details_of(sums: DetailSums, source: SaleSource) -> bool {
    forall|row: Row| #[trigger] source.has_detail(row) ==> sums.has_row(row)
}

/// Adds the details of a sale. Fails if an amount or a sum is too large for 64 bits, or if pivot
/// has no memory left.
pub fn add_details_of_sale(
    sums: &mut DetailSums,
    return_list: &ReturnList,
    allocator: &mut SlabAllocator,
    sale: &Entry,
    kind: usize,
    group: u32,
    no_quantity: i32,
    no_amount: i64,
    Ghost(source): Ghost<SaleSource>,
) -> (result: Result<(), UnaryError>)
    requires
        old(sums).is_consistent(),
        source.is_of(*sale, *old(sums)),
        group == source.group,
        kind == source.kind,
        return_list.lists_returns_of_item(source.sources.returns, sale.item as int),
        are_known_details(*old(sums), source.query, source.sources),
        source.no_quantity() == Value::Integer(no_quantity as int),
        source.no_amount() == (Value::Decimal { digits: no_amount as int, scale: 2 }),
    ensures
        result is Ok ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), source.query, source.sources)
            &&& has_details_of(*final(sums), source)
        },
{
    let has_match = add_details_with_returns(
        sums,
        return_list,
        allocator,
        sale,
        kind,
        group,
        no_quantity,
        no_amount,
        Ghost(source),
    )?;
    let ghost with_returns = *sums;
    proof {
        if has_match {
            let i = choose|i: int|
                0 <= i < return_list.entries@.len() && is_returned_of(
                    #[trigger] return_list.entries@[i],
                    source.kind,
                    *sale,
                );
            match_is_a_return(*return_list, i, source, *sale);
        }
        if has_return(source.dated(), source.returns()) {
            let returned_row = choose|returned_row: Row| #[trigger]
                source.returns().count(returned_row) > 0 && is_return_of(
                    source.dated(),
                    returned_row,
                );
            let i = find_match_of_return(*return_list, source, *sale, returned_row);
        }
        assert(has_match == has_return(source.dated(), source.returns()));
    }
    if !has_match {
        add_detail(
            sums,
            allocator,
            sale,
            group,
            no_quantity,
            no_amount,
            Ghost(source),
            Ghost((Value::Null, Value::Null)),
        )?;
    }
    proof {
        assert forall|row: Row| #[trigger] source.has_detail(row) implies sums.has_row(row) by {
            if has_match {
                let returned_row = choose|returned_row: Row| #[trigger]
                    source.returns().count(returned_row) > 0 && is_return_of(
                        source.dated(),
                        returned_row,
                    ) && row == source.detail_with(returned_row[2], returned_row[3]);
                let i = find_match_of_return(*return_list, source, *sale, returned_row);
            }
        }
    }
    Ok(())
}

} // verus!
