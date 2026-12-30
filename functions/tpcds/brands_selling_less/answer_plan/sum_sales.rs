//! Adds up the details of all sales that a worker got, slot by slot, and what the sums of its
//! groups then are in the plan: the group of a slot and a year has the details of the plan for the ids of the
//! slot in that year.

use super::answers::{are_ids, details_of_group};
use super::chunk_rows::{are_right, chunk_row_is_a_row, find_chunk_of_row, kind_rows, sources_of};
use super::detail_sums::{Detail, DetailSums, is_row_function};
use super::details::are_same;
use super::entries::{EntryChunk, is_entry_of};
use super::returned::ReturnList;
use super::slot_lists::{
    EntryBlock, SlotLists, has_row, is_block_of, is_row_of_chunks,
};
use super::entries::{PackedEntry, unpack_entry};
use sql_semantics::simd::prefetch::prefetch;
use super::sale_details::{
    SaleSource, add_details_of_sale, are_known_details, detail_row, detail_rows_differ,
    has_details_of, held_rows_stay, holds_all_of,
};
use super::slot_table::{SlotTable, have_different_ids};
use super::sources::{
    Query, Sources, all_details_have_year_and_ids, are_typed, details_of,
    find_sale_of_any_detail, group_has_its_details_once, group_without_details_is_empty,
    is_in_group, is_sale_of_detail,
};
use super::tables::Ids;
use super::wanted::{
    Wanted, dates_with_one_key_have_the_same_year, flag_of_year, is_date_in, is_item_with,
    items_with_one_key_have_the_same_ids,
};
use dispatch::UnaryError;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// How many entries of 16 bytes the processor reads from memory together.
const ENTRIES_OF_A_CACHE_LINE: usize = 4;

/// Whether a sale has the ids and the year of a group.
pub open spec fn is_group_of_sale(query: Query, slot_ids: Seq<Ids>, group: int, row: Row) -> bool {
    &&& 0 <= group < 2 * slot_ids.len()
    &&& is_item_with(
        query.wanted.items,
        query.wanted.category,
        row[0],
        slot_ids[group / 2].values(),
    )
    &&& is_date_in(query.wanted.dates, query.wanted.years, row[1], group % 2)
}

/// Whether the sums hold every detail of a sale, for the group of its ids and its year.
pub open spec fn has_all_details_of(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    kind: int,
    row: Row,
) -> bool {
    exists|group: int| #[trigger]
        is_group_of_sale(query, slot_ids, group, row) && has_details_of(
            sums,
            SaleSource { query, sources, slot_ids, kind, row, group },
        )
}

/// A sale whose details are held keeps them when more details are added.
proof fn sale_keeps_its_details(
    sums: DetailSums,
    before: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    kind: int,
    row: Row,
)
    requires
        holds_all_of(sums, before),
        has_all_details_of(before, query, sources, slot_ids, kind, row),
    ensures
        has_all_details_of(sums, query, sources, slot_ids, kind, row),
{
    let group = choose|group: int| #[trigger]
        is_group_of_sale(query, slot_ids, group, row) && has_details_of(
            before,
            SaleSource { query, sources, slot_ids, kind, row, group },
        );
    let source = SaleSource { query, sources, slot_ids, kind, row, group };
    assert forall|detail_row: Row| #[trigger] source.has_detail(detail_row) implies sums.has_row(
        detail_row,
    ) by {
        held_rows_stay(sums, before, detail_row);
    }
}

/// Whether the sums hold every detail of the first `end` sales of a chunk.
pub open spec fn has_details_of_chunk(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    chunk: EntryChunk,
    end: int,
) -> bool {
    forall|j: int|
        0 <= j < end ==> has_all_details_of(
            sums,
            query,
            sources,
            slot_ids,
            chunk.kind as int,
            #[trigger] chunk.rows@[j],
        )
}

/// Whether the sums hold every detail of the sales in the first `end` chunks.
pub open spec fn has_details_of_chunks(
    sums: DetailSums,
    query: Query,
    slot_ids: Seq<Ids>,
    chunks: Seq<EntryChunk>,
    end: int,
) -> bool {
    forall|c: int|
        0 <= c < end && (#[trigger] chunks[c]).kind < 3 ==> has_details_of_chunk(
            sums,
            query,
            sources_of(chunks),
            slot_ids,
            chunks[c],
            chunks[c].rows@.len() as int,
        )
}

/// Whether the sums hold every detail of the first `end` sales in rows of a kind.
pub open spec fn has_details_of_rows(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    kind: int,
    rows: Seq<Row>,
    end: int,
) -> bool {
    forall|j: int|
        0 <= j < end ==> has_all_details_of(sums, query, sources, slot_ids, kind, #[trigger] rows[j])
}

/// Whether the sums hold every detail of the sales in the first `end` blocks.
pub open spec fn has_details_of_blocks(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    kind: int,
    blocks: Seq<EntryBlock>,
    end: int,
) -> bool {
    forall|b: int, i: int|
        0 <= b < end && 0 <= i < blocks[b].rows@.len() ==> has_all_details_of(
            sums,
            query,
            sources,
            slot_ids,
            kind,
            #[trigger] blocks[b].rows@[i],
        )
}

/// Whether the sums hold every detail of the sales of the first `end` kinds of a slot.
pub open spec fn has_details_of_slot(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    lists: SlotLists,
    slot: int,
    end: int,
) -> bool {
    forall|kind: int|
        0 <= kind < end ==> has_details_of_blocks(
            sums,
            query,
            sources,
            slot_ids,
            kind,
            #[trigger] lists.blocks(slot, kind),
            lists.blocks(slot, kind).len() as int,
        )
}

/// Whether the sums hold every detail of the sales of the first `end` slots.
pub open spec fn has_details_of_slots(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    lists: SlotLists,
    end: int,
) -> bool {
    forall|slot: int, kind: int|
        0 <= slot < end && 0 <= kind < 3 ==> has_details_of_blocks(
            sums,
            query,
            sources,
            slot_ids,
            kind,
            #[trigger] lists.blocks(slot, kind),
            lists.blocks(slot, kind).len() as int,
        )
}

/// The sales of blocks keep their details when more details are added.
proof fn blocks_keep_their_details(
    sums: DetailSums,
    before: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    kind: int,
    blocks: Seq<EntryBlock>,
    end: int,
)
    requires
        holds_all_of(sums, before),
        has_details_of_blocks(before, query, sources, slot_ids, kind, blocks, end),
    ensures
        has_details_of_blocks(sums, query, sources, slot_ids, kind, blocks, end),
{
    assert forall|b: int, i: int| 0 <= b < end && 0 <= i < blocks[b].rows@.len() implies has_all_details_of(
        sums,
        query,
        sources,
        slot_ids,
        kind,
        #[trigger] blocks[b].rows@[i],
    ) by {
        sale_keeps_its_details(sums, before, query, sources, slot_ids, kind, blocks[b].rows@[i]);
    }
}

/// Whether a list of returns has only returns of the plan, and each of them that is of an item
/// of a slot.
pub open spec fn lists_returns_of_slot(
    return_list: ReturnList,
    returns: Seq<Rows>,
    slots: SlotTable,
    slot: int,
) -> bool {
    forall|item: int|
        slots.slot_of_key(item) == Some(slot) ==> #[trigger] return_list.lists_returns_of_item(
            returns,
            item,
        )
}

/// Adds the details of the sales of a block. Fails as `add_details_of_sale` does.
///
/// The blocks are not in the caches, and each is somewhere else in memory, so `next_entries`,
/// those of the block after it, are asked for meanwhile.
fn add_sales_of_block(
    sums: &mut DetailSums,
    block: &EntryBlock,
    next_entries: &Vec<PackedEntry>,
    kind: usize,
    slot: usize,
    slots: &SlotTable,
    return_list: &ReturnList,
    allocator: &mut SlabAllocator,
    no_quantity: i32,
    no_amount: i64,
    Ghost(query): Ghost<Query>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(sums).is_consistent(),
        kind < 3,
        slot < slots.ids().len(),
        is_block_of(*block, slot as int, kind as int, *slots, query.wanted, chunks),
        slots.is_right(query.wanted),
        old(sums).group_count() == 2 * slots.ids().len(),
        old(sums).row_function() == detail_row(slots.ids(), query.wanted.years),
        lists_returns_of_slot(*return_list, sources_of(chunks).returns, *slots, slot as int),
        are_typed(query, sources_of(chunks)),
        are_known_details(*old(sums), query, sources_of(chunks)),
        query.no_quantities[kind as int] == Value::Integer(no_quantity as int),
        query.no_amounts[kind as int] == (Value::Decimal { digits: no_amount as int, scale: 2 }),
    ensures
        result is Ok ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), query, sources_of(chunks))
            &&& has_details_of_rows(
                *final(sums),
                query,
                sources_of(chunks),
                slots.ids(),
                kind as int,
                block.rows@,
                block.rows@.len() as int,
            )
        },
{
    let ghost sources = sources_of(chunks);
    let ghost slot_ids = slots.ids();
    for j in 0..block.packed.len()
        invariant
            kind < 3,
            slot < slot_ids.len(),
            is_block_of(*block, slot as int, kind as int, *slots, query.wanted, chunks),
            slots.is_right(query.wanted),
            sources == sources_of(chunks),
            slot_ids == slots.ids(),
            sums.row_function() == detail_row(slot_ids, query.wanted.years),
            lists_returns_of_slot(*return_list, sources.returns, *slots, slot as int),
            are_typed(query, sources),
            query.no_quantities[kind as int] == Value::Integer(no_quantity as int),
            query.no_amounts[kind as int] == (Value::Decimal { digits: no_amount as int, scale: 2 }),
            holds_all_of(*sums, *old(sums)),
            sums.group_count() == 2 * slot_ids.len(),
            are_known_details(*sums, query, sources),
            has_details_of_rows(*sums, query, sources, slot_ids, kind as int, block.rows@, j as int),
    {
        if j % ENTRIES_OF_A_CACHE_LINE == 0 {
            prefetch(next_entries.as_slice(), j);
        }
        let entry = &unpack_entry(&block.packed[j]);
        let ghost row = block.rows@[j as int];
        assert(*entry == block.entries@[j as int]);
        assert(is_entry_of(block.entries@[j as int], kind as int, row, query.wanted));
        assert(slots.knows(entry.item as int, query.wanted));
        let group = (2 * slot + entry.year as usize) as u32;
        let ghost source = SaleSource {
            query,
            sources,
            slot_ids,
            kind: kind as int,
            row,
            group: group as int,
        };
        let ghost before = *sums;
        proof {
            assert(is_row_of_chunks(chunks, kind as int, block.rows@[j as int]));
            let (c, i) = choose|c: int, i: int|
                0 <= c < chunks.len() && chunks[c].kind == kind && 0 <= i < chunks[c].rows@.len()
                    && #[trigger] chunks[c].rows@[i] == row;
            chunk_row_is_a_row(chunks, c, i);
            assert(source.group / 2 == slot && source.group % 2 == entry.year);
            assert(return_list.lists_returns_of_item(sources.returns, entry.item as int));
        }
        add_details_of_sale(
            sums,
            return_list,
            allocator,
            entry,
            kind,
            group,
            no_quantity,
            no_amount,
            Ghost(source),
        )?;
        proof {
            assert(is_group_of_sale(query, slot_ids, group as int, row));
            assert forall|i: int| 0 <= i < j implies has_all_details_of(
                *sums,
                query,
                sources,
                slot_ids,
                kind as int,
                #[trigger] block.rows@[i],
            ) by {
                sale_keeps_its_details(*sums, before, query, sources, slot_ids, kind as int, block.rows@[i]);
            }
            assert(has_all_details_of(*sums, query, sources, slot_ids, kind as int, row));
        }
    }
    Ok(())
}

/// Adds the details of the sales of one kind of a slot. Fails as `add_details_of_sale` does.
fn add_sales_of_list(
    sums: &mut DetailSums,
    blocks: &Vec<EntryBlock>,
    kind: usize,
    slot: usize,
    slots: &SlotTable,
    return_list: &ReturnList,
    allocator: &mut SlabAllocator,
    no_quantity: i32,
    no_amount: i64,
    Ghost(query): Ghost<Query>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(sums).is_consistent(),
        kind < 3,
        slot < slots.ids().len(),
        forall|b: int|
            0 <= b < blocks@.len() ==> is_block_of(
                #[trigger] blocks@[b],
                slot as int,
                kind as int,
                *slots,
                query.wanted,
                chunks,
            ),
        slots.is_right(query.wanted),
        old(sums).group_count() == 2 * slots.ids().len(),
        old(sums).row_function() == detail_row(slots.ids(), query.wanted.years),
        lists_returns_of_slot(*return_list, sources_of(chunks).returns, *slots, slot as int),
        are_typed(query, sources_of(chunks)),
        are_known_details(*old(sums), query, sources_of(chunks)),
        query.no_quantities[kind as int] == Value::Integer(no_quantity as int),
        query.no_amounts[kind as int] == (Value::Decimal { digits: no_amount as int, scale: 2 }),
    ensures
        result is Ok ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), query, sources_of(chunks))
            &&& has_details_of_blocks(
                *final(sums),
                query,
                sources_of(chunks),
                slots.ids(),
                kind as int,
                blocks@,
                blocks@.len() as int,
            )
        },
{
    let ghost sources = sources_of(chunks);
    let ghost slot_ids = slots.ids();
    for b in 0..blocks.len()
        invariant
            kind < 3,
            slot < slot_ids.len(),
            forall|other: int|
                0 <= other < blocks@.len() ==> is_block_of(
                    #[trigger] blocks@[other],
                    slot as int,
                    kind as int,
                    *slots,
                    query.wanted,
                    chunks,
                ),
            slots.is_right(query.wanted),
            sources == sources_of(chunks),
            slot_ids == slots.ids(),
            sums.row_function() == detail_row(slot_ids, query.wanted.years),
            lists_returns_of_slot(*return_list, sources.returns, *slots, slot as int),
            are_typed(query, sources),
            query.no_quantities[kind as int] == Value::Integer(no_quantity as int),
            query.no_amounts[kind as int] == (Value::Decimal { digits: no_amount as int, scale: 2 }),
            holds_all_of(*sums, *old(sums)),
            sums.group_count() == 2 * slot_ids.len(),
            are_known_details(*sums, query, sources),
            has_details_of_blocks(*sums, query, sources, slot_ids, kind as int, blocks@, b as int),
    {
        let ghost before = *sums;
        let next = if b < blocks.len() - 1 {
            b + 1
        } else {
            b
        };
        add_sales_of_block(
            sums,
            &blocks[b],
            &blocks[next].packed,
            kind,
            slot,
            slots,
            return_list,
            allocator,
            no_quantity,
            no_amount,
            Ghost(query),
            Ghost(chunks),
        )?;
        proof {
            blocks_keep_their_details(*sums, before, query, sources, slot_ids, kind as int, blocks@, b as int);
        }
    }
    Ok(())
}

/// A list of returns that has more returns after those of `before`.
spec fn is_longer_list(after: ReturnList, before: ReturnList) -> bool {
    &&& before.entries@.len() <= after.entries@.len()
    &&& forall|i: int|
        0 <= i < before.entries@.len() ==> #[trigger] after.entries@[i] == before.entries@[i]
            && after.rows@[i] == before.rows@[i]
}

/// Whether the list has the returns of the first `end` blocks of a kind.
spec fn lists_blocks(return_list: ReturnList, kind: int, blocks: Seq<EntryBlock>, end: int) -> bool {
    forall|b: int, i: int|
        0 <= b < end && 0 <= i < blocks[b].rows@.len() ==> return_list.is_listed(
            kind - 3,
            #[trigger] blocks[b].rows@[i],
        )
}

/// A longer list has the returns that the shorter one has.
proof fn longer_list_has_the_blocks(
    after: ReturnList,
    before: ReturnList,
    kind: int,
    blocks: Seq<EntryBlock>,
    end: int,
)
    requires
        is_longer_list(after, before),
        lists_blocks(before, kind, blocks, end),
    ensures
        lists_blocks(after, kind, blocks, end),
{
    assert forall|b: int, i: int| 0 <= b < end && 0 <= i < blocks[b].rows@.len() implies after.is_listed(
        kind - 3,
        #[trigger] blocks[b].rows@[i],
    ) by {
        let row = blocks[b].rows@[i];
        assert(before.is_listed(kind - 3, row));
        let at = choose|at: int|
            0 <= at < before.entries@.len() && (#[trigger] before.entries@[at]).kind == kind - 3
                && before.rows@[at] == row;
        assert(after.entries@[at] == before.entries@[at]);
    }
}

/// Adds the plan_returns of one kind of a slot to a list. Fails if pivot has no memory left.
fn add_returns_of_list(
    return_list: &mut ReturnList,
    blocks: &Vec<EntryBlock>,
    kind: usize,
    allocator: &mut SlabAllocator,
    Ghost(slot): Ghost<int>,
    Ghost(slots): Ghost<SlotTable>,
    Ghost(wanted): Ghost<Wanted>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(return_list).is_well_formed(),
        old(return_list).lists_only(sources_of(chunks).returns),
        3 <= kind < 6,
        forall|b: int|
            0 <= b < blocks@.len() ==> is_block_of(
                #[trigger] blocks@[b],
                slot,
                kind as int,
                slots,
                wanted,
                chunks,
            ),
    ensures
        result is Ok ==> {
            &&& final(return_list).is_well_formed()
            &&& final(return_list).lists_only(sources_of(chunks).returns)
            &&& is_longer_list(*final(return_list), *old(return_list))
            &&& lists_blocks(*final(return_list), kind as int, blocks@, blocks@.len() as int)
        },
{
    let ghost plan_returns = sources_of(chunks).returns;
    for b in 0..blocks.len()
        invariant
            return_list.is_well_formed(),
            return_list.lists_only(plan_returns),
            plan_returns == sources_of(chunks).returns,
            3 <= kind < 6,
            forall|other: int|
                0 <= other < blocks@.len() ==> is_block_of(
                    #[trigger] blocks@[other],
                    slot,
                    kind as int,
                    slots,
                    wanted,
                    chunks,
                ),
            is_longer_list(*return_list, *old(return_list)),
            lists_blocks(*return_list, kind as int, blocks@, b as int),
    {
        let ghost before = *return_list;
        let block = &blocks[b];
        assert(is_block_of(blocks@[b as int], slot, kind as int, slots, wanted, chunks));
        return_list.add_returns(
            allocator,
            &block.packed,
            kind,
            Ghost(block.entries@),
            Ghost(block.rows@),
            Ghost(wanted),
        )?;
        proof {
            let count = before.entries@.len() as int;
            assert(is_longer_list(*return_list, before));
            longer_list_has_the_blocks(*return_list, before, kind as int, blocks@, b as int);
            assert forall|i: int| 0 <= i < block.rows@.len() implies return_list.is_listed(
                kind - 3,
                #[trigger] block.rows@[i],
            ) by {
                assert(return_list.entries@[count + i].kind == kind - 3);
                assert(return_list.rows@[count + i] == block.rows@[i]);
            }
            assert forall|i: int| 0 <= i < return_list.entries@.len() implies plan_returns[(
            #[trigger] return_list.entries@[i]).kind as int].count(return_list.rows@[i]) > 0 by {
                if i < count {
                    assert(return_list.entries@[i] == before.entries@[i]);
                    assert(plan_returns[before.entries@[i].kind as int].count(before.rows@[i]) > 0);
                } else {
                    let at = i - count;
                    assert(return_list.entries@[count + at].kind == kind - 3);
                    assert(is_row_of_chunks(chunks, kind as int, block.rows@[at]));
                    let (c, j) = choose|c: int, j: int|
                        0 <= c < chunks.len() && chunks[c].kind == kind && 0 <= j
                            < chunks[c].rows@.len() && #[trigger] chunks[c].rows@[j] == block.rows@[at];
                    chunk_row_is_a_row(chunks, c, j);
                }
            }
            assert forall|i: int| 0 <= i < old(return_list).entries@.len() implies #[trigger] return_list.entries@[i]
                == old(return_list).entries@[i] && return_list.rows@[i] == old(return_list).rows@[i] by {
                assert(return_list.entries@[i] == before.entries@[i]);
            }
        }
    }
    Ok(())
}

/// A return of the plan that is of an item of a slot is in the lists of the slot.
proof fn return_of_slot_is_in_its_lists(
    lists: SlotLists,
    slots: SlotTable,
    wanted: Wanted,
    chunks: Seq<EntryChunk>,
    slot: int,
    item: int,
    kind: int,
    row: Row,
)
    requires
        lists.is_well_formed(slots, wanted, chunks),
        lists.has_rows_of(chunks, slots),
        are_right(chunks, wanted),
        slots.slot_of_key(item) == Some(slot),
        0 <= kind < 3,
        sources_of(chunks).returns[kind].count(row) > 0,
        are_same(Value::Integer(item), row[1]),
    ensures
        has_row(lists.blocks(slot, kind + 3), row),
{
    assert(kind_rows(chunks, kind + 3).count(row) > 0);
    let (c, j) = find_chunk_of_row(chunks, kind + 3, row);
    assert(chunks[c].is_right(wanted));
    let entry = chunks[c].entries@[j];
    assert(is_entry_of(entry, kind + 3, row, wanted));
    assert(row[1] == Value::Integer(entry.item as int));
    assert(entry.item == item);
    let found = lists.chunk_row_is_listed(slots, wanted, chunks, chunks, c, j);
}

/// Makes the list of the plan_returns of a slot. Fails if pivot has no memory left.
fn list_returns_of_slot(
    lists: &SlotLists,
    slot: usize,
    slots: &SlotTable,
    allocator: &mut SlabAllocator,
    Ghost(wanted): Ghost<Wanted>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<ReturnList, UnaryError>)
    requires
        lists.is_well_formed(*slots, wanted, chunks),
        lists.has_rows_of(chunks, *slots),
        are_right(chunks, wanted),
        slot < slots.ids().len(),
    ensures
        result matches Ok(return_list) ==> lists_returns_of_slot(
            return_list,
            sources_of(chunks).returns,
            *slots,
            slot as int,
        ),
{
    let ghost plan_returns = sources_of(chunks).returns;
    let mut return_list = ReturnList::new(allocator);
    for kind in 3..6usize
        invariant
            lists.is_well_formed(*slots, wanted, chunks),
            slots.ids().len() > slot,
            plan_returns == sources_of(chunks).returns,
            return_list.is_well_formed(),
            return_list.lists_only(plan_returns),
            forall|other: int|
                3 <= other < kind ==> lists_blocks(
                    return_list,
                    other,
                    #[trigger] lists.blocks(slot as int, other),
                    lists.blocks(slot as int, other).len() as int,
                ),
    {
        let ghost before = return_list;
        let blocks = lists.read_blocks(slot, kind, Ghost(*slots), Ghost(wanted), Ghost(chunks));
        proof {
            assert forall|b: int| 0 <= b < blocks@.len() implies is_block_of(
                #[trigger] blocks@[b],
                slot as int,
                kind as int,
                *slots,
                wanted,
                chunks,
            ) by {
                lists.block_is_of_its_list(*slots, wanted, chunks, slot as int, kind as int, b);
            }
        }
        add_returns_of_list(
            &mut return_list,
            blocks,
            kind,
            allocator,
            Ghost(slot as int),
            Ghost(*slots),
            Ghost(wanted),
            Ghost(chunks),
        )?;
        proof {
            assert forall|other: int| 3 <= other < kind + 1 implies lists_blocks(
                return_list,
                other,
                #[trigger] lists.blocks(slot as int, other),
                lists.blocks(slot as int, other).len() as int,
            ) by {
                if other < kind {
                    longer_list_has_the_blocks(
                        return_list,
                        before,
                        other,
                        lists.blocks(slot as int, other),
                        lists.blocks(slot as int, other).len() as int,
                    );
                }
            }
        }
    }
    proof {
        assert forall|item: int| slots.slot_of_key(item) == Some(slot as int) implies #[trigger] return_list.lists_returns_of_item(
            plan_returns,
            item,
        ) by {
            assert forall|kind: int, row: Row|
                0 <= kind < 3 && #[trigger] plan_returns[kind].count(row) > 0 && are_same(
                    Value::Integer(item),
                    row[1],
                ) implies return_list.is_listed(kind, row) by {
                return_of_slot_is_in_its_lists(*lists, *slots, wanted, chunks, slot as int, item, kind, row);
                let blocks = lists.blocks(slot as int, kind + 3);
                assert(lists_blocks(return_list, kind + 3, blocks, blocks.len() as int));
                let (b, i) = choose|b: int, i: int|
                    0 <= b < blocks.len() && 0 <= i < blocks[b].rows@.len() && #[trigger] blocks[b].rows@[i]
                        == row;
                assert(return_list.is_listed(kind + 3 - 3, blocks[b].rows@[i]));
            }
        }
    }
    Ok(return_list)
}

/// Adds the details of the sales of a slot, which are joined with the returns of the slot. Fails
/// as `add_details_of_sale` does.
fn add_sales_of_slot(
    sums: &mut DetailSums,
    lists: &SlotLists,
    slot: usize,
    slots: &SlotTable,
    allocator: &mut SlabAllocator,
    no_quantities: &Vec<i32>,
    no_amounts: &Vec<i64>,
    Ghost(query): Ghost<Query>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<(), UnaryError>)
    requires
        old(sums).is_consistent(),
        slot < slots.ids().len(),
        lists.is_well_formed(*slots, query.wanted, chunks),
        lists.has_rows_of(chunks, *slots),
        are_right(chunks, query.wanted),
        slots.is_right(query.wanted),
        old(sums).group_count() == 2 * slots.ids().len(),
        old(sums).row_function() == detail_row(slots.ids(), query.wanted.years),
        are_typed(query, sources_of(chunks)),
        are_known_details(*old(sums), query, sources_of(chunks)),
        are_values_for_nothing(no_quantities@, no_amounts@, query),
    ensures
        result is Ok ==> {
            &&& holds_all_of(*final(sums), *old(sums))
            &&& are_known_details(*final(sums), query, sources_of(chunks))
            &&& has_details_of_slot(
                *final(sums),
                query,
                sources_of(chunks),
                slots.ids(),
                *lists,
                slot as int,
                3,
            )
        },
{
    let ghost wanted = query.wanted;
    let ghost sources = sources_of(chunks);
    let ghost slot_ids = slots.ids();
    let has_sales = lists.read_blocks(slot, 0, Ghost(*slots), Ghost(wanted), Ghost(chunks)).len() > 0
        || lists.read_blocks(slot, 1, Ghost(*slots), Ghost(wanted), Ghost(chunks)).len() > 0
        || lists.read_blocks(slot, 2, Ghost(*slots), Ghost(wanted), Ghost(chunks)).len() > 0;
    if !has_sales {
        return Ok(());
    }
    let return_list = list_returns_of_slot(lists, slot, slots, allocator, Ghost(wanted), Ghost(chunks))?;
    for kind in 0..3usize
        invariant
            slot < slot_ids.len(),
            lists.is_well_formed(*slots, wanted, chunks),
            wanted == query.wanted,
            slots.is_right(wanted),
            sources == sources_of(chunks),
            slot_ids == slots.ids(),
            sums.row_function() == detail_row(slot_ids, wanted.years),
            lists_returns_of_slot(return_list, sources.returns, *slots, slot as int),
            are_typed(query, sources),
            are_values_for_nothing(no_quantities@, no_amounts@, query),
            holds_all_of(*sums, *old(sums)),
            sums.group_count() == 2 * slot_ids.len(),
            are_known_details(*sums, query, sources),
            has_details_of_slot(*sums, query, sources, slot_ids, *lists, slot as int, kind as int),
    {
        let ghost before = *sums;
        let blocks = lists.read_blocks(slot, kind, Ghost(*slots), Ghost(wanted), Ghost(chunks));
        proof {
            assert forall|b: int| 0 <= b < blocks@.len() implies is_block_of(
                #[trigger] blocks@[b],
                slot as int,
                kind as int,
                *slots,
                wanted,
                chunks,
            ) by {
                lists.block_is_of_its_list(*slots, wanted, chunks, slot as int, kind as int, b);
            }
            assert(query.no_quantities[kind as int] == Value::Integer(no_quantities@[kind as int] as int));
        }
        add_sales_of_list(
            sums,
            blocks,
            kind,
            slot,
            slots,
            &return_list,
            allocator,
            no_quantities[kind],
            no_amounts[kind],
            Ghost(query),
            Ghost(chunks),
        )?;
        proof {
            assert forall|other: int| 0 <= other < kind + 1 implies has_details_of_blocks(
                *sums,
                query,
                sources,
                slot_ids,
                other,
                #[trigger] lists.blocks(slot as int, other),
                lists.blocks(slot as int, other).len() as int,
            ) by {
                if other < kind {
                    blocks_keep_their_details(
                        *sums,
                        before,
                        query,
                        sources,
                        slot_ids,
                        other,
                        lists.blocks(slot as int, other),
                        lists.blocks(slot as int, other).len() as int,
                    );
                }
            }
        }
    }
    Ok(())
}

/// Whether these are the sums of the details of all sales in `chunks`, for the groups of the
/// slots.
pub open spec fn is_sum_of_chunks(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
) -> bool {
    &&& sums.is_consistent()
    &&& sums.is_settled()
    &&& sums.group_count() == 2 * slot_ids.len()
    &&& sums.row_function() == detail_row(slot_ids, query.wanted.years)
    &&& are_known_details(sums, query, sources_of(chunks))
    &&& has_details_of_chunks(sums, query, slot_ids, chunks, chunks.len() as int)
}

/// Whether these are two years that differ.
pub open spec fn are_two_years(years: Seq<Value>) -> bool {
    years.len() == 2 && years[0] is Integer && years[1] is Integer && years[0] != years[1]
}

/// Whether `no_quantities` and `no_amounts` are what the query has for a return without a
/// quantity or an amount, for each kind of sale.
pub open spec fn are_values_for_nothing(
    no_quantities: Seq<i32>,
    no_amounts: Seq<i64>,
    query: Query,
) -> bool {
    &&& no_quantities.len() == 3
    &&& no_amounts.len() == 3
    &&& forall|kind: int|
        0 <= kind < 3 ==> #[trigger] query.no_quantities[kind] == Value::Integer(
            no_quantities[kind] as int,
        ) && query.no_amounts[kind] == (Value::Decimal {
            digits: no_amounts[kind] as int,
            scale: 2,
        })
}

/// Adds up the details of all sales in the lists, slot by slot. Fails as `add_sales_of_slot`
/// does.
pub fn sum_sales(
    lists: &SlotLists,
    slots: &SlotTable,
    allocator: &mut SlabAllocator,
    no_quantities: &Vec<i32>,
    no_amounts: &Vec<i64>,
    Ghost(query): Ghost<Query>,
    Ghost(chunks): Ghost<Seq<EntryChunk>>,
) -> (result: Result<DetailSums, UnaryError>)
    requires
        are_right(chunks, query.wanted),
        slots.is_right(query.wanted),
        lists.is_well_formed(*slots, query.wanted, chunks),
        lists.has_rows_of(chunks, *slots),
        are_typed(query, sources_of(chunks)),
        are_values_for_nothing(no_quantities@, no_amounts@, query),
        are_two_years(query.wanted.years),
    ensures
        result matches Ok(sums) ==> is_sum_of_chunks(sums, query, chunks, slots.ids()),
{
    let ghost slot_ids = slots.ids();
    let ghost sources = sources_of(chunks);
    let ghost row_of = detail_row(slot_ids, query.wanted.years);
    proof {
        detail_rows_differ(slot_ids, query.wanted.years);
    }
    let slot_count = slots.count_slots();
    let mut sums = DetailSums::new(allocator, 2 * slot_count, Ghost(row_of));
    for slot in 0..slot_count
        invariant
            are_right(chunks, query.wanted),
            slots.is_right(query.wanted),
            lists.is_well_formed(*slots, query.wanted, chunks),
            lists.has_rows_of(chunks, *slots),
            slot_ids == slots.ids(),
            slot_count == slot_ids.len(),
            sources == sources_of(chunks),
            are_typed(query, sources),
            are_values_for_nothing(no_quantities@, no_amounts@, query),
            sums.is_consistent(),
            sums.group_count() == 2 * slot_ids.len(),
            sums.row_function() == detail_row(slot_ids, query.wanted.years),
            are_known_details(sums, query, sources),
            has_details_of_slots(sums, query, sources, slot_ids, *lists, slot as int),
    {
        let ghost before = sums;
        add_sales_of_slot(
            &mut sums,
            lists,
            slot,
            slots,
            allocator,
            no_quantities,
            no_amounts,
            Ghost(query),
            Ghost(chunks),
        )?;
        proof {
            assert forall|other: int, kind: int|
                0 <= other < slot + 1 && 0 <= kind < 3 implies has_details_of_blocks(
                sums,
                query,
                sources,
                slot_ids,
                kind,
                #[trigger] lists.blocks(other, kind),
                lists.blocks(other, kind).len() as int,
            ) by {
                if other < slot {
                    blocks_keep_their_details(
                        sums,
                        before,
                        query,
                        sources,
                        slot_ids,
                        kind,
                        lists.blocks(other, kind),
                        lists.blocks(other, kind).len() as int,
                    );
                }
            }
        }
    }
    let ghost added = sums;
    sums.settle(allocator)?;
    proof {
        assert(holds_all_of(sums, added));
        assert forall|other: int, kind: int|
            0 <= other < slot_count && 0 <= kind < 3 implies has_details_of_blocks(
            sums,
            query,
            sources,
            slot_ids,
            kind,
            #[trigger] lists.blocks(other, kind),
            lists.blocks(other, kind).len() as int,
        ) by {
            blocks_keep_their_details(
                sums,
                added,
                query,
                sources,
                slot_ids,
                kind,
                lists.blocks(other, kind),
                lists.blocks(other, kind).len() as int,
            );
        }
        assert forall|c: int| 0 <= c < chunks.len() && (#[trigger] chunks[c]).kind < 3 implies has_details_of_chunk(
            sums,
            query,
            sources,
            slot_ids,
            chunks[c],
            chunks[c].rows@.len() as int,
        ) by {
            assert forall|j: int| 0 <= j < chunks[c].rows@.len() implies has_all_details_of(
                sums,
                query,
                sources,
                slot_ids,
                chunks[c].kind as int,
                #[trigger] chunks[c].rows@[j],
            ) by {
                let kind = chunks[c].kind as int;
                let row = chunks[c].rows@[j];
                let slot = lists.chunk_row_is_listed(*slots, query.wanted, chunks, chunks, c, j);
                let blocks = lists.blocks(slot, kind);
                assert(has_details_of_blocks(sums, query, sources, slot_ids, kind, blocks, blocks.len() as int));
                let (b, i) = choose|b: int, i: int|
                    0 <= b < blocks.len() && 0 <= i < blocks[b].rows@.len() && #[trigger] blocks[b].rows@[i]
                        == row;
                assert(has_all_details_of(sums, query, sources, slot_ids, kind, blocks[b].rows@[i]));
            }
        }
    }
    Ok(sums)
}

/// Whether the sums are of all sales in chunks that are right, for slots with different ids.
pub open spec fn is_summed(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
) -> bool {
    &&& is_sum_of_chunks(sums, query, chunks, slot_ids)
    &&& are_right(chunks, query.wanted)
    &&& are_typed(query, sources_of(chunks))
    &&& have_different_ids(slot_ids)
    &&& are_two_years(query.wanted.years)
}

/// A detail of the plan for one of the two years is held, as a detail of the group of its ids
/// and its year.
proof fn find_held_detail(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
    row: Row,
) -> (detail: Detail)
    requires
        is_summed(sums, query, chunks, slot_ids),
        details_of(query, sources_of(chunks)).count(row) > 0,
        flag_of_year(row[0], query.wanted.years) is Some,
        are_ids(row.subrange(1, 5)),
    ensures
        sums.has(detail),
        (sums.row_function())(detail) == row,
        0 <= detail.group < 2 * slot_ids.len(),
        detail.is_canonical(),
{
    let sources = sources_of(chunks);
    let wanted = query.wanted;
    let ids = row.subrange(1, 5);
    let flag = flag_of_year(row[0], wanted.years)->Some_0;
    let (kind, sale) = find_sale_of_any_detail(query, sources, row);
    assert(is_sale_of_detail(query, sources, kind, sale, row));
    let (c, j) = find_chunk_of_row(chunks, kind, sale);
    assert(chunks[c].is_right(wanted));
    assert(has_details_of_chunk(
        sums,
        query,
        sources,
        slot_ids,
        chunks[c],
        chunks[c].rows@.len() as int,
    ));
    assert(has_all_details_of(sums, query, sources, slot_ids, kind, chunks[c].rows@[j]));
    let group = choose|group: int| #[trigger]
        is_group_of_sale(query, slot_ids, group, sale) && has_details_of(
            sums,
            SaleSource { query, sources, slot_ids, kind, row: sale, group },
        );
    let source = SaleSource { query, sources, slot_ids, kind, row: sale, group };
    slot_ids[group / 2].differs_from_other_ids(slot_ids[group / 2]);
    items_with_one_key_have_the_same_ids(wanted.items, wanted.category, sale[0], ids, source.ids());
    dates_with_one_key_have_the_same_year(wanted.dates, wanted.years, sale[1], flag, group % 2);
    assert(source.has_detail(row));
    assert(sums.has_row(row));
    let detail = choose|detail: Detail| #[trigger]
        sums.has(detail) && (sums.row_function())(detail) == row;
    sums.held_detail_has_a_group(detail);
    detail
}

/// A detail whose row has the year and the ids of a group is of that group.
proof fn detail_is_of_the_group_of_its_row(
    slot_ids: Seq<Ids>,
    years: Seq<Value>,
    detail: Detail,
    group: int,
)
    requires
        have_different_ids(slot_ids),
        are_two_years(years),
        0 <= group < 2 * slot_ids.len(),
        0 <= detail.group < 2 * slot_ids.len(),
        is_in_group(
            detail_row(slot_ids, years)(detail),
            years[group % 2],
            slot_ids[group / 2].values(),
        ),
    ensures
        detail.group == group,
{
    let row_of = detail_row(slot_ids, years);
    let other = Detail { group: group as u32, ..detail };
    let row = row_of(detail);
    let ids = slot_ids[group / 2].values();
    assert(row.subrange(1, 5)[0] == ids[0] && row.subrange(1, 5)[1] == ids[1] && row.subrange(
        1,
        5,
    )[2] == ids[2] && row.subrange(1, 5)[3] == ids[3]);
    assert(row_of(other) =~= row);
    detail_rows_differ(slot_ids, years);
    assert(is_row_function(row_of, 2 * slot_ids.len() as int));
}

/// The year and the ids that the details of a group have.
pub open spec fn year_of_group(query: Query, group: int) -> Value {
    query.wanted.years[group % 2]
}

pub open spec fn ids_of_group(slot_ids: Seq<Ids>, group: int) -> Seq<Value> {
    slot_ids[group / 2].values()
}

/// The row of a detail has the year and the ids of its group.
proof fn detail_row_has_year_and_ids(slot_ids: Seq<Ids>, years: Seq<Value>, detail: Detail)
    ensures
        is_in_group(
            detail_row(slot_ids, years)(detail),
            years[detail.group as int % 2],
            slot_ids[detail.group as int / 2].values(),
        ),
{
    let row = detail_row(slot_ids, years)(detail);
    assert(row.subrange(1, 5) =~= slot_ids[detail.group as int / 2].values());
}

/// The row of a detail that is held for a group is a detail of the plan with the year and the
/// ids of the group.
proof fn held_row_is_in_plan(
    sums: DetailSums,
    query: Query,
    sources: Sources,
    slot_ids: Seq<Ids>,
    group: int,
    row: Row,
)
    requires
        sums.row_function() == detail_row(slot_ids, query.wanted.years),
        are_known_details(sums, query, sources),
        sums.has_row_in(group, row),
    ensures
        details_of(query, sources).count(row) > 0,
        is_in_group(row, year_of_group(query, group), ids_of_group(slot_ids, group)),
{
    let detail = choose|detail: Detail| #[trigger]
        sums.has(detail) && detail.group == group && (sums.row_function())(detail) == row;
    detail_row_has_year_and_ids(slot_ids, query.wanted.years, detail);
}

/// A detail of the plan with the year and the ids of a group is the row of a detail that is
/// held for the group.
proof fn plan_row_is_held(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
    group: int,
    row: Row,
)
    requires
        is_summed(sums, query, chunks, slot_ids),
        0 <= group < 2 * slot_ids.len(),
        details_of(query, sources_of(chunks)).count(row) > 0,
        is_in_group(row, year_of_group(query, group), ids_of_group(slot_ids, group)),
    ensures
        sums.has_row_in(group, row),
{
    slot_ids[group / 2].differs_from_other_ids(slot_ids[group / 2]);
    let detail = find_held_detail(sums, query, chunks, slot_ids, row);
    detail_is_of_the_group_of_its_row(slot_ids, query.wanted.years, detail, group);
}

/// The group of a slot and a year has the details of the plan for the ids of the slot in that
/// year.
pub proof fn slot_group_is_summed(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
    group: int,
)
    requires
        is_summed(sums, query, chunks, slot_ids),
        0 <= group < 2 * slot_ids.len(),
    ensures
        details_of_group(
            details_of(query, sources_of(chunks)),
            year_of_group(query, group),
            ids_of_group(slot_ids, group),
        ) == sums.group_rows(group),
{
    let details = details_of(query, sources_of(chunks));
    let (year, ids) = (year_of_group(query, group), ids_of_group(slot_ids, group));
    let in_plan = details_of_group(details, year, ids);
    all_details_have_year_and_ids(query, sources_of(chunks));
    assert(ids.len() == 4);
    assert forall|row: Row| in_plan.count(row) == sums.group_rows(group).count(row) by {
        group_has_its_details_once(details, year, ids, row);
        sums.group_has_its_rows(group, row);
        if details.count(row) > 0 && is_in_group(row, year, ids) {
            plan_row_is_held(sums, query, chunks, slot_ids, group, row);
        }
        if sums.has_row_in(group, row) {
            held_row_is_in_plan(sums, query, sources_of(chunks), slot_ids, group, row);
        }
    }
    assert(in_plan =~= sums.group_rows(group));
}

/// A detail of the plan for one of the two years has the ids of a slot.
proof fn detail_has_ids_of_a_slot(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
    row: Row,
) -> (slot: int)
    requires
        is_summed(sums, query, chunks, slot_ids),
        details_of(query, sources_of(chunks)).count(row) > 0,
        flag_of_year(row[0], query.wanted.years) is Some,
        are_ids(row.subrange(1, 5)),
    ensures
        0 <= slot < slot_ids.len(),
        slot_ids[slot].values() == row.subrange(1, 5),
{
    let detail = find_held_detail(sums, query, chunks, slot_ids, row);
    detail_row_has_year_and_ids(slot_ids, query.wanted.years, detail);
    detail.group as int / 2
}

/// Ids that no slot has have no details in the two years.
pub proof fn other_ids_have_no_details(
    sums: DetailSums,
    query: Query,
    chunks: Seq<EntryChunk>,
    slot_ids: Seq<Ids>,
    flag: int,
    ids: Seq<Value>,
)
    requires
        is_summed(sums, query, chunks, slot_ids),
        0 <= flag < 2,
        are_ids(ids),
        forall|slot: int| 0 <= slot < slot_ids.len() ==> (#[trigger] slot_ids[slot]).values() != ids,
    ensures
        details_of_group(details_of(query, sources_of(chunks)), query.wanted.years[flag], ids).len()
            == 0,
{
    let details = details_of(query, sources_of(chunks));
    let year = query.wanted.years[flag];
    all_details_have_year_and_ids(query, sources_of(chunks));
    assert forall|row: Row| #[trigger] is_in_group(row, year, ids) implies details.count(row)
        == 0 by {
        if details.count(row) > 0 {
            let slot = detail_has_ids_of_a_slot(sums, query, chunks, slot_ids, row);
        }
    }
    group_without_details_is_empty(details, year, ids);
}

} // verus!
