//! The sales and returns that a worker got, by the slot of their item and by their kind, so that
//! the rows of one slot can be worked on together.

use super::entries::{Entry, EntryChunk, is_entry_of};
use super::slot_table::SlotTable;
use super::wanted::{Wanted, is_row_for};
use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::Row;
use vstd::prelude::*;

verus! {

/// How many entries a block has room for.
const BLOCK_SIZE: usize = 64;

/// An entry in 16 bytes.
#[derive(Clone, Copy)]
pub struct PackedEntry {
    pub order: i32,
    pub quantity: i32,
    /// In hundredths.
    pub amount: i32,
    /// Sixteen times the key of the item, plus 1 if there is an order, 2 if there is a
    /// quantity, 4 if there is an amount, and 8 for the earlier year.
    pub item_and_marks: u32,
}

/// The entry that was packed.
pub open spec fn unpack(packed: PackedEntry) -> Entry {
    let marks = packed.item_and_marks % 16;
    Entry {
        amount: packed.amount as i64,
        item: packed.item_and_marks / 16,
        order: packed.order,
        quantity: packed.quantity,
        year: (marks / 8) as u8,
        has_order: marks % 2 == 1,
        has_quantity: (marks / 2) % 2 == 1,
        has_amount: (marks / 4) % 2 == 1,
    }
}

#[inline(always)]
pub fn unpack_entry(packed: &PackedEntry) -> (entry: Entry)
    ensures
        entry == unpack(*packed),
{
    let marks = packed.item_and_marks % 16;
    Entry {
        amount: packed.amount as i64,
        item: packed.item_and_marks / 16,
        order: packed.order,
        quantity: packed.quantity,
        year: (marks / 8) as u8,
        has_order: marks % 2 == 1,
        has_quantity: (marks / 2) % 2 == 1,
        has_amount: (marks / 4) % 2 == 1,
    }
}

/// Packs an entry, or returns `None` if the key of its item needs more than 28 bits, its amount
/// more than 32, or its year is not one of the two.
#[inline(always)]
fn pack_entry(entry: &Entry) -> (packed: Option<PackedEntry>)
    ensures
        packed matches Some(packed) ==> unpack(packed) == *entry,
{
    if entry.item >= 0x1000_0000 || entry.year > 1 || entry.amount < i32::MIN as i64 || entry.amount
        > i32::MAX as i64 {
        return None;
    }
    let order_mark: u32 = if entry.has_order {
        1
    } else {
        0
    };
    let quantity_mark: u32 = if entry.has_quantity {
        2
    } else {
        0
    };
    let amount_mark: u32 = if entry.has_amount {
        4
    } else {
        0
    };
    let marks = order_mark + quantity_mark + amount_mark + 8 * entry.year as u32;
    let packed = PackedEntry {
        order: entry.order,
        quantity: entry.quantity,
        amount: entry.amount as i32,
        item_and_marks: entry.item * 16 + marks,
    };
    assert(packed.item_and_marks % 16 == marks && packed.item_and_marks / 16 == entry.item);
    Some(packed)
}

/// Whether these are the entries, packed.
pub open spec fn is_packed(packed: Seq<PackedEntry>, entries: Seq<Entry>) -> bool {
    &&& packed.len() == entries.len()
    &&& forall|i: int| 0 <= i < packed.len() ==> unpack(#[trigger] packed[i]) == entries[i]
}

/// Entries of one kind, packed, and the row of each.
pub struct EntryBlock {
    pub packed: Vec<PackedEntry>,
    pub entries: Ghost<Seq<Entry>>,
    pub rows: Ghost<Seq<Row>>,
}

/// Whether each entry has what its row of this kind has. A return has an order.
pub open spec fn are_block_entries(
    entries: Seq<Entry>,
    rows: Seq<Row>,
    kind: int,
    wanted: Wanted,
) -> bool {
    &&& rows.len() == entries.len()
    &&& forall|i: int|
        0 <= i < entries.len() ==> is_entry_of(#[trigger] entries[i], kind, rows[i], wanted) && (kind
            >= 3 ==> entries[i].has_order)
}

/// Whether a chunk of this kind has this row.
pub open spec fn is_row_of_chunks(chunks: Seq<EntryChunk>, kind: int, row: Row) -> bool {
    exists|c: int, j: int|
        0 <= c < chunks.len() && chunks[c].kind == kind && 0 <= j < chunks[c].rows@.len()
            && #[trigger] chunks[c].rows@[j] == row
}

/// Whether a block has rows of one kind and of items of one slot, which are rows of the chunks.
pub open spec fn is_block_of(
    block: EntryBlock,
    slot: int,
    kind: int,
    slots: SlotTable,
    wanted: Wanted,
    chunks: Seq<EntryChunk>,
) -> bool {
    &&& are_block_entries(block.entries@, block.rows@, kind, wanted)
    &&& is_packed(block.packed@, block.entries@)
    &&& forall|i: int|
        0 <= i < block.entries@.len() ==> slots.slot_of_key(
            (#[trigger] block.entries@[i]).item as int,
        ) == Some(slot)
    &&& forall|i: int|
        0 <= i < block.rows@.len() ==> is_row_of_chunks(chunks, kind, #[trigger] block.rows@[i])
}

/// Whether one of the blocks has this row.
pub open spec fn has_row(blocks: Seq<EntryBlock>, row: Row) -> bool {
    exists|b: int, i: int|
        0 <= b < blocks.len() && 0 <= i < blocks[b].rows@.len() && #[trigger] blocks[b].rows@[i]
            == row
}

/// Whether `after` is `before` with one more entry, which is the last one of block `place`.
spec fn is_extended_at(
    before: Seq<EntryBlock>,
    after: Seq<EntryBlock>,
    place: int,
    entry: Entry,
    row: Row,
    packed: PackedEntry,
) -> bool {
    &&& 0 <= place <= before.len()
    &&& after[place].packed@ == if place < before.len() {
        before[place].packed@.push(packed)
    } else {
        Seq::<PackedEntry>::empty().push(packed)
    }
    &&& after.len() == if place < before.len() {
        before.len()
    } else {
        before.len() + 1
    }
    &&& forall|other: int| 0 <= other < before.len() && other != place ==> after[other] == before[other]
    &&& after[place].entries@ == if place < before.len() {
        before[place].entries@.push(entry)
    } else {
        Seq::<Entry>::empty().push(entry)
    }
    &&& after[place].rows@ == if place < before.len() {
        before[place].rows@.push(row)
    } else {
        Seq::<Row>::empty().push(row)
    }
}

/// A list with one more entry has the rows it had, and the row of the entry.
proof fn extended_list_has_its_rows(
    before: Seq<EntryBlock>,
    after: Seq<EntryBlock>,
    place: int,
    entry: Entry,
    row: Row,
    packed: PackedEntry,
    other_row: Row,
)
    requires
        is_extended_at(before, after, place, entry, row, packed),
        place < before.len() ==> before[place].rows@.len() == before[place].entries@.len(),
    ensures
        has_row(after, row),
        has_row(before, other_row) ==> has_row(after, other_row),
{
    let last = after[place].rows@.len() - 1;
    assert(after[place].rows@[last] == row);
    if has_row(before, other_row) {
        let (b, i) = choose|b: int, i: int|
            0 <= b < before.len() && 0 <= i < before[b].rows@.len() && #[trigger] before[b].rows@[i]
                == other_row;
        assert(after[b].rows@[i] == other_row);
    }
}

/// A block of a list with one more entry is of the slot and the kind of the list.
proof fn extended_list_has_blocks_of_its_slot(
    before: Seq<EntryBlock>,
    after: Seq<EntryBlock>,
    place: int,
    entry: Entry,
    row: Row,
    packed: PackedEntry,
    slot: int,
    kind: int,
    slots: SlotTable,
    wanted: Wanted,
    chunks: Seq<EntryChunk>,
    b: int,
)
    requires
        is_extended_at(before, after, place, entry, row, packed),
        unpack(packed) == entry,
        forall|other: int|
            0 <= other < before.len() ==> is_block_of(
                #[trigger] before[other],
                slot,
                kind,
                slots,
                wanted,
                chunks,
            ),
        is_entry_of(entry, kind, row, wanted),
        kind >= 3 ==> entry.has_order,
        slots.slot_of_key(entry.item as int) == Some(slot),
        is_row_of_chunks(chunks, kind, row),
        0 <= b < after.len(),
    ensures
        is_block_of(after[b], slot, kind, slots, wanted, chunks),
{
    if b != place {
        assert(after[b] == before[b]);
    } else if place < before.len() {
        let given = before[place];
        assert(is_block_of(given, slot, kind, slots, wanted, chunks));
        let block = after[place];
        assert forall|i: int| 0 <= i < block.entries@.len() implies is_entry_of(
            #[trigger] block.entries@[i],
            kind,
            block.rows@[i],
            wanted,
        ) && (kind >= 3 ==> block.entries@[i].has_order) && slots.slot_of_key(
            block.entries@[i].item as int,
        ) == Some(slot) by {
            if i < given.entries@.len() {
                assert(block.entries@[i] == given.entries@[i]);
            }
        }
        assert forall|i: int| 0 <= i < block.packed@.len() implies unpack(#[trigger] block.packed@[i])
            == block.entries@[i] by {
            if i < given.packed@.len() {
                assert(block.packed@[i] == given.packed@[i]);
                assert(block.entries@[i] == given.entries@[i]);
            }
        }
        assert forall|i: int| 0 <= i < block.rows@.len() implies is_row_of_chunks(
            chunks,
            kind,
            #[trigger] block.rows@[i],
        ) by {
            if i < given.rows@.len() {
                assert(block.rows@[i] == given.rows@[i]);
            }
        }
    }
}

/// Adds an entry to the last block of a list, or to a new block if that one is full.
fn add_entry_to_list(
    lists: &mut Vec<Vec<EntryBlock>>,
    list: usize,
    packed: PackedEntry,
    Ghost(entry): Ghost<Entry>,
    Ghost(row): Ghost<Row>,
) -> (place: Ghost<int>)
    requires
        list < old(lists).len(),
    ensures
        final(lists)@.len() == old(lists)@.len(),
        forall|other: int|
            0 <= other < old(lists)@.len() && other != list ==> final(lists)@[other] == old(
                lists,
            )@[other],
        is_extended_at(
            old(lists)@[list as int]@,
            final(lists)@[list as int]@,
            place@,
            entry,
            row,
            packed,
        ),
{
    let ghost before = lists@;
    let blocks = &mut lists[list];
    let count = blocks.len();
    let place = if count == 0 || blocks[count - 1].packed.len() >= BLOCK_SIZE {
        let mut first = Vec::with_capacity(BLOCK_SIZE);
        first.push(packed);
        blocks.push(
            EntryBlock {
                packed: first,
                entries: Ghost(Seq::empty().push(entry)),
                rows: Ghost(Seq::empty().push(row)),
            },
        );
        Ghost(count as int)
    } else {
        let block = &mut blocks[count - 1];
        block.packed.push(packed);
        block.entries = Ghost(block.entries@.push(entry));
        block.rows = Ghost(block.rows@.push(row));
        Ghost(count - 1)
    };
    proof {
        assert(lists@ =~= before.update(list as int, lists@[list as int]));
    }
    place
}

/// The blocks of each slot and kind.
pub struct SlotLists {
    /// The blocks of slot `s` and kind `k` are at `6 * s + k`.
    lists: Vec<Vec<EntryBlock>>,
}

impl SlotLists {
    /// The blocks of a slot and a kind.
    pub closed spec fn blocks(&self, slot: int, kind: int) -> Seq<EntryBlock> {
        self.lists@[6 * slot + kind]@
    }

    /// Whether there are six lists for each slot, with blocks of the slot and the kind of their
    /// list, which have rows of the chunks.
    pub closed spec fn is_well_formed(
        &self,
        slots: SlotTable,
        wanted: Wanted,
        chunks: Seq<EntryChunk>,
    ) -> bool {
        &&& self.lists@.len() == 6 * slots.ids().len()
        &&& forall|list: int, b: int|
            0 <= list < self.lists@.len() && 0 <= b < self.lists@[list]@.len() ==> is_block_of(
                #[trigger] self.lists@[list]@[b],
                list / 6,
                list % 6,
                slots,
                wanted,
                chunks,
            )
    }

    /// Whether the row of an entry is in the list of the slot of its item and of this kind.
    pub closed spec fn has_chunk_row(&self, slots: SlotTable, kind: int, entry: Entry, row: Row) -> bool {
        match slots.slot_of_key(entry.item as int) {
            Some(slot) => 0 <= slot && 0 <= kind < 6 && 6 * slot + kind < self.lists@.len() && has_row(
                self.lists@[6 * slot + kind]@,
                row,
            ),
            None => false,
        }
    }

    /// Whether each row of the chunks is in the list of the slot of its item and of its kind.
    pub closed spec fn has_rows_of(&self, chunks: Seq<EntryChunk>, slots: SlotTable) -> bool {
        forall|c: int, j: int|
            0 <= c < chunks.len() && 0 <= j < chunks[c].rows@.len() ==> self.has_chunk_row(
                slots,
                chunks[c].kind as int,
                chunks[c].entries@[j],
                #[trigger] chunks[c].rows@[j],
            )
    }

    /// A block of a slot and a kind is as `is_block_of` says.
    pub proof fn block_is_of_its_list(
        &self,
        slots: SlotTable,
        wanted: Wanted,
        chunks: Seq<EntryChunk>,
        slot: int,
        kind: int,
        b: int,
    )
        requires
            self.is_well_formed(slots, wanted, chunks),
            0 <= slot < slots.ids().len(),
            0 <= kind < 6,
            0 <= b < self.blocks(slot, kind).len(),
        ensures
            is_block_of(self.blocks(slot, kind)[b], slot, kind, slots, wanted, chunks),
    {
        let list = 6 * slot + kind;
        assert(is_block_of(self.lists@[list]@[b], list / 6, list % 6, slots, wanted, chunks));
    }

    /// A row of a chunk is in the list of its kind and of the slot of its item.
    pub proof fn chunk_row_is_listed(
        &self,
        slots: SlotTable,
        wanted: Wanted,
        chunks: Seq<EntryChunk>,
        listed: Seq<EntryChunk>,
        c: int,
        j: int,
    ) -> (slot: int)
        requires
            self.is_well_formed(slots, wanted, listed),
            self.has_rows_of(chunks, slots),
            0 <= c < chunks.len(),
            0 <= j < chunks[c].rows@.len(),
        ensures
            slots.slot_of_key(chunks[c].entries@[j].item as int) == Some(slot),
            0 <= slot < slots.ids().len(),
            has_row(self.blocks(slot, chunks[c].kind as int), chunks[c].rows@[j]),
    {
        assert(self.has_chunk_row(
            slots,
            chunks[c].kind as int,
            chunks[c].entries@[j],
            chunks[c].rows@[j],
        ));
        slots.slot_of_key(chunks[c].entries@[j].item as int)->Some_0
    }

    /// Lists without rows, for each slot.
    pub fn new(slots: &SlotTable, Ghost(wanted): Ghost<Wanted>) -> (lists: Self)
        requires
            slots.is_right(wanted),
        ensures
            lists.is_well_formed(*slots, wanted, Seq::empty()),
            lists.has_rows_of(Seq::empty(), *slots),
    {
        let count = 6 * slots.count_slots();
        let mut lists: Vec<Vec<EntryBlock>> = Vec::with_capacity(count);
        for i in 0..count
            invariant
                lists.len() == i,
                forall|list: int| 0 <= list < i ==> (#[trigger] lists@[list])@.len() == 0,
        {
            lists.push(Vec::new());
        }
        SlotLists { lists }
    }

    /// The blocks of a slot and a kind.
    pub fn read_blocks(
        &self,
        slot: usize,
        kind: usize,
        Ghost(slots): Ghost<SlotTable>,
        Ghost(wanted): Ghost<Wanted>,
        Ghost(chunks): Ghost<Seq<EntryChunk>>,
    ) -> (blocks: &Vec<EntryBlock>)
        requires
            self.is_well_formed(slots, wanted, chunks),
            slot < slots.ids().len(),
            kind < 6,
        ensures
            blocks@ == self.blocks(slot as int, kind as int),
    {
        let list_count = self.lists.len();
        assert(6 * (slot as int) + kind < list_count);
        &self.lists[6 * slot + kind]
    }

    /// Adds an entry to the list of its slot and its kind.
    fn add_entry(
        &mut self,
        slot: usize,
        kind: usize,
        packed: PackedEntry,
        Ghost(entry): Ghost<Entry>,
        Ghost(row): Ghost<Row>,
        Ghost(slots): Ghost<SlotTable>,
        Ghost(wanted): Ghost<Wanted>,
        Ghost(chunks): Ghost<Seq<EntryChunk>>,
    )
        requires
            old(self).is_well_formed(slots, wanted, chunks),
            unpack(packed) == entry,
            slot < slots.ids().len(),
            kind < 6,
            is_entry_of(entry, kind as int, row, wanted),
            kind >= 3 ==> entry.has_order,
            slots.slot_of_key(entry.item as int) == Some(slot as int),
            is_row_of_chunks(chunks, kind as int, row),
        ensures
            final(self).is_well_formed(slots, wanted, chunks),
            final(self).has_chunk_row(slots, kind as int, entry, row),
            forall|other_kind: int, other: Entry, other_row: Row|
                old(self).has_chunk_row(slots, other_kind, other, other_row) ==> #[trigger] final(self).has_chunk_row(
                    slots,
                    other_kind,
                    other,
                    other_row,
                ),
    {
        let list_count = self.lists.len();
        assert(6 * (slot as int) + kind < list_count);
        let list = 6 * slot + kind;
        let ghost before = self.lists@;
        let place = add_entry_to_list(&mut self.lists, list, packed, Ghost(entry), Ghost(row));
        proof {
            let after = self.lists@;
            let own = list as int;
            assert(own / 6 == slot && own % 6 == kind);
            assert forall|other: int, b: int|
                0 <= other < after.len() && 0 <= b < after[other]@.len() implies is_block_of(
                #[trigger] after[other]@[b],
                other / 6,
                other % 6,
                slots,
                wanted,
                chunks,
            ) by {
                if other == own {
                    assert forall|given: int| 0 <= given < before[own]@.len() implies is_block_of(
                        #[trigger] before[own]@[given],
                        slot as int,
                        kind as int,
                        slots,
                        wanted,
                        chunks,
                    ) by {
                        assert(is_block_of(before[own]@[given], own / 6, own % 6, slots, wanted, chunks));
                    }
                    extended_list_has_blocks_of_its_slot(
                        before[own]@,
                        after[own]@,
                        place@,
                        entry,
                        row,
                        packed,
                        slot as int,
                        kind as int,
                        slots,
                        wanted,
                        chunks,
                        b,
                    );
                } else {
                    assert(after[other] == before[other]);
                    assert(is_block_of(before[other]@[b], other / 6, other % 6, slots, wanted, chunks));
                }
            }
            if place@ < before[own]@.len() {
                assert(is_block_of(before[own]@[place@], own / 6, own % 6, slots, wanted, chunks));
            }
            extended_list_has_its_rows(before[own]@, after[own]@, place@, entry, row, packed, row);
            assert forall|other_kind: int, other: Entry, other_row: Row|
                old(self).has_chunk_row(slots, other_kind, other, other_row) implies #[trigger] self.has_chunk_row(
                slots,
                other_kind,
                other,
                other_row,
            ) by {
                let other_slot = slots.slot_of_key(other.item as int)->Some_0;
                let other_list = 6 * other_slot + other_kind;
                if other_list == own {
                    extended_list_has_its_rows(
                        before[own]@,
                        after[own]@,
                        place@,
                        entry,
                        row,
                        packed,
                        other_row,
                    );
                } else {
                    assert(after[other_list] == before[other_list]);
                }
            }
        }
    }

    /// Adds the rows of a chunk. Fails if a row has an item that the slots do not have, or a
    /// number that `pack_entry` has no room for.
    pub fn add_chunk(
        &mut self,
        chunk: &EntryChunk,
        slots: &SlotTable,
        Ghost(wanted): Ghost<Wanted>,
        Ghost(chunks): Ghost<Seq<EntryChunk>>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_well_formed(*slots, wanted, chunks),
            old(self).has_rows_of(chunks, *slots),
            chunk.is_right(wanted),
            slots.is_right(wanted),
        ensures
            result is Ok ==> {
                &&& final(self).is_well_formed(*slots, wanted, chunks.push(*chunk))
                &&& final(self).has_rows_of(chunks.push(*chunk), *slots)
            },
    {
        let ghost more = chunks.push(*chunk);
        let kind = chunk.kind;
        proof {
            assert forall|list: int, b: int|
                0 <= list < self.lists@.len() && 0 <= b < self.lists@[list]@.len() implies is_block_of(
                #[trigger] self.lists@[list]@[b],
                list / 6,
                list % 6,
                *slots,
                wanted,
                more,
            ) by {
                let block = self.lists@[list]@[b];
                assert(is_block_of(block, list / 6, list % 6, *slots, wanted, chunks));
                assert forall|i: int| 0 <= i < block.rows@.len() implies is_row_of_chunks(
                    more,
                    list % 6,
                    #[trigger] block.rows@[i],
                ) by {
                    let (c, j) = choose|c: int, j: int|
                        0 <= c < chunks.len() && chunks[c].kind == list % 6 && 0 <= j
                            < chunks[c].rows@.len() && #[trigger] chunks[c].rows@[j] == block.rows@[i];
                    assert(more[c] == chunks[c]);
                    assert(more[c].rows@[j] == block.rows@[i]);
                }
            }
        }
        for j in 0..chunk.entries.len()
            invariant
                self.is_well_formed(*slots, wanted, more),
                more == chunks.push(*chunk),
                chunk.is_right(wanted),
                slots.is_right(wanted),
                kind == chunk.kind,
                forall|c: int, i: int|
                    0 <= c < chunks.len() && 0 <= i < chunks[c].rows@.len() ==> self.has_chunk_row(
                        *slots,
                        chunks[c].kind as int,
                        chunks[c].entries@[i],
                        #[trigger] chunks[c].rows@[i],
                    ),
                forall|i: int|
                    0 <= i < j ==> self.has_chunk_row(
                        *slots,
                        kind as int,
                        chunk.entries@[i],
                        #[trigger] chunk.rows@[i],
                    ),
        {
            let entry = chunk.entries[j];
            let ghost row = chunk.rows@[j as int];
            let Some(slot) = slots.find(entry.item) else {
                return Err(create_error("a sale or a return has an item that is not of the category"));
            };
            proof {
                assert(slots.knows(entry.item as int, wanted));
                assert(is_entry_of(chunk.entries@[j as int], kind as int, row, wanted));
                assert(is_row_for(wanted, kind as int, chunk.owner as int, row));
                assert(more[chunks.len() as int] == *chunk);
                assert(more[chunks.len() as int].rows@[j as int] == row);
            }
            let Some(packed) = pack_entry(&entry) else {
                return Err(create_error("a sale or a return has a number that the lists have no room for"));
            };
            let ghost before = *self;
            self.add_entry(
                slot,
                kind,
                packed,
                Ghost(entry),
                Ghost(row),
                Ghost(*slots),
                Ghost(wanted),
                Ghost(more),
            );
            proof {
                assert forall|c: int, i: int|
                    0 <= c < chunks.len() && 0 <= i < chunks[c].rows@.len() implies self.has_chunk_row(
                    *slots,
                    chunks[c].kind as int,
                    chunks[c].entries@[i],
                    #[trigger] chunks[c].rows@[i],
                ) by {
                    assert(before.has_chunk_row(
                        *slots,
                        chunks[c].kind as int,
                        chunks[c].entries@[i],
                        chunks[c].rows@[i],
                    ));
                }
                assert forall|i: int| 0 <= i < j + 1 implies self.has_chunk_row(
                    *slots,
                    kind as int,
                    chunk.entries@[i],
                    #[trigger] chunk.rows@[i],
                ) by {
                    if i < j {
                        assert(before.has_chunk_row(
                            *slots,
                            kind as int,
                            chunk.entries@[i],
                            chunk.rows@[i],
                        ));
                    }
                }
            }
        }
        proof {
            assert forall|c: int, i: int|
                0 <= c < more.len() && 0 <= i < more[c].rows@.len() implies self.has_chunk_row(
                *slots,
                more[c].kind as int,
                more[c].entries@[i],
                #[trigger] more[c].rows@[i],
            ) by {
                if c < chunks.len() {
                    assert(more[c] == chunks[c]);
                    assert(self.has_chunk_row(
                        *slots,
                        chunks[c].kind as int,
                        chunks[c].entries@[i],
                        chunks[c].rows@[i],
                    ));
                } else {
                    assert(more[c] == *chunk);
                }
            }
        }
        Ok(())
    }
}

} // verus!
