//! The returns of the items of one slot, in one list, with an index by kind, order and item.
//!
//! Most sales have no return. The list has marks that say so for most of them from one word of
//! memory: each return sets the mark of its kind and its order, and a sale whose mark is not
//! set has no return in the list.

use super::details::{are_same, is_return_of};
use super::entries::{
    Entry, PackedEntry, amount_or_null, is_entry_of, is_packed, number_or_null, unpack_entry,
};
use super::hashes::{mix, mix_spec};
use super::kind_details::dated_of;
use super::slot_lists::are_block_entries;
use super::wanted::Wanted;
use dispatch::UnaryError;
use sql_semantics::examples::hash_index::HashIndex;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// What is read of a return.
#[derive(Clone, Copy)]
pub struct Returned {
    /// In hundredths.
    pub amount: i64,
    pub item: u32,
    pub order: i32,
    pub quantity: i32,
    /// The kind of sale that it is a return of: 0, 1 or 2.
    pub kind: u8,
    pub has_quantity: bool,
    pub has_amount: bool,
}

/// Whether `row` is what the plan reads of a return.
pub open spec fn is_row_of_returned(returned: Returned, row: Row) -> bool {
    &&& row.len() == 4
    &&& row[0] == Value::Integer(returned.order as int)
    &&& row[1] == Value::Integer(returned.item as int)
    &&& row[2] == number_or_null(returned.has_quantity, returned.quantity as int)
    &&& row[3] == amount_or_null(returned.has_amount, returned.amount as int)
}

pub open spec fn hash_of_order(kind: u8, order: i32, item: u32) -> u64 {
    mix_spec(mix_spec(kind as u64, order as u64), item as u64)
}

#[inline(always)]
pub fn hash_order(kind: u8, order: i32, item: u32) -> (hash: u64)
    ensures
        hash == hash_of_order(kind, order, item),
{
    mix(mix(kind as u64, order as u64), item as u64)
}

/// How many words of marks a list has. A word has 64 marks.
pub const MARK_WORD_COUNT: usize = 512;

/// Which mark the returns of an order of a kind of sale set.
pub open spec fn mark_of_order(kind: u8, order: i32) -> int {
    (order as u32 as int + kind as int * 10923) % (64 * MARK_WORD_COUNT as int)
}

#[inline(always)]
fn find_mark(kind: u8, order: i32) -> (mark: usize)
    ensures
        mark == mark_of_order(kind, order),
        mark < 64 * MARK_WORD_COUNT,
{
    (order as u32 as usize + kind as usize * 10923) % (64 * MARK_WORD_COUNT)
}

/// Whether a mark is set.
pub open spec fn has_mark(marks: Seq<u64>, mark: int) -> bool {
    (marks[mark / 64] >> ((mark % 64) as u64)) & 1 == 1
}

/// A word with one more bit has that bit, and every bit that it had.
proof fn word_keeps_its_bits(word: u64, bit: u64, other: u64)
    requires
        bit < 64,
        other < 64,
    ensures
        ((word | (1u64 << bit)) >> bit) & 1 == 1,
        (word >> other) & 1 == 1 ==> ((word | (1u64 << bit)) >> other) & 1 == 1,
{
    assert(((word | (1u64 << bit)) >> bit) & 1 == 1) by (bit_vector)
        requires
            bit < 64,
    ;
    assert((word >> other) & 1 == 1 ==> ((word | (1u64 << bit)) >> other) & 1 == 1) by (bit_vector)
        requires
            bit < 64,
            other < 64,
    ;
}

/// Whether a return is of the order and the item of a sale of a kind.
pub open spec fn is_returned_of(returned: Returned, kind: int, sale: Entry) -> bool {
    sale.has_order && returned.kind == kind && returned.order == sale.order && returned.item
        == sale.item
}

/// The plan joins a sale with a return if they have the same order and item.
pub proof fn returns_are_joined_by_order_and_item(
    returned: Returned,
    returned_row: Row,
    sale: Entry,
    kind: int,
    row: Row,
    wanted: Wanted,
    ids: Seq<Value>,
    year: Value,
)
    requires
        0 <= kind < 3,
        is_entry_of(sale, kind, row, wanted),
        is_row_of_returned(returned, returned_row),
    ensures
        is_return_of(dated_of(row, ids, year), returned_row) == (sale.has_order && returned.order
            == sale.order && returned.item == sale.item),
{
    let dated = dated_of(row, ids, year);
    assert(dated[0] == Value::Integer(sale.item as int));
    assert(dated[1] == number_or_null(sale.has_order, sale.order as int));
}

/// Returns of the three kinds.
pub struct ReturnList {
    pub entries: Vec<Returned>,
    pub index: HashIndex,
    /// A mark for each return: see `mark_of_order`.
    pub marks: Vec<u64>,
    /// The row of each return.
    pub rows: Ghost<Seq<Row>>,
}

impl ReturnList {
    /// Whether the list has a return of a kind with this row.
    pub open spec fn is_listed(&self, kind: int, row: Row) -> bool {
        exists|i: int|
            0 <= i < self.entries@.len() && (#[trigger] self.entries@[i]).kind == kind
                && self.rows@[i] == row
    }

    /// Whether each return has its row and its hash in the index.
    pub open spec fn is_well_formed(&self) -> bool {
        &&& self.index.is_consistent()
        &&& self.index.hashes().len() == self.entries@.len()
        &&& self.rows@.len() == self.entries@.len()
        &&& self.marks@.len() == MARK_WORD_COUNT
        &&& forall|i: int|
            0 <= i < self.entries@.len() ==> {
                &&& (#[trigger] self.entries@[i]).kind < 3
                &&& has_mark(
                    self.marks@,
                    mark_of_order(self.entries@[i].kind, self.entries@[i].order),
                )
                &&& is_row_of_returned(self.entries@[i], self.rows@[i])
                &&& self.index.hashes()[i] == hash_of_order(
                    self.entries@[i].kind,
                    self.entries@[i].order,
                    self.entries@[i].item,
                )
            }
    }

    /// Whether every return of the list is one of `returns`.
    pub open spec fn lists_only(&self, returns: Seq<Rows>) -> bool {
        forall|i: int|
            0 <= i < self.entries@.len() ==> returns[(#[trigger] self.entries@[i]).kind as int].count(
                self.rows@[i],
            ) > 0
    }

    /// Whether the list has only returns of `returns`, and each of them that is of the item
    /// with this key.
    pub open spec fn lists_returns_of_item(&self, returns: Seq<Rows>, item: int) -> bool {
        &&& self.is_well_formed()
        &&& self.lists_only(returns)
        &&& forall|kind: int, row: Row|
            0 <= kind < 3 && #[trigger] returns[kind].count(row) > 0 && are_same(
                Value::Integer(item),
                row[1],
            ) ==> self.is_listed(kind, row)
    }

    pub fn new(allocator: &mut SlabAllocator) -> (list: Self)
        ensures
            list.is_well_formed(),
            list.entries@.len() == 0,
    {
        let mut marks: Vec<u64> = Vec::with_capacity(MARK_WORD_COUNT);
        for word in 0..MARK_WORD_COUNT
            invariant
                marks@.len() == word,
        {
            marks.push(0);
        }
        ReturnList {
            entries: Vec::new(),
            index: HashIndex::new(allocator),
            marks,
            rows: Ghost(Seq::empty()),
        }
    }

    /// Whether the list can have a return of an order of a kind of sale: if not, it has none.
    #[inline(always)]
    pub fn can_have_order(&self, kind: u8, order: i32) -> (can: bool)
        requires
            self.is_well_formed(),
        ensures
            !can ==> forall|i: int|
                0 <= i < self.entries@.len() ==> !((#[trigger] self.entries@[i]).kind == kind
                    && self.entries@[i].order == order),
    {
        let mark = find_mark(kind, order);
        let word = self.marks[mark / 64];
        (word >> ((mark % 64) as u64)) & 1 == 1
    }

    /// Adds returns of one kind, which is 3, 4 or 5. Fails if pivot has no memory left.
    pub fn add_returns(
        &mut self,
        allocator: &mut SlabAllocator,
        packed: &Vec<PackedEntry>,
        kind: usize,
        Ghost(entries): Ghost<Seq<Entry>>,
        Ghost(rows): Ghost<Seq<Row>>,
        Ghost(wanted): Ghost<Wanted>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_well_formed(),
            3 <= kind < 6,
            are_block_entries(entries, rows, kind as int, wanted),
            is_packed(packed@, entries),
        ensures
            result is Ok ==> {
                let count = old(self).entries@.len() as int;
                &&& final(self).is_well_formed()
                &&& final(self).entries@.len() == count + entries.len()
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] final(self).entries@[i] == old(self).entries@[i]
                        && final(self).rows@[i] == old(self).rows@[i]
                &&& forall|j: int|
                    0 <= j < entries.len() ==> (#[trigger] final(self).entries@[count + j]).kind
                        == kind - 3 && final(self).rows@[count + j] == rows[j]
            },
    {
        let ghost count = self.entries@.len() as int;
        let return_kind = (kind - 3) as u8;
        for j in 0..packed.len()
            invariant
                self.is_well_formed(),
                3 <= kind < 6,
                are_block_entries(entries, rows, kind as int, wanted),
                is_packed(packed@, entries),
                return_kind == kind - 3,
                count == old(self).entries@.len(),
                self.entries@.len() == count + j,
                forall|i: int|
                    0 <= i < count ==> #[trigger] self.entries@[i] == old(self).entries@[i]
                        && self.rows@[i] == old(self).rows@[i],
                forall|k: int|
                    0 <= k < j ==> (#[trigger] self.entries@[count + k]).kind == return_kind
                        && self.rows@[count + k] == rows[k],
        {
            let entry = unpack_entry(&packed[j]);
            let ghost row = rows[j as int];
            let ghost before = *self;
            proof {
                assert(entry == entries[j as int]);
                assert(is_entry_of(entries[j as int], kind as int, row, wanted));
                assert(entry.has_order);
            }
            let returned = Returned {
                amount: entry.amount,
                item: entry.item,
                order: entry.order,
                quantity: entry.quantity,
                kind: return_kind,
                has_quantity: entry.has_quantity,
                has_amount: entry.has_amount,
            };
            self.index.add(allocator, hash_order(return_kind, entry.order, entry.item))?;
            self.entries.push(returned);
            let mark = find_mark(return_kind, entry.order);
            let word = self.marks[mark / 64];
            self.marks.set(mark / 64, word | (1u64 << ((mark % 64) as u64)));
            proof {
                self.rows@ = before.rows@.push(row);
                assert(is_row_of_returned(returned, row));
                word_keeps_its_bits(word, (mark % 64) as u64, 0);
                assert(has_mark(self.marks@, mark as int));
                assert forall|i: int| 0 <= i < before.entries@.len() implies has_mark(
                    self.marks@,
                    mark_of_order(
                        (#[trigger] before.entries@[i]).kind,
                        before.entries@[i].order,
                    ),
                ) by {
                    let other = mark_of_order(before.entries@[i].kind, before.entries@[i].order);
                    assert(has_mark(before.marks@, other));
                    if other / 64 == mark / 64 {
                        word_keeps_its_bits(word, (mark % 64) as u64, (other % 64) as u64);
                    }
                }
                assert forall|i: int| 0 <= i < self.entries@.len() implies {
                    &&& (#[trigger] self.entries@[i]).kind < 3
                    &&& has_mark(
                        self.marks@,
                        mark_of_order(self.entries@[i].kind, self.entries@[i].order),
                    )
                    &&& is_row_of_returned(self.entries@[i], self.rows@[i])
                    &&& self.index.hashes()[i] == hash_of_order(
                        self.entries@[i].kind,
                        self.entries@[i].order,
                        self.entries@[i].item,
                    )
                } by {
                    if i < before.entries@.len() {
                        assert(self.entries@[i] == before.entries@[i]);
                    }
                }
                assert forall|i: int| 0 <= i < count implies #[trigger] self.entries@[i] == old(
                    self,
                ).entries@[i] && self.rows@[i] == old(self).rows@[i] by {
                    assert(self.entries@[i] == before.entries@[i]);
                }
                assert forall|k: int| 0 <= k < j + 1 implies (#[trigger] self.entries@[count + k]).kind
                    == return_kind && self.rows@[count + k] == rows[k] by {
                    if k < j {
                        assert(self.entries@[count + k] == before.entries@[count + k]);
                    }
                }
            }
        }
        Ok(())
    }
}

} // verus!
