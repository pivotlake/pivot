//! Sales and returns on their way to the worker that adds them up. A row goes as an entry: the
//! numbers that are read of it, and for a sale which of the two years it is in.

use super::wanted::{
    Wanted, amount_column, is_date_in, is_row_for, item_column, order_column, quantity_column,
    width_of,
};
use dispatch::WorkerIdOutput;
use sql_semantics::pipeline::channels;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// What is read of a sale or a return.
#[derive(Clone, Copy)]
pub struct Entry {
    /// The price of a sale or the amount of a return, in hundredths.
    pub amount: i64,
    /// The key of the item.
    pub item: u32,
    pub order: i32,
    pub quantity: i32,
    /// For a sale, 0 if it is in the later year and 1 if it is in the earlier one.
    pub year: u8,
    /// Whether the order is not NULL.
    pub has_order: bool,
    /// Whether the quantity is not NULL.
    pub has_quantity: bool,
    /// Whether the amount is not NULL.
    pub has_amount: bool,
}

/// A whole number, or NULL if there is none.
pub open spec fn number_or_null(has_number: bool, number: int) -> Value {
    if has_number {
        Value::Integer(number)
    } else {
        Value::Null
    }
}

/// An amount with two digits after the point, or NULL if there is none.
pub open spec fn amount_or_null(has_amount: bool, digits: int) -> Value {
    if has_amount {
        Value::Decimal { digits, scale: 2 }
    } else {
        Value::Null
    }
}

/// Whether the entry has what a row of a kind has.
pub open spec fn is_entry_of(entry: Entry, kind: int, row: Row, wanted: Wanted) -> bool {
    &&& row.len() == width_of(kind)
    &&& row[item_column(kind)] == Value::Integer(entry.item as int)
    &&& row[order_column(kind)] == number_or_null(entry.has_order, entry.order as int)
    &&& row[quantity_column(kind)] == number_or_null(entry.has_quantity, entry.quantity as int)
    &&& row[amount_column(kind)] == amount_or_null(entry.has_amount, entry.amount as int)
    &&& kind < 3 ==> entry.year < 2 && is_date_in(
        wanted.dates,
        wanted.years,
        row[1],
        entry.year as int,
    )
}

/// Whether each entry has what its row has, which is a row that `owner` needs.
pub open spec fn are_entries_for(
    entries: Seq<Entry>,
    rows: Seq<Row>,
    kind: int,
    owner: int,
    wanted: Wanted,
) -> bool {
    &&& rows.len() == entries.len()
    &&& forall|i: int|
        0 <= i < entries.len() ==> is_entry_of(#[trigger] entries[i], kind, rows[i], wanted)
            && is_row_for(wanted, kind, owner, rows[i])
}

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
pub fn pack_entry(entry: &Entry) -> (packed: Option<PackedEntry>)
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

/// Rows of one kind for one worker.
pub struct EntryChunk {
    pub owner: usize,
    /// 0, 1 and 2 for the sales in the catalog, in a store and on the web, and 3, 4 and 5 for
    /// their returns.
    pub kind: usize,
    pub packed: Vec<PackedEntry>,
    /// The entries that were packed.
    pub entries: Ghost<Seq<Entry>>,
    /// The row of each entry.
    pub rows: Ghost<Seq<Row>>,
}

impl channels::WorkerIdOutputSpecImpl for EntryChunk {
    open spec fn worker(&self) -> int {
        self.owner as int
    }
}

impl WorkerIdOutput for EntryChunk {
    fn worker_id(&self) -> usize {
        self.owner
    }
}

impl EntryChunk {
    /// Whether the chunk has rows that its worker needs. Whoever made it also knows that each
    /// key says which ids and which year a row has.
    pub open spec fn is_right(&self, wanted: Wanted) -> bool {
        &&& 0 <= self.owner < wanted.worker_count
        &&& self.kind < 6
        &&& is_packed(self.packed@, self.entries@)
        &&& are_entries_for(self.entries@, self.rows@, self.kind as int, self.owner as int, wanted)
        &&& wanted.has_one_per_key()
    }
}

/// The rows of a chunk.
pub open spec fn rows_in_chunk() -> spec_fn(EntryChunk) -> Rows {
    |chunk: EntryChunk| chunk.rows@.to_multiset()
}

/// The rows of a chunk if it has rows of `kind`, and otherwise nothing.
pub open spec fn rows_if_kind(chunk: EntryChunk, kind: int) -> Rows {
    if chunk.kind == kind {
        chunk.rows@.to_multiset()
    } else {
        Multiset::empty()
    }
}

pub open spec fn rows_of_kind(kind: int) -> spec_fn(EntryChunk) -> Rows {
    |chunk: EntryChunk| rows_if_kind(chunk, kind)
}

} // verus!
