//! A number for each list of four ids that an item of the category has, its slot, found by
//! the key of the item without searching. Items with the same ids have the same slot.

use super::hashes::{mix, mix_spec};
use super::key_table::{KeyEntry, KeyTable, find_entry_with, have_numbers};
use super::tables::{CategoryItem, Ids, are_items_of, lists_only_items};
use super::wanted::{Wanted, is_item_with};
use dispatch::UnaryError;
use sql_semantics::examples::hash_index::{HashIndex, is_last_with_hash};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::value::Value;
use vstd::prelude::*;

verus! {

/// How many slots there can be.
pub const MAX_SLOT_COUNT: usize = 65534;

pub open spec fn hash_of_ids(ids: Ids) -> u64 {
    mix_spec(
        mix_spec(mix_spec(mix_spec(0, ids.brand as u64), ids.class as u64), ids.category as u64),
        ids.manufacturer as u64,
    )
}

fn hash_ids(ids: Ids) -> (hash: u64)
    ensures
        hash == hash_of_ids(ids),
{
    mix(mix(mix(mix(0, ids.brand as u64), ids.class as u64), ids.category as u64), ids.manufacturer as u64)
}

/// Whether no two slots have the same ids.
pub open spec fn have_different_ids(slot_ids: Seq<Ids>) -> bool {
    forall|slot: int, other: int|
        0 <= slot < other < slot_ids.len() ==> #[trigger] slot_ids[slot] != #[trigger] slot_ids[other]
}

/// Whether the index has the hash of the ids of each slot.
spec fn are_hashes_of(hashes: Seq<u64>, slot_ids: Seq<Ids>) -> bool {
    &&& hashes.len() == slot_ids.len()
    &&& forall|slot: int| 0 <= slot < slot_ids.len() ==> #[trigger] hashes[slot] == hash_of_ids(slot_ids[slot])
}

/// Whether no slot from `start` on has these ids.
spec fn has_no_slot_from(slot_ids: Seq<Ids>, start: int, ids: Ids) -> bool {
    forall|slot: int| start <= slot < slot_ids.len() ==> #[trigger] slot_ids[slot] != ids
}

/// The slot that has these ids, if there is one.
fn find_slot(index: &HashIndex, slot_ids: &Vec<Ids>, ids: Ids) -> (found: Option<usize>)
    requires
        index.is_consistent(),
        are_hashes_of(index.hashes(), slot_ids@),
    ensures
        match found {
            Some(slot) => slot < slot_ids.len() && slot_ids[slot as int] == ids,
            None => has_no_slot_from(slot_ids@, 0, ids),
        },
{
    let hash = hash_ids(ids);
    let mut candidate = index.find_last(hash);
    let ghost mut end = slot_ids.len() as int;
    loop
        invariant
            index.is_consistent(),
            are_hashes_of(index.hashes(), slot_ids@),
            hash == hash_of_ids(ids),
            0 <= end <= slot_ids.len(),
            is_last_with_hash(candidate, index.hashes(), hash, end),
            has_no_slot_from(slot_ids@, end, ids),
        decreases end,
    {
        match candidate {
            None => {
                assert forall|slot: int| 0 <= slot < slot_ids.len() implies #[trigger] slot_ids[slot]
                    != ids by {
                    if slot < end {
                        assert(index.hashes()[slot] != hash);
                    }
                }
                return None;
            },
            Some(slot) => {
                if slot_ids[slot].is_same(&ids) {
                    return Some(slot);
                }
                proof {
                    assert forall|other: int| slot <= other < slot_ids.len() implies #[trigger] slot_ids[other]
                        != ids by {
                        if slot < other < end {
                            assert(index.hashes()[other] != hash);
                        }
                    }
                    end = slot as int;
                }
                candidate = index.find_before(slot, hash);
            },
        }
    }
}

/// Whether each entry has the key of the item at its place in the list, and one more than a
/// slot that has the ids of that item.
spec fn are_slot_entries(entries: Seq<KeyEntry>, list: Seq<CategoryItem>, slot_ids: Seq<Ids>) -> bool {
    forall|j: int|
        0 <= j < entries.len() ==> {
            &&& (#[trigger] entries[j]).key == list[j].key
            &&& 1 <= entries[j].number <= slot_ids.len()
            &&& slot_ids[entries[j].number - 1] == list[j].ids
        }
}

/// One more slot leaves the entries as they are.
proof fn entries_keep_their_slots(
    entries: Seq<KeyEntry>,
    list: Seq<CategoryItem>,
    slot_ids: Seq<Ids>,
    ids: Ids,
)
    requires
        are_slot_entries(entries, list, slot_ids),
    ensures
        are_slot_entries(entries, list, slot_ids.push(ids)),
{
    let more = slot_ids.push(ids);
    assert forall|j: int| 0 <= j < entries.len() implies {
        &&& (#[trigger] entries[j]).key == list[j].key
        &&& 1 <= entries[j].number <= more.len()
        &&& more[entries[j].number - 1] == list[j].ids
    } by {
        assert(more[entries[j].number - 1] == slot_ids[entries[j].number - 1]);
    }
}

/// One more entry for the next item of the list.
proof fn one_more_entry_has_its_slot(
    entries: Seq<KeyEntry>,
    list: Seq<CategoryItem>,
    slot_ids: Seq<Ids>,
    entry: KeyEntry,
)
    requires
        are_slot_entries(entries, list, slot_ids),
        entries.len() < list.len(),
        entry.key == list[entries.len() as int].key,
        1 <= entry.number <= slot_ids.len(),
        slot_ids[entry.number - 1] == list[entries.len() as int].ids,
    ensures
        are_slot_entries(entries.push(entry), list, slot_ids),
{
    let more = entries.push(entry);
    assert forall|j: int| 0 <= j < more.len() implies {
        &&& (#[trigger] more[j]).key == list[j].key
        &&& 1 <= more[j].number <= slot_ids.len()
        &&& slot_ids[more[j].number - 1] == list[j].ids
    } by {
        if j < entries.len() {
            assert(more[j] == entries[j]);
        }
    }
}

/// One more slot with ids that no slot has.
proof fn one_more_slot_has_other_ids(slot_ids: Seq<Ids>, hashes: Seq<u64>, ids: Ids)
    requires
        have_different_ids(slot_ids),
        has_no_slot_from(slot_ids, 0, ids),
        are_hashes_of(hashes, slot_ids),
    ensures
        have_different_ids(slot_ids.push(ids)),
        are_hashes_of(hashes.push(hash_of_ids(ids)), slot_ids.push(ids)),
{
    let more = slot_ids.push(ids);
    assert forall|slot: int, other: int| 0 <= slot < other < more.len() implies #[trigger] more[slot]
        != #[trigger] more[other] by {
        if other < slot_ids.len() {
            assert(slot_ids[slot] != slot_ids[other]);
        } else {
            assert(slot_ids[slot] != ids);
        }
    }
}

/// The slot of every item of the category that has four ids, by its key, and the ids of each
/// slot.
pub struct SlotTable {
    table: KeyTable,
    slot_ids: Vec<Ids>,
}

impl SlotTable {
    /// The slot of the item with a key.
    pub closed spec fn slot_of_key(&self, key: int) -> Option<int> {
        match self.table.number_of(key) {
            Some(number) => Some(number - 1),
            None => None,
        }
    }

    /// The ids of each slot.
    pub closed spec fn ids(&self) -> Seq<Ids> {
        self.slot_ids@
    }

    /// Whether the slot that the table has for a key has the ids of an item with that key.
    pub open spec fn knows(&self, key: int, wanted: Wanted) -> bool {
        self.slot_of_key(key) matches Some(slot) ==> 0 <= slot < self.ids().len() && is_item_with(
            wanted.items,
            wanted.category,
            Value::Integer(key),
            self.ids()[slot].values(),
        )
    }

    pub open spec fn is_right(&self, wanted: Wanted) -> bool {
        &&& forall|key: int| #[trigger] self.knows(key, wanted)
        &&& have_different_ids(self.ids())
        &&& self.ids().len() <= MAX_SLOT_COUNT
    }

    /// A table of the listed items knows every key.
    proof fn table_knows_each_key(
        self,
        entries: Seq<KeyEntry>,
        list: Seq<CategoryItem>,
        wanted: Wanted,
        key: int,
    )
        requires
            self.table.is_table_of(entries),
            entries.len() == list.len(),
            are_slot_entries(entries, list, self.slot_ids@),
            lists_only_items(list, wanted.items, wanted.category),
        ensures
            self.knows(key, wanted),
    {
        if self.table.number_of(key) is Some {
            let j = find_entry_with(self.table, entries, key);
            assert(entries[j].key == list[j].key);
            assert(is_item_with(
                wanted.items,
                wanted.category,
                Value::Integer(list[j].key as int),
                list[j].ids.values(),
            ));
        }
    }

    /// Creates the table of the listed items. Fails if two of them have the same key, or if
    /// there are more slots than a table can number.
    pub fn create(
        list: &Vec<CategoryItem>,
        allocator: &mut SlabAllocator,
        Ghost(wanted): Ghost<Wanted>,
    ) -> (result: Result<Self, UnaryError>)
        requires
            are_items_of(list@, wanted.items, wanted.category),
        ensures
            result matches Ok(slots) ==> slots.is_right(wanted),
    {
        let mut index = HashIndex::new(allocator);
        let mut slot_ids: Vec<Ids> = Vec::new();
        let mut entries: Vec<KeyEntry> = Vec::with_capacity(list.len());
        for i in 0..list.len()
            invariant
                index.is_consistent(),
                are_hashes_of(index.hashes(), slot_ids@),
                have_different_ids(slot_ids@),
                slot_ids.len() <= MAX_SLOT_COUNT,
                entries.len() == i,
                are_slot_entries(entries@, list@, slot_ids@),
        {
            let item = list[i];
            let slot = match find_slot(&index, &slot_ids, item.ids) {
                Some(slot) => slot,
                None => {
                    if slot_ids.len() >= MAX_SLOT_COUNT {
                        return Err(create_error("the items of the category have too many lists of ids"));
                    }
                    proof {
                        one_more_slot_has_other_ids(slot_ids@, index.hashes(), item.ids);
                        entries_keep_their_slots(entries@, list@, slot_ids@, item.ids);
                    }
                    index.add(allocator, hash_ids(item.ids))?;
                    slot_ids.push(item.ids);
                    slot_ids.len() - 1
                },
            };
            let entry = KeyEntry { key: item.key as i64, number: (slot + 1) as u16 };
            proof {
                one_more_entry_has_its_slot(entries@, list@, slot_ids@, entry);
            }
            entries.push(entry);
        }
        assert(have_numbers(entries@));
        let table = KeyTable::create(&entries)?;
        let slots = SlotTable { table, slot_ids };
        proof {
            assert forall|key: int| #[trigger] slots.knows(key, wanted) by {
                slots.table_knows_each_key(entries@, list@, wanted, key);
            }
        }
        Ok(slots)
    }

    /// The slot of the item with a key, if the table has one.
    #[inline(always)]
    pub fn find(&self, key: u32) -> (slot: Option<usize>)
        ensures
            match slot {
                Some(slot) => self.slot_of_key(key as int) == Some(slot as int),
                None => self.slot_of_key(key as int) is None,
            },
    {
        let number = self.table.find(key as i64);
        if number == 0 {
            None
        } else {
            Some((number - 1) as usize)
        }
    }

    pub fn count_slots(&self) -> (count: usize)
        ensures
            count == self.ids().len(),
    {
        self.slot_ids.len()
    }

    /// The ids of a slot.
    pub fn read_ids(&self, slot: usize) -> (ids: Ids)
        requires
            slot < self.ids().len(),
        ensures
            ids == self.ids()[slot as int],
    {
        self.slot_ids[slot]
    }
}

} // verus!
