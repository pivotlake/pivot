//! Which worker has the ids of an item of the category, found by the key of the item without
//! searching.

use super::answers::are_ids;
use super::compact_key_table::{
    CompactKeyTable, entries_have_their_own_keys, entry_is_found, find_entry_with,
};
use super::key_table::{KeyEntry, have_numbers};
use super::tables::{CategoryItem, are_items_of, is_entry_of_item, is_listed};
use super::wanted::{
    Wanted, find_owner, has_item_of, has_wanted_item, have_one_item_per_key, ids_of_item,
    is_category_item, is_item_with,
};
use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// Whether each entry has the key of the item at its place in the list, and one more than the
/// number of the worker that has the ids of that item.
pub open spec fn are_owner_entries(
    entries: Seq<KeyEntry>,
    list: Seq<CategoryItem>,
    worker_count: int,
) -> bool {
    &&& entries.len() == list.len()
    &&& forall|j: int|
        0 <= j < entries.len() ==> (#[trigger] entries[j]).key == list[j].key && entries[j].number
            == list[j].ids.owner(worker_count) + 1
}

/// The items of the category with one key that are in a list with different keys have the
/// same ids.
pub proof fn listed_items_have_one_key_each(
    table: CompactKeyTable,
    entries: Seq<KeyEntry>,
    list: Seq<CategoryItem>,
    wanted: Wanted,
)
    requires
        table.is_table_of(entries),
        entries.len() == list.len(),
        forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j]).key == list[j].key,
        are_items_of(list, wanted.items, wanted.category),
    ensures
        have_one_item_per_key(wanted.items, wanted.category),
{
    let items = wanted.items;
    assert forall|item: Row, other: Row|
        #![trigger items.count(item), items.count(other)]
        items.count(item) > 0 && items.count(other) > 0 && is_category_item(item, wanted.category)
            && is_category_item(other, wanted.category) && item[0] == other[0] implies ids_of_item(
        item,
    ) == ids_of_item(other) by {
        assert(is_listed(list, item));
        assert(is_listed(list, other));
        let j = choose|j: int| 0 <= j < list.len() && is_entry_of_item(#[trigger] list[j], item);
        let k = choose|k: int| 0 <= k < list.len() && is_entry_of_item(#[trigger] list[k], other);
        assert(entries[j].key == list[j].key && entries[k].key == list[k].key);
        entries_have_their_own_keys(table, entries, j, k);
    }
}

/// For every item of the category with four ids, the worker that has its ids, by its key.
pub struct ItemOwners {
    table: CompactKeyTable,
}

impl ItemOwners {
    /// The worker that has the ids of the item with a key.
    pub closed spec fn owner_of_key(&self, key: int) -> Option<int> {
        match self.table.number_of(key) {
            Some(number) => Some(number - 1),
            None => None,
        }
    }

    /// Whether the lookup has for a key what the items say.
    pub open spec fn knows(&self, key: int, wanted: Wanted) -> bool {
        match self.owner_of_key(key) {
            Some(owner) => 0 <= key <= u32::MAX && 0 <= owner < wanted.worker_count
                && has_item_of(wanted, Value::Integer(key), owner),
            None => !has_wanted_item(wanted, Value::Integer(key)),
        }
    }

    pub open spec fn is_right(&self, wanted: Wanted) -> bool {
        forall|key: int| #[trigger] self.knows(key, wanted)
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
            are_owner_entries(entries, list, wanted.worker_count),
            are_items_of(list, wanted.items, wanted.category),
            wanted.worker_count > 0,
        ensures
            self.knows(key, wanted),
    {
        if self.table.number_of(key) is Some {
            let j = find_entry_with(self.table, entries, key);
            let ids = list[j].ids;
            assert(entries[j].key == list[j].key);
            ids.has_owner_of_values(wanted.worker_count);
            assert(is_item_with(wanted.items, wanted.category, Value::Integer(key), ids.values()));
        } else if has_wanted_item(wanted, Value::Integer(key)) {
            let ids = choose|ids: Seq<Value>| #[trigger]
                is_item_with(wanted.items, wanted.category, Value::Integer(key), ids) && are_ids(ids);
            let item = choose|item: Row| #[trigger]
                wanted.items.count(item) > 0 && super::details::are_same(item[1], wanted.category)
                    && item[0] == Value::Integer(key) && ids_of_item(item) == ids;
            assert(is_category_item(item, wanted.category));
            assert(is_listed(list, item));
            let j = choose|j: int| 0 <= j < list.len() && is_entry_of_item(#[trigger] list[j], item);
            assert(entries[j].key == list[j].key);
            entry_is_found(self.table, entries, j);
        }
    }

    /// Creates the lookup of the listed items. Fails if two of them have the same key.
    pub fn create(list: &Vec<CategoryItem>, worker_count: usize, Ghost(wanted): Ghost<Wanted>) -> (result:
        Result<Self, UnaryError>)
        requires
            are_items_of(list@, wanted.items, wanted.category),
            worker_count == wanted.worker_count,
            worker_count > 0,
        ensures
            result matches Ok(owners) ==> owners.is_right(wanted) && have_one_item_per_key(
                wanted.items,
                wanted.category,
            ),
    {
        if worker_count > 60000 {
            return Err(create_error("more workers than a table of owners can number"));
        }
        let mut entries: Vec<KeyEntry> = Vec::with_capacity(list.len());
        for i in 0..list.len()
            invariant
                0 < worker_count <= 60000,
                entries.len() == i,
                forall|j: int|
                    0 <= j < i ==> (#[trigger] entries[j]).key == list[j].key && entries[j].number
                        == list[j].ids.owner(worker_count as int) + 1,
        {
            let item = list[i];
            let owner = find_owner(
                item.ids.brand,
                item.ids.class,
                item.ids.category,
                item.ids.manufacturer,
                worker_count,
            );
            entries.push(KeyEntry { key: item.key as i64, number: (owner + 1) as u16 });
        }
        assert(have_numbers(entries@));
        let table = CompactKeyTable::create(&entries)?;
        let owners = ItemOwners { table };
        proof {
            assert forall|key: int| #[trigger] owners.knows(key, wanted) by {
                owners.table_knows_each_key(entries@, list@, wanted, key);
            }
            listed_items_have_one_key_each(table, entries@, list@, wanted);
        }
        Ok(owners)
    }

    /// The worker that has the ids of the item with a key, if it is of the category and has
    /// four ids.
    #[inline(always)]
    pub fn find(&self, key: i32) -> (owner: Option<usize>)
        ensures
            match owner {
                Some(owner) => self.owner_of_key(key as int) == Some(owner as int),
                None => self.owner_of_key(key as int) is None,
            },
    {
        let number = self.table.find(key as i64);
        if number == 0 {
            None
        } else {
            Some((number - 1) as usize)
        }
    }
}

} // verus!
