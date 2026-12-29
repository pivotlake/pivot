//! A table that finds a small number by a key without searching: it has a place for every key
//! from the smallest to the largest. No two entries may have the same key.

use dispatch::UnaryError;
use sql_semantics::pipeline::operator::create_error;
use vstd::prelude::*;

verus! {

/// What the table finds for one key. The number is not zero.
#[derive(Clone, Copy)]
pub struct KeyEntry {
    pub key: i64,
    pub number: u16,
}

pub struct KeyTable {
    /// The key of the first place.
    first_key: i64,
    /// The number of each key, or 0 if no entry has the key.
    numbers: Vec<u16>,
}

/// How many places a table can have.
pub const MAX_PLACE_COUNT: i64 = 67_108_864;

/// Whether the entries before `end` all have numbers above zero.
pub open spec fn have_numbers(entries: Seq<KeyEntry>) -> bool {
    forall|j: int| 0 <= j < entries.len() ==> (#[trigger] entries[j]).number > 0
}

/// Whether an entry before `end` has this key and this number.
pub open spec fn has_entry(entries: Seq<KeyEntry>, end: int, key: int, number: u16) -> bool {
    exists|j: int| 0 <= j < end && (#[trigger] entries[j]).key == key && entries[j].number == number
}

/// Whether no entry before `end` has this key.
pub open spec fn has_no_entry(entries: Seq<KeyEntry>, end: int, key: int) -> bool {
    forall|j: int| 0 <= j < end ==> (#[trigger] entries[j]).key != key
}

/// Whether the entries before `end` all have different keys.
pub open spec fn have_different_keys(entries: Seq<KeyEntry>, end: int) -> bool {
    forall|j: int, k: int| 0 <= j < k < end ==> (#[trigger] entries[j]).key != (#[trigger] entries[k]).key
}

/// The smallest and the largest key of the entries, or `None` if there are none.
pub fn find_key_range(entries: &Vec<KeyEntry>) -> (range: Option<(i64, i64)>)
    ensures
        match range {
            Some((first, last)) => first <= last && forall|j: int|
                0 <= j < entries.len() ==> first <= (#[trigger] entries[j]).key <= last,
            None => entries.len() == 0,
        },
{
    if entries.len() == 0 {
        return None;
    }
    let mut first = entries[0].key;
    let mut last = entries[0].key;
    for i in 1..entries.len()
        invariant
            first <= last,
            forall|j: int| 0 <= j < i ==> first <= (#[trigger] entries[j]).key <= last,
    {
        let key = entries[i].key;
        if key < first {
            first = key;
        }
        if key > last {
            last = key;
        }
    }
    Some((first, last))
}

impl KeyTable {
    /// The number that the table has for a key.
    pub closed spec fn number_of(&self, key: int) -> Option<u16> {
        let place = key - self.first_key;
        if 0 <= place < self.numbers.len() && self.numbers[place] > 0 {
            Some(self.numbers[place])
        } else {
            None
        }
    }

    /// Whether the table has for this key what the entries before `end` have.
    pub open spec fn knows(&self, entries: Seq<KeyEntry>, end: int, key: int) -> bool {
        match self.number_of(key) {
            Some(number) => has_entry(entries, end, key, number),
            None => has_no_entry(entries, end, key),
        }
    }

    /// Whether the table has what the entries before `end` have, which all have different
    /// keys.
    pub open spec fn has_entries(&self, entries: Seq<KeyEntry>, end: int) -> bool {
        &&& have_different_keys(entries, end)
        &&& forall|key: int| #[trigger] self.knows(entries, end, key)
    }

    pub open spec fn is_table_of(&self, entries: Seq<KeyEntry>) -> bool {
        self.has_entries(entries, entries.len() as int)
    }

    /// One more entry with a key that the table has no number for.
    proof fn has_one_more_entry(self, before: Self, entries: Seq<KeyEntry>, end: int)
        requires
            0 <= end < entries.len(),
            before.has_entries(entries, end),
            entries[end].number > 0,
            self.first_key == before.first_key,
            0 <= entries[end].key - before.first_key < before.numbers.len(),
            before.numbers[entries[end].key - before.first_key] == 0,
            self.numbers@ == before.numbers@.update(
                entries[end].key - before.first_key,
                entries[end].number,
            ),
        ensures
            self.has_entries(entries, end + 1),
    {
        let added = entries[end];
        assert(before.knows(entries, end, added.key as int));
        assert(before.number_of(added.key as int) is None);
        assert forall|key: int| #[trigger] self.knows(entries, end + 1, key) by {
            assert(before.knows(entries, end, key));
            if key == added.key {
                assert(self.number_of(key) == Some(added.number));
                assert(entries[end].key == key && entries[end].number == added.number);
            } else {
                assert(self.number_of(key) == before.number_of(key));
                if let Some(number) = before.number_of(key) {
                    let j = choose|j: int|
                        0 <= j < end && (#[trigger] entries[j]).key == key && entries[j].number
                            == number;
                    assert(entries[j].key == key && entries[j].number == number);
                }
            }
        }
    }

    /// Creates the table of the entries. Fails if two of them have the same key, or if the
    /// keys are too far apart for a table.
    pub fn create(entries: &Vec<KeyEntry>) -> (result: Result<Self, UnaryError>)
        requires
            have_numbers(entries@),
        ensures
            result matches Ok(table) ==> table.is_table_of(entries@),
    {
        let (first_key, place_count) = match find_key_range(entries) {
            Some((first, last)) => {
                let place_count = last as i128 - first as i128 + 1;
                if place_count > MAX_PLACE_COUNT as i128 {
                    return Err(create_error("the keys are too far apart for a table"));
                }
                (first, place_count as usize)
            },
            None => (0, 0),
        };
        let mut numbers: Vec<u16> = Vec::with_capacity(place_count);
        for i in 0..place_count
            invariant
                numbers.len() == i,
                forall|j: int| 0 <= j < i ==> #[trigger] numbers[j] == 0,
        {
            numbers.push(0);
        }
        let mut table = KeyTable { first_key, numbers };
        assert(table.has_entries(entries@, 0)) by {
            assert forall|key: int| #[trigger] table.knows(entries@, 0, key) by {
                assert(table.number_of(key) is None);
            }
        }
        for i in 0..entries.len()
            invariant
                have_numbers(entries@),
                table.first_key == first_key,
                table.numbers.len() == place_count,
                forall|j: int|
                    0 <= j < entries.len() ==> 0 <= (#[trigger] entries[j]).key - first_key
                        < place_count,
                table.has_entries(entries@, i as int),
        {
            let entry = entries[i];
            let place = (entry.key as i128 - first_key as i128) as usize;
            if table.numbers[place] != 0 {
                return Err(create_error("two entries of a table have the same key"));
            }
            let ghost before = table;
            table.numbers[place] = entry.number;
            proof {
                table.has_one_more_entry(before, entries@, i as int);
            }
        }
        Ok(table)
    }

    /// The number of a key, or 0 if there is none.
    #[inline(always)]
    pub fn find(&self, key: i64) -> (number: u16)
        ensures
            self.number_of(key as int) == if number > 0 {
                Some(number)
            } else {
                None
            },
    {
        if key < self.first_key {
            return 0;
        }
        let place = key as i128 - self.first_key as i128;
        if place >= self.numbers.len() as i128 {
            return 0;
        }
        self.numbers[place as usize]
    }
}

/// An entry of a table is found by its key.
pub proof fn entry_is_found(table: KeyTable, entries: Seq<KeyEntry>, j: int)
    requires
        table.is_table_of(entries),
        0 <= j < entries.len(),
        entries[j].number > 0,
    ensures
        table.number_of(entries[j].key as int) == Some(entries[j].number),
{
    let key = entries[j].key as int;
    assert(table.knows(entries, entries.len() as int, key));
    if let Some(number) = table.number_of(key) {
        let k = choose|k: int|
            0 <= k < entries.len() && (#[trigger] entries[k]).key == key && entries[k].number
                == number;
        if k < j {
            assert(entries[k].key != entries[j].key);
        } else if j < k {
            assert(entries[j].key != entries[k].key);
        }
    } else {
        assert(entries[j].key != key);
    }
}

/// The entry that a number was found in.
pub proof fn find_entry_with(table: KeyTable, entries: Seq<KeyEntry>, key: int) -> (j: int)
    requires
        table.is_table_of(entries),
        table.number_of(key) is Some,
    ensures
        0 <= j < entries.len(),
        entries[j].key == key,
        entries[j].number == table.number_of(key)->Some_0,
{
    assert(table.knows(entries, entries.len() as int, key));
    let number = table.number_of(key)->Some_0;
    choose|j: int|
        0 <= j < entries.len() && (#[trigger] entries[j]).key == key && entries[j].number == number
}

/// Two entries with one key are the same entry.
pub proof fn entries_have_their_own_keys(table: KeyTable, entries: Seq<KeyEntry>, j: int, k: int)
    requires
        table.is_table_of(entries),
        0 <= j < entries.len(),
        0 <= k < entries.len(),
        entries[j].key == entries[k].key,
    ensures
        j == k,
{
    if j < k {
        assert(entries[j].key != entries[k].key);
    } else if k < j {
        assert(entries[k].key != entries[j].key);
    }
}

} // verus!
