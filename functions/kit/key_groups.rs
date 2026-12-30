//! Looks up the rows of a small table by a key that is an integer, and puts the rows with the
//! same name into one group.

use super::joins_by_key::{
    has_key, is_keyed, row_with_key, row_with_new_key_adds_it, row_without_key_adds_none,
};
use dispatch::UnaryError;
use sql_semantics::pipeline::bytes::are_same_bytes;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What a key has that is not the key of a row.
pub const NO_GROUP: u32 = u32::MAX;

pub open spec fn text_value(text: Option<Vec<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

pub fn as_slice(text: &Option<Vec<u8>>) -> (slice: Option<&[u8]>)
    ensures
        value_or_null(slice) == text_value(*text),
{
    match text {
        Some(text) => Some(text.as_slice()),
        None => None,
    }
}

pub fn is_same_text(stored: &Option<Vec<u8>>, text: Option<&[u8]>) -> (is_same: bool)
    ensures
        is_same == (text_value(*stored) == value_or_null(text)),
{
    match (stored, text) {
        (Some(stored), Some(text)) => are_same_bytes(stored.as_slice(), text),
        (None, None) => true,
        _ => false,
    }
}

fn copy_text(text: Option<&[u8]>) -> (copy: Option<Vec<u8>>)
    ensures
        text_value(copy) == value_or_null(text),
{
    match text {
        Some(text) => Some(vstd::slice::slice_to_vec(text)),
        None => None,
    }
}

/// The group of each key, and the name of each group. Two groups have different names.
pub struct KeyGroups {
    /// The key of the first place in `groups`.
    pub first_key: i32,
    /// The group of each key from the first one on, or `NO_GROUP`.
    pub groups: Vec<u32>,
    pub names: Vec<Option<Vec<u8>>>,
    /// The rows that were added.
    pub rows: Ghost<Rows>,
    /// The column of a row that has its key.
    pub key_column: Ghost<int>,
    /// How many columns a row has.
    pub width: Ghost<int>,
    /// The name of a row.
    pub name_of: Ghost<spec_fn(Row) -> Value>,
}

impl KeyGroups {
    pub open spec fn name(&self, group: int) -> Value {
        text_value(self.names[group])
    }

    pub open spec fn group_of(&self, key: int) -> Option<int> {
        let place = key - self.first_key;
        if 0 <= place < self.groups.len() && self.groups[place] != NO_GROUP {
            Some(self.groups[place] as int)
        } else {
            None
        }
    }

    pub open spec fn is_right(&self) -> bool {
        &&& is_keyed(self.rows@, self.key_column@, self.width@)
        &&& self.names.len() < NO_GROUP
        &&& forall|i: int, j: int| 0 <= i < j < self.names.len() ==> self.name(i) != self.name(j)
        &&& forall|key: int|
            match #[trigger] self.group_of(key) {
                Some(group) => {
                    &&& 0 <= group < self.names.len()
                    &&& has_key(self.rows@, self.key_column@, key)
                    &&& (self.name_of@)(row_with_key(self.rows@, self.key_column@, key))
                        == self.name(group)
                },
                None => !has_key(self.rows@, self.key_column@, key),
            }
    }

    /// Groups for the `key_count` keys from `first_key` on, of rows that are added later.
    pub fn create(
        first_key: i32,
        key_count: usize,
        key_column: Ghost<int>,
        width: Ghost<int>,
        name_of: Ghost<spec_fn(Row) -> Value>,
    ) -> (key_groups: Self)
        requires
            0 <= key_column@ < width@,
        ensures
            key_groups.is_right(),
            key_groups.rows@ == Multiset::<Row>::empty(),
            key_groups.key_column == key_column,
            key_groups.width == width,
            key_groups.name_of == name_of,
            key_groups.names.len() == 0,
    {
        let mut groups = Vec::new();
        while groups.len() < key_count
            invariant
                forall|i: int| 0 <= i < groups.len() ==> groups[i] == NO_GROUP,
            decreases key_count - groups.len(),
        {
            groups.push(NO_GROUP);
        }
        let key_groups = KeyGroups {
            first_key,
            groups,
            names: Vec::new(),
            rows: Ghost(Multiset::empty()),
            key_column,
            width,
            name_of,
        };
        assert(forall|key: int| (#[trigger] key_groups.group_of(key)) is None);
        key_groups
    }

    /// The group of the row with a key, or `NO_GROUP` if no row has the key.
    #[inline(always)]
    pub fn find(&self, key: i32) -> (group: u32)
        ensures
            match self.group_of(key as int) {
                Some(found) => group == found && group != NO_GROUP,
                None => group == NO_GROUP,
            },
    {
        let place = key as i64 - self.first_key as i64;
        if place >= 0 && (place as usize) < self.groups.len() {
            self.groups[place as usize]
        } else {
            NO_GROUP
        }
    }

    /// Adds a row. Fails if another row has its key, or if the key is not one of those that there
    /// is a place for.
    pub fn add(&mut self, key: Option<i32>, name: Option<&[u8]>, row: Ghost<Row>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_right(),
            row@.len() == old(self).width@,
            row@[old(self).key_column@] == value_or_null(key),
            (old(self).name_of@)(row@) == value_or_null(name),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).rows@ == old(self).rows@.insert(row@)
                &&& final(self).key_column == old(self).key_column
                &&& final(self).width == old(self).width
                &&& final(self).name_of == old(self).name_of
            },
    {
        let ghost before = *self;
        let ghost (column, width) = (self.key_column@, self.width@);
        let ghost rows = self.rows@;
        let ghost all = rows.insert(row@);
        let Some(key) = key else {
            self.rows = Ghost(all);
            proof {
                let after = *self;
                row_without_key_adds_none(rows, row@, column, width);
                assert(value_or_null(key) == Value::Null);
                assert forall|other: int|
                    match #[trigger] after.group_of(other) {
                        Some(found) => {
                            &&& 0 <= found < after.names.len()
                            &&& has_key(all, column, other)
                            &&& (after.name_of@)(row_with_key(all, column, other)) == after.name(
                                found,
                            )
                        },
                        None => !has_key(all, column, other),
                    } by {
                    assert(after.group_of(other) == before.group_of(other));
                }
                assert(is_keyed(after.rows@, after.key_column@, after.width@));
                assert(after.names == before.names);
                assert forall|i: int, j: int| 0 <= i < j < after.names.len() implies after.name(i)
                    != after.name(j) by {
                    assert(after.name(i) == before.name(i));
                    assert(after.name(j) == before.name(j));
                }
                assert(after.is_right());
            }
            return Ok(());
        };
        let place = key as i64 - self.first_key as i64;
        if place < 0 || place as usize >= self.groups.len() {
            return Err(create_error("a key is outside of the keys that were found first"));
        }
        let place = place as usize;
        if self.groups[place] != NO_GROUP {
            return Err(create_error("two rows of a table have the same key"));
        }
        assert(before.group_of(key as int) is None);
        let mut group = self.names.len();
        let mut i = 0;
        while i < self.names.len()
            invariant
                *self == before,
                i <= self.names.len(),
                group <= self.names.len(),
                group == self.names.len() ==> forall|j: int|
                    0 <= j < i ==> self.name(j) != value_or_null(name),
                group < self.names.len() ==> self.name(group as int) == value_or_null(name),
            decreases self.names.len() - i,
        {
            if group == self.names.len() && is_same_text(&self.names[i], name) {
                group = i;
            }
            i += 1;
        }
        if group == self.names.len() {
            if group >= (NO_GROUP - 1) as usize {
                return Err(create_error("a table has too many groups"));
            }
            self.names.push(copy_text(name));
        }
        self.groups.set(place, group as u32);
        self.rows = Ghost(all);
        proof {
            let after = *self;
            row_with_new_key_adds_it(rows, row@, column, width, key as int);
            assert forall|other: int|
                match #[trigger] after.group_of(other) {
                    Some(found) => {
                        &&& 0 <= found < after.names.len()
                        &&& has_key(all, column, other)
                        &&& (after.name_of@)(row_with_key(all, column, other)) == after.name(found)
                    },
                    None => !has_key(all, column, other),
                } by {
                if other != key {
                    assert(after.group_of(other) == before.group_of(other));
                    if let Some(found) = before.group_of(other) {
                        assert(after.name(found) == before.name(found));
                    }
                }
            }
            assert forall|i: int, j: int| 0 <= i < j < after.names.len() implies after.name(i)
                != after.name(j) by {
                assert(after.name(i) == before.name(i));
                if j < before.names.len() {
                    assert(after.name(j) == before.name(j));
                }
            }
        }
        Ok(())
    }
}

} // verus!
