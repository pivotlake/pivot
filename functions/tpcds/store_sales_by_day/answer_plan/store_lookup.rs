//! A table that finds the group of a store by its key, without a hash: the keys of the stores
//! are close together, so there is an entry for every key from the smallest to the largest.
//! Stores with the same name and id are one group, and the groups are numbered in the order in
//! which their first store is found.

use super::sales_by_day::{
    has_offset, is_kept_store, is_store_row, key_name_and_id, nothing_is_kept_of_no_rows,
    one_more_row_is_kept_if_it_passes,
    store_passes_with_its_offset, store_types, stores_with_offset,
};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item_are_among_all};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::bytes::are_same_bytes;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::operator::{evaluate_each, passes_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;
use vstd::slice::slice_to_vec;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A table has an entry for each key, so the keys must not be further apart than this. There
/// are no more groups than keys, and the answer has a row for each group.
pub const MAX_STORE_COUNT: usize = 0x1_0000;

/// What the table has for a key that no store has.
pub const NO_STORE: u32 = u32::MAX;

/// The digits of an offset are compared if they are fewer than these, see `offset_type`.
const OFFSET_LIMIT: i64 = 1_000_000_000_000;

/// The name and the id that the stores of a group have. Either can be NULL.
pub struct GroupKey {
    pub name: Option<Vec<u8>>,
    pub id: Option<Vec<u8>>,
}

pub open spec fn text_value(text: Option<Vec<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

impl GroupKey {
    /// The key of the group in SQL.
    pub open spec fn key(&self) -> Row {
        seq![text_value(self.name), text_value(self.id)]
    }
}

pub open spec fn group_keys(groups: Seq<GroupKey>) -> Seq<Row> {
    groups.map_values(|group: GroupKey| group.key())
}

/// Whether no two groups have the same key.
pub open spec fn have_own_keys(keys: Seq<Row>) -> bool {
    forall|g: int, h: int|
        #![trigger keys[g], keys[h]]
        0 <= g < keys.len() && 0 <= h < keys.len() && g != h ==> keys[g] != keys[h]
}

/// With one more key that none of the groups has, still no two groups have the same key.
proof fn a_new_key_is_its_own(keys: Seq<Row>, key: Row)
    requires
        have_own_keys(keys),
        forall|g: int| 0 <= g < keys.len() ==> #[trigger] keys[g] != key,
    ensures
        have_own_keys(keys.push(key)),
{
    let all_keys = keys.push(key);
    assert forall|g: int, h: int|
        #![trigger all_keys[g], all_keys[h]]
        0 <= g < all_keys.len() && 0 <= h < all_keys.len() && g != h implies all_keys[g]
        != all_keys[h] by {
        if g < keys.len() && h < keys.len() {
            assert(keys[g] != keys[h]);
        }
    }
}

fn is_same_text(text: &Option<Vec<u8>>, other: Option<&[u8]>) -> (is_same: bool)
    ensures
        is_same == (text_value(*text) == value_or_null(other)),
{
    match (text, other) {
        (Some(text), Some(other)) => are_same_bytes(text.as_slice(), other),
        (None, None) => true,
        _ => false,
    }
}

fn copy_text(text: Option<&[u8]>) -> (copy: Option<Vec<u8>>)
    ensures
        text_value(copy) == value_or_null(text),
{
    match text {
        Some(text) => Some(slice_to_vec(text)),
        None => None,
    }
}

pub fn are_same_texts(text: &Option<Vec<u8>>, other: &Option<Vec<u8>>) -> (is_same: bool)
    ensures
        is_same == (text_value(*text) == text_value(*other)),
{
    match (text, other) {
        (Some(text), Some(other)) => are_same_bytes(text.as_slice(), other.as_slice()),
        (None, None) => true,
        _ => false,
    }
}

/// Whether the groups have the same names and ids, in the same order.
pub fn have_same_keys(groups: &Vec<GroupKey>, others: &Vec<GroupKey>) -> (are_same: bool)
    ensures
        are_same ==> group_keys(groups@) == group_keys(others@),
{
    if groups.len() != others.len() {
        return false;
    }
    for group in 0..groups.len()
        invariant
            groups.len() == others.len(),
            forall|g: int|
                0 <= g < group ==> #[trigger] group_keys(groups@)[g] == group_keys(others@)[g],
    {
        let (key, other_key) = (&groups[group], &others[group]);
        if !are_same_texts(&key.name, &other_key.name) || !are_same_texts(&key.id, &other_key.id) {
            return false;
        }
        assert(group_keys(groups@)[group as int] == key.key());
        assert(group_keys(others@)[group as int] == other_key.key());
    }
    assert(group_keys(groups@) =~= group_keys(others@));
    true
}

/// The group with the name and the id, if there is one.
fn find_group(groups: &Vec<GroupKey>, name: Option<&[u8]>, id: Option<&[u8]>) -> (found: Option<
    usize,
>)
    ensures
        match found {
            Some(group) => group < groups.len() && group_keys(groups@)[group as int] == seq![
                value_or_null(name),
                value_or_null(id),
            ],
            None => forall|g: int|
                0 <= g < groups.len() ==> #[trigger] group_keys(groups@)[g] != seq![
                    value_or_null(name),
                    value_or_null(id),
                ],
        },
{
    let ghost key = seq![value_or_null(name), value_or_null(id)];
    for group in 0..groups.len()
        invariant
            key == seq![value_or_null(name), value_or_null(id)],
            forall|g: int| 0 <= g < group ==> #[trigger] group_keys(groups@)[g] != key,
    {
        let ghost own_key = group_keys(groups@)[group as int];
        assert(own_key == groups[group as int].key());
        assert(own_key[0] == text_value(groups[group as int].name));
        assert(own_key[1] == text_value(groups[group as int].id));
        assert(key[0] == value_or_null(name) && key[1] == value_or_null(id));
        if is_same_text(&groups[group].name, name) && is_same_text(&groups[group].id, id) {
            assert(own_key =~= key);
            return Some(group);
        }
    }
    None
}

/// The offset of a store with these digits, which is NULL if there are none.
pub open spec fn offset_value(digits: Option<i64>) -> Value {
    match digits {
        Some(digits) => Value::Decimal { digits: digits as int, scale: 2 },
        None => Value::Null,
    }
}

/// Whether an offset with these digits is the one that is asked for. `None` if it has too many
/// digits to be compared.
fn is_offset(digits: Option<i64>, offset: Option<i32>) -> (is_same: Option<bool>)
    ensures
        is_same matches Some(is_same) ==> {
            &&& digits matches Some(digits) ==> -OFFSET_LIMIT < digits < OFFSET_LIMIT
            &&& is_same == (digits matches Some(digits) && offset matches Some(hours) && digits
                == hours * 100)
        },
{
    match digits {
        Some(digits) => {
            if digits <= -OFFSET_LIMIT || digits >= OFFSET_LIMIT {
                return None;
            }
            match offset {
                Some(hours) => Some(digits == hours as i64 * 100),
                None => Some(false),
            }
        },
        None => Some(false),
    }
}

/// Whether `group` is for the key `store`, and `row` is the only store with it.
pub open spec fn is_group_of(group: u32, row: Row, store: int, stores: Rows, keys: Seq<Row>) -> bool {
    &&& stores.count(row) == 1
    &&& row[0] == Value::Integer(store)
    &&& group < keys.len()
    &&& keys[group as int] == seq![row[1], row[2]]
}

/// Whether the store `row` has its entry.
pub open spec fn has_group_entry(first: int, entries: Seq<u32>, rows: Seq<Row>, row: Row) -> bool {
    row[0] matches Value::Integer(store) && first <= store < first + entries.len() && entries[store
        - first] != NO_STORE && rows[store - first] == row
}

/// Whether `entries` are the table of `stores`, where `rows[j]` is the store of entry `j`.
pub open spec fn are_groups_of(
    first: int,
    entries: Seq<u32>,
    rows: Seq<Row>,
    stores: Rows,
    keys: Seq<Row>,
) -> bool {
    &&& rows.len() == entries.len()
    &&& forall|j: int|
        0 <= j < entries.len() && #[trigger] entries[j] != NO_STORE ==> is_group_of(
            entries[j],
            rows[j],
            first + j,
            stores,
            keys,
        )
    &&& forall|row: Row| #[trigger]
        stores.count(row) > 0 && row[0] != Value::Null ==> has_group_entry(
            first,
            entries,
            rows,
            row,
        )
}

/// A store without a key is in no entry.
proof fn add_store_without_key(
    first: int,
    entries: Seq<u32>,
    rows: Seq<Row>,
    stores: Rows,
    keys: Seq<Row>,
    row: Row,
)
    requires
        are_groups_of(first, entries, rows, stores, keys),
        row[0] == Value::Null,
    ensures
        are_groups_of(first, entries, rows, stores.insert(row), keys),
{
    let all = stores.insert(row);
    assert forall|j: int| 0 <= j < entries.len() && #[trigger] entries[j] != NO_STORE implies is_group_of(
        entries[j],
        rows[j],
        first + j,
        all,
        keys,
    ) by {
        assert(is_group_of(entries[j], rows[j], first + j, stores, keys));
        assert(rows[j] != row);
    }
    assert forall|other: Row| #[trigger] all.count(other) > 0 && other[0] != Value::Null implies has_group_entry(
        first,
        entries,
        rows,
        other,
    ) by {
        assert(stores.count(other) > 0);
    }
}

/// A store whose key has no entry yet gets it. Its group can be a new one.
proof fn add_store_with_key(
    first: int,
    entries: Seq<u32>,
    rows: Seq<Row>,
    stores: Rows,
    keys: Seq<Row>,
    all_keys: Seq<Row>,
    row: Row,
    index: int,
    group: u32,
)
    requires
        are_groups_of(first, entries, rows, stores, keys),
        keys.is_prefix_of(all_keys),
        0 <= index < entries.len(),
        entries[index] == NO_STORE,
        row[0] == Value::Integer(first + index),
        group != NO_STORE,
        group < all_keys.len(),
        all_keys[group as int] == seq![row[1], row[2]],
    ensures
        are_groups_of(
            first,
            entries.update(index, group),
            rows.update(index, row),
            stores.insert(row),
            all_keys,
        ),
{
    let all = stores.insert(row);
    let new_entries = entries.update(index, group);
    let new_rows = rows.update(index, row);
    assert forall|j: int|
        0 <= j < new_entries.len() && #[trigger] new_entries[j] != NO_STORE implies is_group_of(
        new_entries[j],
        new_rows[j],
        first + j,
        all,
        all_keys,
    ) by {
        if j == index {
            if stores.count(row) > 0 {
                assert(has_group_entry(first, entries, rows, row));
            }
        } else {
            assert(entries[j] != NO_STORE);
            assert(is_group_of(entries[j], rows[j], first + j, stores, keys));
            assert(rows[j] != row);
            assert(all_keys[entries[j] as int] == keys[entries[j] as int]);
        }
    }
    assert forall|other: Row| #[trigger] all.count(other) > 0 && other[0] != Value::Null implies has_group_entry(
        first,
        new_entries,
        new_rows,
        other,
    ) by {
        if other != row {
            assert(stores.count(other) > 0);
            assert(has_group_entry(first, entries, rows, other));
        }
    }
}

/// Whether `batches` have all `stores`, in their four columns.
pub open spec fn are_store_batches(batches: Seq<RecordBatch>, stores: Rows) -> bool {
    &&& rows_of_items(batches, rows_in()) == stores
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == store_types()
    &&& forall|row: Row| #[trigger] stores.count(row) > 0 ==> is_store_row(row)
}

/// The smallest and the largest key of the stores with the offset, if there is one. Fails if
/// the offset of a store has too many digits to be compared.
fn find_key_range(batches: &[RecordBatch], offset: Option<i32>) -> (range: Result<
    Option<(i32, i32)>,
    UnaryError,
>)
    requires
        forall|b: int|
            0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == store_types(),
    ensures
        range matches Ok(Some((smallest, largest))) ==> smallest <= largest,
{
    let mut range: Option<(i32, i32)> = None;
    for b in 0..batches.len()
        invariant
            forall|b: int|
                0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == store_types(),
            range matches Some((smallest, largest)) ==> smallest <= largest,
    {
        let batch = &batches[b];
        assert(batch.column_types() == store_types());
        let with_digits = batch.reinterpret_column(1, Type::Int64)?;
        let keys = batch.read_column::<i32>(0);
        let digits = with_digits.read_column::<i64>(1);
        let row_count = batch.count_rows();
        for i in 0..row_count
            invariant
                keys@.len() == row_count,
                digits@.len() == row_count,
                range matches Some((smallest, largest)) ==> smallest <= largest,
        {
            let Some(is_kept) = is_offset(digits.read(i), offset) else {
                return Err(create_error("the offset of a store has too many digits"));
            };
            if is_kept {
                if let Some(key) = keys.read(i) {
                    range = match range {
                        Some((smallest, largest)) => Some(
                            (
                                if key < smallest {
                                    key
                                } else {
                                    smallest
                                },
                                if key > largest {
                                    key
                                } else {
                                    largest
                                },
                            ),
                        ),
                        None => Some((key, key)),
                    };
                }
            }
        }
    }
    Ok(range)
}

/// Finds the group of a store by its key.
pub struct StoreLookup {
    /// The key of the first entry.
    first: i32,
    /// The group of the store with each key, or `NO_STORE`.
    entries: Vec<u32>,
    /// The name and the id of each group.
    groups: Arc<Vec<GroupKey>>,
    /// The store of each entry that has one.
    rows: Ghost<Seq<Row>>,
}

impl StoreLookup {
    /// The keys of the groups.
    pub closed spec fn keys(&self) -> Seq<Row> {
        group_keys(self.groups@)
    }

    /// The name and the id of each group, which every worker's sums and the answer are for.
    pub fn share_groups(&self) -> (groups: Arc<Vec<GroupKey>>)
        ensures
            group_keys(groups@) == self.keys(),
    {
        self.groups.clone()
    }

    /// Whether it is the table of `stores`, which have a key, a name and an id each.
    pub closed spec fn is_right(&self, stores: Rows) -> bool {
        &&& self.first + self.entries.len() <= i32::MAX + 1
        &&& self.groups.len() <= MAX_STORE_COUNT
        &&& have_own_keys(self.keys())
        &&& forall|row: Row| #[trigger] stores.count(row) > 0 ==> is_kept_store(row)
        &&& are_groups_of(self.first as int, self.entries@, self.rows@, stores, self.keys())
    }

    pub proof fn groups_are_right(&self, stores: Rows)
        requires
            self.is_right(stores),
        ensures
            self.keys().len() <= MAX_STORE_COUNT,
            have_own_keys(self.keys()),
            forall|row: Row| #[trigger] stores.count(row) > 0 ==> is_kept_store(row),
    {
    }

    /// The table of those of `stores` that have the offset. The stores are the rows of
    /// `batches`. Fails if two stores with the offset have the same key, if their keys are too
    /// far apart for a table, or if an offset has too many digits to be compared.
    #[verifier::rlimit(40)]
    pub fn create(batches: &[RecordBatch], offset: Option<i32>, stores: Ghost<Rows>) -> (lookup:
        Result<Self, UnaryError>)
        requires
            are_store_batches(batches@, stores@),
        ensures
            lookup matches Ok(lookup) ==> lookup.is_right(
                stores_with_offset(stores@, value_or_null(offset)),
            ),
    {
        let ghost offset_asked = value_or_null(offset);
        let (first, store_count) = match find_key_range(batches, offset)? {
            Some((smallest, largest)) => {
                let count = largest as i64 - smallest as i64 + 1;
                if count > MAX_STORE_COUNT as i64 {
                    return Err(create_error("the keys of the stores are too far apart"));
                }
                (smallest, count as usize)
            },
            None => (0, 0),
        };
        let mut entries: Vec<u32> = Vec::with_capacity(store_count);
        for j in 0..store_count
            invariant
                entries.len() == j,
                forall|k: int| 0 <= k < j ==> #[trigger] entries[k] == NO_STORE,
        {
            entries.push(NO_STORE);
        }
        let mut groups: Vec<GroupKey> = Vec::new();
        let ghost mut rows = Seq::new(store_count as nat, |j: int| Seq::<Value>::empty());
        let ghost mut seen = Multiset::<Row>::empty();
        let ghost mut kept = Multiset::<Row>::empty();
        assert(batches@.take(0) =~= Seq::<RecordBatch>::empty());
        proof {
            nothing_is_kept_of_no_rows(has_offset(offset_asked), key_name_and_id());
        }
        for b in 0..batches.len()
            invariant
                are_store_batches(batches@, stores@),
                offset_asked == value_or_null(offset),
                entries.len() == store_count,
                first + store_count <= i32::MAX + 1,
                groups.len() <= MAX_STORE_COUNT,
                have_own_keys(group_keys(groups@)),
                seen == rows_of_items(batches@.take(b as int), rows_in()),
                kept == stores_with_offset(seen, offset_asked),
                forall|row: Row| #[trigger] kept.count(row) > 0 ==> is_kept_store(row),
                are_groups_of(first as int, entries@, rows, kept, group_keys(groups@)),
        {
            let batch = &batches[b];
            let ghost batch_rows = batch.rows();
            let ghost seen_before = seen;
            let ghost offset_type = store_types()[1];
            proof {
                assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
                assert(batches@.take(b + 1).last() == batches@[b as int]);
                assert(batch.column_types() == store_types());
                assert(batch_rows.take(0) =~= Seq::<Row>::empty());
                assert(seen_before.add(batch_rows.take(0).to_multiset()) =~= seen_before);
                rows_of_one_item_are_among_all(batches@, b as int, rows_in());
                assert forall|j: int| 0 <= j < batch_rows.len() implies is_store_row(
                    #[trigger] batch_rows[j],
                ) by {
                    assert(batch_rows.to_multiset().count(batch_rows[j]) > 0);
                    assert(stores@.count(batch_rows[j]) > 0);
                }
            }
            let with_digits = batch.reinterpret_column(1, Type::Int64)?;
            let store_keys = batch.read_column::<i32>(0);
            let digits = with_digits.read_column::<i64>(1);
            let names = batch.read_column::<&[u8]>(2);
            let ids = batch.read_column::<&[u8]>(3);
            let row_count = batch.count_rows();
            proof {
                assert forall|j: int| 0 <= j < batch_rows.len() implies (#[trigger] batch_rows[j])[1]
                    == offset_value(digits@[j]) by {
                    assert(is_store_row(batch_rows[j]));
                    let changed = with_digits.rows()[j];
                    assert(changed == batch_rows[j].update(
                        1,
                        reinterpret(batch_rows[j][1], offset_type, Type::Int64),
                    ));
                    assert(changed[1] == value_or_null(digits@[j]));
                }
            }
            for i in 0..row_count
                invariant
                    offset_asked == value_or_null(offset),
                    entries.len() == store_count,
                    first + store_count <= i32::MAX + 1,
                    groups.len() <= MAX_STORE_COUNT,
                    have_own_keys(group_keys(groups@)),
                    row_count == batch_rows.len(),
                    store_keys@.len() == row_count,
                    digits@.len() == row_count,
                    names@.len() == row_count,
                    ids@.len() == row_count,
                    forall|j: int|
                        0 <= j < row_count ==> {
                            &&& is_store_row(#[trigger] batch_rows[j])
                            &&& batch_rows[j][0] == value_or_null(store_keys@[j])
                            &&& batch_rows[j][1] == offset_value(digits@[j])
                            &&& batch_rows[j][2] == value_or_null(names@[j])
                            &&& batch_rows[j][3] == value_or_null(ids@[j])
                        },
                    seen == seen_before.add(batch_rows.take(i as int).to_multiset()),
                    kept == stores_with_offset(seen, offset_asked),
                    forall|row: Row| #[trigger] kept.count(row) > 0 ==> is_kept_store(row),
                    are_groups_of(first as int, entries@, rows, kept, group_keys(groups@)),
            {
                let ghost row = batch_rows[i as int];
                let ghost seen_earlier = seen;
                let ghost kept_earlier = kept;
                let ghost kept_row = seq![row[0], row[2], row[3]];
                let ghost keys_earlier = group_keys(groups@);
                let Some(is_kept) = is_offset(digits.read(i), offset) else {
                    return Err(create_error("the offset of a store has too many digits"));
                };
                proof {
                    assert(batch_rows.take(i + 1) =~= batch_rows.take(i as int).push(row));
                    seen = seen_earlier.insert(row);
                    assert(seen =~= seen_before.add(batch_rows.take(i + 1).to_multiset()));
                    one_more_row_is_kept_if_it_passes(
                        seen_earlier,
                        row,
                        has_offset(offset_asked),
                        key_name_and_id(),
                    );
                    store_passes_with_its_offset(row, offset_asked);
                    assert(is_kept == passes_all(has_offset(offset_asked), row));
                    assert(evaluate_each(key_name_and_id(), row) =~= kept_row);
                    assert(is_kept_store(kept_row));
                }
                if !is_kept {
                    continue;
                }
                proof {
                    kept = kept_earlier.insert(kept_row);
                }
                match store_keys.read(i) {
                    Some(key) => {
                        if key < first {
                            return Err(create_error("a store was not counted"));
                        }
                        let index = (key as i64 - first as i64) as usize;
                        if index >= store_count {
                            return Err(create_error("a store was not counted"));
                        }
                        if entries[index] != NO_STORE {
                            return Err(create_error("two stores have the same key"));
                        }
                        let (name, id) = (names.read(i), ids.read(i));
                        let group = match find_group(&groups, name, id) {
                            Some(group) => group,
                            None => {
                                if groups.len() >= MAX_STORE_COUNT {
                                    return Err(create_error("there are too many stores"));
                                }
                                let key = GroupKey { name: copy_text(name), id: copy_text(id) };
                                assert(key.key() =~= seq![kept_row[1], kept_row[2]]);
                                groups.push(key);
                                proof {
                                    assert(group_keys(groups@) =~= keys_earlier.push(key.key()));
                                    a_new_key_is_its_own(keys_earlier, key.key());
                                }
                                groups.len() - 1
                            },
                        };
                        proof {
                            add_store_with_key(
                                first as int,
                                entries@,
                                rows,
                                kept_earlier,
                                keys_earlier,
                                group_keys(groups@),
                                kept_row,
                                index as int,
                                group as u32,
                            );
                            rows = rows.update(index as int, kept_row);
                        }
                        entries[index] = group as u32;
                    },
                    None => {
                        proof {
                            add_store_without_key(
                                first as int,
                                entries@,
                                rows,
                                kept_earlier,
                                keys_earlier,
                                kept_row,
                            );
                        }
                    },
                }
            }
            proof {
                assert(batch_rows.take(batch_rows.len() as int) =~= batch_rows);
            }
        }
        assert(batches@.take(batches.len() as int) =~= batches@);
        Ok(StoreLookup { first, entries, groups: Arc::new(groups), rows: Ghost(rows) })
    }

    /// The group of the only store with the key `store`, and that store. `None` if no store has
    /// it.
    pub fn find(&self, store: i32, stores: Ghost<Rows>) -> (found: (Option<u32>, Ghost<Row>))
        requires
            self.is_right(stores@),
        ensures
            match found.0 {
                Some(group) => {
                    let row = found.1@;
                    &&& is_group_of(group, row, store as int, stores@, self.keys())
                    &&& forall|other: Row| #[trigger]
                        stores@.count(other) > 0 && other[0] == Value::Integer(store as int)
                            ==> other == row
                },
                None => forall|other: Row| #[trigger]
                    stores@.count(other) > 0 ==> other[0] != Value::Integer(store as int),
            },
    {
        let ghost no_row = Seq::<Value>::empty();
        proof {
            assert forall|other: Row| #[trigger]
                stores@.count(other) > 0 && other[0] == Value::Integer(
                    store as int,
                ) implies has_group_entry(self.first as int, self.entries@, self.rows@, other) by {}
        }
        if store < self.first {
            return (None, Ghost(no_row));
        }
        let index = (store as i64 - self.first as i64) as usize;
        if index >= self.entries.len() {
            return (None, Ghost(no_row));
        }
        let group = self.entries[index];
        if group != NO_STORE {
            (Some(group), Ghost(self.rows@[index as int]))
        } else {
            (None, Ghost(no_row))
        }
    }
}

} // verus!
