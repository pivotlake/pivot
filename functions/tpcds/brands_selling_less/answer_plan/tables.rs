//! The items and the dates as they are read, and the list of the items of the category that
//! have all four ids.
//!
//! An item is read as its key, its category and its four ids, and a date as its key and its
//! year. Batches of both come in one list: those with six columns have items.

use super::answers::are_ids;
use super::details::are_same;
use super::wanted::{ids_of_item, is_category_item, is_item_with, owner_of, owner_of_ids};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{rows_of_items, rows_of_one_item_are_among_all};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::bytes::are_same_bytes;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub open spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

pub open spec fn date_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

/// Whether the row has what is read of an item, each of which can be NULL.
pub open spec fn is_item_row(row: Row) -> bool {
    &&& row.len() == 6
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<&[u8]>(row, 1)
    &&& is_null_or::<i32>(row, 2)
    &&& is_null_or::<i32>(row, 3)
    &&& is_null_or::<i32>(row, 4)
    &&& is_null_or::<i32>(row, 5)
}

/// Whether the row has the key and the year of a date, each of which can be NULL.
pub open spec fn is_date_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
}

pub open spec fn are_item_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_item_row(row)
}

pub open spec fn are_date_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_date_row(row)
}

/// The rows of a batch if it has this many columns, and otherwise nothing.
pub open spec fn rows_of_width(width: nat) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch|
        if batch.column_types().len() == width {
            rows_in()(batch)
        } else {
            Multiset::empty()
        }
}

/// Whether these are batches with all `items` and all `dates`.
pub open spec fn are_tables_of(batches: Seq<RecordBatch>, items: Rows, dates: Rows) -> bool {
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == item_types()
            || batches[b].column_types() == date_types()
    &&& rows_of_items(batches, rows_of_width(6)) == items
    &&& rows_of_items(batches, rows_of_width(2)) == dates
    &&& are_item_rows(items)
    &&& are_date_rows(dates)
}

/// The ids of the brand, the class, the category and the manufacturer of an item.
#[derive(Clone, Copy)]
pub struct Ids {
    pub brand: i32,
    pub class: i32,
    pub category: i32,
    pub manufacturer: i32,
}

impl Ids {
    /// The four ids as the plan has them.
    pub open spec fn values(self) -> Seq<Value> {
        seq![
            Value::Integer(self.brand as int),
            Value::Integer(self.class as int),
            Value::Integer(self.category as int),
            Value::Integer(self.manufacturer as int),
        ]
    }

    /// The worker that has these ids.
    pub open spec fn owner(self, worker_count: int) -> int {
        owner_of_ids(self.brand, self.class, self.category, self.manufacturer, worker_count)
    }

    pub fn is_same(&self, other: &Ids) -> (is_same: bool)
        ensures
            is_same == (self.values() == other.values()),
            is_same == (*self == *other),
    {
        proof {
            self.differs_from_other_ids(*other);
        }
        self.brand == other.brand && self.class == other.class && self.category == other.category
            && self.manufacturer == other.manufacturer
    }

    /// Other ids are other values, and these are four ids.
    pub proof fn differs_from_other_ids(self, other: Ids)
        ensures
            (self.values() == other.values()) == (self == other),
            are_ids(self.values()),
            owner_of(self.values(), 1) == self.owner(1),
    {
        if self.values() == other.values() {
            assert(self.values()[0] == other.values()[0]);
            assert(self.values()[1] == other.values()[1]);
            assert(self.values()[2] == other.values()[2]);
            assert(self.values()[3] == other.values()[3]);
        }
    }

    /// The worker that has the values is the one that has the ids.
    pub proof fn has_owner_of_values(self, worker_count: int)
        ensures
            owner_of(self.values(), worker_count) == self.owner(worker_count),
            are_ids(self.values()),
    {
    }
}

/// An item of the category with four ids.
#[derive(Clone, Copy)]
pub struct CategoryItem {
    pub key: u32,
    pub ids: Ids,
}

/// Whether the entry has the key and the ids of an item.
pub open spec fn is_entry_of_item(entry: CategoryItem, item: Row) -> bool {
    item[0] == Value::Integer(entry.key as int) && ids_of_item(item) == entry.ids.values()
}

/// Whether the list has an entry with the key and the ids of an item.
pub open spec fn is_listed(list: Seq<CategoryItem>, item: Row) -> bool {
    exists|j: int| 0 <= j < list.len() && is_entry_of_item(#[trigger] list[j], item)
}

/// Whether every entry of the list has the key and the ids of an item of the category.
pub open spec fn lists_only_items(list: Seq<CategoryItem>, items: Rows, category: Value) -> bool {
    forall|j: int|
        0 <= j < list.len() ==> is_item_with(
            items,
            category,
            Value::Integer((#[trigger] list[j]).key as int),
            list[j].ids.values(),
        )
}

/// Whether the list has every one of `items` that is of the category and has a key and four
/// ids.
pub open spec fn lists_all_items(list: Seq<CategoryItem>, items: Rows, category: Value) -> bool {
    forall|item: Row|
        #![trigger items.count(item)]
        items.count(item) > 0 && is_category_item(item, category) ==> is_listed(list, item)
}

/// Whether the list has the items of the category with a key and four ids, and nothing else.
pub open spec fn are_items_of(list: Seq<CategoryItem>, items: Rows, category: Value) -> bool {
    lists_only_items(list, items, category) && lists_all_items(list, items, category)
}

/// The category as the plan has it.
pub open spec fn category_value(category: Option<Vec<u8>>) -> Value {
    match category {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

/// A list that has an item still has it with one more entry.
proof fn listed_items_stay_listed(list: Seq<CategoryItem>, entry: CategoryItem, item: Row)
    requires
        is_listed(list, item),
    ensures
        is_listed(list.push(entry), item),
{
    let j = choose|j: int| 0 <= j < list.len() && is_entry_of_item(#[trigger] list[j], item);
    assert(is_entry_of_item(list.push(entry)[j], item));
}

/// A list that has some items has one more with an entry for it.
proof fn one_more_item_is_listed(
    list: Seq<CategoryItem>,
    seen: Rows,
    category: Value,
    entry: CategoryItem,
    item: Row,
)
    requires
        lists_all_items(list, seen, category),
        is_entry_of_item(entry, item),
    ensures
        lists_all_items(list.push(entry), seen.insert(item), category),
{
    let more = list.push(entry);
    assert(is_entry_of_item(more[list.len() as int], item));
    assert forall|other: Row|
        #![trigger seen.insert(item).count(other)]
        seen.insert(item).count(other) > 0 && is_category_item(other, category) implies is_listed(
        more,
        other,
    ) by {
        if other != item {
            assert(seen.count(other) > 0);
            listed_items_stay_listed(list, entry, other);
        }
    }
}

/// An item that is not of the category, or has no key or not all ids, needs no entry.
proof fn other_item_is_not_listed(list: Seq<CategoryItem>, seen: Rows, category: Value, item: Row)
    requires
        lists_all_items(list, seen, category),
        !is_category_item(item, category),
    ensures
        lists_all_items(list, seen.insert(item), category),
{
    assert forall|other: Row|
        #![trigger seen.insert(item).count(other)]
        seen.insert(item).count(other) > 0 && is_category_item(other, category) implies is_listed(
        list,
        other,
    ) by {
        assert(seen.count(other) > 0);
    }
}

/// One more entry for an item of the category.
proof fn one_more_entry_is_of_an_item(
    list: Seq<CategoryItem>,
    items: Rows,
    category: Value,
    entry: CategoryItem,
    item: Row,
)
    requires
        lists_only_items(list, items, category),
        items.count(item) > 0,
        are_same(item[1], category),
        is_entry_of_item(entry, item),
    ensures
        lists_only_items(list.push(entry), items, category),
{
    let more = list.push(entry);
    assert forall|j: int| 0 <= j < more.len() implies is_item_with(
        items,
        category,
        Value::Integer((#[trigger] more[j]).key as int),
        more[j].ids.values(),
    ) by {
        if j < list.len() {
            assert(more[j] == list[j]);
        }
    }
}

/// Adds the items of a batch that are of the category and have a key and four ids to the list.
/// Fails if one of them has a key below zero.
fn list_items_of_batch(
    batch: &RecordBatch,
    category: &Option<Vec<u8>>,
    list: &mut Vec<CategoryItem>,
    Ghost(items): Ghost<Rows>,
    Ghost(earlier): Ghost<Rows>,
) -> (result: Result<(), UnaryError>)
    requires
        batch.column_types() == item_types(),
        are_item_rows(items),
        batch.rows().to_multiset().subset_of(items),
        lists_only_items(old(list)@, items, category_value(*category)),
        lists_all_items(old(list)@, earlier, category_value(*category)),
    ensures
        result is Ok ==> {
            &&& lists_only_items(final(list)@, items, category_value(*category))
            &&& lists_all_items(
                final(list)@,
                earlier.add(batch.rows().to_multiset()),
                category_value(*category),
            )
        },
{
    let ghost wanted_category = category_value(*category);
    let ghost rows = batch.rows();
    let keys = batch.read_column::<i32>(0);
    let categories = batch.read_column::<&[u8]>(1);
    let brands = batch.read_column::<i32>(2);
    let classes = batch.read_column::<i32>(3);
    let category_ids = batch.read_column::<i32>(4);
    let manufacturers = batch.read_column::<i32>(5);
    let row_count = batch.count_rows();
    proof {
        assert(rows.take(0) =~= Seq::empty());
        assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
    }
    for i in 0..row_count
        invariant
            wanted_category == category_value(*category),
            are_item_rows(items),
            rows == batch.rows(),
            rows.to_multiset().subset_of(items),
            row_count == rows.len(),
            keys@.len() == rows.len(),
            categories@.len() == rows.len(),
            brands@.len() == rows.len(),
            classes@.len() == rows.len(),
            category_ids@.len() == rows.len(),
            manufacturers@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& (#[trigger] rows[row])[0] == value_or_null(keys@[row])
                    &&& rows[row][1] == value_or_null(categories@[row])
                    &&& rows[row][2] == value_or_null(brands@[row])
                    &&& rows[row][3] == value_or_null(classes@[row])
                    &&& rows[row][4] == value_or_null(category_ids@[row])
                    &&& rows[row][5] == value_or_null(manufacturers@[row])
                },
            lists_only_items(list@, items, wanted_category),
            lists_all_items(list@, earlier.add(rows.take(i as int).to_multiset()), wanted_category),
    {
        let ghost row = rows[i as int];
        let ghost seen = earlier.add(rows.take(i as int).to_multiset());
        let ghost listed = list@;
        proof {
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
            assert(rows.to_multiset().count(row) > 0);
            assert(items.count(row) > 0);
            assert(is_item_row(row));
        }
        let is_in_category = match (categories.read(i), category) {
            (Some(text), Some(wanted_text)) => are_same_bytes(text, wanted_text.as_slice()),
            _ => false,
        };
        assert(is_in_category == are_same(row[1], wanted_category));
        // Most items are of another category, so the other columns are read only after this.
        let ids = if !is_in_category {
            None
        } else {
            match (
                brands.read(i),
                classes.read(i),
                category_ids.read(i),
                manufacturers.read(i),
            ) {
                (Some(brand), Some(class), Some(category_id), Some(manufacturer)) => Some(
                    Ids { brand, class, category: category_id, manufacturer },
                ),
                _ => None,
            }
        };
        let key = if is_in_category {
            keys.read(i)
        } else {
            None
        };
        let entry = match (key, ids) {
            (Some(key), Some(ids)) => {
                if key < 0 {
                    return Err(create_error("an item has a key below zero"));
                } else {
                    Some(CategoryItem { key: key as u32, ids })
                }
            },
            _ => None,
        };
        match entry {
            Some(entry) => {
                list.push(entry);
                proof {
                    assert(ids_of_item(row) =~= entry.ids.values());
                    one_more_item_is_listed(listed, seen, wanted_category, entry, row);
                    one_more_entry_is_of_an_item(listed, items, wanted_category, entry, row);
                }
            },
            None => {
                proof {
                    assert(!is_category_item(row, wanted_category)) by {
                        if is_category_item(row, wanted_category) {
                            let ids = ids_of_item(row);
                            assert(ids[0] is Integer && ids[1] is Integer && ids[2] is Integer
                                && ids[3] is Integer);
                            assert(ids[0] == row[2] && ids[1] == row[3] && ids[2] == row[4]
                                && ids[3] == row[5]);
                            assert(row[0] is Integer);
                            assert(is_in_category);
                        }
                    }
                    other_item_is_not_listed(listed, seen, wanted_category, row);
                }
            },
        }
    }
    proof {
        assert(rows.take(rows.len() as int) =~= rows);
    }
    Ok(())
}

/// Makes the list of the items of the category that have a key and four ids. Fails if one of
/// them has a key below zero.
pub fn list_category_items(
    batches: &[RecordBatch],
    category: &Option<Vec<u8>>,
    Ghost(items): Ghost<Rows>,
    Ghost(dates): Ghost<Rows>,
) -> (result: Result<Vec<CategoryItem>, UnaryError>)
    requires
        are_tables_of(batches@, items, dates),
    ensures
        result matches Ok(list) ==> are_items_of(list@, items, category_value(*category)),
{
    let ghost wanted_category = category_value(*category);
    let mut list: Vec<CategoryItem> = Vec::new();
    assert(batches@.take(0) =~= Seq::empty());
    for b in 0..batches.len()
        invariant
            are_tables_of(batches@, items, dates),
            wanted_category == category_value(*category),
            lists_only_items(list@, items, wanted_category),
            lists_all_items(
                list@,
                rows_of_items(batches@.take(b as int), rows_of_width(6)),
                wanted_category,
            ),
    {
        let batch = &batches[b];
        let ghost earlier = rows_of_items(batches@.take(b as int), rows_of_width(6));
        proof {
            assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
            assert(batches@.take(b + 1).last() == batches[b as int]);
            rows_of_one_item_are_among_all(batches@, b as int, rows_of_width(6));
        }
        if batch.num_columns() == 6 {
            assert(batch.column_types() == item_types());
            list_items_of_batch(batch, category, &mut list, Ghost(items), Ghost(earlier))?;
        } else {
            assert(rows_of_width(6)(*batch) =~= Multiset::<Row>::empty());
            assert(earlier.add(Multiset::<Row>::empty()) =~= earlier);
        }
    }
    assert(batches@.take(batches.len() as int) =~= batches@);
    Ok(list)
}

} // verus!
