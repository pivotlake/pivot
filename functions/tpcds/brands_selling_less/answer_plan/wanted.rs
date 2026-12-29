//! Which sales and returns are needed for the answer, and which worker adds them up: those of an
//! item of the category whose four ids are not NULL, and for a sale also on a date of one of the
//! two years. The worker is the one that has the four ids, so that all rows of a brand, and
//! every return of a sale, are with one worker.
//!
//! A sale is read as its item, the key of its date, its order, its quantity and its price, and a
//! return as its order, its item, its quantity and its amount. An item is read as its key, its
//! category and its four ids, and a date as its key and its year.

use super::answers::are_ids;
use super::details::are_same;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// What says which rows are needed.
pub ghost struct Wanted {
    pub items: Rows,
    pub dates: Rows,
    pub category: Value,
    /// The later year and the one before it.
    pub years: Seq<Value>,
    pub worker_count: int,
}

/// The four ids of an item.
pub open spec fn ids_of_item(item: Row) -> Seq<Value> {
    item.subrange(2, 6)
}

/// A number that the four ids make, for which there is no overflow.
pub open spec fn mix_ids(brand: i32, class: i32, category: i32, manufacturer: i32) -> int {
    (brand + 0x8000_0000) * 1_000_003 + (class + 0x8000_0000) * 10_007 + (category + 0x8000_0000)
        * 101 + (manufacturer + 0x8000_0000)
}

/// The worker that has four ids.
pub open spec fn owner_of_ids(
    brand: i32,
    class: i32,
    category: i32,
    manufacturer: i32,
    worker_count: int,
) -> int {
    mix_ids(brand, class, category, manufacturer) % worker_count
}

/// The worker that has four ids, which are numbers of 32 bits.
pub open spec fn owner_of(ids: Seq<Value>, worker_count: int) -> int {
    owner_of_ids(
        ids[0]->Integer_0 as i32,
        ids[1]->Integer_0 as i32,
        ids[2]->Integer_0 as i32,
        ids[3]->Integer_0 as i32,
        worker_count,
    )
}

/// The worker that has four ids.
#[inline(always)]
pub fn find_owner(brand: i32, class: i32, category: i32, manufacturer: i32, worker_count: usize) -> (owner:
    usize)
    requires
        worker_count > 0,
    ensures
        owner == owner_of_ids(brand, class, category, manufacturer, worker_count as int),
        owner < worker_count,
{
    let mixed = (brand as i64 + 0x8000_0000) as u64 * 1_000_003 + (class as i64 + 0x8000_0000) as u64
        * 10_007 + (category as i64 + 0x8000_0000) as u64 * 101 + (manufacturer as i64
        + 0x8000_0000) as u64;
    (mixed % worker_count as u64) as usize
}

/// Whether an item of the category has the number `key` as its key, and these four ids.
pub open spec fn is_item_with(items: Rows, category: Value, key: Value, ids: Seq<Value>) -> bool {
    key is Integer && exists|item: Row| #[trigger]
        items.count(item) > 0 && are_same(item[1], category) && item[0] == key && ids_of_item(item)
            == ids
}

/// Whether an item is one of the category with a key and four ids.
pub open spec fn is_category_item(item: Row, category: Value) -> bool {
    are_same(item[1], category) && item[0] is Integer && are_ids(ids_of_item(item))
}

/// Whether the items of the category with one key, of those that have four ids, all have the
/// same four ids.
pub open spec fn have_one_item_per_key(items: Rows, category: Value) -> bool {
    forall|item: Row, other: Row|
        #![trigger items.count(item), items.count(other)]
        items.count(item) > 0 && items.count(other) > 0 && is_category_item(item, category)
            && is_category_item(other, category) && item[0] == other[0] ==> ids_of_item(item)
            == ids_of_item(other)
}

/// Which of the two years a year is: 0 for the later one, and 1 for the one before it.
pub open spec fn flag_of_year(year: Value, years: Seq<Value>) -> Option<int> {
    if year is Integer && year == years[0] {
        Some(0)
    } else if year is Integer && year == years[1] {
        Some(1)
    } else {
        None
    }
}

/// Whether a date with the number `key` as its key is in the year with `flag`.
pub open spec fn is_date_in(dates: Rows, years: Seq<Value>, key: Value, flag: int) -> bool {
    key is Integer && exists|date: Row| #[trigger]
        dates.count(date) > 0 && date[0] == key && flag_of_year(date[1], years) == Some(flag)
}

/// Whether the dates of the two years with one key are all in the same year.
pub open spec fn have_one_year_per_key(dates: Rows, years: Seq<Value>) -> bool {
    forall|date: Row, other: Row|
        #![trigger dates.count(date), dates.count(other)]
        dates.count(date) > 0 && dates.count(other) > 0 && date[0] is Integer && date[0]
            == other[0] && flag_of_year(date[1], years) is Some && flag_of_year(other[1], years)
            is Some ==> flag_of_year(date[1], years) == flag_of_year(other[1], years)
}

impl Wanted {
    /// Whether each key says which ids and which year a row has.
    pub open spec fn has_one_per_key(self) -> bool {
        &&& have_one_item_per_key(self.items, self.category)
        &&& have_one_year_per_key(self.dates, self.years)
    }
}

/// Where a row of a kind has its item. The first three kinds are sales, and the others returns.
pub open spec fn item_column(kind: int) -> int {
    if kind < 3 {
        0
    } else {
        1
    }
}

pub open spec fn order_column(kind: int) -> int {
    if kind < 3 {
        2
    } else {
        0
    }
}

pub open spec fn quantity_column(kind: int) -> int {
    if kind < 3 {
        3
    } else {
        2
    }
}

pub open spec fn amount_column(kind: int) -> int {
    if kind < 3 {
        4
    } else {
        3
    }
}

/// How many values a row of a kind has.
pub open spec fn width_of(kind: int) -> nat {
    if kind < 3 {
        5
    } else {
        4
    }
}

/// Whether an item of the category has `key` and four ids that are not NULL.
pub open spec fn has_wanted_item(wanted: Wanted, key: Value) -> bool {
    exists|ids: Seq<Value>| #[trigger]
        is_item_with(wanted.items, wanted.category, key, ids) && are_ids(ids)
}

/// The same, for ids that `owner` has.
pub open spec fn has_item_of(wanted: Wanted, key: Value, owner: int) -> bool {
    exists|ids: Seq<Value>| #[trigger]
        is_item_with(wanted.items, wanted.category, key, ids) && are_ids(ids) && owner_of(
            ids,
            wanted.worker_count,
        ) == owner
}

/// Whether a row is needed apart from its item: a sale has to be on a date of the two years, and
/// a return has to have an order.
pub open spec fn can_be_wanted(wanted: Wanted, kind: int, row: Row) -> bool {
    if kind < 3 {
        is_date_in(wanted.dates, wanted.years, row[1], 0) || is_date_in(
            wanted.dates,
            wanted.years,
            row[1],
            1,
        )
    } else {
        row[0] is Integer
    }
}

/// Whether a row of a kind is needed.
pub open spec fn is_wanted_row(wanted: Wanted, kind: int, row: Row) -> bool {
    has_wanted_item(wanted, row[item_column(kind)]) && can_be_wanted(wanted, kind, row)
}

pub open spec fn is_wanted(wanted: Wanted, kind: int) -> spec_fn(Row) -> bool {
    |row: Row| is_wanted_row(wanted, kind, row)
}

/// Whether a row of a kind is needed by `owner`.
pub open spec fn is_row_for(wanted: Wanted, kind: int, owner: int, row: Row) -> bool {
    has_item_of(wanted, row[item_column(kind)], owner) && can_be_wanted(wanted, kind, row)
}

pub open spec fn is_for(wanted: Wanted, kind: int, owner: int) -> spec_fn(Row) -> bool {
    |row: Row| is_row_for(wanted, kind, owner, row)
}

/// A row that one worker needs is needed, and no other worker needs it if each key has one item.
pub proof fn row_has_one_owner(wanted: Wanted, kind: int, owner: int, row: Row)
    requires
        is_row_for(wanted, kind, owner, row),
    ensures
        is_wanted_row(wanted, kind, row),
        have_one_item_per_key(wanted.items, wanted.category) ==> forall|other: int|
            other != owner ==> !#[trigger] is_row_for(wanted, kind, other, row),
{
    let key = row[item_column(kind)];
    let ids = choose|ids: Seq<Value>| #[trigger]
        is_item_with(wanted.items, wanted.category, key, ids) && are_ids(ids) && owner_of(
            ids,
            wanted.worker_count,
        ) == owner;
    assert(is_item_with(wanted.items, wanted.category, key, ids) && are_ids(ids));
    if have_one_item_per_key(wanted.items, wanted.category) {
        assert forall|other: int| other != owner implies !#[trigger] is_row_for(
            wanted,
            kind,
            other,
            row,
        ) by {
            if is_row_for(wanted, kind, other, row) {
                let other_ids = choose|ids: Seq<Value>| #[trigger]
                    is_item_with(wanted.items, wanted.category, key, ids) && are_ids(ids)
                        && owner_of(ids, wanted.worker_count) == other;
                items_with_one_key_have_the_same_ids(
                    wanted.items,
                    wanted.category,
                    key,
                    ids,
                    other_ids,
                );
            }
        }
    }
}

/// If each key has one item, then an item with a key has the ids of every other with it.
pub proof fn items_with_one_key_have_the_same_ids(
    items: Rows,
    category: Value,
    key: Value,
    ids: Seq<Value>,
    other_ids: Seq<Value>,
)
    requires
        have_one_item_per_key(items, category),
        is_item_with(items, category, key, ids),
        is_item_with(items, category, key, other_ids),
        are_ids(ids),
        are_ids(other_ids),
    ensures
        ids == other_ids,
{
    let item = choose|item: Row| #[trigger]
        items.count(item) > 0 && are_same(item[1], category) && item[0] == key && ids_of_item(item)
            == ids;
    let other = choose|item: Row| #[trigger]
        items.count(item) > 0 && are_same(item[1], category) && item[0] == key && ids_of_item(item)
            == other_ids;
    assert(items.count(item) > 0 && items.count(other) > 0);
}

/// If each key has one year, then a date with a key is in the year of every other with it.
pub proof fn dates_with_one_key_have_the_same_year(
    dates: Rows,
    years: Seq<Value>,
    key: Value,
    flag: int,
    other_flag: int,
)
    requires
        have_one_year_per_key(dates, years),
        is_date_in(dates, years, key, flag),
        is_date_in(dates, years, key, other_flag),
    ensures
        flag == other_flag,
{
    let date = choose|date: Row| #[trigger]
        dates.count(date) > 0 && date[0] == key && flag_of_year(date[1], years) == Some(flag);
    let other = choose|date: Row| #[trigger]
        dates.count(date) > 0 && date[0] == key && flag_of_year(date[1], years) == Some(
            other_flag,
        );
    assert(dates.count(date) > 0 && dates.count(other) > 0);
}

} // verus!
