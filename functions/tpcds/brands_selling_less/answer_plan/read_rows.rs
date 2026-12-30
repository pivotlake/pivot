//! The sales and the returns as they are read, and the lookups that say which of them are
//! needed and by which worker.
//!
//! A sale is read as its item, the key of its date, its order, its quantity and its price, and
//! a return as its order, its item, its quantity and its amount.

use super::entries::amount_or_null;
use super::item_owners::ItemOwners;
use super::tables::{are_tables_of, category_value, list_category_items};
use super::wanted::Wanted;
use super::year_flags::{YearFlags, are_years_of};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::pipeline::column_value::{
    ColumnValue, Decimal, has_scale, is_null_or, value_or_null,
};
use sql_semantics::pipeline::stored_integer::reinterpret;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

pub open spec fn sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

pub open spec fn return_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// The types of the columns that are read of a kind of row.
pub open spec fn types_of(kind: int) -> Seq<Type> {
    if kind < 3 {
        sale_types()
    } else {
        return_types()
    }
}

/// Whether the row has what is read of a sale, each of which can be NULL.
pub open spec fn is_sale_row(row: Row) -> bool {
    &&& row.len() == 5
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<i32>(row, 2)
    &&& is_null_or::<i32>(row, 3)
    &&& is_null_or::<Decimal>(row, 4)
    &&& has_scale(row, 4, 2)
}

/// Whether the row has what is read of a return, each of which can be NULL.
pub open spec fn is_return_row(row: Row) -> bool {
    &&& row.len() == 4
    &&& is_null_or::<i32>(row, 0)
    &&& is_null_or::<i32>(row, 1)
    &&& is_null_or::<i32>(row, 2)
    &&& is_null_or::<Decimal>(row, 3)
    &&& has_scale(row, 3, 2)
}

/// Whether the row has what is read of a kind of row.
pub open spec fn is_read_row(kind: int, row: Row) -> bool {
    if kind < 3 {
        is_sale_row(row)
    } else {
        is_return_row(row)
    }
}

/// The digits of an amount are what is read of it as an integer.
pub proof fn digits_are_the_amount(row: Row, column: int, digits: Option<i64>)
    requires
        is_null_or::<Decimal>(row, column),
        has_scale(row, column, 2),
        value_or_null(digits) == reinterpret(
            row[column],
            Type::Decimal { precision: 7, scale: 2 },
            Type::Int64,
        ),
    ensures
        row[column] == amount_or_null(digits is Some, digits.unwrap_or(0) as int),
{
    if row[column] != Value::Null {
        let amount = choose|amount: Decimal| #[trigger] amount.sql_value() == row[column];
        assert(row[column] == Value::Decimal { digits: amount.digits as int, scale: 2 });
    }
}

/// What says which rows are needed, and by which worker.
pub struct Lookups {
    pub owners: ItemOwners,
    pub flags: YearFlags,
}

impl Lookups {
    pub open spec fn is_right(&self, wanted: Wanted) -> bool {
        &&& self.owners.is_right(wanted)
        &&& self.flags.is_right(wanted.dates, wanted.years)
        &&& wanted.has_one_per_key()
    }

    /// Reads the items and the dates. Fails if two items of the category, or two dates of the
    /// two years, have the same key.
    pub fn create(
        batches: &[RecordBatch],
        category: &Option<Vec<u8>>,
        years: Option<(i32, i32)>,
        worker_count: usize,
        Ghost(wanted): Ghost<Wanted>,
    ) -> (result: Result<Self, UnaryError>)
        requires
            are_tables_of(batches@, wanted.items, wanted.dates),
            wanted.category == category_value(*category),
            are_years_of(years, wanted.years),
            worker_count == wanted.worker_count,
            worker_count > 0,
        ensures
            result matches Ok(lookups) ==> lookups.is_right(wanted),
    {
        let list = list_category_items(batches, category, Ghost(wanted.items), Ghost(wanted.dates))?;
        let owners = ItemOwners::create(&list, worker_count, Ghost(wanted))?;
        let flags = YearFlags::create(
            batches,
            years,
            Ghost(wanted.items),
            Ghost(wanted.dates),
            Ghost(wanted.years),
        )?;
        Ok(Lookups { owners, flags })
    }
}

} // verus!
