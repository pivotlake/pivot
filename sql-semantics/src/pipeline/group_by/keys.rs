//! What a `GROUP BY` groups rows by.

#[cfg(verus_only)]
use crate::pipeline::batch::is_null_or;
use crate::pipeline::group_by::column_type::{ColumnType, IntegerValue};
#[cfg(not(verus_only))]
use crate::pipeline::group_by::on_dispatch::ReadColumn;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::types::{ArrowPrimitiveType, Decimal64Type, Decimal128Type};
#[cfg(not(verus_only))]
use arrow_schema::DataType;
#[cfg(not(verus_only))]
use dispatch::{
    IntKeyExtractor, IntPairKeyExtractor, IntStrKeyExtractor, KeyExtractor, RowKeyExtractor,
    RowKeySchema, StringKeyExtractor,
};
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// The columns that rows are grouped by, and how pivot keeps their values.
pub trait GroupKey: Sized {
    #[cfg(not(verus_only))]
    type Extractor: KeyExtractor;

    spec fn columns(&self) -> Seq<usize>;

    /// Whether this kind of key can hold the values of `row`.
    spec fn can_hold(&self, row: Row) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, <Self::Extractor as KeyExtractor>::Config);
}

/// One column with texts, and no NULL.
pub struct StringKey {
    pub column: usize,
}

impl GroupKey for StringKey {
    #[cfg(not(verus_only))]
    type Extractor = StringKeyExtractor;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        &&& is_null_or::<&[u8]>(row, self.column as int)
        &&& row[self.column as int] != Value::Null
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        (vec![ReadColumn { column: self.column, data_type: DataType::Utf8View }], ())
    }
}

/// One column with integers, days or points in time, and no NULL.
pub struct IntKey<T> {
    pub column: usize,
    pub values: PhantomData<T>,
}

impl<T: IntegerValue> IntKey<T> {
    pub fn new(column: usize) -> (key: Self)
        ensures
            key.column == column,
    {
        IntKey { column, values: PhantomData }
    }
}

impl<T: IntegerValue> GroupKey for IntKey<T> {
    #[cfg(not(verus_only))]
    type Extractor = T::Extractor;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        &&& T::is_null_or_value(row, self.column as int)
        &&& row[self.column as int] != Value::Null
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        (vec![ReadColumn { column: self.column, data_type: T::ArrowType::DATA_TYPE }], ())
    }
}

/// Two columns with integers, days or points in time, and no NULL.
pub struct IntPairKey<A, B> {
    pub first: IntKey<A>,
    pub second: IntKey<B>,
}

impl<A: IntegerValue, B: IntegerValue> GroupKey for IntPairKey<A, B> {
    #[cfg(not(verus_only))]
    type Extractor = IntPairKeyExtractor<A::ArrowType, B::ArrowType>;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.first.column, self.second.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        self.first.can_hold(row) && self.second.can_hold(row)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        let (mut columns, _) = self.first.into_dispatch();
        columns.extend(self.second.into_dispatch().0);
        (columns, ())
    }
}

/// A column with integers, days or points in time and then one with texts, and no NULL.
pub struct IntStringKey<T> {
    pub first: IntKey<T>,
    pub second: StringKey,
}

impl<T: IntegerValue> GroupKey for IntStringKey<T> {
    #[cfg(not(verus_only))]
    type Extractor = IntStrKeyExtractor<T::ArrowType>;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.first.column, self.second.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        self.first.can_hold(row) && self.second.can_hold(row)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        let (mut columns, _) = self.first.into_dispatch();
        columns.extend(self.second.into_dispatch().0);
        (columns, ())
    }
}

/// One column with decimals of up to 18 digits, and no NULL.
pub struct Decimal64Key {
    pub column: usize,
    pub scale: i8,
}

impl GroupKey for Decimal64Key {
    #[cfg(not(verus_only))]
    type Extractor = IntKeyExtractor<Decimal64Type>;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        &&& ColumnType::Decimal64(self.scale).is_null_or_value(row, self.column as int)
        &&& row[self.column as int] != Value::Null
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        let data_type = ColumnType::Decimal64(self.scale).data_type();
        (vec![ReadColumn { column: self.column, data_type }], ())
    }
}

/// One column with decimals of up to 38 digits, and no NULL.
pub struct Decimal128Key {
    pub column: usize,
    pub scale: i8,
}

impl GroupKey for Decimal128Key {
    #[cfg(not(verus_only))]
    type Extractor = IntKeyExtractor<Decimal128Type>;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        &&& ColumnType::Decimal128(self.scale).is_null_or_value(row, self.column as int)
        &&& row[self.column as int] != Value::Null
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        let data_type = ColumnType::Decimal128(self.scale).data_type();
        (vec![ReadColumn { column: self.column, data_type }], ())
    }
}

#[derive(Clone, Copy)]
pub struct KeyColumn {
    pub column: usize,
    pub column_type: ColumnType,
    pub is_nullable: bool,
}

/// Any number of columns of any types but floats, written one after the other.
pub struct RowKey {
    pub columns: Vec<KeyColumn>,
}

impl GroupKey for RowKey {
    #[cfg(not(verus_only))]
    type Extractor = RowKeyExtractor;

    open spec fn columns(&self) -> Seq<usize> {
        self.columns@.map_values(|column: KeyColumn| column.column)
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        forall|i: int|
            0 <= i < self.columns.len() ==> {
                let KeyColumn { column, column_type, is_nullable } = #[trigger] self.columns[i];
                &&& !(column_type is Float)
                &&& column_type.is_null_or_value(row, column as int)
                &&& is_nullable || row[column as int] != Value::Null
            }
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, RowKeySchema) {
        let columns: Vec<ReadColumn> = self
            .columns
            .iter()
            .map(|key| ReadColumn { column: key.column, data_type: key.column_type.data_type() })
            .collect();
        let types: Vec<DataType> = columns.iter().map(|read| find_written_type(&read.data_type)).collect();
        let nullable: Vec<bool> = self.columns.iter().map(|key| key.is_nullable).collect();
        (columns, RowKeySchema::new(types, nullable))
    }
}

/// A row key has no booleans, days and points in time. It writes the integers that they are
/// kept as.
#[cfg(not(verus_only))]
fn find_written_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Boolean => DataType::Int8,
        DataType::Date32 => DataType::Int32,
        DataType::Timestamp(_, _) => DataType::Int64,
        _ => data_type.clone(),
    }
}

} // verus!
