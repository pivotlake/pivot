//! What a `GROUP BY` groups rows by.

#[cfg(verus_only)]
use crate::pipeline::column_type::{HasColumnType, has_order, is_float};
use crate::pipeline::group_by::integer_value::IntegerValue;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::types::{Decimal64Type, Decimal128Type};
#[cfg(not(verus_only))]
use arrow_schema::DataType;
#[cfg(not(verus_only))]
use dispatch::{
    IntKeyExtractor, IntPairKeyExtractor, IntStrKeyExtractor, KeyExtractor, RowKeyExtractor,
    RowKeySchema, StringKeyExtractor,
};
use planner::types::Type;
#[cfg(not(verus_only))]
use planner::types::physical_arrow_type;
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// A column that rows are grouped by.
#[derive(Clone)]
pub struct KeyColumn {
    pub column: usize,
    pub column_type: Type,
    pub is_nullable: bool,
}

/// The columns that rows are grouped by, and how pivot keeps their values.
pub trait GroupKey: Sized {
    #[cfg(not(verus_only))]
    type Extractor: KeyExtractor;

    spec fn key_columns(&self) -> Seq<KeyColumn>;

    /// Whether this kind of key can hold columns of these types.
    spec fn is_supported(&self) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, <Self::Extractor as KeyExtractor>::Config);
}

/// The columns that `key` reads.
pub open spec fn columns_of_key<Key: GroupKey>(key: Key) -> Seq<usize> {
    key.key_columns().map_values(|key: KeyColumn| key.column)
}

/// The types of the columns that `key` reads. The groups have them as well.
pub open spec fn types_of_key<Key: GroupKey>(key: Key) -> Seq<Type> {
    key.key_columns().map_values(|key: KeyColumn| key.column_type)
}

/// Whether `key` can read batches whose columns have `types`.
pub open spec fn key_can_read<Key: GroupKey>(key: Key, types: Seq<Type>) -> bool {
    forall|i: int|
        0 <= i < key.key_columns().len() ==> {
            let KeyColumn { column, column_type, .. } = #[trigger] key.key_columns()[i];
            column < types.len() && types[column as int] == column_type
        }
}

/// Whether `row` has a NULL only where `key` can hold one.
pub open spec fn key_can_hold<Key: GroupKey>(key: Key, row: Row) -> bool {
    forall|i: int|
        0 <= i < key.key_columns().len() ==> {
            let KeyColumn { column, is_nullable, .. } = #[trigger] key.key_columns()[i];
            is_nullable || row[column as int] != Value::Null
        }
}

/// One column with texts, and no NULL.
pub struct StringKey {
    pub column: usize,
}

impl StringKey {
    pub open spec fn key_column(self) -> KeyColumn {
        KeyColumn { column: self.column, column_type: Type::Utf8, is_nullable: false }
    }

    #[cfg(not(verus_only))]
    fn into_key_column(self) -> KeyColumn {
        KeyColumn { column: self.column, column_type: Type::Utf8, is_nullable: false }
    }
}

impl GroupKey for StringKey {
    #[cfg(not(verus_only))]
    type Extractor = StringKeyExtractor;

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        seq![self.key_column()]
    }

    open spec fn is_supported(&self) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, ()) {
        (vec![self.into_key_column()], ())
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

    pub open spec fn key_column(self) -> KeyColumn {
        KeyColumn { column: self.column, column_type: T::column_type(), is_nullable: false }
    }

    #[cfg(not(verus_only))]
    fn into_key_column(self) -> KeyColumn {
        KeyColumn { column: self.column, column_type: T::COLUMN_TYPE, is_nullable: false }
    }
}

impl<T: IntegerValue> GroupKey for IntKey<T> {
    #[cfg(not(verus_only))]
    type Extractor = T::Extractor;

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        seq![self.key_column()]
    }

    open spec fn is_supported(&self) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, ()) {
        (vec![self.into_key_column()], ())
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

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        seq![self.first.key_column(), self.second.key_column()]
    }

    open spec fn is_supported(&self) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, ()) {
        (vec![self.first.into_key_column(), self.second.into_key_column()], ())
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

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        seq![self.first.key_column(), self.second.key_column()]
    }

    open spec fn is_supported(&self) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, ()) {
        (vec![self.first.into_key_column(), self.second.into_key_column()], ())
    }
}

/// One column with decimals of up to 18 digits, and no NULL.
pub struct Decimal64Key {
    pub column: usize,
    pub precision: u8,
    pub scale: i8,
}

impl GroupKey for Decimal64Key {
    #[cfg(not(verus_only))]
    type Extractor = IntKeyExtractor<Decimal64Type>;

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        let Decimal64Key { column, precision, scale } = *self;
        let column_type = Type::Decimal { precision, scale };
        seq![KeyColumn { column, column_type, is_nullable: false }]
    }

    open spec fn is_supported(&self) -> bool {
        self.precision <= 18
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, ()) {
        let Decimal64Key { column, precision, scale } = self;
        let column_type = Type::Decimal { precision, scale };
        (vec![KeyColumn { column, column_type, is_nullable: false }], ())
    }
}

/// One column with decimals of more than 18 digits, and no NULL.
pub struct Decimal128Key {
    pub column: usize,
    pub precision: u8,
    pub scale: i8,
}

impl GroupKey for Decimal128Key {
    #[cfg(not(verus_only))]
    type Extractor = IntKeyExtractor<Decimal128Type>;

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        let Decimal128Key { column, precision, scale } = *self;
        let column_type = Type::Decimal { precision, scale };
        seq![KeyColumn { column, column_type, is_nullable: false }]
    }

    open spec fn is_supported(&self) -> bool {
        self.precision > 18
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, ()) {
        let Decimal128Key { column, precision, scale } = self;
        let column_type = Type::Decimal { precision, scale };
        (vec![KeyColumn { column, column_type, is_nullable: false }], ())
    }
}

/// Any number of columns of any types but floats, written one after the other.
pub struct RowKey {
    pub columns: Vec<KeyColumn>,
}

impl GroupKey for RowKey {
    #[cfg(not(verus_only))]
    type Extractor = RowKeyExtractor;

    open spec fn key_columns(&self) -> Seq<KeyColumn> {
        self.columns@
    }

    open spec fn is_supported(&self) -> bool {
        forall|i: int|
            0 <= i < self.columns.len() ==> {
                let column_type = (#[trigger] self.columns[i]).column_type;
                has_order(column_type) && !is_float(column_type)
            }
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<KeyColumn>, RowKeySchema) {
        let keys = self.columns.iter();
        let types: Vec<DataType> = keys
            .clone()
            .map(|key| find_written_type(physical_arrow_type(&key.column_type)))
            .collect();
        let nullable: Vec<bool> = keys.map(|key| key.is_nullable).collect();
        (self.columns, RowKeySchema::new(types, nullable))
    }
}

/// A row key has no booleans, days and points in time. It writes the integers that they are
/// kept as.
#[cfg(not(verus_only))]
fn find_written_type(data_type: DataType) -> DataType {
    match data_type {
        DataType::Boolean => DataType::Int8,
        DataType::Date32 => DataType::Int32,
        DataType::Timestamp(_, _) => DataType::Int64,
        _ => data_type,
    }
}

} // verus!
