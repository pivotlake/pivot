//! Pivot's own `GROUP BY`, for a chain to use like any other operator.
//!
//! It is faster the more it knows: how wide a key is, that a column has no NULL, or that a
//! sum fits 64 bits. A chain picks what it wants by the types it passes, and has to prove what
//! they need. What `GROUP BY` returns is what `aggregate` says, for any of them.
//!
//! A count always fits its 64 bits, and a sum an `i128`: no query has 2^63 rows.

use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::is_null_or;
use crate::pipeline::chain::Chain;
#[cfg(not(verus_only))]
use crate::pipeline::group_on_dispatch::{ReadColumn, SlotOnDispatch, group_on_dispatch};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::{AggregateFunction, aggregate};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(not(verus_only))]
use arrow_array::types::{
    Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
#[cfg(not(verus_only))]
use arrow_schema::{DECIMAL128_MAX_PRECISION, DataType};
#[cfg(not(verus_only))]
use dispatch::{
    AggregationKind, AggregationValue, Compiled, Count, Fold, IntKeyExtractor, IntRead,
    KeyExtractor, NoRead, Pair, Read, RowKeyExtractor, RowKeySchema, StringKeyExtractor, Sum,
};
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// Integers of one width, which a column holds.
pub trait ColumnInteger: Sized {
    #[cfg(not(verus_only))]
    type Extractor: KeyExtractor<Config = ()>;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType;

    /// Whether `column` of `row` is NULL or one of these integers.
    spec fn is_null_or_integer(row: Row, column: int) -> bool;
}

/// What a sum is kept in.
pub trait SumWidth: Sized {
    #[cfg(not(verus_only))]
    type Fold: Fold<Val = i64, Acc: Into<i128>>;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType;

    /// Whether it has room for the sum of any of `row_count` values, of which none is farther
    /// from zero than `farthest`.
    spec fn has_room(farthest: int, row_count: nat) -> bool;
}

impl SumWidth for i64 {
    #[cfg(not(verus_only))]
    type Fold = Sum<i64>;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType = DataType::Int64;

    open spec fn has_room(farthest: int, row_count: nat) -> bool {
        farthest * row_count <= i64::MAX
    }
}

impl SumWidth for i128 {
    #[cfg(not(verus_only))]
    type Fold = Sum<i128>;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType = DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0);

    /// 2^63 integers of 64 bits add up to less than 10^38.
    open spec fn has_room(farthest: int, row_count: nat) -> bool {
        true
    }
}

/// Integers that can be added up. Pivot reads them as `i64`s, so `u64` is not one of them.
pub trait SummedInteger: ColumnInteger {
    #[cfg(not(verus_only))]
    type Read: for <'b>Read<Val<'b> = i64>;
}

pub open spec fn read_group_columns(columns: Seq<usize>) -> Seq<Expression> {
    columns.map_values(|column: usize| Expression::Column(column as int))
}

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

/// One column with integers, and no NULL.
pub struct IntKey<T> {
    pub column: usize,
    pub integers: PhantomData<T>,
}

impl<T: ColumnInteger> IntKey<T> {
    pub fn new(column: usize) -> (key: Self)
        ensures
            key.column == column,
    {
        IntKey { column, integers: PhantomData }
    }
}

impl<T: ColumnInteger> GroupKey for IntKey<T> {
    #[cfg(not(verus_only))]
    type Extractor = T::Extractor;

    open spec fn columns(&self) -> Seq<usize> {
        seq![self.column]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        &&& T::is_null_or_integer(row, self.column as int)
        &&& row[self.column as int] != Value::Null
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, ()) {
        (vec![ReadColumn { column: self.column, data_type: T::DATA_TYPE }], ())
    }
}

/// What a column of a [`RowKey`] holds.
#[derive(Clone, Copy)]
pub enum KeyType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Text,
}

impl KeyType {
    pub open spec fn is_null_or_value(self, row: Row, column: int) -> bool {
        match self {
            KeyType::Int8 => is_null_or::<i8>(row, column),
            KeyType::Int16 => is_null_or::<i16>(row, column),
            KeyType::Int32 => is_null_or::<i32>(row, column),
            KeyType::Int64 => is_null_or::<i64>(row, column),
            KeyType::UInt8 => is_null_or::<u8>(row, column),
            KeyType::UInt16 => is_null_or::<u16>(row, column),
            KeyType::UInt32 => is_null_or::<u32>(row, column),
            KeyType::UInt64 => is_null_or::<u64>(row, column),
            KeyType::Text => is_null_or::<&[u8]>(row, column),
        }
    }

    #[cfg(not(verus_only))]
    fn data_type(self) -> DataType {
        match self {
            KeyType::Int8 => DataType::Int8,
            KeyType::Int16 => DataType::Int16,
            KeyType::Int32 => DataType::Int32,
            KeyType::Int64 => DataType::Int64,
            KeyType::UInt8 => DataType::UInt8,
            KeyType::UInt16 => DataType::UInt16,
            KeyType::UInt32 => DataType::UInt32,
            KeyType::UInt64 => DataType::UInt64,
            KeyType::Text => DataType::Utf8View,
        }
    }
}

#[derive(Clone, Copy)]
pub struct KeyColumn {
    pub column: usize,
    pub key_type: KeyType,
    pub is_nullable: bool,
}

/// Any number of columns, written one after the other.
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
                let KeyColumn { column, key_type, is_nullable } = #[trigger] self.columns[i];
                &&& key_type.is_null_or_value(row, column as int)
                &&& is_nullable || row[column as int] != Value::Null
            }
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> (Vec<ReadColumn>, RowKeySchema) {
        let columns: Vec<ReadColumn> = self
            .columns
            .iter()
            .map(|key| ReadColumn { column: key.column, data_type: key.key_type.data_type() })
            .collect();
        let types: Vec<DataType> = columns.iter().map(|read| read.data_type.clone()).collect();
        let nullable: Vec<bool> = self.columns.iter().map(|key| key.is_nullable).collect();
        (columns, RowKeySchema::new(types, nullable))
    }
}

/// One function that is computed for each group, and how pivot keeps its value.
pub trait AggregateSlot: Sized {
    #[cfg(not(verus_only))]
    type Fold: Fold<Acc: Into<i128>>;

    #[cfg(not(verus_only))]
    type Read: for <'b>Read<Val<'b> = <Self::Fold as Fold>::Val>;

    spec fn function(&self) -> AggregateFunction;

    /// Whether the slot can read `row`.
    spec fn can_read(&self, row: Row) -> bool;

    /// Whether it reads a value other than NULL from `row`, or nothing at all.
    spec fn reads_no_null(&self, row: Row) -> bool;

    /// Whether there is room for the result of any group of `rows`.
    spec fn has_room(&self, rows: Rows) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> SlotOnDispatch;
}

/// `count(*)`
pub struct CountSlot {}

impl AggregateSlot for CountSlot {
    #[cfg(not(verus_only))]
    type Fold = Count<i64>;

    #[cfg(not(verus_only))]
    type Read = NoRead;

    open spec fn function(&self) -> AggregateFunction {
        AggregateFunction::CountStar
    }

    open spec fn can_read(&self, row: Row) -> bool {
        true
    }

    open spec fn reads_no_null(&self, row: Row) -> bool {
        true
    }

    open spec fn has_room(&self, rows: Rows) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> SlotOnDispatch {
        SlotOnDispatch {
            kind: AggregationKind::CountStar,
            read: None,
            output_type: DataType::Int64,
        }
    }
}

/// `sum(column)` of integers of type `T`, kept in a `Width`.
pub struct SumSlot<T, Width> {
    pub column: usize,
    /// No value of the column is farther from zero.
    pub farthest: Ghost<int>,
    pub types: PhantomData<(T, Width)>,
}

impl<T: SummedInteger, Width: SumWidth> SumSlot<T, Width> {
    pub fn new(column: usize, farthest: Ghost<int>) -> (slot: Self)
        ensures
            slot.column == column,
            slot.farthest == farthest,
    {
        SumSlot { column, farthest, types: PhantomData }
    }
}

impl<T: SummedInteger, Width: SumWidth> AggregateSlot for SumSlot<T, Width> {
    #[cfg(not(verus_only))]
    type Fold = Width::Fold;

    #[cfg(not(verus_only))]
    type Read = T::Read;

    open spec fn function(&self) -> AggregateFunction {
        AggregateFunction::Sum(Expression::Column(self.column as int))
    }

    open spec fn can_read(&self, row: Row) -> bool {
        &&& T::is_null_or_integer(row, self.column as int)
        &&& row[self.column as int] matches Value::Integer(value) ==> -self.farthest@ <= value
            <= self.farthest@
    }

    open spec fn reads_no_null(&self, row: Row) -> bool {
        row[self.column as int] != Value::Null
    }

    open spec fn has_room(&self, rows: Rows) -> bool {
        Width::has_room(self.farthest@, rows.len())
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> SlotOnDispatch {
        SlotOnDispatch {
            kind: AggregationKind::Sum,
            read: Some(ReadColumn { column: self.column, data_type: T::DATA_TYPE }),
            output_type: Width::DATA_TYPE,
        }
    }
}

/// A tuple of slots, one for each function.
pub trait AggregateSlots: Sized {
    #[cfg(not(verus_only))]
    type WithoutNulls: AggregationValue;

    #[cfg(not(verus_only))]
    type WithNulls: AggregationValue;

    spec fn functions(&self) -> Seq<AggregateFunction>;

    spec fn can_read(&self, row: Row) -> bool;

    spec fn read_no_null(&self, row: Row) -> bool;

    spec fn have_room(&self, rows: Rows) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch>;
}

/// What is computed for each group.
pub trait GroupValues: Sized {
    #[cfg(not(verus_only))]
    type Values: AggregationValue;

    spec fn functions(&self) -> Seq<AggregateFunction>;

    spec fn can_read(&self, row: Row) -> bool;

    spec fn have_room(&self, rows: Rows) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch>;
}

/// The functions of `slots`, over columns that have no NULL.
pub struct WithoutNulls<Slots> {
    pub slots: Slots,
}

impl<Slots: AggregateSlots> GroupValues for WithoutNulls<Slots> {
    #[cfg(not(verus_only))]
    type Values = Slots::WithoutNulls;

    open spec fn functions(&self) -> Seq<AggregateFunction> {
        self.slots.functions()
    }

    open spec fn can_read(&self, row: Row) -> bool {
        self.slots.can_read(row) && self.slots.read_no_null(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        self.slots.have_room(rows)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch> {
        self.slots.into_dispatch()
    }
}

/// The functions of `slots`, over columns that can have NULLs.
pub struct WithNulls<Slots> {
    pub slots: Slots,
}

impl<Slots: AggregateSlots> GroupValues for WithNulls<Slots> {
    #[cfg(not(verus_only))]
    type Values = Slots::WithNulls;

    open spec fn functions(&self) -> Seq<AggregateFunction> {
        self.slots.functions()
    }

    open spec fn can_read(&self, row: Row) -> bool {
        self.slots.can_read(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        self.slots.have_room(rows)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch> {
        self.slots.into_dispatch()
    }
}

impl<B: Batch + Send + 'static> Chain<B> {
    /// Adds pivot's `GROUP BY`. It returns the columns of `key` and then one for each
    /// function, and each group once, from any worker. It takes all batches before it sends one.
    #[verifier::external_body]
    pub fn group_by<Key: GroupKey, Values: GroupValues>(self, key: Key, values: Values) -> (groups:
        Chain<B>)
        requires
            key.columns().len() > 0,
            forall|taken: Seq<Seq<B>>|
                taken.len() == self.worker_count() && #[trigger] self.can_send(taken, false)
                    ==> values.have_room(rows_of_workers(taken)),
            forall|taken: Seq<Seq<B>>, row: Row|
                taken.len() == self.worker_count() && #[trigger] self.can_send(taken, false)
                    && #[trigger] rows_of_workers(taken).count(row) > 0 ==> key.can_hold(row)
                    && values.can_read(row),
        ensures
            groups.worker_count() == self.worker_count(),
            forall|sent: Seq<Seq<B>>, is_finished: bool| #[trigger]
                groups.can_send(sent, is_finished) ==> {
                    &&& sent.len() == self.worker_count()
                    &&& {
                        ||| !is_finished && rows_of_workers(sent).len() == 0
                        ||| exists|taken: Seq<Seq<B>>|
                            {
                                let all_groups = aggregate(
                                    rows_of_workers(taken),
                                    read_group_columns(key.columns()),
                                    values.functions(),
                                );
                                &&& taken.len() == self.worker_count()
                                &&& #[trigger] self.can_send(taken, true)
                                &&& rows_of_workers(sent).subset_of(all_groups)
                                &&& is_finished ==> rows_of_workers(sent) == all_groups
                            }
                    }
                },
    {
        trusted_body!(B::chain_on_dispatch(self, |spec| group_on_dispatch(spec, key, values)))
    }
}

} // verus!
macro_rules! define_integers {
    ($(($integer:ident, $arrow_type:ident, $data_type:ident),)*) => {
        $(verus! {

        impl ColumnInteger for $integer {
            #[cfg(not(verus_only))]
            type Extractor = IntKeyExtractor<$arrow_type>;

            #[cfg(not(verus_only))]
            const DATA_TYPE: DataType = DataType::$data_type;

            open spec fn is_null_or_integer(row: Row, column: int) -> bool {
                is_null_or::<$integer>(row, column)
            }
        }

        } // verus!
        )*
    };
}

define_integers! {
    (i8, Int8Type, Int8),
    (i16, Int16Type, Int16),
    (i32, Int32Type, Int32),
    (i64, Int64Type, Int64),
    (u8, UInt8Type, UInt8),
    (u16, UInt16Type, UInt16),
    (u32, UInt32Type, UInt32),
    (u64, UInt64Type, UInt64),
}

macro_rules! define_summed_integers {
    ($(($integer:ident, $arrow_type:ident),)*) => {
        $(verus! {

        impl SummedInteger for $integer {
            #[cfg(not(verus_only))]
            type Read = IntRead<$arrow_type>;
        }

        } // verus!
        )*
    };
}

define_summed_integers! {
    (i8, Int8Type),
    (i16, Int16Type),
    (i32, Int32Type),
    (i64, Int64Type),
    (u8, UInt8Type),
    (u16, UInt16Type),
    (u32, UInt32Type),
}

macro_rules! define_slot_tuples {
    ($(($($slot:ident: $i:tt),+),)*) => {
        $(verus! {

        impl<$($slot: AggregateSlot),+> AggregateSlots for ($($slot,)+)
        {
            #[cfg(not(verus_only))]
            type WithoutNulls = Compiled<($(Pair<$slot::Read, $slot::Fold>,)+)>;

            #[cfg(not(verus_only))]
            type WithNulls = Compiled<($(Pair<$slot::Read, $slot::Fold>,)+), u8>;

            open spec fn functions(&self) -> Seq<AggregateFunction> {
                seq![$(self.$i.function()),+]
            }

            open spec fn can_read(&self, row: Row) -> bool {
                $(self.$i.can_read(row))&&+
            }

            open spec fn read_no_null(&self, row: Row) -> bool {
                $(self.$i.reads_no_null(row))&&+
            }

            open spec fn have_room(&self, rows: Rows) -> bool {
                $(self.$i.has_room(rows))&&+
            }

            #[cfg(not(verus_only))]
            fn into_dispatch(self) -> Vec<SlotOnDispatch> {
                vec![$(self.$i.into_dispatch()),+]
            }
        }

        } // verus!
        )*
    };
}

define_slot_tuples! {
    (A: 0),
    (A: 0, B: 1),
    (A: 0, B: 1, C: 2),
    (A: 0, B: 1, C: 2, D: 3),
}
