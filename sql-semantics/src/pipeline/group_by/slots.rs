//! What a `GROUP BY` computes for each group, one slot for each function.

#[cfg(verus_only)]
use crate::pipeline::column_type::{ColumnType, HasColumnType, has_digits};
use crate::pipeline::group_by::integer_value::{SmallIntegerValue, SummedInteger};
#[cfg(verus_only)]
use crate::sql::aggregate::AggregateFunction;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(not(verus_only))]
use arrow_array::types::ArrowPrimitiveType;
#[cfg(not(verus_only))]
use arrow_schema::{DECIMAL128_MAX_PRECISION, DataType};
#[cfg(not(verus_only))]
use dispatch::{
    AggregationKind, AggregationSlot, AggregationValue, Compiled, Count, Dynamic, Fold, Max, Min,
    NoRead, Pair, Read, Sum, ValidRead,
};
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// One function that is computed for each group, and how pivot keeps its value.
pub trait AggregateSlot: Sized {
    #[cfg(not(verus_only))]
    type Fold: Fold<Acc: Into<i128>>;

    #[cfg(not(verus_only))]
    type Read: for <'b>Read<Val<'b> = <Self::Fold as Fold>::Val>;

    spec fn function(&self) -> AggregateFunction;

    /// Whether the slot can read batches whose columns have `types`.
    spec fn can_read(&self, types: Seq<ColumnType>) -> bool;

    /// The type of the column with its results.
    spec fn output_type(&self) -> ColumnType;

    /// Whether the value it reads from `row` is one it was told to expect.
    spec fn can_hold(&self, row: Row) -> bool;

    /// Whether it reads a value other than NULL from `row`, or nothing at all.
    spec fn reads_no_null(&self, row: Row) -> bool;

    /// Whether there is room for the result of any group of `rows`.
    spec fn has_room(&self, rows: Rows) -> bool;

    /// Whether pivot can tell which groups have the largest results. It cannot when a result
    /// can be NULL, for which it keeps some other value.
    spec fn can_find_largest(&self, has_nulls: bool) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> AggregationSlot;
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

    open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
        true
    }

    open spec fn output_type(&self) -> ColumnType {
        ColumnType::Int64
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        true
    }

    open spec fn reads_no_null(&self, row: Row) -> bool {
        true
    }

    open spec fn has_room(&self, rows: Rows) -> bool {
        true
    }

    open spec fn can_find_largest(&self, has_nulls: bool) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> AggregationSlot {
        // It ignores which column it is given.
        AggregationSlot::new(AggregationKind::CountStar, 0, DataType::Int64)
    }
}

/// `count(column)` of a column of any type
pub struct CountValuesSlot {
    pub column: usize,
}

impl AggregateSlot for CountValuesSlot {
    #[cfg(not(verus_only))]
    type Fold = Count<i64>;

    #[cfg(not(verus_only))]
    type Read = ValidRead;

    open spec fn function(&self) -> AggregateFunction {
        AggregateFunction::Count(Expression::Column(self.column as int))
    }

    open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
        self.column < types.len()
    }

    open spec fn output_type(&self) -> ColumnType {
        ColumnType::Int64
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        true
    }

    open spec fn reads_no_null(&self, row: Row) -> bool {
        row[self.column as int] != Value::Null
    }

    open spec fn has_room(&self, rows: Rows) -> bool {
        true
    }

    open spec fn can_find_largest(&self, has_nulls: bool) -> bool {
        true
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> AggregationSlot {
        AggregationSlot::new(AggregationKind::Count, self.column, DataType::Int64)
    }
}

/// What a sum is kept in.
pub trait SumWidth: Sized {
    #[cfg(not(verus_only))]
    type Fold: Fold<Val = i64, Acc: Into<i128>>;

    /// All values of a group in a list of integers of this width.
    #[cfg(not(verus_only))]
    type List<const ONLY_ADDS_UP: bool>: AggregationValue + ?Sized;

    #[cfg(not(verus_only))]
    type ListWithNulls<const ONLY_ADDS_UP: bool>: AggregationValue + ?Sized;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType;

    /// The type of a column with sums of integers.
    spec fn sum_type() -> ColumnType;

    spec fn is_wide() -> bool;

    /// Whether it has room for the sum of any of `row_count` values, of which none is farther
    /// from zero than `farthest`.
    spec fn has_room(farthest: int, row_count: nat) -> bool;
}

impl SumWidth for i64 {
    #[cfg(not(verus_only))]
    type Fold = Sum<i64>;

    #[cfg(not(verus_only))]
    type List<const ONLY_ADDS_UP: bool> = Dynamic<i64, ONLY_ADDS_UP>;

    #[cfg(not(verus_only))]
    type ListWithNulls<const ONLY_ADDS_UP: bool> = Dynamic<i64, ONLY_ADDS_UP, u8>;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType = DataType::Int64;

    open spec fn sum_type() -> ColumnType {
        ColumnType::Int64
    }

    open spec fn is_wide() -> bool {
        false
    }

    open spec fn has_room(farthest: int, row_count: nat) -> bool {
        farthest * row_count <= i64::MAX
    }
}

impl SumWidth for i128 {
    #[cfg(not(verus_only))]
    type Fold = Sum<i128>;

    #[cfg(not(verus_only))]
    type List<const ONLY_ADDS_UP: bool> = Dynamic<i128, ONLY_ADDS_UP>;

    #[cfg(not(verus_only))]
    type ListWithNulls<const ONLY_ADDS_UP: bool> = Dynamic<i128, ONLY_ADDS_UP, u8>;

    #[cfg(not(verus_only))]
    const DATA_TYPE: DataType = DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0);

    open spec fn sum_type() -> ColumnType {
        ColumnType::Int128
    }

    open spec fn is_wide() -> bool {
        true
    }

    /// It only holds up to 38 digits, which 2^60 integers of 64 bits never need.
    open spec fn has_room(farthest: int, row_count: nat) -> bool {
        farthest <= u64::MAX || has_digits(farthest * row_count, 38)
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

    open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
        self.column < types.len() && types[self.column as int] == T::column_type()
    }

    open spec fn output_type(&self) -> ColumnType {
        Width::sum_type()
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        row[self.column as int] matches Value::Integer(value) ==> -self.farthest@ <= value
            <= self.farthest@
    }

    open spec fn reads_no_null(&self, row: Row) -> bool {
        row[self.column as int] != Value::Null
    }

    open spec fn has_room(&self, rows: Rows) -> bool {
        Width::has_room(self.farthest@, rows.len())
    }

    open spec fn can_find_largest(&self, has_nulls: bool) -> bool {
        !has_nulls
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> AggregationSlot {
        AggregationSlot::new(AggregationKind::Sum, self.column, Width::DATA_TYPE)
    }
}

/// The functions that are computed for each group, one slot for each.
pub trait AggregateSlots: Sized {
    #[cfg(not(verus_only))]
    type WithoutNulls: AggregationValue + ?Sized;

    #[cfg(not(verus_only))]
    type WithNulls: AggregationValue + ?Sized;

    spec fn functions(&self) -> Seq<AggregateFunction>;

    /// Whether pivot has all of these functions.
    spec fn is_supported(&self) -> bool;

    spec fn can_read(&self, types: Seq<ColumnType>) -> bool;

    spec fn output_types(&self) -> Seq<ColumnType>;

    spec fn can_hold(&self, row: Row) -> bool;

    spec fn read_no_null(&self, row: Row) -> bool;

    spec fn have_room(&self, rows: Rows) -> bool;

    /// Whether pivot can tell which groups have the largest results of function `slot`.
    spec fn can_find_largest(&self, slot: int, has_nulls: bool) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<AggregationSlot>;
}

} // verus!
macro_rules! define_extreme_slots {
    ($(($slot:ident, $function:ident, $text:literal),)*) => {
        $(verus! {

        #[doc = $text]
        pub struct $slot<T> {
            pub column: usize,
            pub values: PhantomData<T>,
        }

        impl<T: SmallIntegerValue> $slot<T> {
            pub fn new(column: usize) -> (slot: Self)
                ensures
                    slot.column == column,
            {
                $slot { column, values: PhantomData }
            }
        }

        impl<T: SmallIntegerValue> AggregateSlot for $slot<T> {
            #[cfg(not(verus_only))]
            type Fold = $function<i64>;

            #[cfg(not(verus_only))]
            type Read = T::Read;

            open spec fn function(&self) -> AggregateFunction {
                AggregateFunction::$function(Expression::Column(self.column as int))
            }

            open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
                self.column < types.len() && types[self.column as int] == T::column_type()
            }

            open spec fn output_type(&self) -> ColumnType {
                T::column_type()
            }

            open spec fn can_hold(&self, row: Row) -> bool {
                true
            }

            open spec fn reads_no_null(&self, row: Row) -> bool {
                row[self.column as int] != Value::Null
            }

            open spec fn has_room(&self, rows: Rows) -> bool {
                true
            }

            open spec fn can_find_largest(&self, has_nulls: bool) -> bool {
                !has_nulls
            }

            #[cfg(not(verus_only))]
            fn into_dispatch(self) -> AggregationSlot {
                let output_type = T::ArrowType::DATA_TYPE;
                AggregationSlot::new(AggregationKind::$function, self.column, output_type)
            }
        }

        } // verus!
        )*
    };
}

define_extreme_slots! {
    (MinSlot, Min, "`min(column)` of integers, days or points in time"),
    (MaxSlot, Max, "`max(column)` of integers, days or points in time"),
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

            open spec fn is_supported(&self) -> bool {
                true
            }

            open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
                $(self.$i.can_read(types))&&+
            }

            open spec fn output_types(&self) -> Seq<ColumnType> {
                seq![$(self.$i.output_type()),+]
            }

            open spec fn can_hold(&self, row: Row) -> bool {
                $(self.$i.can_hold(row))&&+
            }

            open spec fn read_no_null(&self, row: Row) -> bool {
                $(self.$i.reads_no_null(row))&&+
            }

            open spec fn have_room(&self, rows: Rows) -> bool {
                $(self.$i.has_room(rows))&&+
            }

            open spec fn can_find_largest(&self, slot: int, has_nulls: bool) -> bool {
                seq![$(self.$i.can_find_largest(has_nulls)),+][slot]
            }

            #[cfg(not(verus_only))]
            fn into_dispatch(self) -> Vec<AggregationSlot> {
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
