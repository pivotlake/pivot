//! A list of functions that a `GROUP BY` computes, of any length and over columns of any type.
//!
//! The functions of a tuple in `slots` are compiled for just these functions. Pivot looks up
//! what to do for each function of a list, once for each batch.

use crate::pipeline::column_type::ColumnType;
use crate::pipeline::group_by::slots::{AggregateSlots, SumWidth};
#[cfg(verus_only)]
use crate::sql::aggregate::AggregateFunction;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(not(verus_only))]
use arrow_schema::{DECIMAL128_MAX_PRECISION, DataType};
#[cfg(not(verus_only))]
use dispatch::{AggregationKind, AggregationSlot};
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// One function of a list, and the type of the column it reads.
pub enum ListedSlot {
    CountStar,
    /// `count(column)`
    Count { column: usize },
    Sum {
        column: usize,
        column_type: ColumnType,
        /// No value of the column is farther from zero, or no digits if it has decimals.
        farthest: Ghost<int>,
    },
    Min { column: usize, column_type: ColumnType },
    Max { column: usize, column_type: ColumnType },
    /// `first(column)`
    First { column: usize, column_type: ColumnType },
    /// `any_value(column)`
    AnyValue { column: usize, column_type: ColumnType },
}

impl ListedSlot {
    pub open spec fn function(&self) -> AggregateFunction {
        match *self {
            ListedSlot::CountStar => AggregateFunction::CountStar,
            ListedSlot::Count { column } => AggregateFunction::Count(
                Expression::Column(column as int),
            ),
            ListedSlot::Sum { column, column_type, .. } => {
                let argument = Expression::Column(column as int);
                if column_type.is_float() {
                    AggregateFunction::SumOfFloats(argument)
                } else if column_type.is_decimal() {
                    AggregateFunction::SumOfDecimals { argument, scale: column_type.scale() }
                } else {
                    AggregateFunction::Sum(argument)
                }
            },
            ListedSlot::Min { column, .. } => AggregateFunction::Min(
                Expression::Column(column as int),
            ),
            ListedSlot::Max { column, .. } => AggregateFunction::Max(
                Expression::Column(column as int),
            ),
            ListedSlot::First { column, .. } => AggregateFunction::First(
                Expression::Column(column as int),
            ),
            ListedSlot::AnyValue { column, .. } => AggregateFunction::AnyValue(
                Expression::Column(column as int),
            ),
        }
    }

    /// Whether pivot has this function for its type of column, and can keep the value of a
    /// group as `is_wide` and `only_adds_up` say.
    pub open spec fn is_supported(&self, is_wide: bool, only_adds_up: bool) -> bool {
        match *self {
            ListedSlot::CountStar | ListedSlot::Count { .. } => true,
            ListedSlot::Sum { column_type, .. } => {
                &&& is_number(column_type)
                &&& column_type.is_float() ==> !only_adds_up
                &&& column_type.is_decimal() ==> is_wide
                &&& is_wide || fits_64_bits(column_type)
            },
            ListedSlot::Min { column_type, .. } | ListedSlot::Max { column_type, .. } => {
                &&& is_number(column_type) || is_time(column_type) || column_type is Text
                &&& !only_adds_up
                &&& is_wide || fits_64_bits(column_type)
            },
            ListedSlot::First { column_type, .. } | ListedSlot::AnyValue { column_type, .. } => {
                &&& {
                    ||| is_number(column_type)
                    ||| is_time(column_type)
                    ||| column_type is Text
                    ||| column_type is Boolean
                }
                &&& !only_adds_up
                &&& is_wide || fits_64_bits(column_type)
            },
        }
    }

    pub open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
        match *self {
            ListedSlot::CountStar => true,
            ListedSlot::Count { column } => column < types.len(),
            ListedSlot::Sum { column, column_type, .. }
            | ListedSlot::Min { column, column_type }
            | ListedSlot::Max { column, column_type }
            | ListedSlot::First { column, column_type }
            | ListedSlot::AnyValue { column, column_type } => {
                column < types.len() && types[column as int] == column_type
            },
        }
    }

    /// The type of the column with its results. `sum_type` is the one for sums of integers.
    pub open spec fn output_type(&self, sum_type: ColumnType) -> ColumnType {
        match *self {
            ListedSlot::CountStar | ListedSlot::Count { .. } => ColumnType::Int64,
            ListedSlot::Sum { column_type, .. } => match column_type {
                ColumnType::Float32 | ColumnType::Float64 => ColumnType::Float64,
                ColumnType::Decimal64 { scale, .. }
                | ColumnType::Decimal128 { scale, .. } => ColumnType::Decimal128 {
                    precision: 38,
                    scale,
                },
                _ => sum_type,
            },
            ListedSlot::Min { column_type, .. }
            | ListedSlot::Max { column_type, .. }
            | ListedSlot::First { column_type, .. }
            | ListedSlot::AnyValue { column_type, .. } => column_type,
        }
    }

    /// Whether no value to add up is farther from zero than it says.
    pub open spec fn can_hold(&self, row: Row) -> bool {
        self matches ListedSlot::Sum { column, farthest, .. } ==> match row[*column as int] {
            Value::Integer(value) => -farthest@ <= value <= farthest@,
            Value::Decimal { digits, .. } => -farthest@ <= digits <= farthest@,
            _ => true,
        }
    }

    pub open spec fn reads_no_null(&self, row: Row) -> bool {
        match *self {
            ListedSlot::CountStar => true,
            ListedSlot::Count { column }
            | ListedSlot::Sum { column, .. }
            | ListedSlot::Min { column, .. }
            | ListedSlot::Max { column, .. }
            | ListedSlot::First { column, .. }
            | ListedSlot::AnyValue { column, .. } => row[column as int] != Value::Null,
        }
    }

    pub open spec fn has_room<Width: SumWidth>(&self, rows: Rows) -> bool {
        match *self {
            ListedSlot::Sum { column_type, farthest, .. } => column_type.is_float()
                || Width::has_room(farthest@, rows.len()),
            _ => true,
        }
    }

    /// Texts and floats are not kept as integers that are in the same order.
    pub open spec fn can_find_largest(&self, has_nulls: bool) -> bool {
        match *self {
            ListedSlot::CountStar | ListedSlot::Count { .. } => true,
            ListedSlot::Sum { column_type, .. }
            | ListedSlot::Min { column_type, .. }
            | ListedSlot::Max { column_type, .. } => {
                !has_nulls && !(column_type.is_float() || column_type is Text)
            },
            ListedSlot::First { .. } | ListedSlot::AnyValue { .. } => false,
        }
    }

    #[cfg(not(verus_only))]
    fn into_dispatch<Width: SumWidth>(self) -> AggregationSlot {
        let (kind, column, column_type) = match self {
            ListedSlot::CountStar => {
                // It ignores which column it is given.
                return AggregationSlot::new(AggregationKind::CountStar, 0, DataType::Int64);
            },
            ListedSlot::Count { column } => {
                return AggregationSlot::new(AggregationKind::Count, column, DataType::Int64);
            },
            ListedSlot::Sum { column, column_type, .. } => {
                let output_type = match column_type {
                    ColumnType::Float32 | ColumnType::Float64 => DataType::Float64,
                    ColumnType::Decimal64 { scale, .. } | ColumnType::Decimal128 { scale, .. } => {
                        DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale)
                    },
                    _ => Width::DATA_TYPE,
                };
                return AggregationSlot::new(AggregationKind::Sum, column, output_type);
            },
            ListedSlot::Min { column, column_type } => (AggregationKind::Min, column, column_type),
            ListedSlot::Max { column, column_type } => (AggregationKind::Max, column, column_type),
            ListedSlot::First { column, column_type } => {
                (AggregationKind::First, column, column_type)
            },
            ListedSlot::AnyValue { column, column_type } => {
                (AggregationKind::AnyValue, column, column_type)
            },
        };
        AggregationSlot::new(kind, column, column_type.data_type())
    }
}

/// The numbers that a function of a list can read. Others have to be cast to one of these.
pub open spec fn is_number(column_type: ColumnType) -> bool {
    match column_type {
        ColumnType::Int16
        | ColumnType::Int32
        | ColumnType::Int64
        | ColumnType::UInt16
        | ColumnType::Int128
        | ColumnType::Decimal64 { .. }
        | ColumnType::Decimal128 { .. }
        | ColumnType::Float32
        | ColumnType::Float64 => true,
        _ => false,
    }
}

pub open spec fn is_time(column_type: ColumnType) -> bool {
    column_type is Date || column_type is Timestamp || column_type is TimestampTz
}

/// Whether pivot can keep any value of the type in an `i64`.
pub open spec fn fits_64_bits(column_type: ColumnType) -> bool {
    !(column_type is Int128 || column_type is Decimal128 || column_type is Text)
}

/// Any functions, whose values are kept in a `Width` each. An `i128` can keep all of them, and
/// an `i64` those that `fits_64_bits` says. It is faster if `ONLY_ADDS_UP`, which only counts
/// and sums other than those of floats can be.
pub struct SlotList<Width, const ONLY_ADDS_UP: bool> {
    pub slots: Vec<ListedSlot>,
    pub width: PhantomData<Width>,
}

impl<Width: SumWidth, const ONLY_ADDS_UP: bool> SlotList<Width, ONLY_ADDS_UP> {
    pub fn new(slots: Vec<ListedSlot>) -> (list: Self)
        ensures
            list.slots == slots,
    {
        SlotList { slots, width: PhantomData }
    }
}

impl<Width: SumWidth, const ONLY_ADDS_UP: bool> AggregateSlots for SlotList<Width, ONLY_ADDS_UP> {
    #[cfg(not(verus_only))]
    type WithoutNulls = Width::List<ONLY_ADDS_UP>;

    #[cfg(not(verus_only))]
    type WithNulls = Width::ListWithNulls<ONLY_ADDS_UP>;

    open spec fn functions(&self) -> Seq<AggregateFunction> {
        self.slots@.map_values(|slot: ListedSlot| slot.function())
    }

    /// It has a bit of a `u64` for each function, to say whether it has read a value.
    open spec fn is_supported(&self) -> bool {
        &&& 0 < self.slots.len() <= 64
        &&& forall|i: int|
            0 <= i < self.slots.len() ==> (#[trigger] self.slots[i]).is_supported(
                Width::is_wide(),
                ONLY_ADDS_UP,
            )
    }

    open spec fn can_read(&self, types: Seq<ColumnType>) -> bool {
        forall|i: int| 0 <= i < self.slots.len() ==> (#[trigger] self.slots[i]).can_read(types)
    }

    open spec fn output_types(&self) -> Seq<ColumnType> {
        self.slots@.map_values(|slot: ListedSlot| slot.output_type(Width::sum_type()))
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        forall|i: int| 0 <= i < self.slots.len() ==> (#[trigger] self.slots[i]).can_hold(row)
    }

    open spec fn read_no_null(&self, row: Row) -> bool {
        forall|i: int| 0 <= i < self.slots.len() ==> (#[trigger] self.slots[i]).reads_no_null(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        forall|i: int|
            0 <= i < self.slots.len() ==> (#[trigger] self.slots[i]).has_room::<Width>(rows)
    }

    open spec fn can_find_largest(&self, slot: int, has_nulls: bool) -> bool {
        self.slots[slot].can_find_largest(has_nulls)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<AggregationSlot> {
        self.slots.into_iter().map(|slot| slot.into_dispatch::<Width>()).collect()
    }
}

} // verus!
