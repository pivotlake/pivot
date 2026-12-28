//! How `new_column` writes the values of each type.
//!
//! Verus does not read this file.

use crate::pipeline::column_value::{
    Bytes, Days, Decimal, Interval, Microseconds, Nanoseconds, TimeOfDay, Uuid,
};
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::ring_memory::{SlabAllocator, TextBlocks};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, BinaryViewType, ByteViewType, Decimal128Type, DecimalType, StringViewType,
};
use arrow_array::{Array, ArrayRef, Decimal128Array, FixedSizeBinaryArray, PrimitiveArray};
use arrow_buffer::{BooleanBuffer, IntervalMonthDayNano, NullBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DECIMAL128_MAX_PRECISION};
use dispatch::UnaryError;
use dispatch::arrays::{ArrayBuilder, PrimitiveBuilder, SlabColumn, ValidityBuilder, ViewBuilder};
use dispatch::memory::BUFFER_SIZE;
use std::sync::Arc;

/// The widest values are the views of texts, and decimals.
const _: () = assert!(MAX_NEW_ROWS * size_of::<u128>() <= BUFFER_SIZE);

pub trait CreateWriter {
    fn new(allocator: &mut SlabAllocator, capacity: usize) -> Self;
}

/// Writes a column of `T`s.
pub trait WriteColumn<T>: CreateWriter {
    /// Writes a value for which there is still room.
    fn write(&mut self, allocator: &mut SlabAllocator, value: Option<T>) -> Result<(), UnaryError>;

    fn finish(self) -> ArrayRef;
}

/// Writes values that Arrow keeps as elements of a `B`.
pub struct WriteElements<B> {
    values: B,
    /// Has a bit for each value up to the last NULL.
    validity: ValidityBuilder,
}

impl<B: ArrayBuilder> WriteElements<B> {
    fn with_capacity(allocator: &mut SlabAllocator, capacity: usize) -> Self {
        WriteElements {
            values: B::with_capacity(allocator, capacity),
            validity: ValidityBuilder::with_capacity(allocator, capacity),
        }
    }

    fn write_element(&mut self, element: Option<B::Element>) {
        let Some(element) = element else {
            self.mark_values_since_last_null();
            self.validity.append_n(1, false);
            self.values.push(&B::Element::default(), 1);
            return;
        };
        self.values.push(&element, 1);
    }

    fn mark_values_since_last_null(&mut self) {
        let count = self.values.len() - self.validity.len();
        self.validity.append_n(count, true);
    }

    fn into_array(mut self) -> ArrayRef {
        if self.validity.is_empty() {
            return self.values.into_array(None);
        }
        self.mark_values_since_last_null();
        self.values.into_array(Some(self.validity.into_buffer()))
    }
}

impl<B: ArrayBuilder> CreateWriter for WriteElements<B> {
    fn new(allocator: &mut SlabAllocator, capacity: usize) -> Self {
        Self::with_capacity(allocator, capacity)
    }
}

impl<B: ArrayBuilder, T: Into<B::Element>> WriteColumn<T> for WriteElements<B> {
    #[inline]
    fn write(&mut self, _: &mut SlabAllocator, value: Option<T>) -> Result<(), UnaryError> {
        self.write_element(value.map(T::into));
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        self.into_array()
    }
}

impl From<Microseconds> for i64 {
    fn from(time: Microseconds) -> i64 {
        time.0
    }
}

impl From<Nanoseconds> for i64 {
    fn from(time: Nanoseconds) -> i64 {
        time.0
    }
}

impl From<TimeOfDay> for i64 {
    fn from(time: TimeOfDay) -> i64 {
        time.0
    }
}

impl From<Interval> for IntervalMonthDayNano {
    fn from(interval: Interval) -> IntervalMonthDayNano {
        IntervalMonthDayNano::new(interval.months, interval.days, interval.nanoseconds)
    }
}

impl From<Days> for i32 {
    fn from(day: Days) -> i32 {
        day.0
    }
}

/// Writes numbers with the same scale, and up to 38 digits.
pub struct WriteDecimals {
    digits: WriteElements<PrimitiveBuilder<Decimal128Type>>,
    scale: i8,
}

impl WriteDecimals {
    pub fn with_scale(allocator: &mut SlabAllocator, capacity: usize, scale: i8) -> Self {
        WriteDecimals {
            digits: WriteElements::with_capacity(allocator, capacity),
            scale,
        }
    }
}

impl WriteColumn<Decimal> for WriteDecimals {
    fn write(&mut self, _: &mut SlabAllocator, value: Option<Decimal>) -> Result<(), UnaryError> {
        if let Some(Decimal { digits, scale }) = value {
            if scale != self.scale {
                let message = "the decimals of a column have different scales".to_string();
                return Err(fail(ArrowError::InvalidArgumentError(message)));
            }
            Decimal128Type::validate_decimal_precision(digits, DECIMAL128_MAX_PRECISION, scale)
                .map_err(fail)?;
        }
        self.digits.write_element(value.map(|value| value.digits));
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        let digits = self.digits.into_array();
        let digits = digits.as_any().downcast_ref::<Decimal128Array>();
        let decimals = digits
            .expect("this is the type that was written")
            .clone()
            .with_precision_and_scale(DECIMAL128_MAX_PRECISION, self.scale)
            .expect("a type with decimals has this scale");
        Arc::new(decimals)
    }
}

impl WriteColumn<i128> for WriteDecimals {
    fn write(
        &mut self,
        allocator: &mut SlabAllocator,
        value: Option<i128>,
    ) -> Result<(), UnaryError> {
        self.write(allocator, value.map(|digits| Decimal { digits, scale: 0 }))
    }

    fn finish(self) -> ArrayRef {
        <Self as WriteColumn<Decimal>>::finish(self)
    }
}

impl CreateWriter for WriteDecimals {
    /// Writes integers.
    fn new(allocator: &mut SlabAllocator, capacity: usize) -> Self {
        WriteDecimals::with_scale(allocator, capacity, 0)
    }
}

/// Writes texts or binary values.
pub struct WriteViews<V: ByteViewType> {
    views: WriteElements<ViewBuilder<V>>,
    blocks: TextBlocks,
}

impl<V: ByteViewType> WriteViews<V> {
    fn write_bytes(
        &mut self,
        allocator: &mut SlabAllocator,
        bytes: Option<&[u8]>,
    ) -> Result<(), UnaryError> {
        let view = bytes.map(|bytes| self.blocks.store(allocator, bytes));
        self.views.write_element(view.transpose()?);
        Ok(())
    }

    fn into_array(mut self) -> ArrayRef {
        self.views.values.buffers = self.blocks.into_buffers();
        self.views.into_array()
    }
}

impl<V: ByteViewType> CreateWriter for WriteViews<V> {
    fn new(allocator: &mut SlabAllocator, capacity: usize) -> Self {
        WriteViews {
            views: WriteElements::with_capacity(allocator, capacity),
            blocks: TextBlocks::default(),
        }
    }
}

impl<'a> WriteColumn<&'a [u8]> for WriteViews<StringViewType> {
    fn write(
        &mut self,
        allocator: &mut SlabAllocator,
        text: Option<&'a [u8]>,
    ) -> Result<(), UnaryError> {
        if let Some(text) = text {
            str::from_utf8(text).map_err(|error| UnaryError::Operator(error.into()))?;
        }
        self.write_bytes(allocator, text)
    }

    fn finish(self) -> ArrayRef {
        self.into_array()
    }
}

impl<'a> WriteColumn<Bytes<'a>> for WriteViews<BinaryViewType> {
    fn write(
        &mut self,
        allocator: &mut SlabAllocator,
        value: Option<Bytes<'a>>,
    ) -> Result<(), UnaryError> {
        self.write_bytes(allocator, value.map(|value| value.0))
    }

    fn finish(self) -> ArrayRef {
        self.into_array()
    }
}

/// Writes UUIDs, whose 16 bytes are those of a number with 128 bits.
pub struct WriteUuids {
    numbers: WriteElements<PrimitiveBuilder<Decimal128Type>>,
}

impl CreateWriter for WriteUuids {
    fn new(allocator: &mut SlabAllocator, capacity: usize) -> Self {
        WriteUuids {
            numbers: WriteElements::with_capacity(allocator, capacity),
        }
    }
}

impl WriteColumn<Uuid> for WriteUuids {
    fn write(&mut self, _: &mut SlabAllocator, uuid: Option<Uuid>) -> Result<(), UnaryError> {
        let number = uuid.map(|uuid| i128::from_ne_bytes(uuid.0));
        self.numbers.write_element(number);
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        let numbers = self.numbers.into_array();
        let numbers = numbers.as_primitive::<Decimal128Type>();
        let bytes = numbers.values().inner().clone();
        let uuids = FixedSizeBinaryArray::new(16, bytes, numbers.nulls().cloned());
        Arc::new(uuids)
    }
}

/// A column of type `A` that takes over the memory of `values`, which have to be what it holds.
/// `marks` has a bit for each value, which is NULL if the bit is not set.
pub fn create_array<T: Copy, A: ArrowPrimitiveType>(
    values: SlabColumn<T>,
    marks: Option<SlabColumn<u8>>,
) -> ArrayRef {
    const { assert!(size_of::<T>() == size_of::<A::Native>()) };
    let len = values.len();
    let nulls = marks
        .map(|marks| NullBuffer::new(BooleanBuffer::new(marks.into_buffer(), 0, len)))
        .filter(|nulls| nulls.null_count() > 0);
    let values = ScalarBuffer::new(values.into_buffer(), 0, len);
    Arc::new(PrimitiveArray::<A>::new(values, nulls))
}

fn fail(error: ArrowError) -> UnaryError {
    UnaryError::Operator(error.into())
}
