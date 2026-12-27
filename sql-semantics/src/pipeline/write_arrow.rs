//! How `new_column` writes the values of each type.
//!
//! Verus does not read this file.

use crate::pipeline::column_value::{Days, Decimal, Microseconds, Nanoseconds};
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::ring_memory::{SlabAllocator, TextBlocks};
use crate::pipeline::verified_operator::OperatorError;
use arrow_array::types::{Decimal128Type, DecimalType, StringViewType};
use arrow_array::{ArrayRef, Decimal128Array};
use arrow_schema::{ArrowError, DECIMAL128_MAX_PRECISION};
use dispatch::arrays::{ArrayBuilder, PrimitiveBuilder, ValidityBuilder, ViewBuilder};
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
    fn write(
        &mut self,
        allocator: &mut SlabAllocator,
        value: Option<T>,
    ) -> Result<(), OperatorError>;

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
    fn write(&mut self, _: &mut SlabAllocator, value: Option<T>) -> Result<(), OperatorError> {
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
    fn write(
        &mut self,
        _: &mut SlabAllocator,
        value: Option<Decimal>,
    ) -> Result<(), OperatorError> {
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
    ) -> Result<(), OperatorError> {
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

pub struct WriteTexts {
    views: WriteElements<ViewBuilder<StringViewType>>,
    blocks: TextBlocks,
}

impl CreateWriter for WriteTexts {
    fn new(allocator: &mut SlabAllocator, capacity: usize) -> Self {
        WriteTexts {
            views: WriteElements::with_capacity(allocator, capacity),
            blocks: TextBlocks::default(),
        }
    }
}

impl<'a> WriteColumn<&'a [u8]> for WriteTexts {
    fn write(
        &mut self,
        allocator: &mut SlabAllocator,
        text: Option<&'a [u8]>,
    ) -> Result<(), OperatorError> {
        let view = match text {
            Some(text) => {
                str::from_utf8(text).map_err(|error| OperatorError::Operator(error.into()))?;
                Some(self.blocks.store(allocator, text)?)
            }
            None => None,
        };
        self.views.write_element(view);
        Ok(())
    }

    fn finish(mut self) -> ArrayRef {
        self.views.values.buffers = self.blocks.into_buffers();
        self.views.into_array()
    }
}

fn fail(error: ArrowError) -> OperatorError {
    OperatorError::Operator(error.into())
}
