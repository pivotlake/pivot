//! The values that the kit calculates with, one row at a time: how it reads them from the
//! columns of a batch, and how it writes them to a new column.
//!
//! It reads and writes booleans, whole numbers of up to 64 bits, dates, decimals, floats of 64
//! bits and text, and reads whole numbers of 128 bits. A column of another type can pass through
//! a step, but an expression that reads it fails the query.

use arrow_array::{ArrayRef, RecordBatch};
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::column_value::{Days, Decimal, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::value::{Row, Value};
use vstd::prelude::*;

verus! {

/// A value of SQL, as the kit holds it while it calculates.
#[derive(Clone, Copy)]
pub enum ExecValue<'a> {
    Null,
    Boolean(bool),
    Integer(i128),
    /// A day, counted from the first of 1970.
    Date(i32),
    Decimal { digits: i128, scale: i8 },
    Float(f64),
    /// The bytes of a text, which a column of a batch or an expression holds.
    Text(&'a [u8]),
}

impl<'a> View for ExecValue<'a> {
    type V = Value;

    open spec fn view(&self) -> Value {
        match self {
            ExecValue::Null => Value::Null,
            ExecValue::Boolean(value) => Value::Boolean(*value),
            ExecValue::Integer(value) => Value::Integer(*value as int),
            ExecValue::Date(days) => Value::Date(*days as int),
            ExecValue::Decimal { digits, scale } => Value::Decimal {
                digits: *digits as int,
                scale: *scale as int,
            },
            ExecValue::Float(value) => Value::Float(*value),
            ExecValue::Text(bytes) => Value::Text(bytes@),
        }
    }
}

impl<'a> ExecValue<'a> {
    pub fn is_null(&self) -> (is_null: bool)
        ensures
            is_null == (self@ == Value::Null),
    {
        match self {
            ExecValue::Null => true,
            _ => false,
        }
    }

    /// Whether a condition with this value holds. One that is NULL does not.
    pub fn is_true(&self) -> (is_true: bool)
        ensures
            is_true == (self@ == Value::Boolean(true)),
    {
        match self {
            ExecValue::Boolean(value) => *value,
            _ => false,
        }
    }
}

/// A column of a batch that values can be read from.
pub enum ReadColumn<'a> {
    /// A column of a type that the kit does not read.
    Unread,
    Boolean(Column<'a, bool>),
    Int8(Column<'a, i8>),
    Int16(Column<'a, i16>),
    Int32(Column<'a, i32>),
    Int64(Column<'a, i64>),
    Date(Column<'a, Days>),
    Decimal(Column<'a, Decimal>),
    Float64(Column<'a, f64>),
    Int128(Column<'a, i128>),
    Text(Column<'a, &'a [u8]>),
}

impl<'a> ReadColumn<'a> {
    /// How many rows the column has.
    pub open spec fn len(&self) -> nat {
        match self {
            ReadColumn::Unread => 0,
            ReadColumn::Boolean(column) => column@.len(),
            ReadColumn::Int8(column) => column@.len(),
            ReadColumn::Int16(column) => column@.len(),
            ReadColumn::Int32(column) => column@.len(),
            ReadColumn::Int64(column) => column@.len(),
            ReadColumn::Date(column) => column@.len(),
            ReadColumn::Decimal(column) => column@.len(),
            ReadColumn::Float64(column) => column@.len(),
            ReadColumn::Int128(column) => column@.len(),
            ReadColumn::Text(column) => column@.len(),
        }
    }

    /// The value of a row.
    pub open spec fn value_at(&self, row: int) -> Value {
        match self {
            ReadColumn::Unread => Value::Null,
            ReadColumn::Boolean(column) => value_or_null(column@[row]),
            ReadColumn::Int8(column) => value_or_null(column@[row]),
            ReadColumn::Int16(column) => value_or_null(column@[row]),
            ReadColumn::Int32(column) => value_or_null(column@[row]),
            ReadColumn::Int64(column) => value_or_null(column@[row]),
            ReadColumn::Date(column) => value_or_null(column@[row]),
            ReadColumn::Decimal(column) => value_or_null(column@[row]),
            ReadColumn::Float64(column) => value_or_null(column@[row]),
            ReadColumn::Int128(column) => value_or_null(column@[row]),
            ReadColumn::Text(column) => value_or_null(column@[row]),
        }
    }

    /// Whether this is `column` of `rows`, if it can be read.
    pub open spec fn holds(&self, rows: Seq<Row>, column: int) -> bool {
        !(self is Unread) ==> {
            &&& self.len() == rows.len()
            &&& forall|row: int|
                0 <= row < rows.len() ==> #[trigger] self.value_at(row) == rows[row][column]
        }
    }

    /// The value of a row. Fails for a column that the kit does not read.
    pub fn read(&'a self, row: u32) -> (result: Result<ExecValue<'a>, UnaryError>)
        requires
            !(self is Unread) ==> row < self.len(),
        ensures
            result matches Ok(value) ==> !(self is Unread) && value@ == self.value_at(row as int),
    {
        match self {
            ReadColumn::Unread => Err(create_error("the kit cannot read a column of this type")),
            ReadColumn::Boolean(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Boolean(value),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Int8(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Integer(value as i128),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Int16(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Integer(value as i128),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Int32(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Integer(value as i128),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Int64(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Integer(value as i128),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Date(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Date(value.0),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Decimal(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Decimal { digits: value.digits, scale: value.scale },
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Float64(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Float(value),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Int128(column) => Ok(
                match column.read(row) {
                    Some(value) => ExecValue::Integer(value),
                    None => ExecValue::Null,
                },
            ),
            ReadColumn::Text(column) => Ok(
                match column.read(row) {
                    Some(bytes) => ExecValue::Text(bytes),
                    None => ExecValue::Null,
                },
            ),
        }
    }
}

/// Whether `columns` are the columns of `rows`, in their order.
pub open spec fn hold_rows(columns: Seq<ReadColumn>, rows: Seq<Row>) -> bool {
    forall|column: int| 0 <= column < columns.len() ==> (#[trigger] columns[column]).holds(rows, column)
}

/// Whether `column` is what `open_column` returns for a column of `column_type`: the values in
/// that type, or `Unread`.
pub open spec fn is_opened_as(column: ReadColumn, column_type: Type) -> bool {
    match column_type {
        Type::Boolean => column is Boolean,
        Type::Int8 => column is Int8,
        Type::Int16 => column is Int16,
        Type::Int32 => column is Int32,
        Type::Int64 => column is Int64,
        Type::Date => column is Date,
        Type::Float64 => column is Float64,
        Type::Int128 => column is Int128,
        Type::Utf8 => column is Text,
        Type::Decimal { .. } => column is Decimal,
        _ => column is Unread,
    }
}

/// Whether `columns` are what `open_columns` returns for columns of `types`.
pub open spec fn are_opened_as(columns: Seq<ReadColumn>, types: Seq<Type>) -> bool {
    &&& columns.len() == types.len()
    &&& forall|column: int|
        0 <= column < columns.len() ==> is_opened_as(#[trigger] columns[column], types[column])
}

/// Opens one column of a batch. Fails if a decimal of few digits cannot be widened.
pub fn open_column<'a>(batch: &RecordBatch, column: usize, column_type: &Type) -> (result: Result<
    ReadColumn<'a>,
    UnaryError,
>)
    requires
        column < batch.column_types().len(),
        batch.column_types()[column as int] == *column_type,
    ensures
        result matches Ok(opened) ==> {
            &&& opened.holds(batch.rows(), column as int)
            &&& is_opened_as(opened, *column_type)
        },
{
    match column_type {
        Type::Boolean => Ok(ReadColumn::Boolean(batch.read_column::<bool>(column))),
        Type::Int8 => Ok(ReadColumn::Int8(batch.read_column::<i8>(column))),
        Type::Int16 => Ok(ReadColumn::Int16(batch.read_column::<i16>(column))),
        Type::Int32 => Ok(ReadColumn::Int32(batch.read_column::<i32>(column))),
        Type::Int64 => Ok(ReadColumn::Int64(batch.read_column::<i64>(column))),
        Type::Date => Ok(ReadColumn::Date(batch.read_column::<Days>(column))),
        Type::Float64 => Ok(ReadColumn::Float64(batch.read_column::<f64>(column))),
        Type::Int128 => Ok(ReadColumn::Int128(batch.read_column::<i128>(column))),
        Type::Utf8 => Ok(ReadColumn::Text(batch.read_column::<&[u8]>(column))),
        Type::Decimal { precision, scale } => {
            if *precision > 18 {
                Ok(ReadColumn::Decimal(batch.read_column::<Decimal>(column)))
            } else {
                // Pivot holds such a column in 64 bits, and only reads decimals of 128.
                let wide = batch.cast_column(column, Type::Decimal { precision: 38, scale: *scale })?;
                Ok(ReadColumn::Decimal(wide.read_column::<Decimal>(column)))
            }
        },
        _ => Ok(ReadColumn::Unread),
    }
}

/// Opens the columns of a batch, which have `types`.
pub fn open_columns<'a>(batch: &RecordBatch, types: &Vec<Type>) -> (result: Result<
    Vec<ReadColumn<'a>>,
    UnaryError,
>)
    requires
        batch.column_types() == types@,
    ensures
        result matches Ok(columns) ==> {
            &&& columns.len() == types.len()
            &&& hold_rows(columns@, batch.rows())
            &&& are_opened_as(columns@, types@)
        },
{
    let mut columns: Vec<ReadColumn<'a>> = Vec::with_capacity(types.len());
    for column in 0..types.len()
        invariant
            batch.column_types() == types@,
            columns.len() == column,
            hold_rows(columns@, batch.rows()),
            forall|opened: int|
                0 <= opened < column ==> is_opened_as(#[trigger] columns@[opened], types@[opened]),
    {
        let opened = open_column(batch, column, &types[column])?;
        columns.push(opened);
    }
    Ok(columns)
}

/// A copy of a list of types, for a closure of each worker to keep.
pub fn copy_types(types: &Vec<Type>) -> (copy: Vec<Type>)
    ensures
        copy@ == types@,
{
    let mut copy: Vec<Type> = Vec::with_capacity(types.len());
    for i in 0..types.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == types[j],
    {
        copy.push(types[i].clone());
    }
    assert(copy@ =~= types@);
    copy
}

/// A new column that values are written to, one row after the other.
pub enum WriteColumn<'a> {
    Boolean(ColumnBuilder<'static, bool>),
    Int32(ColumnBuilder<'static, i32>),
    Int64(ColumnBuilder<'static, i64>),
    Date(ColumnBuilder<'static, Days>),
    /// Decimals with this many digits after the point.
    Decimal(ColumnBuilder<'static, Decimal>, i8),
    Float64(ColumnBuilder<'static, f64>),
    Text(ColumnBuilder<'a, &'a [u8]>),
}

impl<'a> WriteColumn<'a> {
    /// The values written so far.
    pub open spec fn values(&self) -> Seq<Value> {
        match self {
            WriteColumn::Boolean(builder) => builder@,
            WriteColumn::Int32(builder) => builder@,
            WriteColumn::Int64(builder) => builder@,
            WriteColumn::Date(builder) => builder@,
            WriteColumn::Decimal(builder, _) => builder@,
            WriteColumn::Float64(builder) => builder@,
            WriteColumn::Text(builder) => builder@,
        }
    }

    /// How many values there is room for.
    pub open spec fn capacity(&self) -> nat {
        match self {
            WriteColumn::Boolean(builder) => builder.capacity(),
            WriteColumn::Int32(builder) => builder.capacity(),
            WriteColumn::Int64(builder) => builder.capacity(),
            WriteColumn::Date(builder) => builder.capacity(),
            WriteColumn::Decimal(builder, _) => builder.capacity(),
            WriteColumn::Float64(builder) => builder.capacity(),
            WriteColumn::Text(builder) => builder.capacity(),
        }
    }

    pub open spec fn column_type(&self) -> Type {
        match self {
            WriteColumn::Boolean(builder) => builder.column_type(),
            WriteColumn::Int32(builder) => builder.column_type(),
            WriteColumn::Int64(builder) => builder.column_type(),
            WriteColumn::Date(builder) => builder.column_type(),
            WriteColumn::Decimal(builder, _) => builder.column_type(),
            WriteColumn::Float64(builder) => builder.column_type(),
            WriteColumn::Text(builder) => builder.column_type(),
        }
    }

    /// Whether the kit can write a column of the type. A decimal has to have 38 digits, as every
    /// new column of decimals has.
    pub open spec fn can_write(column_type: Type) -> bool {
        match column_type {
            Type::Boolean | Type::Int32 | Type::Int64 | Type::Date | Type::Float64 | Type::Utf8 => true,
            Type::Decimal { precision, scale } => precision == 38 && 0 <= scale <= 38,
            _ => false,
        }
    }

    /// A column of `column_type` with room for `capacity` values. Fails for a type that the kit
    /// does not write.
    pub fn create(allocator: &mut SlabAllocator, capacity: usize, column_type: &Type) -> (result:
        Result<Self, UnaryError>)
        requires
            capacity <= MAX_NEW_ROWS,
        ensures
            result matches Ok(column) ==> {
                &&& column.values() == Seq::<Value>::empty()
                &&& column.capacity() == capacity
                &&& column.column_type() == *column_type
            },
            Self::can_write(*column_type) ==> result is Ok,
    {
        match column_type {
            Type::Boolean => Ok(WriteColumn::Boolean(ColumnBuilder::<bool>::new(allocator, capacity))),
            Type::Int32 => Ok(WriteColumn::Int32(ColumnBuilder::<i32>::new(allocator, capacity))),
            Type::Int64 => Ok(WriteColumn::Int64(ColumnBuilder::<i64>::new(allocator, capacity))),
            Type::Date => Ok(WriteColumn::Date(ColumnBuilder::<Days>::new(allocator, capacity))),
            Type::Float64 => Ok(
                WriteColumn::Float64(ColumnBuilder::<f64>::new(allocator, capacity)),
            ),
            Type::Utf8 => Ok(WriteColumn::Text(ColumnBuilder::<&[u8]>::new(allocator, capacity))),
            Type::Decimal { precision, scale } => {
                if *precision == 38 && 0 <= *scale && *scale <= 38 {
                    Ok(
                        WriteColumn::Decimal(
                            ColumnBuilder::<Decimal>::with_scale(allocator, capacity, *scale),
                            *scale,
                        ),
                    )
                } else {
                    Err(create_error("the kit only writes decimals of 38 digits"))
                }
            },
            _ => Err(create_error("the kit cannot write a column of this type")),
        }
    }

    /// The column with one more value. Fails if the value is not one of the type of the column.
    pub fn push(self, allocator: &mut SlabAllocator, value: ExecValue<'a>) -> (result: Result<
        Self,
        UnaryError,
    >)
        requires
            self.values().len() < self.capacity(),
        ensures
            result matches Ok(column) ==> {
                &&& column.values() == self.values().push(value@)
                &&& column.capacity() == self.capacity()
                &&& column.column_type() == self.column_type()
            },
    {
        match (self, value) {
            (WriteColumn::Boolean(mut builder), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Boolean(builder))
            },
            (WriteColumn::Boolean(mut builder), ExecValue::Boolean(value)) => {
                builder.push(allocator, Some(value))?;
                Ok(WriteColumn::Boolean(builder))
            },
            (WriteColumn::Int32(mut builder), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Int32(builder))
            },
            (WriteColumn::Int32(mut builder), ExecValue::Integer(value)) => {
                if value < i32::MIN as i128 || value > i32::MAX as i128 {
                    return Err(create_error("a number is too large for its column"));
                }
                builder.push(allocator, Some(value as i32))?;
                Ok(WriteColumn::Int32(builder))
            },
            (WriteColumn::Int64(mut builder), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Int64(builder))
            },
            (WriteColumn::Int64(mut builder), ExecValue::Integer(value)) => {
                if value < i64::MIN as i128 || value > i64::MAX as i128 {
                    return Err(create_error("a number is too large for its column"));
                }
                builder.push(allocator, Some(value as i64))?;
                Ok(WriteColumn::Int64(builder))
            },
            (WriteColumn::Date(mut builder), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Date(builder))
            },
            (WriteColumn::Date(mut builder), ExecValue::Date(days)) => {
                builder.push(allocator, Some(Days(days)))?;
                Ok(WriteColumn::Date(builder))
            },
            (WriteColumn::Decimal(mut builder, scale), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Decimal(builder, scale))
            },
            (
                WriteColumn::Decimal(mut builder, scale),
                ExecValue::Decimal { digits, scale: own_scale },
            ) => {
                if own_scale != scale {
                    return Err(create_error("a decimal has another scale than its column"));
                }
                builder.push(allocator, Some(Decimal { digits, scale: own_scale }))?;
                Ok(WriteColumn::Decimal(builder, scale))
            },
            (WriteColumn::Float64(mut builder), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Float64(builder))
            },
            (WriteColumn::Float64(mut builder), ExecValue::Float(value)) => {
                builder.push(allocator, Some(value))?;
                Ok(WriteColumn::Float64(builder))
            },
            (WriteColumn::Text(mut builder), ExecValue::Null) => {
                builder.push(allocator, None)?;
                Ok(WriteColumn::Text(builder))
            },
            (WriteColumn::Text(mut builder), ExecValue::Text(bytes)) => {
                builder.push(allocator, Some(bytes))?;
                Ok(WriteColumn::Text(builder))
            },
            _ => Err(create_error("a value is not of the type of its column")),
        }
    }

    pub fn finish(self) -> (column: ArrayRef)
        ensures
            column.values() == self.values(),
            column.column_type() == self.column_type(),
    {
        match self {
            WriteColumn::Boolean(builder) => builder.finish(),
            WriteColumn::Int32(builder) => builder.finish(),
            WriteColumn::Int64(builder) => builder.finish(),
            WriteColumn::Date(builder) => builder.finish(),
            WriteColumn::Decimal(builder, _) => builder.finish(),
            WriteColumn::Float64(builder) => builder.finish(),
            WriteColumn::Text(builder) => builder.finish(),
        }
    }
}

/// Reads a constant of the query that is a whole number of 32 bits or NULL, like an argument of
/// the function.
pub fn read_int32_constant(constants: &RecordBatch, column: usize) -> (value: ExecValue<'static>)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int32,
    ensures
        value@ == constants.rows()[0][column as int],
{
    let values = constants.read_column::<i32>(column);
    assert(constants.rows()[0][column as int] == value_or_null(values@[0]));
    match values.read(0) {
        Some(value) => ExecValue::Integer(value as i128),
        None => ExecValue::Null,
    }
}

/// The same for a whole number of 64 bits.
pub fn read_int64_constant(constants: &RecordBatch, column: usize) -> (value: ExecValue<'static>)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int64,
    ensures
        value@ == constants.rows()[0][column as int],
{
    let values = constants.read_column::<i64>(column);
    assert(constants.rows()[0][column as int] == value_or_null(values@[0]));
    match values.read(0) {
        Some(value) => ExecValue::Integer(value as i128),
        None => ExecValue::Null,
    }
}

/// Reads a constant of the query that counts rows, like the one of a `LIMIT` or an `OFFSET`:
/// a whole number of 64 bits that is not negative.
pub fn read_count_constant(constants: &RecordBatch, column: usize) -> (count: usize)
    requires
        constants.rows().len() == 1,
        column < constants.column_types().len(),
        constants.column_types()[column as int] == Type::Int64,
        constants.rows()[0][column as int] != Value::Null,
        constants.rows()[0][column as int]->Integer_0 >= 0,
    ensures
        Value::Integer(count as int) == constants.rows()[0][column as int],
        count <= i64::MAX,
{
    let values = constants.read_column::<i64>(column);
    assert(constants.rows()[0][column as int] == value_or_null(values@[0]));
    let count = values.read(0).unwrap();
    count as usize
}

} // verus!
