//! What the functions of Arrow's `RecordBatch` do. All operators take and send such batches.
//!
//! What a function here `ensures` is a promise about the code of Arrow and pivot, which is
//! trusted and not proved.

use crate::pipeline::arrow_batch;
use crate::pipeline::column::Column;
#[cfg(verus_only)]
use crate::pipeline::column_type::{can_be_cast, cast_to_type, is_null_or_value, keeps_values};
use crate::pipeline::column_value::ColumnValue;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
#[cfg(verus_only)]
use crate::pipeline::extract::{cast_of, extracted_type, read_extract};
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::stored_integer::{can_be_reinterpreted, reinterpret};
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
use crate::sql::function::FunctionEvaluator;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use dispatch::{UnaryError, VariantExtract};
use planner::types::Type;
use std::fmt::Debug;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRecordBatch(RecordBatch);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExArrowError(ArrowError);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSchema(Schema);

#[verifier::external_trait_specification]
pub trait ExArray: Debug + Send + Sync {
    type ExternalTraitSpecificationFor: Array;
}

/// What proofs know about a column that is not part of a batch.
pub trait ColumnValues {
    spec fn values(&self) -> Seq<Value>;

    spec fn column_type(&self) -> Type;
}

impl ColumnValues for ArrayRef {
    uninterp spec fn values(&self) -> Seq<Value>;

    uninterp spec fn column_type(&self) -> Type;
}

pub assume_specification[ RecordBatch::num_rows ](batch: &RecordBatch) -> (count: usize)
    ensures
        count == batch.rows().len(),
;

pub assume_specification[ RecordBatch::num_columns ](batch: &RecordBatch) -> (count: usize)
    ensures
        count == batch.column_types().len(),
;

pub assume_specification[ RecordBatch::column ](batch: &RecordBatch, column: usize) -> (values:
    &ArrayRef)
    requires
        column < batch.column_types().len(),
    ensures
        values.column_type() == batch.column_types()[column as int],
        values.values().len() == batch.rows().len(),
        forall|row: int|
            #![trigger values.values()[row]]
            #![trigger batch.rows()[row][column as int]]
            0 <= row < batch.rows().len() ==> values.values()[row]
                == batch.rows()[row][column as int],
;

/// The columns at `columns`, in that order.
pub assume_specification[ RecordBatch::project ](batch: &RecordBatch, columns: &[usize]) -> (result:
    Result<RecordBatch, ArrowError>)
    requires
        has_columns(batch.column_types(), columns@),
    ensures
        result matches Ok(projected) && {
            &&& projected.rows() == batch.rows().map_values(|row: Row| pick_columns(row, columns@))
            &&& projected.column_types() == pick_columns(batch.column_types(), columns@)
        },
;

pub assume_specification[ RecordBatch::slice ](
    batch: &RecordBatch,
    offset: usize,
    length: usize,
) -> (slice: RecordBatch)
    requires
        offset + length <= batch.rows().len(),
    ensures
        slice.rows() == batch.rows().subrange(offset as int, offset + length),
        slice.column_types() == batch.column_types(),
;

pub assume_specification[ <RecordBatch as Clone>::clone ](batch: &RecordBatch) -> (copy:
    RecordBatch)
    ensures
        copy == *batch,
;

/// The values at `positions`, in that order.
pub assume_specification[ dispatch::arrays::take ](
    allocator: &mut SlabAllocator,
    column: &ArrayRef,
    positions: &[u32],
) -> (result: Result<ArrayRef, ArrowError>)
    requires
        positions.len() <= MAX_NEW_ROWS,
        forall|i: int| 0 <= i < positions.len() ==> positions[i] < column.values().len(),
    ensures
        result matches Ok(taken) ==> {
            &&& taken.values() == Seq::new(
                positions.len() as nat,
                |i: int| column.values()[positions[i] as int],
            )
            &&& taken.column_type() == column.column_type()
        },
;

/// What proofs know about a batch, and functions on batches that Arrow has only in parts.
pub trait Batch: Sized {
    /// The batch as rows. Only proofs use it.
    spec fn rows(&self) -> Seq<Row>;

    /// The type of each column. Only proofs use it.
    spec fn column_types(&self) -> Seq<Type>;

    proof fn values_have_their_types(&self)
        ensures
            forall|row: int|
                0 <= row < self.rows().len() ==> (#[trigger] self.rows()[row]).len()
                    == self.column_types().len(),
            forall|row: int, column: int|
                0 <= row < self.rows().len() && 0 <= column < self.column_types().len()
                    ==> is_null_or_value(
                    #[trigger] self.rows()[row],
                    column,
                    #[trigger] self.column_types()[column],
                ),
    ;

    /// The same as `num_rows`. Positions of rows only have 32 bits, so it panics if the batch has
    /// too many rows for that.
    fn count_rows(&self) -> (count: u32)
        ensures
            count == self.rows().len(),
    ;

    /// The values in `column`, where `None` is NULL.
    fn read_column<'a, T: ColumnValue<'a>>(&self, column: usize) -> (values: Column<'a, T>)
        requires
            column < self.column_types().len(),
            T::can_read(self.column_types()[column as int]),
        ensures
            values@.len() == self.rows().len(),
            forall|row: int|
                0 <= row < self.rows().len() ==> #[trigger] self.rows()[row][column as int]
                    == value_or_null(values@[row]),
    ;

    /// The batch with `column` cast to `column_type`, as `CAST` does. Fails if that type does not
    /// have one of the values, like an integer that needs more bits.
    fn cast_column(&self, column: usize, column_type: Type) -> (result: Result<
        Self,
        UnaryError,
    >)
        requires
            column < self.column_types().len(),
            can_be_cast(self.column_types()[column as int], column_type),
        ensures
            result matches Ok(cast) ==> {
                let own_type = self.column_types()[column as int];
                &&& cast.rows() == self.rows().map_values(
                    |row: Row|
                        row.update(column as int, cast_to_type(row[column as int], column_type)),
                )
                &&& keeps_values(own_type, column_type) ==> cast.rows() == self.rows()
                &&& cast.column_types() == self.column_types().update(column as int, column_type)
            },
    ;

    /// The batch when the integers that Arrow holds for `column` are read as values of another
    /// type. Fails if that does not have one of them, like a decimal with more digits.
    fn reinterpret_column(&self, column: usize, column_type: Type) -> (result: Result<
        Self,
        UnaryError,
    >)
        requires
            column < self.column_types().len(),
            can_be_reinterpreted(self.column_types()[column as int], column_type),
        ensures
            result matches Ok(changed) ==> {
                let own_type = self.column_types()[column as int];
                &&& changed.rows() == self.rows().map_values(
                    |row: Row|
                        row.update(
                            column as int,
                            reinterpret(row[column as int], own_type, column_type),
                        ),
                )
                &&& changed.column_types() == self.column_types().update(
                    column as int,
                    column_type,
                )
            },
    ;

    /// The rows at `positions`, in that order. Fails if there are more than a new column can
    /// have, see `MAX_NEW_ROWS`.
    fn select_rows(&self, allocator: &mut SlabAllocator, positions: &[u32]) -> (result: Result<
        Self,
        UnaryError,
    >)
        requires
            forall|i: int| 0 <= i < positions.len() ==> positions[i] < self.rows().len(),
        ensures
            result matches Ok(selected) ==> {
                &&& selected.rows() == Seq::new(
                    positions.len() as nat,
                    |i: int| self.rows()[positions[i] as int],
                )
                &&& selected.column_types() == self.column_types()
            },
    ;

    /// This batch's columns, followed by those of `other`. Row `i` of one is put
    /// next to row `i` of the other, whether or not they belong together.
    fn join_columns(&self, other: &Self) -> (joined: Self)
        requires
            self.rows().len() == other.rows().len(),
        ensures
            joined.rows() == Seq::new(
                self.rows().len(),
                |i: int| self.rows()[i] + other.rows()[i],
            ),
            joined.column_types() == self.column_types() + other.column_types(),
    ;

    /// What the function of `evaluator` returns for each row, whose columns are the arguments.
    /// Fails if the function does.
    fn call_function(&self, evaluator: &mut FunctionEvaluator) -> (results: Result<
        ArrayRef,
        UnaryError,
    >)
        requires
            self.column_types() == old(evaluator).function().argument_types(),
        ensures
            final(evaluator).function() == old(evaluator).function(),
            results matches Ok(results) ==> {
                let function = old(evaluator).function();
                &&& results.values() == self.rows().map_values(
                    |arguments: Row| function.call(arguments),
                )
                &&& results.column_type() == function.result_type()
            },
    ;

    /// What `extract` reads out of the variant in `column` of each row. Fails if a value cannot be
    /// cast to the type of the extract.
    fn read_extract(&self, column: usize, extract: &VariantExtract) -> (values: Result<
        ArrayRef,
        UnaryError,
    >)
        requires
            column < self.column_types().len(),
            self.column_types()[column as int] is Variant,
            cast_of(*extract) != Some(Type::Variant),
        ensures
            values matches Ok(values) ==> {
                let read = read_extract(Expression::Column(column as int), *extract);
                &&& values.values() == self.rows().map_values(|row: Row| evaluate(read, row))
                &&& values.column_type() == extracted_type(*extract)
            },
    ;

    /// A batch with new values.
    fn create(columns: Vec<ArrayRef>) -> (created: Self)
        requires
            columns.len() > 0,
            columns[0].values().len() <= u32::MAX,
            forall|i: int|
                0 <= i < columns.len() ==> (#[trigger] columns[i]).values().len()
                    == columns[0].values().len(),
        ensures
            created.rows() == Seq::new(
                columns[0].values().len(),
                |row: int| columns@.map_values(|column: ArrayRef| column.values()[row]),
            ),
            created.column_types() == columns@.map_values(
                |column: ArrayRef| column.column_type(),
            ),
    ;

    /// The same for an operator that creates many batches. `last_schema` is what Arrow has about the
    /// columns of the last one. If the new ones have the same types, this uses it again. If not, it
    /// is replaced.
    fn create_with_last_schema(
        columns: Vec<ArrayRef>,
        last_schema: &mut Option<SchemaRef>,
    ) -> (created: Self)
        requires
            columns.len() > 0,
            columns[0].values().len() <= u32::MAX,
            forall|i: int|
                0 <= i < columns.len() ==> (#[trigger] columns[i]).values().len()
                    == columns[0].values().len(),
        ensures
            created.rows() == Seq::new(
                columns[0].values().len(),
                |row: int| columns@.map_values(|column: ArrayRef| column.values()[row]),
            ),
            created.column_types() == columns@.map_values(
                |column: ArrayRef| column.column_type(),
            ),
    ;

    /// The rows of all `batches`, one batch after the other.
    fn concat(batches: Vec<Self>) -> (all: Self)
        requires
            batches.len() > 0,
            batches@.map_values(|batch: Self| batch.rows()).flatten_alt().len() <= u32::MAX,
            forall|i: int|
                0 <= i < batches.len() ==> (#[trigger] batches[i]).column_types()
                    == batches[0].column_types(),
        ensures
            all.rows() == batches@.map_values(|batch: Self| batch.rows()).flatten_alt(),
            all.column_types() == batches[0].column_types(),
    ;
}

impl Batch for RecordBatch {
    uninterp spec fn rows(&self) -> Seq<Row>;

    uninterp spec fn column_types(&self) -> Seq<Type>;

    #[verifier::external_body]
    proof fn values_have_their_types(&self) {
    }

    #[verifier::external_body]
    fn count_rows(&self) -> u32 {
        u32::try_from(self.num_rows()).expect("a batch has less than 2^32 rows")
    }

    fn read_column<'a, T: ColumnValue<'a>>(&self, column: usize) -> Column<'a, T> {
        Column::new(self.column(column))
    }

    #[verifier::external_body]
    fn cast_column(&self, column: usize, column_type: Type) -> Result<Self, UnaryError> {
        arrow_batch::cast_column(self, column, &column_type)
    }

    #[verifier::external_body]
    fn reinterpret_column(&self, column: usize, column_type: Type) -> Result<Self, UnaryError> {
        arrow_batch::reinterpret_column(self, column, &column_type)
    }

    #[verifier::external_body]
    fn select_rows(&self, allocator: &mut SlabAllocator, positions: &[u32]) -> Result<
        Self,
        UnaryError,
    > {
        arrow_batch::select_rows(self, allocator, positions)
    }

    #[verifier::external_body]
    fn join_columns(&self, other: &Self) -> Self {
        arrow_batch::join_columns(self, other)
    }

    #[verifier::external_body]
    fn call_function(&self, evaluator: &mut FunctionEvaluator) -> Result<ArrayRef, UnaryError> {
        arrow_batch::call_function(self, evaluator)
    }

    #[verifier::external_body]
    fn read_extract(&self, column: usize, extract: &VariantExtract) -> Result<
        ArrayRef,
        UnaryError,
    > {
        arrow_batch::read_extract(self, column, extract)
    }

    #[verifier::external_body]
    fn create(columns: Vec<ArrayRef>) -> Self {
        arrow_batch::create(columns)
    }

    #[verifier::external_body]
    fn create_with_last_schema(
        columns: Vec<ArrayRef>,
        last_schema: &mut Option<SchemaRef>,
    ) -> Self {
        arrow_batch::create_with_last_schema(columns, last_schema)
    }

    #[verifier::external_body]
    fn concat(batches: Vec<Self>) -> Self {
        arrow_batch::concat(batches)
    }
}

/// Whether `row` has all `columns`. It can also be the list of the types of all columns.
pub open spec fn has_columns<T>(row: Seq<T>, columns: Seq<usize>) -> bool {
    forall|i: int| 0 <= i < columns.len() ==> #[trigger] columns[i] < row.len()
}

/// What `row` has in `columns`, in that order.
pub open spec fn pick_columns<T>(row: Seq<T>, columns: Seq<usize>) -> Seq<T> {
    columns.map_values(|column: usize| row[column as int])
}

} // verus!
