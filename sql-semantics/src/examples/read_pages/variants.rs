//! Decodes a column of variants, or of what is at a path of them.
//!
//! The file can have a part of each variant in columns of its own, and the rest in the binary
//! encoding. This reads the columns that the path leads to, and finds the rest of the path in the
//! bytes of each variant. Pivot casts the values that are not simple to cast.

use super::columns::{ColumnToRead, RowsToRead};
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_one, rows_of_two_lists};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::column::Column;
use crate::pipeline::column_type::HasColumnType;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::column_value::{Bytes, ColumnValue};
#[cfg(verus_only)]
use crate::pipeline::extract::{cast_of, path_of, read_extract};
use crate::pipeline::extract::{convert_to_variants, create_variants};
use crate::pipeline::nested_column::NullRows;
use crate::pipeline::new_column::ColumnBuilder;
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{RingVec, SlabAllocator};
use crate::scan::decoding::variants::{ReadVariant, find_part, read_variant};
#[cfg(verus_only)]
use crate::scan::stored_pages::stored_at;
#[cfg(verus_only)]
use crate::scan::stored_variants::{
    cast_to, find_stored_field, names_in_path, names_of, part_in_node, variant_in_row,
    variant_of_value,
};
#[cfg(verus_only)]
use crate::scan::variant_encoding::variant_of;
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use crate::sql::variant::{VariantValue, cast_part, value_of_part};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{UnaryError, VariantExtract};
use parquet_engine::{StoredColumn, StoredVariant, TypedValue, VariantNode};
use planner::types::{Type, physical_arrow_type};
use vstd::prelude::*;

verus! {

/// Which values to read out of the columns of a variant.
pub struct VariantToRead<'a> {
    pub stored: StoredVariant<'a>,
    /// The type of the values: that of a variant, or what they are cast to.
    pub column_type: &'a Type,
    pub rows: RowsToRead<'a>,
}

/// Where the value of a row is.
#[derive(Clone, Copy)]
enum FoundPart<'a> {
    /// There is none.
    Nothing,
    /// In the column that has the values without the binary encoding.
    Typed,
    /// In these bytes of a variant with this metadata.
    Encoded(&'a [u8], &'a [u8]),
}

/// The values that a file has without the binary encoding, and their type.
struct TypedColumn<'a> {
    values: ArrayRef,
    null_rows: NullRows,
    scalar_type: &'a Type,
}

impl TypedColumn<'_> {
    spec fn is_valid(&self) -> bool {
        &&& self.values.column_type() == *self.scalar_type
        &&& self.null_rows@ == self.values.values().map_values(|value: Value| value is Null)
    }

    spec fn variant(&self, i: int) -> VariantValue {
        variant_of_value(self.values.values()[i], *self.scalar_type)
    }
}

impl<'a> VariantToRead<'a> {
    /// The value of the row at `i` of those to read, if the definitions say what it is.
    pub open spec fn value(&self, i: int) -> Option<Value> {
        variant_in_row(self.stored, cast_to(*self.column_type), self.rows.position(i))
    }

    /// The value of a column for `part`.
    spec fn value_of(&self, part: VariantValue) -> Value {
        value_of_part(Some(part), cast_to(*self.column_type))
    }

    spec fn is_found(&self, typed: Option<TypedColumn<'_>>, i: int, found: FoundPart<'_>) -> bool {
        match found {
            FoundPart::Nothing => self.value(i) == Some(Value::Null),
            FoundPart::Typed => typed matches Some(typed) && !(typed.values.values()[i] is Null)
                && self.value(i) == Some(self.value_of(typed.variant(i))),
            FoundPart::Encoded(metadata, part) => self.value(i) == Some(
                self.value_of(variant_of(metadata@, part@)),
            ),
        }
    }

    /// Decodes the values. Fails if one is an object some of whose fields are stored apart: nothing
    /// here puts those together.
    pub fn read(&self, allocator: &mut SlabAllocator) -> (result: Result<ArrayRef, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
        ensures
            result matches Ok(values) ==> {
                &&& values.values().len() == self.rows.len()
                &&& values.column_type() == *self.column_type
                &&& forall|i: int|
                    0 <= i < self.rows.len() ==> #[trigger] self.value(i) == Some(values.values()[i])
            },
    {
        let (node, start) = find_node(&self.stored.node, self.stored.path);
        let metadata = self.read_bytes(allocator, &self.stored.metadata)?;
        let encoded = self.read_bytes(allocator, &node.value)?;
        let typed = self.read_typed_values(allocator, node, start)?;
        let metadata = open_bytes(&metadata);
        let encoded = open_bytes(&encoded);
        let parts = self.find_parts(allocator, node, start, &metadata, &encoded, &typed)?;
        let values = self.cast_encoded(allocator, &parts, &typed)?;
        match &typed {
            Some(typed) => self.join_with_typed(allocator, &parts, typed, values),
            None => {
                proof {
                    assert forall|i: int| 0 <= i < self.rows.len() implies #[trigger] self.value(i)
                        == Some(values.values()[i]) by {
                        assert(self.is_found(typed, i, parts@[i]));
                    }
                }
                Ok(values)
            },
        }
    }

    /// Reads the values that `node` has without the binary encoding, if it is at the end of the path.
    fn read_typed_values<'b>(
        &self,
        allocator: &mut SlabAllocator,
        node: &'b VariantNode<'_>,
        start: usize,
    ) -> (result: Result<Option<TypedColumn<'b>>, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            start <= self.stored.path@.len(),
        ensures
            result matches Ok(typed) ==> self.has_typed(typed, *node, start as int),
    {
        if start < self.stored.path.len() {
            return Ok(None);
        }
        match &node.typed_value {
            Some(TypedValue::Scalar(stored, scalar_type)) => {
                let column = ColumnToRead {
                    stored: *stored,
                    column_type: scalar_type,
                    rows: self.rows,
                };
                let values = column.read(allocator)?;
                Ok(Some(TypedColumn { null_rows: NullRows::new(&values), values, scalar_type }))
            },
            Some(TypedValue::Object(_)) => Err(
                create_error("an object has fields that are stored apart"),
            ),
            None => Ok(None),
        }
    }

    /// Reads a column with binary data, if there is one.
    fn read_bytes(&self, allocator: &mut SlabAllocator, stored: &Option<StoredColumn<'a>>) -> (result:
        Result<Option<ArrayRef>, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
        ensures
            result matches Ok(values) ==> self.are_bytes_of(values, *stored),
    {
        match stored {
            Some(stored) => {
                let column = ColumnToRead {
                    stored: *stored,
                    column_type: &Type::Binary,
                    rows: self.rows,
                };
                Ok(Some(column.read(allocator)?))
            },
            None => Ok(None),
        }
    }

    spec fn are_bytes_of(&self, values: Option<ArrayRef>, stored: Option<StoredColumn<'_>>) -> bool {
        match (values, stored) {
            (Some(values), Some(stored)) => {
                &&& values.column_type() is Binary
                &&& values.values().len() == self.rows.len()
                &&& forall|i: int|
                    0 <= i < self.rows.len() ==> stored_at(
                        stored,
                        Type::Binary,
                        #[trigger] self.rows.position(i),
                    ) == Some(values.values()[i])
            },
            (None, None) => true,
            _ => false,
        }
    }

    /// Whether `bytes` are what `stored` has in the rows to read.
    spec fn has_bytes_of<'b>(
        &self,
        bytes: Option<Column<'b, Bytes<'b>>>,
        stored: Option<StoredColumn<'_>>,
    ) -> bool {
        match (bytes, stored) {
            (Some(bytes), Some(stored)) => {
                &&& bytes@.len() == self.rows.len()
                &&& forall|i: int|
                    0 <= i < self.rows.len() ==> stored_at(
                        stored,
                        Type::Binary,
                        #[trigger] self.rows.position(i),
                    ) == Some(value_or_null(bytes@[i]))
            },
            (None, None) => true,
            _ => false,
        }
    }

    /// Finds the part of each row that is at the path, of which the names before `start` lead to
    /// `node`.
    fn find_parts<'b>(
        &self,
        allocator: &mut SlabAllocator,
        node: &VariantNode<'_>,
        start: usize,
        metadata: &'b Option<Column<'b, Bytes<'b>>>,
        encoded: &'b Option<Column<'b, Bytes<'b>>>,
        typed: &Option<TypedColumn<'_>>,
    ) -> (result: Result<RingVec<FoundPart<'b>>, UnaryError>)
        requires
            self.rows.len() <= MAX_NEW_ROWS,
            leads_to(self.stored.node, self.stored.path@, *node, start as int),
            self.has_bytes_of(*metadata, self.stored.metadata),
            self.has_bytes_of(*encoded, node.value),
            self.has_typed(*typed, *node, start as int),
        ensures
            result matches Ok(parts) ==> self.are_found(*typed, parts@),
    {
        let row_count = self.rows.count();
        let mut parts = RingVec::new();
        for i in 0..row_count
            invariant
                row_count == self.rows.len() <= MAX_NEW_ROWS,
                leads_to(self.stored.node, self.stored.path@, *node, start as int),
                self.has_bytes_of(*metadata, self.stored.metadata),
                self.has_bytes_of(*encoded, node.value),
                self.has_typed(*typed, *node, start as int),
                parts@.len() == i,
                forall|i: int|
                    0 <= i < parts@.len() ==> self.is_found(*typed, i, #[trigger] parts@[i]),
        {
            let found = self.find_part_of_row(node, start, metadata, encoded, typed, i)?;
            parts.push(allocator, found);
        }
        Ok(parts)
    }

    spec fn are_found(&self, typed: Option<TypedColumn<'_>>, parts: Seq<FoundPart<'_>>) -> bool {
        &&& parts.len() == self.rows.len()
        &&& forall|i: int| 0 <= i < parts.len() ==> self.is_found(typed, i, #[trigger] parts[i])
    }

    /// Whether `typed` has the values of `node` without the binary encoding, if they are at the end
    /// of the path.
    spec fn has_typed(
        &self,
        typed: Option<TypedColumn<'_>>,
        node: VariantNode<'_>,
        start: int,
    ) -> bool {
        if start < self.stored.path@.len() {
            typed is None
        } else {
            match (typed, node.typed_value) {
                (Some(typed), Some(TypedValue::Scalar(stored, scalar_type))) => {
                    &&& typed.is_valid()
                    &&& *typed.scalar_type == scalar_type
                    &&& typed.values.values().len() == self.rows.len()
                    &&& forall|i: int|
                        0 <= i < self.rows.len() ==> stored_at(
                            stored,
                            scalar_type,
                            #[trigger] self.rows.position(i),
                        ) == Some(typed.values.values()[i])
                },
                (None, None) => true,
                _ => false,
            }
        }
    }

    fn find_part_of_row<'b>(
        &self,
        node: &VariantNode<'_>,
        start: usize,
        metadata: &'b Option<Column<'b, Bytes<'b>>>,
        encoded: &'b Option<Column<'b, Bytes<'b>>>,
        typed: &Option<TypedColumn<'_>>,
        i: usize,
    ) -> (result: Result<FoundPart<'b>, UnaryError>)
        requires
            i < self.rows.len() <= MAX_NEW_ROWS,
            leads_to(self.stored.node, self.stored.path@, *node, start as int),
            self.has_bytes_of(*metadata, self.stored.metadata),
            self.has_bytes_of(*encoded, node.value),
            self.has_typed(*typed, *node, start as int),
        ensures
            result matches Ok(found) ==> self.is_found(*typed, i as int, found),
    {
        let ghost position = self.rows.position(i as int);
        let names: Option<&'b [u8]> = match metadata {
            Some(metadata) => match metadata.read(i as u32) {
                Some(names) => Some(names.0),
                None => return Ok(FoundPart::Nothing),
            },
            None => None,
        };
        let ghost all_names = match names {
            Some(names) => names@,
            None => Seq::empty(),
        };
        let ghost path = names_in_path(self.stored.path@);
        proof {
            assert(part_in_node(self.stored.node, all_names, position, path) == part_in_node(
                *node,
                all_names,
                position,
                path.skip(start as int),
            ));
            if start < self.stored.path@.len() {
                assert(path.skip(start as int)[0] == path[start as int]);
            }
        }
        if let Some(typed) = typed {
            if !typed.null_rows.contains(i as u32) {
                return Ok(FoundPart::Typed);
            }
        }
        let value = match encoded {
            Some(encoded) => encoded.read(i as u32),
            None => None,
        };
        match (names, value) {
            (Some(names), Some(value)) => match find_part(
                names,
                value.0,
                self.stored.path,
                start,
            )? {
                Some(part) => Ok(FoundPart::Encoded(names, part)),
                None => Ok(FoundPart::Nothing),
            },
            (None, Some(_)) => Err(create_error("a variant has no metadata")),
            (_, None) => if names.is_some() && self.stored.path.is_empty() {
                Err(create_error("a variant has no value"))
            } else {
                Ok(FoundPart::Nothing)
            },
        }
    }

    /// The values of the rows whose parts are in the binary encoding. The others are NULL.
    fn cast_encoded(
        &self,
        allocator: &mut SlabAllocator,
        parts: &RingVec<FoundPart<'_>>,
        typed: &Option<TypedColumn<'_>>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.are_found(*typed, parts@),
        ensures
            result matches Ok(values) ==> self.are_encoded_values(values, parts@),
    {
        let simple = match self.column_type {
            Type::Utf8 => self.cast_simple_parts::<&[u8]>(allocator, parts)?,
            Type::Int64 => self.cast_simple_parts::<i64>(allocator, parts)?,
            Type::Float64 => self.cast_simple_parts::<f64>(allocator, parts)?,
            Type::Boolean => self.cast_simple_parts::<bool>(allocator, parts)?,
            _ => None,
        };
        if let Some(values) = simple {
            return Ok(values);
        }
        let row_count = parts.len();
        let mut all_names = ColumnBuilder::<Bytes>::new(allocator, row_count);
        let mut values = ColumnBuilder::<Bytes>::new(allocator, row_count);
        for i in 0..row_count
            invariant
                row_count == parts@.len(),
                all_names.capacity() == row_count,
                values.capacity() == row_count,
                all_names.column_type() is Binary,
                values.column_type() is Binary,
                all_names@.len() == i,
                values@.len() == i,
                forall|j: int|
                    0 <= j < i ==> match #[trigger] parts@[j] {
                        FoundPart::Encoded(names, part) => {
                            &&& all_names@[j] == Value::Binary(names@)
                            &&& values@[j] == Value::Binary(part@)
                        },
                        _ => all_names@[j] == Value::Null && values@[j] == Value::Null,
                    },
        {
            let (names, part) = match parts.get(i) {
                FoundPart::Encoded(names, part) => (Some(Bytes(names)), Some(Bytes(part))),
                _ => (None, None),
            };
            all_names.push(allocator, names)?;
            values.push(allocator, part)?;
        }
        let variants = create_variants(all_names.finish(), values.finish());
        cast_variants(variants, self.column_type)
    }

    /// Whether `values` has the value of each part in the binary encoding, and is NULL for the
    /// others.
    spec fn are_encoded_values(&self, values: ArrayRef, parts: Seq<FoundPart<'_>>) -> bool {
        &&& values.column_type() == *self.column_type
        &&& values.values().len() == parts.len()
        &&& forall|i: int|
            0 <= i < parts.len() ==> values.values()[i] == match #[trigger] parts[i] {
                FoundPart::Encoded(metadata, part) => self.value_of(variant_of(metadata@, part@)),
                _ => Value::Null,
            }
    }

    /// The same without the help of pivot. `None` if one of the parts is not simple to cast.
    fn cast_simple_parts<'b, T: SimplePart<'b> + 'b>(
        &self,
        allocator: &mut SlabAllocator,
        parts: &RingVec<FoundPart<'b>>,
    ) -> (result: Result<Option<ArrayRef>, UnaryError>)
        requires
            parts@.len() <= MAX_NEW_ROWS,
            *self.column_type == T::column_type(),
            !(self.column_type is Variant),
        ensures
            result matches Ok(Some(values)) ==> self.are_encoded_values(values, parts@),
    {
        let row_count = parts.len();
        let mut values = ColumnBuilder::<'b, T>::new(allocator, row_count);
        for i in 0..row_count
            invariant
                row_count == parts@.len(),
                *self.column_type == T::column_type(),
                !(self.column_type is Variant),
                values.capacity() == row_count,
                values.column_type() == T::column_type(),
                values@.len() == i,
                forall|j: int|
                    0 <= j < i ==> values@[j] == match #[trigger] parts@[j] {
                        FoundPart::Encoded(metadata, part) => self.value_of(
                            variant_of(metadata@, part@),
                        ),
                        _ => Value::Null,
                    },
        {
            let value = match parts.get(i) {
                FoundPart::Encoded(names, part) => {
                    let Some(part) = read_variant(part) else {
                        return Err(create_error("a variant cannot be read"));
                    };
                    let Some(value) = T::cast(part) else {
                        return Ok(None);
                    };
                    value
                },
                _ => None,
            };
            values.push(allocator, value)?;
        }
        Ok(Some(values.finish()))
    }

    /// The values of all rows: those of `typed`, and `encoded` for the other rows.
    fn join_with_typed(
        &self,
        allocator: &mut SlabAllocator,
        parts: &RingVec<FoundPart<'_>>,
        typed: &TypedColumn<'_>,
        encoded: ArrayRef,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.are_found(Some(*typed), parts@),
            self.are_encoded_values(encoded, parts@),
            typed.values.values().len() == self.rows.len(),
            typed.is_valid(),
        ensures
            result matches Ok(values) ==> {
                &&& values.values().len() == self.rows.len()
                &&& values.column_type() == *self.column_type
                &&& forall|i: int|
                    0 <= i < self.rows.len() ==> #[trigger] self.value(i) == Some(values.values()[i])
            },
    {
        let row_count = parts.len();
        let typed_values = cast_variants(convert_to_variants(&typed.values)?, self.column_type)?;
        let batches = vec![
            RecordBatch::create(vec![typed_values]),
            RecordBatch::create(vec![encoded]),
        ];
        proof {
            let (first, second) = (batches[0], batches[1]);
            assert(batches@ =~= seq![first] + seq![second]);
            assert(first.column_types() =~= seq![*self.column_type]);
            assert(second.column_types() =~= seq![*self.column_type]);
            rows_of_two_lists(seq![first], seq![second]);
            rows_of_one(first);
            rows_of_one(second);
        }
        let both = RecordBatch::concat(batches);
        let mut positions = Vec::new();
        for i in 0..row_count
            invariant
                row_count == parts@.len() <= MAX_NEW_ROWS,
                positions.len() == i,
                forall|j: int|
                    0 <= j < i ==> #[trigger] positions[j] == if parts@[j] is Typed {
                        j
                    } else {
                        row_count + j
                    },
        {
            let position = match parts.get(i) {
                FoundPart::Typed => i,
                _ => row_count + i,
            };
            positions.push(position as u32);
        }
        let values = both.select_rows(allocator, &positions)?.column(0).clone();
        proof {
            assert forall|i: int| 0 <= i < self.rows.len() implies #[trigger] self.value(i) == Some(
                values.values()[i],
            ) by {
                assert(self.is_found(Some(*typed), i, parts@[i]));
                assert(values.values()[i] == both.rows()[positions[i] as int][0]);
            }
        }
        Ok(values)
    }
}

/// Whether the first `used` names of `path` lead from `root` to `node`, and the next one does not
/// name a field that is stored apart.
spec fn leads_to(root: VariantNode<'_>, path: Seq<String>, node: VariantNode<'_>, used: int) -> bool {
    let names = names_in_path(path);
    &&& 0 <= used <= path.len()
    &&& used < path.len() ==> find_stored_field(node, names[used]) is None
    &&& forall|metadata: Seq<u8>, position: int| #[trigger]
        part_in_node(root, metadata, position, names) == part_in_node(
            node,
            metadata,
            position,
            names.skip(used),
        )
}

/// Follows `path` through the fields that are stored apart, and says how many names that took.
fn find_node<'b, 'a>(root: &'b VariantNode<'a>, path: &[String]) -> (result: (
    &'b VariantNode<'a>,
    usize,
))
    ensures
        leads_to(*root, path@, *result.0, result.1 as int),
{
    let ghost names = names_in_path(path@);
    let mut node = root;
    let mut used = 0;
    proof {
        assert(names.skip(0) =~= names);
    }
    while used < path.len()
        invariant
            used <= path.len(),
            names == names_in_path(path@),
            forall|metadata: Seq<u8>, position: int| #[trigger]
                part_in_node(*root, metadata, position, names) == part_in_node(
                    *node,
                    metadata,
                    position,
                    names.skip(used as int),
                ),
        ensures
            used <= path.len(),
            used < path.len() ==> find_stored_field(*node, names[used as int]) is None,
        decreases path.len() - used,
    {
        let Some(field) = find_field(node, &path[used]) else {
            break ;
        };
        proof {
            assert(names.skip(used as int)[0] == names[used as int]);
            assert(names.skip(used as int).skip(1) =~= names.skip(used + 1));
        }
        node = field;
        used += 1;
    }
    (node, used)
}

/// The columns of the field `name`, if it is stored apart.
fn find_field<'b, 'a>(node: &'b VariantNode<'a>, name: &String) -> (field: Option<
    &'b VariantNode<'a>,
>)
    ensures
        match field {
            Some(field) => find_stored_field(*node, name@) == Some(*field),
            None => find_stored_field(*node, name@) is None,
        },
{
    let Some(TypedValue::Object(object)) = &node.typed_value else {
        return None;
    };
    let ghost names = names_of(object.fields@);
    for i in 0..object.fields.len()
        invariant
            node.typed_value == Some(TypedValue::Object(*object)),
            names == names_of(object.fields@),
            forall|j: int| 0 <= j < i ==> #[trigger] names[j] != name@,
    {
        let field = &object.fields[i];
        proof {
            assert(names[i as int] == field.name@);
            names.index_of_first_ensures(name@);
        }
        if field.name == name.as_str() {
            return Some(&field.node);
        }
    }
    proof {
        names.index_of_first_ensures(name@);
    }
    None
}

fn open_bytes<'b>(values: &'b Option<ArrayRef>) -> (bytes: Option<Column<'b, Bytes<'b>>>)
    requires
        values matches Some(values) ==> values.column_type() is Binary,
    ensures
        match (*values, bytes) {
            (Some(values), Some(bytes)) => {
                &&& bytes@.len() == values.values().len()
                &&& forall|i: int|
                    0 <= i < bytes@.len() ==> #[trigger] values.values()[i] == value_or_null(
                        bytes@[i],
                    )
            },
            (None, None) => true,
            _ => false,
        },
{
    Some(Column::new(values.as_ref()?))
}

/// Casts variants to `column_type`, unless that is the type of variants.
fn cast_variants(variants: ArrayRef, column_type: &Type) -> (result: Result<ArrayRef, UnaryError>)
    requires
        variants.column_type() is Variant,
        variants.values().len() > 0,
        variants.values().len() <= u32::MAX,
        forall|i: int|
            0 <= i < variants.values().len() ==> (#[trigger] variants.values()[i] is Null
                || variants.values()[i] is Variant),
    ensures
        result matches Ok(values) ==> {
            &&& values.column_type() == *column_type
            &&& values.values().len() == variants.values().len()
            &&& forall|i: int|
                0 <= i < values.values().len() ==> #[trigger] values.values()[i]
                    == match variants.values()[i] {
                    Value::Variant(variant) => value_of_part(Some(variant), cast_to(*column_type)),
                    _ => Value::Null,
                }
        },
{
    if let Type::Variant = column_type {
        return Ok(variants);
    }
    let extract = VariantExtract {
        path: Vec::new(),
        as_type: Some(physical_arrow_type(column_type)),
    };
    let batch = RecordBatch::create(vec![variants]);
    let values = batch.read_extract(0, &extract)?;
    proof {
        let read = read_extract(Expression::Column(0), extract);
        assert(path_of(extract) =~= Seq::empty());
        assert forall|i: int| 0 <= i < values.values().len() implies #[trigger] values.values()[i]
            == match variants.values()[i] {
            Value::Variant(variant) => value_of_part(Some(variant), cast_to(*column_type)),
            _ => Value::Null,
        } by {
            reveal_with_fuel(evaluate, 2);
            assert(batch.rows()[i][0] == variants.values()[i]);
            assert(values.values()[i] == evaluate(read, batch.rows()[i]));
        }
    }
    Ok(values)
}

/// A type that a part of a variant can be cast to without the help of pivot.
trait SimplePart<'a>: ColumnValue<'a> + HasColumnType {
    /// Casts `part`. `None` if pivot has to do it.
    fn cast(part: ReadVariant<'a>) -> (value: Option<Option<Self>>)
        ensures
            value matches Some(value) ==> {
                &&& !(part is Object) && !(part is List)
                &&& cast_part(part.scalar(), Self::column_type()) == value_or_null(value)
            },
    ;
}

impl<'a> SimplePart<'a> for &'a [u8] {
    fn cast(part: ReadVariant<'a>) -> Option<Option<Self>> {
        match part {
            ReadVariant::Text(text) if text.len() <= u32::MAX as usize => Some(Some(text)),
            _ => None,
        }
    }
}

impl<'a> SimplePart<'a> for i64 {
    fn cast(part: ReadVariant<'a>) -> Option<Option<Self>> {
        match part {
            ReadVariant::Null => Some(None),
            ReadVariant::Integer(number, _) => Some(Some(number)),
            _ => None,
        }
    }
}

impl<'a> SimplePart<'a> for f64 {
    fn cast(part: ReadVariant<'a>) -> Option<Option<Self>> {
        match part {
            ReadVariant::Null => Some(None),
            ReadVariant::Double(value) => Some(Some(value)),
            _ => None,
        }
    }
}

impl<'a> SimplePart<'a> for bool {
    fn cast(part: ReadVariant<'a>) -> Option<Option<Self>> {
        match part {
            ReadVariant::Null => Some(None),
            ReadVariant::Boolean(value) => Some(Some(value)),
            _ => None,
        }
    }
}

} // verus!
