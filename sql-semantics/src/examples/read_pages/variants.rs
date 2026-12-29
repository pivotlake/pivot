//! Decodes a column of variants, or of what is at a path of them.
//!
//! The file can have a part of each variant in columns of its own, and the rest in the binary
//! encoding. This reads the columns that the path leads to, and finds the rest of the path in the
//! bytes of each variant. Pivot casts the values that are not simple to cast.

use super::column_readers::{DecoderMemory, KeptColumn};
use super::columns::RowsToRead;
#[cfg(verus_only)]
use super::columns::has_stored_values;
use super::variant_nodes::{KeptNode, read_bytes, read_node};
#[cfg(verus_only)]
use super::variant_nodes::{are_valid_nodes, has_names, is_variant_of};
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
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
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
use dispatch::arrays::SlabColumn;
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

/// What is kept of the columns that the last values of a variant came from.
pub struct KeptVariant {
    metadata: KeptColumn,
    encoded: KeptColumn,
    typed: KeptColumn,
    /// For the columns that become a part of a column of variants.
    nodes: Vec<KeptNode>,
}

impl KeptVariant {
    pub closed spec fn is_valid(&self) -> bool {
        &&& self.metadata.is_valid()
        &&& self.encoded.is_valid()
        &&& self.typed.is_valid()
        &&& are_valid_nodes(self.nodes@)
    }

    pub fn create() -> (kept: Self)
        ensures
            kept.is_valid(),
    {
        KeptVariant {
            metadata: KeptColumn::create(),
            encoded: KeptColumn::create(),
            typed: KeptColumn::create(),
            nodes: Vec::new(),
        }
    }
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

/// The columns that have what is at the path of a variant.
struct ColumnsAtPath<'a> {
    /// What the first `start` names of the path lead to.
    node: &'a VariantNode<'a>,
    start: usize,
    metadata: Option<Column<'a, Bytes<'a>>>,
    encoded: Option<Column<'a, Bytes<'a>>>,
    typed: Option<TypedColumn<'a>>,
}

/// The values that were in the binary encoding, and which rows have one.
struct FoundValues {
    /// NULL for a row whose value was not in the binary encoding.
    encoded: ArrayRef,
    /// Where the value of each row is in a column that has the values of `ColumnsAtPath::typed`,
    /// and `encoded` after those.
    positions: SlabColumn<u32>,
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

    /// Decodes the values.
    pub fn read(&self, memory: &mut DecoderMemory, kept: &mut KeptVariant) -> (result: Result<
        ArrayRef,
        UnaryError,
    >)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.rows.are_in_order(),
            old(kept).is_valid(),
        ensures
            result matches Ok(values) ==> {
                &&& final(kept).is_valid()
                &&& values.values().len() == self.rows.len()
                &&& values.column_type() == *self.column_type
                &&& forall|i: int|
                    0 <= i < self.rows.len() ==> #[trigger] self.value(i) == Some(values.values()[i])
            },
    {
        let (node, start) = find_node(&self.stored.node, self.stored.path);
        if let Some(metadata) = self.stored.metadata {
            let is_variant = match (self.column_type, &node.typed_value) {
                (_, Some(TypedValue::Object(_))) => true,
                (Type::Variant, Some(_)) => true,
                (Type::Variant, None) => node.value.is_some(),
                _ => false,
            };
            if start == self.stored.path.len() && is_variant {
                return self.read_variants_of(memory, kept, metadata, node);
            }
        }
        let metadata = self.read_bytes(memory, &mut kept.metadata, &self.stored.metadata)?;
        let encoded = self.read_bytes(memory, &mut kept.encoded, &node.value)?;
        let typed = self.read_typed_values(memory, &mut kept.typed, node, start)?;
        let columns = ColumnsAtPath {
            node,
            start,
            metadata: open_bytes(&metadata),
            encoded: open_bytes(&encoded),
            typed,
        };
        let found = self.find_values(&mut memory.batches, &columns)?;
        match &columns.typed {
            Some(typed) => self.join_with_typed(&mut memory.batches, typed, found),
            None => {
                proof {
                    assert forall|i: int| 0 <= i < self.rows.len() implies #[trigger] self.value(i)
                        == Some(found.encoded.values()[i]) by {
                        assert(self.is_at(
                            None,
                            found.encoded.values(),
                            found.positions.values()[i],
                            i,
                        ));
                    }
                }
                Ok(found.encoded)
            },
        }
    }

    /// Makes variants of the columns of `node`, which is at the end of the path, and casts them.
    fn read_variants_of(
        &self,
        memory: &mut DecoderMemory,
        kept: &mut KeptVariant,
        metadata: StoredColumn<'a>,
        node: &VariantNode<'a>,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.rows.are_in_order(),
            old(kept).is_valid(),
            self.stored.metadata == Some(metadata),
            leads_to(self.stored.node, self.stored.path@, *node, self.stored.path@.len() as int),
        ensures
            result matches Ok(values) ==> {
                &&& final(kept).is_valid()
                &&& values.values().len() == self.rows.len()
                &&& values.column_type() == *self.column_type
                &&& forall|i: int|
                    0 <= i < self.rows.len() ==> #[trigger] self.value(i) == Some(values.values()[i])
            },
    {
        hide(leads_to);
        hide(stored_at);
        hide(variant_in_row);
        let names = read_names(memory, &mut kept.metadata, metadata, self.rows)?;
        let (variants, _) = read_node(memory, &mut kept.nodes, 0, &names, node, self.rows)?;
        let ghost found = variants.values();
        let variants = if self.stored.path.is_empty() {
            complete_documents(&mut memory.batches, &names, variants, self.rows.count())?
        } else {
            variants
        };
        let ghost completed = variants.values();
        let values = cast_variants(variants, self.column_type)?;
        proof {
            assert forall|i: int| 0 <= i < self.rows.len() implies #[trigger] self.value(i) == Some(
                values.values()[i],
            ) by {
                assert(is_variant_of(
                    found[i],
                    *node,
                    names.values()[i],
                    self.rows.position(i),
                ));
                self.node_has_the_value(*node, names.values()[i], found[i], completed[i], i);
            }
        }
        Ok(values)
    }

    /// The value of a row that is `found` in the columns of `node`.
    proof fn node_has_the_value(
        &self,
        node: VariantNode<'_>,
        names: Value,
        found: Value,
        variant: Value,
        i: int,
    )
        requires
            leads_to(self.stored.node, self.stored.path@, node, self.stored.path@.len() as int),
            names is Null || names is Binary,
            self.stored.metadata matches Some(metadata) && stored_at(
                metadata,
                Type::Binary,
                self.rows.position(i),
            ) == Some(names),
            is_variant_of(found, node, names, self.rows.position(i)),
            variant == if self.stored.path@.len() == 0 {
                complete_document(names, found)
            } else {
                found
            },
        ensures
            self.value(i) == Some(
                match variant {
                    Value::Variant(variant) => value_of_part(
                        Some(variant),
                        cast_to(*self.column_type),
                    ),
                    _ => Value::Null,
                },
            ),
    {
        hide(stored_at);
        if let Value::Binary(metadata) = names {
            let path = names_in_path(self.stored.path@);
            let position = self.rows.position(i);
            assert(part_in_node(self.stored.node, metadata, position, path) == part_in_node(
                node,
                metadata,
                position,
                path.skip(path.len() as int),
            ));
        }
    }

    /// Reads the values that `node` has without the binary encoding, if it is at the end of the path.
    fn read_typed_values<'b>(
        &self,
        memory: &mut DecoderMemory,
        kept: &mut KeptColumn,
        node: &'b VariantNode<'_>,
        start: usize,
    ) -> (result: Result<Option<TypedColumn<'b>>, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.rows.are_in_order(),
            start <= self.stored.path@.len(),
            old(kept).is_valid(),
        ensures
            result matches Ok(typed) ==> {
                &&& final(kept).is_valid()
                &&& self.has_typed(typed, *node, start as int)
            },
    {
        if start < self.stored.path.len() {
            return Ok(None);
        }
        match &node.typed_value {
            Some(TypedValue::Scalar(stored, scalar_type)) => {
                let values = kept.read(memory, *stored, scalar_type, self.rows)?;
                Ok(Some(TypedColumn { null_rows: NullRows::new(&values), values, scalar_type }))
            },
            Some(TypedValue::Object(_)) => Err(create_error("an object has no metadata")),
            None => Ok(None),
        }
    }

    /// Reads a column with binary data, if there is one.
    fn read_bytes(
        &self,
        memory: &mut DecoderMemory,
        kept: &mut KeptColumn,
        stored: &Option<StoredColumn<'a>>,
    ) -> (result: Result<Option<ArrayRef>, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.rows.are_in_order(),
            old(kept).is_valid(),
        ensures
            result matches Ok(values) ==> {
                &&& final(kept).is_valid()
                &&& self.are_bytes_of(values, *stored)
            },
    {
        match stored {
            Some(stored) => Ok(Some(kept.read(memory, *stored, &Type::Binary, self.rows)?)),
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

    spec fn has_columns(&self, columns: ColumnsAtPath<'_>) -> bool {
        &&& leads_to(self.stored.node, self.stored.path@, *columns.node, columns.start as int)
        &&& self.has_bytes_of(columns.metadata, self.stored.metadata)
        &&& self.has_bytes_of(columns.encoded, columns.node.value)
        &&& self.has_typed(columns.typed, *columns.node, columns.start as int)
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

    /// Finds the part of a row that is at the path.
    fn find_part_of_row<'b>(&self, columns: &'b ColumnsAtPath<'b>, i: usize) -> (result: Result<
        FoundPart<'b>,
        UnaryError,
    >)
        requires
            i < self.rows.len() <= MAX_NEW_ROWS,
            self.has_columns(*columns),
        ensures
            result matches Ok(found) ==> self.is_found(columns.typed, i as int, found),
    {
        let ColumnsAtPath { node, start, metadata, encoded, typed } = columns;
        let start = *start;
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
                **node,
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

    /// Whether the value of the row at `i` is at `position`, see `FoundValues`.
    spec fn is_at(
        &self,
        typed: Option<TypedColumn<'_>>,
        encoded: Seq<Value>,
        position: u32,
        i: int,
    ) -> bool {
        if position == i {
            self.is_found(typed, i, FoundPart::Typed)
        } else {
            &&& position == self.rows.len() + i
            &&& self.value(i) == Some(encoded[i])
        }
    }

    spec fn are_found(&self, typed: Option<TypedColumn<'_>>, found: FoundValues) -> bool {
        &&& found.encoded.column_type() == *self.column_type
        &&& found.encoded.values().len() == self.rows.len()
        &&& found.positions.values().len() == self.rows.len()
        &&& forall|i: int|
            0 <= i < self.rows.len() ==> self.is_at(
                typed,
                found.encoded.values(),
                #[trigger] found.positions.values()[i],
                i,
            )
    }

    fn find_values<'b>(
        &self,
        allocator: &mut SlabAllocator,
        columns: &'b ColumnsAtPath<'b>,
    ) -> (result: Result<FoundValues, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.rows.are_in_order(),
            self.has_columns(*columns),
        ensures
            result matches Ok(found) ==> self.are_found(columns.typed, found),
    {
        let simple = match self.column_type {
            Type::Utf8 => self.find_simple_values::<&[u8]>(allocator, columns)?,
            Type::Int64 => self.find_simple_values::<i64>(allocator, columns)?,
            Type::Float64 => self.find_simple_values::<f64>(allocator, columns)?,
            Type::Boolean => self.find_simple_values::<bool>(allocator, columns)?,
            _ => None,
        };
        if let Some(found) = simple {
            return Ok(found);
        }
        let row_count = self.rows.count();
        let mut all_names = ColumnBuilder::<Bytes>::new(allocator, row_count);
        let mut values = ColumnBuilder::<Bytes>::new(allocator, row_count);
        let mut positions = create_slab_column(allocator, row_count)?;
        let ghost mut parts: Seq<FoundPart<'b>> = Seq::empty();
        for i in 0..row_count
            invariant
                row_count == self.rows.len() <= MAX_NEW_ROWS,
                self.has_columns(*columns),
                all_names.capacity() == row_count,
                values.capacity() == row_count,
                positions.capacity() == row_count,
                all_names.column_type() is Binary,
                values.column_type() is Binary,
                all_names@.len() == i,
                values@.len() == i,
                positions.values().len() == i,
                parts.len() == i,
                forall|j: int|
                    0 <= j < i ==> {
                        &&& self.is_found(columns.typed, j, #[trigger] parts[j])
                        &&& positions.values()[j] == if parts[j] is Typed {
                            j
                        } else {
                            row_count + j
                        }
                        &&& match parts[j] {
                            FoundPart::Encoded(names, part) => {
                                &&& all_names@[j] == Value::Binary(names@)
                                &&& values@[j] == Value::Binary(part@)
                            },
                            _ => all_names@[j] == Value::Null && values@[j] == Value::Null,
                        }
                    },
        {
            let found = self.find_part_of_row(columns, i)?;
            let position = match found {
                FoundPart::Typed => i,
                _ => row_count + i,
            };
            let (names, part) = match found {
                FoundPart::Encoded(names, part) => (Some(Bytes(names)), Some(Bytes(part))),
                _ => (None, None),
            };
            all_names.push(allocator, names)?;
            values.push(allocator, part)?;
            positions.push(position as u32);
            proof {
                parts = parts.push(found);
            }
        }
        let variants = create_variants(all_names.finish(), values.finish());
        let encoded = cast_variants(variants, self.column_type)?;
        proof {
            assert forall|i: int| 0 <= i < self.rows.len() implies self.is_at(
                columns.typed,
                encoded.values(),
                #[trigger] positions.values()[i],
                i,
            ) by {
                assert(self.is_found(columns.typed, i, parts[i]));
            }
        }
        Ok(FoundValues { encoded, positions })
    }

    /// The same without the help of pivot. `None` if one of the values is not simple to cast.
    fn find_simple_values<'b, T: SimplePart<'b> + 'b>(
        &self,
        allocator: &mut SlabAllocator,
        columns: &'b ColumnsAtPath<'b>,
    ) -> (result: Result<Option<FoundValues>, UnaryError>)
        requires
            self.rows.len() <= MAX_NEW_ROWS,
            self.has_columns(*columns),
            *self.column_type == T::column_type(),
            !(self.column_type is Variant),
        ensures
            result matches Ok(Some(found)) ==> self.are_found(columns.typed, found),
    {
        let row_count = self.rows.count();
        let mut values = ColumnBuilder::<'b, T>::new(allocator, row_count);
        let mut positions = create_slab_column(allocator, row_count)?;
        for i in 0..row_count
            invariant
                row_count == self.rows.len() <= MAX_NEW_ROWS,
                self.has_columns(*columns),
                *self.column_type == T::column_type(),
                !(self.column_type is Variant),
                values.capacity() == row_count,
                values.column_type() == T::column_type(),
                values@.len() == i,
                positions.capacity() == row_count,
                positions.values().len() == i,
                forall|j: int|
                    0 <= j < i ==> self.is_at(
                        columns.typed,
                        values@,
                        #[trigger] positions.values()[j],
                        j,
                    ),
        {
            let ghost earlier = values@;
            let ghost earlier_positions = positions.values();
            let found = self.find_part_of_row(columns, i)?;
            let position = match found {
                FoundPart::Typed => i,
                _ => row_count + i,
            };
            let value = match found {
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
            positions.push(position as u32);
            proof {
                assert forall|j: int| 0 <= j < i + 1 implies self.is_at(
                    columns.typed,
                    values@,
                    #[trigger] positions.values()[j],
                    j,
                ) by {
                    if j < i {
                        assert(self.is_at(columns.typed, earlier, earlier_positions[j], j));
                    }
                }
            }
        }
        Ok(Some(FoundValues { encoded: values.finish(), positions }))
    }

    /// The values of all rows: those of `typed`, and the ones that were in the binary encoding.
    fn join_with_typed(
        &self,
        allocator: &mut SlabAllocator,
        typed: &TypedColumn<'_>,
        found: FoundValues,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            0 < self.rows.len() <= MAX_NEW_ROWS,
            self.rows.are_in_order(),
            self.are_found(Some(*typed), found),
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
        let typed_values = cast_variants(convert_to_variants(&typed.values)?, self.column_type)?;
        let FoundValues { encoded, positions } = found;
        let ghost all_encoded = encoded.values();
        proof {
            assert forall|i: int| 0 <= i < self.rows.len() implies #[trigger] positions.values()[i]
                < 2 * self.rows.len() by {
                assert(self.is_at(Some(*typed), all_encoded, positions.values()[i], i));
            }
        }
        let values = select_from_both(allocator, typed_values, encoded, &positions)?;
        proof {
            assert forall|i: int| 0 <= i < self.rows.len() implies #[trigger] self.value(i) == Some(
                values.values()[i],
            ) by {
                assert(self.is_at(Some(*typed), all_encoded, positions.values()[i], i));
            }
        }
        Ok(values)
    }
}

/// Selects a row for each of the `positions`. The rows of `second` are counted after those of
/// `first`.
fn select_from_both(
    allocator: &mut SlabAllocator,
    first: ArrayRef,
    second: ArrayRef,
    positions: &SlabColumn<u32>,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        first.column_type() == second.column_type(),
        first.values().len() + second.values().len() <= u32::MAX,
        0 < positions.values().len() <= MAX_NEW_ROWS,
        forall|i: int|
            0 <= i < positions.values().len() ==> #[trigger] positions.values()[i]
                < first.values().len() + second.values().len(),
    ensures
        result matches Ok(values) ==> {
            &&& values.column_type() == first.column_type()
            &&& values.values().len() == positions.values().len()
            &&& forall|i: int|
                0 <= i < positions.values().len() ==> #[trigger] values.values()[i] == (
                first.values() + second.values())[positions.values()[i] as int]
        },
{
    let ghost (first_values, second_values) = (first.values(), second.values());
    let batches = vec![RecordBatch::create(vec![first]), RecordBatch::create(vec![second])];
    proof {
        let (one, other) = (batches[0], batches[1]);
        assert(batches@ =~= seq![one] + seq![other]);
        assert(one.column_types() =~= other.column_types());
        rows_of_two_lists(seq![one], seq![other]);
        rows_of_one(one);
        rows_of_one(other);
    }
    let both = RecordBatch::concat(batches);
    let values = both.select_rows(allocator, positions.as_slice())?.column(0).clone();
    proof {
        assert forall|i: int| 0 <= i < positions.values().len() implies #[trigger]
            values.values()[i] == (first_values + second_values)[positions.values()[i] as int] by {
            assert(values.values()[i] == both.rows()[positions.values()[i] as int][0]);
        }
    }
    Ok(values)
}

/// Reads the metadata of the variants.
fn read_names(
    memory: &mut DecoderMemory,
    kept: &mut KeptColumn,
    metadata: StoredColumn<'_>,
    rows: RowsToRead<'_>,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        0 < rows.len() <= MAX_NEW_ROWS,
        rows.are_in_order(),
        old(kept).is_valid(),
    ensures
        result matches Ok(names) ==> {
            &&& final(kept).is_valid()
            &&& has_names(names, rows.len())
            &&& has_stored_values(names, metadata, Type::Binary, rows)
        },
{
    match read_bytes(memory, kept, &Some(metadata), rows)? {
        Some(names) => Ok(names),
        None => Err(create_error("a variant has no metadata")),
    }
}

/// What a document is that has `names`, and that is `variant` in the columns of the file.
spec fn complete_document(names: Value, variant: Value) -> Value {
    if variant is Null && !(names is Null) {
        Value::Variant(VariantValue::Null)
    } else {
        variant
    }
}

/// Makes a `null` of each document that has names, but no value in any column.
fn complete_documents(
    allocator: &mut SlabAllocator,
    names: &ArrayRef,
    variants: ArrayRef,
    row_count: usize,
) -> (result: Result<ArrayRef, UnaryError>)
    requires
        0 < row_count <= MAX_NEW_ROWS,
        has_names(*names, row_count as nat),
        variants.column_type() is Variant,
        variants.values().len() == row_count,
    ensures
        result matches Ok(documents) ==> {
            &&& documents.column_type() is Variant
            &&& documents.values().len() == row_count
            &&& forall|i: int|
                0 <= i < row_count ==> #[trigger] documents.values()[i] == complete_document(
                    names.values()[i],
                    variants.values()[i],
                )
        },
{
    let without_value = NullRows::new(&variants);
    if !without_value.contains_any() {
        proof {
            assert forall|i: int| 0 <= i < row_count implies !(#[trigger] variants.values()[i]
                is Null) by {
                assert(!without_value@[i]);
            }
        }
        return Ok(variants);
    }
    let without_names = NullRows::new(names);
    let mut positions = create_slab_column(allocator, row_count)?;
    let mut are_complete = true;
    for row in 0..row_count
        invariant
            row_count <= MAX_NEW_ROWS,
            without_value@ == variants.values().map_values(|value: Value| value is Null),
            without_names@ == names.values().map_values(|value: Value| value is Null),
            variants.values().len() == row_count,
            names.values().len() == row_count,
            positions.capacity() == row_count,
            positions.values().len() == row,
            forall|i: int|
                0 <= i < row ==> #[trigger] positions.values()[i] == if variants.values()[i] is Null
                    && !(names.values()[i] is Null) {
                    row_count + i
                } else {
                    i
                },
            are_complete ==> forall|i: int| 0 <= i < row ==> #[trigger] positions.values()[i] == i,
    {
        let is_missing = without_value.contains(row as u32) && !without_names.contains(row as u32);
        if is_missing {
            are_complete = false;
        }
        positions.push(
            if is_missing {
                (row_count + row) as u32
            } else {
                row as u32
            },
        );
    }
    if are_complete {
        proof {
            assert forall|i: int| 0 <= i < row_count implies #[trigger] variants.values()[i]
                == complete_document(names.values()[i], variants.values()[i]) by {
                assert(positions.values()[i] == i);
            }
        }
        return Ok(variants);
    }
    let mut nulls = ColumnBuilder::<Bytes>::new(allocator, row_count);
    let null: &[u8] = &[0];
    for row in 0..row_count
        invariant
            null@ == seq![0u8],
            nulls.capacity() == row_count,
            nulls.column_type() is Binary,
            nulls@.len() == row,
            forall|i: int| 0 <= i < row ==> #[trigger] nulls@[i] == Value::Binary(seq![0u8]),
    {
        nulls.push(allocator, Some(Bytes(null)))?;
    }
    let nulls = create_variants(names.clone(), nulls.finish());
    let documents = select_from_both(allocator, variants, nulls, &positions)?;
    proof {
        assert forall|i: int| 0 <= i < row_count implies #[trigger] documents.values()[i]
            == complete_document(names.values()[i], variants.values()[i]) by {
            assert(positions.values()[i] < 2 * row_count);
            if let Value::Binary(metadata) = names.values()[i] {
                a_zero_is_null(metadata);
            }
        }
    }
    Ok(documents)
}

/// The binary encoding of `null`.
proof fn a_zero_is_null(metadata: Seq<u8>)
    ensures
        variant_of(metadata, seq![0u8]) == VariantValue::Null,
{
    reveal_with_fuel(variant_of, 1);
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
