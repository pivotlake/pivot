//! The columns that a file has the parts of a variant in, for an operator that
//! decodes a range itself instead of giving it to the
//! [`Decoder`](crate::Decoder).
//!
//! A file can take fields out of the documents and store each of them like a
//! column of its own. What is left of the documents stays in Parquet's binary
//! encoding for variants.

use crate::reading::decoding::VariantRead;
use crate::reading::range_cutter::row_group_pages::DecodeRange;
use crate::reading::range_cutter::stored_column::StoredColumn;
use arrow_schema::{DataType, Fields};
use planner::types::{Type, type_from_physical};
use std::slice::Iter;

/// Where the values of an output column are that is a variant, or that has what
/// is at a path of one.
#[derive(Default)]
pub struct StoredVariant<'a> {
    /// The names that the fields of each document have, which its `value`
    /// refers to. Where this is missing in a row, the variant is NULL.
    ///
    /// Without this column, no `value` is needed to read the range, and the
    /// output is NULL where `node` has nothing.
    pub metadata: Option<StoredColumn<'a>>,
    /// The variant, or what is at the path if the range has nothing else.
    pub node: VariantNode<'a>,
    /// Where in `node` the values of the output column are.
    pub path: &'a [String],
}

/// The columns with a variant, or with a field of one that the file stores
/// apart.
#[derive(Default)]
pub struct VariantNode<'a> {
    /// The value in the binary encoding, for the rows where it is not in
    /// `typed_value`. If that has an object, these are its other fields.
    pub value: Option<StoredColumn<'a>>,
    pub typed_value: Option<TypedValue<'a>>,
}

/// What a file stores without the binary encoding.
pub enum TypedValue<'a> {
    /// Values of this type.
    Scalar(StoredColumn<'a>, Type),
    /// Objects with some of their fields.
    Object(StoredObject<'a>),
}

pub struct StoredObject<'a> {
    /// Which rows have an object. Without it, these are the rows where one of
    /// the fields has a value.
    pub presence: Option<ObjectPresence<'a>>,
    pub fields: Vec<StoredField<'a>>,
}

/// An object is there where the definition level of `column` is at least
/// `level`, even if none of its fields has a value.
pub struct ObjectPresence<'a> {
    pub column: StoredColumn<'a>,
    pub level: u16,
}

pub struct StoredField<'a> {
    pub name: &'a str,
    pub node: VariantNode<'a>,
}

impl DecodeRange {
    /// The columns that the values of output column `column` are in. `None` if
    /// they are not read out of a variant, if the file does not have one of the
    /// columns, and if it takes the elements of lists apart.
    pub fn stored_variant(&self, column: usize) -> Option<StoredVariant<'_>> {
        let VariantRead {
            field,
            leaf_positions,
            path,
        } = self.plan().variant_read(column)?;
        let mut reader = NodeReader {
            range: self,
            leaf_positions: leaf_positions.iter(),
            presence_leaves: self.plan().object_presence_leaves(),
        };
        let mut stored = StoredVariant {
            path,
            ..StoredVariant::default()
        };
        match field.map(|field| field.data_type()) {
            // Nothing in the row group is at the path.
            None => {}
            Some(DataType::Struct(parts)) => {
                stored.metadata = reader.read_metadata(parts)?;
                stored.node = reader.read_node(parts)?;
            }
            Some(data_type) => stored.node.typed_value = Some(reader.read_scalar(data_type)?),
        }
        Some(stored)
    }
}

/// Goes through the leaves of a variant in the order that they are folded in.
struct NodeReader<'a> {
    range: &'a DecodeRange,
    leaf_positions: Iter<'a, usize>,
    /// The leaves whose definition levels tell where the object around them is.
    presence_leaves: Vec<usize>,
}

impl<'a> NodeReader<'a> {
    fn read_column(&mut self) -> Option<StoredColumn<'a>> {
        self.range.stored_leaf(*self.leaf_positions.next()?)
    }

    fn read_metadata(&mut self, parts: &Fields) -> Option<Option<StoredColumn<'a>>> {
        match parts.first() {
            Some(first) if first.name() == "metadata" => Some(Some(self.read_column()?)),
            _ => Some(None),
        }
    }

    fn read_node(&mut self, parts: &'a Fields) -> Option<VariantNode<'a>> {
        let mut node = VariantNode::default();
        for part in parts {
            match (part.name().as_str(), part.data_type()) {
                ("metadata", _) => {}
                ("value", _) => node.value = Some(self.read_column()?),
                ("typed_value", DataType::Struct(fields)) => {
                    node.typed_value = Some(TypedValue::Object(self.read_object(fields)?));
                }
                ("typed_value", data_type) => {
                    node.typed_value = Some(self.read_scalar(data_type)?);
                }
                _ => return None,
            }
        }
        Some(node)
    }

    fn read_scalar(&mut self, data_type: &DataType) -> Option<TypedValue<'a>> {
        if data_type.is_nested() {
            return None;
        }
        let scalar_type = type_from_physical(data_type)?;
        Some(TypedValue::Scalar(self.read_column()?, scalar_type))
    }

    fn read_object(&mut self, fields: &'a Fields) -> Option<StoredObject<'a>> {
        let mut object = StoredObject {
            presence: None,
            fields: Vec::with_capacity(fields.len()),
        };
        for field in fields {
            let DataType::Struct(parts) = field.data_type() else {
                return None;
            };
            let mut positions = self.leaf_positions.clone();
            for part in parts {
                if let DataType::Struct(_) = part.data_type() {
                    break;
                }
                let position = *positions.next()?;
                if self.presence_leaves.contains(&position) {
                    let column = self.range.stored_leaf(position)?;
                    let level = column.max_definition_level().saturating_sub(1);
                    // At level 0 is the whole row, which says nothing about the
                    // object.
                    if level > 0 {
                        object.presence = Some(ObjectPresence { column, level });
                    }
                }
            }
            object.fields.push(StoredField {
                name: field.name(),
                node: self.read_node(parts)?,
            });
        }
        Some(object)
    }
}
