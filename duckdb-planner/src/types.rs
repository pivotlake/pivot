use std::fmt;

use crate::duckdb_bridge::duckdb_types::LogicalTypeId;
use crate::duckdb_bridge::ffi;

/// The payload that completes a parameterized DuckDB type, mirroring
/// DuckDB's own `ExtraTypeInfo`. Most ids fully describe their type and
/// carry [`ExtraTypeInfo::None`]; a parameterized id (`DECIMAL`, `STRUCT`)
/// carries its parameters here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtraTypeInfo {
    None,
    /// `DECIMAL(width, scale)`: total digits and fractional digits.
    Decimal {
        width: u8,
        scale: u8,
    },
    /// `STRUCT(name type, ...)`: each field's name and type, in field order.
    /// A field of an unnamed struct, such as a `(a, b)` tuple, has an empty
    /// name.
    Struct(Vec<(String, BoundLogicalType)>),
    /// `LIST(type)`: the type of every element.
    List(Box<BoundLogicalType>),
    /// `MAP(key, value)`: the types of every key and of every value.
    Map {
        key: Box<BoundLogicalType>,
        value: Box<BoundLogicalType>,
    },
}

/// A DuckDB logical type as read off a bound plan: the type id plus the
/// extra info that completes a parameterized id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundLogicalType {
    pub id: LogicalTypeId,
    pub extra: ExtraTypeInfo,
}

impl BoundLogicalType {
    /// A type made of the id alone, for the ids that need nothing else.
    pub fn plain(id: LogicalTypeId) -> Self {
        BoundLogicalType {
            id,
            extra: ExtraTypeInfo::None,
        }
    }

    /// Decode the flat FFI type struct, which holds everything about a type
    /// except the fields of a `STRUCT`. CXX cannot pass an enum with a
    /// payload across the bridge, so the struct carries every parameter
    /// field flat and the id decides which of them are meaningful; this is
    /// the one place that mapping is interpreted.
    pub(crate) fn from_bridge(raw: ffi::BridgeLogicalType) -> Self {
        let id = LogicalTypeId::from_u8(raw.id);
        let extra = match id {
            LogicalTypeId::DECIMAL => ExtraTypeInfo::Decimal {
                width: raw.decimal_width,
                scale: raw.decimal_scale,
            },
            _ => ExtraTypeInfo::None,
        };
        BoundLogicalType { id, extra }
    }

    /// Encode into the flat FFI column descriptor the DuckDB catalog glue
    /// consumes, the inverse of `from_bridge`: every parameter field is
    /// written flat, zeroed when the id has none.
    pub fn to_duckdb_column(&self, name: String) -> ffi::DuckDBColumn {
        let (decimal_width, decimal_scale) = match &self.extra {
            ExtraTypeInfo::Decimal { width, scale } => (*width, *scale),
            ExtraTypeInfo::None
            | ExtraTypeInfo::Struct(_)
            | ExtraTypeInfo::List(_)
            | ExtraTypeInfo::Map { .. } => (0, 0),
        };
        // The flat descriptor has no room for the types nested in a struct,
        // list or map, so such a column also carries its whole type as a tree.
        let mut nested_type = Vec::new();
        if !matches!(
            self.extra,
            ExtraTypeInfo::None | ExtraTypeInfo::Decimal { .. }
        ) {
            self.append_type_nodes(String::new(), &mut nested_type);
        }
        ffi::DuckDBColumn {
            name,
            duckdb_logical_type_id: self.id.clone() as u8,
            decimal_width,
            decimal_scale,
            nested_type,
        }
    }

    /// Append this type and then every type nested in it, depth first, each
    /// node saying how many children follow it.
    fn append_type_nodes(&self, field_name: String, nodes: &mut Vec<ffi::DuckDBTypeNode>) {
        let (decimal_width, decimal_scale) = match &self.extra {
            ExtraTypeInfo::Decimal { width, scale } => (*width, *scale),
            _ => (0, 0),
        };
        let child_count = match &self.extra {
            ExtraTypeInfo::None | ExtraTypeInfo::Decimal { .. } => 0,
            ExtraTypeInfo::Struct(fields) => fields.len(),
            ExtraTypeInfo::List(_) => 1,
            ExtraTypeInfo::Map { .. } => 2,
        };
        nodes.push(ffi::DuckDBTypeNode {
            field_name,
            duckdb_logical_type_id: self.id.clone() as u8,
            decimal_width,
            decimal_scale,
            child_count,
        });
        match &self.extra {
            ExtraTypeInfo::None | ExtraTypeInfo::Decimal { .. } => {}
            ExtraTypeInfo::Struct(fields) => {
                for (name, field_type) in fields {
                    field_type.append_type_nodes(name.clone(), nodes);
                }
            }
            ExtraTypeInfo::List(element) => element.append_type_nodes(String::new(), nodes),
            ExtraTypeInfo::Map { key, value } => {
                key.append_type_nodes(String::new(), nodes);
                value.append_type_nodes(String::new(), nodes);
            }
        }
    }
}

/// A constant value from the query (or a table-function argument), extracted from
/// DuckDB as a typed value rather than a string.
///
/// Each variant holds the value already decoded into the corresponding Rust type;
/// [`Other`](ScalarValue::Other) covers DuckDB types the bridge doesn't decode
/// into a typed variant and carries the logical type so the consumer can
/// report it.
#[derive(Debug, Clone)]
pub enum ScalarValue {
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    /// `HUGEINT`: a 128-bit integer.
    Int128(i128),
    Float32(f32),
    Float64(f64),
    /// `DECIMAL(width, scale)`: the unscaled 128-bit integer, so the numeric
    /// value is `value / 10^scale`.
    Decimal {
        value: i128,
        width: u8,
        scale: u8,
    },
    Utf8(String),
    /// `DATE`: days since the Unix epoch (1970-01-01).
    Date(i32),
    /// `TIMESTAMP`: microseconds since the Unix epoch.
    Timestamp(i64),
    /// `TIMESTAMP WITH TIME ZONE`: microseconds since the Unix epoch, UTC.
    TimestampTz(i64),
    /// `INTERVAL` kept as its three independent components.
    Interval {
        months: i32,
        days: i32,
        micros: i64,
    },
    /// A `VARIANT`: the document text it holds. DuckDB builds a variant from a
    /// string by wrapping the raw text, and hands it back as that same text
    /// under a variant-to-VARCHAR cast, so the consumer parses it as JSON.
    Variant(String),
    /// The child type is needed even when the list has no values.
    List {
        element_type: BoundLogicalType,
        elements: Vec<ScalarValue>,
    },
    /// A `STRUCT`: each field's name and value, in field order.
    Struct(Vec<(String, ScalarValue)>),
    /// A NULL, carrying the type the binder resolved for it (an INSERT's NULL
    /// takes the target column's type) so the consumer can build a null of the
    /// right shape. An untyped NULL keeps DuckDB's own `SQLNULL` id.
    Null(BoundLogicalType),
    /// A DuckDB type the bridge does not decode into a typed variant.
    Other(LogicalTypeId),
}

impl fmt::Display for ScalarValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScalarValue::Boolean(v) => write!(f, "{v}"),
            ScalarValue::Int8(v) => write!(f, "{v}"),
            ScalarValue::Int16(v) => write!(f, "{v}"),
            ScalarValue::Int32(v) => write!(f, "{v}"),
            ScalarValue::Int64(v) => write!(f, "{v}"),
            ScalarValue::UInt8(v) => write!(f, "{v}"),
            ScalarValue::UInt16(v) => write!(f, "{v}"),
            ScalarValue::UInt32(v) => write!(f, "{v}"),
            ScalarValue::UInt64(v) => write!(f, "{v}"),
            ScalarValue::Int128(v) => write!(f, "{v}"),
            ScalarValue::Float32(v) => write!(f, "{v}"),
            ScalarValue::Float64(v) => write!(f, "{v}"),
            ScalarValue::Decimal {
                value,
                width,
                scale,
            } => write!(f, "{value} as DECIMAL({width},{scale})"),
            ScalarValue::Utf8(v) => write!(f, "{v}"),
            ScalarValue::Date(v) => write!(f, "{v}"),
            ScalarValue::Timestamp(v) => write!(f, "{v}"),
            ScalarValue::TimestampTz(v) => write!(f, "{v}"),
            ScalarValue::Interval {
                months,
                days,
                micros,
            } => write!(f, "INTERVAL {months} months {days} days {micros} micros"),
            ScalarValue::Variant(v) => write!(f, "{v}"),
            ScalarValue::List { elements, .. } => {
                f.write_str("[")?;
                for (index, element) in elements.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{element}")?;
                }
                f.write_str("]")
            }
            ScalarValue::Struct(fields) => {
                f.write_str("{")?;
                for (field_idx, (name, value)) in fields.iter().enumerate() {
                    if field_idx > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{name}: {value}")?;
                }
                f.write_str("}")
            }
            ScalarValue::Null(ty) => write!(f, "NULL as {:?}", ty.id),
            ScalarValue::Other(ty) => write!(f, "{ty:?}"),
        }
    }
}
