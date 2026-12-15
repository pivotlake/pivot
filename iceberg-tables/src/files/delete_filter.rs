//! Exact projection of a WHERE clause onto a partition tuple. Unlike scan
//! pruning, both a match and a non-match must be conclusive. Bind every term
//! against the spec before looking at file contents or partition values.

use arrow_array::Datum as _;
use arrow_array::types::Date32Type;
use iceberg::spec::{
    Datum, Literal, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, Struct, Transform,
};
use iceberg::transform::create_transform_function;
use parquet_engine::BoundSide;
use planner::expression::{CompareType, ConjunctionOp, Expression, Ref};
use planner::types::Type;

use super::pruning::{find_partition_value_type, literal_to_datum};
use crate::table::manifest_reader::PartitionSlice;
use crate::types::datum::constant_to_datum;
use crate::types::partitioning::format_partition_fields;
use crate::{Error, Partition, Result};

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Every leaf has one value across the entire partition, including NULL.
pub(crate) enum DeleteFilter {
    Constant(Option<bool>),
    IsNull(usize, bool),
    Compare(Key, CompareType, Datum),
    Combine(ConjunctionOp, Vec<Self>),
    Not(Box<Self>),
}

pub(crate) struct Key {
    position: usize,
    data_type: PrimitiveType,
    /// CAST(timestamp AS DATE) over a key finer than a day.
    units_per_day: Option<i64>,
}

/// Some Iceberg writers rounded pre-epoch timestamps into the following
/// period. At a boundary where that could change a comparison, require
/// proof that no file in the later partition contains earlier rows.
pub(crate) struct LegacyBoundary {
    pub(crate) spec_id: i32,
    pub(crate) source_id: i32,
    position: usize,
    ordinal: i32,
    minimum: i64,
}

impl LegacyBoundary {
    pub(crate) fn includes(&self, partition: &Partition) -> bool {
        self.spec_id == partition.spec_id()
            && matches!(partition.tuple().fields().get(self.position),
                Some(Some(Literal::Primitive(PrimitiveLiteral::Int(value)))) if *value == self.ordinal)
    }

    pub(crate) fn validate(&self, slice: &PartitionSlice) -> Result<()> {
        let bounds = slice.find_bounds(self.source_id);
        for i in 0..slice.files.count_files() {
            let lower = bounds.and_then(|b| b.read_literal(BoundSide::Lower, i));
            let minimum = match lower {
                Some(PrimitiveLiteral::Long(micros)) => Some(micros),
                Some(PrimitiveLiteral::Int(days)) => Some(i64::from(days)),
                _ => None,
            };
            if minimum.is_none_or(|min| min < self.minimum) {
                return Err(Error::AmbiguousDeleteBoundary {
                    file: slice.files.path(i).to_string(),
                });
            }
        }
        Ok(())
    }
}

impl DeleteFilter {
    pub(crate) fn bind(
        schema: &Schema,
        spec: &PartitionSpec,
        conditions: &[Expression],
        boundaries: &mut Vec<LegacyBoundary>,
    ) -> Result<Self> {
        let mut binder = Binder {
            schema,
            spec,
            boundaries,
        };
        let mut filters = Vec::new();
        for condition in conditions {
            let filter = binder.bind(condition).ok_or_else(|| {
                let spec_id = spec.spec_id();
                let fields = format_partition_fields(schema, spec);
                if fields.is_empty() {
                    Error::UnpartitionedDelete { spec_id }
                } else {
                    Error::UnalignedDelete {
                        fields: fields.join(", "),
                        spec_id,
                    }
                }
            })?;
            filters.push(filter);
        }
        Ok(Self::Combine(ConjunctionOp::And, filters))
    }

    pub(crate) fn matches(&self, tuple: &Struct) -> Result<bool> {
        Ok(self.evaluate(tuple)? == Some(true))
    }

    // NOT must preserve UNKNOWN. Only the outermost WHERE discards it.
    fn evaluate(&self, tuple: &Struct) -> Result<Option<bool>> {
        let value = |position: usize| {
            tuple
                .fields()
                .get(position)
                .ok_or(Error::InvalidDeletePartition)
        };
        Ok(match self {
            Self::Constant(value) => *value,
            Self::IsNull(position, negated) => Some(value(*position)?.is_none() != *negated),
            Self::Compare(key, op, constant) => {
                let Some(literal) = value(key.position)? else {
                    return Ok(None);
                };
                let key = key.read(literal).ok_or(Error::InvalidDeletePartition)?;
                let ordering = key
                    .partial_cmp(constant)
                    .ok_or(Error::InvalidDeletePartition)?;
                Some(match op {
                    CompareType::Equal => ordering.is_eq(),
                    CompareType::NotEqual => ordering.is_ne(),
                    CompareType::Less => ordering.is_lt(),
                    CompareType::LessEqual => ordering.is_le(),
                    CompareType::Greater => ordering.is_gt(),
                    CompareType::GreaterEqual => ordering.is_ge(),
                })
            }
            Self::Combine(op, children) => {
                let is_and = matches!(op, ConjunctionOp::And);
                let mut result = Some(is_and);
                for child in children {
                    match child.evaluate(tuple)? {
                        Some(b) if b != is_and => return Ok(Some(b)),
                        None => result = None,
                        _ => {}
                    }
                }
                result
            }
            Self::Not(input) => input.evaluate(tuple)?.map(|b| !b),
        })
    }
}

impl Key {
    fn read(&self, literal: &Literal) -> Option<Datum> {
        let Literal::Primitive(value) = literal else {
            return None;
        };
        let Some(units) = self.units_per_day else {
            return literal_to_datum(value, &self.data_type);
        };
        let count = match value {
            PrimitiveLiteral::Long(value) => *value,
            PrimitiveLiteral::Int(value) => i64::from(*value),
            _ => return None,
        };
        Some(Datum::date(i32::try_from(count.div_euclid(units)).ok()?))
    }
}

struct Binder<'a> {
    schema: &'a Schema,
    spec: &'a PartitionSpec,
    boundaries: &'a mut Vec<LegacyBoundary>,
}

impl Binder<'_> {
    fn bind(&mut self, expression: &Expression) -> Option<DeleteFilter> {
        use CompareType::*;
        use DeleteFilter as Filter;
        Some(match expression {
            Expression::Constant(value) => {
                let value = value.get().0;
                if value.is_null(0) {
                    Filter::Constant(None)
                } else {
                    let boolean = value.as_any().downcast_ref::<arrow_array::BooleanArray>()?;
                    Filter::Constant(Some(boolean.value(0)))
                }
            }
            Expression::Compare(c) => {
                if matches!(&*c.left, Expression::Constant(_)) {
                    let flipped = match c.compare_type {
                        Equal => Equal,
                        NotEqual => NotEqual,
                        Less => Greater,
                        LessEqual => GreaterEqual,
                        Greater => Less,
                        GreaterEqual => LessEqual,
                    };
                    self.compare(&c.right, flipped, &c.left)?
                } else {
                    self.compare(&c.left, c.compare_type, &c.right)?
                }
            }
            Expression::Between(b) => Filter::Combine(
                ConjunctionOp::And,
                vec![
                    self.compare(
                        &b.input,
                        if b.lower_inclusive {
                            GreaterEqual
                        } else {
                            Greater
                        },
                        &b.lower,
                    )?,
                    self.compare(
                        &b.input,
                        if b.upper_inclusive { LessEqual } else { Less },
                        &b.upper,
                    )?,
                ],
            ),
            Expression::InList(list) => Filter::Combine(
                ConjunctionOp::Or,
                list.values
                    .iter()
                    .map(|value| self.compare(&list.input, Equal, value))
                    .collect::<Option<_>>()?,
            ),
            Expression::Conjunction(group) => Filter::Combine(
                group.op,
                group
                    .children
                    .iter()
                    .map(|child| self.bind(child))
                    .collect::<Option<_>>()?,
            ),
            Expression::Not(negation) => Filter::Not(Box::new(self.bind(&negation.input)?)),
            Expression::IsNull(test) => {
                let (column, _) = resolve_column(&test.input)?;
                let source_id = self.schema.as_struct().fields().get(column.column_idx)?.id;
                // All standard non-void transforms preserve nullness.
                let position = self.spec.fields().iter().position(|field| {
                    field.source_id == source_id
                        && !matches!(field.transform, Transform::Void | Transform::Unknown)
                })?;
                Filter::IsNull(position, test.negated)
            }
            Expression::Ref(column) if column.return_type == Type::Boolean => {
                self.bind_comparison(column, false, Equal, Datum::bool(true))?
            }
            _ => return None,
        })
    }

    fn compare(
        &mut self,
        input: &Expression,
        op: CompareType,
        value: &Expression,
    ) -> Option<DeleteFilter> {
        let (column, as_date) = resolve_column(input)?;
        let Expression::Constant(value) = value else {
            return None;
        };
        let array = value.get().0;
        if array.is_null(0) {
            return Some(DeleteFilter::Constant(None));
        }
        self.bind_comparison(column, as_date, op, constant_to_datum(array)?)
    }

    fn bind_comparison(
        &mut self,
        column: &Ref,
        as_date: bool,
        op: CompareType,
        value: Datum,
    ) -> Option<DeleteFilter> {
        let source = self.schema.as_struct().fields().get(column.column_idx)?;
        let source_type = source.field_type.as_primitive_type()?;
        let value = normalize_constant(source_type, as_date, value)?;
        self.spec
            .fields()
            .iter()
            .enumerate()
            .find_map(|(position, field)| {
                if field.source_id != source.id {
                    return None;
                }
                let data_type = find_partition_value_type(self.schema, field)?;
                let units_per_day = match (&field.transform, as_date) {
                    (Transform::Identity, true) => Some(MICROS_PER_DAY),
                    (Transform::Hour, true) => Some(24),
                    _ => None,
                };
                let constant = if units_per_day.is_some() || field.transform == Transform::Identity
                {
                    value.clone()
                } else {
                    let constant = project_boundary(&field.transform, op, &value)?;
                    let may_round_up = match field.transform {
                        Transform::Year | Transform::Month => true,
                        Transform::Day => *source_type != PrimitiveType::Date,
                        _ => false,
                    };
                    if may_round_up {
                        self.check_boundary(position, op, &value, &constant, as_date)?;
                    }
                    constant
                };
                let key = Key {
                    position,
                    data_type,
                    units_per_day,
                };
                Some(DeleteFilter::Compare(key, op, constant))
            })
    }

    fn check_boundary(
        &mut self,
        position: usize,
        op: CompareType,
        value: &Datum,
        key: &Datum,
        as_date: bool,
    ) -> Option<()> {
        use CompareType::*;
        let PrimitiveLiteral::Int(ordinal) = key.literal() else {
            return None;
        };
        if *ordinal > 0 {
            return Some(());
        }
        let instant = match value.literal() {
            PrimitiveLiteral::Int(days) => i64::from(*days),
            PrimitiveLiteral::Long(micros) => *micros,
            _ => return None,
        };
        // The comparison flips at the start, end, or both ends of the
        // projected period. A date cast's file bounds are still timestamps.
        let offsets: &[i32] = match op {
            Less | GreaterEqual => &[0],
            Greater | LessEqual => &[1],
            Equal | NotEqual => &[0, 1],
        };
        for &offset in offsets {
            if ordinal + offset <= 0 {
                let first = instant.checked_add(i64::from(offset))?;
                self.boundaries.push(LegacyBoundary {
                    spec_id: self.spec.spec_id(),
                    source_id: self.spec.fields()[position].source_id,
                    position,
                    ordinal: ordinal + offset,
                    minimum: if as_date {
                        first.checked_mul(MICROS_PER_DAY)?
                    } else {
                        first
                    },
                });
            }
        }
        Some(())
    }
}

/// The only casts admitted here preserve ordering in Pivot's UTC session.
/// A date cast coarsens a timestamp to the day before applying the comparison.
fn resolve_column(input: &Expression) -> Option<(&Ref, bool)> {
    match input {
        Expression::Ref(column) => Some((column, false)),
        Expression::Cast(cast) => {
            let (column, as_date) = resolve_column(cast.source())?;
            match (&column.return_type, &cast.target) {
                (Type::Timestamp | Type::TimestampTz, Type::Date) => Some((column, true)),
                (
                    Type::Timestamp | Type::TimestampTz | Type::Date,
                    Type::Timestamp | Type::TimestampTz,
                ) => Some((column, as_date)),
                _ => None,
            }
        }
        _ => None,
    }
}

fn normalize_constant(source: &PrimitiveType, as_date: bool, value: Datum) -> Option<Datum> {
    use PrimitiveType::*;
    let target = if as_date { &Date } else { source };
    match (target, value.data_type(), value.literal()) {
        // DuckDB widens a DATE to compare it to CURRENT_DATE - INTERVAL.
        (Date, Timestamp | Timestamptz, PrimitiveLiteral::Long(micros))
            if micros.rem_euclid(MICROS_PER_DAY) == 0 =>
        {
            Some(Datum::date(
                i32::try_from(micros.div_euclid(MICROS_PER_DAY)).ok()?,
            ))
        }
        (Timestamp | Timestamptz, Timestamp | Timestamptz, literal) => {
            literal_to_datum(literal, target)
        }
        (Int, Long, PrimitiveLiteral::Long(n)) => Some(Datum::int(i32::try_from(*n).ok()?)),
        (Long, Int, PrimitiveLiteral::Int(n)) => Some(Datum::long(i64::from(*n))),
        // Iceberg's ordering of signed zeroes differs from SQL equality.
        (Float | Double, _, _) => None,
        (left, right, _) if left == right => Some(value),
        _ => None,
    }
}

/// For an ordered transform, "x < t" and "x >= t" are exact iff t is the
/// first representable instant of a partition. "x > t" and "x <= t" need
/// the last. Equality needs both. Comparing adjacent instants through the
/// transform also handles months of different lengths and leap years.
fn project_boundary(transform: &Transform, op: CompareType, value: &Datum) -> Option<Datum> {
    use CompareType::*;
    if !matches!(
        transform,
        Transform::Year | Transform::Month | Transform::Day | Transform::Hour
    ) {
        return None;
    }
    let function = create_transform_function(transform).ok()?;
    let project = |offset: i64| {
        let instant = match value.literal() {
            PrimitiveLiteral::Long(micros) => {
                let micros = micros.checked_add(offset)?;
                if *transform == Transform::Hour {
                    i32::try_from(micros.div_euclid(MICROS_PER_DAY / 24)).ok()?;
                }
                Datum::timestamp_micros(micros)
            }
            PrimitiveLiteral::Int(days) => {
                let days = days.checked_add(offset as i32)?;
                Date32Type::to_naive_date_opt(days)?;
                Datum::date(days)
            }
            _ => return None,
        };
        function.transform_literal(&instant).ok()?
    };
    let key = project(0)?;
    if matches!(op, Less | GreaterEqual | Equal | NotEqual) && project(-1)? == key {
        return None;
    }
    if matches!(op, Greater | LessEqual | Equal | NotEqual) && project(1)? == key {
        return None;
    }
    Some(key)
}
