//! The columns that a `GROUP BY` groups rows by.
//!
//! Dispatch has a [`KeyExtractor`] for each kind of key. It is faster the more its type says:
//! `IntKeyExtractor<Int64Type>` only has to read one integer.

#[cfg(verus_only)]
use crate::pipeline::column_type::{is_integer, pivot_type};
#[cfg(verus_only)]
use crate::pipeline::stored_integer::{ArrowInteger, has_same_integers};
use arrow_array::ArrowPrimitiveType;
use arrow_schema::DataType;
use dispatch::{
    IntKeyExtractor, IntPairKeyExtractor, IntStrKeyExtractor, KeyExtractor, NoKeyConfig,
    RowKeyExtractor, RowKeySchema, StringKeyExtractor,
};
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_trait_specification]
pub trait ExKeyExtractor: Send + 'static {
    type ExternalTraitSpecificationFor: KeyExtractor;

    type Config: Clone + Send + Sync + 'static;
}

#[verifier::external_type_specification]
pub struct ExNoKeyConfig(NoKeyConfig);

/// One column with integers, days or points in time.
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExIntKeyExtractor<T: ArrowPrimitiveType>(IntKeyExtractor<T>);

/// One column with texts.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExStringKeyExtractor(StringKeyExtractor);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(A)]
#[verifier::reject_recursive_types(B)]
pub struct ExIntPairKeyExtractor<A: ArrowPrimitiveType, B: ArrowPrimitiveType>(
    IntPairKeyExtractor<A, B>,
);

/// A column with integers, days or points in time and then one with texts.
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExIntStrKeyExtractor<T: ArrowPrimitiveType>(IntStrKeyExtractor<T>);

/// Any number of columns, which it writes one after the other.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRowKeyExtractor(RowKeyExtractor);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExRowKeySchema(RowKeySchema);

/// How a key reads one of its columns, and what the groups have for it.
pub ghost enum KeyColumn {
    /// It reads the integers or texts that Arrow holds. The column cannot have a NULL. The
    /// groups have a column of type `returned`.
    Held { returned: Type },
    /// It converts the column to type `written`, which the groups have as well.
    Written { written: Type, can_have_nulls: bool },
}

impl KeyColumn {
    pub open spec fn can_read(self, column_type: Type) -> bool {
        match self {
            KeyColumn::Held { returned } => has_same_integers(column_type, returned),
            KeyColumn::Written { written, .. } => written == match column_type {
                Type::Boolean => Type::Int8,
                Type::Date => Type::Int32,
                Type::Timestamp
                | Type::TimestampTz
                | Type::TimestampNs
                | Type::TimestampTzNs => Type::Int64,
                _ => column_type,
            },
        }
    }

    pub open spec fn returned_type(self) -> Type {
        match self {
            KeyColumn::Held { returned } => returned,
            KeyColumn::Written { written, .. } => written,
        }
    }

    pub open spec fn can_hold_nulls(self) -> bool {
        self matches KeyColumn::Written { can_have_nulls: true, .. }
    }
}

/// The columns that a type of dispatch reads, or None if its configuration says it. Nothing says
/// what a [`KeyExtractor`] does that is not from dispatch.
pub uninterp spec fn columns_of_key_type<Key>() -> Option<Seq<KeyColumn>>;

pub uninterp spec fn columns_of_key_config<Config>(config: Config) -> Seq<KeyColumn>;

/// The columns of a key that `Key` reads.
pub open spec fn key_columns<Key: KeyExtractor>(config: Key::Config) -> Seq<KeyColumn> {
    match columns_of_key_type::<Key>() {
        Some(columns) => columns,
        None => columns_of_key_config(config),
    }
}

pub broadcast axiom fn int_key_reads_integers<T: ArrowInteger>()
    ensures
        #[trigger] columns_of_key_type::<IntKeyExtractor<T>>() == Some(
            seq![KeyColumn::Held { returned: T::column_type() }],
        ),
;

pub broadcast axiom fn string_key_reads_texts()
    ensures
        #[trigger] columns_of_key_type::<StringKeyExtractor>() == Some(
            seq![KeyColumn::Held { returned: Type::Utf8 }],
        ),
;

pub broadcast axiom fn int_pair_key_reads_integers<A: ArrowInteger, B: ArrowInteger>()
    ensures
        #[trigger] columns_of_key_type::<IntPairKeyExtractor<A, B>>() == Some(
            seq![
                KeyColumn::Held { returned: A::column_type() },
                KeyColumn::Held { returned: B::column_type() },
            ],
        ),
;

pub broadcast axiom fn int_string_key_reads_both<T: ArrowInteger>()
    ensures
        #[trigger] columns_of_key_type::<IntStrKeyExtractor<T>>() == Some(
            seq![
                KeyColumn::Held { returned: T::column_type() },
                KeyColumn::Held { returned: Type::Utf8 },
            ],
        ),
;

pub broadcast axiom fn row_key_reads_its_schema()
    ensures
        #[trigger] columns_of_key_type::<RowKeyExtractor>() is None,
;

/// Whether a [`RowKeyExtractor`] can write values of the type.
pub open spec fn can_be_written(column_type: Type) -> bool {
    is_integer(column_type) || column_type is Decimal || column_type is Utf8
}

/// The configuration of a [`RowKeyExtractor`]: the type that it writes each column as, and
/// whether the column can have NULLs.
#[verifier::external_body]
pub fn create_row_key_schema(types: Vec<DataType>, can_have_nulls: Vec<bool>) -> (schema:
    RowKeySchema)
    requires
        types.len() == can_have_nulls.len(),
        forall|i: int| 0 <= i < types.len() ==> can_be_written(pivot_type(#[trigger] types[i])),
    ensures
        columns_of_key_config(schema) == Seq::new(
            types.len() as nat,
            |i: int|
                KeyColumn::Written {
                    written: pivot_type(types[i]),
                    can_have_nulls: can_have_nulls[i],
                },
        ),
{
    RowKeySchema::new(types, can_have_nulls)
}

} // verus!
