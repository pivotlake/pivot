//! What a `GROUP BY` computes for each group.
//!
//! An [`AggregationSlot`] has one function, the column that it reads and the type of its results.
//! A type of dispatch says how the values of a group are kept:
//!
//! - `Compiled` is compiled for just the functions of a tuple, like
//!   `Compiled<(CountSlot, SumSlot<Int32Type>)>`.
//! - `Dynamic` has any functions, and looks up what to do for each of them once for each batch.
//! - `Distinct` has none: each group is just its key, as `SELECT DISTINCT` returns it.
//!
//! A count always fits 64 bits, and a sum of integers 128: no query has 2^60 rows.

#[cfg(verus_only)]
use crate::pipeline::column_type::{is_float, is_integer, is_narrow_decimal, pivot_type};
use crate::pipeline::stored_integer::ArrowInteger;
#[cfg(verus_only)]
use crate::pipeline::stored_integer::has_same_integers;
#[cfg(verus_only)]
use crate::sql::aggregate::{AggregateFunction, find_summand};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::number::NumberType;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use arrow_schema::DataType;
use dispatch::{
    AggregationKind, AggregationSlot, AggregationValue, Cell, Compiled, Count, Distinct, Dynamic,
    F64Cell, IntCell, IntRead, Max, Min, NoRead, NoSeenMask, OpTuple, Pair, SeenMask, StringCell,
    Sum, ValidRead, WideCell,
};
use planner::types::Type;
#[cfg(verus_only)]
use vstd::arithmetic::power::pow;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExAggregationKind(AggregationKind);

#[verifier::external_type_specification]
pub struct ExAggregationSlot(AggregationSlot);

pub assume_specification[ AggregationSlot::new ](
    kind: AggregationKind,
    column: usize,
    output_type: DataType,
) -> (slot: AggregationSlot)
    ensures
        slot == (AggregationSlot { kind, column, output_type }),
;

/// The function that `slot` computes over columns of these types.
pub open spec fn function_of(slot: AggregationSlot, types: Seq<Type>) -> AggregateFunction {
    let argument = Expression::Column(slot.column as int);
    match slot.kind {
        AggregationKind::CountStar => AggregateFunction::CountStar,
        AggregationKind::Count => AggregateFunction::Count(argument),
        AggregationKind::Sum => sum_of_column(slot.column as int, types),
        AggregationKind::Min => AggregateFunction::Min(argument),
        AggregationKind::Max => AggregateFunction::Max(argument),
        AggregationKind::First => AggregateFunction::First(argument),
        AggregationKind::AnyValue => AggregateFunction::AnyValue(argument),
    }
}

pub open spec fn sum_of_column(column: int, types: Seq<Type>) -> AggregateFunction {
    let argument = Expression::Column(column);
    match types[column] {
        Type::Float64 => AggregateFunction::SumOfFloats(argument),
        // Floats of 32 bits are added up as ones of 64.
        Type::Float32 => AggregateFunction::SumOfFloats(
            Expression::Cast { input: Box::new(argument), target: NumberType::Double },
        ),
        Type::Decimal { scale, .. } => AggregateFunction::SumOfDecimals {
            argument,
            scale: scale as int,
        },
        _ => AggregateFunction::Sum(argument),
    }
}

/// Whether dispatch can return the results of `slot` as the type that it asks for. `is_wide` is
/// whether it keeps them in 128 bits instead of 64.
pub open spec fn can_return_type(slot: AggregationSlot, types: Seq<Type>, is_wide: bool) -> bool {
    let returned = pivot_type(slot.output_type);
    match slot.kind {
        AggregationKind::CountStar | AggregationKind::Count => returned is Int64,
        AggregationKind::Sum => match types[slot.column as int] {
            Type::Float32 | Type::Float64 => returned is Float64,
            Type::Decimal { scale, .. } => is_wide && returned == Type::Decimal {
                precision: 38,
                scale,
            },
            column_type => is_integer(column_type) && (returned is Int128 || !is_wide
                && returned is Int64),
        },
        AggregationKind::Min
        | AggregationKind::Max
        | AggregationKind::First
        | AggregationKind::AnyValue => returned == types[slot.column as int],
    }
}

/// Whether the sum of any of the values in `column` is closer to zero than `bound`.
pub open spec fn sums_are_below(rows: Rows, column: int, bound: int) -> bool {
    exists|farthest: int| #[trigger]
        no_value_is_farther(rows, column, farthest) && farthest * rows.len() < bound
}

/// Whether no value in `column` is farther from zero than `farthest`. Those of decimals are their
/// digits.
pub open spec fn no_value_is_farther(rows: Rows, column: int, farthest: int) -> bool {
    forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> -farthest <= find_summand(row[column]) <= farthest
}

/// Whether a sum of the column has room in 64 or 128 bits. Integers of up to 64 bits always
/// have room in 128.
pub open spec fn sums_have_room(
    rows: Rows,
    column: int,
    column_type: Type,
    is_wide: bool,
) -> bool {
    ||| is_float(column_type)
    ||| is_wide && is_integer(column_type) && !(column_type is Int128)
    ||| is_wide && sums_are_below(rows, column, pow(10, 38))
    ||| !is_wide && sums_are_below(rows, column, i64::MAX + 1)
}

/// One function that dispatch was compiled for.
pub ghost struct CompiledFunction {
    pub kind: AggregationKind,
    /// The type whose integers it reads. None if it does not read the values of the column.
    pub reads: Option<Type>,
    pub is_wide: bool,
}

impl CompiledFunction {
    pub open spec fn can_compute(self, slot: AggregationSlot, types: Seq<Type>) -> bool {
        &&& slot.kind == self.kind
        &&& !(slot.kind is CountStar) ==> slot.column < types.len()
        &&& self.reads matches Some(read) ==> has_same_integers(types[slot.column as int], read)
    }
}

/// How the values of a group are kept, and which functions they can be of.
pub ghost enum KeptValues {
    Nothing,
    Compiled { functions: Seq<CompiledFunction>, can_have_nulls: Option<bool> },
    /// It is faster if it `only_adds_up`, which counts and sums can, but not those of floats.
    Dynamic { is_wide: bool, only_adds_up: bool, can_have_nulls: Option<bool> },
}

impl KeptValues {
    /// Whether the columns that the functions read can have a NULL, if that is known.
    pub open spec fn can_have_nulls(self) -> Option<bool> {
        match self {
            KeptValues::Nothing => Some(false),
            KeptValues::Compiled { can_have_nulls, .. } => can_have_nulls,
            KeptValues::Dynamic { can_have_nulls, .. } => can_have_nulls,
        }
    }

    /// Whether the results of function `i` are kept in 128 bits instead of 64.
    pub open spec fn is_wide(self, i: int) -> bool {
        match self {
            KeptValues::Nothing => false,
            KeptValues::Compiled { functions, .. } => functions[i].is_wide,
            KeptValues::Dynamic { is_wide, .. } => is_wide,
        }
    }

    pub open spec fn can_compute(self, slots: Seq<AggregationSlot>, types: Seq<Type>) -> bool {
        &&& self.can_have_nulls() is Some
        &&& match self {
            KeptValues::Nothing => slots.len() == 0,
            KeptValues::Compiled { functions, .. } => {
                &&& slots.len() == functions.len()
                &&& forall|i: int|
                    0 <= i < slots.len() ==> functions[i].can_compute(#[trigger] slots[i], types)
            },
            // It has a bit of a `u64` for each function, to say whether it has read a value.
            KeptValues::Dynamic { is_wide, only_adds_up, .. } => {
                &&& 0 < slots.len() <= 64
                &&& forall|i: int|
                    0 <= i < slots.len() ==> can_look_up(
                        #[trigger] slots[i],
                        types,
                        is_wide,
                        only_adds_up,
                    )
            },
        }
        &&& forall|i: int|
            0 <= i < slots.len() ==> can_return_type(#[trigger] slots[i], types, self.is_wide(i))
    }

    /// Whether `rows` only have values that function `i` can read, and results that fit.
    pub open spec fn can_hold(
        self,
        i: int,
        slot: AggregationSlot,
        types: Seq<Type>,
        rows: Rows,
    ) -> bool {
        &&& {
            ||| self.can_have_nulls() == Some(true)
            ||| slot.kind is CountStar
            ||| forall|row: Row| #[trigger]
                rows.count(row) > 0 ==> row[slot.column as int] != Value::Null
        }
        &&& slot.kind is Sum ==> sums_have_room(
            rows,
            slot.column as int,
            types[slot.column as int],
            self.is_wide(i),
        )
    }

    /// Whether dispatch can tell which groups have the largest results of `slot`. It keeps some
    /// value for a result that is NULL, and texts and floats not as integers in their order.
    pub open spec fn can_find_largest(self, slot: AggregationSlot, types: Seq<Type>) -> bool {
        match slot.kind {
            AggregationKind::CountStar | AggregationKind::Count => true,
            AggregationKind::Sum | AggregationKind::Min | AggregationKind::Max => {
                let column_type = types[slot.column as int];
                &&& self.can_have_nulls() == Some(false)
                &&& !(is_float(column_type) || column_type is Utf8)
            },
            AggregationKind::First | AggregationKind::AnyValue => false,
        }
    }
}

/// Whether `Dynamic` has the function of `slot` for its column. Others have to be cast.
pub open spec fn can_look_up(
    slot: AggregationSlot,
    types: Seq<Type>,
    is_wide: bool,
    only_adds_up: bool,
) -> bool {
    let column_type = types[slot.column as int];
    &&& !(slot.kind is CountStar) ==> slot.column < types.len()
    &&& match slot.kind {
        AggregationKind::CountStar | AggregationKind::Count => true,
        AggregationKind::Sum => {
            &&& is_known_number(column_type)
            &&& is_float(column_type) ==> !only_adds_up
            &&& is_wide || fits_64_bits(column_type)
        },
        AggregationKind::Min | AggregationKind::Max => {
            &&& is_known_number(column_type) || is_time(column_type) || column_type is Utf8
            &&& !only_adds_up
            &&& is_wide || fits_64_bits(column_type)
        },
        AggregationKind::First | AggregationKind::AnyValue => {
            &&& {
                ||| is_known_number(column_type)
                ||| is_time(column_type)
                ||| column_type is Utf8
                ||| column_type is Boolean
            }
            &&& !only_adds_up
            &&& is_wide || fits_64_bits(column_type)
        },
    }
}

/// The numbers that `Dynamic` can read.
pub open spec fn is_known_number(column_type: Type) -> bool {
    match column_type {
        Type::Int16
        | Type::Int32
        | Type::Int64
        | Type::UInt16
        | Type::Int128
        | Type::Decimal { .. }
        | Type::Float32
        | Type::Float64 => true,
        _ => false,
    }
}

pub open spec fn is_time(column_type: Type) -> bool {
    column_type is Date || column_type is Timestamp || column_type is TimestampTz
}

/// Whether `Dynamic` can keep any value of the type in 64 bits.
pub open spec fn fits_64_bits(column_type: Type) -> bool {
    !(column_type is Int128 || column_type is Utf8 || column_type is Decimal
        && !is_narrow_decimal(column_type))
}

#[verifier::external_trait_specification]
#[verifier::external_trait_private_bound(dispatch::operations::unary::group::values::StoredValue)]
pub trait ExAggregationValue {
    type ExternalTraitSpecificationFor: AggregationValue;
}

#[verifier::external_trait_specification]
pub trait ExOpTuple: Send + Sync + 'static {
    type ExternalTraitSpecificationFor: OpTuple;
}

#[verifier::external_trait_specification]
pub trait ExSeenMask: Copy + Default + Send + Sync + 'static {
    type ExternalTraitSpecificationFor: SeenMask;
}

#[verifier::external_type_specification]
pub struct ExNoSeenMask(NoSeenMask);

#[verifier::external_trait_specification]
pub trait ExCell: Copy + Default + Send + Sync + 'static {
    type ExternalTraitSpecificationFor: Cell;
}

#[verifier::external_trait_specification]
pub trait ExIntCell: Cell + Ord + std::ops::Add<Output = Self> + From<i64> + Into<i128> {
    type ExternalTraitSpecificationFor: IntCell;
}

#[verifier::external_trait_specification]
pub trait ExStringCell: Cell {
    type ExternalTraitSpecificationFor: StringCell;
}

#[verifier::external_trait_specification]
pub trait ExF64Cell: Cell {
    type ExternalTraitSpecificationFor: F64Cell;
}

#[verifier::external_trait_specification]
pub trait ExWideCell: Cell {
    type ExternalTraitSpecificationFor: WideCell;
}

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDistinct(Distinct);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(Functions)]
#[verifier::reject_recursive_types(S)]
pub struct ExCompiled<Functions: OpTuple, S: SeenMask>(Compiled<Functions, S>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(A)]
#[verifier::reject_recursive_types(S)]
pub struct ExDynamic<
    A: IntCell + StringCell + F64Cell + WideCell,
    const ONLY_ADDITIVE: bool,
    S: SeenMask,
>(Dynamic<A, ONLY_ADDITIVE, S>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(R)]
#[verifier::reject_recursive_types(F)]
pub struct ExPair<R, F>(Pair<R, F>);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExNoRead(NoRead);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExValidRead(ValidRead);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExIntRead<T>(IntRead<T>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(A)]
pub struct ExCount<A>(Count<A>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(A)]
pub struct ExSum<A>(Sum<A>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(A)]
pub struct ExMin<A>(Min<A>);

#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(A)]
pub struct ExMax<A>(Max<A>);

/// Which function dispatch is compiled for with a [`Pair`], like `SumSlot<Int32Type>`.
pub trait CompiledPair {
    spec fn compiled_function() -> CompiledFunction;
}

impl CompiledPair for Pair<NoRead, Count<i64>> {
    open spec fn compiled_function() -> CompiledFunction {
        CompiledFunction { kind: AggregationKind::CountStar, reads: None, is_wide: false }
    }
}

impl CompiledPair for Pair<ValidRead, Count<i64>> {
    open spec fn compiled_function() -> CompiledFunction {
        CompiledFunction { kind: AggregationKind::Count, reads: None, is_wide: false }
    }
}

impl<T: ArrowInteger> CompiledPair for Pair<IntRead<T>, Sum<i64>> {
    open spec fn compiled_function() -> CompiledFunction {
        let reads = Some(T::column_type());
        CompiledFunction { kind: AggregationKind::Sum, reads, is_wide: false }
    }
}

impl<T: ArrowInteger> CompiledPair for Pair<IntRead<T>, Sum<i128>> {
    open spec fn compiled_function() -> CompiledFunction {
        let reads = Some(T::column_type());
        CompiledFunction { kind: AggregationKind::Sum, reads, is_wide: true }
    }
}

impl<T: ArrowInteger> CompiledPair for Pair<IntRead<T>, Min<i64>> {
    open spec fn compiled_function() -> CompiledFunction {
        let reads = Some(T::column_type());
        CompiledFunction { kind: AggregationKind::Min, reads, is_wide: false }
    }
}

impl<T: ArrowInteger> CompiledPair for Pair<IntRead<T>, Max<i64>> {
    open spec fn compiled_function() -> CompiledFunction {
        let reads = Some(T::column_type());
        CompiledFunction { kind: AggregationKind::Max, reads, is_wide: false }
    }
}

pub trait CompiledPairs {
    spec fn compiled_functions() -> Seq<CompiledFunction>;
}

/// Whether the columns that are read can have a NULL, for a mask of dispatch. It is faster if
/// not. Nothing says it for another mask, which could forget that it has read a value.
pub uninterp spec fn allows_nulls<S>() -> Option<bool>;

pub broadcast axiom fn no_mask_allows_no_nulls()
    ensures
        #[trigger] allows_nulls::<NoSeenMask>() == Some(false),
;

pub broadcast axiom fn mask_allows_nulls()
    ensures
        #[trigger] allows_nulls::<u8>() == Some(true),
;

/// How `Values` keeps the values of a group. Nothing says it for a type that is not from
/// dispatch.
pub uninterp spec fn kept_values<Values: ?Sized>() -> KeptValues;

/// A proof that uses a `Compiled` has to call this. Verus cannot find out on its own that
/// dispatch has the functions of `Pairs`.
pub axiom fn compiled_keeps_its_functions<Pairs: OpTuple + CompiledPairs, S: SeenMask>()
    ensures
        kept_values::<Compiled<Pairs, S>>() == (KeptValues::Compiled {
            functions: Pairs::compiled_functions(),
            can_have_nulls: allows_nulls::<S>(),
        }),
;

pub broadcast axiom fn dynamic_keeps_64_bits<const ONLY_ADDS_UP: bool, S: SeenMask>()
    ensures
        #[trigger] kept_values::<Dynamic<i64, ONLY_ADDS_UP, S>>() == (KeptValues::Dynamic {
            is_wide: false,
            only_adds_up: ONLY_ADDS_UP,
            can_have_nulls: allows_nulls::<S>(),
        }),
;

pub broadcast axiom fn dynamic_keeps_128_bits<const ONLY_ADDS_UP: bool, S: SeenMask>()
    ensures
        #[trigger] kept_values::<Dynamic<i128, ONLY_ADDS_UP, S>>() == (KeptValues::Dynamic {
            is_wide: true,
            only_adds_up: ONLY_ADDS_UP,
            can_have_nulls: allows_nulls::<S>(),
        }),
;

pub broadcast axiom fn distinct_keeps_nothing()
    ensures
        #[trigger] kept_values::<Distinct>() == KeptValues::Nothing,
;

} // verus!
/// The functions of a tuple of pairs.
macro_rules! list_compiled_functions {
    ($(($($pair:ident),+),)*) => {
        $(verus! {

        impl<$($pair: CompiledPair),+> CompiledPairs for ($($pair,)+) {
            open spec fn compiled_functions() -> Seq<CompiledFunction> {
                seq![$($pair::compiled_function()),+]
            }
        }

        } // verus!
        )*
    };
}

list_compiled_functions! {
    (A),
    (A, B),
    (A, B, C),
    (A, B, C, D),
    (A, B, C, D, E),
    (A, B, C, D, E, F),
}
