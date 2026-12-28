//! What dispatch promises about its joins.
//!
//! A join has two inputs. It first keeps all rows of the build input in memory. Then it looks up
//! each row of the probe input in them, so the build input should be the smaller one.

#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, ColumnValues, has_columns, pick_columns};
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::column_type::{field_types, has_order, is_float, pivot_type};
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
#[cfg(verus_only)]
use crate::pipeline::slots::{KeySetSlot, ValueSlot};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::{Expression, compare};
#[cfg(verus_only)]
use crate::sql::join::{anti_join, left_join, mark_join, product, semi_join};
#[cfg(verus_only)]
use crate::sql::operator::{filter, passes_all, project};
use crate::sql::value::Row;
#[cfg(verus_only)]
use crate::sql::value::{Rows, Value};
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch};
#[cfg(verus_only)]
use arrow_schema::DataType;
#[cfg(verus_only)]
use dispatch::RecordBatchOperatorSpec;
use dispatch::{
    JoinBuildFilter, JoinKind, JoinResidualFn, JoinResidualSpec, JoinSpec, RangeCompare,
    RangeJoinSpec, UnaryError,
};
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Which rows a join sends. A probe and a build row match if their keys are equal and they pass
/// the residual filter of the join.
///
/// - `Inner`: the pairs of rows that match.
/// - `ProbeOuter`: `probe LEFT JOIN build`, so also the probe rows without a match, with NULL for
///   the build columns.
/// - `BuildOuter`: the same for the build rows.
/// - `ProbeSemi` and `BuildSemi`: the rows of one input that have a match.
/// - `ProbeAnti` and `BuildAnti`: the rows of one input that have none.
/// - `ProbeMark`: all probe rows, with the value of `key IN (SELECT key FROM build)` in a column
///   at the end.
#[verifier::external_type_specification]
pub struct ExJoinKind(JoinKind);

#[verifier::external_type_specification]
pub struct ExJoinSpec(JoinSpec);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExJoinResidualSpec(JoinResidualSpec);

/// What a join publishes about a column of its build input, once it has all rows of that: the
/// smallest value, the largest, and all of them as a set.
#[verifier::external_type_specification]
pub struct ExJoinBuildFilter(JoinBuildFilter);

#[verifier::external_type_specification]
pub struct ExRangeCompare(RangeCompare);

#[verifier::external_type_specification]
pub struct ExRangeJoinSpec(RangeJoinSpec);

/// What a join reads from one of its inputs.
pub ghost struct JoinInput {
    /// The types of all columns of the input.
    pub types: Seq<Type>,
    /// The columns that are compared with those of the other input: the first of them with the
    /// first of the other input, and so on.
    pub keys: Seq<usize>,
    /// The columns that the join sends. Those of the probe input come before those of the build
    /// input.
    pub output: Seq<usize>,
}

impl JoinInput {
    pub open spec fn can_be_read(self) -> bool {
        &&& has_columns(self.types, self.keys)
        &&& has_columns(self.types, self.output)
    }

    pub open spec fn output_types(self) -> Seq<Type> {
        pick_columns(self.types, self.output)
    }

    pub open spec fn key_type(self, i: int) -> Type {
        self.types[self.keys[i] as int]
    }
}

/// Whether the build columns come first in a pair of rows. SQL defines a join for its left input,
/// which is the build input for these.
pub open spec fn is_build_first(kind: JoinKind) -> bool {
    kind is BuildOuter || kind is BuildSemi || kind is BuildAnti
}

/// The pair of a probe and a build row that conditions are evaluated on.
pub open spec fn pair_rows(kind: JoinKind, probe_row: Row, build_row: Row) -> Row {
    if is_build_first(kind) {
        build_row + probe_row
    } else {
        probe_row + build_row
    }
}

pub open spec fn can_send_columns(kind: JoinKind, probe: JoinInput, build: JoinInput) -> bool {
    &&& kind is BuildSemi || kind is BuildAnti ==> probe.output.len() == 0
    &&& kind is ProbeSemi || kind is ProbeAnti || kind is ProbeMark ==> build.output.len() == 0
    &&& probe.output.len() + build.output.len() > 0
}

pub open spec fn have_same_keys(probe: JoinInput, build: JoinInput) -> bool {
    &&& probe.keys.len() == build.keys.len() > 0
    &&& forall|i: int|
        0 <= i < probe.keys.len() ==> #[trigger] probe.key_type(i) == build.key_type(i)
}

/// Whether pivot can look up values of the type.
pub open spec fn can_be_looked_up(key_type: Type) -> bool {
    has_order(key_type) && !(key_type is Boolean || is_float(key_type) || key_type is Binary)
}

/// Whether pivot can find the values of the type that are less or greater than another one.
pub open spec fn has_ranges(key_type: Type) -> bool {
    has_order(key_type) && match key_type {
        Type::Boolean | Type::Utf8 | Type::Binary | Type::Time => false,
        _ => true,
    }
}

/// The comparisons of the keys, for a pair of rows.
pub open spec fn compare_keys(
    kind: JoinKind,
    probe: JoinInput,
    compare_type: CompareType,
    build: JoinInput,
) -> Seq<Expression> {
    Seq::new(
        probe.keys.len(),
        |i: int|
            Expression::Compare {
                left: Box::new(
                    Expression::Column(first_probe_column(kind, build) + probe.keys[i]),
                ),
                compare_type,
                right: Box::new(
                    Expression::Column(first_build_column(kind, probe) + build.keys[i]),
                ),
            },
    )
}

/// Where the columns of the probe row start in a pair of rows.
pub open spec fn first_probe_column(kind: JoinKind, build: JoinInput) -> int {
    if is_build_first(kind) {
        build.types.len() as int
    } else {
        0
    }
}

pub open spec fn first_build_column(kind: JoinKind, probe: JoinInput) -> int {
    if is_build_first(kind) {
        0
    } else {
        probe.types.len() as int
    }
}

/// The rows of the join, with the columns that SQL gives them.
pub open spec fn join_rows(
    kind: JoinKind,
    (probe, probe_rows): (JoinInput, Rows),
    (build, build_rows): (JoinInput, Rows),
    conditions: Seq<Expression>,
) -> Rows {
    match kind {
        JoinKind::Inner => filter(product(probe_rows, build_rows), conditions),
        JoinKind::ProbeOuter => left_join(
            probe_rows,
            build_rows,
            conditions,
            build.types.len(),
        ),
        JoinKind::BuildOuter => left_join(
            build_rows,
            probe_rows,
            conditions,
            probe.types.len(),
        ),
        JoinKind::ProbeSemi => semi_join(probe_rows, build_rows, conditions),
        JoinKind::BuildSemi => semi_join(build_rows, probe_rows, conditions),
        JoinKind::ProbeAnti => anti_join(probe_rows, build_rows, conditions),
        JoinKind::BuildAnti => anti_join(build_rows, probe_rows, conditions),
        JoinKind::ProbeMark => mark_join(probe_rows, build_rows, conditions[0]),
    }
}

/// The columns that the join sends, out of those that SQL gives its rows.
pub open spec fn output_columns(kind: JoinKind, probe: JoinInput, build: JoinInput) -> Seq<
    Expression,
> {
    let first_probe_column = first_probe_column(kind, build);
    let first_build_column = first_build_column(kind, probe);
    let columns = probe.output.map_values(
        |column: usize| Expression::Column(first_probe_column + column),
    ) + build.output.map_values(|column: usize| Expression::Column(first_build_column + column));
    if kind is ProbeMark {
        columns.push(Expression::Column(probe.types.len() as int))
    } else {
        columns
    }
}

pub open spec fn output_types(kind: JoinKind, probe_types: Seq<Type>, build_types: Seq<Type>) -> Seq<
    Type,
> {
    if kind is ProbeMark {
        (probe_types + build_types).push(Type::Boolean)
    } else {
        probe_types + build_types
    }
}

/// Whether what `joined` sends is a join of what `probe_chain` and `build_chain` send, where rows
/// match if they pass all `conditions`. It sends nothing before it has all rows of the build
/// input.
pub open spec fn sends_join(
    joined: RecordBatchOperatorSpec,
    kind: JoinKind,
    (probe_chain, probe): (RecordBatchOperatorSpec, JoinInput),
    (build_chain, build): (RecordBatchOperatorSpec, JoinInput),
    conditions: Seq<Expression>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        joined.can_send(sent, is_finished) ==> {
            &&& sent.len() == joined.worker_count()
            &&& {
                ||| !is_finished && rows_of_workers(sent).len() == 0
                ||| exists|probe_sent: Seq<Seq<RecordBatch>>, build_sent: Seq<Seq<RecordBatch>>|
                    {
                        &&& probe_sent.len() == build_sent.len() == joined.worker_count()
                        &&& #[trigger] probe_chain.can_send(probe_sent, is_finished)
                        &&& #[trigger] build_chain.can_send(build_sent, true)
                        &&& {
                            let probe_rows = rows_of_workers(probe_sent);
                            let build_rows = rows_of_workers(build_sent);
                            let all = project(
                                join_rows(
                                    kind,
                                    (probe, probe_rows),
                                    (build, build_rows),
                                    conditions,
                                ),
                                output_columns(kind, probe, build),
                            );
                            &&& rows_of_workers(sent).subset_of(all)
                            &&& is_finished ==> rows_of_workers(sent) == all
                        }
                    }
            }
        }
}

/// Finds out which pairs of rows with equal keys match. Each worker has its own.
pub trait PairFilter {
    /// Whether a pair matches. It has the columns that [`create_residual`] lists.
    spec fn accepts(&self, pair: Row) -> bool;

    /// The types of these columns.
    spec fn column_types(&self) -> Seq<Type>;

    /// The value of the condition for each of `pairs`: true for those that match, and false or
    /// NULL for the others. If it fails, so does the query.
    fn evaluate(&mut self, pairs: &RecordBatch) -> (results: Result<ArrayRef, UnaryError>)
        requires
            pairs.column_types() == old(self).column_types(),
            pairs.rows().len() <= MAX_NEW_ROWS,
        ensures
            final(self).column_types() == old(self).column_types(),
            forall|pair: Row| #[trigger] final(self).accepts(pair) == old(self).accepts(pair),
            results matches Ok(results) ==> {
                &&& results.column_type() is Boolean
                &&& results.values().len() == pairs.rows().len()
                &&& forall|i: int|
                    0 <= i < pairs.rows().len() ==> (#[trigger] results.values()[i]
                        == Value::Boolean(true)) == old(self).accepts(pairs.rows()[i])
            },
    ;
}

/// What a residual filter checks.
pub ghost struct PairCondition {
    /// The columns that it reads: these of the probe row, and then these of the build row.
    pub probe_columns: Seq<usize>,
    pub build_columns: Seq<usize>,
    /// The types of these columns.
    pub column_types: Seq<Type>,
    /// Whether a pair matches, which has these columns.
    pub accepts: spec_fn(Row) -> bool,
}

pub uninterp spec fn pair_condition(residual: JoinResidualSpec) -> PairCondition;

/// Has each worker check pairs with a filter of its own, which `create` returns there. All of
/// them accept the pairs that `accepts` says.
#[verifier::external_body]
pub fn create_residual<P: PairFilter + Send + 'static, F: Fn() -> P + Send + Sync + 'static>(
    create: F,
    probe_columns: Vec<usize>,
    build_columns: Vec<usize>,
    column_types: Ghost<Seq<Type>>,
    accepts: Ghost<spec_fn(Row) -> bool>,
) -> (residual: JoinResidualSpec)
    requires
        create.requires(()),
        forall|filter: P| #[trigger]
            create.ensures((), filter) ==> {
                &&& filter.column_types() == column_types@
                &&& forall|pair: Row| #[trigger] filter.accepts(pair) == accepts@(pair)
            },
    ensures
        pair_condition(residual) == (PairCondition {
            probe_columns: probe_columns@,
            build_columns: build_columns@,
            column_types: column_types@,
            accepts: accepts@,
        }),
{
    let create_evaluator = move || -> JoinResidualFn
        {
            let mut filter = create();
            Box::new(
                move |pairs: &RecordBatch|
                    {
                        let results = filter.evaluate(pairs);
                        // An evaluator cannot return an error. Those of pivot panic as well.
                        let results = results.unwrap_or_else(|error| panic!("{error}"));
                        results.as_boolean().clone()
                    },
            )
        };
    JoinResidualSpec::new(Arc::new(create_evaluator), probe_columns, build_columns)
}

/// Whether `residual` accepts the pairs that pass `conditions`, which can read all columns of a
/// pair of rows.
pub open spec fn checks_conditions(
    residual: Option<JoinResidualSpec>,
    conditions: Seq<Expression>,
    kind: JoinKind,
    probe: JoinInput,
    build: JoinInput,
) -> bool {
    match residual {
        None => conditions.len() == 0,
        Some(residual) => {
            let PairCondition { probe_columns, build_columns, column_types, accepts } =
                pair_condition(residual);
            &&& !(kind is ProbeMark)
            &&& has_columns(probe.types, probe_columns)
            &&& has_columns(build.types, build_columns)
            &&& column_types == pick_columns(probe.types, probe_columns) + pick_columns(
                build.types,
                build_columns,
            )
            &&& forall|probe_row: Row, build_row: Row|
                probe_row.len() == probe.types.len() && build_row.len() == build.types.len()
                    ==> accepts(
                    pick_columns(probe_row, probe_columns) + pick_columns(build_row, build_columns),
                ) == passes_all(conditions, #[trigger] pair_rows(kind, probe_row, build_row))
        },
    }
}

/// What a join with `spec` reads from its probe input, whose columns have `types`.
pub open spec fn probe_input(spec: JoinSpec, types: Seq<Type>) -> JoinInput {
    JoinInput {
        types,
        keys: spec.probe_key_indices@,
        output: spec.probe_output_indices@,
    }
}

pub open spec fn build_input(spec: JoinSpec, types: Seq<Type>) -> JoinInput {
    JoinInput {
        types,
        keys: spec.build_key_indices@,
        output: spec.build_output_indices@,
    }
}

/// Whether one of `rows` has `value` in `column`. NULL does not count.
pub open spec fn has_value(rows: Rows, column: int, value: Value) -> bool {
    value != Value::Null && exists|row: Row| #[trigger] rows.count(row) > 0 && row[column] == value
}

/// Whether `value` is the smallest or the largest in `column`: `compare_type` is `LessEqual` for the
/// smallest, and `GreaterEqual` for the largest.
pub open spec fn is_extreme(
    rows: Rows,
    column: int,
    compare_type: CompareType,
    value: Value,
) -> bool {
    &&& has_value(rows, column, value)
    &&& forall|other: Value| #[trigger]
        has_value(rows, column, other) ==> compare(value, compare_type, other) == Value::Boolean(
            true,
        )
}

/// Whether the slots of `filter` allow what the join publishes there.
pub open spec fn can_publish(
    filter: JoinBuildFilter,
    build_chain: RecordBatchOperatorSpec,
    types: Seq<Type>,
) -> bool {
    let JoinBuildFilter { build_column, min_slot, max_slot, key_bitset_slot } = filter;
    let column = build_column as int;
    &&& build_column < types.len()
    &&& can_be_looked_up(types[column])
    &&& min_slot.value_type() == types[column]
    &&& max_slot.value_type() == types[column]
    &&& key_bitset_slot.key_type() == types[column]
    &&& forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        build_chain.can_send(sent, true) ==> {
            let rows = rows_of_workers(sent);
            &&& forall|value: Value|
                is_extreme(rows, column, CompareType::LessEqual, value)
                    ==> #[trigger] min_slot.allows(value)
            &&& forall|value: Value|
                is_extreme(rows, column, CompareType::GreaterEqual, value)
                    ==> #[trigger] max_slot.allows(value)
            &&& forall|has_key: spec_fn(Value) -> bool|
                (forall|key: Value| #[trigger] has_key(key) == has_value(rows, column, key))
                    ==> #[trigger] key_bitset_slot.allows(has_key)
        }
}

/// Whether pivot can do the join of `spec` when the inputs have these types, and rows with equal
/// keys match if they pass `conditions`.
pub open spec fn can_join(
    spec: JoinSpec,
    key_types: Seq<DataType>,
    (probe_chain, probe_types): (RecordBatchOperatorSpec, Seq<Type>),
    (build_chain, build_types): (RecordBatchOperatorSpec, Seq<Type>),
    conditions: Seq<Expression>,
) -> bool {
    let probe = probe_input(spec, probe_types);
    let build = build_input(spec, build_types);
    &&& sends_types(probe_chain, probe_types)
    &&& sends_types(build_chain, build_types)
    &&& probe.can_be_read() && build.can_be_read()
    &&& field_types(spec.probe_fields@) == probe.output_types()
    &&& field_types(spec.build_fields@) == build.output_types()
    &&& can_send_columns(spec.kind, probe, build)
    &&& have_same_keys(probe, build)
    &&& key_types.len() == probe.keys.len()
    &&& forall|i: int|
        0 <= i < probe.keys.len() ==> {
            &&& can_be_looked_up(#[trigger] probe.key_type(i))
            &&& pivot_type(key_types[i]) == probe.key_type(i)
        }
    &&& spec.kind is ProbeMark ==> probe.keys.len() == 1
    &&& checks_conditions(spec.residual_filters, conditions, spec.kind, probe, build)
    &&& forall|i: int|
        0 <= i < spec.build_filters.len() ==> can_publish(
            #[trigger] spec.build_filters[i],
            build_chain,
            build_types,
        )
}

/// Whether `joined` sends the join of `probe_chain` with `build_chain` on equal keys.
pub open spec fn joins_on_equal_keys(
    joined: RecordBatchOperatorSpec,
    probe_chain: RecordBatchOperatorSpec,
    build_chain: RecordBatchOperatorSpec,
    key_types: Seq<DataType>,
    spec: JoinSpec,
) -> bool {
    &&& joined.worker_count() == probe_chain.worker_count()
    &&& sends_types(
        joined,
        output_types(spec.kind, field_types(spec.probe_fields@), field_types(spec.build_fields@)),
    )
    &&& forall|probe_types: Seq<Type>, build_types: Seq<Type>, conditions: Seq<Expression>|
     #[trigger]
        can_join(
            spec,
            key_types,
            (probe_chain, probe_types),
            (build_chain, build_types),
            conditions,
        ) ==> {
            let probe = probe_input(spec, probe_types);
            let build = build_input(spec, build_types);
            sends_join(
                joined,
                spec.kind,
                (probe_chain, probe),
                (build_chain, build),
                compare_keys(spec.kind, probe, CompareType::Equal, build) + conditions,
            )
        }
}

/// The columns that it sends of the build input cannot have a variant, as batches can hold those
/// in different ways. `join_normalizing_build` can send them.
pub assume_specification[ RecordBatchOperatorSpec::join ](
    probe_chain: RecordBatchOperatorSpec,
    build_chain: RecordBatchOperatorSpec,
    key_types: &[DataType],
    spec: JoinSpec,
) -> (joined: RecordBatchOperatorSpec)
    requires
        build_chain.worker_count() == probe_chain.worker_count(),
        !field_types(spec.build_fields@).contains(Type::Variant),
        exists|probe_types: Seq<Type>, build_types: Seq<Type>, conditions: Seq<Expression>|
         #[trigger]
            can_join(
                spec,
                key_types@,
                (probe_chain, probe_types),
                (build_chain, build_types),
                conditions,
            ),
    ensures
        joins_on_equal_keys(joined, probe_chain, build_chain, key_types@, spec),
;

/// The same as `join`, but it first makes all batches of the build input hold a variant in the
/// same way.
pub assume_specification[ RecordBatchOperatorSpec::join_normalizing_build ](
    probe_chain: RecordBatchOperatorSpec,
    build_chain: RecordBatchOperatorSpec,
    key_types: &[DataType],
    spec: JoinSpec,
) -> (joined: RecordBatchOperatorSpec)
    requires
        build_chain.worker_count() == probe_chain.worker_count(),
        exists|probe_types: Seq<Type>, build_types: Seq<Type>, conditions: Seq<Expression>|
         #[trigger]
            can_join(
                spec,
                key_types@,
                (probe_chain, probe_types),
                (build_chain, build_types),
                conditions,
            ),
    ensures
        joins_on_equal_keys(joined, probe_chain, build_chain, key_types@, spec),
;

/// How a range join compares a probe key with a build key.
pub open spec fn compare_type(compare: RangeCompare) -> CompareType {
    match compare {
        RangeCompare::Less => CompareType::Less,
        RangeCompare::LessEq => CompareType::LessEqual,
        RangeCompare::Greater => CompareType::Greater,
        RangeCompare::GreaterEq => CompareType::GreaterEqual,
    }
}

/// What a range join with `spec` reads from its probe input, whose columns have `types`.
pub open spec fn range_probe_input(spec: RangeJoinSpec, types: Seq<Type>) -> JoinInput {
    JoinInput { types, keys: seq![spec.probe_key_index], output: spec.probe_output_indices@ }
}

pub open spec fn range_build_input(spec: RangeJoinSpec, types: Seq<Type>) -> JoinInput {
    JoinInput { types, keys: seq![spec.build_key_index], output: spec.build_output_indices@ }
}

/// Whether pivot can do the range join of `spec` when the inputs have these types.
pub open spec fn can_join_ranges(
    spec: RangeJoinSpec,
    key_type: DataType,
    (probe_chain, probe_types): (RecordBatchOperatorSpec, Seq<Type>),
    (build_chain, build_types): (RecordBatchOperatorSpec, Seq<Type>),
) -> bool {
    let probe = range_probe_input(spec, probe_types);
    let build = range_build_input(spec, build_types);
    &&& sends_types(probe_chain, probe_types)
    &&& sends_types(build_chain, build_types)
    &&& probe.can_be_read() && build.can_be_read()
    &&& field_types(spec.probe_fields@) == probe.output_types()
    &&& field_types(spec.build_fields@) == build.output_types()
    &&& can_send_columns(JoinKind::Inner, probe, build)
    &&& have_same_keys(probe, build)
    &&& has_ranges(probe.key_type(0))
    &&& pivot_type(key_type) == probe.key_type(0)
}

/// Whether `joined` sends the join of `probe_chain` with `build_chain` where a probe key has to
/// be less or greater than a build key.
pub open spec fn joins_on_ranges(
    joined: RecordBatchOperatorSpec,
    probe_chain: RecordBatchOperatorSpec,
    build_chain: RecordBatchOperatorSpec,
    key_type: DataType,
    spec: RangeJoinSpec,
) -> bool {
    &&& joined.worker_count() == probe_chain.worker_count()
    &&& sends_types(joined, field_types(spec.probe_fields@) + field_types(spec.build_fields@))
    &&& forall|probe_types: Seq<Type>, build_types: Seq<Type>| #[trigger]
        can_join_ranges(
            spec,
            key_type,
            (probe_chain, probe_types),
            (build_chain, build_types),
        ) ==> {
            let probe = range_probe_input(spec, probe_types);
            let build = range_build_input(spec, build_types);
            sends_join(
                joined,
                JoinKind::Inner,
                (probe_chain, probe),
                (build_chain, build),
                compare_keys(JoinKind::Inner, probe, compare_type(spec.compare), build),
            )
        }
}

/// It sorts the whole build input, whose columns cannot have a variant, as batches can hold those
/// in different ways. `range_join_normalizing_build` can sort them.
pub assume_specification[ RecordBatchOperatorSpec::range_join ](
    probe_chain: RecordBatchOperatorSpec,
    build_chain: RecordBatchOperatorSpec,
    key_type: &DataType,
    spec: RangeJoinSpec,
) -> (joined: RecordBatchOperatorSpec)
    requires
        build_chain.worker_count() == probe_chain.worker_count(),
        exists|probe_types: Seq<Type>, build_types: Seq<Type>| #[trigger]
            can_join_ranges(
                spec,
                *key_type,
                (probe_chain, probe_types),
                (build_chain, build_types),
            ) && !build_types.contains(Type::Variant),
    ensures
        joins_on_ranges(joined, probe_chain, build_chain, *key_type, spec),
;

/// The same as `range_join`, but it first makes all batches of the build input hold a variant in
/// the same way.
pub assume_specification[ RecordBatchOperatorSpec::range_join_normalizing_build ](
    probe_chain: RecordBatchOperatorSpec,
    build_chain: RecordBatchOperatorSpec,
    key_type: &DataType,
    spec: RangeJoinSpec,
) -> (joined: RecordBatchOperatorSpec)
    requires
        build_chain.worker_count() == probe_chain.worker_count(),
        exists|probe_types: Seq<Type>, build_types: Seq<Type>| #[trigger]
            can_join_ranges(
                spec,
                *key_type,
                (probe_chain, probe_types),
                (build_chain, build_types),
            ),
    ensures
        joins_on_ranges(joined, probe_chain, build_chain, *key_type, spec),
;

} // verus!
