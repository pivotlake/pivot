//! Pivot's own joins, for a chain to use like any other operator.
//!
//! A join has two inputs. It first keeps all rows of the build input in memory. Then it looks up
//! each row of the probe input in them, so the build input should be the smaller one.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValues, has_columns, pick_columns};
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::sends_types;
#[cfg(verus_only)]
use crate::pipeline::column_type::{has_order, is_float};
#[cfg(verus_only)]
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::verified_operator::OperatorError;
#[cfg(verus_only)]
use crate::query::rows_of_workers;
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::join::{anti_join, left_join, mark_join, product, semi_join};
#[cfg(verus_only)]
use crate::sql::operator::{filter, passes_all, project};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(not(verus_only))]
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch};
#[cfg(not(verus_only))]
use arrow_schema::{DataType, Field};
#[cfg(not(verus_only))]
use dispatch::{JoinResidualFn, JoinResidualSpec, JoinSpec, RangeCompare, RangeJoinSpec};
use planner::types::Type;
#[cfg(not(verus_only))]
use planner::types::physical_arrow_type;
#[cfg(not(verus_only))]
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Which rows a join sends. A probe and a build row match if their keys are equal and they pass
/// the other conditions of the join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    /// The pairs of rows that match.
    Inner,
    /// `probe LEFT JOIN build`: also the probe rows without a match, with NULL for the build
    /// columns.
    ProbeOuter,
    /// `build LEFT JOIN probe`: also the build rows without a match, with NULL for the probe
    /// columns.
    BuildOuter,
    /// The probe rows with a match.
    ProbeSemi,
    /// The build rows with a match.
    BuildSemi,
    /// The probe rows without a match.
    ProbeAnti,
    /// The build rows without a match.
    BuildAnti,
    /// All probe rows, with the value of `key IN (SELECT key FROM build)` in a column at the end.
    ProbeMark,
}

impl JoinKind {
    /// Whether the build columns come first in a pair of rows. SQL defines a join for its left
    /// input, which is the build input for these.
    pub open spec fn is_build_first(self) -> bool {
        self is BuildOuter || self is BuildSemi || self is BuildAnti
    }

    /// The pair of a probe and a build row that conditions are evaluated on.
    pub open spec fn pair_rows(self, probe_row: Row, build_row: Row) -> Row {
        if self.is_build_first() {
            build_row + probe_row
        } else {
            probe_row + build_row
        }
    }

    pub open spec fn can_send_columns(self, probe: JoinInput, build: JoinInput) -> bool {
        &&& self is BuildSemi || self is BuildAnti ==> probe.output.len() == 0
        &&& self is ProbeSemi || self is ProbeAnti || self is ProbeMark ==> build.output.len() == 0
        &&& probe.output.len() + build.output.len() > 0
    }
}

/// What a join reads from one of its inputs.
pub struct JoinInput {
    /// The types of all columns of the input.
    pub column_types: Vec<Type>,
    /// The columns that are compared with those of the other input: the first of them with the
    /// first of the other input, and so on.
    pub keys: Vec<usize>,
    /// The columns that the join sends. Those of the probe input come before those of the build
    /// input.
    pub output: Vec<usize>,
}

impl JoinInput {
    pub open spec fn can_be_read(self) -> bool {
        &&& has_columns(self.column_types@, self.keys@)
        &&& has_columns(self.column_types@, self.output@)
        &&& !pick_columns(self.column_types@, self.output@).contains(Type::Variant)
    }

    pub open spec fn key_type(self, i: int) -> Type {
        self.column_types[self.keys[i] as int]
    }
}

pub open spec fn have_same_keys(probe: JoinInput, build: JoinInput) -> bool {
    &&& probe.keys.len() == build.keys.len() > 0
    &&& forall|i: int|
        0 <= i < probe.keys.len() ==> #[trigger] probe.key_type(i) == build.key_type(i)
}

/// Whether pivot can look up values of the type.
pub open spec fn can_be_looked_up(key_type: Type) -> bool {
    has_order(key_type) && !(key_type is Boolean || is_float(key_type))
}

/// Whether pivot can find the values of the type that are less or greater than another one.
pub open spec fn has_ranges(key_type: Type) -> bool {
    has_order(key_type) && !(key_type is Boolean || key_type is Utf8)
}

/// The comparisons of the keys, for a pair of rows.
pub open spec fn compare_keys(
    kind: JoinKind,
    probe: JoinInput,
    compare_type: CompareType,
    build: JoinInput,
) -> Seq<Expression> {
    Seq::new(
        probe.keys@.len(),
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
    if kind.is_build_first() {
        build.column_types.len() as int
    } else {
        0
    }
}

pub open spec fn first_build_column(kind: JoinKind, probe: JoinInput) -> int {
    if kind.is_build_first() {
        0
    } else {
        probe.column_types.len() as int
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
            build.column_types@.len(),
        ),
        JoinKind::BuildOuter => left_join(
            build_rows,
            probe_rows,
            conditions,
            probe.column_types@.len(),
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
    let columns = probe.output@.map_values(
        |column: usize| Expression::Column(first_probe_column + column),
    ) + build.output@.map_values(|column: usize| Expression::Column(first_build_column + column));
    if kind is ProbeMark {
        columns.push(Expression::Column(probe.column_types.len() as int))
    } else {
        columns
    }
}

pub open spec fn output_types(kind: JoinKind, probe: JoinInput, build: JoinInput) -> Seq<
    Type,
> {
    let types = pick_columns(probe.column_types@, probe.output@) + pick_columns(
        build.column_types@,
        build.output@,
    );
    if kind is ProbeMark {
        types.push(Type::Boolean)
    } else {
        types
    }
}

/// Whether `joined` is a join of what `probe_chain` and `build_chain` send, where rows match if
/// they pass all `conditions`. It sends nothing before it has all rows of the build input.
pub open spec fn sends_join(
    joined: Chain<RecordBatch>,
    kind: JoinKind,
    (probe_chain, probe): (Chain<RecordBatch>, JoinInput),
    (build_chain, build): (Chain<RecordBatch>, JoinInput),
    conditions: Seq<Expression>,
) -> bool {
    &&& joined.worker_count() == probe_chain.worker_count()
    &&& sends_types(joined, output_types(kind, probe, build))
    &&& forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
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
    /// Whether a pair matches. It has the columns that the [`PairCondition`] lists.
    spec fn accepts(&self, pair: Row) -> bool;

    /// The types of these columns.
    spec fn column_types(&self) -> Seq<Type>;

    /// The value of the condition for each of `pairs`: true for those that match, and false or
    /// NULL for the others. If it fails, so does the query.
    fn evaluate(&mut self, pairs: &RecordBatch) -> (results: Result<ArrayRef, OperatorError>)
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

/// What pairs of rows have to pass besides having equal keys.
pub struct PairCondition<F> {
    /// Creates the filter of each worker, on that worker.
    pub create: F,
    /// The columns that the filter reads: these of the probe row, and then these of the build
    /// row.
    pub probe_columns: Vec<usize>,
    pub build_columns: Vec<usize>,
}

impl<F> PairCondition<F> {
    /// Whether the filters accept the pairs that pass `conditions`, which can read all columns of
    /// a pair of rows.
    #[verifier::prophetic]
    pub open spec fn is_filter_for<P: PairFilter>(
        self,
        conditions: Seq<Expression>,
        kind: JoinKind,
        probe: JoinInput,
        build: JoinInput,
    ) -> bool where F: Fn() -> P {
        &&& has_columns(probe.column_types@, self.probe_columns@)
        &&& has_columns(build.column_types@, self.build_columns@)
        &&& self.create.requires(())
        &&& forall|filter: P| #[trigger]
            self.create.ensures((), filter) ==> filter.column_types() == pick_columns(
                probe.column_types@,
                self.probe_columns@,
            ) + pick_columns(build.column_types@, self.build_columns@)
        &&& forall|filter: P, probe_row: Row, build_row: Row|
            #![trigger self.create.ensures((), filter), kind.pair_rows(probe_row, build_row)]
            self.create.ensures((), filter) && probe_row.len() == probe.column_types.len()
                && build_row.len() == build.column_types.len() ==> filter.accepts(
                pick_columns(probe_row, self.probe_columns@) + pick_columns(
                    build_row,
                    self.build_columns@,
                ),
            ) == passes_all(conditions, kind.pair_rows(probe_row, build_row))
    }
}

impl Chain<RecordBatch> {
    /// Adds a join with `build_chain` on equal keys. This chain is the probe input.
    #[verifier::external_body]
    pub fn join(
        self,
        build_chain: Chain<RecordBatch>,
        kind: JoinKind,
        probe: JoinInput,
        build: JoinInput,
    ) -> (joined: Chain<RecordBatch>)
        requires
            build_chain.worker_count() == self.worker_count(),
            sends_types(self, probe.column_types@),
            sends_types(build_chain, build.column_types@),
            can_join(kind, probe, build),
        ensures
            sends_join(
                joined,
                kind,
                (self, probe),
                (build_chain, build),
                compare_keys(kind, probe, CompareType::Equal, build),
            ),
    {
        trusted_body!(join_on_dispatch(self, build_chain, kind, probe, build, None))
    }

    /// Adds a join with `build_chain` on equal keys and another condition. This chain is the
    /// probe input.
    #[verifier::external_body]
    pub fn join_with_condition<P: PairFilter + Send + 'static, F: Fn() -> P + Send + Sync + 'static>(
        self,
        build_chain: Chain<RecordBatch>,
        kind: JoinKind,
        probe: JoinInput,
        build: JoinInput,
        condition: PairCondition<F>,
    ) -> (joined: Chain<RecordBatch>)
        requires
            build_chain.worker_count() == self.worker_count(),
            sends_types(self, probe.column_types@),
            sends_types(build_chain, build.column_types@),
            can_join(kind, probe, build),
            !(kind is ProbeMark),
            exists|conditions: Seq<Expression>| #[trigger]
                condition.is_filter_for::<P>(conditions, kind, probe, build),
        ensures
            forall|conditions: Seq<Expression>| #[trigger]
                condition.is_filter_for::<P>(conditions, kind, probe, build) ==> sends_join(
                    joined,
                    kind,
                    (self, probe),
                    (build_chain, build),
                    compare_keys(kind, probe, CompareType::Equal, build) + conditions,
                ),
    {
        trusted_body!({
            let condition = filter_on_dispatch(condition);
            join_on_dispatch(self, build_chain, kind, probe, build, Some(condition))
        })
    }

    /// Adds a join with `build_chain`, where a probe key has to be less or greater than a build
    /// key: `probe key < build key` for `CompareType::Less`. This chain is the probe input.
    #[verifier::external_body]
    pub fn range_join(
        self,
        build_chain: Chain<RecordBatch>,
        probe: JoinInput,
        compare_type: CompareType,
        build: JoinInput,
    ) -> (joined: Chain<RecordBatch>)
        requires
            build_chain.worker_count() == self.worker_count(),
            sends_types(self, probe.column_types@),
            sends_types(build_chain, build.column_types@),
            probe.can_be_read() && build.can_be_read(),
            JoinKind::Inner.can_send_columns(probe, build),
            have_same_keys(probe, build),
            probe.keys.len() == 1,
            has_ranges(probe.key_type(0)),
            !(compare_type is Equal || compare_type is NotEqual),
        ensures
            sends_join(
                joined,
                JoinKind::Inner,
                (self, probe),
                (build_chain, build),
                compare_keys(JoinKind::Inner, probe, compare_type, build),
            ),
    {
        trusted_body!({
            let compare = match compare_type {
                CompareType::Less => RangeCompare::Less,
                CompareType::LessEqual => RangeCompare::LessEq,
                CompareType::Greater => RangeCompare::Greater,
                CompareType::GreaterEqual => RangeCompare::GreaterEq,
                CompareType::Equal | CompareType::NotEqual => {
                    panic!("a range join does not find keys that are {compare_type:?}")
                },
            };
            let spec = RangeJoinSpec {
                probe_key_index: probe.keys[0],
                build_key_index: build.keys[0],
                compare,
                probe_fields: probe.create_output_fields("probe"),
                build_fields: build.create_output_fields("build"),
                probe_output_indices: probe.output,
                build_output_indices: build.output,
            };
            let key_type = physical_arrow_type(&probe.column_types[probe.keys[0]]);
            let build_batches = Chain::into_batches(build_chain);
            Chain::from_batches(Chain::into_batches(self).range_join(build_batches, &key_type, spec))
        })
    }
}

/// Whether pivot can join the inputs on equal keys.
pub open spec fn can_join(kind: JoinKind, probe: JoinInput, build: JoinInput) -> bool {
    &&& probe.can_be_read() && build.can_be_read()
    &&& kind.can_send_columns(probe, build)
    &&& have_same_keys(probe, build)
    &&& forall|i: int| 0 <= i < probe.keys.len() ==> can_be_looked_up(#[trigger] probe.key_type(i))
    &&& kind is ProbeMark ==> probe.keys.len() == 1
}

} // verus!

#[cfg(not(verus_only))]
impl JoinInput {
    fn list_key_types(&self) -> Vec<DataType> {
        let keys = self.keys.iter();
        keys.map(|&key| physical_arrow_type(&self.column_types[key]))
            .collect()
    }

    fn create_output_fields(&self, input_name: &str) -> Vec<Field> {
        let columns = self.output.iter().enumerate();
        let fields = columns.map(|(i, &column)| {
            let data_type = physical_arrow_type(&self.column_types[column]);
            Field::new(format!("{input_name}_{i}"), data_type, true)
        });
        fields.collect()
    }
}

#[cfg(not(verus_only))]
fn join_on_dispatch(
    probe_chain: Chain<RecordBatch>,
    build_chain: Chain<RecordBatch>,
    kind: JoinKind,
    probe: JoinInput,
    build: JoinInput,
    condition: Option<JoinResidualSpec>,
) -> Chain<RecordBatch> {
    let key_types = probe.list_key_types();
    let spec = JoinSpec {
        kind: kind.into(),
        probe_fields: probe.create_output_fields("probe"),
        build_fields: build.create_output_fields("build"),
        probe_key_indices: probe.keys,
        build_key_indices: build.keys,
        probe_output_indices: probe.output,
        build_output_indices: build.output,
        residual_filters: condition,
        build_filters: Vec::new(),
    };
    let build_batches = Chain::into_batches(build_chain);
    Chain::from_batches(Chain::into_batches(probe_chain).join(build_batches, &key_types, spec))
}

#[cfg(not(verus_only))]
fn filter_on_dispatch<P, F>(condition: PairCondition<F>) -> JoinResidualSpec
where
    P: PairFilter + Send + 'static,
    F: Fn() -> P + Send + Sync + 'static,
{
    let PairCondition {
        create,
        probe_columns,
        build_columns,
    } = condition;
    let create_evaluator = move || -> JoinResidualFn {
        let mut filter = create();
        Box::new(move |pairs: &RecordBatch| {
            let results = filter.evaluate(pairs);
            // An evaluator cannot return an error. Those of pivot panic as well.
            let results = results.unwrap_or_else(|error| panic!("{error}"));
            results.as_boolean().clone()
        })
    };
    JoinResidualSpec::new(Arc::new(create_evaluator), probe_columns, build_columns)
}

#[cfg(not(verus_only))]
impl From<JoinKind> for dispatch::JoinKind {
    fn from(kind: JoinKind) -> Self {
        match kind {
            JoinKind::Inner => Self::Inner,
            JoinKind::ProbeOuter => Self::ProbeOuter,
            JoinKind::BuildOuter => Self::BuildOuter,
            JoinKind::ProbeSemi => Self::ProbeSemi,
            JoinKind::BuildSemi => Self::BuildSemi,
            JoinKind::ProbeAnti => Self::ProbeAnti,
            JoinKind::BuildAnti => Self::BuildAnti,
            JoinKind::ProbeMark => Self::ProbeMark,
        }
    }
}
