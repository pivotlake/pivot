//! pivot's own join of two chains on one column of each, with what it sends said as the join of
//! SQL: some columns of the pairs of rows that have the same value in the two columns.

use super::pair_maps::join_columns;
use arrow_array::RecordBatch;
use arrow_schema::Field;
use dispatch::{JoinKind, JoinSpec, RecordBatchOperatorSpec};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::column_type::field_types;
use sql_semantics::pipeline::join::{
    build_input, can_be_looked_up, can_join, compare_keys, join_rows, output_columns, probe_input,
    sends_join,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::operator::project;
use vstd::prelude::*;

verus! {

/// Whether two columns of a pair of rows have the same value.
pub open spec fn have_equal(left: int, right: int) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(left)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(right)),
        },
    ]
}

/// The columns of a pair that a join sends: `probe_output` of the probe row, and then
/// `build_output` of the build row, which comes after the `width` columns of the probe row.
pub open spec fn sent_columns(
    probe_output: Seq<usize>,
    width: int,
    build_output: Seq<usize>,
) -> Seq<Expression> {
    probe_output.map_values(|column: usize| Expression::Column(0 + column))
        + build_output.map_values(|column: usize| Expression::Column(width + column))
}

/// Whether `joined` sends, by the end, `columns` of the pairs that pass `conditions`, out of a
/// row that `probe` sent and one that `build` sent.
pub open spec fn sends_pairs(
    joined: RecordBatchOperatorSpec,
    probe: RecordBatchOperatorSpec,
    build: RecordBatchOperatorSpec,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        joined.can_send(sent, true) ==> exists|
            probe_sent: Seq<Seq<RecordBatch>>,
            build_sent: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] probe.can_send(probe_sent, true)
                &&& #[trigger] build.can_send(build_sent, true)
                &&& rows_of_workers(sent) == join_columns(
                    rows_of_workers(probe_sent),
                    rows_of_workers(build_sent),
                    conditions,
                    columns,
                )
            }
}

/// Joins the rows of `probe` with those of `build` that have the same value in the key column,
/// which has `key_type` in both. It keeps all rows of `build` in memory. The fields describe
/// the columns that it sends.
pub fn join_on_one_column(
    probe: RecordBatchOperatorSpec,
    build: RecordBatchOperatorSpec,
    key_type: &Type,
    (probe_key, build_key): (usize, usize),
    (probe_output, build_output): (Vec<usize>, Vec<usize>),
    (probe_fields, build_fields): (Vec<Field>, Vec<Field>),
    Ghost(probe_types): Ghost<Seq<Type>>,
    Ghost(build_types): Ghost<Seq<Type>>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        build.worker_count() == probe.worker_count(),
        sends_types(probe, probe_types),
        sends_types(build, build_types),
        probe_key < probe_types.len(),
        build_key < build_types.len(),
        probe_types[probe_key as int] == *key_type,
        build_types[build_key as int] == *key_type,
        can_be_looked_up(*key_type),
        has_columns(probe_types, probe_output@),
        has_columns(build_types, build_output@),
        field_types(probe_fields@) == pick_columns(probe_types, probe_output@),
        field_types(build_fields@) == pick_columns(build_types, build_output@),
        !field_types(build_fields@).contains(Type::Variant),
        probe_output.len() + build_output.len() > 0,
    ensures
        joined.worker_count() == probe.worker_count(),
        sends_types(joined, field_types(probe_fields@) + field_types(build_fields@)),
        sends_pairs(
            joined,
            probe,
            build,
            have_equal(probe_key as int, probe_types.len() + build_key),
            sent_columns(probe_output@, probe_types.len() as int, build_output@),
        ),
{
    let ghost probe_columns = probe_output@;
    let ghost build_columns = build_output@;
    let spec = JoinSpec {
        kind: JoinKind::Inner,
        probe_key_indices: vec![probe_key],
        build_key_indices: vec![build_key],
        probe_output_indices: probe_output,
        build_output_indices: build_output,
        probe_fields,
        build_fields,
        residual_filters: None,
        build_filters: Vec::new(),
    };
    let key_types = vec![physical_arrow_type(key_type)];
    let ghost probe_read = probe_input(spec, probe_types);
    let ghost build_read = build_input(spec, build_types);
    let ghost conditions = compare_keys(spec.kind, probe_read, CompareType::Equal, build_read)
        + seq![];
    let ghost columns = output_columns(spec.kind, probe_read, build_read);
    proof {
        assert(probe_read.keys =~= seq![probe_key]);
        assert(build_read.keys =~= seq![build_key]);
        assert(can_join(spec, key_types@, (probe, probe_types), (build, build_types), seq![]));
    }
    let joined = probe.join(build, &key_types, spec);
    proof {
        assert(sends_join(joined, spec.kind, (probe, probe_read), (build, build_read), conditions));
        assert(conditions =~= have_equal(probe_key as int, probe_types.len() + build_key));
        assert(columns =~= sent_columns(probe_columns, probe_types.len() as int, build_columns));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            joined.can_send(sent, true) implies exists|
            probe_sent: Seq<Seq<RecordBatch>>,
            build_sent: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] probe.can_send(probe_sent, true)
                &&& #[trigger] build.can_send(build_sent, true)
                &&& rows_of_workers(sent) == join_columns(
                    rows_of_workers(probe_sent),
                    rows_of_workers(build_sent),
                    conditions,
                    columns,
                )
            } by {
            let (probe_sent, build_sent) = choose|
                probe_sent: Seq<Seq<RecordBatch>>,
                build_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] probe.can_send(probe_sent, true)
                    &&& #[trigger] build.can_send(build_sent, true)
                    &&& rows_of_workers(sent) == project(
                        join_rows(
                            spec.kind,
                            (probe_read, rows_of_workers(probe_sent)),
                            (build_read, rows_of_workers(build_sent)),
                            conditions,
                        ),
                        columns,
                    )
                };
            assert(probe.can_send(probe_sent, true) && build.can_send(build_sent, true));
        }
    }
    joined
}

} // verus!
