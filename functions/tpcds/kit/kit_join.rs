//! The step of a plan that pairs the rows of two chains which have the same values in some
//! columns, and keeps some columns of each pair: a `project` of a `filter` of a `product`, with
//! pivot's own join.

use super::kit_rows::sends_exactly;
use arrow_array::RecordBatch;
use arrow_schema::Field;
use dispatch::{JoinKind, JoinSpec, RecordBatchOperatorSpec};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::column_type::{create_field, field_types, pivot_type};
use sql_semantics::pipeline::join::{
    build_input, can_be_looked_up, can_join, compare_keys, join_rows, output_columns, probe_input,
    sends_join,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

/// The conditions of the join on a pair of rows: column `probe_keys[i]` has the same value as
/// column `build_keys[i]` of the second row, which comes after the `width` columns of the first.
pub open spec fn equal_columns(probe_keys: Seq<usize>, width: int, build_keys: Seq<usize>) -> Seq<
    Expression,
> {
    Seq::new(
        probe_keys.len(),
        |i: int|
            Expression::Compare {
                left: Box::new(Expression::Column(probe_keys[i] as int)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(width + build_keys[i])),
            },
    )
}

/// The columns of a pair that the join keeps: `probe_output` of the first row, and then
/// `build_output` of the second.
pub open spec fn joined_columns(probe_output: Seq<usize>, width: int, build_output: Seq<usize>) -> Seq<
    Expression,
> {
    probe_output.map_values(|column: usize| Expression::Column(column as int))
        + build_output.map_values(|column: usize| Expression::Column(width + column))
}

/// Whether the columns of two inputs can be the keys of a join: there is at least one pair of
/// them, and both columns of a pair have the same type, which pivot can look up.
pub open spec fn can_be_keys(
    probe_types: Seq<Type>,
    probe_keys: Seq<usize>,
    build_types: Seq<Type>,
    build_keys: Seq<usize>,
) -> bool {
    &&& probe_keys.len() == build_keys.len() > 0
    &&& has_columns(probe_types, probe_keys)
    &&& has_columns(build_types, build_keys)
    &&& forall|i: int|
        0 <= i < probe_keys.len() ==> {
            &&& probe_types[#[trigger] probe_keys[i] as int] == build_types[build_keys[i] as int]
            &&& can_be_looked_up(probe_types[probe_keys[i] as int])
        }
}

/// Describes the columns of `types` at `columns`.
fn create_fields(types: &Vec<Type>, columns: &Vec<usize>) -> (fields: Vec<Field>)
    requires
        has_columns(types@, columns@),
    ensures
        field_types(fields@) == pick_columns(types@, columns@),
{
    let mut fields: Vec<Field> = Vec::with_capacity(columns.len());
    for i in 0..columns.len()
        invariant
            has_columns(types@, columns@),
            fields.len() == i,
            forall|j: int|
                0 <= j < i ==> sql_semantics::pipeline::column_type::field_type(
                    #[trigger] fields[j],
                ) == types[columns[j] as int],
    {
        fields.push(create_field("column", &types[columns[i]]));
    }
    assert(field_types(fields@) =~= pick_columns(types@, columns@));
    fields
}

/// `project(filter(product(probe, build), equal_columns(..)), joined_columns(..))`. It keeps all
/// rows of `build` in memory, so that should be the smaller input.
pub fn join_on_equal_columns(
    probe: RecordBatchOperatorSpec,
    build: RecordBatchOperatorSpec,
    (probe_types, build_types): (&Vec<Type>, &Vec<Type>),
    (probe_keys, build_keys): (Vec<usize>, Vec<usize>),
    (probe_output, build_output): (Vec<usize>, Vec<usize>),
) -> (joined: RecordBatchOperatorSpec)
    requires
        build.worker_count() == probe.worker_count(),
        sends_types(probe, probe_types@),
        sends_types(build, build_types@),
        can_be_keys(probe_types@, probe_keys@, build_types@, build_keys@),
        has_columns(probe_types@, probe_output@),
        has_columns(build_types@, build_output@),
        probe_output.len() + build_output.len() > 0,
        !pick_columns(build_types@, build_output@).contains(Type::Variant),
    ensures
        joined.worker_count() == probe.worker_count(),
        sends_types(
            joined,
            pick_columns(probe_types@, probe_output@) + pick_columns(build_types@, build_output@),
        ),
        forall|probe_rows: Rows, build_rows: Rows|
            #![trigger
                sends_exactly(probe, probe_rows, probe_types@),
                sends_exactly(build, build_rows, build_types@)
            ]
            sends_exactly(probe, probe_rows, probe_types@) && sends_exactly(
                build,
                build_rows,
                build_types@,
            ) ==> sends_exactly(
                joined,
                project(
                    filter(
                        product(probe_rows, build_rows),
                        equal_columns(probe_keys@, probe_types.len() as int, build_keys@),
                    ),
                    joined_columns(probe_output@, probe_types.len() as int, build_output@),
                ),
                pick_columns(probe_types@, probe_output@) + pick_columns(
                    build_types@,
                    build_output@,
                ),
            ),
{
    let ghost conditions = equal_columns(probe_keys@, probe_types.len() as int, build_keys@);
    let ghost columns = joined_columns(probe_output@, probe_types.len() as int, build_output@);
    let mut key_types = Vec::with_capacity(probe_keys.len());
    for i in 0..probe_keys.len()
        invariant
            has_columns(probe_types@, probe_keys@),
            key_types.len() == i,
            forall|j: int|
                0 <= j < i ==> pivot_type(#[trigger] key_types[j]) == probe_types[probe_keys[j] as int],
    {
        key_types.push(physical_arrow_type(&probe_types[probe_keys[i]]));
    }
    let probe_fields = create_fields(probe_types, &probe_output);
    let build_fields = create_fields(build_types, &build_output);
    let spec = JoinSpec {
        kind: JoinKind::Inner,
        probe_key_indices: probe_keys,
        build_key_indices: build_keys,
        probe_output_indices: probe_output,
        build_output_indices: build_output,
        probe_fields,
        build_fields,
        residual_filters: None,
        build_filters: Vec::new(),
    };
    let ghost probe_read = probe_input(spec, probe_types@);
    let ghost build_read = build_input(spec, build_types@);
    proof {
        assert(can_join(
            spec,
            key_types@,
            (probe, probe_types@),
            (build, build_types@),
            Seq::<Expression>::empty(),
        ));
    }
    let joined = probe.join(build, key_types.as_slice(), spec);
    proof {
        let all_conditions = compare_keys(spec.kind, probe_read, CompareType::Equal, build_read)
            + Seq::<Expression>::empty();
        assert(sends_join(
            joined,
            spec.kind,
            (probe, probe_read),
            (build, build_read),
            all_conditions,
        ));
        assert(all_conditions =~= conditions);
        assert(output_columns(spec.kind, probe_read, build_read) =~= columns);
        assert forall|probe_rows: Rows, build_rows: Rows|
            #![trigger
                sends_exactly(probe, probe_rows, probe_types@),
                sends_exactly(build, build_rows, build_types@)
            ]
            sends_exactly(probe, probe_rows, probe_types@) && sends_exactly(
                build,
                build_rows,
                build_types@,
            ) implies sends_exactly(
            joined,
            project(filter(product(probe_rows, build_rows), conditions), columns),
            pick_columns(probe_types@, spec.probe_output_indices@) + pick_columns(
                build_types@,
                spec.build_output_indices@,
            ),
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                joined.can_send(sent, true) implies rows_of_workers(sent) == project(
                filter(product(probe_rows, build_rows), conditions),
                columns,
            ) by {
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
                                all_conditions,
                            ),
                            columns,
                        )
                    };
                assert(probe.can_send(probe_sent, true) && build.can_send(build_sent, true));
            }
        }
    }
    joined
}

} // verus!
