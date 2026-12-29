//! The other joins of a plan on equal columns: the rows that have a match in another input
//! (`semi_join`), those that have none (`anti_join`), and all rows with their matches or with
//! NULLs (`left_join`). Pivot's join does the work. It keeps all rows of its second input in
//! memory.

use super::kit_join::{can_be_keys, equal_columns, joined_columns};
use super::kit_rows::sends_exactly;
use arrow_array::RecordBatch;
use arrow_schema::Field;
use dispatch::{JoinKind, JoinSpec, RecordBatchOperatorSpec};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::column_type::{create_field, field_types, pivot_type};
use sql_semantics::pipeline::join::{
    JoinInput, build_input, can_join, can_send_columns, compare_keys, join_rows, output_columns,
    probe_input, sends_join,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::{anti_join, left_join, semi_join};
use sql_semantics::sql::operator::{project, read_columns};
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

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

/// What a join reads from an input with `types`.
pub open spec fn read_input(types: Seq<Type>, keys: Seq<usize>, output: Seq<usize>) -> JoinInput {
    JoinInput { types, keys, output }
}

/// Whether `joined`, whenever it is finished, has sent the rows of pivot's join of `kind` on
/// equal keys, of the rows that `probe` and `build` have sent when they are finished.
pub open spec fn sends_join_of_kind(
    joined: RecordBatchOperatorSpec,
    kind: JoinKind,
    (probe, probe_read): (RecordBatchOperatorSpec, JoinInput),
    (build, build_read): (RecordBatchOperatorSpec, JoinInput),
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        joined.can_send(sent, true) ==> exists|
            probe_sent: Seq<Seq<RecordBatch>>,
            build_sent: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] probe.can_send(probe_sent, true)
                &&& #[trigger] build.can_send(build_sent, true)
                &&& rows_of_workers(sent) == project(
                    join_rows(
                        kind,
                        (probe_read, rows_of_workers(probe_sent)),
                        (build_read, rows_of_workers(build_sent)),
                        compare_keys(kind, probe_read, CompareType::Equal, build_read),
                    ),
                    output_columns(kind, probe_read, build_read),
                )
            }
}

/// Pivot's join of `kind` on equal keys.
fn join_as(
    kind: JoinKind,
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
        !(kind is ProbeMark),
        can_send_columns(
            kind,
            read_input(probe_types@, probe_keys@, probe_output@),
            read_input(build_types@, build_keys@, build_output@),
        ),
        !pick_columns(build_types@, build_output@).contains(Type::Variant),
    ensures
        joined.worker_count() == probe.worker_count(),
        sends_types(
            joined,
            pick_columns(probe_types@, probe_output@) + pick_columns(build_types@, build_output@),
        ),
        sends_join_of_kind(
            joined,
            kind,
            (probe, read_input(probe_types@, probe_keys@, probe_output@)),
            (build, read_input(build_types@, build_keys@, build_output@)),
        ),
{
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
        kind,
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
    let ghost join_kind = spec.kind;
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
        let conditions = compare_keys(join_kind, probe_read, CompareType::Equal, build_read);
        let all_conditions = conditions + Seq::<Expression>::empty();
        assert(sends_join(
            joined,
            join_kind,
            (probe, probe_read),
            (build, build_read),
            all_conditions,
        ));
        assert(all_conditions =~= conditions);
    }
    joined
}

/// `project(semi_join(chain, others, equal_columns(..)), read_columns(output))`: the rows of
/// `chain` that have in `keys` the values that a row of `others` has in `other_keys`, each as
/// often as `chain` has it, with the columns `output`.
pub fn keep_rows_with_match(
    chain: RecordBatchOperatorSpec,
    others: RecordBatchOperatorSpec,
    (types, other_types): (&Vec<Type>, &Vec<Type>),
    (keys, other_keys): (Vec<usize>, Vec<usize>),
    output: Vec<usize>,
) -> (kept: RecordBatchOperatorSpec)
    requires
        others.worker_count() == chain.worker_count(),
        sends_types(chain, types@),
        sends_types(others, other_types@),
        can_be_keys(types@, keys@, other_types@, other_keys@),
        has_columns(types@, output@),
        output.len() > 0,
    ensures
        kept.worker_count() == chain.worker_count(),
        sends_types(kept, pick_columns(types@, output@)),
        forall|rows: Rows, other_rows: Rows|
            #![trigger
                sends_exactly(chain, rows, types@),
                sends_exactly(others, other_rows, other_types@)
            ]
            sends_exactly(chain, rows, types@) && sends_exactly(others, other_rows, other_types@)
                ==> sends_exactly(
                kept,
                project(
                    semi_join(rows, other_rows, equal_columns(keys@, types.len() as int, other_keys@)),
                    read_columns(output@),
                ),
                pick_columns(types@, output@),
            ),
{
    let ghost read = read_input(types@, keys@, output@);
    let ghost other_read = read_input(other_types@, other_keys@, Seq::<usize>::empty());
    let ghost conditions = equal_columns(keys@, types.len() as int, other_keys@);
    let ghost columns = read_columns(output@);
    let ghost kept_types = pick_columns(types@, output@);
    let no_output: Vec<usize> = Vec::new();
    proof {
        assert(no_output@ =~= Seq::<usize>::empty());
        assert(pick_columns(other_types@, no_output@) =~= Seq::<Type>::empty());
        assert(kept_types + pick_columns(other_types@, no_output@) =~= kept_types);
        assert(compare_keys(JoinKind::ProbeSemi, read, CompareType::Equal, other_read)
            =~= conditions);
        assert(output_columns(JoinKind::ProbeSemi, read, other_read) =~= columns);
    }
    let kept = join_as(
        JoinKind::ProbeSemi,
        chain,
        others,
        (types, other_types),
        (keys, other_keys),
        (output, no_output),
    );
    proof {
        assert forall|rows: Rows, other_rows: Rows|
            #![trigger
                sends_exactly(chain, rows, types@),
                sends_exactly(others, other_rows, other_types@)
            ]
            sends_exactly(chain, rows, types@) && sends_exactly(
                others,
                other_rows,
                other_types@,
            ) implies sends_exactly(
            kept,
            project(semi_join(rows, other_rows, conditions), columns),
            kept_types,
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                kept.can_send(sent, true) implies rows_of_workers(sent) == project(
                semi_join(rows, other_rows, conditions),
                columns,
            ) by {
                let (probe_sent, build_sent) = choose|
                    probe_sent: Seq<Seq<RecordBatch>>,
                    build_sent: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] chain.can_send(probe_sent, true)
                        &&& #[trigger] others.can_send(build_sent, true)
                        &&& rows_of_workers(sent) == project(
                            join_rows(
                                JoinKind::ProbeSemi,
                                (read, rows_of_workers(probe_sent)),
                                (other_read, rows_of_workers(build_sent)),
                                compare_keys(
                                    JoinKind::ProbeSemi,
                                    read,
                                    CompareType::Equal,
                                    other_read,
                                ),
                            ),
                            output_columns(JoinKind::ProbeSemi, read, other_read),
                        )
                    };
            }
        }
    }
    kept
}

/// `project(anti_join(chain, others, equal_columns(..)), read_columns(output))`: the rows of
/// `chain` for which no row of `others` has in `other_keys` the values that they have in `keys`,
/// with the columns `output`.
pub fn keep_rows_without_match(
    chain: RecordBatchOperatorSpec,
    others: RecordBatchOperatorSpec,
    (types, other_types): (&Vec<Type>, &Vec<Type>),
    (keys, other_keys): (Vec<usize>, Vec<usize>),
    output: Vec<usize>,
) -> (kept: RecordBatchOperatorSpec)
    requires
        others.worker_count() == chain.worker_count(),
        sends_types(chain, types@),
        sends_types(others, other_types@),
        can_be_keys(types@, keys@, other_types@, other_keys@),
        has_columns(types@, output@),
        output.len() > 0,
    ensures
        kept.worker_count() == chain.worker_count(),
        sends_types(kept, pick_columns(types@, output@)),
        forall|rows: Rows, other_rows: Rows|
            #![trigger
                sends_exactly(chain, rows, types@),
                sends_exactly(others, other_rows, other_types@)
            ]
            sends_exactly(chain, rows, types@) && sends_exactly(others, other_rows, other_types@)
                ==> sends_exactly(
                kept,
                project(
                    anti_join(rows, other_rows, equal_columns(keys@, types.len() as int, other_keys@)),
                    read_columns(output@),
                ),
                pick_columns(types@, output@),
            ),
{
    let ghost read = read_input(types@, keys@, output@);
    let ghost other_read = read_input(other_types@, other_keys@, Seq::<usize>::empty());
    let ghost conditions = equal_columns(keys@, types.len() as int, other_keys@);
    let ghost columns = read_columns(output@);
    let ghost kept_types = pick_columns(types@, output@);
    let no_output: Vec<usize> = Vec::new();
    proof {
        assert(no_output@ =~= Seq::<usize>::empty());
        assert(pick_columns(other_types@, no_output@) =~= Seq::<Type>::empty());
        assert(kept_types + pick_columns(other_types@, no_output@) =~= kept_types);
        assert(compare_keys(JoinKind::ProbeAnti, read, CompareType::Equal, other_read)
            =~= conditions);
        assert(output_columns(JoinKind::ProbeAnti, read, other_read) =~= columns);
    }
    let kept = join_as(
        JoinKind::ProbeAnti,
        chain,
        others,
        (types, other_types),
        (keys, other_keys),
        (output, no_output),
    );
    proof {
        assert forall|rows: Rows, other_rows: Rows|
            #![trigger
                sends_exactly(chain, rows, types@),
                sends_exactly(others, other_rows, other_types@)
            ]
            sends_exactly(chain, rows, types@) && sends_exactly(
                others,
                other_rows,
                other_types@,
            ) implies sends_exactly(
            kept,
            project(anti_join(rows, other_rows, conditions), columns),
            kept_types,
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                kept.can_send(sent, true) implies rows_of_workers(sent) == project(
                anti_join(rows, other_rows, conditions),
                columns,
            ) by {
                let (probe_sent, build_sent) = choose|
                    probe_sent: Seq<Seq<RecordBatch>>,
                    build_sent: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] chain.can_send(probe_sent, true)
                        &&& #[trigger] others.can_send(build_sent, true)
                        &&& rows_of_workers(sent) == project(
                            join_rows(
                                JoinKind::ProbeAnti,
                                (read, rows_of_workers(probe_sent)),
                                (other_read, rows_of_workers(build_sent)),
                                compare_keys(
                                    JoinKind::ProbeAnti,
                                    read,
                                    CompareType::Equal,
                                    other_read,
                                ),
                            ),
                            output_columns(JoinKind::ProbeAnti, read, other_read),
                        )
                    };
            }
        }
    }
    kept
}

/// `project(left_join(chain, others, equal_columns(..), n), joined_columns(..))`, where `n` is
/// how many columns `others` has: the pairs of a row of `chain` and a row of `others` with the
/// same values in the key columns, and every row of `chain` without such a row once, with NULL
/// for the columns of `others`.
pub fn left_join_on_equal_columns(
    chain: RecordBatchOperatorSpec,
    others: RecordBatchOperatorSpec,
    (types, other_types): (&Vec<Type>, &Vec<Type>),
    (keys, other_keys): (Vec<usize>, Vec<usize>),
    (output, other_output): (Vec<usize>, Vec<usize>),
) -> (joined: RecordBatchOperatorSpec)
    requires
        others.worker_count() == chain.worker_count(),
        sends_types(chain, types@),
        sends_types(others, other_types@),
        can_be_keys(types@, keys@, other_types@, other_keys@),
        has_columns(types@, output@),
        has_columns(other_types@, other_output@),
        output.len() + other_output.len() > 0,
        !pick_columns(other_types@, other_output@).contains(Type::Variant),
    ensures
        joined.worker_count() == chain.worker_count(),
        sends_types(
            joined,
            pick_columns(types@, output@) + pick_columns(other_types@, other_output@),
        ),
        forall|rows: Rows, other_rows: Rows|
            #![trigger
                sends_exactly(chain, rows, types@),
                sends_exactly(others, other_rows, other_types@)
            ]
            sends_exactly(chain, rows, types@) && sends_exactly(others, other_rows, other_types@)
                ==> sends_exactly(
                joined,
                project(
                    left_join(
                        rows,
                        other_rows,
                        equal_columns(keys@, types.len() as int, other_keys@),
                        other_types.len() as nat,
                    ),
                    joined_columns(output@, types.len() as int, other_output@),
                ),
                pick_columns(types@, output@) + pick_columns(other_types@, other_output@),
            ),
{
    let ghost read = read_input(types@, keys@, output@);
    let ghost other_read = read_input(other_types@, other_keys@, other_output@);
    let ghost conditions = equal_columns(keys@, types.len() as int, other_keys@);
    let ghost columns = joined_columns(output@, types.len() as int, other_output@);
    let ghost joined_types = pick_columns(types@, output@) + pick_columns(
        other_types@,
        other_output@,
    );
    let ghost other_width = other_types.len() as nat;
    proof {
        assert(compare_keys(JoinKind::ProbeOuter, read, CompareType::Equal, other_read)
            =~= conditions);
        assert(output_columns(JoinKind::ProbeOuter, read, other_read) =~= columns);
    }
    let joined = join_as(
        JoinKind::ProbeOuter,
        chain,
        others,
        (types, other_types),
        (keys, other_keys),
        (output, other_output),
    );
    proof {
        assert forall|rows: Rows, other_rows: Rows|
            #![trigger
                sends_exactly(chain, rows, types@),
                sends_exactly(others, other_rows, other_types@)
            ]
            sends_exactly(chain, rows, types@) && sends_exactly(
                others,
                other_rows,
                other_types@,
            ) implies sends_exactly(
            joined,
            project(left_join(rows, other_rows, conditions, other_width), columns),
            joined_types,
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                joined.can_send(sent, true) implies rows_of_workers(sent) == project(
                left_join(rows, other_rows, conditions, other_width),
                columns,
            ) by {
                let (probe_sent, build_sent) = choose|
                    probe_sent: Seq<Seq<RecordBatch>>,
                    build_sent: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] chain.can_send(probe_sent, true)
                        &&& #[trigger] others.can_send(build_sent, true)
                        &&& rows_of_workers(sent) == project(
                            join_rows(
                                JoinKind::ProbeOuter,
                                (read, rows_of_workers(probe_sent)),
                                (other_read, rows_of_workers(build_sent)),
                                compare_keys(
                                    JoinKind::ProbeOuter,
                                    read,
                                    CompareType::Equal,
                                    other_read,
                                ),
                            ),
                            output_columns(JoinKind::ProbeOuter, read, other_read),
                        )
                    };
            }
        }
    }
    joined
}

} // verus!
