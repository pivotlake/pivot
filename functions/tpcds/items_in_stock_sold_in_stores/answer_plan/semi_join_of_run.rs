//! The semi join on equal columns, said for each run: what the join has sent when it is
//! finished is the semi join of what its two inputs have sent in that run.
//!
//! The kit's `keep_rows_with_match` says the same for inputs that send the same rows in every
//! run. The second input here can send its rows any number of times, differently in each run,
//! and a semi join only asks which rows it has. Pivot's join does the work. It keeps all rows of
//! its second input in memory.

use super::kit_join::{can_be_keys, equal_columns};
use arrow_array::RecordBatch;
use arrow_schema::Field;
use dispatch::{JoinKind, JoinSpec, RecordBatchOperatorSpec};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::column_type::{create_field, field_types, pivot_type};
use sql_semantics::pipeline::join::{
    JoinInput, build_input, can_join, compare_keys, join_rows, output_columns, probe_input,
    sends_join,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::join::semi_join;
use sql_semantics::sql::operator::{project, read_columns};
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

/// Whether `kept`, whenever it is finished, has sent `columns` of the rows that `chain` has
/// sent in that run and that have a match among the rows that `others` has sent in it.
pub open spec fn sends_rows_with_match(
    kept: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    others: RecordBatchOperatorSpec,
    conditions: Seq<Expression>,
    columns: Seq<Expression>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        kept.can_send(sent, true) ==> exists|
            chain_sent: Seq<Seq<RecordBatch>>,
            others_sent: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] chain.can_send(chain_sent, true)
                &&& #[trigger] others.can_send(others_sent, true)
                &&& rows_of_workers(sent) == project(
                    semi_join(
                        rows_of_workers(chain_sent),
                        rows_of_workers(others_sent),
                        conditions,
                    ),
                    columns,
                )
            }
}

/// The rows of `chain` that have in `keys` the values that a row of `others` has in
/// `other_keys`, each as often as `chain` has it, with the columns `output`.
pub fn keep_rows_with_match_of_run(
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
        sends_rows_with_match(
            kept,
            chain,
            others,
            equal_columns(keys@, types.len() as int, other_keys@),
            read_columns(output@),
        ),
{
    let ghost read = JoinInput { types: types@, keys: keys@, output: output@ };
    let ghost other_read = JoinInput {
        types: other_types@,
        keys: other_keys@,
        output: Seq::<usize>::empty(),
    };
    let ghost conditions = equal_columns(keys@, types.len() as int, other_keys@);
    let ghost columns = read_columns(output@);
    let ghost kept_types = pick_columns(types@, output@);
    let mut key_types = Vec::with_capacity(keys.len());
    for i in 0..keys.len()
        invariant
            has_columns(types@, keys@),
            key_types.len() == i,
            forall|j: int|
                0 <= j < i ==> pivot_type(#[trigger] key_types[j]) == types[keys[j] as int],
    {
        key_types.push(physical_arrow_type(&types[keys[i]]));
    }
    let no_output: Vec<usize> = Vec::new();
    let fields = create_fields(types, &output);
    let no_fields = create_fields(other_types, &no_output);
    proof {
        assert(no_output@ =~= Seq::<usize>::empty());
        assert(pick_columns(other_types@, no_output@) =~= Seq::<Type>::empty());
        assert(kept_types + pick_columns(other_types@, no_output@) =~= kept_types);
        assert(compare_keys(JoinKind::ProbeSemi, read, CompareType::Equal, other_read)
            =~= conditions);
        assert(output_columns(JoinKind::ProbeSemi, read, other_read) =~= columns);
    }
    let spec = JoinSpec {
        kind: JoinKind::ProbeSemi,
        probe_key_indices: keys,
        build_key_indices: other_keys,
        probe_output_indices: output,
        build_output_indices: no_output,
        probe_fields: fields,
        build_fields: no_fields,
        residual_filters: None,
        build_filters: Vec::new(),
    };
    proof {
        assert(probe_input(spec, types@) == read);
        assert(build_input(spec, other_types@) == other_read);
        assert(can_join(
            spec,
            key_types@,
            (chain, types@),
            (others, other_types@),
            Seq::<Expression>::empty(),
        ));
    }
    let kept = chain.join(others, key_types.as_slice(), spec);
    proof {
        let all_conditions = conditions + Seq::<Expression>::empty();
        assert(all_conditions =~= conditions);
        assert(sends_join(
            kept,
            JoinKind::ProbeSemi,
            (chain, read),
            (others, other_read),
            all_conditions,
        ));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            kept.can_send(sent, true) implies exists|
            chain_sent: Seq<Seq<RecordBatch>>,
            others_sent: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] chain.can_send(chain_sent, true)
                &&& #[trigger] others.can_send(others_sent, true)
                &&& rows_of_workers(sent) == project(
                    semi_join(
                        rows_of_workers(chain_sent),
                        rows_of_workers(others_sent),
                        conditions,
                    ),
                    columns,
                )
            } by {
            let (chain_sent, others_sent) = choose|
                chain_sent: Seq<Seq<RecordBatch>>,
                others_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& chain_sent.len() == others_sent.len() == kept.worker_count()
                    &&& #[trigger] chain.can_send(chain_sent, true)
                    &&& #[trigger] others.can_send(others_sent, true)
                    &&& rows_of_workers(sent) == project(
                        join_rows(
                            JoinKind::ProbeSemi,
                            (read, rows_of_workers(chain_sent)),
                            (other_read, rows_of_workers(others_sent)),
                            all_conditions,
                        ),
                        output_columns(JoinKind::ProbeSemi, read, other_read),
                    )
                };
            assert(chain.can_send(chain_sent, true) && others.can_send(others_sent, true));
        }
    }
    kept
}

} // verus!
