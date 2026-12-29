//! The step of a plan that pairs each row of one chain with the rows of another that have a
//! less or a greater value in one column: a `project` of a `filter` of a `product` whose only
//! condition compares a column of each. A sub-query with one row that every row is compared
//! with is such a join, as a plan has it.

use super::kit_join::{create_fields, joined_columns};
use super::kit_rows::{sends_exactly, sends_joined};
use arrow_array::RecordBatch;
use dispatch::{JoinKind, RangeCompare, RangeJoinSpec, RecordBatchOperatorSpec};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::join::{
    can_join_ranges, compare_keys, compare_type, has_ranges, join_rows, output_columns,
    range_build_input, range_probe_input, sends_join,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project};
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

/// The condition of the join on a pair of rows: column `key` is less or greater, as `compare`
/// says, than column `other_key` of the second row, which comes after the `width` columns of
/// the first.
pub open spec fn compared_columns(key: usize, compare: RangeCompare, width: int, other_key: usize) -> Seq<
    Expression,
> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(key as int)),
            compare_type: compare_type(compare),
            right: Box::new(Expression::Column(width + other_key)),
        },
    ]
}

/// `project(filter(product(chain, others), compared_columns(..)), joined_columns(..))`. It keeps
/// all rows of `others` in memory, sorted by their key.
pub fn join_on_compared_columns(
    chain: RecordBatchOperatorSpec,
    others: RecordBatchOperatorSpec,
    (types, other_types): (&Vec<Type>, &Vec<Type>),
    (key, compare, other_key): (usize, RangeCompare, usize),
    (output, other_output): (Vec<usize>, Vec<usize>),
) -> (joined: RecordBatchOperatorSpec)
    requires
        others.worker_count() == chain.worker_count(),
        sends_types(chain, types@),
        sends_types(others, other_types@),
        key < types.len(),
        other_key < other_types.len(),
        types[key as int] == other_types[other_key as int],
        has_ranges(types[key as int]),
        has_columns(types@, output@),
        has_columns(other_types@, other_output@),
        output.len() + other_output.len() > 0,
        !other_types@.contains(Type::Variant),
    ensures
        joined.worker_count() == chain.worker_count(),
        sends_types(
            joined,
            pick_columns(types@, output@) + pick_columns(other_types@, other_output@),
        ),
        sends_joined(
            joined,
            chain,
            others,
            compared_columns(key, compare, types.len() as int, other_key),
            joined_columns(output@, types.len() as int, other_output@),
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
                    filter(
                        product(rows, other_rows),
                        compared_columns(key, compare, types.len() as int, other_key),
                    ),
                    joined_columns(output@, types.len() as int, other_output@),
                ),
                pick_columns(types@, output@) + pick_columns(other_types@, other_output@),
            ),
{
    let ghost conditions = compared_columns(key, compare, types.len() as int, other_key);
    let ghost columns = joined_columns(output@, types.len() as int, other_output@);
    let key_type = physical_arrow_type(&types[key]);
    let probe_fields = create_fields(types, &output);
    let build_fields = create_fields(other_types, &other_output);
    let spec = RangeJoinSpec {
        probe_key_index: key,
        build_key_index: other_key,
        compare,
        probe_output_indices: output,
        build_output_indices: other_output,
        probe_fields,
        build_fields,
    };
    let ghost probe_read = range_probe_input(spec, types@);
    let ghost build_read = range_build_input(spec, other_types@);
    proof {
        assert(probe_read.keys[0] == key && build_read.keys[0] == other_key);
        assert(can_join_ranges(spec, key_type, (chain, types@), (others, other_types@)));
    }
    let joined = chain.range_join(others, &key_type, spec);
    proof {
        let all_conditions = compare_keys(
            JoinKind::Inner,
            probe_read,
            compare_type(spec.compare),
            build_read,
        );
        assert(sends_join(
            joined,
            JoinKind::Inner,
            (chain, probe_read),
            (others, build_read),
            all_conditions,
        ));
        assert(all_conditions =~= conditions);
        assert(output_columns(JoinKind::Inner, probe_read, build_read) =~= columns);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] joined.can_send(sent, true) implies exists|
            first_sent: Seq<Seq<RecordBatch>>,
            second_sent: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] chain.can_send(first_sent, true)
                &&& #[trigger] others.can_send(second_sent, true)
                &&& rows_of_workers(sent) == project(
                    filter(
                        product(rows_of_workers(first_sent), rows_of_workers(second_sent)),
                        conditions,
                    ),
                    columns,
                )
            } by {
            let (first_sent, second_sent) = choose|
                first_sent: Seq<Seq<RecordBatch>>,
                second_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& #[trigger] chain.can_send(first_sent, true)
                    &&& #[trigger] others.can_send(second_sent, true)
                    &&& rows_of_workers(sent) == project(
                        join_rows(
                            JoinKind::Inner,
                            (probe_read, rows_of_workers(first_sent)),
                            (build_read, rows_of_workers(second_sent)),
                            all_conditions,
                        ),
                        columns,
                    )
                };
            assert(chain.can_send(first_sent, true) && others.can_send(second_sent, true));
        }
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
            project(filter(product(rows, other_rows), conditions), columns),
            pick_columns(types@, spec.probe_output_indices@) + pick_columns(
                other_types@,
                spec.build_output_indices@,
            ),
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                joined.can_send(sent, true) implies rows_of_workers(sent) == project(
                filter(product(rows, other_rows), conditions),
                columns,
            ) by {
                let (first_sent, second_sent) = choose|
                    first_sent: Seq<Seq<RecordBatch>>,
                    second_sent: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] chain.can_send(first_sent, true)
                        &&& #[trigger] others.can_send(second_sent, true)
                        &&& rows_of_workers(sent) == project(
                            join_rows(
                                JoinKind::Inner,
                                (probe_read, rows_of_workers(first_sent)),
                                (build_read, rows_of_workers(second_sent)),
                                all_conditions,
                            ),
                            columns,
                        )
                    };
                assert(chain.can_send(first_sent, true) && others.can_send(second_sent, true));
            }
        }
    }
    joined
}

} // verus!
