//! A `GROUP BY` with a sum of floats, by pivot's own `GROUP BY`. A sum of floats has several
//! right values, so a chain with one does not send the same rows every time. `settle_rows`
//! makes a chain of it that does: it runs the chain once, and what it sent then is what the
//! rest of the plan reads.

use super::kit_group_keys::{can_be_group_key, can_be_group_keys, written_type, written_types};
use super::kit_rows::{same_rows_arrive, sends_exactly};
use arrow_array::RecordBatch;
use dispatch::{
    AggregationKind, AggregationSlot, Dynamic, RecordBatchOperatorSpec, RowKeyExtractor,
    RowKeySchema,
};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::pipeline::batch::{has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::column_type::pivot_type;
use sql_semantics::pipeline::group_by::keys::{
    KeyColumn, can_be_written, columns_of_key_config, create_row_key_schema,
};
use sql_semantics::pipeline::group_by::values::{
    can_look_up, can_return_type, function_of, sums_have_room,
};
use sql_semantics::pipeline::group_by::{
    Grouping, can_be_grouped, grouping_of, promises_of_types, sends_groups,
};
use sql_semantics::pipeline::aggregate::sizes_of_cells;
use sql_semantics::pipeline::shared_batches::{reads_all, share_batches};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate_to_any};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    promises_of_types,
    sizes_of_cells,
};

/// `sum(column)`, of a column of floats.
pub open spec fn sum_of_floats(column: usize) -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfFloats(Expression::Column(column as int))]
}

/// Whether `chain`, whenever it is finished, has sent rows for which `are_right` is true.
pub open spec fn sends_one_of(
    chain: RecordBatchOperatorSpec,
    are_right: spec_fn(Rows) -> bool,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> are_right(rows_of_workers(sent))
}

/// Whether pivot's `GROUP BY` returns a key column of the type as it is.
pub open spec fn is_returned_as_it_is(column_type: Type) -> bool {
    written_type(column_type) == column_type
}

/// Describes the columns `keys` to pivot's `GROUP BY`: each can have NULLs.
fn create_key_schema(keys: &Vec<usize>, types: &Vec<Type>) -> (schema: RowKeySchema)
    requires
        can_be_group_keys(types@, keys@),
        forall|i: int| 0 <= i < keys.len() ==> is_returned_as_it_is(types[#[trigger] keys[i] as int]),
    ensures
        columns_of_key_config(schema) == Seq::new(
            keys.len() as nat,
            |i: int| KeyColumn::Written { written: types[keys[i] as int], can_have_nulls: true },
        ),
{
    let mut key_types = Vec::with_capacity(keys.len());
    let mut can_have_nulls: Vec<bool> = Vec::with_capacity(keys.len());
    for i in 0..keys.len()
        invariant
            can_be_group_keys(types@, keys@),
            forall|j: int|
                0 <= j < keys.len() ==> is_returned_as_it_is(types[#[trigger] keys[j] as int]),
            key_types.len() == i,
            can_have_nulls.len() == i,
            forall|j: int| 0 <= j < i ==> pivot_type(#[trigger] key_types[j]) == types[keys[j] as int],
            forall|j: int| 0 <= j < i ==> #[trigger] can_have_nulls[j],
    {
        assert(can_be_group_key(types[keys[i as int] as int]));
        key_types.push(physical_arrow_type(&types[keys[i]]));
        can_have_nulls.push(true);
    }
    proof {
        assert forall|j: int| 0 <= j < key_types.len() implies can_be_written(
            pivot_type(#[trigger] key_types[j]),
        ) by {
            assert(can_be_group_key(types[keys[j] as int]));
            assert(is_returned_as_it_is(types[keys[j] as int]));
        }
    }
    let schema = create_row_key_schema(key_types, can_have_nulls);
    assert(columns_of_key_config(schema) =~= Seq::new(
        keys.len() as nat,
        |i: int| KeyColumn::Written { written: types[keys[i] as int], can_have_nulls: true },
    ));
    schema
}

/// One row for each group of rows of `chain` that have the same values in the columns `keys`:
/// these values, and then a sum of the floats in `column`. Which of the right sums it is can
/// differ from one run to the next.
pub fn sum_floats_of_groups(
    chain: RecordBatchOperatorSpec,
    keys: Vec<usize>,
    column: usize,
    types: &Vec<Type>,
) -> (groups: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        can_be_group_keys(types@, keys@),
        forall|i: int| 0 <= i < keys.len() ==> is_returned_as_it_is(types[#[trigger] keys[i] as int]),
        column < types.len(),
        types[column as int] == Type::Float64,
    ensures
        groups.worker_count() == chain.worker_count(),
        sends_types(groups, pick_columns(types@, keys@) + seq![Type::Float64]),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_one_of(
                groups,
                aggregate_to_any(rows, read_columns(keys@), sum_of_floats(column)),
            ),
{
    let ghost input = chain;
    let ghost row_types = types@;
    let ghost key_columns = keys@;
    let slots = vec![
        AggregationSlot::new(AggregationKind::Sum, column, physical_arrow_type(&Type::Float64)),
    ];
    let schema = create_key_schema(&keys, types);
    let ghost grouping = grouping_of::<RowKeyExtractor, Dynamic<i128, false, u8>>(
        keys@,
        slots@,
        schema,
    );
    let ghost key_types = pick_columns(row_types, key_columns);
    proof {
        assert(slots@[0].kind is Sum && slots@[0].column == column);
        assert(pivot_type(slots@[0].output_type) == Type::Float64);
        assert(can_look_up(slots@[0], row_types, true, false));
        assert(can_return_type(slots@[0], row_types, true));
        assert(grouping.returned_key_types() =~= key_types);
        assert(grouping.output_types() =~= key_types + seq![Type::Float64]);
        assert(grouping.functions(row_types) =~= sum_of_floats(column));
        assert forall|i: int| 0 <= i < keys.len() implies (#[trigger] grouping.key_columns[i]).can_read(
            row_types[keys[i] as int],
        ) by {
            assert(can_be_group_key(row_types[keys[i] as int]));
            assert(is_returned_as_it_is(row_types[keys[i] as int]));
        }
        assert(grouping.can_read(row_types));
        assert forall|taken: Seq<Seq<RecordBatch>>|
            taken.len() == chain.worker_count() && #[trigger] chain.can_send(
                taken,
                false,
            ) implies grouping.can_hold(row_types, rows_of_workers(taken)) by {
            assert forall|i: int| 0 <= i < slots.len() implies grouping.kept_values.can_hold(
                i,
                #[trigger] slots[i],
                row_types,
                rows_of_workers(taken),
            ) by {
                assert(sums_have_room(
                    rows_of_workers(taken),
                    column as int,
                    row_types[column as int],
                    true,
                ));
            }
        }
        assert(can_be_grouped(chain, row_types, grouping, None));
    }
    let groups = chain.group_by_aggregate::<RowKeyExtractor, Dynamic<i128, false, u8>>(
        keys,
        slots,
        None,
        schema,
    );
    proof {
        assert(sends_groups(groups, input, row_types, grouping, None));
        assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, row_types) implies
            sends_one_of(
            groups,
            aggregate_to_any(rows, read_columns(key_columns), sum_of_floats(column)),
        ) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                groups.can_send(sent, true) implies aggregate_to_any(
                rows,
                read_columns(key_columns),
                sum_of_floats(column),
            )(rows_of_workers(sent)) by {
                let (taken, all) = choose|taken: Seq<Seq<RecordBatch>>, all: Rows|
                    {
                        &&& taken.len() == input.worker_count()
                        &&& #[trigger] input.can_send(taken, true)
                        &&& #[trigger] grouping.are_groups_of(all, row_types, rows_of_workers(taken))
                        &&& rows_of_workers(sent) == all
                    };
                assert(rows_of_workers(taken) == rows);
            }
        }
    }
    groups
}

/// A chain that sends the same rows every time, of a chain that sends one of the rows that
/// `are_right`: it runs `source` once, and sends what that sent. The rows that it sends are
/// returned too.
pub fn settle_rows(
    source: RecordBatchOperatorSpec,
    Ghost(types): Ghost<Seq<Type>>,
    Ghost(are_right): Ghost<spec_fn(Rows) -> bool>,
) -> (result: (RecordBatchOperatorSpec, Ghost<Rows>))
    requires
        sends_types(source, types),
        sends_one_of(source, are_right),
        exists|rows: Rows| #[trigger] are_right(rows),
    ensures
        result.0.worker_count() == source.worker_count(),
        are_right(result.1@),
        sends_exactly(result.0, result.1@, types),
{
    let (mut readers, shared) = share_batches(source, 1);
    let ghost only_reader = readers@[0];
    let reader = readers.pop().unwrap();
    assert(reader == only_reader);
    let ghost sent_rows = rows_of_workers(shared.sent());
    let ghost settled = if are_right(sent_rows) {
        sent_rows
    } else {
        choose|rows: Rows| #[trigger] are_right(rows)
    };
    proof {
        assert(reads_all(reader, shared));
        assert(sends_types(reader, types));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            reader.can_send(sent, true) implies rows_of_workers(sent) == settled by {
            let source_sent = choose|source_sent: Seq<Seq<RecordBatch>>|
                {
                    &&& source_sent.len() == source.worker_count()
                    &&& #[trigger] source.can_send(source_sent, true)
                    &&& sql_semantics::pipeline::channels::arrives_at_any_worker(
                        source_sent,
                        sent,
                        true,
                    )
                    &&& source_sent == shared.sent()
                };
            same_rows_arrive(source_sent, sent);
            assert(are_right(rows_of_workers(source_sent)));
        }
    }
    let settled_chain = shared.run_with(reader);
    (settled_chain, Ghost(settled))
}

} // verus!
