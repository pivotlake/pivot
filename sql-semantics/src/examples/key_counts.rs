//! How many different keys two columns have:
//! `SELECT count(DISTINCT first) FROM rows UNION ALL SELECT count(DISTINCT second) FROM rows`.
//! The chain that sends the rows only runs once. Without rows, the counts are NULL.

#[cfg(verus_only)]
use crate::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
#[cfg(verus_only)]
use crate::facts::row_bags::{fewer_items_have_fewer_rows, rows_of_both};
#[cfg(verus_only)]
use crate::pipeline::aggregate::{can_be_aggregated, is_wide_cell};
use crate::pipeline::chain::union_all;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, are_items_of_both, arrives_at_any_worker, sends_types};
#[cfg(verus_only)]
use crate::pipeline::group_by::distinct_count::{can_count_keys, count_keys, counted_columns};
#[cfg(verus_only)]
use crate::pipeline::group_by::values::function_of;
use crate::pipeline::shared_batches::share_batches;
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::{
    AggregateFunction, aggregate_to_any, are_right_results, can_return, evaluate_group_key,
    find_group_keys, select_group, sum,
};
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use arrow_array::types::Int64Type;
use dispatch::{
    AggregationKind, AggregationSlot, HashOnlyIntKeyExtractor, RecordBatchOperatorSpec,
};
use planner::types::{Type, physical_arrow_type};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::multiset::Multiset::dom_ensures,
    vstd::set::group_set_lemmas,
    vstd::set::Set::lemma_map_contains,
    crate::pipeline::aggregate::sizes_of_cells,
    crate::pipeline::group_by::promises_of_types,
};

/// Whether `column` of what `chain` sends has integers and no NULL.
pub open spec fn has_keys(chain: RecordBatchOperatorSpec, types: Seq<Type>, column: usize) -> bool {
    &&& sends_types(chain, types)
    &&& column < types.len()
    &&& types[column as int] == Type::Int64
    &&& forall|sent: Seq<Seq<RecordBatch>>, row: Row|
        #![trigger chain.can_send(sent, false), rows_of_workers(sent).count(row)]
        sent.len() == chain.worker_count() && chain.can_send(sent, false) && rows_of_workers(
            sent,
        ).count(row) > 0 ==> row[column as int] != Value::Null
}

/// The row with the number of different keys in `column`.
pub open spec fn count_different(rows: Rows, column: usize) -> Row {
    let keys = find_group_keys(rows, read_columns(seq![column]));
    seq![if rows.len() == 0 { Value::Null } else { Value::Integer(keys.len() as int) }]
}

pub fn count_keys_of_two_columns(
    rows: RecordBatchOperatorSpec,
    types: Ghost<Seq<Type>>,
    first: usize,
    second: usize,
) -> (counts: RecordBatchOperatorSpec)
    requires
        has_keys(rows, types@, first),
        has_keys(rows, types@, second),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            counts.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>|
                {
                    let all = rows_of_workers(taken);
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] rows.can_send(taken, true)
                    &&& rows_of_workers(sent) == Multiset::singleton(
                        count_different(all, first),
                    ).insert(count_different(all, second))
                },
{
    let (mut readers, shared) = share_batches(rows, 2);
    let (second_reader, first_reader) = (readers.pop().unwrap(), readers.pop().unwrap());
    proof {
        readers_have_the_same_keys(first_reader, rows, types@, first);
        readers_have_the_same_keys(second_reader, rows, types@, second);
    }
    let first_count = count_keys_of(first_reader, types, first);
    let second_count = count_keys_of(second_reader, types, second);
    let ghost (one, other) = (first_count, second_count);
    let both = union_all(first_count.into_spec(), second_count.into_spec());
    let both = RecordBatchOperatorSpec::from_spec(both);
    let counts = shared.run_with(both);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] counts.can_send(sent, true) implies
            exists|taken: Seq<Seq<RecordBatch>>|
            {
                let all = rows_of_workers(taken);
                &&& taken.len() == rows.worker_count()
                &&& #[trigger] rows.can_send(taken, true)
                &&& rows_of_workers(sent) == Multiset::singleton(
                    count_different(all, first),
                ).insert(count_different(all, second))
            } by {
            let (first_sent, second_sent) = choose|
                first_sent: Seq<Seq<RecordBatch>>,
                second_sent: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& first_sent.len() == second_sent.len() == rows.worker_count()
                    &&& #[trigger] one.can_send(first_sent, true)
                    &&& #[trigger] other.can_send(second_sent, true)
                    &&& are_items_of_both(first_sent, second_sent, sent, true)
                };
            let first_taken = choose|taken: Seq<Seq<RecordBatch>>|
                {
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] first_reader.can_send(taken, true)
                    &&& rows_of_workers(first_sent) == Multiset::singleton(
                        count_different(rows_of_workers(taken), first),
                    )
                };
            let second_taken = choose|taken: Seq<Seq<RecordBatch>>|
                {
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] second_reader.can_send(taken, true)
                    &&& rows_of_workers(second_sent) == Multiset::singleton(
                        count_different(rows_of_workers(taken), second),
                    )
                };
            let taken = shared.sent();
            assert(rows.can_send(taken, true));
            same_rows_arrive(taken, first_taken);
            same_rows_arrive(taken, second_taken);
            rows_of_both_chains(first_sent, second_sent, sent);
            assert(rows_of_workers(sent) =~= Multiset::singleton(
                count_different(rows_of_workers(taken), first),
            ).insert(count_different(rows_of_workers(taken), second)));
        }
    }
    counts
}

/// A finished chain has brought all rows.
proof fn same_rows_arrive(sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>)
    requires
        arrives_at_any_worker(sent, received, true),
    ensures
        rows_of_workers(received) == rows_of_workers(sent),
{
    let (all, all_received) = (sent.flatten_alt(), received.flatten_alt());
    rows_of_workers_are_rows_of_batches(sent);
    rows_of_workers_are_rows_of_batches(received);
    fewer_items_have_fewer_rows(all, all_received, rows_in());
    fewer_items_have_fewer_rows(all_received, all, rows_in());
    assert(rows_of_workers(received) =~= rows_of_workers(sent));
}

proof fn rows_of_both_chains(
    first: Seq<Seq<RecordBatch>>,
    second: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        are_items_of_both(first, second, sent, true),
    ensures
        rows_of_workers(sent) == rows_of_workers(first).add(rows_of_workers(second)),
{
    let (all, both) = (sent.flatten_alt(), first.flatten_alt() + second.flatten_alt());
    rows_of_workers_are_rows_of_batches(sent);
    rows_of_workers_are_rows_of_batches(first);
    rows_of_workers_are_rows_of_batches(second);
    rows_of_both(first.flatten_alt(), second.flatten_alt(), rows_in());
    fewer_items_have_fewer_rows(all, both, rows_in());
    fewer_items_have_fewer_rows(both, all, rows_in());
    assert(rows_of_workers(sent) =~= rows_of_workers(first).add(rows_of_workers(second)));
}

fn count_keys_of(
    rows: RecordBatchOperatorSpec,
    types: Ghost<Seq<Type>>,
    column: usize,
) -> (count: RecordBatchOperatorSpec)
    requires
        has_keys(rows, types@, column),
    ensures
        count.worker_count() == rows.worker_count(),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            count.can_send(sent, true) ==> sent.len() == rows.worker_count() && exists|
                taken: Seq<Seq<RecordBatch>>,
            |
                {
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] rows.can_send(taken, true)
                    &&& rows_of_workers(sent) == Multiset::singleton(
                        count_different(rows_of_workers(taken), column),
                    )
                },
{
    let key = vec![column];
    let ghost key_columns = counted_columns::<HashOnlyIntKeyExtractor<Int64Type>>()->0;
    let ghost columns = key@;
    proof {
        assert(columns =~= seq![column]);
        assert(can_count_keys(rows, types@, columns, key_columns));
    }
    let counts = rows.group_by_distinct_count::<HashOnlyIntKeyExtractor<Int64Type>>(key);
    let total = AggregationSlot::new(AggregationKind::Sum, 0, physical_arrow_type(&Type::Int128));
    let slots = vec![total];
    let ghost count_types = seq![Type::Int64];
    proof {
        assert(can_be_aggregated(counts, count_types, slots@, is_wide_cell::<i128>()->0));
    }
    let result = counts.aggregate::<i128>(slots);
    proof {
        let functions = slots@.map_values(|slot: AggregationSlot| function_of(slot, count_types));
        assert(functions =~= seq![AggregateFunction::Sum(Expression::Column(0))]);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] result.can_send(sent, true) implies
            exists|taken: Seq<Seq<RecordBatch>>|
            {
                &&& taken.len() == rows.worker_count()
                &&& #[trigger] rows.can_send(taken, true)
                &&& rows_of_workers(sent) == Multiset::singleton(
                    count_different(rows_of_workers(taken), column),
                )
            } by {
            let counted = choose|counted: Seq<Seq<RecordBatch>>|
                {
                    &&& counted.len() == rows.worker_count()
                    &&& #[trigger] counts.can_send(counted, true)
                    &&& aggregate_to_any(rows_of_workers(counted), seq![], functions)(
                        rows_of_workers(sent),
                    )
                };
            let taken = choose|taken: Seq<Seq<RecordBatch>>|
                {
                    &&& taken.len() == rows.worker_count()
                    &&& #[trigger] rows.can_send(taken, true)
                    &&& count_keys(rows_of_workers(counted), rows_of_workers(taken), columns)
                };
            counts_add_up(
                rows_of_workers(counted),
                rows_of_workers(taken),
                column,
                rows_of_workers(sent),
            );
        }
    }
    result
}

/// The sum of the counts is the number of keys.
proof fn counts_add_up(counts: Rows, rows: Rows, column: usize, result: Rows)
    requires
        count_keys(counts, rows, seq![column]),
        aggregate_to_any(counts, seq![], seq![AggregateFunction::Sum(Expression::Column(0))])(
            result,
        ),
    ensures
        result == Multiset::singleton(count_different(rows, column)),
{
    let functions = seq![AggregateFunction::Sum(Expression::Column(0))];
    let results = choose|results: spec_fn(Row) -> Row| #[trigger]
        are_right_results(results, counts, seq![], functions)
            && result == Multiset::from_set(
            find_group_keys(counts, seq![]).map(|key: Row| key + results(key)),
        );
    let no_key = Seq::<Value>::empty();
    let total = results(no_key);
    assert(find_group_keys(counts, seq![]).contains(no_key));
    assert(select_group(counts, seq![], no_key) =~= counts) by {
        assert forall|row: Row| evaluate_group_key(seq![], row) == no_key by {
            assert(evaluate_group_key(seq![], row) =~= no_key);
        }
    }
    assert(can_return(functions[0], counts, total[0]));
    let keys = find_group_keys(rows, read_columns(seq![column]));
    sum_is_not_less_than_the_row_count(counts);
    if rows.len() == 0 {
        assert(rows =~= Multiset::empty());
        assert(keys =~= Set::empty());
        assert(counts.len() == 0);
    } else {
        let row = rows.choose();
        assert(rows.count(row) > 0);
        assert(rows.dom().contains(row));
        assert(keys.contains(
            evaluate_group_key(read_columns(seq![column]), row),
        ));
        assert(counts.len() > 0);
        let count = counts.choose();
        assert(counts.count(count) > 0);
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(Expression::Column(0), count) != Value::Null);
    }
    assert(total =~= count_different(rows, column));
    assert(set![no_key].map(|key: Row| key + results(key)) =~= set![total]) by {
        assert(no_key + total =~= total);
    }
    assert(result =~= Multiset::singleton(total));
}

proof fn sum_is_not_less_than_the_row_count(counts: Rows)
    requires
        forall|row: Row| #[trigger]
            counts.count(row) > 0 ==> row.len() == 1 && (row[0] matches Value::Integer(count)
                && count > 0),
    ensures
        sum(Expression::Column(0), counts) >= counts.len(),
    decreases counts.len(),
{
    if counts.len() > 0 {
        let row = counts.choose();
        let others = counts.remove(row);
        assert(counts.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies other.len() == 1 && (
        other[0] matches Value::Integer(count) && count > 0) by {
            assert(counts.count(other) > 0);
        }
        sum_is_not_less_than_the_row_count(others);
        reveal_with_fuel(evaluate, 2);
    }
}

/// What holds for all rows of the source holds for those that a reader gets.
proof fn readers_have_the_same_keys(
    reader: RecordBatchOperatorSpec,
    source: RecordBatchOperatorSpec,
    types: Seq<Type>,
    column: usize,
)
    requires
        has_keys(source, types, column),
        reader.worker_count() == source.worker_count(),
        sends_types(reader, types),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            reader.can_send(sent, is_finished) ==> exists|source_sent: Seq<Seq<RecordBatch>>|
                {
                    &&& source_sent.len() == source.worker_count()
                    &&& #[trigger] source.can_send(source_sent, is_finished)
                    &&& arrives_at_any_worker(source_sent, sent, is_finished)
                },
    ensures
        has_keys(reader, types, column),
{
    assert forall|sent: Seq<Seq<RecordBatch>>, row: Row|
        #![trigger reader.can_send(sent, false), rows_of_workers(sent).count(row)]
        sent.len() == reader.worker_count() && reader.can_send(sent, false) && rows_of_workers(
            sent,
        ).count(row) > 0 implies row[column as int] != Value::Null by {
        let source_sent = choose|source_sent: Seq<Seq<RecordBatch>>|
            {
                &&& source_sent.len() == source.worker_count()
                &&& #[trigger] source.can_send(source_sent, false)
                &&& arrives_at_any_worker(source_sent, sent, false)
            };
        rows_of_workers_are_rows_of_batches(sent);
        rows_of_workers_are_rows_of_batches(source_sent);
        fewer_items_have_fewer_rows(sent.flatten_alt(), source_sent.flatten_alt(), rows_in());
        assert(rows_of_workers(source_sent).count(row) > 0);
    }
}

} // verus!
