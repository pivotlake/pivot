//! What a chain of batches sends by its end, said so that the steps of a plan can be put
//! together: every step of the kit takes chains that send known rows, and returns a chain that
//! sends the rows that the step of the plan makes of them.

use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::added_operators::{
    a_received_batch_was_sent, all_workers_send_rows_of, are_rows_of, first_arrive_in_order,
    mapped_rows_stay_in_order,
};
use sql_semantics::facts::arrivals::{
    each_item_is_in_a_list, rows_in, rows_of_one, rows_of_two_lists,
    rows_of_workers_are_rows_of_batches, rows_of_workers_are_rows_of_items,
    taking_in_and_sending_goes_on,
};
use sql_semantics::facts::projected_rows::{project_each, projecting_each_item_projects_all};
use sql_semantics::facts::properties::{for_each_row_adds_a_row, project_adds_a_row};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, find_item_with_row, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::batch_chain::{
    BatchOrder, adds_operator, are_built_by, can_bring, can_send_batch,
};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, have_types, operator_can_send, operators_can_send, sends_types,
};
use sql_semantics::pipeline::channels::arrives_at_any_worker;
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::map::{can_return, returned_result, sends_results};
use sql_semantics::pipeline::operator::{Taken, all_rows, items_sent, items_taken};
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_workers};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, project};
use sql_semantics::sql::order::{Answers, project_in_order};
use sql_semantics::sql::value::{Row, Rows};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `chain` has sent `rows` when it is finished, in any order and from any workers, and
/// the columns of all its batches have `types`.
pub open spec fn sends_exactly(chain: RecordBatchOperatorSpec, rows: Rows, types: Seq<Type>) -> bool {
    &&& sends_types(chain, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> rows_of_workers(sent) == rows
}

/// Whether `chain` has sent one of `answers` when it is finished: one worker sends the rows of
/// the answer in their order.
pub open spec fn sends_in_order(
    chain: RecordBatchOperatorSpec,
    answers: Answers,
    types: Seq<Type>,
) -> bool {
    &&& chain.is_in_order()
    &&& sends_types(chain, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> is_an_answer(sent, answers)
}

/// Whether `chain`, whenever it is finished, has sent the values of `expressions` on the rows
/// that `input` has sent when it is finished. This also says what `chain` sends if `input`
/// does not send the same rows every time.
pub open spec fn sends_projected(
    chain: RecordBatchOperatorSpec,
    input: RecordBatchOperatorSpec,
    expressions: Seq<Expression>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
            input.can_send(taken, true) && rows_of_workers(sent) == project(
                rows_of_workers(taken),
                expressions,
            )
}

/// Whether `chain`, whenever it is finished, has sent those of the rows that `input` has sent
/// when it is finished which pass `conditions`.
pub open spec fn sends_filtered(
    chain: RecordBatchOperatorSpec,
    input: RecordBatchOperatorSpec,
    conditions: Seq<Expression>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
            input.can_send(taken, true) && rows_of_workers(sent) == filter(
                rows_of_workers(taken),
                conditions,
            )
}

/// Whether `chain`, whenever it is finished, has sent the values of `outputs` on the pairs that
/// pass `conditions`, of a row that `first` has sent when it is finished and a row that `second`
/// has.
pub open spec fn sends_joined(
    chain: RecordBatchOperatorSpec,
    first: RecordBatchOperatorSpec,
    second: RecordBatchOperatorSpec,
    conditions: Seq<Expression>,
    outputs: Seq<Expression>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        chain.can_send(sent, true) ==> exists|
            first_taken: Seq<Seq<RecordBatch>>,
            second_taken: Seq<Seq<RecordBatch>>,
        |
            {
                &&& #[trigger] first.can_send(first_taken, true)
                &&& #[trigger] second.can_send(second_taken, true)
                &&& rows_of_workers(sent) == project(
                    filter(
                        product(rows_of_workers(first_taken), rows_of_workers(second_taken)),
                        conditions,
                    ),
                    outputs,
                )
            }
}

/// Whether `row` has a value of each of `types`, or NULL.
pub open spec fn has_values_of(row: Row, types: Seq<Type>) -> bool {
    &&& row.len() == types.len()
    &&& forall|column: int|
        0 <= column < types.len() ==> is_null_or_value(row, column, #[trigger] types[column])
}

/// Every row of batches has values of the types of their columns.
pub proof fn sent_rows_have_the_types(sent: Seq<Seq<RecordBatch>>, types: Seq<Type>)
    requires
        have_types(sent, types),
    ensures
        forall|row: Row| #[trigger]
            rows_of_workers(sent).count(row) > 0 ==> has_values_of(row, types),
{
    assert forall|row: Row| #[trigger] rows_of_workers(sent).count(row) > 0 implies has_values_of(
        row,
        types,
    ) by {
        rows_of_workers_are_rows_of_batches(sent);
        let all = sent.flatten_alt();
        let i = find_item_with_row(all, rows_in(), row);
        each_item_is_in_a_list(sent, i);
        let batch = all[i];
        assert(batch.column_types() == types);
        assert(batch.rows().to_multiset().count(row) > 0);
        assert(batch.rows().contains(row));
        let position = batch.rows().index_of(row);
        assert(batch.rows()[position] == row);
        batch.values_have_their_types();
    }
}

/// A finished chain has brought all rows.
pub proof fn same_rows_arrive(sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>)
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

/// What each worker sends for the batches that it received, all workers together send for all
/// batches that were sent to them: `rows_of` says which rows a worker sends for a batch.
pub proof fn workers_send_rows_of_all_batches(
    taken: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<RecordBatch>>,
    rows_of: spec_fn(RecordBatch) -> Rows,
)
    requires
        arrives_at_any_worker(taken, received, true),
        sent.len() == received.len(),
        forall|w: int|
            0 <= w < sent.len() ==> all_rows(#[trigger] sent[w]).to_multiset() == rows_of_items(
                received[w],
                rows_of,
            ),
    ensures
        rows_of_workers(sent) == rows_of_items(taken.flatten_alt(), rows_of),
{
    let (all, all_received) = (taken.flatten_alt(), received.flatten_alt());
    let rows_sent = |batches: Seq<RecordBatch>| all_rows(batches).to_multiset();
    let rows_received = |batches: Seq<RecordBatch>| rows_of_items(batches, rows_of);
    rows_of_workers_are_rows_of_items(sent);
    rows_of_lists(received, rows_of);
    same_rows_of_each(sent, rows_sent, received, rows_received);
    fewer_items_have_fewer_rows(all_received, all, rows_of);
    fewer_items_have_fewer_rows(all, all_received, rows_of);
    assert(rows_of_workers(sent) =~= rows_of_items(all, rows_of));
}

/// The values of `expressions` on the rows of each batch are the projection of all rows.
pub proof fn mapped_rows_of_batches_are_projected(
    taken: Seq<Seq<RecordBatch>>,
    expressions: Seq<Expression>,
)
    ensures
        rows_of_items(taken.flatten_alt(), mapped_rows_in(evaluate_all(expressions))) == project(
            rows_of_workers(taken),
            expressions,
        ),
{
    let map = evaluate_all(expressions);
    let mapped_rows = mapped_rows_in(map);
    let all = taken.flatten_alt();
    let projected = |batch: RecordBatch| project(rows_in()(batch), expressions);
    assert forall|i: int| 0 <= i < all.len() implies mapped_rows(#[trigger] all[i]) == projected(
        all[i],
    ) by {
        project_each(all[i].rows(), expressions);
        assert(all[i].rows().map_values(map) =~= all[i].rows().map_values(
            |row: Row| evaluate_each(expressions, row),
        ));
    }
    same_rows_of_each(all, mapped_rows, all, projected);
    projecting_each_item_projects_all(all, rows_in(), expressions);
    rows_of_workers_are_rows_of_batches(taken);
}

/// The columns of every batch that a chain can send have the types that it sends.
pub proof fn batches_have_the_types(chain: RecordBatchOperatorSpec, types: Seq<Type>)
    requires
        sends_types(chain, types),
    ensures
        forall|batch: RecordBatch| #[trigger]
            can_send_batch(chain, batch) ==> batch.column_types() == types,
{
    assert forall|batch: RecordBatch| #[trigger] can_send_batch(chain, batch) implies
        batch.column_types() == types by {
        let (sent, is_finished, w, i) = choose|
            sent: Seq<Seq<RecordBatch>>,
            is_finished: bool,
            w: int,
            i: int,
        |
            {
                &&& sent.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(sent, is_finished)
                &&& 0 <= w < sent.len()
                &&& 0 <= i < sent[w].len()
                &&& #[trigger] sent[w][i] == batch
            };
        assert(have_types(sent, types));
    }
}

/// The values of all `expressions` on a row.
pub open spec fn evaluate_all(expressions: Seq<Expression>) -> spec_fn(Row) -> Row {
    |row: Row| evaluate_each(expressions, row)
}

/// The rows that `map` makes of the rows of a batch.
pub open spec fn mapped_rows_in(map: spec_fn(Row) -> Row) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| batch.rows().map_values(map).to_multiset()
}

/// Whether `function` can be called for every batch whose columns have `types`, and returns a
/// batch with the rows that `map` makes of its rows, in the same order, in columns of
/// `result_types`.
#[verifier::prophetic]
pub open spec fn maps_batches<F: FnMut(RecordBatch) -> UnaryResult<RecordBatch>>(
    function: F,
    types: Seq<Type>,
    map: spec_fn(Row) -> Row,
    result_types: Seq<Type>,
) -> bool {
    &&& forall|batch: RecordBatch|
        batch.column_types() == types ==> #[trigger] function.requires((batch,))
    &&& forall|batch: RecordBatch, result: RecordBatch|
        batch.column_types() == types && #[trigger] function.ensures((batch,), Ok(result)) ==> {
            &&& result.rows() == batch.rows().map_values(map)
            &&& result.column_types() == result_types
        }
}

/// What an operator that calls such a function for each batch has sent: batches with columns of
/// `result_types`, which have the mapped rows of the batches that it took in.
proof fn one_map_sends_mapped_rows<F: FnMut(RecordBatch) -> UnaryResult<RecordBatch>>(
    function: F,
    types: Seq<Type>,
    map: spec_fn(Row) -> Row,
    result_types: Seq<Type>,
    history: Seq<Taken<RecordBatch, RecordBatch>>,
    is_finished: bool,
)
    requires
        maps_batches(function, types, map, result_types),
        (sends_results::<RecordBatch, RecordBatch, F>(function).allows)(history, is_finished),
        forall|i: int| 0 <= i < history.len() ==> (#[trigger] history[i]).item.column_types() == types,
    ensures
        forall|i: int|
            0 <= i < items_sent(history).len() ==> (#[trigger] items_sent(history)[i]).column_types()
                == result_types,
        all_rows(items_sent(history)).to_multiset().subset_of(
            rows_of_items(items_taken(history), mapped_rows_in(map)),
        ),
        is_finished ==> all_rows(items_sent(history)).to_multiset() == rows_of_items(
            items_taken(history),
            mapped_rows_in(map),
        ),
    decreases history.len(),
{
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::<RecordBatch>::empty());
        assert(items_taken(history) =~= Seq::<RecordBatch>::empty());
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
    } else {
        let earlier = history.drop_last();
        let Taken { item, sent } = history.last();
        assert(history =~= earlier.push(Taken { item, sent }));
        assert forall|i: int| 0 <= i < earlier.len() implies {
            let Taken { item, sent } = #[trigger] earlier[i];
            sent.len() == 1 && can_return(function, item, sent[0])
        } by {
            assert(earlier[i] == history[i]);
        }
        one_map_sends_mapped_rows(function, types, map, result_types, earlier, true);
        taking_in_and_sending_goes_on(earlier, item, sent);
        rows_of_two_lists(items_sent(earlier), sent);
        vstd::seq_lib::lemma_multiset_commutative(all_rows(items_sent(earlier)), all_rows(sent));
        let taken = items_taken(earlier);
        assert(taken.push(item).drop_last() =~= taken);
        assert(rows_of_items(taken.push(item), mapped_rows_in(map)) == rows_of_items(
            taken,
            mapped_rows_in(map),
        ).add(mapped_rows_in(map)(item)));
        if sent.len() == 1 {
            assert(sent =~= seq![sent[0]]);
            rows_of_one(sent[0]);
            returned_result(function, item, sent[0]);
        } else {
            assert(sent =~= Seq::<RecordBatch>::empty());
            assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::<Row>::empty());
        }
        assert forall|i: int| 0 <= i < items_sent(history).len() implies (
        #[trigger] items_sent(history)[i]).column_types() == result_types by {
            if i < items_sent(earlier).len() {
                assert(items_sent(history)[i] == items_sent(earlier)[i]);
            }
        }
    }
}

/// A projection of a projection is one projection, if `both` has on every row the values that
/// `outer` has on the values of `inner`.
pub proof fn projection_of_projection(
    rows: Rows,
    inner: Seq<Expression>,
    outer: Seq<Expression>,
    both: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger]
            evaluate_each(outer, evaluate_each(inner, row)) == evaluate_each(both, row),
    ensures
        project(project(rows, inner), outer) == project(rows, both),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let row = rows.choose();
        let others = rows.remove(row);
        projection_of_projection(others, inner, outer, both);
        assert(rows =~= others.insert(row));
        project_adds_a_row(others, inner, row);
        project_adds_a_row(project(others, inner), outer, evaluate_each(inner, row));
        project_adds_a_row(others, both, row);
    }
}

/// A copy of a list of columns, for a step that needs it twice or on every worker.
pub fn copy_columns(columns: &Vec<usize>) -> (copy: Vec<usize>)
    ensures
        copy@ == columns@,
{
    let mut copy: Vec<usize> = Vec::with_capacity(columns.len());
    for i in 0..columns.len()
        invariant
            copy.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy[j] == columns[j],
    {
        copy.push(columns[i]);
    }
    assert(copy@ =~= columns@);
    copy
}

/// The rows that `map` makes of `rows`, one of each.
pub open spec fn map_rows(rows: Rows, map: spec_fn(Row) -> Row) -> Rows {
    for_each_row(rows, |row: Row| Multiset::singleton(map(row)))
}

/// The mapped rows of a list are the mapped rows of each.
pub proof fn map_each_row(rows: Seq<Row>, map: spec_fn(Row) -> Row)
    ensures
        map_rows(rows.to_multiset(), map) == rows.map_values(map).to_multiset(),
    decreases rows.len(),
{
    let create = |row: Row| Multiset::singleton(map(row));
    if rows.len() == 0 {
        assert(rows.to_multiset() =~= Multiset::empty());
        assert(rows.map_values(map) =~= Seq::<Row>::empty());
    } else {
        let (earlier, last) = (rows.drop_last(), rows.last());
        map_each_row(earlier, map);
        assert(rows =~= earlier.push(last));
        assert(rows.to_multiset() =~= earlier.to_multiset().insert(last));
        for_each_row_adds_a_row(earlier.to_multiset(), create, last);
        assert(rows.map_values(map) =~= earlier.map_values(map).push(map(last)));
        assert(map_rows(rows.to_multiset(), map) =~= rows.map_values(map).to_multiset());
    }
}

/// The mapped rows of two bags together are those of each.
pub proof fn map_rows_of_both(first: Rows, second: Rows, map: spec_fn(Row) -> Row)
    ensures
        map_rows(first.add(second), map) == map_rows(first, map).add(map_rows(second, map)),
    decreases second.len(),
{
    let create = |row: Row| Multiset::singleton(map(row));
    if second.len() == 0 {
        assert(first.add(second) =~= first);
        assert(map_rows(first, map).add(map_rows(second, map)) =~= map_rows(first, map));
    } else {
        let row = second.choose();
        let others = second.remove(row);
        map_rows_of_both(first, others, map);
        assert(first.add(second) =~= first.add(others).insert(row));
        assert(second =~= others.insert(row));
        for_each_row_adds_a_row(first.add(others), create, row);
        for_each_row_adds_a_row(others, create, row);
        assert(map_rows(first.add(second), map) =~= map_rows(first, map).add(
            map_rows(second, map),
        ));
    }
}

/// The mapped rows of each batch are the mapped rows of all batches.
pub proof fn mapped_rows_of_batches_are_mapped(
    batches: Seq<RecordBatch>,
    map: spec_fn(Row) -> Row,
)
    ensures
        rows_of_items(batches, mapped_rows_in(map)) == map_rows(
            rows_of_items(batches, rows_in()),
            map,
        ),
    decreases batches.len(),
{
    if batches.len() == 0 {
        assert(map_rows(Multiset::<Row>::empty(), map) =~= Multiset::<Row>::empty());
    } else {
        let (earlier, last) = (batches.drop_last(), batches.last());
        mapped_rows_of_batches_are_mapped(earlier, map);
        map_each_row(last.rows(), map);
        map_rows_of_both(rows_of_items(earlier, rows_in()), rows_in()(last), map);
    }
}

/// A step of a plan that only reads one row at a time: if the closures that `builder` returns
/// make of each row of a batch what `map` says, then the chain with them sends the mapped rows
/// of the batches that `chain` sends.
pub proof fn mapped_rows_are_sent<F: FnMut(RecordBatch) -> UnaryResult<RecordBatch>, FB: Fn() -> F>(
    mapped: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    builder: FB,
    types: Seq<Type>,
    map: spec_fn(Row) -> Row,
    result_types: Seq<Type>,
)
    requires
        sends_types(chain, types),
        exists|functions: Seq<F>|
            {
                &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
                &&& adds_operator(
                    mapped,
                    chain,
                    functions.map_values(|function: F| sends_results(function)),
                )
            },
        forall|function: F| #[trigger]
            builder.ensures((), function) ==> maps_batches(function, types, map, result_types),
    ensures
        mapped.worker_count() == chain.worker_count(),
        sends_types(mapped, result_types),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            mapped.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
                chain.can_send(taken, true) && rows_of_workers(sent) == rows_of_items(
                    taken.flatten_alt(),
                    mapped_rows_in(map),
                ),
{
    let functions = choose|functions: Seq<F>|
        {
            &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
            &&& adds_operator(
                mapped,
                chain,
                functions.map_values(|function: F| sends_results(function)),
            )
        };
    let definitions = functions.map_values(|function: F| sends_results(function));
    let mapped_rows = mapped_rows_in(map);
    batches_have_the_types(chain, types);
    assert forall|w: int| 0 <= w < functions.len() implies maps_batches(
        #[trigger] functions[w],
        types,
        map,
        result_types,
    ) by {
        assert(builder.ensures((), functions[w]));
    }
    // What the operator of one worker sends.
    assert forall|w: int, taken: Seq<RecordBatch>, sent: Seq<RecordBatch>, is_finished: bool|
        {
            &&& 0 <= w < definitions.len()
            &&& forall|i: int| 0 <= i < taken.len() ==> can_send_batch(chain, #[trigger] taken[i])
            &&& #[trigger] operator_can_send(definitions[w], taken, sent, is_finished)
        } implies {
        &&& are_rows_of(all_rows(sent).to_multiset(), taken, mapped_rows, mapped_rows, is_finished)
        &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == result_types
    } by {
        let history = choose|history: Seq<Taken<RecordBatch, RecordBatch>>|
            {
                &&& #[trigger] (definitions[w].allows)(history, is_finished)
                &&& items_taken(history) == taken
                &&& items_sent(history) == sent
            };
        assert forall|i: int| 0 <= i < history.len() implies (#[trigger] history[i]).item.column_types()
            == types by {
            assert(taken[i] == history[i].item);
        }
        one_map_sends_mapped_rows(functions[w], types, map, result_types, history, is_finished);
    }
    all_workers_send_rows_of(mapped, chain, definitions, mapped_rows, mapped_rows);
    // The types of everything that is sent.
    assert forall|next_sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        mapped.can_send(next_sent, is_finished) implies have_types(next_sent, result_types) by {
        let (sent, received) = choose|sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>|
            {
                &&& sent.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(sent, is_finished)
                &&& #[trigger] can_bring(chain, sent, received, is_finished)
                &&& operators_can_send(definitions, received, next_sent, is_finished)
            };
        assert forall|w: int, i: int| 0 <= w < next_sent.len() && 0 <= i < next_sent[w].len() implies (
        #[trigger] next_sent[w][i]).column_types() == result_types by {
            assert forall|k: int| 0 <= k < received[w].len() implies can_send_batch(
                chain,
                #[trigger] received[w][k],
            ) by {
                a_received_batch_was_sent(chain, sent, received, is_finished, w, k);
            }
            assert(operator_can_send(definitions[w], received[w], next_sent[w], is_finished));
        }
    }
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] mapped.can_send(sent, true) implies exists|
        taken: Seq<Seq<RecordBatch>>,
    | #[trigger]
        chain.can_send(taken, true) && rows_of_workers(sent) == rows_of_items(
            taken.flatten_alt(),
            mapped_rows,
        ) by {
        let taken = choose|taken: Seq<Seq<RecordBatch>>|
            {
                &&& taken.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(taken, true)
                &&& are_rows_of(
                    rows_of_workers(sent),
                    taken.flatten_alt(),
                    mapped_rows,
                    mapped_rows,
                    true,
                )
            };
        assert(rows_of_workers(sent) =~= rows_of_items(taken.flatten_alt(), mapped_rows));
        assert(chain.can_send(taken, true));
    }
}

/// The same for a step that makes the values of `expressions` of each row: the chain sends the
/// projection of what `chain` sends, and keeps its order.
pub proof fn mapped_rows_are_projected<
    F: FnMut(RecordBatch) -> UnaryResult<RecordBatch>,
    FB: Fn() -> F,
>(
    mapped: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    builder: FB,
    types: Seq<Type>,
    expressions: Seq<Expression>,
    result_types: Seq<Type>,
)
    requires
        sends_types(chain, types),
        mapped.is_in_order() == chain.is_in_order(),
        exists|functions: Seq<F>|
            {
                &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
                &&& adds_operator(
                    mapped,
                    chain,
                    functions.map_values(|function: F| sends_results(function)),
                )
            },
        forall|function: F| #[trigger]
            builder.ensures((), function) ==> maps_batches(
                function,
                types,
                evaluate_all(expressions),
                result_types,
            ),
    ensures
        mapped.worker_count() == chain.worker_count(),
        sends_types(mapped, result_types),
        sends_projected(mapped, chain, expressions),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_exactly(
                mapped,
                project(rows, expressions),
                result_types,
            ),
        forall|answers: Answers| #[trigger]
            sends_in_order(chain, answers, types) ==> sends_in_order(
                mapped,
                project_in_order(answers, expressions),
                result_types,
            ),
{
    let map = evaluate_all(expressions);
    let functions = choose|functions: Seq<F>|
        {
            &&& #[trigger] are_built_by(functions, builder, chain.worker_count())
            &&& adds_operator(
                mapped,
                chain,
                functions.map_values(|function: F| sends_results(function)),
            )
        };
    batches_have_the_types(chain, types);
    assert forall|w: int| 0 <= w < functions.len() implies maps_batches(
        #[trigger] functions[w],
        types,
        map,
        result_types,
    ) by {
        assert(builder.ensures((), functions[w]));
    }
    mapped_rows_are_sent(mapped, chain, builder, types, map, result_types);
    // The rows without an order.
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] mapped.can_send(sent, true) implies exists|
        taken: Seq<Seq<RecordBatch>>,
    | #[trigger]
        chain.can_send(taken, true) && rows_of_workers(sent) == project(
            rows_of_workers(taken),
            expressions,
        ) by {
        let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
            chain.can_send(taken, true) && rows_of_workers(sent) == rows_of_items(
                taken.flatten_alt(),
                mapped_rows_in(map),
            );
        mapped_rows_of_batches_are_projected(taken, expressions);
        assert(chain.can_send(taken, true) && rows_of_workers(sent) == project(
            rows_of_workers(taken),
            expressions,
        ));
    }
    assert forall|rows: Rows| #[trigger] sends_exactly(chain, rows, types) implies sends_exactly(
        mapped,
        project(rows, expressions),
        result_types,
    ) by {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            mapped.can_send(sent, true) implies rows_of_workers(sent) == project(
            rows,
            expressions,
        ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                chain.can_send(taken, true) && rows_of_workers(sent) == project(
                    rows_of_workers(taken),
                    expressions,
                );
        }
    }
    // The rows in an order.
    assert forall|answers: Answers| #[trigger] sends_in_order(chain, answers, types) implies
        sends_in_order(mapped, project_in_order(answers, expressions), result_types) by {
        assert forall|w: int, batch: RecordBatch, result: RecordBatch|
            0 <= w < functions.len() && can_send_batch(chain, batch) && #[trigger] can_return(
                functions[w],
                batch,
                result,
            ) implies result.rows() == batch.rows().map_values(map) by {
            returned_result(functions[w], batch, result);
        }
        mapped_rows_stay_in_order(mapped, chain, functions, map);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            mapped.can_send(sent, true) implies is_an_answer(
            sent,
            project_in_order(answers, expressions),
        ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>|
                {
                    &&& taken.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(taken, true)
                    &&& forall|rows: Seq<Row>| #[trigger]
                        arrive_in_order(taken, rows) ==> first_arrive_in_order(
                            sent,
                            rows.map_values(map),
                            true,
                        )
                };
            let rows = choose|rows: Seq<Row>| #[trigger] arrive_in_order(taken, rows) && answers(rows);
            let first = choose|first: Seq<Row>|
                {
                    &&& #[trigger] arrive_in_order(sent, first)
                    &&& first.is_prefix_of(rows.map_values(map))
                    &&& first == rows.map_values(map)
                };
            assert(first =~= rows.map_values(|row: Row| evaluate_each(expressions, row)));
            assert(project_in_order(answers, expressions)(first));
        }
    }
}

/// The chain that a function returns, for a plan whose rows are in an order.
pub fn return_in_order(
    chain: RecordBatchOperatorSpec,
    Ghost(answers): Ghost<Answers>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (answer: BoxedChain<RecordBatch>)
    requires
        sends_in_order(chain, answers, types),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(sent, answers),
{
    chain.into_spec()
}

} // verus!
