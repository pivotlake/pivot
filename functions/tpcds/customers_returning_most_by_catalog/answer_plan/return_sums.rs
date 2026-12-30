//! The chain that adds up the returns of the year. Its first operator looks up the state of each
//! return and sends it to the worker of its customer, and the second one adds up what comes.

use super::address_states::{StatePart, join_with_states};
use super::address_table::{are_right_parts, states_in_part};
use super::chain_lists::{items_of_all_lists_are_alike, same_items_have_the_same_rows};
use super::customer_lists::Returned;
use super::kit_rows::sends_exactly;
use super::returned_rows::{customer_value, row_of, rows_before};
use super::split_returns::{
    ReturnChunk, SplitReturns, all_places, are_address_rows, are_chunks, are_entries_for,
    is_entry_for, joined_rows_in, return_types, rows_in_chunk, split_returns_is_proved,
    splits_returns,
};
use super::state_parts::{address_types, pack_states};
use super::sum_batches::sent_types;
use super::sum_returns::{
    SumReturns, are_key_batches, rows_of_worker, sum_returns_is_proved, sums_returns,
};
use arrow_array::RecordBatch;
use dispatch::{
    DataFlowDispatcher, RecordBatchOperatorSpec, return_to_worker_mpsc, stealable_fifo,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, received_batches_have_types, received_items_are_for_the_worker,
    rows_in, rows_of_workers_are_rows_of_batches,
};
use sql_semantics::facts::joined_rows::nothing_matches;
use sql_semantics::facts::row_bags::{
    filtering_a_list_filters_its_bag, filtering_each_item_filters_all,
    items_without_rows_do_not_matter, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, have_types, operator_can_send, operators_can_send, sends_types,
    worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec, all_rows};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The number of a customer: 0 for NULL, and one more than its key otherwise.
pub open spec fn customer_number(value: Value) -> int {
    match value {
        Value::Integer(key) => key + 1,
        _ => 0,
    }
}

/// Whether the worker adds up the returns of the customer of a row, which is its second column.
pub open spec fn is_of_worker(worker: int, worker_count: int) -> spec_fn(Row) -> bool {
    |row: Row| customer_number(row[1]) % worker_count == worker
}

/// What the first `end` workers send for the returns.
pub open spec fn rows_of_first(keys: Rows, returned: Rows, worker_count: int, end: int) -> Rows
    decreases end,
{
    if end <= 0 {
        Multiset::empty()
    } else {
        rows_of_first(keys, returned, worker_count, end - 1).add(
            rows_of_worker(keys, returned.filter(is_of_worker(end - 1, worker_count))),
        )
    }
}

proof fn entries_are_of_their_worker(
    entries: Seq<Returned>,
    worker: int,
    worker_count: int,
    end: int,
)
    requires
        are_entries_for(entries, worker, worker_count),
        0 <= end <= entries.len(),
    ensures
        forall|row: Row| #[trigger]
            rows_before(all_places(), entries, end).count(row) > 0 ==> is_of_worker(
                worker,
                worker_count,
            )(row),
    decreases end,
{
    if end > 0 {
        entries_are_of_their_worker(entries, worker, worker_count, end - 1);
        let entry = entries[end - 1];
        assert(is_entry_for(entry, worker, worker_count));
        let (number, step) = (entry.customer as int, all_places().step);
        assert(number * step == number) by (nonlinear_arith)
            requires
                step == 1,
        ;
        assert(all_places().number_at(number) == number);
        assert(row_of(all_places(), entry)[1] == customer_value(entry.customer as int));
        assert(customer_number(customer_value(entry.customer as int)) == entry.customer);
        let earlier = rows_before(all_places(), entries, end - 1);
        let last = row_of(all_places(), entry);
        assert(is_of_worker(worker, worker_count)(last));
        assert forall|row: Row| #[trigger]
            rows_before(all_places(), entries, end).count(row) > 0 implies is_of_worker(
            worker,
            worker_count,
        )(row) by {
            assert(rows_before(all_places(), entries, end) == earlier.insert(last));
            if row != last {
                assert(earlier.count(row) > 0);
            }
        }
    }
}

/// A chunk only has rows of its worker.
proof fn chunk_has_rows_of_its_worker(chunk: ReturnChunk, worker_count: int, worker: int)
    requires
        chunk.is_right(worker_count),
    ensures
        rows_in_chunk()(chunk).filter(is_of_worker(worker, worker_count)) == if chunk.owner
            == worker {
            rows_in_chunk()(chunk)
        } else {
            Multiset::empty()
        },
{
    let rows = rows_in_chunk()(chunk);
    entries_are_of_their_worker(
        chunk.entries@,
        chunk.owner as int,
        worker_count,
        chunk.entries.len() as int,
    );
    if chunk.owner == worker {
        assert(rows.filter(is_of_worker(worker, worker_count)) =~= rows);
    } else {
        assert(rows.filter(is_of_worker(worker, worker_count)) =~= Multiset::empty());
    }
}

/// The rows of the chunks for one worker.
proof fn rows_for_worker(chunks: Seq<ReturnChunk>, worker_count: int, worker: int)
    requires
        are_chunks(chunks, worker_count),
    ensures
        rows_of_items(chunks.filter(|chunk: ReturnChunk| chunk.owner == worker), rows_in_chunk())
            == rows_of_items(chunks, rows_in_chunk()).filter(is_of_worker(worker, worker_count)),
{
    let is_own = |chunk: ReturnChunk| chunk.owner == worker;
    let is_included = is_of_worker(worker, worker_count);
    let own_rows = |chunk: ReturnChunk|
        if is_own(chunk) {
            rows_in_chunk()(chunk)
        } else {
            Multiset::<Row>::empty()
        };
    let own = chunks.filter(is_own);
    let filtered = |chunk: ReturnChunk| rows_in_chunk()(chunk).filter(is_included);
    filtering_each_item_filters_all(chunks, rows_in_chunk(), is_included);
    assert forall|i: int| 0 <= i < chunks.len() implies filtered(#[trigger] chunks[i])
        == own_rows(chunks[i]) by {
        chunk_has_rows_of_its_worker(chunks[i], worker_count, worker);
    }
    same_rows_of_each(chunks, filtered, chunks, own_rows);
    filtering_a_list_filters_its_bag(chunks, is_own);
    items_without_rows_do_not_matter(own, chunks, is_own, own_rows);
    assert forall|i: int| 0 <= i < own.len() implies own_rows(#[trigger] own[i])
        == rows_in_chunk()(own[i]) by {
        assert(own.to_multiset().contains(own[i]));
        assert(is_own(own[i]));
    }
    same_rows_of_each(own, own_rows, own, rows_in_chunk());
}

/// The rows that all workers sent, going by those of each.
proof fn workers_send_their_rows(
    sent: Seq<Seq<RecordBatch>>,
    keys: Rows,
    returned: Rows,
    worker_count: int,
)
    requires
        forall|w: int|
            0 <= w < sent.len() ==> all_rows(#[trigger] sent[w]).to_multiset() == rows_of_worker(
                keys,
                returned.filter(is_of_worker(w, worker_count)),
            ),
    ensures
        rows_of_workers(sent) == rows_of_first(keys, returned, worker_count, sent.len() as int),
    decreases sent.len(),
{
    if sent.len() > 0 {
        let earlier = sent.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies all_rows(
            #[trigger] earlier[w],
        ).to_multiset() == rows_of_worker(
            keys,
            returned.filter(is_of_worker(w, worker_count)),
        ) by {
            assert(earlier[w] == sent[w]);
        }
        workers_send_their_rows(earlier, keys, returned, worker_count);
        assert(sent.last() == sent[sent.len() - 1]);
    }
}

/// Everything that a chain sent, as one list of batches.
proof fn all_batches_are_sent(
    chain: RecordBatchOperatorSpec,
    batches: BoxedChain<RecordBatch>,
    all: Seq<RecordBatch>,
    rows: Rows,
    types: Seq<Type>,
)
    requires
        sends_exactly(chain, rows, types),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) ==> chain.can_send(sent, is_finished),
        can_be_all_sent(batches, all),
    ensures
        forall|b: int| 0 <= b < all.len() ==> (#[trigger] all[b]).column_types() == types,
        rows_of_items(all, rows_in()) == rows,
{
    let sent = choose|sent: Seq<Seq<RecordBatch>>|
        {
            &&& sent.len() == batches.worker_count()
            &&& #[trigger] batches.can_send(sent, true)
            &&& all.to_multiset() == sent.flatten_alt().to_multiset()
        };
    assert(chain.can_send(sent, true));
    rows_of_workers_are_rows_of_batches(sent);
    same_items_have_the_same_rows(all, sent.flatten_alt(), rows_in());
    let has_types = |batch: RecordBatch| batch.column_types() == types;
    items_of_all_lists_are_alike(sent, has_types);
    assert forall|b: int| 0 <= b < all.len() implies (#[trigger] all[b]).column_types()
        == types by {
        let together = sent.flatten_alt();
        assert(all.to_multiset().contains(all[b]));
        assert(together.to_multiset().contains(all[b]));
        assert(has_types(together[together.index_of(all[b])]));
    }
}

/// The parts that a chain sent, as one list.
proof fn all_parts_are_sent(parts: BoxedChain<StatePart>, all: Seq<StatePart>, states: Rows)
    requires
        forall|sent: Seq<Seq<StatePart>>| #[trigger]
            parts.can_send(sent, true) ==> are_right_parts(sent.flatten_alt()) && rows_of_items(
                sent.flatten_alt(),
                states_in_part(),
            ) == states,
        can_be_all_sent(parts, all),
    ensures
        are_right_parts(all),
        rows_of_items(all, states_in_part()) == states,
{
    let sent = choose|sent: Seq<Seq<StatePart>>|
        {
            &&& sent.len() == parts.worker_count()
            &&& #[trigger] parts.can_send(sent, true)
            &&& all.to_multiset() == sent.flatten_alt().to_multiset()
        };
    let together = sent.flatten_alt();
    same_items_have_the_same_rows(all, together, states_in_part());
    assert forall|p: int| 0 <= p < all.len() implies (#[trigger] all[p]).is_right() by {
        assert(all.to_multiset().contains(all[p]));
        assert(together.to_multiset().contains(all[p]));
        assert(together[together.index_of(all[p])].is_right());
    }
}

/// The join has for all batches together what it has for each.
proof fn batches_are_joined(batches: Seq<RecordBatch>, states: Rows)
    ensures
        rows_of_items(batches, joined_rows_in(states)) == join_with_states(
            states,
            rows_of_items(batches, rows_in()),
        ),
    decreases batches.len(),
{
    if batches.len() == 0 {
        let nothing = Multiset::<Row>::empty();
        nothing_matches(states, nothing, super::plan_parts::is_address_of_return());
        assert(join_with_states(states, nothing) =~= nothing);
    } else {
        batches_are_joined(batches.drop_last(), states);
        super::address_states::join_both_returned(
            states,
            rows_of_items(batches.drop_last(), rows_in()),
            rows_in()(batches.last()),
        );
    }
}

/// Creates the operator that sends the returns on, once the addresses are there.
fn split_with_addresses(worker_count: usize, states: Ghost<Rows>) -> (create: impl FnOnce(
    AllSent<StatePart>,
) -> SplitReturns)
    requires
        worker_count > 0,
    ensures
        forall|parts: AllSent<StatePart>|
            are_right_parts(parts@) && rows_of_items(parts@, states_in_part()) == states@
                && are_address_rows(states@) ==> #[trigger] creates_after(
                create,
                parts,
                splits_returns(states@, worker_count as int),
            ),
{
    move |parts: AllSent<StatePart>| -> (operator: SplitReturns)
        requires
            worker_count > 0,
            are_right_parts(parts@),
            rows_of_items(parts@, states_in_part()) == states@,
            are_address_rows(states@),
        ensures
            operator.invariant(),
            operator.definition() == splits_returns(states@, worker_count as int),
            operator.history() == Seq::<Taken<RecordBatch, ReturnChunk>>::empty(),
        { SplitReturns::create(parts, worker_count, states) }
}

/// Creates the operator that adds up, once the wanted customers are known.
fn sum_with_customers(worker: usize, worker_count: usize, keys: Ghost<Rows>) -> (create: impl FnOnce(
    AllSent<RecordBatch>,
) -> SumReturns)
    requires
        worker < worker_count,
    ensures
        forall|batches: AllSent<RecordBatch>|
            are_key_batches(batches@) && rows_of_items(batches@, rows_in()) == keys@
                ==> #[trigger] creates_after(
                create,
                batches,
                sums_returns(keys@, worker as int, worker_count as int),
            ),
{
    move |batches: AllSent<RecordBatch>| -> (operator: SumReturns)
        requires
            worker < worker_count,
            are_key_batches(batches@),
            rows_of_items(batches@, rows_in()) == keys@,
        ensures
            operator.invariant(),
            operator.definition() == sums_returns(keys@, worker as int, worker_count as int),
            operator.history() == Seq::<Taken<ReturnChunk, RecordBatch>>::empty(),
        { SumReturns::create(batches, worker, worker_count, keys) }
}

/// What each worker does with the returns that it reads.
spec fn splitting(states: Rows, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, ReturnChunk>,
> {
    Seq::new(worker_count, |w: int| splits_returns(states, worker_count as int))
}

/// What each worker does with the returns of its customers.
spec fn summing(keys: Rows, worker_count: nat) -> Seq<
    OperatorDefinition<ReturnChunk, RecordBatch>,
> {
    Seq::new(worker_count, |w: int| sums_returns(keys, w, worker_count as int))
}

/// All chunks that are sent are right, and at the end have the joined rows.
proof fn chunks_have_the_joined_rows(
    states: Rows,
    returned: Rows,
    count: int,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<ReturnChunk>>,
    is_finished: bool,
)
    requires
        received.len() == count,
        arrives_at_any_worker(scanned, received, is_finished),
        is_finished ==> rows_of_workers(scanned) == returned,
        operators_can_send(splitting(states, count as nat), received, sent, is_finished),
    ensures
        are_chunks(sent.flatten_alt(), count),
        is_finished ==> rows_of_items(sent.flatten_alt(), rows_in_chunk()) == join_with_states(
            states,
            returned,
        ),
{
    let definitions = splitting(states, count as nat);
    let is_right = |chunk: ReturnChunk| chunk.is_right(count);
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies is_right(
        #[trigger] sent[w][i],
    ) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
    }
    items_of_all_lists_are_alike(sent, is_right);
    assert forall|i: int| 0 <= i < sent.flatten_alt().len() implies (
    #[trigger] sent.flatten_alt()[i]).is_right(count) by {
        assert(is_right(sent.flatten_alt()[i]));
    }
    if is_finished {
        let joined = joined_rows_in(states);
        assert forall|w: int| 0 <= w < sent.len() implies rows_of_items(
            #[trigger] sent[w],
            rows_in_chunk(),
        ) == rows_of_items(received[w], joined) by {
            assert(operator_can_send(definitions[w], received[w], sent[w], true));
        }
        same_rows_of_each(
            sent,
            |items: Seq<ReturnChunk>| rows_of_items(items, rows_in_chunk()),
            received,
            |items: Seq<RecordBatch>| rows_of_items(items, joined),
        );
        rows_of_lists(sent, rows_in_chunk());
        rows_of_lists(received, joined);
        same_items_have_the_same_rows(scanned.flatten_alt(), received.flatten_alt(), joined);
        batches_are_joined(scanned.flatten_alt(), states);
        rows_of_workers_are_rows_of_batches(scanned);
    }
}

/// Sends the returns with the state of their address to the workers of their customers.
fn send_chunks(
    returned: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    dispatcher: &DataFlowDispatcher,
    Ghost(returned_rows): Ghost<Rows>,
    Ghost(states): Ghost<Rows>,
) -> (chunks: BoxedChain<ReturnChunk>)
    requires
        returned.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, returned_rows, return_types()),
        sends_exactly(addresses, states, address_types()),
        are_address_rows(states),
    ensures
        chunks.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<ReturnChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) ==> {
                &&& are_chunks(sent.flatten_alt(), worker_count(*dispatcher) as int)
                &&& is_finished ==> rows_of_items(sent.flatten_alt(), rows_in_chunk())
                    == join_with_states(states, returned_rows)
            },
{
    let count = dispatcher.worker_count();
    let batches = returned.into_spec();
    let parts = pack_states(addresses, Ghost(states));
    let ghost definitions = splitting(states, count as nat);
    let ghost definitions_after = |items: Seq<StatePart>| definitions;
    proof {
        assert forall|all: Seq<StatePart>| #[trigger] can_be_all_sent(parts, all) implies
            are_right_parts(all) && rows_of_items(all, states_in_part()) == states by {
            all_parts_are_sent(parts, all, states);
        }
    }
    let mut create = Vec::new();
    for worker in 0..count
        invariant
            count > 0,
            create.len() == worker,
            forall|all: AllSent<StatePart>, w: int|
                are_right_parts(all@) && rows_of_items(all@, states_in_part()) == states
                    && are_address_rows(states) && 0 <= w < create.len()
                    ==> #[trigger] creates_after(
                    create[w],
                    all,
                    splits_returns(states, count as int),
                ),
    {
        create.push(split_with_addresses(count, Ghost(states)));
    }
    let channels = stealable_fifo(dispatcher.topology());
    proof {
        assert forall|all: AllSent<StatePart>, w: int|
            can_be_all_sent(parts, all@) && 0 <= w
                < create.len() implies #[trigger] creates_after(
            create[w],
            all,
            definitions_after(all@)[w],
        ) by {}
        assert forall|
            all: Seq<StatePart>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(parts, all) && sent.len() == count
                && batches.can_send(sent, false) && #[trigger] channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            assert(returned.can_send(sent, false));
            received_batches_have_types(sent, received, return_types());
        }
        split_returns_is_proved();
    }
    let chunks = chain_after(batches, parts, channels, create, Ghost(definitions_after));
    proof {
        assert forall|sent: Seq<Seq<ReturnChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) implies {
            &&& are_chunks(sent.flatten_alt(), count as int)
            &&& is_finished ==> rows_of_items(sent.flatten_alt(), rows_in_chunk())
                == join_with_states(states, returned_rows)
        } by {
            if !is_before_start(sent, is_finished) {
                let (all, scanned, received) = choose|
                    all: Seq<StatePart>,
                    scanned: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(parts, all)
                        &&& scanned.len() == count
                        &&& #[trigger] batches.can_send(scanned, is_finished)
                        &&& #[trigger] channels.can_deliver(scanned, received, is_finished)
                        &&& operators_can_send(
                            definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                assert(returned.can_send(scanned, is_finished));
                assert(arrives_at_any_worker(scanned, received, is_finished));
                chunks_have_the_joined_rows(
                    states,
                    returned_rows,
                    count as int,
                    scanned,
                    received,
                    sent,
                    is_finished,
                );
            }
        }
    }
    chunks
}

/// What a worker gets are the rows of its customers.
proof fn worker_gets_its_rows(
    chunks: Seq<Seq<ReturnChunk>>,
    received: Seq<Seq<ReturnChunk>>,
    count: int,
    w: int,
)
    requires
        are_chunks(chunks.flatten_alt(), count),
        arrives_at_its_worker(chunks, received, true),
        0 <= w < received.len(),
    ensures
        rows_of_items(received[w], rows_in_chunk()) == rows_of_items(
            chunks.flatten_alt(),
            rows_in_chunk(),
        ).filter(is_of_worker(w, count)),
{
    let all = chunks.flatten_alt();
    let is_own = |chunk: ReturnChunk| chunk.owner == w;
    let names_it = |chunk: ReturnChunk| chunk.worker() == w;
    filtering_a_list_filters_its_bag(all, is_own);
    assert(is_own =~= names_it);
    assert(received[w].to_multiset() == all.to_multiset().filter(names_it));
    same_items_have_the_same_rows(received[w], all.filter(is_own), rows_in_chunk());
    rows_for_worker(all, count, w);
}

/// Adds up the returns: what is sent are the sums of the customers with one of `keys`, and the
/// totals of the states that each worker has.
pub fn send_return_sums(
    dispatcher: &DataFlowDispatcher,
    returned: RecordBatchOperatorSpec,
    addresses: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    Ghost(returned_rows): Ghost<Rows>,
    Ghost(states): Ghost<Rows>,
    Ghost(keys): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        returned.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, returned_rows, return_types()),
        sends_exactly(addresses, states, address_types()),
        are_address_rows(states),
        sends_exactly(customers, keys, seq![Type::Int32]),
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        worker_count(*dispatcher) > 0,
        sends_exactly(
            sums,
            rows_of_first(
                keys,
                join_with_states(states, returned_rows),
                worker_count(*dispatcher) as int,
                worker_count(*dispatcher) as int,
            ),
            sent_types(),
        ),
{
    let count = dispatcher.worker_count();
    let ghost joined = join_with_states(states, returned_rows);
    let chunks = send_chunks(
        returned,
        addresses,
        dispatcher,
        Ghost(returned_rows),
        Ghost(states),
    );
    let key_batches = customers.into_spec();
    let ghost definitions = summing(keys, count as nat);
    let ghost definitions_after = |items: Seq<RecordBatch>| definitions;
    proof {
        assert forall|all: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(key_batches, all) implies are_key_batches(all) && rows_of_items(
            all,
            rows_in(),
        ) == keys by {
            all_batches_are_sent(customers, key_batches, all, keys, seq![Type::Int32]);
        }
    }
    let mut create = Vec::new();
    for worker in 0..count
        invariant
            create.len() == worker,
            forall|all: AllSent<RecordBatch>, w: int|
                are_key_batches(all@) && rows_of_items(all@, rows_in()) == keys && 0 <= w
                    < create.len() ==> #[trigger] creates_after(
                    create[w],
                    all,
                    sums_returns(keys, w, count as int),
                ),
    {
        create.push(sum_with_customers(worker, count, Ghost(keys)));
    }
    let channels = return_to_worker_mpsc(count);
    proof {
        assert forall|all: AllSent<RecordBatch>, w: int|
            can_be_all_sent(key_batches, all@) && 0 <= w
                < create.len() implies #[trigger] creates_after(
            create[w],
            all,
            definitions_after(all@)[w],
        ) by {}
        assert forall|sent: Seq<Seq<ReturnChunk>>, w: int, i: int|
            sent.len() == count && chunks.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies channels.can_carry(#[trigger] sent[w][i]) by {
            a_list_is_part_of_all(sent, w, i);
            let all = sent.flatten_alt();
            assert(all[all.index_of(sent[w][i])].is_right(count as int));
        }
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<ReturnChunk>>,
            received: Seq<Seq<ReturnChunk>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(key_batches, all) && sent.len() == count
                && chunks.can_send(sent, false) && #[trigger] channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            received_items_are_for_the_worker(sent, received, w, false);
            let chunk = received[w][i];
            assert(received[w].to_multiset().contains(chunk));
            let all_sent = sent.flatten_alt();
            assert(all_sent.to_multiset().contains(chunk));
            assert(all_sent[all_sent.index_of(chunk)].is_right(count as int));
        }
        sum_returns_is_proved();
    }
    let sent_sums = chain_after(chunks, key_batches, channels, create, Ghost(definitions_after));
    let sums = RecordBatchOperatorSpec::from_spec(sent_sums);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            sums.can_send(sent, is_finished) implies have_types(sent, sent_types()) && (
        is_finished ==> rows_of_workers(sent) == rows_of_first(
            keys,
            joined,
            count as int,
            count as int,
        )) by {
            assert(sent_sums.can_send(sent, is_finished));
            if is_before_start(sent, is_finished) {
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).column_types() == sent_types() by {
                    a_list_is_part_of_all(sent, w, i);
                }
            } else {
                let (all, chunks_sent, received) = choose|
                    all: Seq<RecordBatch>,
                    chunks_sent: Seq<Seq<ReturnChunk>>,
                    received: Seq<Seq<ReturnChunk>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(key_batches, all)
                        &&& chunks_sent.len() == count
                        &&& #[trigger] chunks.can_send(chunks_sent, is_finished)
                        &&& #[trigger] channels.can_deliver(chunks_sent, received, is_finished)
                        &&& operators_can_send(
                            definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                assert(arrives_at_its_worker(chunks_sent, received, is_finished));
                assert forall|w: int, i: int|
                    0 <= w < sent.len() && 0 <= i < sent[w].len() implies (
                #[trigger] sent[w][i]).column_types() == sent_types() by {
                    assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
                }
                if is_finished {
                    assert forall|w: int| 0 <= w < sent.len() implies all_rows(
                        #[trigger] sent[w],
                    ).to_multiset() == rows_of_worker(
                        keys,
                        joined.filter(is_of_worker(w, count as int)),
                    ) by {
                        assert(operator_can_send(definitions[w], received[w], sent[w], true));
                        worker_gets_its_rows(chunks_sent, received, count as int, w);
                    }
                    workers_send_their_rows(sent, keys, joined, count as int);
                }
            }
        }
    }
    sums
}

} // verus!
