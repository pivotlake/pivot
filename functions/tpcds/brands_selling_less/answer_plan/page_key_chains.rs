//! The keys that a selective scan filters with, taken from chains of a plan.
//!
//! A plan joins a large table with small chains: each has the rows that one column of the large
//! table has to be equal to. `unite_key_chains` puts the batches of such chains into one chain,
//! each with the number of the chain it comes from. `list_keys_of_chain` makes the flags of one
//! chain's keys from all those batches, and can check on the way that no key is there twice.
//!
//! The keys of a chain are said as the plan's join says them: a number is a key if it is equal,
//! as SQL compares, to the value in the key column of one of the chain's rows.

use super::kit_distinct_keys::{has_each_key_once, rows_with_key};
use super::kit_rows::sends_exactly;
use super::page_select_rows::{AllowedKeys, KeyFlags, KeySet};
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, rows_in, rows_of_workers_are_rows_of_batches,
    taking_in_and_sending_goes_on,
};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, rows_of_one_item_are_among_all,
    same_rows_of_each, take_item_out,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::batch_chain::{adds_operator, are_built_by, can_bring};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, operator_can_send,
    operators_can_send, sends_types,
};
use sql_semantics::pipeline::chain_after::can_be_all_sent;
use sql_semantics::pipeline::channels::arrives_at_any_worker;
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
use sql_semantics::pipeline::map::{can_return, returned_result, sends_results};
use sql_semantics::pipeline::operator::{Taken, items_sent, items_taken};
use sql_semantics::pipeline::sources::a_vec_has_its_items;
use sql_semantics::query::rows_of_workers;
use sql_semantics::simd::prefetch::prefetch;
use sql_semantics::sql::expression::{CompareType, compare};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    a_vec_has_its_items,
};

/// The most flags that the keys of one chain get: one bit for each number from the smallest key
/// to the largest.
pub const MOST_FLAGS: usize = 0x2000_0000;

/// A batch of one of the chains that have keys, and which chain it is.
pub struct KeyBatch {
    pub chain: usize,
    pub batch: RecordBatch,
}

/// Whether two values are equal as SQL compares them, whichever of them comes first.
pub open spec fn are_equal(first: Value, second: Value) -> bool {
    ||| compare(first, CompareType::Equal, second) == Value::Boolean(true)
    ||| compare(second, CompareType::Equal, first) == Value::Boolean(true)
}

/// Whether `value` is equal to what one of `rows` has in `column`.
pub open spec fn is_equal_to_a_key(value: Value, rows: Rows, column: int) -> bool {
    exists|other: Row| #[trigger] rows.count(other) > 0 && are_equal(other[column], value)
}

/// The numbers that are equal to what one of `rows` has in `column`.
pub open spec fn keys_in_column(rows: Rows, column: int) -> KeySet {
    |key: int| is_equal_to_a_key(Value::Integer(key), rows, column)
}

/// The rows of a batch of chain number `chain`, and none for a batch of another chain.
pub open spec fn rows_in_chain(chain: int) -> spec_fn(KeyBatch) -> Rows {
    |item: KeyBatch|
        if item.chain == chain {
            item.batch.rows().to_multiset()
        } else {
            Multiset::empty()
        }
}

/// The rows that `items` have of chain number `chain`. A row that is there twice counts as two.
pub open spec fn rows_of_chain(items: Seq<KeyBatch>, chain: int) -> Rows {
    rows_of_items(items, rows_in_chain(chain))
}

/// Whether `item` is a batch of one of the chains, where chain `f` has columns of
/// `key_types[f]`.
pub open spec fn is_batch_of_a_chain(item: KeyBatch, key_types: Seq<Seq<Type>>) -> bool {
    &&& item.chain < key_types.len()
    &&& item.batch.column_types() == key_types[item.chain as int]
}

/// Whether every batch that `chain` sends, at any moment, is of one of the chains.
pub open spec fn sends_batches_of_chains<C: Chain<KeyBatch>>(
    chain: C,
    key_types: Seq<Seq<Type>>,
) -> bool {
    forall|sent: Seq<Seq<KeyBatch>>, is_finished: bool, w: int, j: int|
        #![trigger chain.can_send(sent, is_finished), sent[w][j]]
        chain.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= j < sent[w].len()
            ==> is_batch_of_a_chain(sent[w][j], key_types)
}

/// Whether `items` have the rows of every chain, each as often as the chain has it: chain `f`
/// has `key_rows[f]`.
pub open spec fn have_rows_of_chains(items: Seq<KeyBatch>, key_rows: Seq<Rows>) -> bool {
    forall|f: int| 0 <= f < key_rows.len() ==> #[trigger] rows_of_chain(items, f) == key_rows[f]
}

/// Whether `chain` only sends batches with the number `number` and columns of `types`, and has
/// sent `rows` in them once it is finished.
spec fn sends_batches_of_chain<C: Chain<KeyBatch>>(
    chain: C,
    number: usize,
    rows: Rows,
    types: Seq<Type>,
) -> bool {
    &&& forall|sent: Seq<Seq<KeyBatch>>, is_finished: bool, w: int, j: int|
        #![trigger chain.can_send(sent, is_finished), sent[w][j]]
        chain.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= j < sent[w].len() ==> {
            &&& sent[w][j].chain == number
            &&& sent[w][j].batch.column_types() == types
        }
    &&& forall|sent: Seq<Seq<KeyBatch>>| #[trigger]
        chain.can_send(sent, true) ==> rows_of_chain(sent.flatten_alt(), number as int) == rows
}

/// Whether `chain` can only be finished if `source` can be: whenever the one has run to its end,
/// the other one has too.
pub open spec fn ends_after<T, C: Chain<T>>(chain: C, source: RecordBatchOperatorSpec) -> bool {
    forall|sent: Seq<Seq<T>>| #[trigger]
        chain.can_send(sent, true) ==> has_run_to_its_end(source)
}

/// Whether `chain` can have run to its end.
pub open spec fn has_run_to_its_end(chain: RecordBatchOperatorSpec) -> bool {
    exists|taken: Seq<Seq<RecordBatch>>| #[trigger] chain.can_send(taken, true)
}

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// Whether `function` can be called for every batch, and returns it with the number `chain`.
#[verifier::prophetic]
pub open spec fn names_chain<F: FnMut(RecordBatch) -> UnaryResult<KeyBatch>>(
    function: F,
    chain: usize,
) -> bool {
    &&& forall|batch: RecordBatch| #[trigger] function.requires((batch,))
    &&& forall|batch: RecordBatch, item: KeyBatch| #[trigger]
        function.ensures((batch,), Ok(item)) ==> item.chain == chain && item.batch == batch
}


/// The same items in another order have the same rows.
pub proof fn rows_of_the_same_items<T, V>(
    first: Seq<T>,
    second: Seq<T>,
    rows_of: spec_fn(T) -> Multiset<V>,
)
    requires
        first.to_multiset() == second.to_multiset(),
    ensures
        rows_of_items(first, rows_of) == rows_of_items(second, rows_of),
{
    fewer_items_have_fewer_rows(first, second, rows_of);
    fewer_items_have_fewer_rows(second, first, rows_of);
    assert(rows_of_items(first, rows_of) =~= rows_of_items(second, rows_of));
}

/// Items that each have no rows have none together.
pub proof fn items_without_rows_have_none<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>)
    requires
        forall|i: int| 0 <= i < items.len() ==> rows_of(#[trigger] items[i]) == Multiset::<V>::empty(),
    ensures
        rows_of_items(items, rows_of) == Multiset::<V>::empty(),
    decreases items.len(),
{
    if items.len() > 0 {
        let earlier = items.drop_last();
        assert forall|i: int| 0 <= i < earlier.len() implies rows_of(#[trigger] earlier[i])
            == Multiset::<V>::empty() by {
            assert(earlier[i] == items[i]);
        }
        items_without_rows_have_none(earlier, rows_of);
        assert(rows_of(items[items.len() - 1]) == Multiset::<V>::empty());
        assert(rows_of_items(items, rows_of) =~= Multiset::<V>::empty());
    }
}

/// The rows of one more item are added to those of the items before it.
pub proof fn rows_of_one_more_item(items: Seq<KeyBatch>, i: int, chain: int)
    requires
        0 <= i < items.len(),
    ensures
        rows_of_chain(items.take(i + 1), chain) == rows_of_chain(items.take(i), chain).add(
            rows_in_chain(chain)(items[i]),
        ),
{
    assert(items.take(i + 1).drop_last() =~= items.take(i));
    assert(items.take(i + 1).last() == items[i]);
}

/// An operator that calls such a function has sent one batch for each batch that it took in,
/// in the same order. Only the one for the last batch can be missing, and only before the
/// operator is finished.
proof fn one_worker_names_each_batch<F: FnMut(RecordBatch) -> UnaryResult<KeyBatch>>(
    function: F,
    chain: usize,
    history: Seq<Taken<RecordBatch, KeyBatch>>,
    is_finished: bool,
)
    requires
        names_chain(function, chain),
        (sends_results::<RecordBatch, KeyBatch, F>(function).allows)(history, is_finished),
    ensures
        items_taken(history).len() == history.len(),
        items_sent(history).len() <= history.len(),
        is_finished ==> items_sent(history).len() == history.len(),
        forall|i: int|
            0 <= i < items_sent(history).len() ==> (#[trigger] items_sent(history)[i]).chain == chain
                && items_sent(history)[i].batch == items_taken(history)[i],
    decreases history.len(),
{
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::<KeyBatch>::empty());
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
        one_worker_names_each_batch(function, chain, earlier, true);
        taking_in_and_sending_goes_on(earlier, item, sent);
        assert(history[history.len() - 1] == Taken { item, sent });
        if sent.len() == 1 {
            assert(can_return(function, item, sent[0]));
            returned_result(function, item, sent[0]);
        } else {
            assert(items_sent(history) =~= items_sent(earlier));
        }
    }
}

/// What a chain sends that gives each batch of `batches` the number `chain`.
proof fn named_batches_are_of_the_chain<
    F: FnMut(RecordBatch) -> UnaryResult<KeyBatch>,
    FB: Fn() -> F,
    N: Chain<KeyBatch>,
>(named: N, batches: RecordBatchOperatorSpec, builder: FB, chain: usize, rows: Rows, types: Seq<Type>)
    requires
        sends_exactly(batches, rows, types),
        exists|functions: Seq<F>|
            {
                &&& #[trigger] are_built_by(functions, builder, batches.worker_count())
                &&& adds_operator(
                    named,
                    batches,
                    functions.map_values(|function: F| sends_results(function)),
                )
            },
        forall|function: F| #[trigger] builder.ensures((), function) ==> names_chain(function, chain),
    ensures
        named.worker_count() == batches.worker_count(),
        sends_batches_of_chain(named, chain, rows, types),
        ends_after(named, batches),
{
    let functions = choose|functions: Seq<F>|
        {
            &&& #[trigger] are_built_by(functions, builder, batches.worker_count())
            &&& adds_operator(
                named,
                batches,
                functions.map_values(|function: F| sends_results(function)),
            )
        };
    let definitions = functions.map_values(|function: F| sends_results(function));
    let in_chain = rows_in_chain(chain as int);
    assert forall|named_sent: Seq<Seq<KeyBatch>>, is_finished: bool| #[trigger]
        named.can_send(named_sent, is_finished) implies {
        &&& forall|w: int, j: int|
            0 <= w < named_sent.len() && 0 <= j < named_sent[w].len() ==> (
            #[trigger] named_sent[w][j]).chain == chain && named_sent[w][j].batch.column_types()
                == types
        &&& is_finished ==> has_run_to_its_end(batches) && rows_of_chain(
            named_sent.flatten_alt(),
            chain as int,
        ) == rows
    } by {
        let (sent, received) = choose|sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>|
            {
                &&& sent.len() == batches.worker_count()
                &&& #[trigger] batches.can_send(sent, is_finished)
                &&& #[trigger] can_bring(batches, sent, received, is_finished)
                &&& operators_can_send(definitions, received, named_sent, is_finished)
            };
        assert(arrives_at_any_worker(sent, received, is_finished));
        assert(have_types(sent, types));
        let all = sent.flatten_alt();
        let all_received = received.flatten_alt();
        assert forall|w: int| 0 <= w < named_sent.len() implies {
            &&& (#[trigger] named_sent[w]).len() <= received[w].len()
            &&& is_finished ==> named_sent[w].len() == received[w].len()
            &&& forall|j: int|
                0 <= j < named_sent[w].len() ==> (#[trigger] named_sent[w][j]).chain == chain
                    && named_sent[w][j].batch == received[w][j]
        } by {
            assert(operator_can_send(definitions[w], received[w], named_sent[w], is_finished));
            let history = choose|history: Seq<Taken<RecordBatch, KeyBatch>>|
                {
                    &&& #[trigger] (definitions[w].allows)(history, is_finished)
                    &&& items_taken(history) == received[w]
                    &&& items_sent(history) == named_sent[w]
                };
            assert(builder.ensures((), functions[w]));
            one_worker_names_each_batch(functions[w], chain, history, is_finished);
        }
        assert forall|w: int, j: int| 0 <= w < named_sent.len() && 0 <= j < named_sent[w].len() implies (
        #[trigger] named_sent[w][j]).chain == chain && named_sent[w][j].batch.column_types()
            == types by {
            assert(named_sent[w].len() <= received[w].len());
            let batch = received[w][j];
            assert(named_sent[w][j].batch == batch);
            a_list_is_part_of_all(received, w, j);
            assert(all_received.to_multiset().count(batch) > 0);
            assert(all.to_multiset().count(batch) > 0);
            assert(all.contains(batch));
            let k = all.index_of(batch);
            each_item_is_in_a_list(sent, k);
        }
        if is_finished {
            assert(has_run_to_its_end(batches));
            assert forall|w: int| 0 <= w < named_sent.len() implies rows_of_items(
                #[trigger] named_sent[w],
                in_chain,
            ) == rows_of_items(received[w], rows_in()) by {
                assert(named_sent[w].len() == received[w].len());
                assert forall|j: int| 0 <= j < named_sent[w].len() implies in_chain(
                    #[trigger] named_sent[w][j],
                ) == rows_in()(received[w][j]) by {}
                same_rows_of_each(named_sent[w], in_chain, received[w], rows_in());
            }
            same_rows_of_each(
                named_sent,
                |items: Seq<KeyBatch>| rows_of_items(items, in_chain),
                received,
                |batches: Seq<RecordBatch>| rows_of_items(batches, rows_in()),
            );
            rows_of_lists(named_sent, in_chain);
            rows_of_lists(received, rows_in());
            rows_of_the_same_items(all_received, all, rows_in());
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
}

/// Gives each batch of `batches` the number `chain`.
fn name_chain_of_batches(
    batches: RecordBatchOperatorSpec,
    chain: usize,
    Ghost(rows): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (named: BoxedChain<KeyBatch>)
    requires
        sends_exactly(batches, rows, types),
    ensures
        named.worker_count() == batches.worker_count(),
        sends_batches_of_chain(named, chain, rows, types),
        ends_after(named, batches),
{
    let ghost no_function = None;
    let builder = move || -> (function: _)
        ensures
            has_type_of(function, no_function),
            names_chain(function, chain),
        {
            let function = move |batch: RecordBatch| -> (result: UnaryResult<KeyBatch>)
                ensures
                    result matches Ok(item) ==> item.chain == chain && item.batch == batch,
                { Ok(KeyBatch { chain, batch }) };
            assert(has_type_of(function, no_function));
            function
        };
    let mapped = batches.map(builder);
    proof {
        named_batches_are_of_the_chain(mapped, batches, builder, chain, rows, types);
    }
    mapped.boxed()
}

/// The batches of all `chains` in one chain, each with the number of the chain it comes from.

/// The batches of all `chains` in one chain, each with the number of the chain it comes from.
/// Chain `f` sends `key_rows[f]` in columns of `key_types[f]`.
pub fn unite_key_chains(
    chains: Vec<RecordBatchOperatorSpec>,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (keys: BoxedChain<KeyBatch>)
    requires
        0 < chains.len() == key_rows.len() == key_types.len(),
        forall|f: int|
            0 <= f < chains.len() ==> {
                &&& (#[trigger] chains[f]).worker_count() == chains[0].worker_count()
                &&& sends_exactly(chains[f], key_rows[f], key_types[f])
            },
    ensures
        keys.worker_count() == chains[0].worker_count(),
        sends_batches_of_chains(keys, key_types),
        forall|items: Seq<KeyBatch>| #[trigger]
            can_be_all_sent(keys, items) ==> have_rows_of_chains(items, key_rows),
        forall|f: int| 0 <= f < chains.len() ==> ends_after(keys, #[trigger] chains[f]),
{
    let ghost count = chains.len() as int;
    let ghost all_chains = chains@;
    let ghost worker_count = chains[0].worker_count();
    let mut chains = chains;
    // The chains with their numbers, the last chain first.
    let mut named: Vec<BoxedChain<KeyBatch>> = Vec::new();
    while chains.len() > 0
        invariant
            chains.len() + named.len() == count == key_rows.len() == key_types.len(),
            forall|f: int|
                0 <= f < chains.len() ==> {
                    &&& (#[trigger] chains[f]).worker_count() == worker_count
                    &&& sends_exactly(chains[f], key_rows[f], key_types[f])
                },
            forall|f: int| 0 <= f < chains.len() ==> #[trigger] chains[f] == all_chains[f],
            forall|i: int|
                0 <= i < named.len() ==> {
                    &&& (#[trigger] named[i]).worker_count() == worker_count
                    &&& ends_after(named[i], all_chains[count - 1 - i])
                    &&& sends_batches_of_chain(
                        named[i],
                        (count - 1 - i) as usize,
                        key_rows[count - 1 - i],
                        key_types[count - 1 - i],
                    )
                },
        decreases chains.len(),
    {
        let number = chains.len() - 1;
        let ghost before = chains@;
        let chain = chains.pop().unwrap();
        assert(chain == before[number as int]);
        assert forall|f: int| 0 <= f < chains.len() implies chains[f] == before[f] by {}
        let ghost rows = key_rows[number as int];
        let ghost types = key_types[number as int];
        named.push(name_chain_of_batches(chain, number, Ghost(rows), Ghost(types)));
    }
    let ghost all_named = named@;
    let first = named.pop().unwrap();
    let ghost others = named@;
    let ghost all = chains_of(first, named);
    assert(all =~= seq![first] + others);
    assert forall|i: int| 0 <= i < others.len() implies others[i] == all_named[i] by {}
    let keys = first.union_all(named).boxed();
    proof {
        let number_of = |c: int| if c == 0 { 0 } else { count - c };
        assert forall|c: int| 0 <= c < count implies sends_batches_of_chain(
            #[trigger] all[c],
            number_of(c) as usize,
            key_rows[number_of(c)],
            key_types[number_of(c)],
        ) by {
            if c == 0 {
                assert(all[c] == all_named[count - 1]);
            } else {
                assert(all[c] == all_named[c - 1]);
            }
        }
        assert forall|f: int| 0 <= f < count implies ends_after(keys, #[trigger] all_chains[f]) by {
            let c = if f == 0 { 0 } else { count - f };
            assert(number_of(c) == f);
            assert(ends_after(all[c], all_chains[f])) by {
                if c == 0 {
                    assert(all[c] == all_named[count - 1]);
                } else {
                    assert(all[c] == all_named[c - 1]);
                }
            }
            assert forall|sent: Seq<Seq<KeyBatch>>| #[trigger]
                keys.can_send(sent, true) implies has_run_to_its_end(all_chains[f]) by {
                let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<KeyBatch>>>|
                    {
                        let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                        let sent_on = sent.flatten_alt().to_multiset();
                        &&& #[trigger] can_send_each(all, sent_by_chain, true)
                        &&& sent_on.subset_of(from_chains)
                        &&& sent_on == from_chains
                    };
                assert(all[c].can_send(sent_by_chain[c], true));
            }
        }
        assert forall|sent: Seq<Seq<KeyBatch>>, is_finished: bool, w: int, j: int|
            #![trigger keys.can_send(sent, is_finished), sent[w][j]]
            keys.can_send(sent, is_finished) && 0 <= w < sent.len() && 0 <= j
                < sent[w].len() implies is_batch_of_a_chain(sent[w][j], key_types) by {
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<KeyBatch>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(all, sent_by_chain, is_finished)
                    &&& sent_on.subset_of(from_chains)
                };
            let by_worker = sent_by_chain.flatten_alt();
            let every = by_worker.flatten_alt();
            let item = sent[w][j];
            a_list_is_part_of_all(sent, w, j);
            assert(sent.flatten_alt().to_multiset().count(item) > 0);
            assert(every.to_multiset().count(item) > 0);
            assert(every.contains(item));
            let place = every.index_of(item);
            each_item_is_in_a_list(by_worker, place);
            let (l, k) = choose|l: int, k: int|
                0 <= l < by_worker.len() && 0 <= k < by_worker[l].len() && #[trigger] by_worker[l][k]
                    == every[place];
            each_item_is_in_a_list(sent_by_chain, l);
            let (c, v) = choose|c: int, v: int|
                0 <= c < sent_by_chain.len() && 0 <= v < sent_by_chain[c].len()
                    && #[trigger] sent_by_chain[c][v] == by_worker[l];
            assert(all[c].can_send(sent_by_chain[c], is_finished));
            assert(sends_batches_of_chain(
                all[c],
                number_of(c) as usize,
                key_rows[number_of(c)],
                key_types[number_of(c)],
            ));
            assert(sent_by_chain[c][v][k] == item);
        }
        assert forall|items: Seq<KeyBatch>| #[trigger]
            can_be_all_sent(keys, items) implies have_rows_of_chains(items, key_rows) by {
            let sent = choose|sent: Seq<Seq<KeyBatch>>|
                {
                    &&& sent.len() == keys.worker_count()
                    &&& #[trigger] keys.can_send(sent, true)
                    &&& items.to_multiset() == sent.flatten_alt().to_multiset()
                };
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<KeyBatch>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(all, sent_by_chain, true)
                    &&& sent_on.subset_of(from_chains)
                    &&& sent_on == from_chains
                };
            let by_worker = sent_by_chain.flatten_alt();
            let every = by_worker.flatten_alt();
            assert forall|f: int| 0 <= f < key_rows.len() implies #[trigger] rows_of_chain(items, f)
                == key_rows[f] by {
                let in_chain = rows_in_chain(f);
                let of_list = |list: Seq<KeyBatch>| rows_of_items(list, in_chain);
                let of_lists = |lists: Seq<Seq<KeyBatch>>| rows_of_items(lists, of_list);
                let c = if f == 0 { 0 } else { count - f };
                assert(number_of(c) == f);
                rows_of_the_same_items(items, sent.flatten_alt(), in_chain);
                rows_of_the_same_items(sent.flatten_alt(), every, in_chain);
                rows_of_lists(by_worker, in_chain);
                rows_of_lists(sent_by_chain, of_list);
                assert(rows_of_items(every, in_chain) == rows_of_items(sent_by_chain, of_lists));
                assert forall|other: int| 0 <= other < count implies of_lists(
                    #[trigger] sent_by_chain[other],
                ) == if other == c { key_rows[f] } else { Multiset::<Row>::empty() } by {
                    let these = sent_by_chain[other].flatten_alt();
                    rows_of_lists(sent_by_chain[other], in_chain);
                    assert(all[other].can_send(sent_by_chain[other], true));
                    assert(sends_batches_of_chain(
                        all[other],
                        number_of(other) as usize,
                        key_rows[number_of(other)],
                        key_types[number_of(other)],
                    ));
                    if other != c {
                        assert forall|i: int| 0 <= i < these.len() implies in_chain(
                            #[trigger] these[i],
                        ) == Multiset::<Row>::empty() by {
                            each_item_is_in_a_list(sent_by_chain[other], i);
                            let (w, j) = choose|w: int, j: int|
                                0 <= w < sent_by_chain[other].len() && 0 <= j
                                    < sent_by_chain[other][w].len()
                                    && #[trigger] sent_by_chain[other][w][j] == these[i];
                            assert(sent_by_chain[other][w][j].chain == number_of(other));
                        }
                        items_without_rows_have_none(these, in_chain);
                    }
                }
                take_item_out(sent_by_chain, c, of_lists);
                let others = sent_by_chain.remove(c);
                assert forall|i: int| 0 <= i < others.len() implies of_lists(#[trigger] others[i])
                    == Multiset::<Row>::empty() by {
                    let other = if i < c { i } else { i + 1 };
                    assert(others[i] == sent_by_chain[other]);
                }
                items_without_rows_have_none(others, of_lists);
                assert(rows_of_items(sent_by_chain, of_lists) =~= key_rows[f]);
            }
        }
    }
    keys
}

/// Whether `value` is no number, or one from `lowest` to `highest`.
pub open spec fn is_in_key_range(lowest: int, highest: int, value: Value) -> bool {
    value matches Value::Integer(key) ==> lowest <= key <= highest
}

/// A range that also has the numbers in `column` of `batch`.
fn widen_key_range(batch: &RecordBatch, column: usize, lowest: i32, highest: i32) -> (range: (
    i32,
    i32,
))
    requires
        column < batch.column_types().len(),
        batch.column_types()[column as int] == Type::Int32,
    ensures
        range.0 <= lowest,
        range.1 >= highest,
        forall|r: int|
            0 <= r < batch.rows().len() ==> is_in_key_range(
                range.0 as int,
                range.1 as int,
                #[trigger] batch.rows()[r][column as int],
            ),
{
    let values = batch.read_column::<i32>(column);
    let count = batch.count_rows();
    let (mut new_lowest, mut new_highest) = (lowest, highest);
    for r in 0..count
        invariant
            count == batch.rows().len() == values@.len(),
            forall|row: int|
                0 <= row < count ==> #[trigger] batch.rows()[row][column as int] == value_or_null(
                    values@[row],
                ),
            new_lowest <= lowest,
            new_highest >= highest,
            forall|row: int|
                0 <= row < r ==> is_in_key_range(
                    new_lowest as int,
                    new_highest as int,
                    #[trigger] batch.rows()[row][column as int],
                ),
    {
        if let Some(key) = values.read(r) {
            if key < new_lowest {
                new_lowest = key;
            }
            if key > new_highest {
                new_highest = key;
            }
        }
    }
    (new_lowest, new_highest)
}


/// Whether `flags` are those of the numbers that `rows` have in `column`, where the first flag
/// is of `first_key`.
pub open spec fn are_flags_of(flags: Seq<bool>, first_key: int, rows: Rows, column: int) -> bool {
    forall|place: int|
        0 <= place < flags.len() ==> #[trigger] flags[place] == (rows_with_key(
            rows,
            column,
            first_key + place,
        ).len() > 0)
}

/// How many keys before a key its flag is asked for. The flags of many keys that are far from
/// each other are not in the memory next to the processor, and all workers wait for them.
const KEYS_AHEAD: u32 = 32;

/// Sets the flags of the numbers in `column` of `batch`, where `flags` are those of the rows
/// `done`. With `is_distinct`, it fails if a number has its flag already.
fn flag_keys(
    batch: &RecordBatch,
    column: usize,
    first_key: i32,
    flags: KeyFlags,
    is_distinct: bool,
    Ghost(done): Ghost<Rows>,
) -> (result: Result<KeyFlags, &'static str>)
    requires
        column < batch.column_types().len(),
        batch.column_types()[column as int] == Type::Int32,
        forall|r: int|
            0 <= r < batch.rows().len() ==> is_in_key_range(
                first_key as int,
                first_key + flags@.len() - 1,
                #[trigger] batch.rows()[r][column as int],
            ),
        are_flags_of(flags@, first_key as int, done, column as int),
        is_distinct ==> has_each_key_once(done, column as int),
    ensures
        result matches Ok(marked) ==> {
            let all = done.add(batch.rows().to_multiset());
            &&& marked@.len() == flags@.len()
            &&& are_flags_of(marked@, first_key as int, all, column as int)
            &&& is_distinct ==> has_each_key_once(all, column as int)
        },
{
    let values = batch.read_column::<i32>(column);
    let count = batch.count_rows();
    let mut marked = flags;
    let ghost mut seen = done;
    let ghost key_column = column as int;
    proof {
        batch.values_have_their_types();
        assert forall|row: int| 0 <= row < batch.rows().len() implies is_null_or::<i32>(
            #[trigger] batch.rows()[row],
            key_column,
        ) by {
            assert(is_null_or_value(batch.rows()[row], key_column, batch.column_types()[key_column]));
        }
        assert(batch.rows().take(0) =~= Seq::<Row>::empty());
        assert(seen =~= done.add(batch.rows().take(0).to_multiset()));
    }
    for r in 0..count
        invariant
            count == batch.rows().len() == values@.len(),
            key_column == column,
            forall|row: int|
                0 <= row < count ==> #[trigger] batch.rows()[row][key_column] == value_or_null(
                    values@[row],
                ),
            forall|row: int|
                0 <= row < count ==> is_in_key_range(
                    first_key as int,
                    first_key + flags@.len() - 1,
                    #[trigger] batch.rows()[row][key_column],
                ),
            forall|row: int|
                0 <= row < count ==> is_null_or::<i32>(#[trigger] batch.rows()[row], key_column),
            marked@.len() == flags@.len(),
            seen == done.add(batch.rows().take(r as int).to_multiset()),
            are_flags_of(marked@, first_key as int, seen, key_column),
            is_distinct ==> has_each_key_once(seen, key_column),
    {
        if count - r > KEYS_AHEAD {
            if let Some(later_key) = values.read(r + KEYS_AHEAD) {
                let offset = later_key as i64 - first_key as i64;
                if offset >= 0 {
                    prefetch(marked.words.as_slice(), (offset / 64) as usize);
                }
            }
        }
        let ghost row = batch.rows()[r as int];
        let ghost next = seen.insert(row);
        let ghost flags_before = marked@;
        proof {
            assert(batch.rows().take(r + 1) =~= batch.rows().take(r as int).push(row));
            assert(next =~= done.add(batch.rows().take(r + 1).to_multiset()));
            assert(is_null_or::<i32>(row, key_column));
        }
        match values.read(r) {
            Some(key) => {
                assert(row[key_column] == Value::Integer(key as int));
                let place = (key as i64 - first_key as i64) as usize;
                if is_distinct && marked.has(place) {
                    return Err("a key that has to be there once is there more often");
                }
                marked.set(place);
                proof {
                    let with_key = rows_with_key(seen, key_column, key as int);
                    assert(rows_with_key(next, key_column, key as int) =~= with_key.insert(row));
                    assert forall|other: int| other != key implies rows_with_key(
                        next,
                        key_column,
                        other,
                    ) == rows_with_key(seen, key_column, other) by {
                        assert(rows_with_key(next, key_column, other) =~= rows_with_key(
                            seen,
                            key_column,
                            other,
                        ));
                    }
                    assert forall|other_place: int| 0 <= other_place < marked@.len() implies (
                    #[trigger] marked@[other_place]) == (rows_with_key(
                        next,
                        key_column,
                        first_key + other_place,
                    ).len() > 0) by {
                        assert(flags_before[other_place] == (rows_with_key(
                            seen,
                            key_column,
                            first_key + other_place,
                        ).len() > 0));
                    }
                    if is_distinct {
                        assert(!flags_before[place as int]);
                        assert(with_key.len() == 0);
                        assert forall|other: int| #[trigger]
                            rows_with_key(next, key_column, other).len() <= 1 by {
                            assert(rows_with_key(seen, key_column, other).len() <= 1);
                        }
                        assert forall|any: Row| #[trigger] next.count(any) > 0 implies is_null_or::<
                            i32,
                        >(any, key_column) by {
                            if any != row {
                                assert(seen.count(any) > 0);
                            }
                        }
                    }
                }
            },
            None => {
                proof {
                    assert(row[key_column] == Value::Null);
                    assert forall|other: int|
                        rows_with_key(next, key_column, other) == rows_with_key(
                            seen,
                            key_column,
                            other,
                        ) by {
                        assert(rows_with_key(next, key_column, other) =~= rows_with_key(
                            seen,
                            key_column,
                            other,
                        ));
                    }
                    assert forall|other_place: int| 0 <= other_place < marked@.len() implies (
                    #[trigger] marked@[other_place]) == (rows_with_key(
                        next,
                        key_column,
                        first_key + other_place,
                    ).len() > 0) by {
                        assert(flags_before[other_place] == (rows_with_key(
                            seen,
                            key_column,
                            first_key + other_place,
                        ).len() > 0));
                    }
                    if is_distinct {
                        assert forall|other: int| #[trigger]
                            rows_with_key(next, key_column, other).len() <= 1 by {
                            assert(rows_with_key(seen, key_column, other).len() <= 1);
                        }
                        assert forall|any: Row| #[trigger] next.count(any) > 0 implies is_null_or::<
                            i32,
                        >(any, key_column) by {
                            if any != row {
                                assert(seen.count(any) > 0);
                            }
                        }
                    }
                }
            },
        }
        proof {
            seen = next;
        }
    }
    proof {
        assert(batch.rows().take(count as int) =~= batch.rows());
    }
    Ok(marked)
}

/// The flags of the keys of chain number `chain`, which are in its column `column`, from all
/// batches of the chains. With `is_distinct`, it fails if two rows of the chain have the same
/// key. It also fails if the smallest and the largest key are too far apart for one flag for
/// each number between them.
pub fn list_keys_of_chain(
    items: &[KeyBatch],
    chain: usize,
    column: usize,
    is_distinct: bool,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (result: Result<AllowedKeys, &'static str>)
    requires
        forall|i: int| 0 <= i < items.len() ==> is_batch_of_a_chain(#[trigger] items[i], key_types),
        chain < key_types.len(),
        column < key_types[chain as int].len(),
        key_types[chain as int][column as int] == Type::Int32,
    ensures
        result matches Ok(allowed) ==> {
            let rows = rows_of_chain(items@, chain as int);
            &&& allowed.are_keys(keys_in_column(rows, column as int))
            &&& is_distinct ==> has_each_key_once(rows, column as int)
        },
{
    let ghost number = chain as int;
    let ghost key_column = column as int;
    let ghost rows = rows_of_chain(items@, number);
    let ghost keys = keys_in_column(rows, key_column);
    let mut lowest = i32::MAX;
    let mut highest = i32::MIN;
    let mut i: usize = 0;
    while i < items.len()
        invariant
            i <= items.len(),
            forall|i: int| 0 <= i < items.len() ==> is_batch_of_a_chain(#[trigger] items[i], key_types),
            number == chain < key_types.len(),
            key_column == column < key_types[number].len(),
            key_types[number][key_column] == Type::Int32,
            forall|row: Row| #[trigger]
                rows_of_chain(items@.take(i as int), number).count(row) > 0 ==> {
                    &&& is_in_key_range(lowest as int, highest as int, row[key_column])
                    &&& is_null_or::<i32>(row, key_column)
                },
        decreases items.len() - i,
    {
        let ghost before = rows_of_chain(items@.take(i as int), number);
        proof {
            rows_of_one_more_item(items@, i as int, number);
        }
        if items[i].chain == chain {
            let range = widen_key_range(&items[i].batch, column, lowest, highest);
            proof {
                let batch = items[i as int].batch;
                batch.values_have_their_types();
                assert forall|row: Row| #[trigger]
                    rows_of_chain(items@.take(i + 1), number).count(row) > 0 implies {
                    &&& is_in_key_range(range.0 as int, range.1 as int, row[key_column])
                    &&& is_null_or::<i32>(row, key_column)
                } by {
                    assert(rows_of_chain(items@.take(i + 1), number) == before.add(
                        batch.rows().to_multiset(),
                    ));
                    if before.count(row) == 0 {
                        assert(batch.rows().to_multiset().count(row) > 0);
                        assert(batch.rows().contains(row));
                        let r = batch.rows().index_of(row);
                        assert(batch.column_types()[key_column] == Type::Int32);
                        assert(is_null_or_value(
                            batch.rows()[r],
                            key_column,
                            batch.column_types()[key_column],
                        ));
                        assert(is_in_key_range(
                            range.0 as int,
                            range.1 as int,
                            batch.rows()[r][key_column],
                        ));
                    } else {
                        assert(is_in_key_range(lowest as int, highest as int, row[key_column]));
                    }
                }
            }
            lowest = range.0;
            highest = range.1;
        } else {
            assert(rows_of_chain(items@.take(i + 1), number) =~= before);
        }
        i += 1;
    }
    assert(items@.take(items.len() as int) =~= items@);
    assert(rows == rows_of_chain(items@.take(i as int), number));
    let is_empty = lowest > highest;
    let first_key = if is_empty { 0 } else { lowest };
    let span = if is_empty { 0 } else { highest as i64 - lowest as i64 + 1 };
    if span > MOST_FLAGS as i64 {
        return Err("the keys of a filter are too far apart for one flag each");
    }
    let mut flags = KeyFlags::create(span as usize);
    proof {
        let none = rows_of_chain(items@.take(0), number);
        assert(none =~= Multiset::<Row>::empty());
        assert forall|key: int| rows_with_key(none, key_column, key).len() == 0 by {
            assert(rows_with_key(none, key_column, key) =~= Multiset::<Row>::empty());
        }
    }
    let mut i: usize = 0;
    while i < items.len()
        invariant
            i <= items.len(),
            forall|i: int| 0 <= i < items.len() ==> is_batch_of_a_chain(#[trigger] items[i], key_types),
            number == chain < key_types.len(),
            key_column == column < key_types[number].len(),
            key_types[number][key_column] == Type::Int32,
            rows == rows_of_chain(items@, number),
            forall|row: Row| #[trigger]
                rows.count(row) > 0 ==> {
                    &&& is_in_key_range(lowest as int, highest as int, row[key_column])
                    &&& is_null_or::<i32>(row, key_column)
                },
            is_empty == (lowest > highest),
            !is_empty ==> first_key == lowest && flags@.len() >= highest - lowest + 1,
            are_flags_of(
                flags@,
                first_key as int,
                rows_of_chain(items@.take(i as int), number),
                key_column,
            ),
            is_distinct ==> has_each_key_once(rows_of_chain(items@.take(i as int), number), key_column),
        decreases items.len() - i,
    {
        let ghost done = rows_of_chain(items@.take(i as int), number);
        proof {
            rows_of_one_more_item(items@, i as int, number);
        }
        if items[i].chain == chain {
            proof {
                let batch = items[i as int].batch;
                rows_of_one_item_are_among_all(items@, i as int, rows_in_chain(number));
                assert forall|r: int| 0 <= r < batch.rows().len() implies is_in_key_range(
                    first_key as int,
                    first_key + flags@.len() - 1,
                    #[trigger] batch.rows()[r][key_column],
                ) by {
                    let row = batch.rows()[r];
                    assert(batch.rows().contains(row));
                    assert(batch.rows().to_multiset().count(row) > 0);
                    assert(rows.count(row) > 0);
                }
            }
            match flag_keys(&items[i].batch, column, first_key, flags, is_distinct, Ghost(done)) {
                Ok(marked) => {
                    flags = marked;
                },
                Err(message) => {
                    return Err(message);
                },
            }
        } else {
            assert(rows_of_chain(items@.take(i + 1), number) =~= done);
        }
        i += 1;
    }
    assert(items@.take(i as int) =~= items@);
    let allowed = AllowedKeys::create(first_key, flags);
    proof {
        assert forall|key: i32| #[trigger] allowed.has(key as int) == keys(key as int) by {
            let with_key = rows_with_key(rows, key_column, key as int);
            if allowed.has(key as int) {
                assert(allowed.flags@[key - first_key]);
                assert(with_key.len() > 0);
                let other = with_key.choose();
                assert(with_key.count(other) > 0);
                assert(rows.count(other) > 0 && other[key_column] == Value::Integer(key as int));
                assert(are_equal(other[key_column], Value::Integer(key as int)));
            }
            if keys(key as int) {
                let other = choose|other: Row| #[trigger]
                    rows.count(other) > 0 && are_equal(other[key_column], Value::Integer(key as int));
                assert(is_null_or::<i32>(other, key_column));
                assert(other[key_column] == Value::Integer(key as int));
                assert(with_key.count(other) > 0);
                assert(with_key.len() > 0);
                assert(allowed.flags@[key - first_key]);
            }
        }
    }
    Ok(allowed)
}

} // verus!
