//! The keys that a selective scan filters with, taken from chains of a plan.
//!
//! A plan joins a large table with small chains: each has the rows that one column of the large
//! table has to be equal to. `unite_key_chains` puts the batches of such chains into one chain,
//! each with the number of the chain it comes from, so that whoever starts after that chain has
//! finished gets all of them. `list_keys_of_chain` then makes the flags of one chain's keys.
//!
//! The keys of a chain are said as the plan's join says them: a number is a key if it is equal,
//! as SQL compares, to the value in the key column of one of the chain's rows.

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
    find_item_with_row, rows_of_items, rows_of_one_item_are_among_all,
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
use sql_semantics::sql::expression::{CompareType, compare};
use sql_semantics::sql::value::{Row, Rows, Value};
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

/// Whether every row of `batch` is one of `rows`.
pub open spec fn has_rows_among(batch: RecordBatch, rows: Rows) -> bool {
    forall|r: int| 0 <= r < batch.rows().len() ==> rows.count(#[trigger] batch.rows()[r]) > 0
}

/// Whether the workers have sent the batches of chain number `chain`, which has `rows` in
/// columns of `types`: every batch is of that chain, and every row is in one of them.
pub open spec fn are_batches_of_chain(
    sent: Seq<Seq<KeyBatch>>,
    chain: usize,
    rows: Rows,
    types: Seq<Type>,
) -> bool {
    &&& forall|w: int, j: int|
        0 <= w < sent.len() && 0 <= j < sent[w].len() ==> {
            &&& (#[trigger] sent[w][j]).chain == chain
            &&& sent[w][j].batch.column_types() == types
            &&& has_rows_among(sent[w][j].batch, rows)
        }
    &&& forall|row: Row| #[trigger]
        rows.count(row) > 0 ==> exists|w: int, j: int|
            0 <= w < sent.len() && 0 <= j < sent[w].len() && (#[trigger] sent[w][j]).batch.rows().contains(
                row,
            )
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

/// Whether `chain`, once it is finished, has sent the batches of chain number `number`.
pub open spec fn sends_batches_of_chain<C: Chain<KeyBatch>>(
    chain: C,
    number: usize,
    rows: Rows,
    types: Seq<Type>,
) -> bool {
    forall|sent: Seq<Seq<KeyBatch>>| #[trigger]
        chain.can_send(sent, true) ==> are_batches_of_chain(sent, number, rows, types)
}

/// Whether `items` are the batches of all chains, where chain `f` has `key_rows[f]` in columns
/// of `key_types[f]`.
pub open spec fn are_batches_of_chains(
    items: Seq<KeyBatch>,
    key_rows: Seq<Rows>,
    key_types: Seq<Seq<Type>>,
) -> bool {
    &&& forall|i: int|
        0 <= i < items.len() ==> {
            let item = #[trigger] items[i];
            &&& item.chain < key_rows.len()
            &&& item.batch.column_types() == key_types[item.chain as int]
            &&& has_rows_among(item.batch, key_rows[item.chain as int])
        }
    &&& forall|f: int, row: Row|
        0 <= f < key_rows.len() && #[trigger] key_rows[f].count(row) > 0 ==> exists|i: int|
            0 <= i < items.len() && (#[trigger] items[i]).chain == f && items[i].batch.rows().contains(
                row,
            )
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

/// A finished operator that calls such a function has sent each batch that it took in, in the
/// same order.
proof fn one_worker_names_each_batch<F: FnMut(RecordBatch) -> UnaryResult<KeyBatch>>(
    function: F,
    chain: usize,
    history: Seq<Taken<RecordBatch, KeyBatch>>,
)
    requires
        names_chain(function, chain),
        (sends_results::<RecordBatch, KeyBatch, F>(function).allows)(history, true),
    ensures
        items_sent(history).len() == history.len(),
        items_taken(history).len() == history.len(),
        forall|i: int|
            0 <= i < history.len() ==> (#[trigger] items_sent(history)[i]).chain == chain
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
        one_worker_names_each_batch(function, chain, earlier);
        taking_in_and_sending_goes_on(earlier, item, sent);
        assert(history[history.len() - 1] == Taken { item, sent });
        assert(sent.len() == 1 && can_return(function, item, sent[0]));
        returned_result(function, item, sent[0]);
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
    assert forall|named_sent: Seq<Seq<KeyBatch>>| #[trigger]
        named.can_send(named_sent, true) implies are_batches_of_chain(
        named_sent,
        chain,
        rows,
        types,
    ) by {
        let (sent, received) = choose|sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>|
            {
                &&& sent.len() == batches.worker_count()
                &&& #[trigger] batches.can_send(sent, true)
                &&& #[trigger] can_bring(batches, sent, received, true)
                &&& operators_can_send(definitions, received, named_sent, true)
            };
        assert(has_run_to_its_end(batches));
        assert(arrives_at_any_worker(sent, received, true));
        assert(have_types(sent, types));
        rows_of_workers_are_rows_of_batches(sent);
        let all = sent.flatten_alt();
        let all_received = received.flatten_alt();
        assert forall|w: int| 0 <= w < named_sent.len() implies {
            &&& (#[trigger] named_sent[w]).len() == received[w].len()
            &&& forall|j: int|
                0 <= j < named_sent[w].len() ==> (#[trigger] named_sent[w][j]).chain == chain
                    && named_sent[w][j].batch == received[w][j]
        } by {
            assert(operator_can_send(definitions[w], received[w], named_sent[w], true));
            let history = choose|history: Seq<Taken<RecordBatch, KeyBatch>>|
                {
                    &&& #[trigger] (definitions[w].allows)(history, true)
                    &&& items_taken(history) == received[w]
                    &&& items_sent(history) == named_sent[w]
                };
            assert(builder.ensures((), functions[w]));
            one_worker_names_each_batch(functions[w], chain, history);
        }
        assert forall|w: int, j: int| 0 <= w < named_sent.len() && 0 <= j < named_sent[w].len() implies {
            &&& (#[trigger] named_sent[w][j]).chain == chain
            &&& named_sent[w][j].batch.column_types() == types
            &&& has_rows_among(named_sent[w][j].batch, rows)
        } by {
            assert(named_sent[w].len() == received[w].len());
            let batch = received[w][j];
            a_list_is_part_of_all(received, w, j);
            assert(all_received.to_multiset().count(batch) > 0);
            assert(all.contains(batch));
            let k = all.index_of(batch);
            each_item_is_in_a_list(sent, k);
            rows_of_one_item_are_among_all(all, k, rows_in());
            assert forall|r: int| 0 <= r < batch.rows().len() implies rows.count(
                #[trigger] batch.rows()[r],
            ) > 0 by {
                assert(batch.rows().contains(batch.rows()[r]));
                assert(rows_in()(batch).count(batch.rows()[r]) > 0);
            }
        }
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies exists|w: int, j: int|
            0 <= w < named_sent.len() && 0 <= j < named_sent[w].len() && (
            #[trigger] named_sent[w][j]).batch.rows().contains(row) by {
            let k = find_item_with_row(all, rows_in(), row);
            let batch = all[k];
            assert(all.contains(batch));
            assert(all_received.to_multiset().count(batch) > 0);
            assert(all_received.contains(batch));
            let place = all_received.index_of(batch);
            each_item_is_in_a_list(received, place);
            let (w, j) = choose|w: int, j: int|
                0 <= w < received.len() && 0 <= j < received[w].len() && #[trigger] received[w][j]
                    == all_received[place];
            assert(named_sent[w].len() == received[w].len());
            assert(named_sent[w][j].batch == batch);
            assert(batch.rows().to_multiset().count(row) > 0);
            assert(batch.rows().contains(row));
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
        forall|items: Seq<KeyBatch>| #[trigger]
            can_be_all_sent(keys, items) ==> are_batches_of_chains(items, key_rows, key_types),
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
        assert forall|items: Seq<KeyBatch>| #[trigger]
            can_be_all_sent(keys, items) implies are_batches_of_chains(
            items,
            key_rows,
            key_types,
        ) by {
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
            assert forall|c: int| 0 <= c < count implies are_batches_of_chain(
                #[trigger] sent_by_chain[c],
                number_of(c) as usize,
                key_rows[number_of(c)],
                key_types[number_of(c)],
            ) by {
                assert(all[c].can_send(sent_by_chain[c], true));
            }
            assert forall|i: int| 0 <= i < items.len() implies {
                let item = #[trigger] items[i];
                &&& item.chain < key_rows.len()
                &&& item.batch.column_types() == key_types[item.chain as int]
                &&& has_rows_among(item.batch, key_rows[item.chain as int])
            } by {
                let item = items[i];
                assert(items.contains(item));
                assert(every.to_multiset().count(item) > 0);
                assert(every.contains(item));
                let place = every.index_of(item);
                each_item_is_in_a_list(by_worker, place);
                let (l, j) = choose|l: int, j: int|
                    0 <= l < by_worker.len() && 0 <= j < by_worker[l].len()
                        && #[trigger] by_worker[l][j] == every[place];
                each_item_is_in_a_list(sent_by_chain, l);
                let (c, w) = choose|c: int, w: int|
                    0 <= c < sent_by_chain.len() && 0 <= w < sent_by_chain[c].len()
                        && #[trigger] sent_by_chain[c][w] == by_worker[l];
                assert(sent_by_chain[c][w][j] == item);
                assert(are_batches_of_chain(
                    sent_by_chain[c],
                    number_of(c) as usize,
                    key_rows[number_of(c)],
                    key_types[number_of(c)],
                ));
            }
            assert forall|f: int, row: Row|
                0 <= f < key_rows.len() && #[trigger] key_rows[f].count(row) > 0 implies exists|i: int|
                0 <= i < items.len() && (#[trigger] items[i]).chain == f
                    && items[i].batch.rows().contains(row) by {
                let c = if f == 0 { 0 } else { count - f };
                assert(number_of(c) == f);
                assert(are_batches_of_chain(
                    sent_by_chain[c],
                    number_of(c) as usize,
                    key_rows[number_of(c)],
                    key_types[number_of(c)],
                ));
                let (w, j) = choose|w: int, j: int|
                    0 <= w < sent_by_chain[c].len() && 0 <= j < sent_by_chain[c][w].len() && (
                    #[trigger] sent_by_chain[c][w][j]).batch.rows().contains(row);
                let item = sent_by_chain[c][w][j];
                a_list_is_part_of_all(sent_by_chain, c, w);
                let l = by_worker.index_of(sent_by_chain[c][w]);
                a_list_is_part_of_all(by_worker, l, j);
                assert(every.contains(item));
                assert(items.to_multiset().count(item) > 0);
                assert(items.contains(item));
                let i = items.index_of(item);
                assert(items[i].chain == f && items[i].batch.rows().contains(row));
            }
        }
    }
    keys
}

/// Whether `value` is no number, or one from `lowest` to `highest`.
pub open spec fn is_in_key_range(lowest: int, highest: int, value: Value) -> bool {
    value matches Value::Integer(key) ==> lowest <= key <= highest
}

/// Whether `value` is no number, or one whose flag is set, where the first flag is of
/// `first_key`.
pub open spec fn is_flagged(flags: Seq<bool>, first_key: int, value: Value) -> bool {
    value matches Value::Integer(key) ==> first_key <= key < first_key + flags.len() && flags[key
        - first_key]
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

/// Sets the flags of the numbers in `column` of `batch`, whose rows are among `rows`.
fn flag_keys(
    batch: &RecordBatch,
    column: usize,
    first_key: i32,
    flags: KeyFlags,
    Ghost(rows): Ghost<Rows>,
) -> (marked: KeyFlags)
    requires
        column < batch.column_types().len(),
        batch.column_types()[column as int] == Type::Int32,
        has_rows_among(*batch, rows),
        forall|r: int|
            0 <= r < batch.rows().len() ==> is_in_key_range(
                first_key as int,
                first_key + flags@.len() - 1,
                #[trigger] batch.rows()[r][column as int],
            ),
        forall|place: int|
            0 <= place < flags@.len() && #[trigger] flags@[place] ==> is_equal_to_a_key(
                Value::Integer(first_key + place),
                rows,
                column as int,
            ),
    ensures
        marked@.len() == flags@.len(),
        forall|place: int| 0 <= place < flags@.len() && flags@[place] ==> #[trigger] marked@[place],
        forall|place: int|
            0 <= place < marked@.len() && #[trigger] marked@[place] ==> is_equal_to_a_key(
                Value::Integer(first_key + place),
                rows,
                column as int,
            ),
        forall|r: int|
            0 <= r < batch.rows().len() ==> is_flagged(
                marked@,
                first_key as int,
                #[trigger] batch.rows()[r][column as int],
            ),
{
    let values = batch.read_column::<i32>(column);
    let count = batch.count_rows();
    let mut marked = flags;
    for r in 0..count
        invariant
            count == batch.rows().len() == values@.len(),
            has_rows_among(*batch, rows),
            forall|row: int|
                0 <= row < count ==> #[trigger] batch.rows()[row][column as int] == value_or_null(
                    values@[row],
                ),
            forall|row: int|
                0 <= row < count ==> is_in_key_range(
                    first_key as int,
                    first_key + flags@.len() - 1,
                    #[trigger] batch.rows()[row][column as int],
                ),
            marked@.len() == flags@.len(),
            forall|place: int| 0 <= place < flags@.len() && flags@[place] ==> #[trigger] marked@[place],
            forall|place: int|
                0 <= place < marked@.len() && #[trigger] marked@[place] ==> is_equal_to_a_key(
                    Value::Integer(first_key + place),
                    rows,
                    column as int,
                ),
            forall|row: int|
                0 <= row < r ==> is_flagged(
                    marked@,
                    first_key as int,
                    #[trigger] batch.rows()[row][column as int],
                ),
    {
        if let Some(key) = values.read(r) {
            let ghost row = batch.rows()[r as int];
            assert(batch.rows()[r as int][column as int] == Value::Integer(key as int));
            let place = (key as i64 - first_key as i64) as usize;
            marked.set(place);
            proof {
                assert(rows.count(row) > 0);
                assert(are_equal(row[column as int], Value::Integer(key as int)));
            }
        }
    }
    marked
}

/// A row of chain `chain` that makes `key` one of its keys, and the batch that it is in.
proof fn find_row_with_key(
    items: Seq<KeyBatch>,
    key_rows: Seq<Rows>,
    key_types: Seq<Seq<Type>>,
    chain: int,
    column: int,
    key: int,
) -> (place: (int, int))
    requires
        are_batches_of_chains(items, key_rows, key_types),
        0 <= chain < key_rows.len(),
        0 <= column < key_types[chain].len(),
        key_types[chain][column] == Type::Int32,
        keys_in_column(key_rows[chain], column)(key),
    ensures
        0 <= place.0 < items.len(),
        items[place.0].chain == chain,
        0 <= place.1 < items[place.0].batch.rows().len(),
        items[place.0].batch.rows()[place.1][column] == Value::Integer(key),
{
    let other = choose|other: Row| #[trigger]
        key_rows[chain].count(other) > 0 && are_equal(other[column], Value::Integer(key));
    let i = choose|i: int|
        0 <= i < items.len() && (#[trigger] items[i]).chain == chain
            && items[i].batch.rows().contains(other);
    let batch = items[i].batch;
    let r = batch.rows().index_of(other);
    batch.values_have_their_types();
    assert(is_null_or_value(batch.rows()[r], column, batch.column_types()[column]));
    assert(is_null_or::<i32>(other, column));
    (i, r)
}

/// The flags of the keys of chain number `chain`, which are in its column `column`. It fails
/// if the smallest and the largest key are too far apart for one flag for each number between
/// them.
pub fn list_keys_of_chain(
    items: &[KeyBatch],
    chain: usize,
    column: usize,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (result: Result<AllowedKeys, &'static str>)
    requires
        are_batches_of_chains(items@, key_rows, key_types),
        chain < key_rows.len(),
        column < key_types[chain as int].len(),
        key_types[chain as int][column as int] == Type::Int32,
    ensures
        result matches Ok(allowed) ==> allowed.are_keys(
            keys_in_column(key_rows[chain as int], column as int),
        ),
{
    let ghost rows = key_rows[chain as int];
    let ghost keys = keys_in_column(rows, column as int);
    let mut lowest = i32::MAX;
    let mut highest = i32::MIN;
    for i in 0..items.len()
        invariant
            are_batches_of_chains(items@, key_rows, key_types),
            chain < key_rows.len(),
            column < key_types[chain as int].len(),
            key_types[chain as int][column as int] == Type::Int32,
            forall|other: int, r: int|
                0 <= other < i && items[other].chain == chain && 0 <= r
                    < items[other].batch.rows().len() ==> is_in_key_range(
                    lowest as int,
                    highest as int,
                    #[trigger] items[other].batch.rows()[r][column as int],
                ),
    {
        if items[i].chain == chain {
            let range = widen_key_range(&items[i].batch, column, lowest, highest);
            lowest = range.0;
            highest = range.1;
        }
    }
    if lowest > highest {
        let allowed = AllowedKeys { first_key: 0, flags: KeyFlags::create(0) };
        proof {
            assert forall|key: i32| #[trigger] allowed.has(key as int) == keys(key as int) by {
                if keys(key as int) {
                    let (i, r) = find_row_with_key(
                        items@,
                        key_rows,
                        key_types,
                        chain as int,
                        column as int,
                        key as int,
                    );
                    assert(is_in_key_range(
                        lowest as int,
                        highest as int,
                        items[i].batch.rows()[r][column as int],
                    ));
                }
            }
        }
        return Ok(allowed);
    }
    let span = highest as i64 - lowest as i64 + 1;
    if span > MOST_FLAGS as i64 {
        return Err("the keys of a filter are too far apart for one flag each");
    }
    let span = span as usize;
    let mut flags = KeyFlags::create(span);
    for i in 0..items.len()
        invariant
            are_batches_of_chains(items@, key_rows, key_types),
            chain < key_rows.len(),
            rows == key_rows[chain as int],
            column < key_types[chain as int].len(),
            key_types[chain as int][column as int] == Type::Int32,
            flags@.len() >= span == highest - lowest + 1,
            forall|other: int, r: int|
                0 <= other < items.len() && items[other].chain == chain && 0 <= r
                    < items[other].batch.rows().len() ==> is_in_key_range(
                    lowest as int,
                    highest as int,
                    #[trigger] items[other].batch.rows()[r][column as int],
                ),
            forall|place: int|
                0 <= place < flags@.len() && #[trigger] flags@[place] ==> is_equal_to_a_key(
                    Value::Integer(lowest + place),
                    rows,
                    column as int,
                ),
            forall|other: int, r: int|
                0 <= other < i && items[other].chain == chain && 0 <= r
                    < items[other].batch.rows().len() ==> is_flagged(
                    flags@,
                    lowest as int,
                    #[trigger] items[other].batch.rows()[r][column as int],
                ),
    {
        if items[i].chain == chain {
            flags = flag_keys(&items[i].batch, column, lowest, flags, Ghost(rows));
        }
    }
    let allowed = AllowedKeys { first_key: lowest, flags };
    proof {
        assert forall|key: i32| #[trigger] allowed.has(key as int) == keys(key as int) by {
            if keys(key as int) {
                let (i, r) = find_row_with_key(
                    items@,
                    key_rows,
                    key_types,
                    chain as int,
                    column as int,
                    key as int,
                );
                assert(is_flagged(
                    allowed.flags@,
                    lowest as int,
                    items[i].batch.rows()[r][column as int],
                ));
            }
            if allowed.has(key as int) {
                assert(allowed.flags@[key - lowest]);
            }
        }
    }
    Ok(allowed)
}

} // verus!
