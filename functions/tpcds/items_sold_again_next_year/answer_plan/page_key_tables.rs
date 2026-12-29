//! The flags of the keys of all filters of a selective scan, made once for all workers.
//!
//! `list_keys_once` puts the chains that have keys into one chain and adds an operator that
//! runs on one worker: it takes the batches of all chains, and when no more come it makes the
//! flags of each chain's keys and sends them as one item. Every worker of the scan reads that
//! item, so the flags are in memory once.
//!
//! Where the plan says that a chain has each key once, the operator fails if it meets a key a
//! second time. A scan that has finished can so promise `has_each_key_once` of that chain.

use super::kit_distinct_keys::{has_each_key_once, rows_with_key};
use super::kit_rows::sends_exactly;
use super::page_key_chains::{
    KeyBatch, ends_after, has_run_to_its_end, have_rows_of_chains, is_batch_of_a_chain,
    keys_in_column, list_keys_of_chain, rows_of_chain, sends_batches_of_chains, unite_key_chains,
};
use super::page_select_rows::AllowedKeys;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, RecordBatchOperatorSpec, Sender, Unary, UnaryError,
    UnaryFactory, UnaryResult,
};
use planner::types::Type;
use sql_semantics::facts::arrivals::{each_item_is_in_a_list, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::row_bags::item_is_only_in_its_list;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, one_worker_can_send, operator_can_send};
use sql_semantics::pipeline::chain_after::can_be_all_sent;
use sql_semantics::pipeline::channels::is_merged_from;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnaryFactorySpec, UnarySpec, continue_history,
    create_error, is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The flags of the keys of each filter. Every worker holds the same ones.
pub struct KeyTables {
    pub filters: Arc<Vec<AllowedKeys>>,
}

/// Whether the key column of every chain is one of its columns, and has numbers of 32 bits.
pub open spec fn can_list_keys(
    key_columns: Seq<usize>,
    distinct: Seq<bool>,
    key_types: Seq<Seq<Type>>,
) -> bool {
    &&& key_columns.len() == distinct.len() == key_types.len()
    &&& forall|f: int|
        0 <= f < key_columns.len() ==> {
            &&& (#[trigger] key_columns[f]) < key_types[f].len()
            &&& key_types[f][key_columns[f] as int] == Type::Int32
        }
}

/// Whether `tables` has the flags of the keys in `items`: for filter `f`, the numbers that the
/// rows of chain `f` have in column `key_columns[f]`. Where `distinct[f]`, no two of those rows
/// have the same number.
pub open spec fn are_tables_of(
    tables: KeyTables,
    items: Seq<KeyBatch>,
    key_columns: Seq<usize>,
    distinct: Seq<bool>,
) -> bool {
    &&& tables.filters@.len() == key_columns.len()
    &&& forall|f: int|
        0 <= f < key_columns.len() ==> {
            let rows = #[trigger] rows_of_chain(items, f);
            &&& tables.filters@[f].are_keys(keys_in_column(rows, key_columns[f] as int))
            &&& distinct[f] ==> has_each_key_once(rows, key_columns[f] as int)
        }
}

/// Takes the batches of all chains, and sends one item with the flags of their keys when it is
/// finished. It sends nothing if it took no batch.
pub open spec fn lists_keys(
    key_columns: Seq<usize>,
    distinct: Seq<bool>,
    key_types: Seq<Seq<Type>>,
) -> OperatorDefinition<KeyBatch, KeyTables> {
    OperatorDefinition {
        accepts: |earlier: Seq<KeyBatch>, item: KeyBatch| is_batch_of_a_chain(item, key_types),
        allows: |history: Seq<Taken<KeyBatch, KeyTables>>, is_finished: bool|
            {
                let sent = items_sent(history);
                ||| sent.len() == 0 && (is_finished ==> history.len() == 0)
                ||| sent.len() == 1 && are_tables_of(
                    sent[0],
                    items_taken(history),
                    key_columns,
                    distinct,
                )
            },
    }
}

/// The operator that makes the flags, on the one worker that runs it.
pub struct ListKeys {
    key_columns: Vec<usize>,
    distinct: Vec<bool>,
    /// The batches that came so far.
    items: Vec<KeyBatch>,
    /// Whether the flags were made, or there was no batch to make them from.
    is_finished: bool,
    key_types: Ghost<Seq<Seq<Type>>>,
    history: Ghost<Seq<Taken<KeyBatch, KeyTables>>>,
}

impl operator::UnarySpecImpl<KeyBatch, KeyTables> for ListKeys {
    closed spec fn definition(&self) -> OperatorDefinition<KeyBatch, KeyTables> {
        lists_keys(self.key_columns@, self.distinct@, self.key_types@)
    }

    closed spec fn invariant(&self) -> bool {
        &&& can_list_keys(self.key_columns@, self.distinct@, self.key_types@)
        &&& if self.is_finished {
            (lists_keys(self.key_columns@, self.distinct@, self.key_types@).allows)(
                self.history@,
                true,
            )
        } else {
            &&& items_sent(self.history@).len() == 0
            &&& self.items@ == items_taken(self.history@)
            &&& forall|i: int|
                0 <= i < self.items.len() ==> is_batch_of_a_chain(
                    #[trigger] self.items[i],
                    self.key_types@,
                )
        }
    }

    closed spec fn history(&self) -> Seq<Taken<KeyBatch, KeyTables>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<KeyBatch, KeyTables> for ListKeys {
    fn consume(
        &mut self,
        item: KeyBatch,
        sender: &mut dyn Sender<KeyTables>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        if self.is_finished {
            return Err(create_error("a batch of keys came after the flags were made"));
        }
        let ghost before = self.history@;
        let ghost taken = item;
        self.items.push(item);
        proof {
            let nothing = sent_between(sender.sent(), sender.sent());
            assert(nothing =~= Seq::<KeyTables>::empty());
            self.history = Ghost(before.push(Taken { item: taken, sent: nothing }));
            taking_in_goes_on(before, taken);
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<KeyTables>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        if self.is_finished || self.items.len() == 0 {
            proof {
                nothing_was_sent(before, sent_before);
            }
            self.is_finished = true;
            return Ok(true);
        }
        let filter_count = self.key_columns.len();
        let mut filters: Vec<AllowedKeys> = Vec::new();
        for f in 0..filter_count
            invariant
                filter_count == self.key_columns.len(),
                can_list_keys(self.key_columns@, self.distinct@, self.key_types@),
                forall|i: int|
                    0 <= i < self.items.len() ==> is_batch_of_a_chain(
                        #[trigger] self.items[i],
                        self.key_types@,
                    ),
                filters.len() == f,
                forall|g: int|
                    0 <= g < f ==> {
                        let rows = #[trigger] rows_of_chain(self.items@, g);
                        &&& filters[g].are_keys(keys_in_column(rows, self.key_columns[g] as int))
                        &&& self.distinct[g] ==> has_each_key_once(rows, self.key_columns[g] as int)
                    },
        {
            let listed = list_keys_of_chain(
                self.items.as_slice(),
                f,
                self.key_columns[f],
                self.distinct[f],
                Ghost(self.key_types@),
            );
            match listed {
                Ok(allowed) => {
                    filters.push(allowed);
                },
                Err(message) => {
                    return Err(create_error(message));
                },
            }
        }
        let tables = KeyTables { filters: Arc::new(filters) };
        let ghost sent_tables = tables;
        sender.send(tables)?;
        self.is_finished = true;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![sent_tables]);
            self.history = Ghost(continue_history(before, sent));
            sending_goes_on(before, sent);
            assert(items_sent(self.history@) =~= seq![sent_tables]);
            assert(are_tables_of(
                sent_tables,
                items_taken(self.history@),
                self.key_columns@,
                self.distinct@,
            ));
        }
        Ok(true)
    }
}

/// Creates the operator that makes the flags, on the worker that runs it.
pub struct ListKeysFactory {
    pub key_columns: Vec<usize>,
    pub distinct: Vec<bool>,
    pub key_types: Ghost<Seq<Seq<Type>>>,
}

impl operator::UnaryFactorySpecImpl<KeyBatch, KeyTables> for ListKeysFactory {
    open spec fn definition(&self) -> OperatorDefinition<KeyBatch, KeyTables> {
        lists_keys(self.key_columns@, self.distinct@, self.key_types@)
    }

    open spec fn can_build(&self) -> bool {
        can_list_keys(self.key_columns@, self.distinct@, self.key_types@)
    }
}

impl UnaryFactory<KeyBatch, KeyTables> for ListKeysFactory {
    type Unary = ListKeys;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<ListKeys> {
        proof {
            let nothing = Seq::<Taken<KeyBatch, KeyTables>>::empty();
            assert(items_taken(nothing) =~= Seq::<KeyBatch>::empty());
            assert(items_sent(nothing) =~= Seq::<KeyTables>::empty());
        }
        Built::new(
            ListKeys {
                key_columns: self.key_columns,
                distinct: self.distinct,
                items: Vec::new(),
                is_finished: false,
                key_types: self.key_types,
                history: Ghost(Seq::empty()),
            },
        )
    }
}

proof fn list_keys_is_proved()
    ensures
        is_proved::<KeyBatch, KeyTables, ListKeys>(),
{
    assert forall|operator: ListKeys| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

/// Whether, for each chain that has to have each key once, no two of its rows have the same
/// number in the key column.
pub open spec fn have_keys_once(
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    distinct: Seq<bool>,
) -> bool {
    forall|f: int|
        0 <= f < key_rows.len() && distinct[f] ==> has_each_key_once(
            #[trigger] key_rows[f],
            key_columns[f] as int,
        )
}

/// Whether `items` is all that the operator has sent which made the flags of the keys of the
/// chains, where chain `f` has the rows `key_rows[f]` with its keys in column `key_columns[f]`:
/// one item with the flags, or none if no chain has a row.
pub open spec fn are_all_tables_of(
    items: Seq<KeyTables>,
    key_rows: Seq<Rows>,
    key_columns: Seq<usize>,
    distinct: Seq<bool>,
) -> bool {
    &&& items.len() <= 1
    &&& items.len() == 1 ==> {
        &&& items[0].filters@.len() == key_rows.len()
        &&& forall|f: int|
            0 <= f < key_rows.len() ==> (#[trigger] items[0].filters@[f]).are_keys(
                keys_in_column(key_rows[f], key_columns[f] as int),
            )
    }
    &&& items.len() == 0 ==> forall|f: int|
        0 <= f < key_rows.len() ==> (#[trigger] key_rows[f]).len() == 0
    &&& have_keys_once(key_rows, key_columns, distinct)
}

/// No rows have each key once.
proof fn no_rows_have_each_key_once(rows: Rows, column: int)
    requires
        rows.len() == 0,
    ensures
        has_each_key_once(rows, column),
{
    assert forall|key: int| #[trigger] rows_with_key(rows, column, key).len() <= 1 by {
        assert(rows_with_key(rows, column, key) =~= Multiset::<Row>::empty());
    }
}

/// One chain that sends a single item: the flags of the keys of all `chains`, made by one
/// worker once every chain has run to its end. Chain `f` sends `key_rows[f]`, with its keys in
/// column `key_columns[f]`. Where `distinct[f]`, the query fails if two rows of chain `f` have
/// the same key, so a chain that has finished has each key once.
pub fn list_keys_once(
    chains: Vec<RecordBatchOperatorSpec>,
    key_columns: Vec<usize>,
    distinct: Vec<bool>,
    Ghost(key_rows): Ghost<Seq<Rows>>,
    Ghost(key_types): Ghost<Seq<Seq<Type>>>,
) -> (tables: BoxedChain<KeyTables>)
    requires
        0 < chains.len() == key_rows.len() == key_types.len(),
        key_columns.len() == chains.len() == distinct.len(),
        forall|f: int|
            0 <= f < chains.len() ==> {
                &&& (#[trigger] chains[f]).worker_count() == chains[0].worker_count()
                &&& sends_exactly(chains[f], key_rows[f], key_types[f])
                &&& key_columns[f] < key_types[f].len()
                &&& key_types[f][key_columns[f] as int] == Type::Int32
            },
    ensures
        tables.worker_count() == chains[0].worker_count(),
        forall|items: Seq<KeyTables>| #[trigger]
            can_be_all_sent(tables, items) ==> are_all_tables_of(
                items,
                key_rows,
                key_columns@,
                distinct@,
            ),
        forall|sent: Seq<Seq<KeyTables>>| #[trigger]
            tables.can_send(sent, true) ==> have_keys_once(key_rows, key_columns@, distinct@),
        forall|f: int| 0 <= f < chains.len() ==> ends_after(tables, #[trigger] chains[f]),
{
    let ghost all_chains = chains@;
    let ghost columns = key_columns@;
    let ghost is_distinct = distinct@;
    let ghost definition = lists_keys(columns, is_distinct, key_types);
    proof {
        assert forall|f: int| 0 <= f < columns.len() implies {
            &&& (#[trigger] columns[f]) < key_types[f].len()
            &&& key_types[f][columns[f] as int] == Type::Int32
        } by {
            assert(chains[f].worker_count() == chains[0].worker_count());
        }
    }
    let keys = unite_key_chains(chains, Ghost(key_rows), Ghost(key_types));
    let worker = keys.dispatcher().next_worker();
    proof {
        list_keys_is_proved();
        assert forall|sent: Seq<Seq<KeyBatch>>, received: Seq<KeyBatch>, sources: Seq<int>, i: int|
            {
                &&& sent.len() == keys.worker_count()
                &&& keys.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (definition.accepts)(received.take(i), #[trigger] received[i]) by {
            merged_items_are_those_of_all_lists(received, sent, sources, false);
            let all = sent.flatten_alt();
            assert(received.to_multiset().count(received[i]) > 0);
            assert(all.to_multiset().contains(received[i]));
            let place = all.index_of(received[i]);
            each_item_is_in_a_list(sent, place);
            let (w, j) = choose|w: int, j: int|
                0 <= w < sent.len() && 0 <= j < sent[w].len() && #[trigger] sent[w][j] == all[place];
            assert(is_batch_of_a_chain(sent[w][j], key_types));
        }
    }
    let factory = ListKeysFactory { key_columns, distinct, key_types: Ghost(key_types) };
    let tables = keys.chain_on_single_worker(worker, factory).boxed();
    proof {
        assert forall|table_sent: Seq<Seq<KeyTables>>| #[trigger]
            tables.can_send(table_sent, true) implies {
            &&& 0 <= worker < table_sent.len()
            &&& forall|other: int|
                0 <= other < table_sent.len() && other != worker ==> (#[trigger] table_sent[other]).len()
                    == 0
            &&& are_all_tables_of(table_sent[worker as int], key_rows, columns, is_distinct)
            &&& forall|f: int| 0 <= f < all_chains.len() ==> has_run_to_its_end(#[trigger] all_chains[f])
        } by {
            let sent = choose|sent: Seq<Seq<KeyBatch>>|
                {
                    &&& sent.len() == table_sent.len() == keys.worker_count()
                    &&& #[trigger] keys.can_send(sent, true)
                    &&& one_worker_can_send(definition, worker as int, sent, table_sent, true)
                };
            let (received, sources) = choose|received: Seq<KeyBatch>, sources: Seq<int>|
                {
                    &&& #[trigger] is_merged_from(received, sent, sources, true)
                    &&& operator_can_send(definition, received, table_sent[worker as int], true)
                };
            merged_items_are_those_of_all_lists(received, sent, sources, true);
            assert(can_be_all_sent(keys, received));
            assert(have_rows_of_chains(received, key_rows));
            let history = choose|history: Seq<Taken<KeyBatch, KeyTables>>|
                {
                    &&& #[trigger] (definition.allows)(history, true)
                    &&& items_taken(history) == received
                    &&& items_sent(history) == table_sent[worker as int]
                };
            let made = table_sent[worker as int];
            assert forall|f: int| 0 <= f < key_rows.len() implies {
                &&& made.len() == 0 ==> (#[trigger] key_rows[f]).len() == 0
                &&& made.len() == 1 ==> made[0].filters@[f].are_keys(
                    keys_in_column(key_rows[f], columns[f] as int),
                )
                &&& is_distinct[f] ==> has_each_key_once(key_rows[f], columns[f] as int)
            } by {
                assert(rows_of_chain(received, f) == key_rows[f]);
                if made.len() == 0 {
                    assert(received.len() == 0);
                    assert(rows_of_chain(received, f) =~= Multiset::<Row>::empty());
                    no_rows_have_each_key_once(key_rows[f], columns[f] as int);
                }
            }
            assert forall|f: int| 0 <= f < all_chains.len() implies has_run_to_its_end(
                #[trigger] all_chains[f],
            ) by {
                assert(ends_after(keys, all_chains[f]));
            }
        }
        assert forall|items: Seq<KeyTables>| #[trigger]
            can_be_all_sent(tables, items) implies are_all_tables_of(
            items,
            key_rows,
            columns,
            is_distinct,
        ) by {
            let table_sent = choose|table_sent: Seq<Seq<KeyTables>>|
                {
                    &&& table_sent.len() == tables.worker_count()
                    &&& #[trigger] tables.can_send(table_sent, true)
                    &&& items.to_multiset() == table_sent.flatten_alt().to_multiset()
                };
            let made = table_sent[worker as int];
            assert forall|item: KeyTables| #[trigger]
                items.to_multiset().count(item) == made.to_multiset().count(item) by {
                assert forall|other: int| 0 <= other < table_sent.len() && other != worker implies !(
                #[trigger] table_sent[other]).contains(item) by {
                    assert(table_sent[other].len() == 0);
                }
                item_is_only_in_its_list(table_sent, worker as int, item);
            }
            assert(items.to_multiset() =~= made.to_multiset());
            items.to_multiset_ensures();
            made.to_multiset_ensures();
            assert(items.len() == made.len());
            if items.len() == 1 {
                assert(items.to_multiset().count(items[0]) > 0);
                assert(made.contains(items[0]));
                assert(items[0] == made[0]);
            }
        }
        assert forall|f: int| 0 <= f < all_chains.len() implies ends_after(
            tables,
            #[trigger] all_chains[f],
        ) by {
            assert forall|table_sent: Seq<Seq<KeyTables>>| #[trigger]
                tables.can_send(table_sent, true) implies has_run_to_its_end(all_chains[f]) by {}
        }
    }
    tables
}

} // verus!
