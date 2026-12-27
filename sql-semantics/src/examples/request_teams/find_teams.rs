//! The operator that looks up the services of requests, and returns their teams.

use super::collect_services::ServiceTable;
#[cfg(verus_only)]
use super::collect_services::{are_tables_of, rows_in_table};
#[cfg(verus_only)]
use super::join_pairs::{
    all_matches_are_the_join, more_requests, more_services, no_match_returns_nothing,
    requests_with_teams, row_of_pair, rows_for_other_workers_do_not_match,
};
use super::keyed_rows::as_slice;
#[cfg(verus_only)]
use super::keyed_rows::{KeyedRow, rows_in_item, view_rows};
use super::keyed_rows::{Request, RowsForWorker, Service};
#[cfg(verus_only)]
use super::match_rows::are_all_matches;
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_two_lists, taking_in_and_sending_goes_on};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::pipeline::chain_after::AllSent;
#[cfg(verus_only)]
use crate::pipeline::column_value::value_or_null;
use crate::pipeline::new_column::ColumnBuilder;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    all_rows, items_sent, items_taken, nothing_was_sent, sent_between,
};
#[cfg(verus_only)]
use crate::sql::value::Row;
use crate::sql::value::Rows;
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many rows a batch has at most.
const ROWS_PER_BATCH: usize = 8192;

/// Returns the id and the team for each request and each of `services` with the same key.
pub ghost struct FindTeamsDefinition {
    pub services: Rows,
    pub worker_count: int,
}

impl OperatorDefinition<RowsForWorker<Request>, RecordBatch> for FindTeamsDefinition {
    open spec fn accepts(
        &self,
        earlier: Seq<RowsForWorker<Request>>,
        item: RowsForWorker<Request>,
    ) -> bool {
        item.is_right(self.worker_count)
    }

    open spec fn allows(
        &self,
        history: Seq<Taken<RowsForWorker<Request>, RecordBatch>>,
        is_finished: bool,
    ) -> bool {
        all_rows(items_sent(history)).to_multiset() == requests_with_teams(
            rows_of_items(items_taken(history), rows_in_item()),
            self.services,
        )
    }
}

/// Keeps no requests. It only looks each one up in the tables.
pub struct FindTeams {
    allocator: SlabAllocator,
    tables: AllSent<ServiceTable>,
    definition: Ghost<FindTeamsDefinition>,
    history: Ghost<Seq<Taken<RowsForWorker<Request>, RecordBatch>>>,
}

/// Creates a batch with the rows of some of the pairs.
fn create_answer(
    allocator: &mut SlabAllocator,
    requests: &Vec<Request>,
    services: &Vec<Service>,
    pairs: &Vec<(usize, usize)>,
    from: usize,
    to: usize,
) -> (answer: Result<RecordBatch, OperatorError>)
    requires
        from <= to <= pairs.len(),
        to - from <= ROWS_PER_BATCH,
        forall|p: int|
            0 <= p < pairs.len() ==> (#[trigger] pairs[p]).0 < requests.len() && pairs[p].1
                < services.len(),
    ensures
        answer matches Ok(answer) ==> answer.rows() == pairs@.subrange(
            from as int,
            to as int,
        ).map_values(row_of_pair(requests@, services@)),
{
    let mut ids = ColumnBuilder::<i64>::new(allocator, to - from);
    let mut teams = ColumnBuilder::<&[u8]>::new(allocator, to - from);
    for p in from..to
        invariant
            from <= to <= pairs.len(),
            forall|p: int|
                0 <= p < pairs.len() ==> (#[trigger] pairs[p]).0 < requests.len() && pairs[p].1
                    < services.len(),
            ids.capacity() == to - from,
            teams.capacity() == to - from,
            ids@.len() == p - from,
            teams@.len() == p - from,
            forall|i: int|
                0 <= i < p - from ==> #[trigger] ids@[i] == value_or_null(
                    requests[pairs[from + i].0 as int].id,
                ),
            forall|i: int|
                0 <= i < p - from ==> #[trigger] teams@[i] == services[pairs[from + i].1 as int].row()[1],
    {
        let (i, j) = pairs[p];
        ids.push(allocator, requests[i].id)?;
        teams.push(allocator, as_slice(&services[j].team))?;
    }
    let columns = vec![ids.finish(), teams.finish()];
    let ghost created = columns@;
    let answer = RecordBatch::create(columns);
    proof {
        let expected = pairs@.subrange(from as int, to as int).map_values(
            row_of_pair(requests@, services@),
        );
        assert forall|i: int| 0 <= i < to - from implies #[trigger] answer.rows()[i]
            == expected[i] by {
            assert(answer.rows()[i] =~= seq![created[0].values()[i], created[1].values()[i]]);
            assert(expected[i] == row_of_pair(requests@, services@)(pairs[from + i]));
        }
        assert(answer.rows() =~= expected);
    }
    Ok(answer)
}

/// Sends the rows of all pairs.
fn send_pairs<S: Sender<RecordBatch>>(
    allocator: &mut SlabAllocator,
    requests: &Vec<Request>,
    services: &Vec<Service>,
    pairs: &Vec<(usize, usize)>,
    sender: &mut S,
) -> (result: Result<(), OperatorError>)
    requires
        are_all_matches(pairs@, requests@, services@),
    ensures
        result is Ok ==> {
            &&& final(sender).identity() == old(sender).identity()
            &&& old(sender).sent().is_prefix_of(final(sender).sent())
            &&& all_rows(
                sent_between(old(sender).sent(), final(sender).sent()),
            ).to_multiset() == requests_with_teams(
                view_rows(requests@).to_multiset(),
                view_rows(services@).to_multiset(),
            )
        },
{
    let ghost row_of = row_of_pair(requests@, services@);
    let ghost sent_before = sender.sent();
    let ghost mut sent = Seq::<RecordBatch>::empty();
    let mut from = 0;
    assert(all_rows(sent) =~= pairs@.take(0).map_values(row_of));
    while from < pairs.len()
        invariant
            from <= pairs.len(),
            are_all_matches(pairs@, requests@, services@),
            row_of == row_of_pair(requests@, services@),
            sender.identity() == old(sender).identity(),
            sender.sent() == sent_before + sent,
            all_rows(sent) == pairs@.take(from as int).map_values(row_of),
        decreases pairs.len() - from,
    {
        let to = if pairs.len() - from > ROWS_PER_BATCH {
            from + ROWS_PER_BATCH
        } else {
            pairs.len()
        };
        let answer = create_answer(allocator, requests, services, pairs, from, to)?;
        sender.send(answer)?;
        proof {
            let earlier = sent;
            sent = sent.push(answer);
            let lists = sent.map_values(|batch: RecordBatch| batch.rows());
            assert(lists.drop_last() =~= earlier.map_values(|batch: RecordBatch| batch.rows()));
            assert(all_rows(sent) =~= all_rows(earlier) + answer.rows());
            assert(all_rows(sent) =~= pairs@.take(to as int).map_values(row_of));
            assert(sender.sent() =~= sent_before + sent);
        }
        from = to;
    }
    proof {
        assert(pairs@.take(pairs.len() as int) =~= pairs@);
        assert(sent_between(sent_before, sender.sent()) =~= sent);
        assert(requests.len() <= usize::MAX && services.len() <= usize::MAX);
        all_matches_are_the_join(pairs@, requests@, services@);
    }
    Ok(())
}

impl FindTeams {
    pub fn create(
        tables: AllSent<ServiceTable>,
        definition: Ghost<FindTeamsDefinition>,
    ) -> (operator: Self)
        requires
            are_tables_of(tables@, definition@.services, definition@.worker_count),
        ensures
            operator.invariant(),
            operator.definition() == definition@,
            operator.history() == Seq::<Taken<RowsForWorker<Request>, RecordBatch>>::empty(),
    {
        let operator = FindTeams { allocator: SlabAllocator::new(false), tables, definition, history: Ghost(Seq::empty()) };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
            no_match_returns_nothing(Multiset::empty(), definition@.services);
            assert(all_rows(items_sent(operator.history@)).to_multiset() =~= Multiset::empty());
        }
        operator
    }
}

impl VerifiedOperator<RowsForWorker<Request>, RecordBatch, FindTeamsDefinition> for FindTeams {
    closed spec fn definition(&self) -> FindTeamsDefinition {
        self.definition@
    }

    closed spec fn invariant(&self) -> bool {
        let definition = self.definition@;
        &&& are_tables_of(self.tables@, definition.services, definition.worker_count)
        &&& OperatorDefinition::<RowsForWorker<Request>, RecordBatch>::allows(
            &definition,
            self.history@,
            true,
        )
    }

    closed spec fn history(&self) -> Seq<Taken<RowsForWorker<Request>, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }

    proof fn sends_what_is_defined(&self) {
    }

    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume<S: Sender<RecordBatch>>(
        &mut self,
        item: RowsForWorker<Request>,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let ghost definition = self.definition@;
        let ghost requests = rows_in_item()(item);
        let ghost mut sent = Seq::<RecordBatch>::empty();
        let tables = self.tables.as_slice();
        proof {
            no_match_returns_nothing(requests, Multiset::empty());
            assert(all_rows(sent).to_multiset() =~= Multiset::empty());
            assert(sender.sent() =~= sent_before + sent);
        }
        for t in 0..tables.len()
            invariant
                tables@ == self.tables@,
                self.definition@ == definition,
                self.history@ == before,
                are_tables_of(tables@, definition.services, definition.worker_count),
                item.is_right(definition.worker_count),
                requests == rows_in_item()(item),
                sender.identity() == old(sender).identity(),
                sender.sent() == sent_before + sent,
                all_rows(sent).to_multiset() == requests_with_teams(
                    requests,
                    rows_of_items(tables@.take(t as int), rows_in_table()),
                ),
        {
            let table = &tables[t];
            let ghost sent_earlier = sent;
            let ghost services = rows_in_table()(*table);
            proof {
                assert(tables@.take(t + 1).drop_last() =~= tables@.take(t as int));
                more_services(
                    requests,
                    rows_of_items(tables@.take(t as int), rows_in_table()),
                    services,
                );
            }
            if table.worker == item.worker {
                let pairs = table.services.find_matches(&item.rows);
                let ghost sent_until_now = sender.sent();
                send_pairs(&mut self.allocator, &item.rows, &table.services.rows, &pairs, sender)?;
                proof {
                    let new = sent_between(sent_until_now, sender.sent());
                    sent = sent_earlier + new;
                    assert(sender.sent() =~= sent_until_now + new);
                    assert(sender.sent() =~= sent_before + sent);
                    rows_of_two_lists(sent_earlier, new);
                    add_bags(all_rows(sent_earlier), all_rows(new));
                }
            } else {
                proof {
                    rows_for_other_workers_do_not_match(
                        requests,
                        services,
                        item.worker as int,
                        table.worker as int,
                        definition.worker_count,
                    );
                    assert(all_rows(sent).to_multiset() =~= requests_with_teams(
                        requests,
                        rows_of_items(tables@.take(t + 1), rows_in_table()),
                    ));
                }
            }
        }
        proof {
            assert(tables@.take(tables.len() as int) =~= tables@);
            assert(sent_between(sent_before, sender.sent()) =~= sent);
            self.history = Ghost(before.push(Taken { item, sent }));
            taking_in_and_sending_goes_on(before, item, sent);
            let items = items_taken(before);
            assert(items.push(item).drop_last() =~= items);
            more_requests(rows_of_items(items, rows_in_item()), requests, definition.services);
            rows_of_two_lists(items_sent(before), sent);
            add_bags(all_rows(items_sent(before)), all_rows(sent));
        }
        Ok(())
    }

    fn run<S: Sender<RecordBatch>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<RecordBatch>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

proof fn add_bags(first: Seq<Row>, second: Seq<Row>)
    ensures
        (first + second).to_multiset() == first.to_multiset().add(second.to_multiset()),
{
    vstd::seq_lib::lemma_multiset_commutative(first, second);
}

} // verus!
