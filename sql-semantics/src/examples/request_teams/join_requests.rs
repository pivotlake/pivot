//! The operator that joins the rows of one worker.
//!
//! The rows of the two tables come in any order. Each row is matched with the rows of the
//! other table that came before it, and then kept for those that come after it.

use super::super::log_counts::count_services::as_slice;
#[cfg(verus_only)]
use super::join_pairs::{
    all_matches_are_the_join, more_requests, more_services, no_match_returns_nothing,
    requests_with_teams, row_of_pair,
};
#[cfg(verus_only)]
use super::keyed_rows::{KeyedRow, requests_in, services_in, view_rows};
use super::keyed_rows::{Request, RowsForWorker, Service};
use super::match_rows::{RowsByKey, swap_pairs};
#[cfg(verus_only)]
use super::match_rows::{are_all_matches, swapped_matches_are_matches};
#[cfg(verus_only)]
use crate::facts::arrivals::{rows_of_two_lists, taking_in_and_sending_goes_on};
#[cfg(verus_only)]
use crate::facts::row_bags::rows_of_items;
#[cfg(verus_only)]
use crate::pipeline::batch::value_or_null;
use crate::pipeline::batch::{Batch, NewColumn};
use crate::pipeline::verified_operator::{
    OperatorDefinition, OperatorError, OperatorIO, Sender, Taken, VerifiedOperator,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    all_rows, items_sent, items_taken, nothing_was_sent, sent_between,
};
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many rows a batch has at most.
const ROWS_PER_BATCH: usize = 8192;

/// Returns the id and the team for each request and service with the same key.
pub ghost struct JoinRequestsDefinition {}

impl<B: Batch> OperatorDefinition<RowsForWorker, B> for JoinRequestsDefinition {
    open spec fn accepts(&self, earlier: Seq<RowsForWorker>, item: RowsForWorker) -> bool {
        true
    }

    open spec fn allows(&self, history: Seq<Taken<RowsForWorker, B>>, is_finished: bool) -> bool {
        all_rows(items_sent(history)).to_multiset() == requests_with_teams(
            rows_of_items(items_taken(history), requests_in()),
            rows_of_items(items_taken(history), services_in()),
        )
    }
}

pub struct JoinRequests<B: Batch> {
    requests: RowsByKey<Request>,
    services: RowsByKey<Service>,
    history: Ghost<Seq<Taken<RowsForWorker, B>>>,
}

/// Creates a batch with the rows of some of the pairs.
fn create_answer<B: Batch>(
    requests: &Vec<Request>,
    services: &Vec<Service>,
    pairs: &Vec<(usize, usize)>,
    from: usize,
    to: usize,
) -> (answer: Result<B, OperatorError>)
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
    let mut ids: Vec<Option<i64>> = Vec::with_capacity(to - from);
    let mut teams: Vec<Option<&[u8]>> = Vec::with_capacity(to - from);
    for p in from..to
        invariant
            from <= to <= pairs.len(),
            forall|p: int|
                0 <= p < pairs.len() ==> (#[trigger] pairs[p]).0 < requests.len() && pairs[p].1
                    < services.len(),
            ids.len() == p - from,
            teams.len() == p - from,
            forall|i: int|
                0 <= i < ids.len() ==> #[trigger] ids[i] == requests[pairs[from + i].0 as int].id,
            forall|i: int|
                0 <= i < teams.len() ==> value_or_null(#[trigger] teams[i])
                    == services[pairs[from + i].1 as int].row()[1],
    {
        let (i, j) = pairs[p];
        ids.push(requests[i].id);
        teams.push(as_slice(&services[j].team));
    }
    let columns = vec![NewColumn::create(ids)?, NewColumn::create(teams)?];
    let ghost created = columns@;
    let answer = B::create(columns);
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
fn send_pairs<B: Batch, S: Sender<B>>(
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
    let ghost mut sent = Seq::<B>::empty();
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
        let answer = create_answer::<B>(requests, services, pairs, from, to)?;
        sender.send(answer)?;
        proof {
            let earlier = sent;
            sent = sent.push(answer);
            let lists = sent.map_values(|batch: B| batch.rows());
            assert(lists.drop_last() =~= earlier.map_values(|batch: B| batch.rows()));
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

impl<B: Batch> JoinRequests<B> {
    pub fn create() -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == (JoinRequestsDefinition {  }),
            operator.history() == Seq::<Taken<RowsForWorker, B>>::empty(),
    {
        let operator = JoinRequests {
            requests: RowsByKey::create(),
            services: RowsByKey::create(),
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
            assert(view_rows(operator.requests.rows@).to_multiset() =~= Multiset::empty());
            assert(view_rows(operator.services.rows@).to_multiset() =~= Multiset::empty());
            no_match_returns_nothing(Multiset::empty(), Multiset::empty());
            assert(all_rows(items_sent(operator.history@)).to_multiset() =~= Multiset::empty());
        }
        operator
    }
}

impl<B: Batch> VerifiedOperator<RowsForWorker, B, JoinRequestsDefinition> for JoinRequests<B> {
    closed spec fn definition(&self) -> JoinRequestsDefinition {
        JoinRequestsDefinition {  }
    }

    closed spec fn invariant(&self) -> bool {
        let taken = items_taken(self.history@);
        &&& self.requests.is_right()
        &&& self.services.is_right()
        &&& view_rows(self.requests.rows@).to_multiset() == rows_of_items(taken, requests_in())
        &&& view_rows(self.services.rows@).to_multiset() == rows_of_items(taken, services_in())
        &&& OperatorDefinition::<RowsForWorker, B>::allows(&self.definition(), self.history@, true)
    }

    closed spec fn history(&self) -> Seq<Taken<RowsForWorker, B>> {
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

    fn consume<S: Sender<B>>(
        &mut self,
        item: RowsForWorker,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<(), OperatorError> {
        let ghost before = *self;
        let ghost taken = item;
        let ghost sent_before = sender.sent();
        let RowsForWorker { requests, services, .. } = item;

        let pairs = self.services.find_matches(&requests);
        send_pairs(&requests, &self.services.rows, &pairs, sender)?;
        let ghost sent_between_both = sender.sent();
        self.requests.add_all(requests);

        let pairs = self.requests.find_matches(&services);
        let swapped = swap_pairs(&pairs);
        proof {
            swapped_matches_are_matches(pairs@, services@, self.requests.rows@);
        }
        send_pairs(&self.requests.rows, &services, &swapped, sender)?;
        self.services.add_all(services);

        proof {
            let sent = sent_between(sent_before, sender.sent());
            let first = sent_between(sent_before, sent_between_both);
            let second = sent_between(sent_between_both, sender.sent());
            assert(sent =~= first + second);
            self.history = Ghost(before.history@.push(Taken { item: taken, sent }));
            taking_in_and_sending_goes_on(before.history@, taken, sent);
            let items = items_taken(before.history@);
            assert(items.push(taken).drop_last() =~= items);
            joined_what_is_new(before.requests.rows@, before.services.rows@, taken);
            assert(view_rows(self.requests.rows@) =~= view_rows(before.requests.rows@)
                + view_rows(taken.requests@));
            assert(view_rows(self.services.rows@) =~= view_rows(before.services.rows@)
                + view_rows(taken.services@));
            add_bags(view_rows(before.requests.rows@), view_rows(taken.requests@));
            add_bags(view_rows(before.services.rows@), view_rows(taken.services@));
            let sent_earlier = items_sent(before.history@);
            rows_of_two_lists(sent_earlier, first + second);
            rows_of_two_lists(first, second);
            add_bags(all_rows(sent_earlier), all_rows(first + second));
            add_bags(all_rows(first), all_rows(second));
            assert(all_rows(items_sent(self.history@)).to_multiset() =~= requests_with_teams(
                rows_of_items(items.push(taken), requests_in()),
                rows_of_items(items.push(taken), services_in()),
            ));
        }
        Ok(())
    }

    fn run<S: Sender<B>>(
        &mut self,
        sender: &mut S,
        io: &mut OperatorIO,
    ) -> Result<bool, OperatorError> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(false)
    }

    fn finish<S: Sender<B>>(&mut self, sender: &mut S) -> Result<bool, OperatorError> {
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

/// The new requests with the earlier services, and then all requests with the new services,
/// are all that is missing.
proof fn joined_what_is_new(requests: Seq<Request>, services: Seq<Service>, new: RowsForWorker)
    ensures
        ({
            let (earlier_requests, earlier_services) = (
                view_rows(requests).to_multiset(),
                view_rows(services).to_multiset(),
            );
            let (new_requests, new_services) = (requests_in()(new), services_in()(new));
            let all_requests = earlier_requests.add(new_requests);
            requests_with_teams(all_requests, earlier_services.add(new_services))
                == requests_with_teams(earlier_requests, earlier_services).add(
                requests_with_teams(new_requests, earlier_services),
            ).add(requests_with_teams(all_requests, new_services))
        }),
{
    let (earlier_requests, earlier_services) = (
        view_rows(requests).to_multiset(),
        view_rows(services).to_multiset(),
    );
    let (new_requests, new_services) = (requests_in()(new), services_in()(new));
    more_services(earlier_requests.add(new_requests), earlier_services, new_services);
    more_requests(earlier_requests, new_requests, earlier_services);
}

} // verus!
