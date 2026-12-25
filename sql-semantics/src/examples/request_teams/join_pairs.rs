//! What joining requests with services returns, as the plan says it and as the operators
//! compute it: for each pair of rows with the same key, the id and the team.

use super::keyed_rows::{KeyedRow, Request, Service, are_rows_for, view_rows};
use super::match_rows::{are_all_matches, are_matches};
use super::split_by_key::has_key;
use crate::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, joins_of_parts_add_up,
    nothing_matches, projections_of_parts_add_up,
};
use crate::facts::projected_rows::{project_both, project_each};
use crate::facts::row_bags::{rows_of_items, same_rows_of_each, values_of_the_same_items};
use crate::sql::expression::{CompareType, Expression, evaluate};
use crate::sql::operator::{evaluate_each, passes_all, project};
use crate::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The service of the request is the id of the service.
pub open spec fn have_same_key() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(2)),
        },
    ]
}

/// The id of the request and the team of the service.
pub open spec fn id_and_team() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(3)]
}

pub open spec fn both_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

pub open spec fn requests_with_teams(requests: Rows, services: Rows) -> Rows {
    project(
        project(join(requests, services, have_same_key()), id_and_team()),
        both_columns(),
    )
}

proof fn projections_of_nothing()
    ensures
        project(project(Multiset::empty(), id_and_team()), both_columns())
            == Multiset::<Row>::empty(),
{
    assert(project(Multiset::empty(), id_and_team()) =~= Multiset::empty());
}

proof fn a_pair_passes(request: Row, service: Row)
    requires
        request.len() == 2,
        service.len() == 2,
        request[0] == Value::Null || request[0] is Integer,
        service[0] == Value::Null || service[0] is Integer,
    ensures
        passes_all(have_same_key(), request + service) == (request[0] != Value::Null && request[0]
            == service[0]),
{
    let pair = request + service;
    assert(pair[0] == request[0]);
    assert(pair[2] == service[0]);
    let condition = have_same_key()[0];
    reveal_with_fuel(evaluate, 2);
    assert(passes_all(have_same_key(), pair) == (evaluate(condition, pair)
        == Value::Boolean(true)));
}

proof fn join_one_pair(request: Request, service: Service)
    ensures
        requests_with_teams(
            Multiset::singleton(request.row()),
            Multiset::singleton(service.row()),
        ) == if request.key() == service.key() {
            Multiset::singleton(seq![request.row()[1], service.row()[1]])
        } else {
            Multiset::empty()
        },
{
    let (left, right) = (request.row(), service.row());
    let pair = left + right;
    a_pair_passes(left, right);
    join_two_rows(left, right, have_same_key());
    projections_of_nothing();
    if request.key() == service.key() {
        project_each(seq![pair], id_and_team());
        let selected = seq![left[1], right[1]];
        assert(evaluate_each(id_and_team(), pair) =~= selected);
        assert(seq![pair].map_values(|row: Row| evaluate_each(id_and_team(), row)) =~= seq![
            selected,
        ]);
        project_each(seq![selected], both_columns());
        assert(evaluate_each(both_columns(), selected) =~= selected);
        assert(seq![selected].map_values(|row: Row| evaluate_each(both_columns(), row)) =~= seq![
            selected,
        ]);
        assert(seq![pair].to_multiset() =~= Multiset::singleton(pair));
        assert(seq![selected].to_multiset() =~= Multiset::singleton(selected));
    }
}

pub proof fn more_requests(first: Rows, second: Rows, services: Rows)
    ensures
        requests_with_teams(first.add(second), services) == requests_with_teams(
            first,
            services,
        ).add(requests_with_teams(second, services)),
{
    let conditions = have_same_key();
    let (one, other) = (join(first, services, conditions), join(second, services, conditions));
    join_both_left(first, second, services, conditions);
    project_both(one, other, id_and_team());
    project_both(project(one, id_and_team()), project(other, id_and_team()), both_columns());
}

pub proof fn more_services(requests: Rows, first: Rows, second: Rows)
    ensures
        requests_with_teams(requests, first.add(second)) == requests_with_teams(
            requests,
            first,
        ).add(requests_with_teams(requests, second)),
{
    let conditions = have_same_key();
    let (one, other) = (join(requests, first, conditions), join(requests, second, conditions));
    join_both_right(requests, first, second, conditions);
    project_both(one, other, id_and_team());
    project_both(project(one, id_and_team()), project(other, id_and_team()), both_columns());
}

pub proof fn no_match_returns_nothing(requests: Rows, services: Rows)
    requires
        !have_a_match(requests, services, have_same_key()),
    ensures
        requests_with_teams(requests, services) == Multiset::<Row>::empty(),
{
    nothing_matches(requests, services, have_same_key());
    projections_of_nothing();
}

/// The row to return for a pair of positions.
pub open spec fn row_of_pair(requests: Seq<Request>, services: Seq<Service>) -> spec_fn(
    (usize, usize),
) -> Row {
    |pair: (usize, usize)|
        seq![requests[pair.0 as int].row()[1], services[pair.1 as int].row()[1]]
}

/// The matches of request `i` among the first `count` services.
spec fn matches_of_request(
    requests: Seq<Request>,
    services: Seq<Service>,
    i: int,
    count: int,
) -> Seq<(usize, usize)>
    decreases count,
{
    if count <= 0 {
        Seq::empty()
    } else {
        let earlier = matches_of_request(requests, services, i, count - 1);
        if requests[i].key() == services[count - 1].key() {
            earlier.push((i as usize, (count - 1) as usize))
        } else {
            earlier
        }
    }
}

/// The matches of the first `count` requests.
spec fn matches_in_order(
    requests: Seq<Request>,
    services: Seq<Service>,
    count: int,
) -> Seq<(usize, usize)>
    decreases count,
{
    if count <= 0 {
        Seq::empty()
    } else {
        matches_in_order(requests, services, count - 1) + matches_of_request(
            requests,
            services,
            count - 1,
            services.len() as int,
        )
    }
}

proof fn matches_of_request_are_right(
    requests: Seq<Request>,
    services: Seq<Service>,
    i: int,
    count: int,
)
    requires
        0 <= i < requests.len() <= usize::MAX,
        0 <= count <= services.len() <= usize::MAX,
    ensures
        ({
            let pairs = matches_of_request(requests, services, i, count);
            &&& are_matches(pairs, requests, services)
            &&& forall|p: int|
                0 <= p < pairs.len() ==> (#[trigger] pairs[p]).0 == i && pairs[p].1 < count
            &&& forall|j: usize|
                j < count && requests[i].key() == services[j as int].key()
                    ==> #[trigger] pairs.contains((i as usize, j))
            &&& pairs.map_values(row_of_pair(requests, services)).to_multiset()
                == requests_with_teams(
                Multiset::singleton(requests[i].row()),
                view_rows(services.take(count)).to_multiset(),
            )
        }),
    decreases count,
{
    let pairs = matches_of_request(requests, services, i, count);
    let row_of = row_of_pair(requests, services);
    let request = Multiset::singleton(requests[i].row());
    if count == 0 {
        assert(view_rows(services.take(0)).to_multiset() =~= Multiset::empty());
        no_match_returns_nothing(request, Multiset::empty());
        assert(pairs.map_values(row_of).to_multiset() =~= Multiset::empty());
    } else {
        let earlier = matches_of_request(requests, services, i, count - 1);
        let j = (count - 1) as usize;
        let service = services[count - 1];
        let some = view_rows(services.take(count - 1)).to_multiset();
        matches_of_request_are_right(requests, services, i, count - 1);
        join_one_pair(requests[i], service);
        more_services(request, some, Multiset::singleton(service.row()));
        assert(view_rows(services.take(count)) =~= view_rows(services.take(count - 1)).push(
            service.row(),
        ));
        assert(view_rows(services.take(count)).to_multiset() =~= some.add(
            Multiset::singleton(service.row()),
        ));
        if requests[i].key() == service.key() {
            assert(pairs[earlier.len() as int] == (i as usize, j));
            assert(pairs.map_values(row_of) =~= earlier.map_values(row_of).push(
                row_of((i as usize, j)),
            ));
        }
        assert(pairs.map_values(row_of).to_multiset() =~= requests_with_teams(
            request,
            view_rows(services.take(count)).to_multiset(),
        ));
        assert forall|k: usize|
            k < count && requests[i].key() == services[k as int].key() implies #[trigger] pairs
            .contains((i as usize, k)) by {
            if k < count - 1 {
                assert(earlier.contains((i as usize, k)));
                assert(pairs[earlier.index_of((i as usize, k))] == (i as usize, k));
            }
        }
    }
}

proof fn matches_in_order_are_right(requests: Seq<Request>, services: Seq<Service>, count: int)
    requires
        0 <= count <= requests.len() <= usize::MAX,
        services.len() <= usize::MAX,
    ensures
        ({
            let pairs = matches_in_order(requests, services, count);
            &&& are_matches(pairs, requests, services)
            &&& forall|p: int| 0 <= p < pairs.len() ==> (#[trigger] pairs[p]).0 < count
            &&& forall|i: usize, j: usize|
                i < count && j < services.len() && requests[i as int].key()
                    == services[j as int].key() ==> #[trigger] pairs.contains((i, j))
            &&& pairs.map_values(row_of_pair(requests, services)).to_multiset()
                == requests_with_teams(
                view_rows(requests.take(count)).to_multiset(),
                view_rows(services).to_multiset(),
            )
        }),
    decreases count,
{
    let pairs = matches_in_order(requests, services, count);
    let row_of = row_of_pair(requests, services);
    let all_services = view_rows(services).to_multiset();
    if count == 0 {
        assert(view_rows(requests.take(0)).to_multiset() =~= Multiset::empty());
        no_match_returns_nothing(Multiset::empty(), all_services);
        assert(pairs.map_values(row_of).to_multiset() =~= Multiset::empty());
    } else {
        let earlier = matches_in_order(requests, services, count - 1);
        let last = matches_of_request(requests, services, count - 1, services.len() as int);
        let request = requests[count - 1];
        let some = view_rows(requests.take(count - 1)).to_multiset();
        matches_in_order_are_right(requests, services, count - 1);
        matches_of_request_are_right(requests, services, count - 1, services.len() as int);
        assert(services.take(services.len() as int) =~= services);
        more_requests(some, Multiset::singleton(request.row()), all_services);
        assert(view_rows(requests.take(count)) =~= view_rows(requests.take(count - 1)).push(
            request.row(),
        ));
        assert(view_rows(requests.take(count)).to_multiset() =~= some.add(
            Multiset::singleton(request.row()),
        ));
        assert(pairs.map_values(row_of) =~= earlier.map_values(row_of) + last.map_values(row_of));
        vstd::seq_lib::lemma_multiset_commutative(
            earlier.map_values(row_of),
            last.map_values(row_of),
        );
        assert forall|i: usize, j: usize|
            i < count && j < services.len() && requests[i as int].key()
                == services[j as int].key() implies #[trigger] pairs.contains((i, j)) by {
            if i < count - 1 {
                assert(earlier.contains((i, j)));
                assert(pairs[earlier.index_of((i, j))] == (i, j));
            } else {
                assert(last.contains(((count - 1) as usize, j)));
                assert(pairs[earlier.len() + last.index_of((i, j))] == (i, j));
            }
        }
    }
}

/// However all matches were found, they are the rows of the join.
pub proof fn all_matches_are_the_join(
    pairs: Seq<(usize, usize)>,
    requests: Seq<Request>,
    services: Seq<Service>,
)
    requires
        requests.len() <= usize::MAX,
        services.len() <= usize::MAX,
        are_all_matches(pairs, requests, services),
    ensures
        pairs.map_values(row_of_pair(requests, services)).to_multiset() == requests_with_teams(
            view_rows(requests).to_multiset(),
            view_rows(services).to_multiset(),
        ),
{
    let in_order = matches_in_order(requests, services, requests.len() as int);
    matches_in_order_are_right(requests, services, requests.len() as int);
    assert(requests.take(requests.len() as int) =~= requests);
    assert forall|pair: (usize, usize)| pairs.contains(pair) == in_order.contains(pair) by {
        if pairs.contains(pair) {
            assert(pairs[pairs.index_of(pair)] == pair);
            assert(in_order.contains((pair.0, pair.1)));
        }
        if in_order.contains(pair) {
            assert(in_order[in_order.index_of(pair)] == pair);
            assert(pairs.contains((pair.0, pair.1)));
        }
    }
    pairs.lemma_multiset_has_no_duplicates();
    in_order.lemma_multiset_has_no_duplicates();
    assert(pairs.to_multiset() =~= in_order.to_multiset()) by {
        assert forall|pair: (usize, usize)| pairs.to_multiset().count(pair)
            == in_order.to_multiset().count(pair) by {
            assert(pairs.contains(pair) == in_order.contains(pair));
            assert(pairs.contains(pair) <==> pairs.to_multiset().count(pair) > 0);
            assert(in_order.contains(pair) <==> in_order.to_multiset().count(pair) > 0);
            if pairs.contains(pair) {
                assert(pairs.to_multiset().contains(pair));
                assert(in_order.to_multiset().contains(pair));
            }
        }
    }
    values_of_the_same_items(pairs, in_order, row_of_pair(requests, services));
}

/// If each worker joins the rows for it, then together they join all rows.
pub proof fn joins_of_workers_add_up<T>(
    parts: Seq<T>,
    requests_of: spec_fn(T) -> Rows,
    services_of: spec_fn(T) -> Rows,
)
    requires
        forall|w: int|
            0 <= w < parts.len() ==> {
                &&& are_rows_for(requests_of(#[trigger] parts[w]), w, parts.len() as int)
                &&& are_rows_for(services_of(parts[w]), w, parts.len() as int)
            },
    ensures
        rows_of_items(parts, |part: T| requests_with_teams(requests_of(part), services_of(part)))
            == requests_with_teams(
            rows_of_items(parts, requests_of),
            rows_of_items(parts, services_of),
        ),
{
    let conditions = have_same_key();
    let joined = |part: T| join(requests_of(part), services_of(part), conditions);
    let selected = |part: T| project(joined(part), id_and_team());
    assert forall|i: int, j: int|
        0 <= i < parts.len() && 0 <= j < parts.len() && i
            != j implies !#[trigger] have_a_match(
        requests_of(parts[i]),
        services_of(parts[j]),
        conditions,
    ) by {
        let (left, right) = (requests_of(parts[i]), services_of(parts[j]));
        assert forall|row: Row, other: Row|
            #![trigger left.count(row), right.count(other)]
            left.count(row) > 0 && right.count(other) > 0 implies !passes_all(
            conditions,
            row + other,
        ) by {
            assert(are_rows_for(left, i, parts.len() as int));
            assert(are_rows_for(right, j, parts.len() as int));
            a_pair_passes(row, other);
        }
    }
    joins_of_parts_add_up(parts, requests_of, services_of, conditions);
    projections_of_parts_add_up(parts, joined, id_and_team());
    projections_of_parts_add_up(parts, selected, both_columns());
    same_rows_of_each(
        parts,
        |part: T| requests_with_teams(requests_of(part), services_of(part)),
        parts,
        |part: T| project(selected(part), both_columns()),
    );
}

/// Rows without a key can be left out.
pub proof fn rows_without_key_do_not_matter(requests: Rows, services: Rows)
    requires
        forall|row: Row| #[trigger] requests.count(row) > 0 ==> Request::is_readable(row),
        forall|row: Row| #[trigger] services.count(row) > 0 ==> Service::is_readable(row),
    ensures
        requests_with_teams(requests.filter(has_key()), services.filter(has_key()))
            == requests_with_teams(requests, services),
{
    let no_key = |row: Row| !has_key()(row);
    let (some_requests, other_requests) = (requests.filter(has_key()), requests.filter(no_key));
    let (some_services, other_services) = (services.filter(has_key()), services.filter(no_key));
    assert(requests =~= some_requests.add(other_requests));
    assert(services =~= some_services.add(other_services));
    assert forall|row: Row, other: Row|
        #![trigger other_requests.count(row), services.count(other)]
        other_requests.count(row) > 0 && services.count(other) > 0 implies !passes_all(
        have_same_key(),
        row + other,
    ) by {
        assert(requests.count(row) > 0);
        a_pair_passes(row, other);
    }
    assert forall|row: Row, other: Row|
        #![trigger some_requests.count(row), other_services.count(other)]
        some_requests.count(row) > 0 && other_services.count(other) > 0 implies !passes_all(
        have_same_key(),
        row + other,
    ) by {
        assert(requests.count(row) > 0);
        assert(services.count(other) > 0);
        a_pair_passes(row, other);
    }
    no_match_returns_nothing(other_requests, services);
    no_match_returns_nothing(some_requests, other_services);
    more_requests(some_requests, other_requests, services);
    more_services(some_requests, some_services, other_services);
    assert(requests_with_teams(some_requests, some_services) =~= requests_with_teams(
        requests,
        services,
    ));
}

} // verus!
