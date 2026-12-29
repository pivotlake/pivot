//! The customers that all workers pick are the customers that the plan returns.

use super::checked_customers::{
    are_checked_by_all, checked_customers_have_own_keys, customers_with_more_columns,
    key_and_code,
};
use super::growing_customers::{
    Sources, are_plan_constants, are_sources, constants_fit, growing_customers,
    growing_customers_by_key, is_growing_key, name_of, second_year, totals_of, year_rows,
};
use super::known_customers::are_checked_customers;
use super::keyed_rows::{
    is_present_at, optional_rows, optional_rows_at, optional_rows_of_workers,
    project_optional_rows,
};
use super::pick_customers::{
    customer_name_columns, is_picked, is_picked_answer, is_picked_row, picked_names,
    picks_customers, plan_years, sources_of,
};
use super::routed_sales::sales_of_a_customer_arrive;
use super::row_facts::{has_key_below, keys_below};
use super::chain_facts::{items_of_two_chains_are_alike, rows_of_two_chains_of_items};
use super::sales_chunks::{SalesChunk, rows_in_chunk, rows_of_kind};
use super::sent_sales::{are_chunks_of_kind, chunks_have_one_kind, is_chunk_of};
use super::send_sales::is_for_a_customer;
use super::worker_keys::is_key_of;
use super::picked_keys::{has_picked_key, picked_customers_by_key};
use super::year_totals::{
    are_customers, are_sales, customer_is_alone, customer_of, has_customer, key_count, sales_of,
};
use sql_semantics::facts::arrivals::rows_of_workers_are_rows_of_items;
use sql_semantics::facts::row_bags::{rows_of_items, same_rows_of_each};
use sql_semantics::pipeline::chain::{operator_can_send, operators_can_send};
use sql_semantics::pipeline::channels::arrives_at_its_worker;
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, all_rows, items_sent, items_taken};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the picking operator of each worker does. `web_codes` are the customers of the sales on
/// the web, with their keys and codes only.
pub open spec fn picking(
    store_customers: Rows,
    web_codes: Rows,
    constants: Row,
    worker_count: nat,
) -> Seq<OperatorDefinition<SalesChunk, RecordBatch>> {
    Seq::new(
        worker_count,
        |w: int| picks_customers(store_customers, web_codes, constants, w, worker_count as int),
    )
}

/// Whether the chunks have the sales of both kinds that have the key of a customer, each in a
/// chunk for the worker of its customer.
pub open spec fn are_all_sales(chunks: Seq<Seq<SalesChunk>>, sources: Sources, constants: Row) -> bool {
    let all = chunks.flatten_alt();
    let years = plan_years(constants);
    &&& forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).is_right(chunks.len() as int)
    &&& rows_of_items(all, rows_of_kind(0, years)) == sources.store_sales.filter(
        is_for_a_customer(),
    )
    &&& rows_of_items(all, rows_of_kind(1, years)) == sources.web_sales.filter(is_for_a_customer())
}

/// What a worker has for one of its customers is what the plan has for it.
proof fn worker_has_the_totals(
    sources: Sources,
    web_codes: Rows,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    worker: int,
    key: int,
)
    requires
        are_all_sales(chunks, sources, constants),
        arrives_at_its_worker(chunks, received, true),
        0 <= worker < received.len(),
        is_key_of(key, worker, chunks.len() as int),
        key < key_count(),
        has_customer(web_codes, key) == has_customer(sources.web_customers, key),
    ensures
        totals_of(
            sources_of(sources.store_customers, web_codes, received[worker], constants),
            constants,
            key,
        ) == totals_of(sources, constants, key),
{
    let all = chunks.flatten_alt();
    let years = plan_years(constants);
    let own = sources_of(sources.store_customers, web_codes, received[worker], constants);
    let wanted = is_for_a_customer();
    assert forall|year: Value|
        sales_of(own.store_sales, key, year) == sales_of(sources.store_sales, key, year)
            && sales_of(own.web_sales, key, year) == sales_of(sources.web_sales, key, year) by {
        sales_of_a_customer_arrive(chunks, received, worker, 0, years, key, year);
        sales_of_a_customer_arrive(chunks, received, worker, 1, years, key, year);
        assert(sales_of(sources.store_sales.filter(wanted), key, year) =~= sales_of(
            sources.store_sales,
            key,
            year,
        ));
        assert(sales_of(sources.web_sales.filter(wanted), key, year) =~= sales_of(
            sources.web_sales,
            key,
            year,
        ));
    }
    let (first, second) = (constants[0], second_year(constants));
    assert(sales_of(own.store_sales, key, first) == sales_of(sources.store_sales, key, first));
    assert(sales_of(own.store_sales, key, second) == sales_of(sources.store_sales, key, second));
    assert(sales_of(own.web_sales, key, first) == sales_of(sources.web_sales, key, first));
    assert(sales_of(own.web_sales, key, second) == sales_of(sources.web_sales, key, second));
}

/// Whether `worker` has the customer with a key, and the customer `grows`.
pub open spec fn is_key_picked(grows: spec_fn(int) -> bool, worker: int, worker_count: int) -> spec_fn(
    int,
) -> bool {
    |key: int| is_key_of(key, worker, worker_count) && grows(key)
}

/// A worker picks the customers of its keys that the plan returns.
proof fn worker_picks_by_key(
    sources: Sources,
    web_codes: Rows,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    worker: int,
)
    requires
        are_sources(sources, constants),
        are_all_sales(chunks, sources, constants),
        arrives_at_its_worker(chunks, received, true),
        0 <= worker < received.len(),
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] has_customer(web_codes, key) == has_customer(
                sources.web_customers,
                key,
            ),
    ensures
        sources.store_customers.filter(
            is_picked(
                sources_of(sources.store_customers, web_codes, received[worker], constants),
                constants,
                worker,
                chunks.len() as int,
            ),
        ) == sources.store_customers.filter(
            has_picked_key(
                is_key_picked(is_growing_key(sources, constants), worker, chunks.len() as int),
            ),
        ),
{
    let customers = sources.store_customers;
    let worker_count = chunks.len() as int;
    let own = sources_of(customers, web_codes, received[worker], constants);
    let picks = is_picked(own, constants, worker, worker_count);
    let by_key = has_picked_key(
        is_key_picked(is_growing_key(sources, constants), worker, worker_count),
    );
    assert forall|row: Row| #[trigger] customers.count(row) > 0 implies picks(row) == by_key(
        row,
    ) by {
        assert(super::year_totals::has_code_of_key(row));
        if let Value::Integer(key) = row[0] {
            if is_key_of(key, worker, worker_count) {
                worker_has_the_totals(sources, web_codes, constants, chunks, received, worker, key);
            }
        }
        assert(picks(row) == is_picked_row(row, own, constants, worker, worker_count));
    }
    assert(customers.filter(picks) =~= customers.filter(by_key));
}

/// The name of a customer is what is read of its row.
proof fn name_is_read(customers: Rows, key: int)
    requires
        are_customers(customers),
        0 <= key < key_count(),
        has_customer(customers, key),
    ensures
        name_of(customers)(key) == evaluate_each(
            customer_name_columns(),
            customer_of(customers, key),
        ),
{
    customer_is_alone(customers, key);
    let customer = customer_of(customers, key);
    assert(customer.len() == 8);
    assert(name_of(customers)(key) =~= evaluate_each(customer_name_columns(), customer));
}

/// The names of the customers of a worker's keys that grow.
proof fn names_of_picked_keys(
    customers: Rows,
    grows: spec_fn(int) -> bool,
    picked_has: spec_fn(int) -> bool,
    worker: int,
    worker_count: int,
)
    requires
        are_customers(customers),
        worker_count > 0,
        picked_has == is_present_at(grows, worker_count, worker),
        forall|key: int| 0 <= key < key_count() && #[trigger] grows(key) ==> has_customer(customers, key),
    ensures
        project(
            customers.filter(has_picked_key(is_key_picked(grows, worker, worker_count))),
            customer_name_columns(),
        ) == optional_rows(key_count(), picked_has, name_of(customers)),
{
    let row_of = |key: int| customer_of(customers, key);
    assert forall|key: int| 0 <= key < key_count() implies #[trigger] picked_has(key) == (
    has_customer(customers, key) && is_key_picked(grows, worker, worker_count)(key)) by {
        if grows(key) {
            assert(has_customer(customers, key));
        }
    }
    picked_customers_by_key(
        customers,
        is_key_picked(grows, worker, worker_count),
        picked_has,
        row_of,
    );
    assert forall|key: int| 0 <= key < key_count() && #[trigger] picked_has(key) implies name_of(
        customers,
    )(key) == evaluate_each(customer_name_columns(), row_of(key)) by {
        assert(grows(key));
        name_is_read(customers, key);
    }
    project_optional_rows(
        key_count(),
        picked_has,
        row_of,
        customer_name_columns(),
        name_of(customers),
    );
}

/// A customer that the plan returns is one of the customers.
proof fn growing_key_has_a_customer(sources: Sources, constants: Row, key: int)
    requires
        is_growing_key(sources, constants)(key),
    ensures
        has_customer(sources.store_customers, key),
{
}

/// What a worker picks are the customers of its keys that the plan returns.
proof fn worker_picks_its_customers(
    sources: Sources,
    web_codes: Rows,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    worker: int,
)
    requires
        are_sources(sources, constants),
        are_all_sales(chunks, sources, constants),
        arrives_at_its_worker(chunks, received, true),
        0 <= worker < received.len(),
        chunks.len() > 0,
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] has_customer(web_codes, key) == has_customer(
                sources.web_customers,
                key,
            ),
    ensures
        picked_names(
            sources.store_customers,
            is_picked(
                sources_of(sources.store_customers, web_codes, received[worker], constants),
                constants,
                worker,
                chunks.len() as int,
            ),
        ) == optional_rows(
            key_count(),
            is_present_at(is_growing_key(sources, constants), chunks.len() as int, worker),
            name_of(sources.store_customers),
        ),
{
    let grows = is_growing_key(sources, constants);
    let worker_count = chunks.len() as int;
    worker_picks_by_key(sources, web_codes, constants, chunks, received, worker);
    assert forall|key: int| 0 <= key < key_count() && #[trigger] grows(key) implies has_customer(
        sources.store_customers,
        key,
    ) by {
        growing_key_has_a_customer(sources, constants, key);
    }
    names_of_picked_keys(
        sources.store_customers,
        grows,
        is_present_at(grows, worker_count, worker),
        worker,
        worker_count,
    );
}

/// What each worker knows at the end.
proof fn worker_has_checked(
    store_customers: Rows,
    web_codes: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
    worker: int,
)
    requires
        operators_can_send(
            picking(store_customers, web_codes, constants, received.len()),
            received,
            taken,
            true,
        ),
        0 <= worker < received.len(),
    ensures
        is_picked_answer(
            all_rows(taken[worker]).to_multiset(),
            store_customers,
            web_codes,
            received[worker],
            constants,
            worker,
            received.len() as int,
        ),
{
    let definition = picking(store_customers, web_codes, constants, received.len())[worker];
    assert(operator_can_send(definition, received[worker], taken[worker], true));
}

/// Whether each worker sent the customers it picked, going by the sales it received.
pub open spec fn have_sent_their_picks(
    store_customers: Rows,
    web_codes: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
) -> bool {
    forall|worker: int|
        0 <= worker < received.len() ==> all_rows(#[trigger] taken[worker]).to_multiset()
            == picked_names(
            store_customers,
            is_picked(
                sources_of(store_customers, web_codes, received[worker], constants),
                constants,
                worker,
                received.len() as int,
            ),
        )
}

/// What all workers know at the end.
proof fn all_workers_have_checked(
    store_customers: Rows,
    web_codes: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
)
    requires
        received.len() > 0,
        operators_can_send(
            picking(store_customers, web_codes, constants, received.len()),
            received,
            taken,
            true,
        ),
    ensures
        taken.len() == received.len(),
        constants_fit(constants),
        are_checked_by_all(store_customers, received.len() as int),
        are_checked_by_all(web_codes, received.len() as int),
        have_sent_their_picks(store_customers, web_codes, constants, received, taken),
{
    let worker_count = received.len() as int;
    assert forall|worker: int| 0 <= worker < worker_count implies is_picked_answer(
        all_rows(#[trigger] taken[worker]).to_multiset(),
        store_customers,
        web_codes,
        received[worker],
        constants,
        worker,
        worker_count,
    ) by {
        worker_has_checked(store_customers, web_codes, constants, received, taken, worker);
    }
    let _ = taken[0];
    assert forall|worker: int| 0 <= worker < worker_count implies #[trigger] are_checked_customers(
        store_customers,
        worker,
        worker_count,
    ) by {
        let _ = taken[worker];
    }
    assert forall|worker: int| 0 <= worker < worker_count implies #[trigger] are_checked_customers(
        web_codes,
        worker,
        worker_count,
    ) by {
        let _ = taken[worker];
    }
}

/// Rows that are the names of customers have a code, two names and a flag.
proof fn names_have_four_values(rows: Rows, grows: spec_fn(int) -> bool, customers: Rows)
    requires
        rows == optional_rows(key_count(), grows, name_of(customers)),
    ensures
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == 4,
{
    let names = name_of(customers);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies row.len() == 4 by {
        let key = super::keyed_rows::find_key_of_optional_row(key_count(), grows, names, row);
        assert(names(key).len() == 4);
    }
}

/// What the workers picked, all together, are the customers that the plan returns.
proof fn picks_of_all_workers_are_the_growing_customers(
    sources: Sources,
    web_codes: Rows,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
)
    requires
        are_sources(sources, constants),
        are_all_sales(chunks, sources, constants),
        arrives_at_its_worker(chunks, received, true),
        chunks.len() > 0,
        taken.len() == received.len(),
        forall|key: int|
            0 <= key < key_count() ==> #[trigger] has_customer(web_codes, key) == has_customer(
                sources.web_customers,
                key,
            ),
        have_sent_their_picks(sources.store_customers, web_codes, constants, received, taken),
    ensures
        rows_of_workers(taken) == growing_customers(year_rows(sources, constants), constants),
        forall|row: Row| #[trigger] rows_of_workers(taken).count(row) > 0 ==> row.len() == 4,
{
    let worker_count = chunks.len();
    let grows = is_growing_key(sources, constants);
    let names = name_of(sources.store_customers);
    growing_customers_by_key(sources, constants);
    let of_worker = optional_rows_at(key_count(), grows, names, worker_count as int);
    let sent_by = |batches: Seq<RecordBatch>| all_rows(batches).to_multiset();
    assert forall|worker: int| 0 <= worker < worker_count implies sent_by(#[trigger] taken[worker])
        == of_worker(keys_below(worker_count)[worker]) by {
        worker_picks_its_customers(sources, web_codes, constants, chunks, received, worker);
    }
    rows_of_workers_are_rows_of_items(taken);
    same_rows_of_each(taken, sent_by, keys_below(worker_count), of_worker);
    optional_rows_of_workers(key_count(), grows, names, worker_count);
    names_have_four_values(rows_of_workers(taken), grows, sources.store_customers);
}

/// The rows that all workers send are the rows that the plan sorts.
pub proof fn workers_pick_the_growing_customers(
    sources: Sources,
    web_codes: Rows,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
)
    requires
        are_plan_constants(constants),
        chunks.len() > 0,
        constants_fit(constants) ==> are_all_sales(chunks, sources, constants),
        constants_fit(constants) ==> are_sales(
            sources.store_sales,
            constants[0],
            second_year(constants),
        ),
        constants_fit(constants) ==> are_sales(
            sources.web_sales,
            constants[0],
            second_year(constants),
        ),
        forall|row: Row| #[trigger] sources.store_customers.count(row) > 0 ==> row.len() == 8,
        forall|row: Row| #[trigger] sources.web_customers.count(row) > 0 ==> row.len() == 8,
        web_codes == project(sources.web_customers, key_and_code()),
        arrives_at_its_worker(chunks, received, true),
        operators_can_send(
            picking(sources.store_customers, web_codes, constants, received.len()),
            received,
            taken,
            true,
        ),
    ensures
        constants_fit(constants),
        rows_of_workers(taken) == growing_customers(year_rows(sources, constants), constants),
        forall|row: Row| #[trigger] rows_of_workers(taken).count(row) > 0 ==> row.len() == 4,
{
    let worker_count = chunks.len() as int;
    all_workers_have_checked(sources.store_customers, web_codes, constants, received, taken);
    checked_customers_have_own_keys(sources.store_customers, worker_count);
    checked_customers_have_own_keys(web_codes, worker_count);
    customers_with_more_columns(sources.web_customers, web_codes);
    assert(are_sources(sources, constants));
    picks_of_all_workers_are_the_growing_customers(
        sources,
        web_codes,
        constants,
        chunks,
        received,
        taken,
    );
}

/// The chunks that the workers of both kinds of sale sent, sent on as one list of chunks, have
/// the sales of both kinds.
pub proof fn chunks_of_both_kinds_are_all_sales(
    sources: Sources,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    chunks_by_kind: Seq<Seq<Seq<SalesChunk>>>,
)
    requires
        chunks_by_kind.len() == 2,
        chunks.flatten_alt().to_multiset() == chunks_by_kind.flatten_alt().flatten_alt().to_multiset(),
        are_chunks_of_kind(chunks_by_kind[0], 0, chunks.len() as int),
        are_chunks_of_kind(chunks_by_kind[1], 1, chunks.len() as int),
        rows_of_items(chunks_by_kind[0].flatten_alt(), rows_in_chunk(plan_years(constants)))
            == sources.store_sales.filter(is_for_a_customer()),
        rows_of_items(chunks_by_kind[1].flatten_alt(), rows_in_chunk(plan_years(constants)))
            == sources.web_sales.filter(is_for_a_customer()),
    ensures
        are_all_sales(chunks, sources, constants),
{
    let years = plan_years(constants);
    let worker_count = chunks.len() as int;
    let is_right = |chunk: SalesChunk| chunk.is_right(worker_count);
    assert forall|c: int, w: int, i: int|
        0 <= c < 2 && 0 <= w < chunks_by_kind[c].len() && 0 <= i
            < chunks_by_kind[c][w].len() implies is_right(#[trigger] chunks_by_kind[c][w][i]) by {
        if c == 0 {
            assert(is_chunk_of(chunks_by_kind[0][w][i], 0, worker_count));
        } else {
            assert(is_chunk_of(chunks_by_kind[1][w][i], 1, worker_count));
        }
    }
    items_of_two_chains_are_alike(chunks, chunks_by_kind, is_right);
    rows_of_two_chains_of_items(chunks, chunks_by_kind, rows_of_kind(0, years), true);
    rows_of_two_chains_of_items(chunks, chunks_by_kind, rows_of_kind(1, years), true);
    chunks_have_one_kind(chunks_by_kind[0], 0, 1, years, worker_count);
    chunks_have_one_kind(chunks_by_kind[1], 1, 0, years, worker_count);
    let all = chunks.flatten_alt();
    assert(rows_of_items(all, rows_of_kind(0, years)) =~= sources.store_sales.filter(
        is_for_a_customer(),
    ));
    assert(rows_of_items(all, rows_of_kind(1, years)) =~= sources.web_sales.filter(
        is_for_a_customer(),
    ));
}

} // verus!
