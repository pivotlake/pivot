//! The customers that all workers pick are the customers that the plan returns, for the totals
//! that the workers added up.

use super::chain_facts::find_item_in_lists;
use super::checked_customers::{are_checked_by_all, checked_customers_have_own_keys};
use super::growing_customers::{
    growing_customers, growing_customers_by_key, is_growing_key, name_of,
};
use super::keyed_rows::{
    is_present_at, optional_rows, optional_rows_at, optional_rows_of_workers,
    project_optional_rows, rows_of_families,
};
use super::known_customers::are_checked_customers;
use super::pick_customers::{
    are_totals_of_worker, customer_name_columns, is_picked, is_picked_answer, is_picked_row,
    is_picked_with, picked_names, picks_customers, plan_years, values_in_chunks,
};
use super::picked_keys::{has_picked_key, picked_customers_by_key};
use super::routed_sales::sales_of_a_customer_arrive;
use super::row_facts::keys_below;
use super::sales_chunks::{SalesChunk, rows_in_chunk, rows_of_kind};
use super::send_sales::is_for_a_customer;
use super::sent_sales::{are_chunks_of_kind, chunks_have_one_kind, is_chunk_of};
use super::several_chains::{items_of_chains_are_alike, rows_of_three_chains_of_items};
use super::six_families::{
    CustomerTotals, Inputs, are_inputs, are_plan_constants, are_right_totals, constants_fit,
    divisor_of, families_of, kind_of, second_year, values_of, year_of, year_total,
};
use super::worker_keys::is_key_of;
use super::year_totals::{
    are_customers, are_other_sales, are_sales, customer_is_alone, customer_of, has_code_of_key,
    has_customer, is_right_total, key_count, sales_of, value_rows,
};
use sql_semantics::facts::arrivals::rows_of_workers_are_rows_of_items;
use sql_semantics::facts::row_bags::{rows_of_items, same_rows_of_each};
use sql_semantics::pipeline::chain::{operator_can_send, operators_can_send};
use sql_semantics::pipeline::channels::arrives_at_its_worker;
use sql_semantics::pipeline::operator::{OperatorDefinition, all_rows};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the picking operator of each worker does.
pub open spec fn picking(customers: Rows, constants: Row, worker_count: nat) -> Seq<
    OperatorDefinition<SalesChunk, RecordBatch>,
> {
    Seq::new(
        worker_count,
        |w: int| picks_customers(customers, constants, w, worker_count as int),
    )
}

/// Whether the chunks have what the plan adds up of the sales of a kind that have the key of a
/// customer.
pub open spec fn has_all_sales_of_kind(
    chunks: Seq<Seq<SalesChunk>>,
    sales: Seq<Rows>,
    constants: Row,
    kind: int,
) -> bool {
    rows_of_items(chunks.flatten_alt(), rows_of_kind(kind, plan_years(constants))) == value_rows(
        sales[kind],
        divisor_of(constants, kind),
    ).filter(is_for_a_customer())
}

/// Whether the chunks have the sales of the three kinds that have the key of a customer, each in
/// a chunk for the worker of its customer.
pub open spec fn are_all_sales(chunks: Seq<Seq<SalesChunk>>, sales: Seq<Rows>, constants: Row) -> bool {
    let all = chunks.flatten_alt();
    &&& forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).is_right(chunks.len() as int)
    &&& has_all_sales_of_kind(chunks, sales, constants, 0)
    &&& has_all_sales_of_kind(chunks, sales, constants, 1)
    &&& has_all_sales_of_kind(chunks, sales, constants, 2)
}

/// The totals that a worker has added up, going by what it sent.
pub open spec fn totals_of_worker(
    customers: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
    worker: int,
) -> spec_fn(int) -> CustomerTotals {
    choose|totals_of: spec_fn(int) -> CustomerTotals|
        is_picked_with(
            totals_of,
            all_rows(taken[worker]).to_multiset(),
            customers,
            received[worker],
            constants,
            worker,
            received.len() as int,
        )
}

/// The totals of each customer that its worker has added up.
pub open spec fn totals_of_workers(
    customers: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
) -> spec_fn(int) -> CustomerTotals {
    |key: int|
        totals_of_worker(customers, constants, received, taken, key % received.len() as int)(key)
}

/// Whether a worker sent the customers that it picked with its totals, which are right ones for
/// the sales it received.
pub open spec fn has_sent_its_picks(
    customers: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
    worker: int,
) -> bool {
    is_picked_with(
        totals_of_worker(customers, constants, received, taken, worker),
        all_rows(taken[worker]).to_multiset(),
        customers,
        received[worker],
        constants,
        worker,
        received.len() as int,
    )
}

pub open spec fn have_sent_their_picks(
    customers: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
) -> bool {
    forall|worker: int|
        0 <= worker < received.len() ==> #[trigger] has_sent_its_picks(
            customers,
            constants,
            received,
            taken,
            worker,
        )
}

/// What all workers know at the end.
proof fn all_workers_have_checked(
    customers: Rows,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
)
    requires
        received.len() > 0,
        operators_can_send(
            picking(customers, constants, received.len()),
            received,
            taken,
            true,
        ),
    ensures
        taken.len() == received.len(),
        constants_fit(constants),
        are_checked_by_all(customers, received.len() as int),
        have_sent_their_picks(customers, constants, received, taken),
{
    let worker_count = received.len() as int;
    assert forall|worker: int| 0 <= worker < worker_count implies is_picked_answer(
        all_rows(#[trigger] taken[worker]).to_multiset(),
        customers,
        received[worker],
        constants,
        worker,
        worker_count,
    ) by {
        let definition = picking(customers, constants, received.len())[worker];
        assert(operator_can_send(definition, received[worker], taken[worker], true));
    }
    let _ = taken[0];
    assert forall|worker: int| 0 <= worker < worker_count implies #[trigger] are_checked_customers(
        customers,
        worker,
        worker_count,
    ) by {
        let _ = taken[worker];
    }
    assert forall|worker: int| 0 <= worker < worker_count implies #[trigger] has_sent_its_picks(
        customers,
        constants,
        received,
        taken,
        worker,
    ) by {
        let _ = taken[worker];
    }
}

/// A total that a worker has for one of its customers is a right one for the sales of all
/// workers.
proof fn worker_has_a_right_total(
    totals_of: spec_fn(int) -> CustomerTotals,
    sales: Seq<Rows>,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    worker: int,
    key: int,
    family: int,
)
    requires
        are_all_sales(chunks, sales, constants),
        arrives_at_its_worker(chunks, received, true),
        0 <= worker < received.len(),
        is_key_of(key, worker, chunks.len() as int),
        key < key_count(),
        0 <= family < 6,
        are_totals_of_worker(totals_of, received[worker], constants, worker, chunks.len() as int),
    ensures
        is_right_total(
            year_total(totals_of(key), family),
            sales_of(
                value_rows(sales[kind_of(family)], divisor_of(constants, kind_of(family))),
                key,
                year_of(constants, family),
            ),
        ),
{
    let kind = kind_of(family);
    let years = plan_years(constants);
    let year = year_of(constants, family);
    let all = value_rows(sales[kind], divisor_of(constants, kind));
    let wanted = is_for_a_customer();
    assert(has_all_sales_of_kind(chunks, sales, constants, kind));
    sales_of_a_customer_arrive(chunks, received, worker, kind, years, key, year);
    assert(sales_of(all.filter(wanted), key, year) =~= sales_of(all, key, year));
    assert(is_right_total(
        year_total(totals_of(key), family),
        values_in_chunks(received[worker], constants, family, key),
    ));
}

/// The plan's inputs, with the totals that the workers have added up.
pub open spec fn inputs_of_workers(
    customers: Rows,
    sales: Seq<Rows>,
    other_sales: Seq<Rows>,
    constants: Row,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
) -> Inputs {
    Inputs {
        customers,
        sales,
        other_sales,
        constants,
        totals_of: totals_of_workers(customers, constants, received, taken),
    }
}

/// The totals that the workers have added up are right ones for all sales.
proof fn workers_have_right_totals(
    customers: Rows,
    sales: Seq<Rows>,
    other_sales: Seq<Rows>,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
)
    requires
        chunks.len() > 0,
        are_all_sales(chunks, sales, constants),
        arrives_at_its_worker(chunks, received, true),
        have_sent_their_picks(customers, constants, received, taken),
    ensures
        are_right_totals(
            inputs_of_workers(customers, sales, other_sales, constants, received, taken),
        ),
{
    let inputs = inputs_of_workers(customers, sales, other_sales, constants, received, taken);
    let worker_count = chunks.len() as int;
    assert forall|key: int, family: int|
        0 <= key < key_count() && 0 <= family < 6 implies is_right_total(
        #[trigger] year_total((inputs.totals_of)(key), family),
        values_of(inputs, family, key),
    ) by {
        let worker = key % worker_count;
        vstd::arithmetic::div_mod::lemma_mod_bound(key, worker_count);
        let totals_of = totals_of_worker(customers, constants, received, taken, worker);
        assert(has_sent_its_picks(customers, constants, received, taken, worker));
        assert((inputs.totals_of)(key) == totals_of(key));
        worker_has_a_right_total(
            totals_of,
            sales,
            constants,
            chunks,
            received,
            worker,
            key,
            family,
        );
    }
}

/// Whether `worker` has the customer with a key, and the customer `grows`.
pub open spec fn is_key_picked(grows: spec_fn(int) -> bool, worker: int, worker_count: int) -> spec_fn(
    int,
) -> bool {
    |key: int| is_key_of(key, worker, worker_count) && grows(key)
}

/// A worker picks the customers of its keys that the plan returns.
proof fn worker_picks_by_key(
    inputs: Inputs,
    totals_of: spec_fn(int) -> CustomerTotals,
    worker: int,
    worker_count: int,
)
    requires
        are_customers(inputs.customers),
        forall|key: int|
            is_key_of(key, worker, worker_count) ==> #[trigger] (inputs.totals_of)(key)
                == totals_of(key),
    ensures
        inputs.customers.filter(is_picked(totals_of, inputs.constants, worker, worker_count))
            == inputs.customers.filter(
            has_picked_key(is_key_picked(is_growing_key(inputs), worker, worker_count)),
        ),
{
    let customers = inputs.customers;
    let picks = is_picked(totals_of, inputs.constants, worker, worker_count);
    let by_key = has_picked_key(is_key_picked(is_growing_key(inputs), worker, worker_count));
    assert forall|row: Row| #[trigger] customers.count(row) > 0 implies picks(row) == by_key(
        row,
    ) by {
        assert(has_code_of_key(row));
        if let Value::Integer(key) = row[0] {
            if is_key_of(key, worker, worker_count) {
                let with_key = super::row_facts::rows_with_key(customers, 0)(key);
                assert(with_key.count(row) > 0);
                assert(with_key.len() > 0);
                assert(has_customer(customers, key));
                assert((inputs.totals_of)(key) == totals_of(key));
            }
        }
        assert(picks(row) == is_picked_row(row, totals_of, inputs.constants, worker, worker_count));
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
        forall|key: int|
            0 <= key < key_count() && #[trigger] grows(key) ==> has_customer(customers, key),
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

/// What a worker picks are the customers of its keys that the plan returns.
proof fn worker_picks_its_customers(
    inputs: Inputs,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
    worker: int,
)
    requires
        are_customers(inputs.customers),
        0 <= worker < received.len(),
        inputs.totals_of == totals_of_workers(inputs.customers, inputs.constants, received, taken),
        has_sent_its_picks(inputs.customers, inputs.constants, received, taken, worker),
    ensures
        all_rows(taken[worker]).to_multiset() == optional_rows(
            key_count(),
            is_present_at(is_growing_key(inputs), received.len() as int, worker),
            name_of(inputs.customers),
        ),
{
    let grows = is_growing_key(inputs);
    let worker_count = received.len() as int;
    let totals_of = totals_of_worker(inputs.customers, inputs.constants, received, taken, worker);
    worker_picks_by_key(inputs, totals_of, worker, worker_count);
    names_of_picked_keys(
        inputs.customers,
        grows,
        is_present_at(grows, worker_count, worker),
        worker,
        worker_count,
    );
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

/// What the workers picked, all together, are the customers that the plan returns for the
/// totals of the workers.
proof fn picks_of_all_workers_are_the_growing_customers(
    inputs: Inputs,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
)
    requires
        are_inputs(inputs),
        received.len() > 0,
        taken.len() == received.len(),
        inputs.totals_of == totals_of_workers(inputs.customers, inputs.constants, received, taken),
        have_sent_their_picks(inputs.customers, inputs.constants, received, taken),
    ensures
        rows_of_workers(taken) == growing_customers(
            rows_of_families(key_count(), families_of(inputs)),
            inputs.constants,
        ),
        forall|row: Row| #[trigger] rows_of_workers(taken).count(row) > 0 ==> row.len() == 4,
{
    let worker_count = received.len();
    let grows = is_growing_key(inputs);
    let names = name_of(inputs.customers);
    growing_customers_by_key(inputs);
    let of_worker = optional_rows_at(key_count(), grows, names, worker_count as int);
    let sent_by = |batches: Seq<RecordBatch>| all_rows(batches).to_multiset();
    assert forall|worker: int| 0 <= worker < worker_count implies sent_by(#[trigger] taken[worker])
        == of_worker(keys_below(worker_count)[worker]) by {
        assert(has_sent_its_picks(inputs.customers, inputs.constants, received, taken, worker));
        worker_picks_its_customers(inputs, received, taken, worker);
    }
    rows_of_workers_are_rows_of_items(taken);
    same_rows_of_each(taken, sent_by, keys_below(worker_count), of_worker);
    optional_rows_of_workers(key_count(), grows, names, worker_count);
    names_have_four_values(rows_of_workers(taken), grows, inputs.customers);
}

/// The rows that all workers send are the rows that the plan sorts, for the totals that the
/// workers have added up, which are right ones.
pub proof fn workers_pick_the_growing_customers(
    customers: Rows,
    sales: Seq<Rows>,
    other_sales: Seq<Rows>,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    taken: Seq<Seq<RecordBatch>>,
) -> (inputs: Inputs)
    requires
        are_plan_constants(constants),
        chunks.len() > 0,
        sales.len() == 3,
        other_sales.len() == 3,
        constants_fit(constants) ==> are_all_sales(chunks, sales, constants),
        forall|kind: int|
            0 <= kind < 3 && constants_fit(constants) ==> are_sales(
                #[trigger] sales[kind],
                constants[0],
                second_year(constants),
            ),
        forall|kind: int|
            0 <= kind < 3 && constants_fit(constants) ==> are_other_sales(
                #[trigger] other_sales[kind],
                constants[0],
                second_year(constants),
            ),
        forall|row: Row| #[trigger] customers.count(row) > 0 ==> row.len() == 8,
        arrives_at_its_worker(chunks, received, true),
        operators_can_send(
            picking(customers, constants, received.len()),
            received,
            taken,
            true,
        ),
    ensures
        inputs == inputs_of_workers(customers, sales, other_sales, constants, received, taken),
        are_inputs(inputs),
        rows_of_workers(taken) == growing_customers(
            rows_of_families(key_count(), families_of(inputs)),
            constants,
        ),
        forall|row: Row| #[trigger] rows_of_workers(taken).count(row) > 0 ==> row.len() == 4,
{
    let inputs = inputs_of_workers(customers, sales, other_sales, constants, received, taken);
    let worker_count = chunks.len() as int;
    all_workers_have_checked(customers, constants, received, taken);
    checked_customers_have_own_keys(customers, worker_count);
    workers_have_right_totals(customers, sales, other_sales, constants, chunks, received, taken);
    assert(are_sales(sales[0], constants[0], second_year(constants)));
    assert(are_sales(sales[1], constants[0], second_year(constants)));
    assert(are_sales(sales[2], constants[0], second_year(constants)));
    assert(are_other_sales(other_sales[0], constants[0], second_year(constants)));
    assert(are_other_sales(other_sales[1], constants[0], second_year(constants)));
    assert(are_other_sales(other_sales[2], constants[0], second_year(constants)));
    assert(are_inputs(inputs));
    picks_of_all_workers_are_the_growing_customers(inputs, received, taken);
    inputs
}

/// The chunks that the workers of the three kinds of sale sent, sent on as one list of chunks,
/// have the sales of all kinds.
pub proof fn chunks_of_three_kinds_are_all_sales(
    sales: Seq<Rows>,
    constants: Row,
    chunks: Seq<Seq<SalesChunk>>,
    chunks_by_kind: Seq<Seq<Seq<SalesChunk>>>,
)
    requires
        chunks_by_kind.len() == 3,
        chunks.flatten_alt().to_multiset() == chunks_by_kind.flatten_alt().flatten_alt().to_multiset(),
        forall|kind: int|
            0 <= kind < 3 ==> are_chunks_of_kind(
                #[trigger] chunks_by_kind[kind],
                kind,
                chunks.len() as int,
            ),
        forall|kind: int|
            0 <= kind < 3 ==> rows_of_items(
                (#[trigger] chunks_by_kind[kind]).flatten_alt(),
                rows_in_chunk(plan_years(constants)),
            ) == value_rows(sales[kind], divisor_of(constants, kind)).filter(is_for_a_customer()),
    ensures
        are_all_sales(chunks, sales, constants),
{
    let years = plan_years(constants);
    let worker_count = chunks.len() as int;
    let is_right = |chunk: SalesChunk| chunk.is_right(worker_count);
    assert forall|c: int, w: int, i: int|
        0 <= c < 3 && 0 <= w < chunks_by_kind[c].len() && 0 <= i
            < chunks_by_kind[c][w].len() implies is_right(#[trigger] chunks_by_kind[c][w][i]) by {
        assert(are_chunks_of_kind(chunks_by_kind[c], c, worker_count));
        assert(is_chunk_of(chunks_by_kind[c][w][i], c, worker_count));
    }
    items_of_chains_are_alike(chunks, chunks_by_kind, is_right);
    let all = chunks.flatten_alt();
    let nothing = Multiset::<Row>::empty();
    assert(are_chunks_of_kind(chunks_by_kind[0], 0, worker_count));
    assert(are_chunks_of_kind(chunks_by_kind[1], 1, worker_count));
    assert(are_chunks_of_kind(chunks_by_kind[2], 2, worker_count));
    assert forall|kind: int| 0 <= kind < 3 implies has_all_sales_of_kind(
        chunks,
        sales,
        constants,
        kind,
    ) by {
        let rows_of = rows_of_kind(kind, years);
        rows_of_three_chains_of_items(chunks, chunks_by_kind, rows_of, true);
        let of_kind = value_rows(sales[kind], divisor_of(constants, kind)).filter(
            is_for_a_customer(),
        );
        assert(rows_of_items(chunks_by_kind[kind].flatten_alt(), rows_in_chunk(years)) == of_kind);
        if kind == 0 {
            chunks_have_one_kind(chunks_by_kind[0], 0, 1, years, worker_count);
            chunks_have_one_kind(chunks_by_kind[1], 1, 0, years, worker_count);
            chunks_have_one_kind(chunks_by_kind[2], 2, 0, years, worker_count);
            assert(of_kind.add(nothing).add(nothing) =~= of_kind);
        } else if kind == 1 {
            chunks_have_one_kind(chunks_by_kind[0], 0, 1, years, worker_count);
            chunks_have_one_kind(chunks_by_kind[1], 1, 0, years, worker_count);
            chunks_have_one_kind(chunks_by_kind[2], 2, 1, years, worker_count);
            assert(nothing.add(of_kind).add(nothing) =~= of_kind);
        } else {
            chunks_have_one_kind(chunks_by_kind[0], 0, 2, years, worker_count);
            chunks_have_one_kind(chunks_by_kind[1], 1, 2, years, worker_count);
            chunks_have_one_kind(chunks_by_kind[2], 2, 0, years, worker_count);
            assert(nothing.add(nothing).add(of_kind) =~= of_kind);
        }
    }
}

} // verus!
