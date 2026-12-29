//! The operator of the worker that has a customer: it adds up the sales it gets for each of its
//! customers, and at the end sends the code, the names and the flag of those whose sales by
//! catalog grew more than their sales in stores and their sales on the web. Before it starts, it
//! checks that each of its customers has its own key and the code of that key.
//!
//! The totals are sums of floats, which have several right values. The worker sends what the plan
//! returns for the totals that it has added up, which are right ones.

use super::conditions::{exceeds_value, is_true, year_after_is_the_following};
use super::float_sums::total_value;
use super::growing_customers::{
    catalog_outgrows_stores, catalog_outgrows_web, growth_of, is_growing,
};
use super::known_customers::{
    KnownCustomers, are_checked_customers, are_customer_batches, customers_of_width,
};
use super::plan_values::PlanValues;
use super::sales_chunks::{SalesChunk, rows_if_kind, rows_of_kind};
use super::six_families::{
    CustomerTotals, are_plan_constants, constants_fit, is_needed, kind_of, second_year, year_of,
    year_total,
};
use super::worker_keys::{find_worker, is_key_of};
use super::year_sums::{YearSum, YearSums, is_sum_of_sales, total_of_sum};
use super::year_totals::{is_right_total, sales_of};
use sql_semantics::facts::arrivals::{
    rows_of_one, rows_of_two_lists, sending_goes_on, taking_in_goes_on,
};
use sql_semantics::facts::projected_rows::{project_both, project_each};
use sql_semantics::facts::row_bags::{
    add_passing_position, are_passing_positions, passing_positions_select_filter, rows_at,
    rows_of_items,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::expression::{CompareType, Expression, compare};
use sql_semantics::sql::float::divide_floats;
use sql_semantics::sql::operator::{evaluate_each, project};
use sql_semantics::sql::value::{Row, Rows, Value, find_place_of_float};
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult};
use planner::types::Type;
use vstd::float::FloatBitsProperties;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The key, the code, the names, the flag, the country, the login and the email address of a
/// customer.
pub open spec fn customer_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]
}

/// The code, the names and the flag of a customer.
pub open spec fn name_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8]
}

/// `c_customer_id, c_first_name, c_last_name, c_preferred_cust_flag` of a customer.
pub open spec fn customer_name_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
    ]
}

/// The two years of the plan.
pub open spec fn plan_years(constants: Row) -> Seq<Value> {
    seq![constants[0], second_year(constants)]
}

/// Whether these are the batches with the customers, who are the same for every kind of sale.
pub open spec fn are_customers_of(batches: Seq<RecordBatch>, customers: Rows) -> bool {
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == customer_types()
    &&& rows_of_items(batches, customers_of_width(8)) == customers
}

/// The half amounts of the sales of a family to one customer, in the chunks that a worker got.
pub open spec fn values_in_chunks(
    chunks: Seq<SalesChunk>,
    constants: Row,
    family: int,
    key: int,
) -> Rows {
    sales_of(
        rows_of_items(chunks, rows_of_kind(kind_of(family), plan_years(constants))),
        key,
        year_of(constants, family),
    )
}

/// Whether the totals of every customer of `worker` are right ones for the sales in the chunks.
pub open spec fn are_totals_of_worker(
    totals_of: spec_fn(int) -> CustomerTotals,
    chunks: Seq<SalesChunk>,
    constants: Row,
    worker: int,
    worker_count: int,
) -> bool {
    forall|key: int, family: int|
        is_key_of(key, worker, worker_count) && 0 <= family < 6 ==> is_right_total(
            #[trigger] year_total(totals_of(key), family),
            values_in_chunks(chunks, constants, family, key),
        )
}

/// Whether `row` is a customer of `worker` that the plan returns, with these totals.
pub open spec fn is_picked_row(
    row: Row,
    totals_of: spec_fn(int) -> CustomerTotals,
    constants: Row,
    worker: int,
    worker_count: int,
) -> bool {
    row[0] matches Value::Integer(key) && is_key_of(key, worker, worker_count) && is_growing(
        totals_of(key),
        constants,
    )
}

pub open spec fn is_picked(
    totals_of: spec_fn(int) -> CustomerTotals,
    constants: Row,
    worker: int,
    worker_count: int,
) -> spec_fn(Row) -> bool {
    |row: Row| is_picked_row(row, totals_of, constants, worker, worker_count)
}

/// The code, the names and the flag of the customers that are picked.
pub open spec fn picked_names(customers: Rows, picks: spec_fn(Row) -> bool) -> Rows {
    project(customers.filter(picks), customer_name_columns())
}

/// Whether `rows` are the customers of `worker` that the plan returns with these totals, which
/// are right ones for the sales in the chunks.
pub open spec fn is_picked_with(
    totals_of: spec_fn(int) -> CustomerTotals,
    rows: Rows,
    customers: Rows,
    chunks: Seq<SalesChunk>,
    constants: Row,
    worker: int,
    worker_count: int,
) -> bool {
    &&& are_totals_of_worker(totals_of, chunks, constants, worker, worker_count)
    &&& rows == picked_names(customers, is_picked(totals_of, constants, worker, worker_count))
}

/// Whether `rows` are what the worker has to send at the end, and it has checked what it has to
/// check.
pub open spec fn is_picked_answer(
    rows: Rows,
    customers: Rows,
    chunks: Seq<SalesChunk>,
    constants: Row,
    worker: int,
    worker_count: int,
) -> bool {
    &&& constants_fit(constants)
    &&& are_checked_customers(customers, worker, worker_count)
    &&& exists|totals_of: spec_fn(int) -> CustomerTotals| #[trigger]
        is_picked_with(totals_of, rows, customers, chunks, constants, worker, worker_count)
}

/// Takes in the sales to customers of `worker`, and at the end sends the code, the names and the
/// flag of those that the plan returns.
pub open spec fn picks_customers(
    customers: Rows,
    constants: Row,
    worker: int,
    worker_count: int,
) -> OperatorDefinition<SalesChunk, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<SalesChunk>, chunk: SalesChunk|
            chunk.owner == worker && chunk.kind < 3 && chunk.is_right(worker_count),
        allows: |history: Seq<Taken<SalesChunk, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == name_types()
                &&& is_finished ==> is_picked_answer(
                    all_rows(sent).to_multiset(),
                    customers,
                    items_taken(history),
                    constants,
                    worker,
                    worker_count,
                )
            },
    }
}

/// Where a float is in the order that floats are compared in.
fn find_float_place(value: f64) -> (place: i128)
    ensures
        place == find_place_of_float(value),
{
    let bits = value.to_bits();
    if bits >= 0x8000_0000_0000_0000 {
        -1 - (bits - 0x8000_0000_0000_0000) as i128
    } else {
        bits as i128
    }
}

/// Whether the total exceeds an amount.
fn exceeds_floor(year_sum: YearSum, floor: f64) -> (exceeds: bool)
    ensures
        exceeds == exceeds_value(total_of_sum(year_sum).total, Value::Float(floor)),
{
    year_sum.has_value && find_float_place(year_sum.total) > find_float_place(floor)
}

/// How much the total grew from the first year, or `None` if that is NULL.
fn find_growth(later: YearSum, first: YearSum, floor: f64) -> (growth: Option<f64>)
    ensures
        value_or_null(growth) == growth_of(
            total_of_sum(later).total,
            total_of_sum(first).total,
            Value::Float(floor),
        ),
{
    if !exceeds_floor(first, floor) || !later.has_value {
        return None;
    }
    Some(divide_floats(later.total, first.total))
}

/// Whether one growth is more than another, as the plan compares them.
fn is_more_growth(growth: Option<f64>, other: Option<f64>) -> (is_more: bool)
    ensures
        is_more == is_true(
            compare(value_or_null(growth), CompareType::Greater, value_or_null(other)),
        ),
{
    match (growth, other) {
        (Some(growth), Some(other)) => find_float_place(growth) > find_float_place(other),
        _ => false,
    }
}

/// Whether the plan keeps the totals of both years in stores.
fn keeps_store_totals(
    values: &PlanValues,
    first: YearSum,
    constants: Ghost<Row>,
    second_total: Ghost<Value>,
) -> (keeps: bool)
    requires
        values.is_right(constants@),
    ensures
        keeps == (is_needed(constants@, 0)(total_of_sum(first).total) && is_needed(constants@, 1)(
            second_total@,
        )),
{
    let keeps_first = (values.store_first_kinds.0 && exceeds_floor(first, values.store_floors.0))
        || (values.store_first_kinds.1 && exceeds_floor(first, values.store_floors.1)) || (
    values.store_first_kinds.2 && exceeds_floor(first, values.store_floors.2));
    let keeps_second = values.store_later_kinds.0 || values.store_later_kinds.1
        || values.store_later_kinds.2;
    keeps_first && keeps_second
}

/// Whether the plan keeps the totals of both years by catalog.
fn keeps_catalog_totals(
    values: &PlanValues,
    first: YearSum,
    constants: Ghost<Row>,
    second_total: Ghost<Value>,
) -> (keeps: bool)
    requires
        values.is_right(constants@),
    ensures
        keeps == (is_needed(constants@, 2)(total_of_sum(first).total) && is_needed(constants@, 3)(
            second_total@,
        )),
{
    let keeps_first = (values.catalog_first_kinds.0 && exceeds_floor(
        first,
        values.catalog_floors.0,
    )) || (values.catalog_first_kinds.1 && exceeds_floor(first, values.catalog_floors.1));
    let keeps_second = values.catalog_later_kinds.0 || values.catalog_later_kinds.1
        || values.catalog_later_kinds.2;
    keeps_first && keeps_second
}

/// Whether the plan keeps the totals of both years on the web.
fn keeps_web_totals(
    values: &PlanValues,
    first: YearSum,
    constants: Ghost<Row>,
    second_total: Ghost<Value>,
) -> (keeps: bool)
    requires
        values.is_right(constants@),
    ensures
        keeps == (is_needed(constants@, 4)(total_of_sum(first).total) && is_needed(constants@, 5)(
            second_total@,
        )),
{
    let keeps_first = (values.web_first_kinds.0 && exceeds_floor(first, values.web_floors.0)) || (
    values.web_first_kinds.1 && exceeds_floor(first, values.web_floors.1));
    let keeps_second = values.web_later_kinds.0 || values.web_later_kinds.1
        || values.web_later_kinds.2;
    keeps_first && keeps_second
}

/// Whether the totals of the first year are large enough for the customer to be compared.
fn exceeds_first_floors(
    values: &PlanValues,
    store_first: YearSum,
    catalog_first: YearSum,
    web_first: YearSum,
    constants: Ghost<Row>,
) -> (exceeds: bool)
    requires
        values.is_right(constants@),
    ensures
        exceeds == (exceeds_value(total_of_sum(store_first).total, constants@[44])
            && exceeds_value(total_of_sum(catalog_first).total, constants@[46]) && exceeds_value(
            total_of_sum(web_first).total,
            constants@[52],
        )),
{
    exceeds_floor(store_first, values.first_store_floor) && exceeds_floor(
        catalog_first,
        values.first_catalog_floor,
    ) && exceeds_floor(web_first, values.first_web_floor)
}

/// Whether the sales by catalog grew more than those of another kind, given the floors of both.
fn outgrows(
    catalog_first: YearSum,
    catalog_second: YearSum,
    catalog_floor: f64,
    other_first: YearSum,
    other_second: YearSum,
    other_floor: f64,
) -> (is_more: bool)
    ensures
        is_more == is_true(
            compare(
                growth_of(
                    total_of_sum(catalog_second).total,
                    total_of_sum(catalog_first).total,
                    Value::Float(catalog_floor),
                ),
                CompareType::Greater,
                growth_of(
                    total_of_sum(other_second).total,
                    total_of_sum(other_first).total,
                    Value::Float(other_floor),
                ),
            ),
        ),
{
    is_more_growth(
        find_growth(catalog_second, catalog_first, catalog_floor),
        find_growth(other_second, other_first, other_floor),
    )
}

/// Whether the sales by catalog grew more than those in stores and those on the web.
fn outgrows_both(
    values: &PlanValues,
    store_first: YearSum,
    store_second: YearSum,
    catalog_first: YearSum,
    catalog_second: YearSum,
    web_first: YearSum,
    web_second: YearSum,
    constants: Ghost<Row>,
) -> (is_more: bool)
    requires
        values.is_right(constants@),
    ensures
        ({
            let totals = CustomerTotals {
                store_first: total_of_sum(store_first),
                store_second: total_of_sum(store_second),
                catalog_first: total_of_sum(catalog_first),
                catalog_second: total_of_sum(catalog_second),
                web_first: total_of_sum(web_first),
                web_second: total_of_sum(web_second),
            };
            is_more == (catalog_outgrows_stores(totals, constants@) && catalog_outgrows_web(
                totals,
                constants@,
            ))
        }),
{
    outgrows(
        catalog_first,
        catalog_second,
        values.catalog_floor_for_stores,
        store_first,
        store_second,
        values.store_growth_floor,
    ) && outgrows(
        catalog_first,
        catalog_second,
        values.catalog_floor_for_web,
        web_first,
        web_second,
        values.web_growth_floor,
    )
}

/// Whether the plan returns a customer with these sums.
fn check_growth(
    values: &PlanValues,
    store_first: YearSum,
    store_second: YearSum,
    catalog_first: YearSum,
    catalog_second: YearSum,
    web_first: YearSum,
    web_second: YearSum,
    constants: Ghost<Row>,
) -> (grows: bool)
    requires
        values.is_right(constants@),
    ensures
        grows == is_growing(
            CustomerTotals {
                store_first: total_of_sum(store_first),
                store_second: total_of_sum(store_second),
                catalog_first: total_of_sum(catalog_first),
                catalog_second: total_of_sum(catalog_second),
                web_first: total_of_sum(web_first),
                web_second: total_of_sum(web_second),
            },
            constants@,
        ),
{
    let ghost totals = CustomerTotals {
        store_first: total_of_sum(store_first),
        store_second: total_of_sum(store_second),
        catalog_first: total_of_sum(catalog_first),
        catalog_second: total_of_sum(catalog_second),
        web_first: total_of_sum(web_first),
        web_second: total_of_sum(web_second),
    };
    proof {
        assert(year_total(totals, 0) == totals.store_first);
        assert(year_total(totals, 1) == totals.store_second);
        assert(year_total(totals, 2) == totals.catalog_first);
        assert(year_total(totals, 3) == totals.catalog_second);
        assert(year_total(totals, 4) == totals.web_first);
        assert(year_total(totals, 5) == totals.web_second);
    }
    let has_all_sales = store_first.has_sales && store_second.has_sales && catalog_first.has_sales
        && catalog_second.has_sales && web_first.has_sales && web_second.has_sales;
    has_all_sales && keeps_store_totals(
        values,
        store_first,
        constants,
        Ghost(totals.store_second.total),
    ) && keeps_catalog_totals(
        values,
        catalog_first,
        constants,
        Ghost(totals.catalog_second.total),
    ) && keeps_web_totals(values, web_first, constants, Ghost(totals.web_second.total))
        && exceeds_first_floors(values, store_first, catalog_first, web_first, constants)
        && outgrows_both(
        values,
        store_first,
        store_second,
        catalog_first,
        catalog_second,
        web_first,
        web_second,
        constants,
    )
}

/// What a worker has for its customers: the sums of each kind of sale.
struct CustomerSums {
    store_sums: YearSums,
    catalog_sums: YearSums,
    web_sums: YearSums,
}

impl CustomerSums {
    /// The totals that the worker has for each customer.
    spec fn totals_of(&self, worker_count: int) -> spec_fn(int) -> CustomerTotals {
        |key: int|
            CustomerTotals {
                store_first: total_of_sum(self.store_sums.sum_of(key, 0, worker_count)),
                store_second: total_of_sum(self.store_sums.sum_of(key, 1, worker_count)),
                catalog_first: total_of_sum(self.catalog_sums.sum_of(key, 0, worker_count)),
                catalog_second: total_of_sum(self.catalog_sums.sum_of(key, 1, worker_count)),
                web_first: total_of_sum(self.web_sums.sum_of(key, 0, worker_count)),
                web_second: total_of_sum(self.web_sums.sum_of(key, 1, worker_count)),
            }
    }

    spec fn is_right(
        &self,
        chunks: Seq<SalesChunk>,
        constants: Row,
        worker: int,
        worker_count: int,
    ) -> bool {
        let years = plan_years(constants);
        &&& self.store_sums.is_right(
            rows_of_items(chunks, rows_of_kind(0, years)),
            years,
            worker,
            worker_count,
        )
        &&& self.catalog_sums.is_right(
            rows_of_items(chunks, rows_of_kind(1, years)),
            years,
            worker,
            worker_count,
        )
        &&& self.web_sums.is_right(
            rows_of_items(chunks, rows_of_kind(2, years)),
            years,
            worker,
            worker_count,
        )
    }

    /// The totals that the worker has are right ones for the sales in the chunks.
    proof fn has_right_totals(
        &self,
        chunks: Seq<SalesChunk>,
        constants: Row,
        worker: int,
        worker_count: int,
    )
        requires
            self.is_right(chunks, constants, worker, worker_count),
        ensures
            are_totals_of_worker(
                self.totals_of(worker_count),
                chunks,
                constants,
                worker,
                worker_count,
            ),
    {
        let years = plan_years(constants);
        let totals_of = self.totals_of(worker_count);
        assert forall|key: int, family: int|
            is_key_of(key, worker, worker_count) && 0 <= family < 6 implies is_right_total(
            #[trigger] year_total(totals_of(key), family),
            values_in_chunks(chunks, constants, family, key),
        ) by {
            let year: int = if family == 0 || family == 2 || family == 4 {
                0
            } else {
                1
            };
            assert(years[year] == year_of(constants, family));
            let sums = if family < 2 {
                self.store_sums
            } else if family < 4 {
                self.catalog_sums
            } else {
                self.web_sums
            };
            assert(is_sum_of_sales(
                sums.sum_of(key, year, worker_count),
                sales_of(
                    rows_of_items(chunks, rows_of_kind(kind_of(family), years)),
                    key,
                    years[year],
                ),
            ));
            assert(year_total(totals_of(key), family) == total_of_sum(
                sums.sum_of(key, year, worker_count),
            ));
        }
    }

    /// Whether the plan returns the customer with `key`, going by the sums of the worker.
    fn is_growing(
        &self,
        key: u32,
        values: &PlanValues,
        worker_count: usize,
        constants: Ghost<Row>,
    ) -> (grows: bool)
        requires
            worker_count > 0,
            values.is_right(constants@),
        ensures
            grows == is_growing(self.totals_of(worker_count as int)(key as int), constants@),
    {
        let store_first = self.store_sums.find(key, 0, worker_count);
        if !store_first.has_sales {
            proof {
                let totals = self.totals_of(worker_count as int)(key as int);
                assert(year_total(totals, 0) == totals.store_first);
            }
            return false;
        }
        let store_second = self.store_sums.find(key, 1, worker_count);
        let catalog_first = self.catalog_sums.find(key, 0, worker_count);
        let catalog_second = self.catalog_sums.find(key, 1, worker_count);
        let web_first = self.web_sums.find(key, 0, worker_count);
        let web_second = self.web_sums.find(key, 1, worker_count);
        check_growth(
            values,
            store_first,
            store_second,
            catalog_first,
            catalog_second,
            web_first,
            web_second,
            constants,
        )
    }
}

/// The positions of the customers in a batch that the worker picks.
fn find_picked_positions(
    batch: &RecordBatch,
    sums: &CustomerSums,
    values: &PlanValues,
    worker: usize,
    worker_count: usize,
    constants: Ghost<Row>,
) -> (positions: Vec<u32>)
    requires
        worker < worker_count,
        batch.column_types() == customer_types(),
        values.is_right(constants@),
    ensures
        are_passing_positions(
            positions@,
            batch.rows(),
            is_picked(
                sums.totals_of(worker_count as int),
                constants@,
                worker as int,
                worker_count as int,
            ),
            batch.rows().len() as int,
        ),
{
    let ghost rows = batch.rows();
    let ghost totals_of = sums.totals_of(worker_count as int);
    let ghost picks = is_picked(totals_of, constants@, worker as int, worker_count as int);
    let keys = batch.read_column::<i32>(0);
    let row_count = batch.count_rows();
    let mut positions: Vec<u32> = Vec::new();
    for i in 0..row_count
        invariant
            worker < worker_count,
            rows == batch.rows(),
            row_count == rows.len(),
            keys@.len() == rows.len(),
            forall|row: int|
                0 <= row < rows.len() ==> (#[trigger] rows[row])[0] == value_or_null(keys@[row]),
            values.is_right(constants@),
            totals_of == sums.totals_of(worker_count as int),
            picks == is_picked(totals_of, constants@, worker as int, worker_count as int),
            are_passing_positions(positions@, rows, picks, i as int),
    {
        let ghost row = rows[i as int];
        let is_picked = match keys.read(i) {
            Some(key) if key >= 0 && find_worker(key as u32, worker_count) == worker => {
                sums.is_growing(key as u32, values, worker_count, constants)
            },
            _ => false,
        };
        proof {
            assert(is_picked == is_picked_row(
                row,
                totals_of,
                constants@,
                worker as int,
                worker_count as int,
            ));
            assert(is_picked == picks(row));
            add_passing_position(positions@, rows, picks, i);
        }
        if is_picked {
            positions.push(i);
        }
    }
    positions
}

/// Nothing is picked with totals that are right for no sales.
proof fn nothing_is_picked_without_sales(
    totals_of: spec_fn(int) -> CustomerTotals,
    customers: Rows,
    constants: Row,
    worker: int,
    worker_count: int,
)
    requires
        are_totals_of_worker(totals_of, Seq::empty(), constants, worker, worker_count),
    ensures
        picked_names(customers, is_picked(totals_of, constants, worker, worker_count))
            == Multiset::<Row>::empty(),
{
    let picks = is_picked(totals_of, constants, worker, worker_count);
    let nothing = Multiset::<Row>::empty();
    let chunks = Seq::<SalesChunk>::empty();
    assert forall|row: Row| !is_picked_row(row, totals_of, constants, worker, worker_count) by {
        if let Value::Integer(key) = row[0] {
            if is_key_of(key, worker, worker_count) {
                let sales = rows_of_items(chunks, rows_of_kind(kind_of(0), plan_years(constants)));
                assert(sales =~= nothing);
                assert(values_in_chunks(chunks, constants, 0, key) =~= nothing);
                assert(is_right_total(
                    year_total(totals_of(key), 0),
                    values_in_chunks(chunks, constants, 0, key),
                ));
                assert(!year_total(totals_of(key), 0).has_sales);
            }
        }
    }
    assert forall|row: Row| customers.filter(picks).count(row) == 0 by {
        assert(!is_picked_row(row, totals_of, constants, worker, worker_count));
    }
    assert(customers.filter(picks) =~= nothing);
    assert(project(nothing, customer_name_columns()) =~= nothing);
}

/// The names of the picked customers of more rows are those of the rows before and of these.
proof fn more_names_are_picked(
    earlier: Rows,
    rows: Seq<Row>,
    picks: spec_fn(Row) -> bool,
    positions: Seq<u32>,
)
    requires
        rows.len() <= u32::MAX,
        are_passing_positions(positions, rows, picks, rows.len() as int),
        forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).len() == 8,
    ensures
        picked_names(earlier.add(rows.to_multiset()), picks) == picked_names(earlier, picks).add(
            rows_at(rows, positions).map_values(
                |row: Row| pick_columns(row, seq![1usize, 2usize, 3usize, 4usize]),
            ).to_multiset(),
        ),
{
    let columns = customer_name_columns();
    let picked = rows_at(rows, positions);
    passing_positions_select_filter(positions, rows, picks);
    assert(earlier.add(rows.to_multiset()).filter(picks) =~= earlier.filter(picks).add(
        rows.to_multiset().filter(picks),
    ));
    project_both(earlier.filter(picks), picked.to_multiset(), columns);
    project_each(picked, columns);
    assert(picked.map_values(|row: Row| evaluate_each(columns, row)) =~= picked.map_values(
        |row: Row| pick_columns(row, seq![1usize, 2usize, 3usize, 4usize]),
    )) by {
        assert forall|i: int| 0 <= i < picked.len() implies evaluate_each(
            columns,
            #[trigger] picked[i],
        ) == pick_columns(picked[i], seq![1usize, 2usize, 3usize, 4usize]) by {
            assert(evaluate_each(columns, picked[i]) =~= pick_columns(
                picked[i],
                seq![1usize, 2usize, 3usize, 4usize],
            ));
        }
    }
}

pub struct PickCustomers {
    /// The batches with all customers.
    customer_batches: AllSent<RecordBatch>,
    values: PlanValues,
    worker: usize,
    worker_count: usize,
    allocator: SlabAllocator,
    /// `None` until the customers are checked.
    sums: Option<CustomerSums>,
    /// Whether a chunk was taken in.
    has_taken: bool,
    is_sent: bool,
    customers: Ghost<Rows>,
    constants: Ghost<Row>,
    history: Ghost<Seq<Taken<SalesChunk, RecordBatch>>>,
}

impl PickCustomers {
    pub fn create(
        customer_batches: AllSent<RecordBatch>,
        values: PlanValues,
        worker: usize,
        worker_count: usize,
        customers: Ghost<Rows>,
        constants: Ghost<Row>,
    ) -> (operator: Self)
        requires
            worker < worker_count,
            are_customers_of(customer_batches@, customers@),
            values.is_right(constants@),
            are_plan_constants(constants@),
        ensures
            operator.invariant(),
            operator.definition() == picks_customers(
                customers@,
                constants@,
                worker as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<SalesChunk, RecordBatch>>::empty(),
    {
        let operator = PickCustomers {
            customer_batches,
            values,
            worker,
            worker_count,
            allocator: SlabAllocator::new(false),
            sums: None,
            has_taken: false,
            is_sent: false,
            customers,
            constants,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
        }
        operator
    }

    spec fn own_definition(&self) -> OperatorDefinition<SalesChunk, RecordBatch> {
        picks_customers(
            self.customers@,
            self.constants@,
            self.worker as int,
            self.worker_count as int,
        )
    }

    /// Whether the worker has checked what it has to check.
    spec fn is_checked(&self) -> bool {
        &&& constants_fit(self.constants@)
        &&& are_checked_customers(self.customers@, self.worker as int, self.worker_count as int)
    }

    spec fn is_set_up(&self) -> bool {
        &&& self.worker < self.worker_count
        &&& are_customers_of(self.customer_batches@, self.customers@)
        &&& self.values.is_right(self.constants@)
        &&& are_plan_constants(self.constants@)
    }

    /// Checks the constants and the customers. Fails if the constants are not as the query writes
    /// them, or a customer is not as `KnownCustomers::check` says.
    fn check(&self) -> (sums: Result<CustomerSums, UnaryError>)
        requires
            self.is_set_up(),
        ensures
            sums matches Ok(sums) ==> {
                &&& self.is_checked()
                &&& sums.is_right(
                    Seq::empty(),
                    self.constants@,
                    self.worker as int,
                    self.worker_count as int,
                )
            },
    {
        if !self.values.steps_fit {
            return Err(create_error("the plan does not add one to the first year everywhere"));
        }
        if !self.values.kinds_fit {
            return Err(create_error("the kinds of sale in the plan are not where the query has them"));
        }
        let batches = self.customer_batches.as_slice();
        assert(are_customer_batches(batches@));
        let _ = KnownCustomers::check(batches, 8, self.worker, self.worker_count)?;
        let ghost years = plan_years(self.constants@);
        let ghost worker = self.worker as int;
        let ghost worker_count = self.worker_count as int;
        let sums = CustomerSums {
            store_sums: YearSums::new(Ghost(years), Ghost(worker), Ghost(worker_count)),
            catalog_sums: YearSums::new(Ghost(years), Ghost(worker), Ghost(worker_count)),
            web_sums: YearSums::new(Ghost(years), Ghost(worker), Ghost(worker_count)),
        };
        proof {
            let nothing = Seq::<SalesChunk>::empty();
            assert(rows_of_items(nothing, rows_of_kind(0, years)) =~= Multiset::empty());
            assert(rows_of_items(nothing, rows_of_kind(1, years)) =~= Multiset::empty());
            assert(rows_of_items(nothing, rows_of_kind(2, years)) =~= Multiset::empty());
        }
        Ok(sums)
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.own_definition().allows)(self.history@, false),
    {
    }
}

impl operator::UnarySpecImpl<SalesChunk, RecordBatch> for PickCustomers {
    closed spec fn definition(&self) -> OperatorDefinition<SalesChunk, RecordBatch> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        &&& self.is_set_up()
        &&& self.has_taken == (self.history@.len() > 0)
        &&& match self.sums {
            Some(sums) => {
                &&& self.is_checked()
                &&& sums.is_right(
                    items_taken(self.history@),
                    self.constants@,
                    self.worker as int,
                    self.worker_count as int,
                )
            },
            None => self.history@.len() == 0,
        }
        &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == name_types()
        &&& if self.is_sent {
            (self.own_definition().allows)(self.history@, true)
        } else {
            sent == Seq::<RecordBatch>::empty()
        }
    }

    closed spec fn history(&self) -> Seq<Taken<SalesChunk, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

impl Unary<SalesChunk, RecordBatch> for PickCustomers {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        chunk: SalesChunk,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        let ghost years = plan_years(self.constants@);
        let ghost worker = self.worker as int;
        proof {
            taking_in_goes_on(before.history@, chunk);
            assert(taken.push(chunk).drop_last() =~= taken);
            if self.history@.len() == 0 {
                assert(taken =~= Seq::empty());
            }
        }
        let mut sums = match self.sums.take() {
            Some(sums) => sums,
            None => self.check()?,
        };
        let Some(first_year) = self.values.first_year else {
            return Err(create_error("a sale has a year, but the query has none"));
        };
        let ghost store_sales = rows_of_items(taken, rows_of_kind(0, years));
        let ghost catalog_sales = rows_of_items(taken, rows_of_kind(1, years));
        let ghost web_sales = rows_of_items(taken, rows_of_kind(2, years));
        proof {
            year_after_is_the_following(first_year);
            assert(years[0] != years[1]);
        }
        if chunk.kind == 0 {
            sums.store_sums.add_all(
                &chunk.entries,
                chunk.halves,
                self.worker_count,
                Ghost(store_sales),
                Ghost(years),
                Ghost(worker),
            )?;
        } else if chunk.kind == 1 {
            sums.catalog_sums.add_all(
                &chunk.entries,
                chunk.halves,
                self.worker_count,
                Ghost(catalog_sales),
                Ghost(years),
                Ghost(worker),
            )?;
        } else {
            sums.web_sums.add_all(
                &chunk.entries,
                chunk.halves,
                self.worker_count,
                Ghost(web_sales),
                Ghost(years),
                Ghost(worker),
            )?;
        }
        self.sums = Some(sums);
        self.has_taken = true;
        self.history = Ghost(before.history@.push(Taken { item: chunk, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            assert(rows_of_items(taken.push(chunk), rows_of_kind(0, years)) == store_sales.add(
                rows_if_kind(chunk, 0, years),
            ));
            assert(rows_of_items(taken.push(chunk), rows_of_kind(1, years)) == catalog_sales.add(
                rows_if_kind(chunk, 1, years),
            ));
            assert(rows_of_items(taken.push(chunk), rows_of_kind(2, years)) == web_sales.add(
                rows_if_kind(chunk, 2, years),
            ));
            assert(store_sales.add(Multiset::empty()) =~= store_sales);
            assert(catalog_sales.add(Multiset::empty()) =~= catalog_sales);
            assert(web_sales.add(Multiset::empty()) =~= web_sales);
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost worker = self.worker as int;
        let ghost worker_count = self.worker_count as int;
        let ghost chunks = items_taken(self.history@);
        let ghost rows_of = customers_of_width(8);
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        let sums = match self.sums.take() {
            Some(sums) => sums,
            None => {
                proof {
                    assert(chunks =~= Seq::empty());
                }
                self.check()?
            },
        };
        let ghost totals_of = sums.totals_of(worker_count);
        let ghost picks = is_picked(totals_of, self.constants@, worker, worker_count);
        proof {
            sums.has_right_totals(chunks, self.constants@, worker, worker_count);
        }
        if !self.has_taken {
            self.sums = Some(sums);
            self.is_sent = true;
            proof {
                assert(chunks =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)) =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)).to_multiset() =~= Multiset::empty());
                nothing_is_picked_without_sales(
                    totals_of,
                    self.customers@,
                    self.constants@,
                    worker,
                    worker_count,
                );
                assert(is_picked_with(
                    totals_of,
                    all_rows(items_sent(self.history@)).to_multiset(),
                    self.customers@,
                    chunks,
                    self.constants@,
                    worker,
                    worker_count,
                ));
            }
            return Ok(true);
        }
        // The names of the picked customers of each batch. They are sent as one batch, because
        // the operator that sorts them does more for each batch it gets than for each row.
        let mut name_batches: Vec<RecordBatch> = Vec::new();
        let mut name_count: u64 = 0;
        let batch_count = self.customer_batches.as_slice().len();
        proof {
            assert(self.customer_batches@.take(0) =~= Seq::empty());
            assert(all_rows(name_batches@) =~= Seq::empty());
            assert(all_rows(name_batches@).to_multiset() =~= Multiset::empty());
            assert(Multiset::<Row>::empty().filter(picks) =~= Multiset::empty());
            assert(project(Multiset::empty(), customer_name_columns()) =~= Multiset::<Row>::empty());
        }
        for b in 0..batch_count
            invariant
                batch_count == self.customer_batches@.len(),
                self.is_set_up(),
                self.is_checked(),
                self.customer_batches == before.customer_batches,
                self.customers == before.customers,
                self.constants == before.constants,
                self.worker == before.worker,
                self.worker_count == before.worker_count,
                self.values == before.values,
                self.history == before.history,
                self.has_taken == before.has_taken,
                self.is_sent == before.is_sent,
                self.sums is None,
                worker == self.worker,
                worker_count == self.worker_count,
                totals_of == sums.totals_of(worker_count),
                picks == is_picked(totals_of, self.constants@, worker, worker_count),
                rows_of == customers_of_width(8),
                sender.sent() == sent_before,
                name_count == all_rows(name_batches@).len(),
                name_count <= u32::MAX,
                forall|i: int|
                    0 <= i < name_batches@.len() ==> (#[trigger] name_batches@[i]).column_types()
                        == name_types(),
                all_rows(name_batches@).to_multiset() == picked_names(
                    rows_of_items(self.customer_batches@.take(b as int), rows_of),
                    picks,
                ),
        {
            let ghost batches = self.customer_batches@;
            let ghost earlier = rows_of_items(batches.take(b as int), rows_of);
            let batch = &self.customer_batches.as_slice()[b];
            proof {
                assert(batches.take(b + 1).drop_last() =~= batches.take(b as int));
                assert(batches.take(b + 1).last() == batches[b as int]);
                assert(rows_of_items(batches.take(b + 1), rows_of) =~= earlier.add(rows_of(*batch)));
            }
            assert(batch.column_types() == customer_types());
            let ghost rows = batch.rows();
            if batch.count_rows() == 0 {
                assert(rows.to_multiset() =~= Multiset::<Row>::empty());
                assert(earlier.add(Multiset::empty()) =~= earlier);
                continue ;
            }
            proof {
                batch.values_have_their_types();
                assert(rows_of(*batch) == rows.to_multiset());
            }
            let positions = find_picked_positions(
                batch,
                &sums,
                &self.values,
                self.worker,
                self.worker_count,
                self.constants,
            );
            proof {
                more_names_are_picked(earlier, rows, picks, positions@);
            }
            if positions.is_empty() {
                proof {
                    assert(rows_at(rows, positions@) =~= Seq::empty());
                    assert(rows_at(rows, positions@).map_values(
                        |row: Row| pick_columns(row, seq![1usize, 2usize, 3usize, 4usize]),
                    ).to_multiset() =~= Multiset::empty());
                    assert(picked_names(earlier, picks).add(Multiset::empty()) =~= picked_names(
                        earlier,
                        picks,
                    ));
                }
                continue ;
            }
            let picked = batch.select_rows(&mut self.allocator, &positions)?;
            let columns = [1usize, 2usize, 3usize, 4usize];
            assert(columns@ =~= seq![1usize, 2usize, 3usize, 4usize]);
            let Ok(names) = picked.project(&columns) else {
                return Err(create_error("a batch of customers does not have their names"));
            };
            let more = names.count_rows() as u64;
            if name_count + more > u32::MAX as u64 {
                return Err(create_error("a worker picks more customers than one batch can have"));
            }
            let ghost collected_earlier = name_batches@;
            proof {
                assert(picked.rows() =~= rows_at(rows, positions@));
                assert(names.column_types() =~= name_types());
                rows_of_two_lists(collected_earlier, seq![names]);
                rows_of_one(names);
                vstd::seq_lib::lemma_multiset_commutative(all_rows(collected_earlier), names.rows());
            }
            name_count = name_count + more;
            name_batches.push(names);
            proof {
                assert(collected_earlier + seq![names] =~= name_batches@);
            }
        }
        let ghost mut sent = Seq::<RecordBatch>::empty();
        if name_batches.len() > 0 {
            let ghost collected = name_batches@;
            let all_names = RecordBatch::concat(name_batches);
            proof {
                rows_of_one(all_names);
                assert(all_names.rows() == all_rows(collected));
                sent = seq![all_names];
                assert(sent_before + sent =~= sent_before.push(all_names));
            }
            sender.send(all_names)?;
        } else {
            proof {
                assert(name_batches@ =~= sent);
                assert(sent_before + sent =~= sent_before);
            }
        }
        assert(sender.sent() == sent_before + sent);
        assert(all_rows(sent).to_multiset() == picked_names(
            rows_of_items(self.customer_batches@.take(batch_count as int), rows_of),
            picks,
        ));
        self.sums = Some(sums);
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, sent));
        proof {
            assert(self.customer_batches@.take(batch_count as int) =~= self.customer_batches@);
            assert(sent_between(sent_before, sender.sent()) =~= sent);
            sending_goes_on(before.history@, sent);
            assert(Seq::<RecordBatch>::empty() + sent =~= sent);
            assert(items_taken(self.history@) == chunks);
            assert(is_picked_with(
                totals_of,
                all_rows(items_sent(self.history@)).to_multiset(),
                self.customers@,
                chunks,
                self.constants@,
                worker,
                worker_count,
            ));
        }
        Ok(true)
    }
}

pub proof fn pick_customers_is_proved()
    ensures
        is_proved::<SalesChunk, RecordBatch, PickCustomers>(),
{
    assert forall|operator: PickCustomers| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(
        operator.history(),
        false,
    ) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
