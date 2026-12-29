//! The operator of the worker that has a customer: it adds up the sales it gets for each of its
//! customers, and at the end sends the code, the names and the flag of those whose sales on the
//! web grew more than their sales in stores. Before it starts, it checks that each of its customers has its
//! own key and the code of that key.

use super::checked_customers::{customers_without_names_are_checked, key_and_code};
use super::conditions::{exceeds_value, is_true, year_after_is_the_following};
use super::growing_customers::{
    CustomerTotals, Sources, YearTotal, are_plan_constants, constants_fit, growth_of, is_growing,
    second_year, totals_of, year_total,
};
use super::known_customers::{
    KnownCustomers, are_checked_customers, are_customer_batches, customers_of_width, has_count,
    rows_of_width,
};
use super::plan_values::{PlanValues, factor_value, floor_value};
use super::row_facts::rows_with_key;
use super::sales_chunks::{PaidEntry, SalesChunk, rows_if_kind, rows_of_kind};
use super::worker_keys::{find_worker, is_key_of};
use super::year_sums::{YearSum, YearSums, is_sum_of};
use super::year_totals::{has_customer, sales_of, total_of};
use sql_semantics::calculations::convert_decimal;
use sql_semantics::facts::arrivals::{
    rows_of_one, rows_of_two_lists, sending_goes_on, taking_in_goes_on,
};
use sql_semantics::facts::projected_rows::{project_both, project_each};
use sql_semantics::facts::row_bags::{
    add_passing_position, are_passing_positions, passing_positions_select_filter, rows_at,
    rows_of_items, rows_of_one_item_are_among_all,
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

/// The key, the code, the names and the flag of a customer, and three more texts.
pub open spec fn store_customer_types() -> Seq<Type> {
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

/// Where the same columns are in a batch of customers.
pub open spec fn name_positions() -> Seq<usize> {
    seq![1, 2, 3, 4]
}

/// The two years of the plan.
pub open spec fn plan_years(constants: Row) -> Seq<Value> {
    seq![constants[0], second_year(constants)]
}

/// Whether these are the batches with the customers, who are the same for both kinds of sale.
/// The sales in stores have them with all that is read of them, and the others with their key
/// and code.
pub open spec fn are_customers_of(
    batches: Seq<RecordBatch>,
    store_customers: Rows,
    web_customers: Rows,
) -> bool {
    &&& forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == store_customer_types()
    &&& rows_of_items(batches, customers_of_width(8)) == store_customers
    &&& web_customers == project(store_customers, key_and_code())
}

/// What a worker knows: all customers, and the sales in the chunks it got.
pub open spec fn sources_of(
    store_customers: Rows,
    web_customers: Rows,
    chunks: Seq<SalesChunk>,
    constants: Row,
) -> Sources {
    Sources {
        store_customers,
        store_sales: rows_of_items(chunks, rows_of_kind(0, plan_years(constants))),
        web_customers,
        web_sales: rows_of_items(chunks, rows_of_kind(1, plan_years(constants))),
    }
}

/// Whether `row` is a customer of `worker` that the plan returns, going by `sources`.
pub open spec fn is_picked_row(
    row: Row,
    sources: Sources,
    constants: Row,
    worker: int,
    worker_count: int,
) -> bool {
    row[0] matches Value::Integer(key) && is_key_of(key, worker, worker_count) && is_growing(
        totals_of(sources, constants, key),
        constants,
    )
}

pub open spec fn is_picked(sources: Sources, constants: Row, worker: int, worker_count: int) -> spec_fn(
    Row,
) -> bool {
    |row: Row| is_picked_row(row, sources, constants, worker, worker_count)
}

/// The code, the names and the flag of the customers that are picked.
pub open spec fn picked_names(customers: Rows, picks: spec_fn(Row) -> bool) -> Rows {
    project(customers.filter(picks), customer_name_columns())
}

/// Whether `rows` are what the worker has to send at the end, and it has checked what it has to
/// check.
pub open spec fn is_picked_answer(
    rows: Rows,
    store_customers: Rows,
    web_customers: Rows,
    chunks: Seq<SalesChunk>,
    constants: Row,
    worker: int,
    worker_count: int,
) -> bool {
    let sources = sources_of(store_customers, web_customers, chunks, constants);
    &&& constants_fit(constants)
    &&& are_checked_customers(store_customers, worker, worker_count)
    &&& are_checked_customers(web_customers, worker, worker_count)
    &&& rows == picked_names(store_customers, is_picked(sources, constants, worker, worker_count))
}

/// Takes in the sales to customers of `worker`, and at the end sends the code, the names and the
/// flag of those that the plan returns.
pub open spec fn picks_customers(
    store_customers: Rows,
    web_customers: Rows,
    constants: Row,
    worker: int,
    worker_count: int,
) -> OperatorDefinition<SalesChunk, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<SalesChunk>, chunk: SalesChunk|
            chunk.owner == worker && chunk.kind < 2 && chunk.is_right(worker_count),
        allows: |history: Seq<Taken<SalesChunk, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == name_types()
                &&& is_finished ==> is_picked_answer(
                    all_rows(sent).to_multiset(),
                    store_customers,
                    web_customers,
                    items_taken(history),
                    constants,
                    worker,
                    worker_count,
                )
            },
    }
}

/// The total as the plan has it.
pub open spec fn total_of_sum(year_sum: YearSum) -> YearTotal {
    YearTotal {
        has_sales: year_sum.has_sales,
        total: if year_sum.has_value {
            Value::Decimal { digits: year_sum.digits as int, scale: 2 }
        } else {
            Value::Null
        },
    }
}

/// Whether the total exceeds an amount.
fn exceeds_floor(year_sum: YearSum, floor: i128) -> (exceeds: bool)
    ensures
        exceeds == exceeds_value(total_of_sum(year_sum).total, floor_value(floor)),
{
    year_sum.has_value && year_sum.digits as i128 > floor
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

/// How much the total grew from the first year, or `None` if that is NULL. Fails if the later
/// total times `factor` is too large.
fn find_growth(later: YearSum, first: YearSum, floor: i128, factor: i128, otherwise: f64) -> (growth:
    Result<Option<f64>, UnaryError>)
    ensures
        growth matches Ok(growth) ==> value_or_null(growth) == growth_of(
            total_of_sum(later).total,
            total_of_sum(first).total,
            floor_value(floor),
            factor_value(factor),
            Value::Float(otherwise),
        ),
{
    if !exceeds_floor(first, floor) {
        return Ok(Some(otherwise));
    }
    if !later.has_value {
        return Ok(None);
    }
    let Some(scaled) = (later.digits as i128).checked_mul(factor) else {
        return Err(create_error("the total of a customer is too large to compare its growth"));
    };
    Ok(
        Some(
            divide_floats(convert_decimal(scaled, 6), convert_decimal(first.digits as i128, 2)),
        ),
    )
}

/// Whether the plan returns a customer that both kinds of sale know, with these sums. Fails as
/// `find_growth` does.
fn check_growth(
    values: &PlanValues,
    has_web_customer: bool,
    store_first: YearSum,
    store_second: YearSum,
    web_first: YearSum,
    web_second: YearSum,
    constants: Ghost<Row>,
) -> (grows: Result<bool, UnaryError>)
    requires
        values.is_right(constants@),
    ensures
        grows matches Ok(grows) ==> grows == is_growing(
            CustomerTotals {
                has_store_customer: true,
                has_web_customer,
                store_first: total_of_sum(store_first),
                store_second: total_of_sum(store_second),
                web_first: total_of_sum(web_first),
                web_second: total_of_sum(web_second),
            },
            constants@,
        ),
{
    if !has_web_customer || !store_first.has_sales || !store_second.has_sales
        || !web_first.has_sales || !web_second.has_sales {
        return Ok(false);
    }
    let keeps_store_first = (values.store_first_kinds.0 && exceeds_floor(
        store_first,
        values.store_floors.0,
    )) || (values.store_first_kinds.1 && exceeds_floor(store_first, values.store_floors.1));
    let keeps_store_later = values.store_later_kinds.0 || values.store_later_kinds.1;
    let keeps_web_first = values.web_first_kind && exceeds_floor(web_first, values.web_floor);
    let keeps_web_later = values.web_later_kinds.0 || values.web_later_kinds.1;
    if !keeps_store_first || !keeps_store_later || !keeps_web_first || !keeps_web_later {
        return Ok(false);
    }
    if !exceeds_floor(store_first, values.first_store_floor) || !exceeds_floor(
        web_first,
        values.first_web_floor,
    ) {
        return Ok(false);
    }
    let web_growth = find_growth(
        web_second,
        web_first,
        values.web_growth_floor,
        values.web_factor,
        values.web_growth_otherwise,
    )?;
    let store_growth = find_growth(
        store_second,
        store_first,
        values.store_growth_floor,
        values.store_factor,
        values.store_growth_otherwise,
    )?;
    Ok(
        match (web_growth, store_growth) {
            (Some(web_growth), Some(store_growth)) => find_float_place(web_growth)
                > find_float_place(store_growth),
            _ => false,
        },
    )
}

/// What a worker has for its customers.
struct CustomerSums {
    /// Which of the customers the sales on the web know.
    web_known: KnownCustomers,
    store_sums: YearSums,
    web_sums: YearSums,
}

impl CustomerSums {
    spec fn is_right(&self, sources: Sources, constants: Row, worker: int, worker_count: int) -> bool {
        let years = plan_years(constants);
        &&& self.web_known.is_right(sources.web_customers, worker, worker_count)
        &&& self.store_sums.is_right(sources.store_sales, years, worker, worker_count)
        &&& self.web_sums.is_right(sources.web_sales, years, worker, worker_count)
    }

    /// Whether the plan returns the customer with `key`, which the sales in stores know. Fails
    /// as `find_growth` does.
    fn is_growing(
        &self,
        key: u32,
        values: &PlanValues,
        worker_count: usize,
        sources: Ghost<Sources>,
        constants: Ghost<Row>,
        worker: Ghost<int>,
    ) -> (grows: Result<bool, UnaryError>)
        requires
            worker_count > 0,
            self.is_right(sources@, constants@, worker@, worker_count as int),
            values.is_right(constants@),
            is_key_of(key as int, worker@, worker_count as int),
            has_customer(sources@.store_customers, key as int),
        ensures
            grows matches Ok(grows) ==> grows == is_growing(
                totals_of(sources@, constants@, key as int),
                constants@,
            ),
    {
        let has_web_customer = self.web_known.find(key, worker_count);
        let store_first = self.store_sums.find(key, 0, worker_count);
        let store_second = self.store_sums.find(key, 1, worker_count);
        let web_first = self.web_sums.find(key, 0, worker_count);
        let web_second = self.web_sums.find(key, 1, worker_count);
        proof {
            let years = plan_years(constants@);
            let count = worker_count as int;
            let key = key as int;
            assert(has_count(
                rows_with_key(sources@.web_customers, 0)(key),
                self.web_known.knows(key, count),
            ));
            assert(years[0] == constants@[0] && years[1] == second_year(constants@));
            assert(is_sum_of(
                self.store_sums.sum_of(key, 0, count),
                sales_of(sources@.store_sales, key, years[0]),
            ));
            assert(is_sum_of(
                self.store_sums.sum_of(key, 1, count),
                sales_of(sources@.store_sales, key, years[1]),
            ));
            assert(is_sum_of(
                self.web_sums.sum_of(key, 0, count),
                sales_of(sources@.web_sales, key, years[0]),
            ));
            assert(is_sum_of(
                self.web_sums.sum_of(key, 1, count),
                sales_of(sources@.web_sales, key, years[1]),
            ));
            assert(totals_of(sources@, constants@, key) == CustomerTotals {
                has_store_customer: true,
                has_web_customer,
                store_first: total_of_sum(store_first),
                store_second: total_of_sum(store_second),
                web_first: total_of_sum(web_first),
                web_second: total_of_sum(web_second),
            });
        }
        check_growth(
            values,
            has_web_customer,
            store_first,
            store_second,
            web_first,
            web_second,
            constants,
        )
    }
}

/// The positions of the customers in a batch that the worker picks. Fails as `find_growth`
/// does.
fn find_picked_positions(
    batch: &RecordBatch,
    sums: &CustomerSums,
    values: &PlanValues,
    worker: usize,
    worker_count: usize,
    sources: Ghost<Sources>,
    constants: Ghost<Row>,
) -> (positions: Result<Vec<u32>, UnaryError>)
    requires
        worker < worker_count,
        batch.column_types() == store_customer_types(),
        batch.rows().to_multiset().subset_of(sources@.store_customers),
        sums.is_right(sources@, constants@, worker as int, worker_count as int),
        values.is_right(constants@),
    ensures
        positions matches Ok(positions) ==> are_passing_positions(
            positions@,
            batch.rows(),
            is_picked(sources@, constants@, worker as int, worker_count as int),
            batch.rows().len() as int,
        ),
{
    let ghost rows = batch.rows();
    let ghost picks = is_picked(sources@, constants@, worker as int, worker_count as int);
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
            rows.to_multiset().subset_of(sources@.store_customers),
            sums.is_right(sources@, constants@, worker as int, worker_count as int),
            values.is_right(constants@),
            picks == is_picked(sources@, constants@, worker as int, worker_count as int),
            are_passing_positions(positions@, rows, picks, i as int),
    {
        let ghost row = rows[i as int];
        let is_picked = match keys.read(i) {
            Some(key) if key >= 0 && find_worker(key as u32, worker_count) == worker => {
                proof {
                    let with_key = rows_with_key(sources@.store_customers, 0)(key as int);
                    assert(rows.to_multiset().count(row) > 0);
                    assert(with_key.count(row) > 0);
                    assert(with_key.len() > 0);
                }
                sums.is_growing(
                    key as u32,
                    values,
                    worker_count,
                    sources,
                    constants,
                    Ghost(worker as int),
                )?
            },
            _ => false,
        };
        proof {
            assert(is_picked == picks(row));
            add_passing_position(positions@, rows, picks, i);
        }
        if is_picked {
            positions.push(i);
        }
    }
    Ok(positions)
}

/// Nothing is picked if the worker got no sales.
proof fn nothing_is_picked_without_sales(
    store_customers: Rows,
    web_customers: Rows,
    constants: Row,
    worker: int,
    worker_count: int,
)
    ensures
        picked_names(
            store_customers,
            is_picked(
                sources_of(store_customers, web_customers, Seq::empty(), constants),
                constants,
                worker,
                worker_count,
            ),
        ) == Multiset::<Row>::empty(),
{
    let sources = sources_of(store_customers, web_customers, Seq::empty(), constants);
    let picks = is_picked(sources, constants, worker, worker_count);
    let nothing = Multiset::<Row>::empty();
    assert(sources.store_sales =~= nothing);
    assert forall|row: Row| !is_picked_row(row, sources, constants, worker, worker_count) by {
        if let Value::Integer(key) = row[0] {
            assert(sales_of(sources.store_sales, key, constants[0]) =~= nothing);
        }
    }
    assert forall|row: Row| store_customers.filter(picks).count(row) == 0 by {
        assert(!is_picked_row(row, sources, constants, worker, worker_count));
    }
    assert(store_customers.filter(picks) =~= nothing);
    assert(project(nothing, customer_name_columns()) =~= nothing);
}

/// What is sent of the picked customers of more rows is that of the rows before and of these.
proof fn more_names_are_picked(earlier: Rows, rows: Seq<Row>, picks: spec_fn(Row) -> bool, positions: Seq<u32>)
    requires
        rows.len() <= u32::MAX,
        are_passing_positions(positions, rows, picks, rows.len() as int),
        forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).len() == 8,
    ensures
        picked_names(earlier.add(rows.to_multiset()), picks) == picked_names(earlier, picks).add(
            rows_at(rows, positions).map_values(
                |row: Row| pick_columns(row, name_positions()),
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
        |row: Row| pick_columns(row, name_positions()),
    )) by {
        assert forall|i: int| 0 <= i < picked.len() implies evaluate_each(columns, #[trigger] picked[i])
            == pick_columns(picked[i], name_positions()) by {
            assert(evaluate_each(columns, picked[i]) =~= pick_columns(
                picked[i],
                name_positions(),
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
    store_customers: Ghost<Rows>,
    web_customers: Ghost<Rows>,
    constants: Ghost<Row>,
    history: Ghost<Seq<Taken<SalesChunk, RecordBatch>>>,
}

impl PickCustomers {
    pub fn create(
        customer_batches: AllSent<RecordBatch>,
        values: PlanValues,
        worker: usize,
        worker_count: usize,
        store_customers: Ghost<Rows>,
        web_customers: Ghost<Rows>,
        constants: Ghost<Row>,
    ) -> (operator: Self)
        requires
            worker < worker_count,
            are_customers_of(customer_batches@, store_customers@, web_customers@),
            values.is_right(constants@),
            are_plan_constants(constants@),
        ensures
            operator.invariant(),
            operator.definition() == picks_customers(
                store_customers@,
                web_customers@,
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
            store_customers,
            web_customers,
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
            self.store_customers@,
            self.web_customers@,
            self.constants@,
            self.worker as int,
            self.worker_count as int,
        )
    }

    spec fn sources(&self) -> Sources {
        sources_of(
            self.store_customers@,
            self.web_customers@,
            items_taken(self.history@),
            self.constants@,
        )
    }

    /// Whether the worker has checked what it has to check.
    spec fn is_checked(&self) -> bool {
        &&& constants_fit(self.constants@)
        &&& are_checked_customers(self.store_customers@, self.worker as int, self.worker_count as int)
        &&& are_checked_customers(self.web_customers@, self.worker as int, self.worker_count as int)
    }

    spec fn is_set_up(&self) -> bool {
        &&& self.worker < self.worker_count
        &&& are_customers_of(self.customer_batches@, self.store_customers@, self.web_customers@)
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
                    sources_of(
                        self.store_customers@,
                        self.web_customers@,
                        Seq::empty(),
                        self.constants@,
                    ),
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
        let web_known = KnownCustomers::check(batches, 8, self.worker, self.worker_count)?;
        proof {
            customers_without_names_are_checked(
                web_known,
                self.store_customers@,
                self.worker as int,
                self.worker_count as int,
            );
        }
        let ghost years = plan_years(self.constants@);
        let ghost worker = self.worker as int;
        let ghost worker_count = self.worker_count as int;
        let sums = CustomerSums {
            web_known,
            store_sums: YearSums::new(Ghost(years), Ghost(worker), Ghost(worker_count)),
            web_sums: YearSums::new(Ghost(years), Ghost(worker), Ghost(worker_count)),
        };
        proof {
            let nothing = Seq::<SalesChunk>::empty();
            assert(rows_of_items(nothing, rows_of_kind(0, years)) =~= Multiset::empty());
            assert(rows_of_items(nothing, rows_of_kind(1, years)) =~= Multiset::empty());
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
                    self.sources(),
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
        let ghost sources = self.sources();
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
        proof {
            year_after_is_the_following(first_year);
            assert(years[0] != years[1]);
        }
        if chunk.kind == 0 {
            sums.store_sums.add_all(
                &chunk.entries,
                chunk.paid,
                self.worker_count,
                Ghost(sources.store_sales),
                Ghost(years),
                Ghost(worker),
            )?;
        } else {
            sums.web_sums.add_all(
                &chunk.entries,
                chunk.paid,
                self.worker_count,
                Ghost(sources.web_sales),
                Ghost(years),
                Ghost(worker),
            )?;
        }
        self.sums = Some(sums);
        self.has_taken = true;
        self.history = Ghost(before.history@.push(Taken { item: chunk, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            let (store, web) = (rows_of_kind(0, years), rows_of_kind(1, years));
            assert(rows_of_items(taken.push(chunk), store) == sources.store_sales.add(
                rows_if_kind(chunk, 0, years),
            ));
            assert(rows_of_items(taken.push(chunk), web) == sources.web_sales.add(
                rows_if_kind(chunk, 1, years),
            ));
            assert(sources.store_sales.add(Multiset::empty()) =~= sources.store_sales);
            assert(sources.web_sales.add(Multiset::empty()) =~= sources.web_sales);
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
        let ghost sources = self.sources();
        let ghost picks = is_picked(sources, self.constants@, worker, worker_count);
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
                    assert(items_taken(self.history@) =~= Seq::empty());
                }
                self.check()?
            },
        };
        if !self.has_taken {
            self.sums = Some(sums);
            self.is_sent = true;
            proof {
                assert(items_taken(self.history@) =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)) =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)).to_multiset() =~= Multiset::empty());
                nothing_is_picked_without_sales(
                    self.store_customers@,
                    self.web_customers@,
                    self.constants@,
                    worker,
                    worker_count,
                );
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
                self.store_customers == before.store_customers,
                self.web_customers == before.web_customers,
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
                sources == before.sources(),
                picks == is_picked(sources, self.constants@, worker, worker_count),
                rows_of == customers_of_width(8),
                sums.is_right(sources, self.constants@, worker, worker_count),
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
            assert(batch.column_types() == store_customer_types());
            let ghost rows = batch.rows();
            if batch.count_rows() == 0 {
                assert(rows.to_multiset() =~= Multiset::<Row>::empty());
                assert(earlier.add(Multiset::empty()) =~= earlier);
                continue ;
            }
            proof {
                batch.values_have_their_types();
                rows_of_one_item_are_among_all(batches, b as int, rows_of);
                assert(rows_of(*batch) == rows.to_multiset());
            }
            let positions = find_picked_positions(
                batch,
                &sums,
                &self.values,
                self.worker,
                self.worker_count,
                Ghost(sources),
                self.constants,
            )?;
            proof {
                more_names_are_picked(earlier, rows, picks, positions@);
            }
            if positions.is_empty() {
                proof {
                    assert(rows_at(rows, positions@) =~= Seq::empty());
                    assert(rows_at(rows, positions@).map_values(
                        |row: Row| pick_columns(row, name_positions()),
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
            assert(columns@ =~= name_positions());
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
