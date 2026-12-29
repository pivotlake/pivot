//! Sales on their way to the worker that has their customer. Sales to one customer in one of the
//! two years that are read one after the other are added up first, and go as one entry: the key
//! of the customer, the year, and their list prices less their discounts in all.

use super::row_facts::values_with_a_row;
use super::sale_rows::paid_value;
use super::year_totals::{key_count, net_price, price_less_discount_is};
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::pipeline::channels;
use sql_semantics::sql::aggregate::{find_summand, has_values, sum};
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::value::{Row, Rows, Value};
use dispatch::WorkerIdOutput;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Sales to one customer in one of the two years, added up.
#[derive(Clone, Copy)]
pub struct PaidEntry {
    /// The key of the customer.
    pub customer: u32,
    /// 0 for the first of the two years, and 1 for the second.
    pub year: u8,
    /// False if the list price or the discount is NULL for each of the sales.
    pub has_value: bool,
    /// The list prices less the discounts in all, in hundredths.
    pub digits: i64,
}

/// The list price and the discount of one sale, in hundredths, where `None` is NULL.
pub struct SalePrices {
    pub list: Option<i64>,
    pub discount: Option<i64>,
}

/// Whether the sale has a list price and a discount, so that one can be taken from the other.
pub open spec fn has_net_price(prices: SalePrices) -> bool {
    prices.list is Some && prices.discount is Some
}

/// The list price less the discount of one sale, in hundredths, where NULL adds nothing.
pub open spec fn paid_digits(prices: SalePrices) -> int {
    if has_net_price(prices) {
        prices.list->Some_0 as int - prices.discount->Some_0 as int
    } else {
        0
    }
}

/// The list prices less the discounts of some sales in all, in hundredths.
pub open spec fn sum_paid(paid: Seq<SalePrices>) -> int
    decreases paid.len(),
{
    if paid.len() == 0 {
        0
    } else {
        sum_paid(paid.drop_last()) + paid_digits(paid.last())
    }
}

/// Whether one of some sales has a list price and a discount.
pub open spec fn is_any_paid(paid: Seq<SalePrices>) -> bool {
    exists|i: int| 0 <= i < paid.len() && has_net_price(#[trigger] paid[i])
}

/// Whether the entry is what the sales with the prices `paid` come to. There is at least one.
pub open spec fn is_entry_of(entry: PaidEntry, paid: Seq<SalePrices>) -> bool {
    &&& paid.len() > 0
    &&& entry.has_value == is_any_paid(paid)
    &&& entry.digits == sum_paid(paid)
}

/// A sale as the plan has it: the customer, the list price, the discount and the year.
pub open spec fn sale_row(customer: int, paid: SalePrices, year: Value) -> Row {
    seq![Value::Integer(customer), paid_value(paid.list), paid_value(paid.discount), year]
}

/// Sales to one customer in one year with the prices `paid`, as the plan has them.
pub open spec fn sale_rows(customer: int, year: Value, paid: Seq<SalePrices>) -> Seq<Row> {
    paid.map_values(|one: SalePrices| sale_row(customer, one, year))
}

/// What a sale adds to the total of its customer and year.
pub proof fn net_price_of_sale(customer: int, paid: SalePrices, year: Value)
    ensures
        find_summand(evaluate(net_price(), sale_row(customer, paid, year))) == paid_digits(paid),
        (evaluate(net_price(), sale_row(customer, paid, year)) != Value::Null) == has_net_price(
            paid,
        ),
{
    let row = sale_row(customer, paid, year);
    price_less_discount_is(1, 2, row);
    vstd::arithmetic::power::lemma_pow0(10);
}

/// The sales of an entry, as the plan has them.
pub open spec fn entry_rows(entry: PaidEntry, paid: Seq<SalePrices>, years: Seq<Value>) -> Rows {
    sale_rows(entry.customer as int, years[entry.year as int], paid).to_multiset()
}

/// The sales of entries, as the plan has them. `paid` has the prices of the sales of each
/// entry.
pub open spec fn rows_of_entries(
    entries: Seq<PaidEntry>,
    paid: Seq<Seq<SalePrices>>,
    years: Seq<Value>,
) -> Rows
    decreases entries.len(),
{
    if entries.len() == 0 || paid.len() != entries.len() {
        Multiset::empty()
    } else {
        rows_of_entries(entries.drop_last(), paid.drop_last(), years).add(
            entry_rows(entries.last(), paid.last(), years),
        )
    }
}

/// One more entry adds its sales.
pub proof fn one_more_entry_adds_its_rows(
    entries: Seq<PaidEntry>,
    paid: Seq<Seq<SalePrices>>,
    years: Seq<Value>,
    entry: PaidEntry,
    paid_of_entry: Seq<SalePrices>,
)
    requires
        paid.len() == entries.len(),
    ensures
        rows_of_entries(entries.push(entry), paid.push(paid_of_entry), years) == rows_of_entries(
            entries,
            paid,
            years,
        ).add(entry_rows(entry, paid_of_entry, years)),
{
    assert(entries.push(entry).drop_last() =~= entries);
    assert(paid.push(paid_of_entry).drop_last() =~= paid);
}

/// One more sale to the customer in the year adds one row.
pub proof fn one_more_sale_adds_its_row(
    customer: int,
    year: Value,
    paid: Seq<SalePrices>,
    one: SalePrices,
)
    ensures
        sale_rows(customer, year, paid.push(one)).to_multiset() == sale_rows(
            customer,
            year,
            paid,
        ).to_multiset().insert(sale_row(customer, one, year)),
        sum_paid(paid.push(one)) == sum_paid(paid) + paid_digits(one),
        is_any_paid(paid.push(one)) == (is_any_paid(paid) || has_net_price(one)),
{
    let more = paid.push(one);
    let row = sale_row(customer, one, year);
    assert(sale_rows(customer, year, more) =~= sale_rows(customer, year, paid).push(row));
    assert(more.drop_last() =~= paid);
    if is_any_paid(paid) {
        let i = choose|i: int| 0 <= i < paid.len() && has_net_price(#[trigger] paid[i]);
        assert(has_net_price(more[i]));
    }
    if has_net_price(one) {
        assert(has_net_price(more[paid.len() as int]));
    }
    if is_any_paid(more) {
        let i = choose|i: int| 0 <= i < more.len() && has_net_price(#[trigger] more[i]);
        if i < paid.len() {
            assert(has_net_price(paid[i]));
        }
    }
}

/// What sales to one customer in one year are, and what they come to.
pub proof fn sales_add_up(customer: int, year: Value, paid: Seq<SalePrices>)
    ensures
        ({
            let rows = sale_rows(customer, year, paid).to_multiset();
            &&& rows.len() == paid.len()
            &&& sum(net_price(), rows) == sum_paid(paid)
            &&& has_values(net_price(), rows) == is_any_paid(paid)
            &&& forall|row: Row| #[trigger]
                rows.count(row) > 0 ==> row.len() == 4 && row[0] == Value::Integer(customer)
                    && row[3] == year
        }),
    decreases paid.len(),
{
    let argument = net_price();
    let rows = sale_rows(customer, year, paid).to_multiset();
    if paid.len() == 0 {
        assert(rows =~= Multiset::<Row>::empty());
        assert(sum(argument, rows) == 0);
    } else {
        let earlier = paid.drop_last();
        let one = paid.last();
        let row = sale_row(customer, one, year);
        let earlier_rows = sale_rows(customer, year, earlier).to_multiset();
        sales_add_up(customer, year, earlier);
        assert(earlier.push(one) =~= paid);
        one_more_sale_adds_its_row(customer, year, earlier, one);
        sum_adds_a_row(argument, earlier_rows, row);
        values_with_a_row(argument, earlier_rows, row);
        net_price_of_sale(customer, one, year);
        assert forall|other: Row| #[trigger] rows.count(other) > 0 implies other.len() == 4
            && other[0] == Value::Integer(customer) && other[3] == year by {
            if other != row {
                assert(earlier_rows.count(other) > 0);
            }
        }
    }
}

/// Whether the customer of the entry is one of the worker `owner`.
pub open spec fn is_entry_for(entry: PaidEntry, owner: int, worker_count: int) -> bool {
    &&& entry.year < 2
    &&& entry.customer < key_count()
    &&& entry.customer as int % worker_count == owner
}

/// Whether each entry is what its sales come to, for a customer of the worker `owner`.
pub open spec fn are_entries_for(
    entries: Seq<PaidEntry>,
    paid: Seq<Seq<SalePrices>>,
    owner: int,
    worker_count: int,
) -> bool {
    &&& paid.len() == entries.len()
    &&& forall|i: int|
        0 <= i < entries.len() ==> is_entry_for(#[trigger] entries[i], owner, worker_count)
            && is_entry_of(entries[i], paid[i])
}

/// Every sale of the entries is to a customer of their worker.
pub proof fn sales_of_entries_are_for_their_worker(
    entries: Seq<PaidEntry>,
    paid: Seq<Seq<SalePrices>>,
    years: Seq<Value>,
    owner: int,
    worker_count: int,
)
    requires
        are_entries_for(entries, paid, owner, worker_count),
    ensures
        forall|row: Row| #[trigger]
            rows_of_entries(entries, paid, years).count(row) > 0 ==> row[0] is Integer
                && row[0]->Integer_0 % worker_count == owner,
    decreases entries.len(),
{
    if entries.len() > 0 {
        let (earlier, earlier_paid) = (entries.drop_last(), paid.drop_last());
        assert(are_entries_for(earlier, earlier_paid, owner, worker_count)) by {
            assert forall|i: int| 0 <= i < earlier.len() implies is_entry_for(
                #[trigger] earlier[i],
                owner,
                worker_count,
            ) && is_entry_of(earlier[i], earlier_paid[i]) by {
                assert(is_entry_for(entries[i], owner, worker_count));
            }
        }
        sales_of_entries_are_for_their_worker(earlier, earlier_paid, years, owner, worker_count);
        let last = entries.last();
        let customer = last.customer as int;
        let earlier_rows = rows_of_entries(earlier, earlier_paid, years);
        let last_rows = entry_rows(last, paid.last(), years);
        sales_add_up(customer, years[last.year as int], paid.last());
        assert(is_entry_for(entries[entries.len() - 1], owner, worker_count));
        assert(rows_of_entries(entries, paid, years) == earlier_rows.add(last_rows));
        assert forall|row: Row| #[trigger]
            rows_of_entries(entries, paid, years).count(row) > 0 implies row[0] is Integer
            && row[0]->Integer_0 % worker_count == owner by {
            if earlier_rows.count(row) == 0 {
                assert(last_rows.count(row) > 0);
                assert(row[0] == Value::Integer(customer));
            }
        }
    }
}

/// Sales of one kind to customers of one worker.
pub struct SalesChunk {
    pub owner: usize,
    /// Which kind of sale these are, counted from 0.
    pub kind: usize,
    pub entries: Vec<PaidEntry>,
    /// The prices of the sales of each entry.
    pub paid: Ghost<Seq<Seq<SalePrices>>>,
}

impl channels::WorkerIdOutputSpecImpl for SalesChunk {
    open spec fn worker(&self) -> int {
        self.owner as int
    }
}

impl WorkerIdOutput for SalesChunk {
    fn worker_id(&self) -> usize {
        self.owner
    }
}

impl SalesChunk {
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& 0 <= self.owner < worker_count
        &&& are_entries_for(self.entries@, self.paid@, self.owner as int, worker_count)
    }
}

/// The sales of a chunk, as the plan has them.
pub open spec fn rows_in_chunk(years: Seq<Value>) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_of_entries(chunk.entries@, chunk.paid@, years)
}

/// The same if the chunk has sales of `kind`, and otherwise nothing.
pub open spec fn rows_if_kind(chunk: SalesChunk, kind: int, years: Seq<Value>) -> Rows {
    if chunk.kind == kind {
        rows_of_entries(chunk.entries@, chunk.paid@, years)
    } else {
        Multiset::empty()
    }
}

pub open spec fn rows_of_kind(kind: int, years: Seq<Value>) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_if_kind(chunk, kind, years)
}

} // verus!
