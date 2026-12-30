//! Sales on their way to the worker that has their address. Sales to one address in one of the
//! three quarters that are read one after the other are added up first, and go as one entry: the
//! key of the address, the quarter, and their prices in all.

use super::row_facts::values_with_a_row;
use super::sale_rows::{Quarters, price_value};
use dispatch::WorkerIdOutput;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::pipeline::channels;
use sql_semantics::sql::aggregate::{has_values, sum};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// How many keys an address can have: they are not negative.
pub open spec fn key_count() -> nat {
    0x8000_0000
}

/// Sales to one address in one of the three quarters, added up.
#[derive(Clone, Copy)]
pub struct PriceEntry {
    /// The key of the address.
    pub address: u32,
    /// Which of the three quarters, counted from 0.
    pub quarter: u8,
    /// False if the price is NULL for each of the sales.
    pub has_value: bool,
    /// The prices in all, in hundredths.
    pub digits: i64,
}

/// The price of one sale, in hundredths, where NULL adds nothing.
pub open spec fn price_digits(price: Option<i64>) -> int {
    match price {
        Some(digits) => digits as int,
        None => 0,
    }
}

/// The prices of some sales in all, in hundredths.
pub open spec fn sum_prices(prices: Seq<Option<i64>>) -> int
    decreases prices.len(),
{
    if prices.len() == 0 {
        0
    } else {
        sum_prices(prices.drop_last()) + price_digits(prices.last())
    }
}

/// Whether the price is not NULL for one of some sales.
pub open spec fn has_any_price(prices: Seq<Option<i64>>) -> bool {
    exists|i: int| 0 <= i < prices.len() && #[trigger] prices[i] is Some
}

/// Whether the entry is what the sales with `prices` come to. There is at least one.
pub open spec fn is_entry_of(entry: PriceEntry, prices: Seq<Option<i64>>) -> bool {
    &&& prices.len() > 0
    &&& entry.has_value == has_any_price(prices)
    &&& entry.digits == sum_prices(prices)
}

/// A sale as the plan has it: the address, the price, the quarter and the year.
pub open spec fn sale_row(address: int, price: Option<i64>, quarter: Value, year: Value) -> Row {
    seq![Value::Integer(address), price_value(price), quarter, year]
}

/// Sales to one address in one quarter that have `prices`, as the plan has them.
pub open spec fn sale_rows(address: int, quarter: Value, year: Value, prices: Seq<Option<i64>>) -> Seq<
    Row,
> {
    prices.map_values(|one: Option<i64>| sale_row(address, one, quarter, year))
}

/// The sales of an entry, as the plan has them.
pub open spec fn entry_rows(entry: PriceEntry, prices: Seq<Option<i64>>, quarters: Quarters) -> Rows {
    sale_rows(entry.address as int, quarters.values[entry.quarter as int], quarters.year, prices).to_multiset()
}

/// The sales of entries, as the plan has them. `prices` has the prices of the sales of each
/// entry.
pub open spec fn rows_of_entries(
    entries: Seq<PriceEntry>,
    prices: Seq<Seq<Option<i64>>>,
    quarters: Quarters,
) -> Rows
    decreases entries.len(),
{
    if entries.len() == 0 || prices.len() != entries.len() {
        Multiset::empty()
    } else {
        rows_of_entries(entries.drop_last(), prices.drop_last(), quarters).add(
            entry_rows(entries.last(), prices.last(), quarters),
        )
    }
}

/// One more entry adds its sales.
pub proof fn one_more_entry_adds_its_rows(
    entries: Seq<PriceEntry>,
    prices: Seq<Seq<Option<i64>>>,
    quarters: Quarters,
    entry: PriceEntry,
    prices_of_entry: Seq<Option<i64>>,
)
    requires
        prices.len() == entries.len(),
    ensures
        rows_of_entries(entries.push(entry), prices.push(prices_of_entry), quarters) == rows_of_entries(
            entries,
            prices,
            quarters,
        ).add(entry_rows(entry, prices_of_entry, quarters)),
{
    assert(entries.push(entry).drop_last() =~= entries);
    assert(prices.push(prices_of_entry).drop_last() =~= prices);
}

/// One more sale to the address in the quarter adds one row.
pub proof fn one_more_sale_adds_its_row(
    address: int,
    quarter: Value,
    year: Value,
    prices: Seq<Option<i64>>,
    one: Option<i64>,
)
    ensures
        sale_rows(address, quarter, year, prices.push(one)).to_multiset() == sale_rows(
            address,
            quarter,
            year,
            prices,
        ).to_multiset().insert(sale_row(address, one, quarter, year)),
        sum_prices(prices.push(one)) == sum_prices(prices) + price_digits(one),
        has_any_price(prices.push(one)) == (has_any_price(prices) || one is Some),
{
    let more = prices.push(one);
    let row = sale_row(address, one, quarter, year);
    assert(sale_rows(address, quarter, year, more) =~= sale_rows(address, quarter, year, prices).push(row));
    assert(more.drop_last() =~= prices);
    if has_any_price(prices) {
        let i = choose|i: int| 0 <= i < prices.len() && #[trigger] prices[i] is Some;
        assert(more[i] is Some);
    }
    if one is Some {
        assert(more[prices.len() as int] is Some);
    }
    if has_any_price(more) {
        let i = choose|i: int| 0 <= i < more.len() && #[trigger] more[i] is Some;
        if i < prices.len() {
            assert(prices[i] is Some);
        }
    }
}

/// What sales to one address in one quarter are, and what they come to.
pub proof fn sales_add_up(address: int, quarter: Value, year: Value, prices: Seq<Option<i64>>)
    ensures
        ({
            let rows = sale_rows(address, quarter, year, prices).to_multiset();
            &&& rows.len() == prices.len()
            &&& sum(Expression::Column(1), rows) == sum_prices(prices)
            &&& has_values(Expression::Column(1), rows) == has_any_price(prices)
            &&& forall|row: Row| #[trigger]
                rows.count(row) > 0 ==> row.len() == 4 && row[0] == Value::Integer(address)
                    && row[2] == quarter && row[3] == year
        }),
    decreases prices.len(),
{
    let argument = Expression::Column(1);
    let rows = sale_rows(address, quarter, year, prices).to_multiset();
    if prices.len() == 0 {
        assert(rows =~= Multiset::<Row>::empty());
        assert(sum(argument, rows) == 0);
    } else {
        let earlier = prices.drop_last();
        let one = prices.last();
        let row = sale_row(address, one, quarter, year);
        let earlier_rows = sale_rows(address, quarter, year, earlier).to_multiset();
        sales_add_up(address, quarter, year, earlier);
        assert(earlier.push(one) =~= prices);
        one_more_sale_adds_its_row(address, quarter, year, earlier, one);
        sum_adds_a_row(argument, earlier_rows, row);
        values_with_a_row(argument, earlier_rows, row);
        assert forall|other: Row| #[trigger] rows.count(other) > 0 implies other.len() == 4
            && other[0] == Value::Integer(address) && other[2] == quarter && other[3] == year by {
            if other != row {
                assert(earlier_rows.count(other) > 0);
            }
        }
    }
}

/// Whether the address of the entry is one of the worker `owner`.
pub open spec fn is_entry_for(entry: PriceEntry, owner: int, worker_count: int) -> bool {
    &&& entry.quarter < 3
    &&& entry.address < key_count()
    &&& entry.address as int % worker_count == owner
}

/// Whether each entry is what its sales come to, for an address of the worker `owner`.
pub open spec fn are_entries_for(
    entries: Seq<PriceEntry>,
    prices: Seq<Seq<Option<i64>>>,
    owner: int,
    worker_count: int,
) -> bool {
    &&& prices.len() == entries.len()
    &&& forall|i: int|
        0 <= i < entries.len() ==> is_entry_for(#[trigger] entries[i], owner, worker_count)
            && is_entry_of(entries[i], prices[i])
}

/// Every sale of the entries is to an address of their worker.
pub proof fn sales_of_entries_are_for_their_worker(
    entries: Seq<PriceEntry>,
    prices: Seq<Seq<Option<i64>>>,
    quarters: Quarters,
    owner: int,
    worker_count: int,
)
    requires
        are_entries_for(entries, prices, owner, worker_count),
    ensures
        forall|row: Row| #[trigger]
            rows_of_entries(entries, prices, quarters).count(row) > 0 ==> row[0] is Integer && 0
                <= row[0]->Integer_0 && row[0]->Integer_0 % worker_count == owner,
    decreases entries.len(),
{
    if entries.len() > 0 {
        let (earlier, earlier_prices) = (entries.drop_last(), prices.drop_last());
        assert(are_entries_for(earlier, earlier_prices, owner, worker_count)) by {
            assert forall|i: int| 0 <= i < earlier.len() implies is_entry_for(
                #[trigger] earlier[i],
                owner,
                worker_count,
            ) && is_entry_of(earlier[i], earlier_prices[i]) by {
                assert(is_entry_for(entries[i], owner, worker_count));
            }
        }
        sales_of_entries_are_for_their_worker(earlier, earlier_prices, quarters, owner, worker_count);
        let last = entries.last();
        let address = last.address as int;
        let earlier_rows = rows_of_entries(earlier, earlier_prices, quarters);
        let last_rows = entry_rows(last, prices.last(), quarters);
        sales_add_up(address, quarters.values[last.quarter as int], quarters.year, prices.last());
        assert(is_entry_for(entries[entries.len() - 1], owner, worker_count));
        assert(rows_of_entries(entries, prices, quarters) == earlier_rows.add(last_rows));
        assert forall|row: Row| #[trigger]
            rows_of_entries(entries, prices, quarters).count(row) > 0 implies row[0] is Integer && 0
            <= row[0]->Integer_0 && row[0]->Integer_0 % worker_count == owner by {
            if earlier_rows.count(row) == 0 {
                assert(last_rows.count(row) > 0);
                assert(row[0] == Value::Integer(address));
            }
        }
    }
}

/// Sales of one kind to addresses of one worker.
pub struct SalesChunk {
    pub owner: usize,
    /// Which kind of sale these are, counted from 0.
    pub kind: usize,
    pub entries: Vec<PriceEntry>,
    /// The prices of the sales of each entry, in hundredths, where `None` is NULL.
    pub prices: Ghost<Seq<Seq<Option<i64>>>>,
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
        &&& are_entries_for(self.entries@, self.prices@, self.owner as int, worker_count)
    }
}

/// The sales of a chunk, as the plan has them.
pub open spec fn rows_in_chunk(quarters: Quarters) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_of_entries(chunk.entries@, chunk.prices@, quarters)
}

/// The same if the chunk has sales of `kind`, and otherwise nothing.
pub open spec fn rows_if_kind(chunk: SalesChunk, kind: int, quarters: Quarters) -> Rows {
    if chunk.kind == kind {
        rows_of_entries(chunk.entries@, chunk.prices@, quarters)
    } else {
        Multiset::empty()
    }
}

pub open spec fn rows_of_kind(kind: int, quarters: Quarters) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_if_kind(chunk, kind, quarters)
}

} // verus!
