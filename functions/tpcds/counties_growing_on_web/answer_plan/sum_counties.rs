//! The operator of the worker that has an address: it adds up the sales it gets by the county of
//! the address and the quarter, and at the end sends the sums of each of its counties. Before it
//! starts, it reads the addresses and checks that each of its own has its own key.

use super::address_counties::{AddressCounties, are_addresses_of, are_checked_addresses};
use super::county_groups::lives_in;
use super::county_names::{MAX_NAME_COUNT, are_different_names, bytes_of_names};
use super::county_sums::{CountySums, QuarterSum, is_sum_of, sales_of_group};
use super::sale_rows::{QuarterChoice, Quarters};
use super::sales_chunks::{
    PriceEntry, SalesChunk, are_entries_for, entry_rows, rows_if_kind, rows_of_entries,
    rows_of_kind, sales_of_entries_are_for_their_worker,
};
use super::worker_keys::is_key_of;
use arrow_array::RecordBatch;
use dispatch::{OperatorIO, Sender, Unary, UnaryError, UnaryResult, WorkStatus};
use sql_semantics::facts::arrivals::{sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::chain_after::AllSent;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, continue_history, is_proved, items_sent,
    items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sums of the counties that one worker has addresses of.
pub struct CountyPart {
    /// The names of the counties.
    pub names: Vec<Vec<u8>>,
    /// For each county, the sums of the three quarters in stores, and then those on the web.
    pub sums: Vec<QuarterSum>,
    /// The sales of each sum.
    pub groups: Ghost<Seq<Rows>>,
}

/// Where the sum of a county, a kind of sale and a quarter is.
pub open spec fn sum_place(number: int, kind: int, quarter: int) -> int {
    number * 6 + kind * 3 + quarter
}

impl CountyPart {
    pub open spec fn county_names(&self) -> Seq<Seq<u8>> {
        bytes_of_names(self.names@)
    }

    /// Whether the counties have different names, and each sum is what its sales come to.
    pub open spec fn is_summed(&self) -> bool {
        &&& are_different_names(self.county_names())
        &&& self.names.len() <= MAX_NAME_COUNT
        &&& self.sums.len() == self.names.len() * 6
        &&& self.groups@.len() == self.sums.len()
        &&& forall|i: int|
            0 <= i < self.sums.len() ==> is_sum_of(#[trigger] self.sums[i], self.groups@[i])
    }

    pub open spec fn has_name(&self, name: Seq<u8>) -> bool {
        exists|number: int|
            0 <= number < self.county_names().len() && #[trigger] self.county_names()[number]
                == name
    }

    pub open spec fn number_of(&self, name: Seq<u8>) -> int {
        choose|number: int|
            0 <= number < self.county_names().len() && #[trigger] self.county_names()[number]
                == name
    }

    /// The sales of one kind in one quarter to the county with `name`, which are none if the
    /// part does not have that county.
    pub open spec fn group_of(&self, name: Seq<u8>, kind: int, quarter: int) -> Rows {
        if self.has_name(name) {
            self.groups@[sum_place(self.number_of(name), kind, quarter)]
        } else {
            Multiset::empty()
        }
    }
}

/// The year and the quarters of one kind of sale: 0 is in stores, and 1 on the web.
pub open spec fn quarters_of_kind(store: Quarters, web: Quarters, kind: int) -> Quarters {
    if kind == 0 {
        store
    } else {
        web
    }
}

/// Whether a sale is to an address of the county with `name`, in `quarter`.
pub open spec fn is_in_county_and_quarter(addresses: Rows, name: Seq<u8>, quarter: Value) -> spec_fn(
    Row,
) -> bool {
    |sale: Row| lives_in(addresses, sale[0], Value::Text(name)) && sale[2] == quarter
}

/// The sales of one kind in the chunks.
pub open spec fn sales_of_kind(chunks: Seq<SalesChunk>, store: Quarters, web: Quarters, kind: int) -> Rows {
    rows_of_items(chunks, rows_of_kind(kind, quarters_of_kind(store, web, kind)))
}

/// Whether the part has, for every county, what the sales in the chunks to addresses of that
/// county come to.
pub open spec fn is_part_of(
    part: CountyPart,
    addresses: Rows,
    chunks: Seq<SalesChunk>,
    store: Quarters,
    web: Quarters,
) -> bool {
    &&& part.is_summed()
    &&& forall|name: Seq<u8>, kind: int, quarter: int|
        0 <= kind < 2 && 0 <= quarter < 3 ==> #[trigger] part.group_of(name, kind, quarter)
            == sales_of_kind(chunks, store, web, kind).filter(
            is_in_county_and_quarter(
                addresses,
                name,
                quarters_of_kind(store, web, kind).values[quarter],
            ),
        )
}

/// Takes in the sales to addresses of `worker`, and at the end sends the sums of its counties, if
/// it took any sales in. It only comes to the end if no address has a negative key, and each
/// address of the worker has its own key.
pub open spec fn sums_counties(
    addresses: Rows,
    store: Quarters,
    web: Quarters,
    worker: int,
    worker_count: int,
) -> OperatorDefinition<SalesChunk, CountyPart> {
    OperatorDefinition {
        accepts: |earlier: Seq<SalesChunk>, chunk: SalesChunk|
            chunk.owner == worker && chunk.kind < 2 && chunk.is_right(worker_count),
        allows: |history: Seq<Taken<SalesChunk, CountyPart>>, is_finished: bool|
            {
                let sent = items_sent(history);
                let taken = items_taken(history);
                &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).is_summed()
                &&& is_finished ==> {
                    &&& are_checked_addresses(addresses, worker, worker_count)
                    &&& if taken.len() == 0 {
                        sent.len() == 0
                    } else {
                        sent.len() == 1 && is_part_of(sent[0], addresses, taken, store, web)
                    }
                }
            },
    }
}

/// Whether each sale is to an address of `worker`.
pub open spec fn are_for_worker(sales: Rows, worker: int, worker_count: int) -> bool {
    forall|sale: Row| #[trigger]
        sales.count(sale) > 0 ==> sale[0] is Integer && is_key_of(
            sale[0]->Integer_0,
            worker,
            worker_count,
        )
}

/// Adds entries to the sums of their counties. Fails if a sum is too large.
fn add_entries(
    sums: &mut CountySums,
    counties: &AddressCounties,
    entries: &Vec<PriceEntry>,
    Ghost(prices): Ghost<Seq<Seq<Option<i64>>>>,
    worker_count: usize,
    sales: Ghost<Rows>,
    quarters: Ghost<Quarters>,
    worker: Ghost<int>,
) -> (result: Result<(), UnaryError>)
    requires
        worker_count > 0,
        old(sums).is_right(sales@, quarters@.values, counties.numbers(worker_count as int)),
        are_entries_for(entries@, prices, worker@, worker_count as int),
        quarters@.values[0] != quarters@.values[1],
        quarters@.values[0] != quarters@.values[2],
        quarters@.values[1] != quarters@.values[2],
    ensures
        result is Ok ==> final(sums).is_right(
            sales@.add(rows_of_entries(entries@, prices, quarters@)),
            quarters@.values,
            counties.numbers(worker_count as int),
        ),
{
    let ghost nothing = Multiset::<Row>::empty();
    let ghost number_of = counties.numbers(worker_count as int);
    proof {
        assert(rows_of_entries(entries@.take(0), prices.take(0), quarters@) =~= nothing);
        assert(sales@.add(nothing) =~= sales@);
    }
    for i in 0..entries.len()
        invariant
            worker_count > 0,
            number_of == counties.numbers(worker_count as int),
            are_entries_for(entries@, prices, worker@, worker_count as int),
            quarters@.values[0] != quarters@.values[1],
            quarters@.values[0] != quarters@.values[2],
            quarters@.values[1] != quarters@.values[2],
            sums.is_right(
                sales@.add(
                    rows_of_entries(entries@.take(i as int), prices.take(i as int), quarters@),
                ),
                quarters@.values,
                number_of,
            ),
    {
        let ghost earlier = rows_of_entries(
            entries@.take(i as int),
            prices.take(i as int),
            quarters@,
        );
        let ghost one = entry_rows(entries@[i as int], prices[i as int], quarters@);
        proof {
            assert(entries@.take(i + 1).drop_last() =~= entries@.take(i as int));
            assert(prices.take(i + 1).drop_last() =~= prices.take(i as int));
            assert(rows_of_entries(entries@.take(i + 1), prices.take(i + 1), quarters@)
                == earlier.add(one));
            assert(sales@.add(earlier.add(one)) =~= sales@.add(earlier).add(one));
        }
        let entry = entries[i];
        let number = counties.find(entry.address, worker_count);
        sums.add(
            entry,
            Ghost(prices[i as int]),
            number,
            Ghost(sales@.add(earlier)),
            quarters,
            Ghost(number_of),
        )?;
    }
    proof {
        assert(entries@.take(entries@.len() as int) =~= entries@);
        assert(prices.take(entries@.len() as int) =~= prices);
    }
    Ok(())
}

/// The sales that the sum at place `i` of a part is of.
pub open spec fn group_at(
    store_sales: Rows,
    web_sales: Rows,
    store: Quarters,
    web: Quarters,
    number_of: spec_fn(int) -> Option<int>,
    i: int,
) -> Rows {
    let kind = (i % 6) / 3;
    sales_of_group(
        if kind == 0 {
            store_sales
        } else {
            web_sales
        },
        number_of,
        i / 6,
        quarters_of_kind(store, web, kind).values[i % 3],
    )
}

/// The sums of the first `count` counties, in the order of a part.
fn list_sums(store_sums: &CountySums, web_sums: &CountySums, count: usize) -> (sums: Vec<QuarterSum>)
    requires
        count <= MAX_NAME_COUNT,
    ensures
        sums.len() == count * 6,
        forall|number: int, quarter: int|
            0 <= number < count && 0 <= quarter < 3 ==> sums[#[trigger] sum_place(
                number,
                0,
                quarter,
            )] == store_sums.sum_at(number, quarter),
        forall|number: int, quarter: int|
            0 <= number < count && 0 <= quarter < 3 ==> sums[#[trigger] sum_place(
                number,
                1,
                quarter,
            )] == web_sums.sum_at(number, quarter),
{
    let mut sums: Vec<QuarterSum> = Vec::with_capacity(count * 6);
    for number in 0..count
        invariant
            count <= MAX_NAME_COUNT,
            sums.len() == number * 6,
            forall|other: int, quarter: int|
                0 <= other < number && 0 <= quarter < 3 ==> sums[#[trigger] sum_place(
                    other,
                    0,
                    quarter,
                )] == store_sums.sum_at(other, quarter),
            forall|other: int, quarter: int|
                0 <= other < number && 0 <= quarter < 3 ==> sums[#[trigger] sum_place(
                    other,
                    1,
                    quarter,
                )] == web_sums.sum_at(other, quarter),
    {
        let ghost earlier = sums@;
        sums.push(store_sums.find(number, 0));
        sums.push(store_sums.find(number, 1));
        sums.push(store_sums.find(number, 2));
        sums.push(web_sums.find(number, 0));
        sums.push(web_sums.find(number, 1));
        sums.push(web_sums.find(number, 2));
        proof {
            assert forall|other: int, quarter: int|
                0 <= other < number + 1 && 0 <= quarter < 3 implies sums[#[trigger] sum_place(
                other,
                0,
                quarter,
            )] == store_sums.sum_at(other, quarter) by {
                if other < number {
                    assert(sums[sum_place(other, 0, quarter)] == earlier[sum_place(
                        other,
                        0,
                        quarter,
                    )]);
                } else {
                    assert(quarter == 0 || quarter == 1 || quarter == 2);
                }
            }
            assert forall|other: int, quarter: int|
                0 <= other < number + 1 && 0 <= quarter < 3 implies sums[#[trigger] sum_place(
                other,
                1,
                quarter,
            )] == web_sums.sum_at(other, quarter) by {
                if other < number {
                    assert(sums[sum_place(other, 1, quarter)] == earlier[sum_place(
                        other,
                        1,
                        quarter,
                    )]);
                } else {
                    assert(quarter == 0 || quarter == 1 || quarter == 2);
                }
            }
        }
    }
    sums
}

/// The operator that adds up the sales to the addresses of one worker by county and quarter.
pub struct SumCounties {
    worker: usize,
    worker_count: usize,
    /// `None` if the addresses could not be read, and once the sums are sent.
    counties: Option<AddressCounties>,
    /// Why the addresses could not be read, until the operator fails with it.
    failure: Option<UnaryError>,
    store_sums: CountySums,
    web_sums: CountySums,
    /// Whether a chunk was taken in.
    has_taken: bool,
    is_sent: bool,
    store: Ghost<Quarters>,
    web: Ghost<Quarters>,
    addresses: Ghost<Rows>,
    history: Ghost<Seq<Taken<SalesChunk, CountyPart>>>,
}

/// Whether the three quarters are different ones.
pub open spec fn are_different_quarters(quarters: Quarters) -> bool {
    &&& quarters.values[0] != quarters.values[1]
    &&& quarters.values[0] != quarters.values[2]
    &&& quarters.values[1] != quarters.values[2]
}

impl SumCounties {
    /// Reads the addresses, and starts without sales.
    pub fn create(
        address_batches: AllSent<RecordBatch>,
        store: QuarterChoice,
        web: QuarterChoice,
        worker: usize,
        worker_count: usize,
        addresses: Ghost<Rows>,
    ) -> (operator: Self)
        requires
            worker < worker_count,
            are_addresses_of(address_batches@, addresses@),
        ensures
            operator.invariant(),
            operator.definition() == sums_counties(
                addresses@,
                store.quarters(),
                web.quarters(),
                worker as int,
                worker_count as int,
            ),
            operator.history() == Seq::<Taken<SalesChunk, CountyPart>>::empty(),
    {
        let checked = if store.has_different_quarters() && web.has_different_quarters() {
            AddressCounties::check(address_batches.as_slice(), worker, worker_count)
        } else {
            Err(create_error("the quarters whose sums are read are not three different ones"))
        };
        let (counties, failure) = match checked {
            Ok(counties) => (Some(counties), None),
            Err(error) => (None, Some(error)),
        };
        let ghost number_of = if counties is Some {
            counties->Some_0.numbers(worker_count as int)
        } else {
            |key: int| None::<int>
        };
        let operator = SumCounties {
            worker,
            worker_count,
            counties,
            failure,
            store_sums: CountySums::new(Ghost(store.quarters().values), Ghost(number_of)),
            web_sums: CountySums::new(Ghost(web.quarters().values), Ghost(number_of)),
            has_taken: false,
            is_sent: false,
            store: Ghost(store.quarters()),
            web: Ghost(web.quarters()),
            addresses,
            history: Ghost(Seq::empty()),
        };
        proof {
            let nothing = Seq::<SalesChunk>::empty();
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= nothing);
            assert(sales_of_kind(nothing, store.quarters(), web.quarters(), 0) =~= Multiset::empty());
            assert(sales_of_kind(nothing, store.quarters(), web.quarters(), 1) =~= Multiset::empty());
        }
        operator
    }

    spec fn own_definition(&self) -> OperatorDefinition<SalesChunk, CountyPart> {
        sums_counties(
            self.addresses@,
            self.store@,
            self.web@,
            self.worker as int,
            self.worker_count as int,
        )
    }

    spec fn sales(&self, kind: int) -> Rows {
        sales_of_kind(items_taken(self.history@), self.store@, self.web@, kind)
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.own_definition().allows)(self.history@, false),
    {
    }
}

impl operator::UnarySpecImpl<SalesChunk, CountyPart> for SumCounties {
    closed spec fn definition(&self) -> OperatorDefinition<SalesChunk, CountyPart> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        let (worker, count) = (self.worker as int, self.worker_count as int);
        &&& self.worker < self.worker_count
        &&& self.has_taken == (self.history@.len() > 0)
        &&& self.has_taken == (items_taken(self.history@).len() > 0)
        &&& if self.is_sent {
            (self.own_definition().allows)(self.history@, true)
        } else {
            &&& sent == Seq::<CountyPart>::empty()
            &&& self.counties matches Some(counties) ==> {
                &&& counties.is_right(self.addresses@, worker, count)
                &&& are_checked_addresses(self.addresses@, worker, count)
                &&& are_different_quarters(self.store@)
                &&& are_different_quarters(self.web@)
                &&& self.store_sums.is_right(self.sales(0), self.store@.values, counties.numbers(count))
                &&& self.web_sums.is_right(self.sales(1), self.web@.values, counties.numbers(count))
                &&& are_for_worker(self.sales(0), worker, count)
                &&& are_for_worker(self.sales(1), worker, count)
            }
        }
    }

    closed spec fn history(&self) -> Seq<Taken<SalesChunk, CountyPart>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

/// The sales of a chunk are to addresses of its worker.
proof fn chunk_is_for_its_worker(chunk: SalesChunk, kind: int, quarters: Quarters, worker_count: int)
    requires
        chunk.is_right(worker_count),
    ensures
        are_for_worker(rows_if_kind(chunk, kind, quarters), chunk.owner as int, worker_count),
{
    sales_of_entries_are_for_their_worker(
        chunk.entries@,
        chunk.prices@,
        quarters,
        chunk.owner as int,
        worker_count,
    );
}

/// The sums of the counties of a worker are a part of the sales that the worker took in.
proof fn sums_are_a_part(
    part: CountyPart,
    counties: AddressCounties,
    addresses: Rows,
    chunks: Seq<SalesChunk>,
    store: Quarters,
    web: Quarters,
    worker: int,
    worker_count: int,
)
    requires
        counties.is_right(addresses, worker, worker_count),
        part.county_names() == counties.names(),
        part.is_summed(),
        part.groups@ == Seq::new(
            part.sums.len() as nat,
            |i: int|
                group_at(
                    sales_of_kind(chunks, store, web, 0),
                    sales_of_kind(chunks, store, web, 1),
                    store,
                    web,
                    counties.numbers(worker_count),
                    i,
                ),
        ),
        are_for_worker(sales_of_kind(chunks, store, web, 0), worker, worker_count),
        are_for_worker(sales_of_kind(chunks, store, web, 1), worker, worker_count),
    ensures
        is_part_of(part, addresses, chunks, store, web),
{
    let names = part.county_names();
    assert forall|name: Seq<u8>, kind: int, quarter: int|
        0 <= kind < 2 && 0 <= quarter < 3 implies #[trigger] part.group_of(name, kind, quarter)
        == sales_of_kind(chunks, store, web, kind).filter(
        is_in_county_and_quarter(addresses, name, quarters_of_kind(store, web, kind).values[quarter]),
    ) by {
        let sales = sales_of_kind(chunks, store, web, kind);
        let value = quarters_of_kind(store, web, kind).values[quarter];
        let wanted = sales.filter(is_in_county_and_quarter(addresses, name, value));
        let group = part.group_of(name, kind, quarter);
        let number_of = counties.numbers(worker_count);
        if part.has_name(name) {
            let number = part.number_of(name);
            let i = sum_place(number, kind, quarter);
            assert(0 <= i < part.sums.len());
            assert(i / 6 == number && (i % 6) / 3 == kind && i % 3 == quarter);
            assert(group == sales_of_group(sales, number_of, number, value));
        }
        assert forall|sale: Row| group.count(sale) == wanted.count(sale) by {
            if sales.count(sale) > 0 {
                let key = sale[0]->Integer_0;
                assert(sale[0] == Value::Integer(key));
                counties.address_lives_in_its_county(addresses, worker, worker_count, key, name);
                if part.has_name(name) {
                    let number = part.number_of(name);
                    if let Some(found) = number_of(key) {
                        if names[found] == name && found != number {
                            assert(names[found] != names[number]);
                        }
                    }
                } else {
                    if let Some(found) = number_of(key) {
                        if names[found] == name {
                            assert(part.has_name(name));
                        }
                    }
                }
            }
        }
        assert(group =~= wanted);
    }
}

impl Unary<SalesChunk, CountyPart> for SumCounties {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        chunk: SalesChunk,
        sender: &mut dyn Sender<CountyPart>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        let ghost (store, web) = (self.store@, self.web@);
        let ghost worker = self.worker as int;
        let ghost (store_sales, web_sales) = (self.sales(0), self.sales(1));
        proof {
            taking_in_goes_on(before.history@, chunk);
            assert(taken.push(chunk).drop_last() =~= taken);
        }
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(counties) = &self.counties else {
            return Err(create_error("the addresses could not be read"));
        };
        if chunk.kind == 0 {
            add_entries(
                &mut self.store_sums,
                counties,
                &chunk.entries,
                chunk.prices,
                self.worker_count,
                Ghost(store_sales),
                Ghost(store),
                Ghost(worker),
            )?;
        } else {
            add_entries(
                &mut self.web_sums,
                counties,
                &chunk.entries,
                chunk.prices,
                self.worker_count,
                Ghost(web_sales),
                Ghost(web),
                Ghost(worker),
            )?;
        }
        self.has_taken = true;
        self.history = Ghost(before.history@.push(Taken { item: chunk, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
            let more = taken.push(chunk);
            let count = self.worker_count as int;
            assert(sales_of_kind(more, store, web, 0) == store_sales.add(
                rows_if_kind(chunk, 0, store),
            ));
            assert(sales_of_kind(more, store, web, 1) == web_sales.add(rows_if_kind(chunk, 1, web)));
            assert(store_sales.add(Multiset::empty()) =~= store_sales);
            assert(web_sales.add(Multiset::empty()) =~= web_sales);
            chunk_is_for_its_worker(chunk, 0, store, count);
            chunk_is_for_its_worker(chunk, 1, web, count);
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<CountyPart>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the sums of the counties.
    fn finish(&mut self, sender: &mut dyn Sender<CountyPart>) -> (result: UnaryResult<bool>)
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
        let ghost taken = items_taken(self.history@);
        let ghost (store, web) = (self.store@, self.web@);
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let Some(counties) = self.counties.take() else {
            return Err(create_error("the addresses could not be read"));
        };
        if !self.has_taken {
            self.is_sent = true;
            return Ok(true);
        }
        let ghost known = counties;
        let ghost number_of = counties.numbers(worker_count);
        let names = counties.take_names(self.addresses, Ghost(worker), Ghost(worker_count));
        let sums = list_sums(&self.store_sums, &self.web_sums, names.len());
        let ghost groups = Seq::new(
            sums.len() as nat,
            |i: int| group_at(self.sales(0), self.sales(1), store, web, number_of, i),
        );
        let part = CountyPart { names, sums, groups: Ghost(groups) };
        let ghost sent_part = part;
        proof {
            assert forall|i: int| 0 <= i < part.sums.len() implies is_sum_of(
                #[trigger] part.sums[i],
                part.groups@[i],
            ) by {
                let (number, kind, quarter) = (i / 6, (i % 6) / 3, i % 3);
                assert(i == sum_place(number, kind, quarter));
                assert(0 <= number < part.names.len() && 0 <= quarter < 3);
                if kind == 0 {
                    assert(part.sums[sum_place(number, 0, quarter)] == self.store_sums.sum_at(
                        number,
                        quarter,
                    ));
                } else {
                    assert(kind == 1);
                    assert(part.sums[sum_place(number, 1, quarter)] == self.web_sums.sum_at(
                        number,
                        quarter,
                    ));
                }
            }
            sums_are_a_part(
                part,
                known,
                self.addresses@,
                taken,
                store,
                web,
                worker,
                worker_count,
            );
        }
        sender.send(part)?;
        self.is_sent = true;
        self.history = Ghost(continue_history(before.history@, seq![sent_part]));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= seq![sent_part]);
            sending_goes_on(before.history@, seq![sent_part]);
            assert(Seq::<CountyPart>::empty() + seq![sent_part] =~= seq![sent_part]);
        }
        Ok(true)
    }
}

pub proof fn sum_counties_is_proved()
    ensures
        is_proved::<SalesChunk, CountyPart, SumCounties>(),
{
    assert forall|operator: SumCounties|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

} // verus!
