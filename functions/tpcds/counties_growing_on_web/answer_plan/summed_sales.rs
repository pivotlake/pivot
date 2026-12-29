//! Why the rows that the merging operator sends are those that the plan sorts. The sales that
//! the workers send to each other are those on a date in a quarter whose sum is read, with the
//! key of an address. The worker of an address adds them up by county, and the merging operator
//! adds up what the workers have for a county. For a county and a quarter, that is what the plan
//! has: its other sales are in another quarter, or to no address of the county.

use super::address_counties::{are_all_checked, are_checked_addresses, is_checked_address};
use super::county_groups::{
    are_address_rows, are_county_sale_rows, are_names_of, have_different_keys, in_quarter,
    is_number, lives_in, sales_in_county, sum_of_prices, sum_row, sums_by_county,
    sums_of_one_quarter,
};
use super::county_sums::{QuarterSum, is_sum_of};
use super::county_tail::{
    CountyTotals, QuarterTotal, are_county_names, are_sums_of_counties, growing_counties,
    growing_counties_by_key, is_growing, quarter_total, ratios_of, sums_of_quarter,
};
use super::keyed_rows::{optional_rows, same_optional_rows};
use super::merge_counties::{
    are_merged, group_in, growing_rows, is_growing_county, merges_counties, ratio_types,
    ratios_of_county, total_of_sum, totals_of_sums, unknown_county_has_no_sales,
};
use super::plan_values::PlanValues;
use super::row_facts::{one_or_none, rows_with_key};
use super::sale_rows::{
    QuarterChoice, Quarters, are_date_rows, are_sale_rows, is_in_one_of, sales_in_quarters,
    sales_in_quarters_are_sales,
};
use super::chain_facts::{items_of_two_chains_are_alike, rows_of_two_chains_of_items};
use super::sales_chunks::{SalesChunk, rows_in_chunk, rows_of_kind};
use super::send_sales::is_for_an_address;
use super::sent_sales::{are_chunks_of_kind, chunks_have_one_kind, is_chunk_of};
use super::sum_counties::{
    CountyPart, is_in_county_and_quarter, is_part_of, quarters_of_kind, sales_of_kind, sum_place,
    sums_counties,
};
use super::worker_keys::is_key_of;
use sql_semantics::facts::arrivals::{all_items_arrive, rows_in_order_are_all_rows};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, rows_of_items, rows_of_lists,
    rows_of_one_item, same_rows_of_each,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::{
    have_types, one_worker_can_send, operator_can_send, operators_can_send,
};
use sql_semantics::pipeline::channels::{
    WorkerIdOutputSpec, arrives_at_its_worker, is_merged_from,
};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, all_rows, items_sent, items_taken,
};
use sql_semantics::query::{arrive_in_order, rows_of_workers};
use sql_semantics::sql::aggregate::evaluate_aggregates;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use vstd::arithmetic::div_mod::lemma_mod_pos_bound;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the summing operator of each worker does.
pub open spec fn summing(addresses: Rows, store: Quarters, web: Quarters, worker_count: nat) -> Seq<
    OperatorDefinition<SalesChunk, CountyPart>,
> {
    Seq::new(
        worker_count,
        |w: int| sums_counties(addresses, store, web, w, worker_count as int),
    )
}

/// The sales that the workers send to each other: those of one kind on a date in a quarter
/// whose sum is read, with the key of an address.
pub open spec fn sent_sales(sales: Rows, dates: Rows, choice: QuarterChoice) -> Rows {
    sales_in_quarters(sales, choice.read_dates(dates)).filter(is_for_an_address())
}

/// Every part that a worker sends has its sums.
pub proof fn sent_parts_are_summed(
    addresses: Rows,
    store: Quarters,
    web: Quarters,
    received: Seq<Seq<SalesChunk>>,
    parts: Seq<Seq<CountyPart>>,
    is_finished: bool,
)
    requires
        operators_can_send(
            summing(addresses, store, web, received.len()),
            received,
            parts,
            is_finished,
        ),
    ensures
        forall|w: int, i: int|
            0 <= w < parts.len() && 0 <= i < parts[w].len() ==> (#[trigger] parts[w][i]).is_summed(),
{
    assert forall|w: int, i: int| 0 <= w < parts.len() && 0 <= i < parts[w].len() implies (
    #[trigger] parts[w][i]).is_summed() by {
        let definition = summing(addresses, store, web, received.len())[w];
        assert(operator_can_send(definition, received[w], parts[w], is_finished));
    }
}

/// Two addresses with the same key are one address, which is there once.
proof fn addresses_with_one_key_are_one(addresses: Rows, worker_count: int, address: Row, other: Row)
    requires
        worker_count > 0,
        forall|w: int|
            0 <= w < worker_count ==> are_checked_addresses(addresses, w, worker_count),
        addresses.count(address) > 0,
        addresses.count(other) > 0,
        address[0] is Integer,
        other[0] == address[0],
    ensures
        other == address,
        addresses.count(address) == 1,
{
    let key = address[0]->Integer_0;
    assert(are_checked_addresses(addresses, 0, worker_count));
    assert(is_checked_address(address));
    let worker = key % worker_count;
    lemma_mod_pos_bound(key, worker_count);
    assert(are_checked_addresses(addresses, worker, worker_count));
    assert(is_key_of(key, worker, worker_count));
    let with_key = rows_with_key(addresses, 0)(key);
    assert(with_key.len() <= 1);
    assert(address[0] == Value::Integer(key));
    assert(with_key.count(address) == addresses.count(address));
    assert(with_key.count(other) == addresses.count(other));
    let rest = with_key.remove(address);
    assert(with_key =~= rest.insert(address));
    assert(rest.len() == 0);
    assert(rest.count(address) <= rest.len());
    assert(rest.count(other) <= rest.len());
}

/// Once every worker has finished, no address has a negative key, and each has its own.
pub proof fn finished_workers_checked_the_addresses(
    addresses: Rows,
    store: Quarters,
    web: Quarters,
    received: Seq<Seq<SalesChunk>>,
    parts: Seq<Seq<CountyPart>>,
)
    requires
        received.len() > 0,
        operators_can_send(summing(addresses, store, web, received.len()), received, parts, true),
    ensures
        are_all_checked(addresses),
        are_address_rows(addresses),
        have_different_keys(addresses),
{
    let count = received.len() as int;
    assert forall|w: int| 0 <= w < count implies are_checked_addresses(addresses, w, count) by {
        let definition = summing(addresses, store, web, received.len())[w];
        assert(operator_can_send(definition, received[w], parts[w], true));
    }
    assert(are_checked_addresses(addresses, 0, count));
    assert forall|address: Row| #[trigger] addresses.count(address) > 0 implies address.len() == 2
        && (address[0] is Integer || address[0] is Null) by {
        assert(is_checked_address(address));
    }
    assert forall|address: Row| #[trigger]
        addresses.count(address) > 0 && address[0] is Integer implies addresses.count(address)
        == 1 by {
        addresses_with_one_key_are_one(addresses, count, address, address);
    }
    assert forall|address: Row, other: Row|
        #![trigger addresses.count(address), addresses.count(other)]
        addresses.count(address) > 0 && addresses.count(other) > 0 && address[0] is Integer
            && other[0] == address[0] implies other == address by {
        addresses_with_one_key_are_one(addresses, count, address, other);
    }
}

/// What the workers have for a county, a kind of sale and a quarter is what the chunks have of
/// it, once all chunks arrived and every worker has finished.
pub proof fn parts_have_the_sales_of_a_county(
    addresses: Rows,
    store: Quarters,
    web: Quarters,
    chunks: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    parts: Seq<Seq<CountyPart>>,
    name: Seq<u8>,
    kind: int,
    quarter: int,
)
    requires
        arrives_at_its_worker(chunks, received, true),
        forall|i: int|
            0 <= i < chunks.flatten_alt().len() ==> (#[trigger] chunks.flatten_alt()[i]).is_right(
                chunks.len() as int,
            ),
        operators_can_send(summing(addresses, store, web, received.len()), received, parts, true),
        0 <= kind < 2,
        0 <= quarter < 3,
    ensures
        rows_of_items(parts.flatten_alt(), group_in(name, kind, quarter)) == sales_of_kind(
            chunks.flatten_alt(),
            store,
            web,
            kind,
        ).filter(
            is_in_county_and_quarter(
                addresses,
                name,
                quarters_of_kind(store, web, kind).values[quarter],
            ),
        ),
{
    let quarters = quarters_of_kind(store, web, kind);
    let group = group_in(name, kind, quarter);
    let sales_of = rows_of_kind(kind, quarters);
    let is_wanted = is_in_county_and_quarter(addresses, name, quarters.values[quarter]);
    let sales_of_list = |items: Seq<SalesChunk>| rows_of_items(items, sales_of);
    let wanted_of_list = |item: Seq<SalesChunk>| sales_of_list(item).filter(is_wanted);
    let groups_of_list = |items: Seq<CountyPart>| rows_of_items(items, group);
    let nothing = Multiset::<Row>::empty();
    assert forall|w: int| 0 <= w < parts.len() implies groups_of_list(#[trigger] parts[w])
        == wanted_of_list(received[w]) by {
        let definition = summing(addresses, store, web, received.len())[w];
        assert(operator_can_send(definition, received[w], parts[w], true));
        let history = choose|history: Seq<Taken<SalesChunk, CountyPart>>|
            {
                &&& #[trigger] (definition.allows)(history, true)
                &&& items_taken(history) == received[w]
                &&& items_sent(history) == parts[w]
            };
        if received[w].len() == 0 {
            assert(parts[w].len() == 0);
            assert(groups_of_list(parts[w]) =~= nothing);
            assert(sales_of_list(received[w]) =~= nothing);
            assert(wanted_of_list(received[w]) =~= nothing);
        } else {
            let part = parts[w][0];
            assert(parts[w] =~= seq![part]);
            rows_of_one_item(part, group);
            assert(is_part_of(part, addresses, received[w], store, web));
            assert(part.group_of(name, kind, quarter) == sales_of_kind(
                received[w],
                store,
                web,
                kind,
            ).filter(is_wanted));
        }
    }
    same_rows_of_each(parts, groups_of_list, received, wanted_of_list);
    rows_of_lists(parts, group);
    filtering_each_item_filters_all(received, sales_of_list, is_wanted);
    rows_of_lists(received, sales_of);
    assert forall|i: int| 0 <= i < chunks.flatten_alt().len() implies 0 <= (
    #[trigger] chunks.flatten_alt()[i]).worker() < chunks.len() by {
        assert(chunks.flatten_alt()[i].is_right(chunks.len() as int));
    }
    all_items_arrive(chunks, received);
    let (all, all_received) = (chunks.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, sales_of);
    fewer_items_have_fewer_rows(all_received, all, sales_of);
    assert(rows_of_items(all, sales_of) =~= rows_of_items(all_received, sales_of));
}

/// The batches that the merging operator sends have the columns of the answer.
pub proof fn merged_batches_have_types(
    constants: Row,
    worker: int,
    parts: Seq<Seq<CountyPart>>,
    merged: Seq<Seq<RecordBatch>>,
    is_finished: bool,
)
    requires
        one_worker_can_send(merges_counties(constants), worker, parts, merged, is_finished),
    ensures
        have_types(merged, ratio_types()),
{
}

/// The names and the sums of counties for which the merging operator sent its rows. They are
/// those of all parts.
pub proof fn find_merged_sums(
    constants: Row,
    worker: int,
    parts: Seq<Seq<CountyPart>>,
    merged: Seq<Seq<RecordBatch>>,
) -> (found: (Seq<Seq<u8>>, Seq<QuarterSum>))
    requires
        one_worker_can_send(merges_counties(constants), worker, parts, merged, true),
    ensures
        are_merged(found.0, found.1, parts.flatten_alt()),
        rows_of_workers(merged) == growing_rows(found.0, found.1, constants),
{
    let all = parts.flatten_alt();
    let definition = merges_counties(constants);
    let (taken, sources) = choose|taken: Seq<CountyPart>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(taken, parts, sources, true)
            &&& operator_can_send(definition, taken, merged[worker], true)
        };
    merged_items_are_those_of_all_lists(taken, parts, sources, true);
    let history = choose|history: Seq<Taken<CountyPart, RecordBatch>>|
        {
            &&& #[trigger] (definition.allows)(history, true)
            &&& items_taken(history) == taken
            &&& items_sent(history) == merged[worker]
        };
    let (names, sums) = choose|names: Seq<Seq<u8>>, sums: Seq<QuarterSum>|
        #[trigger] are_merged(names, sums, taken) && all_rows(merged[worker]).to_multiset()
            == growing_rows(names, sums, constants);
    assert forall|p: int, name: Seq<u8>|
        0 <= p < all.len() && #[trigger] all[p].has_name(name) implies names.contains(name) by {
        let part = all[p];
        assert(all.to_multiset().contains(part));
        assert(taken.to_multiset().contains(part));
        let t = taken.index_of(part);
        assert(taken[t].has_name(name));
    }
    assert forall|number: int, kind: int, quarter: int|
        0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 implies is_sum_of(
        sums[#[trigger] sum_place(number, kind, quarter)],
        rows_of_items(all, group_in(names[number], kind, quarter)),
    ) by {
        let group = group_in(names[number], kind, quarter);
        fewer_items_have_fewer_rows(taken, all, group);
        fewer_items_have_fewer_rows(all, taken, group);
        assert(rows_of_items(taken, group) =~= rows_of_items(all, group));
    }
    let output = all_rows(merged[worker]);
    assert forall|other: int| 0 <= other < merged.len() && other != worker implies all_rows(
        #[trigger] merged[other],
    ).len() == 0 by {
        assert(merged[other] =~= Seq::empty());
        assert(all_rows(merged[other]) =~= Seq::empty());
    }
    assert(arrive_in_order(merged, output));
    rows_in_order_are_all_rows(merged, output);
    (names, sums)
}

/// The sales that the plan has for a county with a name in a quarter whose sum is read are
/// those of the sales which the workers send to each other. The other sales of the plan are in
/// another quarter, or have no address.
pub proof fn sales_of_a_county_are_sent(
    addresses: Rows,
    sales: Rows,
    dates: Rows,
    choice: QuarterChoice,
    name: Seq<u8>,
    quarter: int,
)
    requires
        are_all_checked(addresses),
        are_sale_rows(sales),
        are_date_rows(dates),
        0 <= quarter < 3,
    ensures
        sales_in_county(
            addresses,
            sales_in_quarters(sales, choice.allowed_dates(dates)),
            Value::Text(name),
            choice.read_values()[quarter],
            choice.year_value(),
        ) == sent_sales(sales, dates, choice).filter(
            is_in_county_and_quarter(addresses, name, choice.read_values()[quarter]),
        ),
{
    let county = Value::Text(name);
    let wanted_quarter = choice.read_values()[quarter];
    let year = choice.year_value();
    let (read_dates, other_dates) = (choice.read_dates(dates), choice.other_dates(dates));
    let read = sales_in_quarters(sales, read_dates);
    let other = sales_in_quarters(sales, other_dates);
    let is_in_county = |sale: Row|
        lives_in(addresses, sale[0], county) && is_number(sale[2], wanted_quarter) && is_number(
            sale[3],
            year,
        );
    let is_wanted = is_in_county_and_quarter(addresses, name, wanted_quarter);
    choice.sales_are_read_or_other(sales, dates);
    choice.read_dates_are_known(dates);
    sales_in_quarters_are_sales(sales, read_dates);
    sales_in_quarters_are_sales(sales, other_dates);
    assert(wanted_quarter is Integer);
    assert forall|sale: Row| #[trigger] other.count(sale) > 0 implies !is_in_county(sale) by {
        let date = choose|date: Row| #[trigger]
            other_dates.count(date) > 0 && sale[2] == date[1] && sale[3] == date[2];
        assert(!is_in_one_of(choice.read_values())(date));
        assert(date[1] != choice.read_values()[quarter]);
    }
    assert forall|sale: Row| #[trigger] read.count(sale) > 0 implies is_in_county(sale) == (
    is_for_an_address()(sale) && is_wanted(sale)) by {
        let date = choose|date: Row| #[trigger]
            read_dates.count(date) > 0 && sale[2] == date[1] && sale[3] == date[2];
        assert(date[2] is Integer && date[2] == choice.quarters().year);
        if lives_in(addresses, sale[0], county) {
            assert(is_checked_address(seq![sale[0], county]));
        }
    }
    assert(read.add(other).filter(is_in_county) =~= read.filter(is_for_an_address()).filter(
        is_wanted,
    ));
}

/// What the plan has for one kind of sale in one quarter of a county.
pub open spec fn total_in_county(
    addresses: Rows,
    sales: Rows,
    county: Value,
    quarter: Value,
    year: Value,
) -> QuarterTotal {
    let found = sales_in_county(addresses, sales, county, quarter, year);
    QuarterTotal {
        has_sales: found.len() > 0,
        total: evaluate_aggregates(sum_of_prices(), found)[0],
    }
}

/// The six sums that the plan has for a county, given the sales of each kind that it adds up.
pub open spec fn totals_in_county(
    addresses: Rows,
    store_sales: Rows,
    web_sales: Rows,
    constants: Row,
    county: Value,
) -> CountyTotals {
    let year = constants[0];
    CountyTotals {
        store: seq![
            total_in_county(addresses, store_sales, county, constants[7], year),
            total_in_county(addresses, store_sales, county, constants[8], year),
            total_in_county(addresses, store_sales, county, constants[15], year),
        ],
        web: seq![
            total_in_county(addresses, web_sales, county, constants[9], year),
            total_in_county(addresses, web_sales, county, constants[10], year),
            total_in_county(addresses, web_sales, county, constants[16], year),
        ],
    }
}

/// The rows of sums that the plan reads for one quarter are those of the counties with `names`,
/// if `totals` has for each what the plan has for it.
proof fn sums_of_a_quarter_are_totals(
    addresses: Rows,
    sales: Rows,
    names: Seq<Value>,
    totals: spec_fn(int) -> CountyTotals,
    kind: int,
    quarter: int,
    year: Value,
    quarter_value: Value,
)
    requires
        are_address_rows(addresses),
        have_different_keys(addresses),
        are_county_sale_rows(sales),
        are_names_of(names, addresses),
        quarter_value is Integer,
        year is Integer || year is Null,
        forall|county: int|
            0 <= county < names.len() ==> quarter_total(#[trigger] totals(county), kind, quarter)
                == total_in_county(addresses, sales, names[county], quarter_value, year),
    ensures
        filter_of_sums(addresses, sales, year, quarter_value) == sums_of_quarter(
            names,
            totals,
            kind,
            quarter,
            year,
            quarter_value,
        ),
{
    sums_of_one_quarter(addresses, sales, names, quarter_value, year);
    same_optional_rows(
        names.len() as nat,
        |county: int|
            sales_in_county(addresses, sales, names[county], quarter_value, year).len() > 0,
        |county: int|
            sum_row(
                names[county],
                quarter_value,
                year,
                sales_in_county(addresses, sales, names[county], quarter_value, year),
            ),
        |county: int| quarter_total(totals(county), kind, quarter).has_sales,
        |county: int|
            seq![
                names[county],
                quarter_value,
                year,
                quarter_total(totals(county), kind, quarter).total,
            ],
    );
}

/// The rows of sums of one kind of sale that the plan reads for one quarter.
pub open spec fn filter_of_sums(addresses: Rows, sales: Rows, year: Value, quarter: Value) -> Rows {
    sql_semantics::sql::operator::filter(
        sums_by_county(addresses, sales),
        in_quarter(year, quarter),
    )
}

/// What the plan has for a county with a name in a quarter whose sum is read is the sum of the
/// sales that the workers have for it.
proof fn total_of_a_known_county(
    addresses: Rows,
    sales: Rows,
    dates: Rows,
    choice: QuarterChoice,
    name: Seq<u8>,
    quarter: int,
    quarter_sum: QuarterSum,
)
    requires
        are_all_checked(addresses),
        are_sale_rows(sales),
        are_date_rows(dates),
        0 <= quarter < 3,
        is_sum_of(
            quarter_sum,
            sent_sales(sales, dates, choice).filter(
                is_in_county_and_quarter(addresses, name, choice.read_values()[quarter]),
            ),
        ),
    ensures
        total_in_county(
            addresses,
            sales_in_quarters(sales, choice.allowed_dates(dates)),
            Value::Text(name),
            choice.read_values()[quarter],
            choice.year_value(),
        ) == total_of_sum(quarter_sum),
{
    sales_of_a_county_are_sent(addresses, sales, dates, choice, name, quarter);
    let found = sales_in_county(
        addresses,
        sales_in_quarters(sales, choice.allowed_dates(dates)),
        Value::Text(name),
        choice.read_values()[quarter],
        choice.year_value(),
    );
    assert(evaluate_aggregates(sum_of_prices(), found)[0]
        == sql_semantics::sql::aggregate::evaluate_aggregate(sum_of_prices()[0], found));
}

/// The values of `known`, followed by every other county that an address has, once.
proof fn list_counties(addresses: Rows, known: Seq<Value>) -> (all: Seq<Value>)
    requires
        are_all_checked(addresses),
        forall|i: int, j: int| 0 <= i < j < known.len() ==> known[i] != known[j],
        forall|i: int| 0 <= i < known.len() ==> (#[trigger] known[i]) is Text,
    ensures
        known.is_prefix_of(all),
        forall|i: int, j: int| 0 <= i < j < all.len() ==> all[i] != all[j],
        forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]) == Value::Null || all[i] is Text,
        forall|address: Row| #[trigger] addresses.count(address) > 0 ==> all.contains(address[1]),
    decreases addresses.len(),
{
    if addresses.len() == 0 {
        assert forall|address: Row| #[trigger] addresses.count(address) > 0 implies known.contains(
            address[1],
        ) by {
            assert(addresses.count(address) <= addresses.len());
        }
        known
    } else {
        let address = addresses.choose();
        let rest = addresses.remove(address);
        assert(addresses.count(address) > 0);
        assert(addresses =~= rest.insert(address));
        assert(is_checked_address(address));
        assert forall|row: Row| #[trigger] rest.count(row) > 0 implies is_checked_address(row) by {
            assert(addresses.count(row) > 0);
        }
        let fewer = list_counties(rest, known);
        let all = if fewer.contains(address[1]) {
            fewer
        } else {
            fewer.push(address[1])
        };
        assert forall|other: Row| #[trigger] addresses.count(other) > 0 implies all.contains(
            other[1],
        ) by {
            if other == address {
                if !fewer.contains(address[1]) {
                    assert(all[fewer.len() as int] == address[1]);
                }
            } else {
                assert(rest.count(other) > 0);
                let i = fewer.index_of(other[1]);
                assert(all[i] == other[1]);
            }
        }
        all
    }
}

/// Keys at the end that have no row can be left out.
proof fn last_keys_without_rows_do_not_matter(
    count: nat,
    total: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
)
    requires
        count <= total,
        forall|key: int| count <= key < total ==> !#[trigger] is_present(key),
    ensures
        optional_rows(total, is_present, row_of) == optional_rows(count, is_present, row_of),
    decreases total,
{
    if count < total {
        last_keys_without_rows_do_not_matter(count, (total - 1) as nat, is_present, row_of);
        let fewer = optional_rows((total - 1) as nat, is_present, row_of);
        assert(!is_present(total - 1));
        assert(fewer.add(one_or_none(false, row_of(total - 1))) =~= fewer);
    }
}

/// What the workers have for each county, kind of sale and quarter: the sales of it that they
/// send to each other.
pub open spec fn have_sent_sales(
    parts: Seq<CountyPart>,
    addresses: Rows,
    sales: Rows,
    dates: Rows,
    choice: QuarterChoice,
    kind: int,
) -> bool {
    forall|name: Seq<u8>, quarter: int|
        0 <= quarter < 3 ==> #[trigger] rows_of_items(parts, group_in(name, kind, quarter))
            == sent_sales(sales, dates, choice).filter(
            is_in_county_and_quarter(addresses, name, choice.read_values()[quarter]),
        )
}

/// What the tables have, and what the plan reads of the constants.
pub ghost struct Sources {
    /// The key and the county of each address.
    pub addresses: Rows,
    /// The date, the address and the price of each sale in a store.
    pub store_sales: Rows,
    /// The same of each sale on the web.
    pub web_sales: Rows,
    /// The key, the quarter and the year of each date.
    pub dates: Rows,
    pub values: PlanValues,
}

impl Sources {
    pub open spec fn are_checked(&self) -> bool {
        &&& are_all_checked(self.addresses)
        &&& are_address_rows(self.addresses)
        &&& have_different_keys(self.addresses)
        &&& are_sale_rows(self.store_sales)
        &&& are_sale_rows(self.web_sales)
        &&& are_date_rows(self.dates)
    }

    /// The sales in stores that the plan adds up.
    pub open spec fn store_sales_of_plan(&self) -> Rows {
        sales_in_quarters(self.store_sales, self.values.store.allowed_dates(self.dates))
    }

    /// The sales on the web that the plan adds up.
    pub open spec fn web_sales_of_plan(&self) -> Rows {
        sales_in_quarters(self.web_sales, self.values.web.allowed_dates(self.dates))
    }

    /// The six sums that the plan has for a county.
    pub open spec fn totals(&self, constants: Row, county: Value) -> CountyTotals {
        totals_in_county(
            self.addresses,
            self.store_sales_of_plan(),
            self.web_sales_of_plan(),
            constants,
            county,
        )
    }

    /// The plan has for a county of the merging operator the sums that the operator has.
    proof fn known_county_has_its_sums(
        &self,
        constants: Row,
        names: Seq<Seq<u8>>,
        sums: Seq<QuarterSum>,
        parts: Seq<CountyPart>,
        number: int,
    )
        requires
            self.are_checked(),
            self.values.is_right(constants),
            are_merged(names, sums, parts),
            have_sent_sales(parts, self.addresses, self.store_sales, self.dates, self.values.store, 0),
            have_sent_sales(parts, self.addresses, self.web_sales, self.dates, self.values.web, 1),
            0 <= number < names.len(),
        ensures
            self.totals(constants, Value::Text(names[number])) == totals_of_sums(sums, number),
    {
        let (store, web) = (self.values.store, self.values.web);
        let name = names[number];
        let plan_totals = self.totals(constants, Value::Text(name));
        let summed = totals_of_sums(sums, number);
        assert(seq![constants[7], constants[8], constants[15]][0] == constants[7]);
        assert(seq![constants[7], constants[8], constants[15]][1] == constants[8]);
        assert(seq![constants[7], constants[8], constants[15]][2] == constants[15]);
        assert(seq![constants[9], constants[10], constants[16]][0] == constants[9]);
        assert(seq![constants[9], constants[10], constants[16]][1] == constants[10]);
        assert(seq![constants[9], constants[10], constants[16]][2] == constants[16]);
        assert forall|quarter: int| 0 <= quarter < 3 implies #[trigger] plan_totals.store[quarter]
            == summed.store[quarter] by {
            assert(is_sum_of(
                sums[sum_place(number, 0, quarter)],
                rows_of_items(parts, group_in(name, 0, quarter)),
            ));
            total_of_a_known_county(
                self.addresses,
                self.store_sales,
                self.dates,
                store,
                name,
                quarter,
                sums[sum_place(number, 0, quarter)],
            );
        }
        assert forall|quarter: int| 0 <= quarter < 3 implies #[trigger] plan_totals.web[quarter]
            == summed.web[quarter] by {
            assert(is_sum_of(
                sums[sum_place(number, 1, quarter)],
                rows_of_items(parts, group_in(name, 1, quarter)),
            ));
            total_of_a_known_county(
                self.addresses,
                self.web_sales,
                self.dates,
                web,
                name,
                quarter,
                sums[sum_place(number, 1, quarter)],
            );
        }
        assert(plan_totals.store =~= summed.store);
        assert(plan_totals.web =~= summed.web);
    }

    /// A county that the merging operator does not have has no sales in stores in the first
    /// quarter whose sum is read, or no name.
    proof fn unknown_county_does_not_grow(
        &self,
        constants: Row,
        names: Seq<Seq<u8>>,
        sums: Seq<QuarterSum>,
        parts: Seq<CountyPart>,
        county: Value,
    )
        requires
            self.are_checked(),
            self.values.is_right(constants),
            are_merged(names, sums, parts),
            have_sent_sales(parts, self.addresses, self.store_sales, self.dates, self.values.store, 0),
            county matches Value::Text(name) ==> !names.contains(name),
        ensures
            !is_growing(county, self.totals(constants, county), constants),
    {
        if let Value::Text(name) = county {
            let store = self.values.store;
            assert(seq![constants[7], constants[8], constants[15]][0] == constants[7]);
            unknown_county_has_no_sales(names, parts, name, 0, 0);
            let sent = rows_of_items(parts, group_in(name, 0, 0));
            assert(sent == Multiset::<Row>::empty());
            sales_of_a_county_are_sent(
                self.addresses,
                self.store_sales,
                self.dates,
                store,
                name,
                0,
            );
            let found = sales_in_county(
                self.addresses,
                self.store_sales_of_plan(),
                county,
                constants[7],
                constants[0],
            );
            assert(found == sent);
            assert(!self.totals(constants, county).store[0].has_sales);
        }
    }

    /// The six lists of sums that the plan reads are those of the counties with `names`.
    proof fn plan_reads_the_sums_of_counties(&self, constants: Row, names: Seq<Value>)
        requires
            self.are_checked(),
            self.values.is_right(constants),
            are_names_of(names, self.addresses),
        ensures
            are_sums_of_counties(
                sums_by_county(self.addresses, self.store_sales_of_plan()),
                sums_by_county(self.addresses, self.web_sales_of_plan()),
                constants,
                names,
                |county: int| self.totals(constants, names[county]),
            ),
    {
        let (store, web) = (self.values.store, self.values.web);
        let (store_sales, web_sales) = (self.store_sales_of_plan(), self.web_sales_of_plan());
        let totals = |county: int| self.totals(constants, names[county]);
        let year = constants[0];
        store.read_dates_are_known(self.dates);
        web.read_dates_are_known(self.dates);
        sales_in_quarters_are_sales(self.store_sales, store.allowed_dates(self.dates));
        sales_in_quarters_are_sales(self.web_sales, web.allowed_dates(self.dates));
        assert(seq![constants[7], constants[8], constants[15]][0] == constants[7]);
        assert(seq![constants[7], constants[8], constants[15]][1] == constants[8]);
        assert(seq![constants[7], constants[8], constants[15]][2] == constants[15]);
        assert(seq![constants[9], constants[10], constants[16]][0] == constants[9]);
        assert(seq![constants[9], constants[10], constants[16]][1] == constants[10]);
        assert(seq![constants[9], constants[10], constants[16]][2] == constants[16]);
        let addresses = self.addresses;
        sums_of_a_quarter_are_totals(addresses, store_sales, names, totals, 0, 0, year, constants[7]);
        sums_of_a_quarter_are_totals(addresses, store_sales, names, totals, 0, 1, year, constants[8]);
        sums_of_a_quarter_are_totals(addresses, store_sales, names, totals, 0, 2, year, constants[15]);
        sums_of_a_quarter_are_totals(addresses, web_sales, names, totals, 1, 0, year, constants[9]);
        sums_of_a_quarter_are_totals(addresses, web_sales, names, totals, 1, 1, year, constants[10]);
        sums_of_a_quarter_are_totals(addresses, web_sales, names, totals, 1, 2, year, constants[16]);
    }

    /// The rows of the merging operator are those that the plan sorts.
    pub proof fn merged_rows_are_those_of_the_plan(
        &self,
        constants: Row,
        names: Seq<Seq<u8>>,
        sums: Seq<QuarterSum>,
        parts: Seq<CountyPart>,
    )
        requires
            constants.len() == 25,
            self.are_checked(),
            self.values.is_right(constants),
            are_merged(names, sums, parts),
            have_sent_sales(parts, self.addresses, self.store_sales, self.dates, self.values.store, 0),
            have_sent_sales(parts, self.addresses, self.web_sales, self.dates, self.values.web, 1),
        ensures
            growing_rows(names, sums, constants) == growing_counties(
                sums_by_county(self.addresses, self.store_sales_of_plan()),
                sums_by_county(self.addresses, self.web_sales_of_plan()),
                constants,
            ),
    {
        let known = names.map_values(|name: Seq<u8>| Value::Text(name));
        assert forall|i: int, j: int| 0 <= i < j < known.len() implies known[i] != known[j] by {
            assert(names[i] != names[j]);
        }
        let all = list_counties(self.addresses, known);
        let totals = |county: int| self.totals(constants, all[county]);
        let is_kept = |county: int| is_growing(all[county], totals(county), constants);
        let row_of = |county: int| ratios_of(all[county], totals(county), constants);
        assert(are_county_names(all));
        assert(are_names_of(all, self.addresses)) by {
            assert forall|address: Row| #[trigger] self.addresses.count(address) > 0 implies exists|
                county: int,
            |
                0 <= county < all.len() && #[trigger] all[county] == address[1] by {
                let county = all.index_of(address[1]);
                assert(all[county] == address[1]);
            }
        }
        self.plan_reads_the_sums_of_counties(constants, all);
        growing_counties_by_key(
            sums_by_county(self.addresses, self.store_sales_of_plan()),
            sums_by_county(self.addresses, self.web_sales_of_plan()),
            constants,
            all,
            totals,
        );
        assert forall|county: int| names.len() <= county < all.len() implies !#[trigger] is_kept(
            county,
        ) by {
            if let Value::Text(name) = all[county] {
                if names.contains(name) {
                    let number = names.index_of(name);
                    assert(all[number] == known[number]);
                    assert(all[number] != all[county]);
                }
            }
            self.unknown_county_does_not_grow(constants, names, sums, parts, all[county]);
        }
        last_keys_without_rows_do_not_matter(names.len(), all.len(), is_kept, row_of);
        assert forall|number: int| 0 <= number < names.len() implies #[trigger] is_kept(number)
            == is_growing_county(names, sums, constants)(number) && row_of(number)
            == ratios_of_county(names, sums, constants)(number) by {
            assert(all[number] == known[number]);
            self.known_county_has_its_sums(constants, names, sums, parts, number);
        }
        same_optional_rows(
            names.len(),
            is_kept,
            row_of,
            is_growing_county(names, sums, constants),
            ratios_of_county(names, sums, constants),
        );
    }
}

/// The chunks of both kinds, sent on as one list, are for workers that there are, and have the
/// sales of each kind.
proof fn chunks_of_both_kinds_have_the_sales(
    chunks: Seq<Seq<SalesChunk>>,
    chunks_by_kind: Seq<Seq<Seq<SalesChunk>>>,
    store: Quarters,
    web: Quarters,
)
    requires
        chunks_by_kind.len() == 2,
        chunks.flatten_alt().to_multiset() == chunks_by_kind.flatten_alt().flatten_alt().to_multiset(),
        are_chunks_of_kind(chunks_by_kind[0], 0, chunks.len() as int),
        are_chunks_of_kind(chunks_by_kind[1], 1, chunks.len() as int),
    ensures
        forall|i: int|
            0 <= i < chunks.flatten_alt().len() ==> (#[trigger] chunks.flatten_alt()[i]).is_right(
                chunks.len() as int,
            ),
        sales_of_kind(chunks.flatten_alt(), store, web, 0) == rows_of_items(
            chunks_by_kind[0].flatten_alt(),
            rows_in_chunk(store),
        ),
        sales_of_kind(chunks.flatten_alt(), store, web, 1) == rows_of_items(
            chunks_by_kind[1].flatten_alt(),
            rows_in_chunk(web),
        ),
{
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
    rows_of_two_chains_of_items(chunks, chunks_by_kind, rows_of_kind(0, store), true);
    rows_of_two_chains_of_items(chunks, chunks_by_kind, rows_of_kind(1, web), true);
    chunks_have_one_kind(chunks_by_kind[0], 0, 1, store, worker_count);
    chunks_have_one_kind(chunks_by_kind[0], 0, 1, web, worker_count);
    chunks_have_one_kind(chunks_by_kind[1], 1, 0, web, worker_count);
    chunks_have_one_kind(chunks_by_kind[1], 1, 0, store, worker_count);
    let all = chunks.flatten_alt();
    assert(rows_of_items(all, rows_of_kind(0, store)) =~= rows_of_items(
        chunks_by_kind[0].flatten_alt(),
        rows_in_chunk(store),
    ));
    assert(rows_of_items(all, rows_of_kind(1, web)) =~= rows_of_items(
        chunks_by_kind[1].flatten_alt(),
        rows_in_chunk(web),
    ));
}

impl Sources {
    /// The rows that the merging operator sent are those that the plan sorts, and each has six
    /// values. The chunks of each kind have the sales that the workers send to each other, they
    /// arrived at the worker of their address, and every worker has finished.
    pub proof fn merged_rows_are_the_growing_counties(
        &self,
        constants: Row,
        chunks: Seq<Seq<SalesChunk>>,
        chunks_by_kind: Seq<Seq<Seq<SalesChunk>>>,
        received: Seq<Seq<SalesChunk>>,
        parts: Seq<Seq<CountyPart>>,
        worker: int,
        merged: Seq<Seq<RecordBatch>>,
    )
        requires
            constants.len() == 25,
            self.values.is_right(constants),
            are_sale_rows(self.store_sales),
            are_sale_rows(self.web_sales),
            are_date_rows(self.dates),
            chunks.len() > 0,
            chunks_by_kind.len() == 2,
            chunks.flatten_alt().to_multiset()
                == chunks_by_kind.flatten_alt().flatten_alt().to_multiset(),
            are_chunks_of_kind(chunks_by_kind[0], 0, chunks.len() as int),
            are_chunks_of_kind(chunks_by_kind[1], 1, chunks.len() as int),
            rows_of_items(
                chunks_by_kind[0].flatten_alt(),
                rows_in_chunk(self.values.store.quarters()),
            ) == sent_sales(self.store_sales, self.dates, self.values.store),
            rows_of_items(
                chunks_by_kind[1].flatten_alt(),
                rows_in_chunk(self.values.web.quarters()),
            ) == sent_sales(self.web_sales, self.dates, self.values.web),
            arrives_at_its_worker(chunks, received, true),
            received.len() == chunks.len(),
            operators_can_send(
                summing(
                    self.addresses,
                    self.values.store.quarters(),
                    self.values.web.quarters(),
                    received.len(),
                ),
                received,
                parts,
                true,
            ),
            one_worker_can_send(merges_counties(constants), worker, parts, merged, true),
        ensures
            rows_of_workers(merged) == growing_counties(
                sums_by_county(self.addresses, self.store_sales_of_plan()),
                sums_by_county(self.addresses, self.web_sales_of_plan()),
                constants,
            ),
            forall|row: Row| #[trigger] rows_of_workers(merged).count(row) > 0 ==> row.len() == 6,
    {
        let (store, web) = (self.values.store.quarters(), self.values.web.quarters());
        let all_parts = parts.flatten_alt();
        finished_workers_checked_the_addresses(self.addresses, store, web, received, parts);
        chunks_of_both_kinds_have_the_sales(chunks, chunks_by_kind, store, web);
        assert forall|name: Seq<u8>, quarter: int| 0 <= quarter < 3 implies #[trigger] rows_of_items(
            all_parts,
            group_in(name, 0, quarter),
        ) == sent_sales(self.store_sales, self.dates, self.values.store).filter(
            is_in_county_and_quarter(
                self.addresses,
                name,
                self.values.store.read_values()[quarter],
            ),
        ) by {
            parts_have_the_sales_of_a_county(
                self.addresses,
                store,
                web,
                chunks,
                received,
                parts,
                name,
                0,
                quarter,
            );
        }
        assert forall|name: Seq<u8>, quarter: int| 0 <= quarter < 3 implies #[trigger] rows_of_items(
            all_parts,
            group_in(name, 1, quarter),
        ) == sent_sales(self.web_sales, self.dates, self.values.web).filter(
            is_in_county_and_quarter(self.addresses, name, self.values.web.read_values()[quarter]),
        ) by {
            parts_have_the_sales_of_a_county(
                self.addresses,
                store,
                web,
                chunks,
                received,
                parts,
                name,
                1,
                quarter,
            );
        }
        let (names, sums) = find_merged_sums(constants, worker, parts, merged);
        self.merged_rows_are_those_of_the_plan(constants, names, sums, all_parts);
        growing_rows_have_six_values(names, sums, constants);
    }
}

/// Every row of the counties that grow has six values.
pub proof fn growing_rows_have_six_values(names: Seq<Seq<u8>>, sums: Seq<QuarterSum>, constants: Row)
    ensures
        forall|row: Row| #[trigger]
            growing_rows(names, sums, constants).count(row) > 0 ==> row.len() == 6,
{
    assert forall|row: Row| #[trigger]
        growing_rows(names, sums, constants).count(row) > 0 implies row.len() == 6 by {
        let number = super::keyed_rows::find_key_of_optional_row(
            names.len(),
            is_growing_county(names, sums, constants),
            ratios_of_county(names, sums, constants),
            row,
        );
    }
}

} // verus!
