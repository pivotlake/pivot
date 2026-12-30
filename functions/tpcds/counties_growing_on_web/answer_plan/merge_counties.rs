//! The operator that runs on one worker and puts the sums of all workers together. It adds up
//! the sums that have the same county, and at the end sends the four ratios of each county whose
//! sales on the web grew more than its sales in stores from each quarter to the next.

use super::conditions::{exceeds_value, is_true};
use super::county_names::{CountyNames, are_different_names};
use super::county_sums::{QuarterSum, add_sums, is_sum_of, no_sales_have_no_sum, no_sum};
use super::county_tail::{
    CountyTotals, QuarterTotal, growth_of, is_growing, quotient_of, ratios_of,
};
use super::keyed_rows::{no_optional_rows, optional_rows};
use super::plan_values::{PlanValues, factor_value, floor_value};
use super::row_facts::{items_without_rows_have_none, one_or_none};
use super::sum_counties::{CountyPart, sum_place};
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult,
    WorkStatus,
};
use planner::types::Type;
use sql_semantics::calculations::convert_decimal;
use sql_semantics::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, is_proved,
    items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::expression::{CompareType, compare};
use sql_semantics::sql::float::divide_floats;
use sql_semantics::sql::value::{Row, Rows, Value, find_place_of_float};
use vstd::float::FloatBitsProperties;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The county, the year and the four ratios.
pub open spec fn ratio_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Int32, Type::Float64, Type::Float64, Type::Float64, Type::Float64]
}

/// The sum as the plan has it.
pub open spec fn total_of_sum(quarter_sum: QuarterSum) -> QuarterTotal {
    QuarterTotal {
        has_sales: quarter_sum.has_sales,
        total: if quarter_sum.has_value {
            Value::Decimal { digits: quarter_sum.digits as int, scale: 2 }
        } else {
            Value::Null
        },
    }
}

/// The six sums of the county with `number`, as the plan has them.
pub open spec fn totals_of_sums(sums: Seq<QuarterSum>, number: int) -> CountyTotals {
    CountyTotals {
        store: seq![
            total_of_sum(sums[sum_place(number, 0, 0)]),
            total_of_sum(sums[sum_place(number, 0, 1)]),
            total_of_sum(sums[sum_place(number, 0, 2)]),
        ],
        web: seq![
            total_of_sum(sums[sum_place(number, 1, 0)]),
            total_of_sum(sums[sum_place(number, 1, 1)]),
            total_of_sum(sums[sum_place(number, 1, 2)]),
        ],
    }
}

/// The sales of one kind in one quarter that a part has for the county with `name`.
pub open spec fn group_in(name: Seq<u8>, kind: int, quarter: int) -> spec_fn(CountyPart) -> Rows {
    |part: CountyPart| part.group_of(name, kind, quarter)
}

/// Whether `names` are the counties of all parts, each once, and `sums` are what the sales of
/// each county come to in all parts together.
pub open spec fn are_merged(names: Seq<Seq<u8>>, sums: Seq<QuarterSum>, parts: Seq<CountyPart>) -> bool {
    &&& are_different_names(names)
    &&& sums.len() == names.len() * 6
    &&& forall|p: int, name: Seq<u8>|
        0 <= p < parts.len() && #[trigger] parts[p].has_name(name) ==> names.contains(name)
    &&& forall|number: int, kind: int, quarter: int|
        0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 ==> is_sum_of(
            sums[#[trigger] sum_place(number, kind, quarter)],
            rows_of_items(parts, group_in(names[number], kind, quarter)),
        )
}

/// Whether the plan returns the county with `number`.
pub open spec fn is_growing_county(names: Seq<Seq<u8>>, sums: Seq<QuarterSum>, constants: Row) -> spec_fn(
    int,
) -> bool {
    |number: int| is_growing(Value::Text(names[number]), totals_of_sums(sums, number), constants)
}

/// The row that the plan returns for the county with `number`.
pub open spec fn ratios_of_county(names: Seq<Seq<u8>>, sums: Seq<QuarterSum>, constants: Row) -> spec_fn(
    int,
) -> Row {
    |number: int| ratios_of(Value::Text(names[number]), totals_of_sums(sums, number), constants)
}

/// The rows that the plan returns, if the counties have these names and sums.
pub open spec fn growing_rows(names: Seq<Seq<u8>>, sums: Seq<QuarterSum>, constants: Row) -> Rows {
    optional_rows(
        names.len(),
        is_growing_county(names, sums, constants),
        ratios_of_county(names, sums, constants),
    )
}

/// Takes in the sums of all workers, and at the end sends the rows that the plan returns for
/// the counties with these sums.
pub open spec fn merges_counties(constants: Row) -> OperatorDefinition<CountyPart, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<CountyPart>, part: CountyPart| part.is_summed(),
        allows: |history: Seq<Taken<CountyPart, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == ratio_types()
                &&& is_finished ==> exists|names: Seq<Seq<u8>>, sums: Seq<QuarterSum>|
                    #[trigger] are_merged(names, sums, items_taken(history)) && all_rows(
                        sent,
                    ).to_multiset() == growing_rows(names, sums, constants)
            },
    }
}

/// Whether the sum exceeds an amount.
fn exceeds_floor(quarter_sum: QuarterSum, floor: i128) -> (exceeds: bool)
    ensures
        exceeds == exceeds_value(total_of_sum(quarter_sum).total, floor_value(floor)),
{
    quarter_sum.has_value && quarter_sum.digits as i128 > floor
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

/// The later sum times `factor`, divided by the first sum, or `None` if that is NULL. Fails if
/// the later sum times `factor` is too large.
fn find_quotient(later: QuarterSum, first: QuarterSum, factor: i128) -> (quotient: Result<
    Option<f64>,
    UnaryError,
>)
    ensures
        quotient matches Ok(quotient) ==> value_or_null(quotient) == quotient_of(
            total_of_sum(later).total,
            factor_value(factor),
            total_of_sum(first).total,
        ),
{
    if !later.has_value || !first.has_value {
        return Ok(None);
    }
    let Some(scaled) = (later.digits as i128).checked_mul(factor) else {
        return Err(create_error("the sum of a county is too large to compare its growth"));
    };
    Ok(
        Some(
            divide_floats(convert_decimal(scaled, 6), convert_decimal(first.digits as i128, 2)),
        ),
    )
}

/// How much the sum grew from the first quarter, or `None` if that is NULL. Fails as
/// `find_quotient` does.
fn find_growth(later: QuarterSum, first: QuarterSum, floor: i128, factor: i128) -> (growth: Result<
    Option<f64>,
    UnaryError,
>)
    ensures
        growth matches Ok(growth) ==> value_or_null(growth) == growth_of(
            total_of_sum(later).total,
            total_of_sum(first).total,
            floor_value(floor),
            factor_value(factor),
        ),
{
    if !exceeds_floor(first, floor) {
        return Ok(None);
    }
    find_quotient(later, first, factor)
}

/// Whether one growth is above another.
fn is_above(growth: Option<f64>, other: Option<f64>) -> (is_above: bool)
    ensures
        is_above == is_true(
            compare(value_or_null(growth), CompareType::Greater, value_or_null(other)),
        ),
{
    match (growth, other) {
        (Some(growth), Some(other)) => find_float_place(growth) > find_float_place(other),
        _ => false,
    }
}

/// The six sums of a county: the three quarters in stores, and then those on the web.
#[derive(Clone, Copy)]
pub struct SixSums {
    pub store: (QuarterSum, QuarterSum, QuarterSum),
    pub web: (QuarterSum, QuarterSum, QuarterSum),
}

impl SixSums {
    pub open spec fn totals(&self) -> CountyTotals {
        CountyTotals {
            store: seq![
                total_of_sum(self.store.0),
                total_of_sum(self.store.1),
                total_of_sum(self.store.2),
            ],
            web: seq![
                total_of_sum(self.web.0),
                total_of_sum(self.web.1),
                total_of_sum(self.web.2),
            ],
        }
    }
}

/// Whether the plan returns a county with these sums. Fails as `find_quotient` does.
fn check_growth(values: &PlanValues, sums: SixSums, county: Ghost<Value>, constants: Ghost<Row>) -> (grows:
    Result<bool, UnaryError>)
    requires
        values.is_right(constants@),
        county@ is Text,
    ensures
        grows matches Ok(grows) ==> grows == is_growing(county@, sums.totals(), constants@),
{
    let (store, web) = (sums.store, sums.web);
    if !store.0.has_sales || !store.1.has_sales || !store.2.has_sales || !web.0.has_sales
        || !web.1.has_sales || !web.2.has_sales {
        return Ok(false);
    }
    let web_growth = find_growth(web.1, web.0, values.floors.0, values.growth_factors.0)?;
    let store_growth = find_growth(store.1, store.0, values.floors.1, values.growth_factors.1)?;
    if !is_above(web_growth, store_growth) {
        return Ok(false);
    }
    let later_web_growth = find_growth(web.2, web.1, values.floors.2, values.growth_factors.2)?;
    let later_store_growth = find_growth(
        store.2,
        store.1,
        values.floors.3,
        values.growth_factors.3,
    )?;
    Ok(is_above(later_web_growth, later_store_growth))
}

/// The four ratios that the plan returns for a county with these sums. Fails as `find_quotient`
/// does.
fn find_ratios(values: &PlanValues, sums: SixSums, county: Ghost<Value>, constants: Ghost<Row>) -> (ratios:
    Result<(Option<f64>, Option<f64>, Option<f64>, Option<f64>), UnaryError>)
    requires
        values.is_right(constants@),
    ensures
        ratios matches Ok(ratios) ==> ratios_of(county@, sums.totals(), constants@) == seq![
            county@,
            constants@[0],
            value_or_null(ratios.0),
            value_or_null(ratios.1),
            value_or_null(ratios.2),
            value_or_null(ratios.3),
        ],
{
    let (store, web) = (sums.store, sums.web);
    let first = find_quotient(web.1, web.0, values.ratio_factors.0)?;
    let second = find_quotient(store.1, store.0, values.ratio_factors.1)?;
    let third = find_quotient(web.2, web.1, values.ratio_factors.2)?;
    let fourth = find_quotient(store.2, store.1, values.ratio_factors.3)?;
    Ok((first, second, third, fourth))
}

/// Whether one of the first `end` counties of a part has `name`.
pub open spec fn has_name_before(part: CountyPart, name: Seq<u8>, end: int) -> bool {
    exists|number: int| 0 <= number < end && #[trigger] part.county_names()[number] == name
}

/// The sales of one kind in one quarter that a part has for the county with `name`, if that is
/// one of its first `end` counties.
pub open spec fn group_before(part: CountyPart, name: Seq<u8>, kind: int, quarter: int, end: int) -> Rows {
    if has_name_before(part, name, end) {
        part.groups@[sum_place(part.number_of(name), kind, quarter)]
    } else {
        Multiset::empty()
    }
}

/// Whether `sums` are those of all `parts` and of the first `end` counties of `part`. Every
/// county of these has one of `names`.
pub open spec fn are_merged_with(
    names: Seq<Seq<u8>>,
    sums: Seq<QuarterSum>,
    parts: Seq<CountyPart>,
    part: CountyPart,
    end: int,
) -> bool {
    &&& are_different_names(names)
    &&& sums.len() == names.len() * 6
    &&& forall|p: int, name: Seq<u8>|
        0 <= p < parts.len() && #[trigger] parts[p].has_name(name) ==> names.contains(name)
    &&& forall|number: int|
        0 <= number < end ==> names.contains(#[trigger] part.county_names()[number])
    &&& forall|number: int, kind: int, quarter: int|
        0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 ==> is_sum_of(
            sums[#[trigger] sum_place(number, kind, quarter)],
            rows_of_items(parts, group_in(names[number], kind, quarter)).add(
                group_before(part, names[number], kind, quarter, end),
            ),
        )
}

/// No part has sales for a county that none of them has.
pub proof fn unknown_county_has_no_sales(
    names: Seq<Seq<u8>>,
    parts: Seq<CountyPart>,
    name: Seq<u8>,
    kind: int,
    quarter: int,
)
    requires
        forall|p: int, name: Seq<u8>|
            0 <= p < parts.len() && #[trigger] parts[p].has_name(name) ==> names.contains(name),
        !names.contains(name),
    ensures
        rows_of_items(parts, group_in(name, kind, quarter)) == Multiset::<Row>::empty(),
{
    assert forall|p: int| 0 <= p < parts.len() implies group_in(name, kind, quarter)(
        #[trigger] parts[p],
    ) == Multiset::<Row>::empty() by {
        if parts[p].has_name(name) {
            assert(names.contains(name));
        }
    }
    items_without_rows_have_none(parts, group_in(name, kind, quarter));
}

/// Adds the six sums of one county of a part to those of the county with the number `merged_number`.
/// Fails if a sum is too large.
fn add_county(
    sums: &mut Vec<QuarterSum>,
    merged_number: usize,
    part: &CountyPart,
    part_number: usize,
    groups: Ghost<Seq<Rows>>,
) -> (result: Result<(), UnaryError>)
    requires
        part.is_summed(),
        part_number < part.names.len(),
        (merged_number + 1) * 6 <= old(sums).len(),
        groups@.len() == 6,
        forall|place: int|
            0 <= place < 6 ==> is_sum_of(old(sums)[merged_number * 6 + place], #[trigger] groups@[place]),
    ensures
        result is Ok ==> {
            &&& final(sums).len() == old(sums).len()
            &&& forall|i: int|
                0 <= i < old(sums).len() && !(merged_number * 6 <= i < merged_number * 6 + 6) ==> final(sums)[i]
                    == old(sums)[i]
            &&& forall|place: int|
                0 <= place < 6 ==> is_sum_of(
                    final(sums)[merged_number * 6 + place],
                    (#[trigger] groups@[place]).add(part.groups@[part_number * 6 + place]),
                )
        },
{
    let ghost before = sums@;
    for place in 0..6usize
        invariant
            part.is_summed(),
            part_number < part.names.len(),
            (merged_number + 1) * 6 <= before.len(),
            sums.len() == before.len(),
            groups@.len() == 6,
            forall|i: int|
                0 <= i < before.len() && !(merged_number * 6 <= i < merged_number * 6 + place) ==> sums[i]
                    == before[i],
            forall|other: int|
                0 <= other < 6 ==> is_sum_of(before[merged_number * 6 + other], #[trigger] groups@[other]),
            forall|other: int|
                0 <= other < place ==> is_sum_of(
                    sums[merged_number * 6 + other],
                    (#[trigger] groups@[other]).add(part.groups@[part_number * 6 + other]),
                ),
    {
        let i = merged_number * 6 + place;
        let more = part.sums[part_number * 6 + place];
        assert(is_sum_of(part.sums[part_number * 6 + place], part.groups@[part_number * 6 + place]));
        assert(is_sum_of(before[merged_number * 6 + place], groups@[place as int]));
        let both = add_sums(
            sums[i],
            more,
            Ghost(groups@[place as int]),
            Ghost(part.groups@[part_number * 6 + place]),
        )?;
        sums[i] = both;
    }
    Ok(())
}

/// The operator that adds up the sums of all workers by county, and sends the counties that
/// grow.
pub struct MergeCounties {
    values: PlanValues,
    names: CountyNames,
    /// For each county, the sums of the three quarters in stores, and then those on the web.
    sums: Vec<QuarterSum>,
    allocator: SlabAllocator,
    /// Whether a part was taken in.
    has_taken: bool,
    is_sent: bool,
    constants: Ghost<Row>,
    history: Ghost<Seq<Taken<CountyPart, RecordBatch>>>,
}

/// One more part, of which nothing is added yet, changes nothing.
proof fn start_one_more_part(
    names: Seq<Seq<u8>>,
    sums: Seq<QuarterSum>,
    parts: Seq<CountyPart>,
    part: CountyPart,
)
    requires
        are_merged(names, sums, parts),
    ensures
        are_merged_with(names, sums, parts, part, 0),
{
    assert forall|number: int, kind: int, quarter: int|
        0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 implies is_sum_of(
        sums[#[trigger] sum_place(number, kind, quarter)],
        rows_of_items(parts, group_in(names[number], kind, quarter)).add(
            group_before(part, names[number], kind, quarter, 0),
        ),
    ) by {
        let rows = rows_of_items(parts, group_in(names[number], kind, quarter));
        assert(rows.add(Multiset::empty()) =~= rows);
    }
}

/// Once all counties of a part are added, the part is one of those that the sums are of.
proof fn finish_one_more_part(
    names: Seq<Seq<u8>>,
    sums: Seq<QuarterSum>,
    parts: Seq<CountyPart>,
    part: CountyPart,
)
    requires
        are_merged_with(names, sums, parts, part, part.county_names().len() as int),
    ensures
        are_merged(names, sums, parts.push(part)),
{
    let more = parts.push(part);
    let end = part.county_names().len() as int;
    assert(more.drop_last() =~= parts);
    assert forall|p: int, name: Seq<u8>|
        0 <= p < more.len() && #[trigger] more[p].has_name(name) implies names.contains(name) by {
        if p == parts.len() {
            let number = part.number_of(name);
            assert(names.contains(part.county_names()[number]));
        } else {
            assert(parts[p].has_name(name));
        }
    }
    assert forall|number: int, kind: int, quarter: int|
        0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 implies is_sum_of(
        sums[#[trigger] sum_place(number, kind, quarter)],
        rows_of_items(more, group_in(names[number], kind, quarter)),
    ) by {
        let name = names[number];
        assert(has_name_before(part, name, end) == part.has_name(name));
        assert(group_before(part, name, kind, quarter, end) == part.group_of(name, kind, quarter));
        assert(rows_of_items(more, group_in(name, kind, quarter)) == rows_of_items(
            parts,
            group_in(name, kind, quarter),
        ).add(group_in(name, kind, quarter)(part)));
    }
}

/// The sums after the six sums of one more county of a part are added to those of the county
/// with the same name.
proof fn one_more_county_is_added(
    names: Seq<Seq<u8>>,
    before: Seq<QuarterSum>,
    sums: Seq<QuarterSum>,
    parts: Seq<CountyPart>,
    part: CountyPart,
    part_number: int,
    merged_number: int,
)
    requires
        part.is_summed(),
        0 <= part_number < part.county_names().len(),
        0 <= merged_number < names.len(),
        names[merged_number] == part.county_names()[part_number],
        are_different_names(names),
        before.len() == names.len() * 6,
        sums.len() == before.len(),
        forall|p: int, name: Seq<u8>|
            0 <= p < parts.len() && #[trigger] parts[p].has_name(name) ==> names.contains(name),
        forall|number: int|
            0 <= number < part_number ==> names.contains(#[trigger] part.county_names()[number]),
        forall|number: int, kind: int, quarter: int|
            0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 ==> is_sum_of(
                before[#[trigger] sum_place(number, kind, quarter)],
                rows_of_items(parts, group_in(names[number], kind, quarter)).add(
                    group_before(part, names[number], kind, quarter, part_number),
                ),
            ),
        forall|i: int|
            0 <= i < before.len() && !(merged_number * 6 <= i < merged_number * 6 + 6) ==> sums[i] == before[i],
        forall|kind: int, quarter: int|
            0 <= kind < 2 && 0 <= quarter < 3 ==> is_sum_of(
                sums[#[trigger] sum_place(merged_number, kind, quarter)],
                rows_of_items(parts, group_in(names[merged_number], kind, quarter)).add(
                    group_before(part, names[merged_number], kind, quarter, part_number),
                ).add(part.groups@[sum_place(part_number, kind, quarter)]),
            ),
    ensures
        are_merged_with(names, sums, parts, part, part_number + 1),
{
    let part_names = part.county_names();
    let name = part_names[part_number];
    assert(names.contains(name));
    assert forall|number: int| 0 <= number < part_number + 1 implies names.contains(
        #[trigger] part_names[number],
    ) by {}
    assert forall|number: int, kind: int, quarter: int|
        0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 implies is_sum_of(
        sums[#[trigger] sum_place(number, kind, quarter)],
        rows_of_items(parts, group_in(names[number], kind, quarter)).add(
            group_before(part, names[number], kind, quarter, part_number + 1),
        ),
    ) by {
        let of_parts = rows_of_items(parts, group_in(names[number], kind, quarter));
        let earlier = group_before(part, names[number], kind, quarter, part_number);
        let now = group_before(part, names[number], kind, quarter, part_number + 1);
        if number == merged_number {
            assert(!has_name_before(part, name, part_number)) by {
                if has_name_before(part, name, part_number) {
                    let other = choose|other: int|
                        0 <= other < part_number && #[trigger] part_names[other] == name;
                    assert(part_names[other] != part_names[part_number]);
                }
            }
            assert(has_name_before(part, name, part_number + 1));
            assert(part.has_name(name));
            let found = part.number_of(name);
            if found != part_number {
                if found < part_number {
                    assert(part_names[found] != part_names[part_number]);
                } else {
                    assert(part_names[part_number] != part_names[found]);
                }
            }
            assert(earlier =~= Multiset::<Row>::empty());
            assert(of_parts.add(earlier).add(part.groups@[sum_place(part_number, kind, quarter)])
                =~= of_parts.add(now));
        } else {
            assert(names[number] != name) by {
                if number < merged_number {
                    assert(names[number] != names[merged_number]);
                } else {
                    assert(names[merged_number] != names[number]);
                }
            }
            assert(has_name_before(part, names[number], part_number + 1) == has_name_before(
                part,
                names[number],
                part_number,
            )) by {
                if has_name_before(part, names[number], part_number + 1) {
                    let other = choose|other: int|
                        0 <= other < part_number + 1 && #[trigger] part_names[other] == names[number];
                    assert(other != part_number);
                }
            }
            assert(sum_place(number, kind, quarter) < merged_number * 6 || sum_place(
                number,
                kind,
                quarter,
            ) >= merged_number * 6 + 6);
        }
    }
}

impl MergeCounties {
    spec fn own_definition(&self) -> OperatorDefinition<CountyPart, RecordBatch> {
        merges_counties(self.constants@)
    }

    proof fn sends_what_is_defined(&self)
        requires
            self.invariant(),
        ensures
            (self.own_definition().allows)(self.history@, false),
    {
    }

    /// Adds the sums of a part to those of the counties with the same names. Fails if a sum is
    /// too large, or there are too many counties.
    fn add_part(&mut self, part: &CountyPart, parts: Ghost<Seq<CountyPart>>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            part.is_summed(),
            old(self).names.invariant(),
            are_merged(old(self).names.names(), old(self).sums@, parts@),
        ensures
            result is Ok ==> {
                &&& final(self).names.invariant()
                &&& are_merged(final(self).names.names(), final(self).sums@, parts@.push(*part))
                &&& final(self).values == old(self).values
                &&& final(self).has_taken == old(self).has_taken
                &&& final(self).is_sent == old(self).is_sent
                &&& final(self).constants == old(self).constants
                &&& final(self).history == old(self).history
            },
    {
        let ghost start = *self;
        let count = part.names.len();
        proof {
            start_one_more_part(self.names.names(), self.sums@, parts@, *part);
        }
        for part_number in 0..count
            invariant
                part.is_summed(),
                count == part.names.len(),
                self.names.invariant(),
                are_merged_with(self.names.names(), self.sums@, parts@, *part, part_number as int),
                self.values == start.values,
                self.has_taken == start.has_taken,
                self.is_sent == start.is_sent,
                self.constants == start.constants,
                self.history == start.history,
        {
            let ghost names_before = self.names.names();
            let ghost sums_before = self.sums@;
            let name = super::county_names::read_name(&part.names[part_number]);
            let merged_number = self.names.find_or_add(name)? as usize;
            let ghost names = self.names.names();
            let is_new = merged_number * 6 == self.sums.len();
            if is_new {
                for place in 0..6usize
                    invariant
                        self.sums.len() == sums_before.len() + place,
                        forall|i: int| 0 <= i < sums_before.len() ==> self.sums[i] == sums_before[i],
                        forall|i: int|
                            sums_before.len() <= i < self.sums.len() ==> self.sums[i] == no_sum(),
                {
                    self.sums.push(QuarterSum { has_sales: false, has_value: false, digits: 0 });
                }
            }
            let ghost grown = self.sums@;
            let ghost groups = Seq::new(
                6,
                |place: int|
                    rows_of_items(parts@, group_in(names[merged_number as int], place / 3, place % 3)).add(
                        group_before(*part, names[merged_number as int], place / 3, place % 3, part_number as int),
                    ),
            );
            proof {
                self.names.names_are_different();
                assert(names[merged_number as int] == part.county_names()[part_number as int]);
                assert(names_before.len() * 6 == sums_before.len());
                assert(is_new == (names.len() == names_before.len() + 1));
                assert forall|number: int|
                    0 <= number < names_before.len() implies names[number]
                    == names_before[number] by {}
                assert forall|other: Seq<u8>| names_before.contains(other) implies names.contains(
                    other,
                ) by {
                    let number = choose|number: int|
                        0 <= number < names_before.len() && names_before[number] == other;
                    assert(names[number] == other);
                }
                assert forall|number: int, kind: int, quarter: int|
                    0 <= number < names.len() && 0 <= kind < 2 && 0 <= quarter < 3 implies is_sum_of(
                    grown[#[trigger] sum_place(number, kind, quarter)],
                    rows_of_items(parts@, group_in(names[number], kind, quarter)).add(
                        group_before(*part, names[number], kind, quarter, part_number as int),
                    ),
                ) by {
                    if number < names_before.len() {
                        assert(grown[sum_place(number, kind, quarter)] == sums_before[sum_place(
                            number,
                            kind,
                            quarter,
                        )]);
                    } else {
                        let new_name = names[number];
                        assert(number == merged_number);
                        assert(!names_before.contains(new_name)) by {
                            if names_before.contains(new_name) {
                                let other = choose|other: int|
                                    0 <= other < names_before.len() && names_before[other]
                                        == new_name;
                                assert(names[other] != names[number]);
                            }
                        }
                        unknown_county_has_no_sales(names_before, parts@, new_name, kind, quarter);
                        assert(!has_name_before(*part, new_name, part_number as int)) by {
                            if has_name_before(*part, new_name, part_number as int) {
                                let other = choose|other: int|
                                    0 <= other < part_number && #[trigger] part.county_names()[other]
                                        == new_name;
                                assert(names_before.contains(part.county_names()[other]));
                            }
                        }
                        no_sales_have_no_sum();
                        assert(Multiset::<Row>::empty().add(Multiset::<Row>::empty())
                            =~= Multiset::<Row>::empty());
                    }
                }
                assert forall|place: int| 0 <= place < 6 implies is_sum_of(
                    grown[merged_number * 6 + place],
                    #[trigger] groups[place],
                ) by {
                    assert(merged_number * 6 + place == sum_place(merged_number as int, place / 3, place % 3));
                }
            }
            add_county(&mut self.sums, merged_number, part, part_number, Ghost(groups))?;
            proof {
                assert forall|kind: int, quarter: int|
                    0 <= kind < 2 && 0 <= quarter < 3 implies is_sum_of(
                    self.sums@[#[trigger] sum_place(merged_number as int, kind, quarter)],
                    rows_of_items(parts@, group_in(names[merged_number as int], kind, quarter)).add(
                        group_before(*part, names[merged_number as int], kind, quarter, part_number as int),
                    ).add(part.groups@[sum_place(part_number as int, kind, quarter)]),
                ) by {
                    let place = kind * 3 + quarter;
                    assert(place / 3 == kind && place % 3 == quarter);
                    assert(is_sum_of(
                        self.sums@[merged_number * 6 + place],
                        groups[place].add(part.groups@[part_number * 6 + place]),
                    ));
                }
                one_more_county_is_added(
                    names,
                    grown,
                    self.sums@,
                    parts@,
                    *part,
                    part_number as int,
                    merged_number as int,
                );
            }
        }
        proof {
            finish_one_more_part(self.names.names(), self.sums@, parts@, *part);
        }
        Ok(())
    }

    /// The six sums of the county with `number`.
    fn read_sums(&self, number: usize) -> (sums: SixSums)
        requires
            (number + 1) * 6 <= self.sums.len(),
        ensures
            sums.totals() == totals_of_sums(self.sums@, number as int),
    {
        let first = number * 6;
        SixSums {
            store: (self.sums[first], self.sums[first + 1], self.sums[first + 2]),
            web: (self.sums[first + 3], self.sums[first + 4], self.sums[first + 5]),
        }
    }
}

impl operator::UnarySpecImpl<CountyPart, RecordBatch> for MergeCounties {
    closed spec fn definition(&self) -> OperatorDefinition<CountyPart, RecordBatch> {
        self.own_definition()
    }

    closed spec fn invariant(&self) -> bool {
        let sent = items_sent(self.history@);
        &&& self.values.is_right(self.constants@)
        &&& self.has_taken == (self.history@.len() > 0)
        &&& self.has_taken == (items_taken(self.history@).len() > 0)
        &&& forall|i: int| 0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == ratio_types()
        &&& if self.is_sent {
            (self.own_definition().allows)(self.history@, true)
        } else {
            &&& sent == Seq::<RecordBatch>::empty()
            &&& self.names.invariant()
            &&& are_merged(self.names.names(), self.sums@, items_taken(self.history@))
        }
    }

    closed spec fn history(&self) -> Seq<Taken<CountyPart, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        !self.is_sent
    }
}

/// No county grows if no sums were taken in.
proof fn nothing_grows_without_sales(names: Seq<Seq<u8>>, sums: Seq<QuarterSum>, constants: Row)
    requires
        are_merged(names, sums, Seq::empty()),
    ensures
        growing_rows(names, sums, constants) == Multiset::<Row>::empty(),
{
    let nothing = Seq::<CountyPart>::empty();
    assert forall|number: int| 0 <= number < names.len() implies !#[trigger] is_growing_county(
        names,
        sums,
        constants,
    )(number) by {
        assert(is_sum_of(
            sums[sum_place(number, 0, 0)],
            rows_of_items(nothing, group_in(names[number], 0, 0)),
        ));
        assert(!totals_of_sums(sums, number).store[0].has_sales);
    }
    no_optional_rows(
        names.len(),
        is_growing_county(names, sums, constants),
        ratios_of_county(names, sums, constants),
    );
}

impl Unary<CountyPart, RecordBatch> for MergeCounties {
    fn ready_for_more_work(&mut self) -> (is_ready: bool)
        ensures
            is_ready ==> final(self).is_ready(),
    {
        !self.is_sent
    }

    fn consume(
        &mut self,
        part: CountyPart,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = *self;
        let ghost taken = items_taken(before.history@);
        proof {
            taking_in_goes_on(before.history@, part);
        }
        if self.is_sent {
            return Err(create_error("sums arrived after the counties were sent"));
        }
        self.add_part(&part, Ghost(taken))?;
        self.has_taken = true;
        self.history = Ghost(before.history@.push(Taken { item: part, sent: Seq::empty() }));
        proof {
            assert(sent_between(old(sender).sent(), sender.sent()) =~= Seq::empty());
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    /// Sends the rows of the counties that grow.
    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = *self;
        let ghost sent_before = sender.sent();
        let ghost constants = self.constants@;
        let ghost names = self.names.names();
        let ghost sums = self.sums@;
        let ghost taken = items_taken(self.history@);
        let ghost is_present = is_growing_county(names, sums, constants);
        let ghost row_of = ratios_of_county(names, sums, constants);
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        if !self.has_taken {
            self.is_sent = true;
            proof {
                assert(taken =~= Seq::empty());
                nothing_grows_without_sales(names, sums, constants);
                assert(all_rows(items_sent(self.history@)) =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)).to_multiset() =~= Multiset::empty());
            }
            return Ok(true);
        }
        let count = self.names.count();
        if count > MAX_NEW_ROWS {
            return Err(create_error("there are too many counties for one batch"));
        }
        let mut counties = ColumnBuilder::<&[u8]>::new(&mut self.allocator, count);
        let mut years = ColumnBuilder::<i32>::new(&mut self.allocator, count);
        let mut first_ratios = ColumnBuilder::<f64>::new(&mut self.allocator, count);
        let mut second_ratios = ColumnBuilder::<f64>::new(&mut self.allocator, count);
        let mut third_ratios = ColumnBuilder::<f64>::new(&mut self.allocator, count);
        let mut fourth_ratios = ColumnBuilder::<f64>::new(&mut self.allocator, count);
        let ghost mut rows = Seq::<Row>::empty();
        let mut row_count: usize = 0;
        for number in 0..count
            invariant
                self.values.is_right(constants),
                self.names == before.names,
                self.sums == before.sums,
                self.names.invariant(),
                names == self.names.names(),
                sums == self.sums@,
                count == names.len(),
                sums.len() == count * 6,
                is_present == is_growing_county(names, sums, constants),
                row_of == ratios_of_county(names, sums, constants),
                row_count == rows.len(),
                row_count <= number,
                counties.capacity() == count,
                years.capacity() == count,
                first_ratios.capacity() == count,
                second_ratios.capacity() == count,
                third_ratios.capacity() == count,
                fourth_ratios.capacity() == count,
                counties.column_type() == Type::Utf8,
                years.column_type() == Type::Int32,
                first_ratios.column_type() == Type::Float64,
                second_ratios.column_type() == Type::Float64,
                third_ratios.column_type() == Type::Float64,
                fourth_ratios.column_type() == Type::Float64,
                counties@.len() == rows.len(),
                years@.len() == rows.len(),
                first_ratios@.len() == rows.len(),
                second_ratios@.len() == rows.len(),
                third_ratios@.len() == rows.len(),
                fourth_ratios@.len() == rows.len(),
                forall|i: int|
                    0 <= i < rows.len() ==> #[trigger] rows[i] == seq![
                        counties@[i],
                        years@[i],
                        first_ratios@[i],
                        second_ratios@[i],
                        third_ratios@[i],
                        fourth_ratios@[i],
                    ],
                rows.to_multiset() == optional_rows(number as nat, is_present, row_of),
        {
            let six = self.read_sums(number);
            let name = self.names.read(number);
            let ghost county = Value::Text(names[number as int]);
            let ghost earlier = rows;
            let grows = check_growth(&self.values, six, Ghost(county), Ghost(constants))?;
            assert(grows == is_present(number as int));
            if grows {
                let ratios = find_ratios(&self.values, six, Ghost(county), Ghost(constants))?;
                counties.push(&mut self.allocator, Some(name))?;
                years.push(&mut self.allocator, self.values.store.year)?;
                first_ratios.push(&mut self.allocator, ratios.0)?;
                second_ratios.push(&mut self.allocator, ratios.1)?;
                third_ratios.push(&mut self.allocator, ratios.2)?;
                fourth_ratios.push(&mut self.allocator, ratios.3)?;
                row_count += 1;
                proof {
                    let row = row_of(number as int);
                    rows = earlier.push(row);
                    assert(value_or_null(Some(name)) == county);
                    assert(rows.to_multiset() =~= earlier.to_multiset().add(
                        one_or_none(true, row),
                    ));
                }
            } else {
                proof {
                    assert(earlier.to_multiset().add(one_or_none(false, row_of(number as int)))
                        =~= earlier.to_multiset());
                }
            }
        }
        if row_count == 0 {
            self.is_sent = true;
            proof {
                assert(rows =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)) =~= Seq::empty());
                assert(all_rows(items_sent(self.history@)).to_multiset() =~= rows.to_multiset());
            }
            return Ok(true);
        }
        let columns = vec![
            counties.finish(),
            years.finish(),
            first_ratios.finish(),
            second_ratios.finish(),
            third_ratios.finish(),
            fourth_ratios.finish(),
        ];
        let ghost written = columns@;
        let answer = RecordBatch::create(columns);
        proof {
            assert(answer.column_types() =~= ratio_types());
            assert forall|i: int| 0 <= i < rows.len() implies #[trigger] answer.rows()[i]
                == rows[i] by {
                let values = written.map_values(|column: ArrayRef| column.values()[i]);
                assert(values.len() == 6);
                assert(values =~= rows[i]);
            }
            assert(answer.rows() =~= rows);
        }
        sender.send(answer)?;
        self.is_sent = true;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![answer]);
            sending_goes_on(before.history@, sent);
            self.history = Ghost(continue_history(before.history@, sent));
            assert(items_sent(self.history@) =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

pub proof fn merge_counties_is_proved()
    ensures
        is_proved::<CountyPart, RecordBatch, MergeCounties>(),
{
    assert forall|operator: MergeCounties|
        #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {
        operator.sends_what_is_defined();
    }
}

/// Creates the operator that merges the sums, on the worker that runs it.
pub struct MergeCountiesFactory {
    pub values: PlanValues,
    pub constants: Ghost<Row>,
}

impl operator::UnaryFactorySpecImpl<CountyPart, RecordBatch> for MergeCountiesFactory {
    open spec fn definition(&self) -> OperatorDefinition<CountyPart, RecordBatch> {
        merges_counties(self.constants@)
    }

    open spec fn can_build(&self) -> bool {
        self.values.is_right(self.constants@)
    }
}

impl UnaryFactory<CountyPart, RecordBatch> for MergeCountiesFactory {
    type Unary = MergeCounties;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<MergeCounties> {
        let operator = MergeCounties {
            values: self.values,
            names: CountyNames::new(),
            sums: Vec::new(),
            allocator: SlabAllocator::new(false),
            has_taken: false,
            is_sent: false,
            constants: self.constants,
            history: Ghost(Seq::empty()),
        };
        proof {
            let nothing = Seq::<CountyPart>::empty();
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= nothing);
            assert(operator.names.names().len() == 0);
        }
        Built::new(operator)
    }
}

} // verus!
